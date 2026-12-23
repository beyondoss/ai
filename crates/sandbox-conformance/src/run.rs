//! Running scenarios: the steps, `requires`, `poll`, strict `xfail`, and the per-check outcome.
use std::path::Path;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use serde_json::{Map, Value, json};
use sha2::Digest as _;

use crate::eval::{Vars, derive, dotted, matches, subst};

/// A driver, as a thing that answers one request with one response, in order.
#[async_trait]
pub trait Link: Send + Sync {
    async fn call(&self, req: &Value) -> Value;
}

/// How a backend starts a driver. A scenario with `connect` asks for one with its own credentials:
/// `bearer: Some(None)` means no bearer, `None` keeps the backend's own. `token_cmd` is
/// `CONFORMANCE_TOKEN_CMD` (it replaces the bearer).
#[async_trait]
pub trait Connector: Send + Sync {
    /// The endpoint's URL and bearer, when there is one a proxy can be put in front of
    /// (`connect.edge`); `None` for a driver that reaches the sandbox some other way.
    fn upstream(&self) -> Option<(String, Option<String>)> {
        None
    }

    async fn connect(
        &self,
        bearer: Option<Option<String>>,
        url: Option<String>,
        token_cmd: Option<String>,
    ) -> Box<dyn Link>;
}

/// What a harness step (`"host": "<action>"`) does to the machine under the backend, between driver
/// operations. `delete_sandbox` is the one action a scenario takes on a sandbox of its own (`connect.sandbox: "own"`):
/// the backend's own delete, after which nothing answers. A backend offers the actions it can really perform; a scenario that `requires.host`
/// one the backend lacks is **unsupported** there, never a pass.
#[async_trait]
pub trait Host: Send + Sync {
    /// The actions this host performs: `restart_execd` (the endpoint's process is killed and a new one
    /// serves the same URL, root and job directory, so a kept job's keeper outlives it), `crash_execd` (the
    /// same with no shutdown at all: `SIGKILL`) and
    /// `kill_keepers` (every terminal keeper process under this endpoint's job directory is killed).
    fn actions(&self) -> &'static [&'static str];

    /// Perform `action`; its answer is the step's `ok`.
    async fn act(&self, action: &str) -> Result<Value, String>;
}

/// Starts a throwaway sandbox of a backend for one scenario to destroy (`connect.sandbox: "own"`): its URL, bearer and
/// host are the scenario's, and dropping it deletes it.
pub type OwnSandbox = std::sync::Arc<
    dyn Fn() -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<crate::backends::Started, String>> + Send>,
        > + Send
        + Sync,
>;

/// A started backend with its driver connected and probed.
pub struct Backend {
    pub name: String,
    pub link: Box<dyn Link>,
    pub connector: Box<dyn Connector>,
    /// What `capabilities` answered (after `CONFORMANCE_CAPS`).
    pub caps: Value,
    /// What `hello` listed.
    pub ops: Vec<String>,
    /// `hello.features`: what the driver can do that a scenario's `requires.features` names.
    pub features: Vec<String>,
    /// `hello.missing`: why the driver lacks a feature, by feature name (for the report).
    pub missing: Value,
    /// `hello.driver`: the name an `xfail` mark is matched against.
    pub driver: String,
    /// The backend demands a bearer (`requires.auth`).
    pub auth: bool,
    /// A directory in the sandbox the scenarios may use (`${WORK}`).
    pub work: String,
    /// Directories this environment provides beyond `${WORK}`, by variable name (`RO`, `TINY`):
    /// a scenario that `requires.vars` them is skipped where they are absent.
    pub vars: std::collections::BTreeMap<String, String>,
    /// What a `host` step can do here; `None` for a backend whose machine the harness does not drive.
    pub host: Option<std::sync::Arc<dyn Host>>,
    /// Starts a throwaway sandbox for a scenario with `connect.sandbox: "own"`; `None` where the backend cannot.
    pub own: Option<OwnSandbox>,
}

impl Backend {
    pub async fn open(
        name: &str,
        connector: Box<dyn Connector>,
        auth: bool,
        work: &str,
    ) -> Backend {
        let link = connector.connect(None, None, None).await;
        let hello = link.call(&json!({"id": 0, "op": "hello"})).await;
        let ops = hello["ok"]["ops"]
            .as_array()
            .map(|a| {
                a.iter()
                    .filter_map(|o| o.as_str().map(String::from))
                    .collect()
            })
            .unwrap_or_default();
        let features = hello["ok"]["features"]
            .as_array()
            .map(|a| {
                a.iter()
                    .filter_map(|o| o.as_str().map(String::from))
                    .collect()
            })
            .unwrap_or_default();
        let missing = hello["ok"]["missing"].clone();
        let driver = hello["ok"]["driver"].as_str().unwrap_or("").to_string();
        let caps = link.call(&json!({"id": 0, "op": "capabilities"})).await["ok"].clone();
        Backend {
            name: name.to_string(),
            link,
            connector,
            caps,
            ops,
            features,
            missing,
            driver,
            auth,
            work: work.to_string(),
            vars: Default::default(),
            host: None,
            own: None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Status {
    Pass,
    Fail,
    /// An `xfail` check that failed as marked.
    KnownDefect,
    /// The driver lacks an op the scenario uses. Never a pass.
    Unsupported,
    /// Planned, or `requires` unmet. Never a pass.
    Skipped,
}

#[derive(Clone, Debug)]
pub struct Check {
    /// `<scenario id>/<step id>`
    pub id: String,
    pub status: Status,
    /// Why it failed or was skipped.
    pub detail: String,
}

#[derive(Default, Debug)]
pub struct Tally {
    pub passed: usize,
    pub failed: usize,
    pub known_defect: usize,
    pub unsupported: usize,
    pub skipped: usize,
    pub failing: Vec<String>,
}

impl Tally {
    pub fn add(&mut self, checks: &[Check]) {
        for c in checks {
            match c.status {
                Status::Pass => self.passed += 1,
                Status::Fail => {
                    self.failed += 1;
                    self.failing.push(c.id.clone());
                }
                Status::KnownDefect => self.known_defect += 1,
                Status::Unsupported => self.unsupported += 1,
                Status::Skipped => self.skipped += 1,
            }
        }
    }

    pub fn total(&self) -> usize {
        self.passed + self.failed + self.known_defect + self.unsupported + self.skipped
    }
}

fn request(id: u64, step: &Value, vars: &Vars) -> Value {
    let mut req = Map::new();
    for (k, v) in step.as_object().unwrap() {
        if !matches!(
            k.as_str(),
            "id" | "expect" | "save" | "poll" | "note" | "xfail" | "via" | "edge" | "host"
        ) {
            req.insert(k.clone(), subst(v, vars));
        }
    }
    req.insert("id".into(), json!(id));
    Value::Object(req)
}

async fn exec(be: &Backend, command: &str, args: &[&str]) -> Value {
    be.link
        .call(&json!({"id": 0, "op": "exec", "command": command, "args": args}))
        .await
}

/// `requires` against what this backend can do. `None` means run it; `Some(why)` is the skip line.
async fn unmet(req: &Value, be: &Backend) -> Option<String> {
    let req = req.as_object()?;
    for (k, want) in req {
        match k.as_str() {
            "auth" => {
                if want.as_bool() != Some(be.auth) {
                    return Some(format!("requires auth={want}"));
                }
            }
            "search_engine" => {
                let have = be.caps["search_engine"].clone();
                let ok = match want {
                    Value::Array(a) => a.contains(&have),
                    w => *w == have,
                };
                if !ok {
                    return Some(format!("requires search_engine={want}, backend has {have}"));
                }
            }
            // The cells are named `<driver>__<backend>`; a scenario that does not depend on the sandbox
            // (the client's own timeout, a proxy fault) names the one backend it is worth running on.
            "backend" => {
                let here = be
                    .name
                    .split_once("__")
                    .map_or(be.name.as_str(), |(_, b)| b);
                let names = want.as_array().into_iter().flatten();
                if !names.clone().any(|n| n.as_str() == Some(here)) {
                    return Some(format!("requires backend in {want}, this is {here}"));
                }
            }
            // Judged for the driver, not the backend (see `lacks_feature`), and for the host
            // (`lacks_host`).
            "features" | "host" => {}
            "vars" => {
                for v in want.as_array().unwrap() {
                    let name = v.as_str().unwrap();
                    if !be.vars.contains_key(name) {
                        return Some(format!("requires the environment variable ${{{name}}}"));
                    }
                }
            }
            "not_root" => {
                let r = exec(be, "id", &["-u"]).await;
                let root = decode_utf8(&r["ok"]["stdout_b64"]).trim() == "0";
                if root == want.as_bool().unwrap_or(true) {
                    return Some("requires a non-root sandbox user".to_string());
                }
            }
            "commands" => {
                for c in want.as_array().unwrap() {
                    let r = exec(
                        be,
                        "sh",
                        &["-c", "command -v \"$1\"", "sh", c.as_str().unwrap()],
                    )
                    .await;
                    if r["ok"]["exit_code"] != 0 {
                        return Some(format!("requires command {c}"));
                    }
                }
            }
            cap => {
                if be.caps[cap] != *want {
                    return Some(format!(
                        "requires {cap}={want}, backend has {}",
                        be.caps[cap]
                    ));
                }
            }
        }
    }
    None
}

/// `requires.host` against what this backend's host can do: `Some(why)` for the first action it
/// lacks.
fn lacks_host(req: &Value, be: &Backend) -> Option<String> {
    for a in req["host"].as_array().into_iter().flatten() {
        let a = a.as_str()?;
        if !be.host.as_ref().is_some_and(|h| h.actions().contains(&a)) {
            return Some(format!("backend {} cannot do host action {a}", be.name));
        }
    }
    None
}

/// `requires.features` against what the driver's `hello` listed: `Some(why)` for the first one it
/// lacks, with the reason the driver gave in `hello.missing`.
fn lacks_feature(req: &Value, be: &Backend) -> Option<String> {
    for f in req["features"].as_array().into_iter().flatten() {
        let f = f.as_str()?;
        if !be.features.iter().any(|x| x == f) {
            let why = be.missing[f].as_str().unwrap_or("no reason given");
            return Some(format!("driver {} lacks feature {f}: {why}", be.driver));
        }
    }
    None
}

fn decode_utf8(v: &Value) -> String {
    use base64::Engine as _;
    let bytes = crate::eval::B64
        .decode(v.as_str().unwrap_or(""))
        .unwrap_or_default();
    String::from_utf8_lossy(&bytes).into_owned()
}

/// One step: send, optionally poll until it matches, save, return the failure if any.
async fn run_step(
    link: &dyn Link,
    edge: Option<&crate::edge::Edge>,
    host: Option<&dyn Host>,
    step: &Value,
    vars: &mut Vars,
    seq: &mut u64,
    must_succeed_only: bool,
) -> Result<(), String> {
    let poll = step.get("poll");
    let deadline = poll
        .map(|p| Instant::now() + Duration::from_millis(p["timeout_ms"].as_u64().unwrap_or(5000)));
    let every = Duration::from_millis(poll.and_then(|p| p["interval_ms"].as_u64()).unwrap_or(50));
    loop {
        *seq += 1;
        let req = request(*seq, step, vars);
        let mut resp = match (step.get("edge"), edge) {
            _ if step.get("host").is_some() => {
                let action = step["host"].as_str().unwrap_or("");
                let out = match host.filter(|h| h.actions().contains(&action)) {
                    Some(h) => h.act(action).await,
                    None => Err(format!("this backend cannot do host action {action:?}")),
                };
                match out {
                    Ok(v) => json!({"id": req["id"], "ok": v}),
                    Err(why) => json!({"id": req["id"], "error": {"kind": "io", "detail": why}}),
                }
            }
            (Some(ctl), Some(edge)) => {
                json!({"id": req["id"], "ok": edge.control(&subst(ctl, vars))})
            }
            (Some(_), None) => {
                json!({"id": req["id"], "error": {"kind": "io", "detail": "an edge step in a scenario without connect.edge"}})
            }
            _ => link.call(&req).await,
        };
        let clip = |v: &Value, n: usize| v.to_string().chars().take(n).collect::<String>();
        if resp["id"] != req["id"] {
            return Err(format!(
                "the response must echo the request id\n      request: {}\n      response: {}",
                clip(&req, 400),
                clip(&resp, 600)
            ));
        }
        derive(&mut resp);
        if std::env::var_os("CONFORMANCE_TRACE").is_some() {
            println!("  > {}\n  < {}", clip(&req, 500), clip(&resp, 500));
        }
        let exp = if must_succeed_only {
            json!({"ok": {}})
        } else {
            subst(step.get("expect").unwrap_or(&json!({"ok": {}})), vars)
        };
        let verdict = (|| {
            for key in ["ok", "error"] {
                if let Some(e) = exp.get(key) {
                    let Some(a) = resp.get(key) else {
                        return Err(format!("expected `{key}`, got {resp}"));
                    };
                    matches(e, a, key)?;
                }
            }
            Ok(())
        })();
        let verdict = verdict.and_then(|()| {
            if let Some(Value::Object(save)) = step.get("save") {
                for (name, path) in save {
                    let root = resp.get("ok").unwrap_or(&resp);
                    let v = dotted(root, path.as_str().unwrap())
                        .ok_or_else(|| format!("save {name}: no {path} in {resp}"))?;
                    vars.insert(name.clone(), v.clone());
                }
            }
            Ok(())
        });
        match verdict {
            Ok(()) => return Ok(()),
            Err(why) => {
                if deadline.is_some_and(|d| Instant::now() < d) {
                    tokio::time::sleep(every).await;
                    continue;
                }
                return Err(format!(
                    "{why}\n      request: {}\n      response: {}",
                    clip(&req, 400),
                    clip(&resp, 600)
                ));
            }
        }
    }
}

fn all(sid: &str, steps: &[Value], status: Status, detail: &str) -> Vec<Check> {
    steps
        .iter()
        .map(|s| Check {
            id: format!("{sid}/{}", s["id"].as_str().unwrap_or("?")),
            status,
            detail: detail.to_string(),
        })
        .collect()
}

/// Run one scenario against a backend: the checks, one per step, in order. A relay scenario (steps
/// with `via`) needs two drivers; here it is skipped (see [`crate::relay`]).
pub async fn run_scenario(sc: &Value, be: &Backend) -> Vec<Check> {
    run_scenario_via(sc, be, None).await
}

/// [`run_scenario`] with a second driver on the same sandbox: steps with `"via": "B"` go to `peer`,
/// all others to `be`.
async fn scenario_inner(sc: &Value, be: &Backend, peer: Option<&Backend>) -> Vec<Check> {
    let sid = sc["id"].as_str().unwrap();
    let steps = sc["steps"].as_array().unwrap();
    if peer.is_none() && crate::relay::is_relay(sc) {
        return all(
            sid,
            steps,
            Status::Skipped,
            "relay scenario: needs two drivers",
        );
    }
    if let Some(p) = sc.get("planned") {
        return all(sid, steps, Status::Skipped, &format!("planned ({p})"));
    }
    // An op the driver lacks makes the checks that need it unsupported. In `setup` that is the whole
    // scenario (nothing can be built); among the steps it is those steps alone, so a scenario that
    // only touches the op once (one error kind among a dozen) still proves the rest. A missing step
    // that `save`s a value the later steps use cannot be skipped over, so it takes the scenario.
    fn lacks_op<'a>(s: &'a Value, be: &Backend, peer: Option<&Backend>) -> Option<&'a str> {
        s["op"]
            .as_str()
            .filter(|op| !crate::relay::side(s, be, peer).ops.iter().any(|o| o == op))
    }
    let setup_lacks: Vec<&str> = sc["setup"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|s| lacks_op(s, be, peer))
        .collect();
    let step_lacks: Vec<&str> = steps.iter().filter_map(|s| lacks_op(s, be, peer)).collect();
    let per_step = setup_lacks.is_empty()
        && steps
            .iter()
            .all(|s| lacks_op(s, be, peer).is_none() || s.get("save").is_none());
    if !per_step && sc["steps"][0]["expect"]["error"]["kind"] != "unsupported" {
        let used: Vec<&str> = setup_lacks.into_iter().chain(step_lacks).collect();
        return all(sid, steps, Status::Unsupported, &format!("no op {used:?}"));
    }
    // A feature the driver lacks makes the whole scenario unsupported, with the driver's reason.
    for b in std::iter::once(be).chain(peer) {
        if let Some(why) = lacks_feature(&sc["requires"], b) {
            return all(sid, steps, Status::Unsupported, &why);
        }
    }
    for b in std::iter::once(be).chain(peer) {
        if let Some(why) = lacks_host(&sc["requires"], b) {
            return all(sid, steps, Status::Unsupported, &why);
        }
    }
    for b in std::iter::once(be).chain(peer) {
        if let Some(why) = unmet(&sc["requires"], b).await {
            return all(sid, steps, Status::Skipped, &why);
        }
    }

    // A scenario may connect with its own credentials (a wrong bearer), or through an edge it drives;
    // the rest share the backend's driver.
    let own;
    let mut edge = None;
    // The sandbox a scenario with `connect.sandbox: "own"` started for itself; deleted when the scenario ends.
    let mut own_sandbox: Option<crate::backends::Started> = None;
    let link: &dyn Link = match sc.get("connect") {
        Some(c) => {
            let mut bearer = c.get("bearer").map(|b| b.as_str().map(str::to_string));
            let mut url = c["url"].as_str().map(str::to_string);
            let mut token_cmd = None;
            if c["sandbox"] == "own" {
                let Some(start) = &be.own else {
                    return all(
                        sid,
                        steps,
                        Status::Skipped,
                        "requires a sandbox of its own, which this backend cannot start",
                    );
                };
                match start().await {
                    Ok(s) => {
                        url = Some(s.url.clone());
                        bearer = Some(s.bearer.clone());
                        own_sandbox = Some(s);
                    }
                    Err(why) => {
                        return all(
                            sid,
                            steps,
                            Status::Fail,
                            &format!("start a sandbox of its own: {why}"),
                        );
                    }
                }
            }
            if let Some(cfg) = c.get("edge") {
                let Some((up, up_bearer)) = be.connector.upstream() else {
                    return all(
                        sid,
                        steps,
                        Status::Skipped,
                        "requires an HTTP endpoint behind the driver",
                    );
                };
                match crate::edge::Edge::start(&up, up_bearer, cfg).await {
                    Ok(e) => {
                        url = Some(e.url.clone());
                        token_cmd = e.token_cmd.clone();
                        // The edge issues the credentials: the backend's bearer is not the driver's.
                        bearer = Some(None);
                        edge = Some(e);
                    }
                    Err(why) => {
                        return all(
                            sid,
                            steps,
                            Status::Skipped,
                            &format!("requires an edge: {why}"),
                        );
                    }
                }
            }
            own = be.connector.connect(bearer, url, token_cmd).await;
            own.as_ref()
        }
        None => be.link.as_ref(),
    };

    let root = format!("{}/{}", be.work, sid.replace('.', "_"));
    let mut vars = Vars::new();
    vars.insert("ROOT".into(), json!(root));
    vars.insert("WORK".into(), json!(be.work));
    for (k, v) in &be.vars {
        vars.insert(k.clone(), json!(v));
    }
    vars.insert(
        "SCOPE".into(),
        json!(format!("sc{:x}", {
            let d = sha2::Sha256::digest(format!("{}{sid}", be.name));
            u64::from_be_bytes(d[..8].try_into().unwrap())
        })),
    );
    // A persistent backend (a real sandbox) keeps what an earlier run left: a killed run's files, and
    // the jobs of the scopes a scenario derives from its own (`-other`, `-third`).
    wipe_scopes(be, &vars).await;
    let _ = exec(be, "rm", &["-rf", &root]).await;
    let mut seq = 0u64;
    let boot = json!({"op": "exec", "command": "mkdir", "args": ["-p", "${ROOT}"]});
    if let Err(why) = run_step(
        be.link.as_ref(),
        None,
        None,
        &boot,
        &mut vars,
        &mut seq,
        true,
    )
    .await
    {
        let mut out = vec![Check {
            id: format!("{sid}/boot"),
            status: Status::Fail,
            detail: format!("create the scenario root: {why}"),
        }];
        out.extend(all(sid, steps, Status::Skipped, "no scenario root"));
        return out;
    }
    for (i, s) in sc["setup"].as_array().into_iter().flatten().enumerate() {
        let l = crate::relay::side(s, be, peer).link.as_ref();
        let l = if peer.is_some() { l } else { link };
        if let Err(why) = run_step(
            l,
            edge.as_ref(),
            own_sandbox
                .as_ref()
                .and_then(|o| o.host.as_deref())
                .or(be.host.as_deref()),
            s,
            &mut vars,
            &mut seq,
            true,
        )
        .await
        {
            let mut out = vec![Check {
                id: format!("{sid}/setup[{i}]"),
                status: Status::Fail,
                detail: why,
            }];
            out.extend(all(sid, steps, Status::Skipped, "setup failed"));
            return out;
        }
    }
    let mut out = Vec::with_capacity(steps.len());
    for step in steps {
        let check = format!(
            "{sid}/{}",
            step["id"].as_str().expect("every step has an id")
        );
        let side = crate::relay::side(step, be, peer);
        if let Some(op) = lacks_op(step, be, peer).filter(|_| per_step)
            && step["expect"]["error"]["kind"] != "unsupported"
        {
            out.push(Check {
                id: check,
                status: Status::Unsupported,
                detail: format!("no op [{op:?}]"),
            });
            continue;
        }
        let known = match step.get("xfail") {
            Some(x) => {
                x["drivers"]
                    .as_array()
                    .is_some_and(|d| d.iter().any(|n| n == side.driver.as_str()))
                    && unmet(&x["when"], side).await.is_none()
            }
            None => false,
        };
        let (status, detail) = match (
            run_step(
                if peer.is_some() {
                    side.link.as_ref()
                } else {
                    link
                },
                edge.as_ref(),
                own_sandbox
                    .as_ref()
                    .and_then(|o| o.host.as_deref())
                    .or(side.host.as_deref()),
                step,
                &mut vars,
                &mut seq,
                false,
            )
            .await,
            known,
        ) {
            (Ok(()), false) => (Status::Pass, String::new()),
            (Err(why), false) => (Status::Fail, why),
            (Err(_), true) => (
                Status::KnownDefect,
                step["xfail"]["reason"].as_str().unwrap_or("").to_string(),
            ),
            (Ok(()), true) => (
                Status::Fail,
                "marked xfail for this driver but it passed; remove the mark".to_string(),
            ),
        };
        out.push(Check {
            id: check,
            status,
            detail,
        });
    }
    // Best-effort cleanup: the scope's jobs, then the directory.
    wipe_scopes(be, &vars).await;
    let _ = exec(be, "rm", &["-rf", &root]).await;
    out
}

/// Wipe the scenario's job scope and the two it derives from it (`jobs.json` names `${SCOPE}-other`
/// and `${SCOPE}-third`). Best effort and idempotent.
async fn wipe_scopes(be: &Backend, vars: &Vars) {
    let base = vars["SCOPE"].as_str().unwrap_or_default();
    for scope in [
        base.to_string(),
        format!("{base}-other"),
        format!("{base}-third"),
    ] {
        let _ = be
            .link
            .call(&json!({"id": 0, "op": "job_wipe", "scope": scope}))
            .await;
    }
}

/// Every scenario file in `dir`, in name order, as `(file name, parsed)`.
pub fn load_scenarios(dir: &Path) -> Result<Vec<(String, Value)>, String> {
    let mut files: Vec<_> = std::fs::read_dir(dir)
        .map_err(|e| format!("{}: {e}", dir.display()))?
        .map(|e| e.map(|e| e.path()))
        .collect::<Result<_, _>>()
        .map_err(|e| e.to_string())?;
    files.retain(|p| p.extension().is_some_and(|e| e == "json"));
    files.sort();
    files
        .into_iter()
        .map(|p| {
            let text = std::fs::read_to_string(&p).map_err(|e| format!("{}: {e}", p.display()))?;
            let v: Value = serde_json::from_str(&text)
                .map_err(|e| format!("{}: not JSON: {e}", p.display()))?;
            Ok((p.file_name().unwrap().to_string_lossy().into_owned(), v))
        })
        .collect()
}

/// `*` matches any run of characters, `?` one; nothing else is special.
pub fn glob_match(pat: &str, s: &str) -> bool {
    fn go(p: &[u8], s: &[u8]) -> bool {
        match p.first() {
            None => s.is_empty(),
            Some(b'*') => (0..=s.len()).any(|i| go(&p[1..], &s[i..])),
            Some(b'?') => !s.is_empty() && go(&p[1..], &s[1..]),
            Some(c) => s.first() == Some(c) && go(&p[1..], &s[1..]),
        }
    }
    go(pat.as_bytes(), s.as_bytes())
}

pub async fn run_scenario_via(sc: &Value, be: &Backend, peer: Option<&Backend>) -> Vec<Check> {
    let t = Instant::now();
    let checks = scenario_inner(sc, be, peer).await;
    eprintln!(
        "TIMING {} {} {}",
        t.elapsed().as_millis(),
        be.name,
        sc["id"].as_str().unwrap_or("")
    );
    checks
}
