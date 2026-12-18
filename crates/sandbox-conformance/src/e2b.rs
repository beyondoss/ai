//! The `e2b` backend: one real E2B microVM running the released `execd`, reached over the internet
//! through E2B's port forwarding and TLS.
//!
//! Opt-in: it is never in a group or a glob, and needs `E2B_API_KEY`. The VM is made with a hard
//! auto-kill timeout ([`LIFETIME_SECS`]); `E2B_EXECD_BIN` uploads a local static build instead of the
//! release (to prove unreleased code); otherwise `execd` is installed in it by the release's own
//! `install-execd.sh` (which verifies the tarball's sha256), not built here. The VM is deleted when
//! the guard drops, and its id is on the reaper registry so the watchdog deletes it if the harness
//! dies first. The API key travels to `curl` as a config on stdin, never on a command line.
use std::collections::BTreeMap;
use std::io::Write as _;
use std::process::Stdio;
use std::sync::Arc;
use std::time::{Duration, Instant};

use base64::Engine as _;
use serde_json::{Value, json};
use tokio::io::AsyncWriteExt as _;
use tokio::process::Command;

use crate::backends::Started;

pub(crate) const API: &str = "https://api.e2b.dev";
/// The VM's hard lifetime: set at create time, and set again from now at the start of every cell (see
/// [`Vm::lease`]), so it dies by itself even if nothing kills it, and no cell runs on a VM that expires
/// before the cell's budget ([`CELL_SECS`]) is up.
pub const LIFETIME_SECS: u64 = 1500;
/// The most one cell may take: shorter than the lifetime, so a cell that outlives its lease fails with
/// a message instead of failing on a dead VM.
const CELL_SECS: u64 = LIFETIME_SECS - 60;
/// The port `execd` listens on in the VM.
const PORT: u16 = 8081;
const HOME: &str = "/home/user";
/// Where execd keeps its ledger and where it spools job output, as Beyond deploys it: the state
/// directory on a tmpfs (the ledger dies with the VM, as its processes do), the jobs directory on
/// disk. The scenarios in `spool.json` name them (`requires.vars`).
const STATE_DIR: &str = "/run/execd-state";
const JOBS_DIR: &str = "/var/tmp";
/// The release installed: its `execd-<tag>-linux-<arch>.tar.gz`, checked against its `.sha256`.
const DEFAULT_TAG: &str = "v0.1.16";
const READY_WITHIN: Duration = Duration::from_secs(90);

pub fn key() -> Option<String> {
    std::env::var("E2B_API_KEY").ok().filter(|k| !k.is_empty())
}

/// `curl` with headers handed over as a config on stdin, so no secret is in a process listing.
pub(crate) async fn curl(
    headers: &[(&str, &str)],
    args: &[&str],
    stdin_body: Option<&std::path::Path>,
) -> Result<Vec<u8>, String> {
    curl_for(120, headers, args, stdin_body).await
}

/// [`curl`] with its own time limit in seconds (an upload of a build layer takes longer than a call).
pub(crate) async fn curl_for(
    max_secs: u64,
    headers: &[(&str, &str)],
    args: &[&str],
    stdin_body: Option<&std::path::Path>,
) -> Result<Vec<u8>, String> {
    let mut cfg = String::new();
    for (k, v) in headers {
        cfg.push_str(&format!("header = \"{k}: {v}\"\n"));
    }
    let mut c = Command::new("curl");
    c.args(["-sS", "-m", &max_secs.to_string(), "-K", "-"])
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    if let Some(p) = stdin_body {
        c.args(["--data-binary"]).arg(format!("@{}", p.display()));
    }
    let mut child = c.spawn().map_err(|e| format!("curl: {e}"))?;
    let mut si = child.stdin.take().expect("piped");
    si.write_all(cfg.as_bytes())
        .await
        .map_err(|e| e.to_string())?;
    drop(si);
    let out = child
        .wait_with_output()
        .await
        .map_err(|e| format!("curl: {e}"))?;
    if !out.status.success() {
        return Err(format!(
            "curl {}: {}",
            // Never the query: a presigned URL carries its signature there.
            args.last().unwrap_or(&"").split('?').next().unwrap_or(""),
            String::from_utf8_lossy(&out.stderr).trim()
        ));
    }
    Ok(out.stdout)
}

/// A running E2B VM. Dropping it deletes it, and takes its id off the reaper registry.
pub struct Vm {
    pub id: String,
    envd_token: String,
    key: String,
}

impl Drop for Vm {
    fn drop(&mut self) {
        delete(&self.key, &self.id);
        crate::reaper::forget_sandbox(&self.id);
    }
}

/// Delete a sandbox by id now (what a test does to a sandbox it wants gone mid-run).
pub fn delete_sandbox(key: &str, id: &str) {
    delete(key, id);
}

/// Synchronous so it runs from `Drop`. Idempotent: a VM already gone answers 404.
fn delete(key: &str, id: &str) {
    let Ok(mut c) = std::process::Command::new("curl")
        .args([
            "-sS",
            "-m",
            "30",
            "-K",
            "-",
            "-o",
            "/dev/null",
            "-X",
            "DELETE",
        ])
        .arg(format!("{API}/sandboxes/{id}"))
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
    else {
        return;
    };
    if let Some(mut si) = c.stdin.take() {
        let _ = writeln!(si, "header = \"X-API-Key: {key}\"");
    }
    let _ = c.wait();
}

impl Vm {
    /// Set the VM's remaining lifetime to [`LIFETIME_SECS`] from now; the budget the caller then has.
    pub async fn lease(&self) -> Result<Duration, String> {
        let body = curl(
            &[
                ("X-API-Key", &self.key),
                ("Content-Type", "application/json"),
            ],
            &[
                "-X",
                "POST",
                &format!("{API}/sandboxes/{}/timeout", self.id),
                "-d",
                &json!({"timeout": LIFETIME_SECS}).to_string(),
            ],
            None,
        )
        .await?;
        // 204 with no body is the answer; anything else is an error document.
        if !body.is_empty() {
            return Err(format!(
                "e2b: the sandbox lease was refused: {}",
                String::from_utf8_lossy(&body)
                    .chars()
                    .take(300)
                    .collect::<String>()
            ));
        }
        Ok(Duration::from_secs(CELL_SECS))
    }

    /// Put a local file at `remote` (an absolute path in the VM, as the VM's user) through envd's files endpoint.
    pub async fn upload(&self, local: &std::path::Path, remote: &str) -> Result<(), String> {
        curl_for(
            600,
            &[("X-Access-Token", &self.envd_token)],
            &[
                "-f",
                "-X",
                "POST",
                &format!(
                    "https://49983-{}.e2b.app/files?path={remote}&username=user",
                    self.id
                ),
                "-F",
                &format!("file=@{};filename=upload", local.display()),
            ],
            None,
        )
        .await
        .map(|_| ())
    }

    /// Run a script in the VM through envd's process API (Connect, server-streaming). Returns
    /// (exit code, stdout, stderr).
    async fn run(&self, script: &str, envs: Value) -> Result<(i64, String, String), String> {
        self.run_for(120, script, envs).await
    }

    /// [`Self::run`] with the call's own time limit in seconds.
    pub async fn run_for(
        &self,
        max_secs: u64,
        script: &str,
        envs: Value,
    ) -> Result<(i64, String, String), String> {
        let req = serde_json::to_vec(
            &json!({"process": {"cmd": "/bin/bash", "args": ["-c", script], "envs": envs}}),
        )
        .map_err(|e| e.to_string())?;
        let mut framed = vec![0u8];
        framed.extend((req.len() as u32).to_be_bytes());
        framed.extend(req);
        let mut f = tempfile::NamedTempFile::new().map_err(|e| e.to_string())?;
        f.write_all(&framed).map_err(|e| e.to_string())?;
        let url = format!("https://49983-{}.e2b.app/process.Process/Start", self.id);
        let body = curl_for(
            max_secs,
            &[
                ("X-Access-Token", &self.envd_token),
                ("Content-Type", "application/connect+json"),
                ("Connect-Protocol-Version", "1"),
            ],
            &["-X", "POST", &url],
            Some(f.path()),
        )
        .await?;
        parse_frames(&body)
    }
}

/// Connect envelopes: flag (1 byte), length (4, big-endian), JSON.
fn parse_frames(mut b: &[u8]) -> Result<(i64, String, String), String> {
    let (mut out, mut err, mut code) = (Vec::new(), Vec::new(), None);
    let dec = |v: &Value, k: &str| {
        v.get(k)
            .and_then(Value::as_str)
            .and_then(|s| base64::engine::general_purpose::STANDARD.decode(s).ok())
    };
    while b.len() >= 5 {
        let len = u32::from_be_bytes([b[1], b[2], b[3], b[4]]) as usize;
        if b.len() < 5 + len {
            break;
        }
        let v: Value = serde_json::from_slice(&b[5..5 + len]).unwrap_or(Value::Null);
        b = &b[5 + len..];
        if let Some(e) = v.get("error") {
            return Err(format!("envd: {e}"));
        }
        let ev = &v["event"];
        if let Some(d) = dec(&ev["data"], "stdout") {
            out.extend(d);
        }
        if let Some(d) = dec(&ev["data"], "stderr") {
            err.extend(d);
        }
        if ev.get("end").is_some() {
            code = Some(ev["end"]["exitCode"].as_i64().unwrap_or(0));
        }
    }
    let code = code.ok_or("envd: the process stream ended without an exit status")?;
    Ok((
        code,
        String::from_utf8_lossy(&out).into_owned(),
        String::from_utf8_lossy(&err).into_owned(),
    ))
}

/// Create a VM from `template` with the hard lifetime, and put it on the reaper registry at once: from
/// here it costs money until it is deleted, and the guard (its `Drop`) owns that.
pub async fn create_vm(key: &str, template: &str, metadata: Value) -> Result<Arc<Vm>, String> {
    let resp = curl(
        &[("X-API-Key", key), ("Content-Type", "application/json")],
        &[
            "-X",
            "POST",
            &format!("{API}/sandboxes"),
            "-d",
            &json!({
                "templateID": template,
                "timeout": LIFETIME_SECS,
                "secure": true,
                "allow_internet_access": true,
                "metadata": metadata,
            })
            .to_string(),
        ],
        None,
    )
    .await?;
    let resp: Value = serde_json::from_slice(&resp).map_err(|e| e.to_string())?;
    let (Some(id), Some(tok)) = (resp["sandboxID"].as_str(), resp["envdAccessToken"].as_str())
    else {
        return Err(format!(
            "e2b: the sandbox was not created: {}",
            resp.to_string().chars().take(300).collect::<String>()
        ));
    };
    crate::reaper::watch_sandbox(id);
    let vm = Arc::new(Vm {
        id: id.into(),
        envd_token: tok.into(),
        key: key.into(),
    });
    eprintln!(
        "e2b: sandbox {} created ({} s lifetime)",
        vm.id, LIFETIME_SECS
    );
    Ok(vm)
}

pub async fn start(name: &str) -> Result<Started, String> {
    let mut started = start_vm(name, false).await?;
    // A scenario that deletes its sandbox starts one of its own: the shared one is every driver's.
    started.own = Some(std::sync::Arc::new(|| Box::pin(start_vm("own", true))));
    Ok(started)
}

/// One VM running execd. `own`: it belongs to a single scenario, which may delete it (`delete_sandbox`).
async fn start_vm(name: &str, own: bool) -> Result<Started, String> {
    let key = key().ok_or("the e2b backend needs E2B_API_KEY in the environment")?;
    let tag = std::env::var("E2B_EXECD_VERSION").unwrap_or_else(|_| DEFAULT_TAG.into());
    let t0 = Instant::now();
    let vm = create_vm(
        &key,
        &std::env::var("E2B_TEMPLATE").unwrap_or_else(|_| "base".into()),
        json!({"beyond-conformance": std::process::id().to_string()}),
    )
    .await?;
    let bearer = {
        use std::fmt::Write as _;
        let mut raw = [0u8; 24];
        std::fs::File::open("/dev/urandom")
            .and_then(|mut f| std::io::Read::read_exact(&mut f, &mut raw))
            .map_err(|e| e.to_string())?;
        raw.iter().fold(String::new(), |mut s, b| {
            let _ = write!(s, "{b:02x}");
            s
        })
    };
    // `E2B_EXECD_BIN=/path/to/execd` (a static build) is uploaded instead of installing the release:
    // the way to prove unreleased endpoint code on a real VM.
    let local = std::env::var("E2B_EXECD_BIN")
        .ok()
        .filter(|p| !p.is_empty());
    let install = match &local {
        None => format!(
            "set -e; mkdir -p {HOME}/bin {HOME}/work\n\
             curl -fsSL --retry 3 https://github.com/beyondoss/ai/releases/download/{tag}/install-execd.sh \
               | EXECD_VERSION={tag} EXECD_INSTALL_DIR={HOME}/bin sh\n\
             sha256sum {HOME}/bin/execd"
        ),
        Some(_) => format!(
            "set -e; mkdir -p {HOME}/bin {HOME}/work; mv {HOME}/execd.upload {HOME}/bin/execd; \
             chmod +x {HOME}/bin/execd; sha256sum {HOME}/bin/execd"
        ),
    };
    let mut last = String::new();
    let mut installed = false;
    for _ in 0..30 {
        if let Some(bin) = &local {
            // The files endpoint answers once envd is up; a failure here is retried like a command's.
            let up = curl(
                &[("X-Access-Token", &vm.envd_token)],
                &[
                    "-f",
                    "-X",
                    "POST",
                    &format!(
                        "https://49983-{}.e2b.app/files?path={HOME}/execd.upload&username=user",
                        vm.id
                    ),
                    "-F",
                    &format!("file=@{bin};filename=execd.upload"),
                ],
                None,
            )
            .await;
            if let Err(e) = up {
                last = e;
                tokio::time::sleep(Duration::from_secs(1)).await;
                continue;
            }
        }
        match vm.run(&install, json!({})).await {
            Ok((0, out, _)) => {
                eprintln!("e2b: {}", out.trim().replace('\n', "; "));
                installed = true;
                break;
            }
            Ok((c, out, err)) => {
                return Err(format!("e2b: install-execd exited {c}: {out}{err}"));
            }
            Err(e) => last = e,
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    if !installed {
        return Err(format!("e2b: envd never accepted a command: {last}"));
    }
    // execd runs as root (the VM's passwordless sudo) and drops to the VM's user for the commands it runs.
    // The jobs ledger (`EXECD_STATE_DIR`) outlives a restart of execd, which the `jobs-key` restart scenario drives
    // through `execd-restart` (the `EXECD_RESTART` variable).
    let env = format!(
        "EXECD_LISTEN=0.0.0.0:{PORT} EXECD_ROOT={HOME}/work EXECD_HOME={HOME} EXECD_RUN_AS=user \
         EXECD_STATE_DIR={STATE_DIR} EXECD_JOBS_DIR={JOBS_DIR}"
    );
    let launch = format!(
        "sudo env -u SUDO_COMMAND -u SUDO_USER -u SUDO_UID -u SUDO_GID {env} EXECD_BEARER=\"$BEARER\" \
         setsid nohup {HOME}/bin/execd >/tmp/execd.log 2>&1 < /dev/null &\nsleep 1"
    );
    let (c, o, e) = vm.run(&launch, json!({"BEARER": bearer})).await?;
    if c != 0 {
        return Err(format!("e2b: starting execd exited {c}: {o}{e}"));
    }
    // `execd-restart MARKER`: SIGHUP execd (its jobs run on), start the next one on the same ledger, and touch
    // MARKER once it answers. Detached, because the call that runs it is served by the execd it restarts: it returns only
    // once the helper is in its own session (`MARKER.started`), or execd, seeing the command end, kills the group the
    // helper had not yet left. The helper then waits a second, so that call has answered before the SIGHUP ends every
    // command. The next
    // one logs to its own file: `/tmp/execd.log` belongs to the VM's user (the launch's redirect), and root may not
    // append to it in a sticky `/tmp` (`fs.protected_regular`).
    let restart = r#"sudo tee @HOME@/bin/execd-restart >/dev/null <<EOS
#!/bin/sh
marker="\$1"
setsid sh -c '
  touch "\$0.started"
  sleep 1
  pid=\$(pidof execd || pgrep -x execd)
  kill -HUP \$pid
  while kill -0 \$pid 2>/dev/null; do sleep 0.1; done
  env -u SUDO_COMMAND -u SUDO_USER -u SUDO_UID -u SUDO_GID @ENV@ EXECD_BEARER=$BEARER setsid nohup @HOME@/bin/execd >>/tmp/execd.restart.log 2>&1 </dev/null &
  until [ "\$(curl -s -o /dev/null -w %{http_code} -m 2 -X POST http://127.0.0.1:@PORT@/exec -d "{}")" = 401 ]; do sleep 0.2; done
  touch "\$0"
' "\$marker" >/dev/null 2>&1 </dev/null &
i=0
while [ ! -e "\$marker.started" ] && [ \$i -lt 100 ]; do i=\$((i+1)); sleep 0.05; done
EOS
sudo chmod 700 @HOME@/bin/execd-restart"#
        .replace("@HOME@", HOME)
        .replace("@ENV@", &env)
        .replace("@PORT@", &PORT.to_string());
    let (c, o, e) = vm.run(&restart, json!({"BEARER": bearer})).await?;
    if c != 0 {
        return Err(format!("e2b: writing execd-restart exited {c}: {o}{e}"));
    }
    let url = format!("https://{PORT}-{}.e2b.app/exec", vm.id);
    // Up when the public URL answers 401 to a caller without the bearer.
    public_ready(&vm, &url).await?;
    if let Ok((_, log, _)) = vm.run("grep -m1 listening /tmp/execd.log", json!({})).await {
        eprintln!("e2b: {}", log.trim());
    }
    eprintln!("e2b: ready in {:.1}s", t0.elapsed().as_secs_f64());
    let host = Arc::new(E2bHost {
        vm: vm.clone(),
        launch,
        url: url.clone(),
        bearer: Arc::new(bearer.clone()),
        own,
    });
    Ok(Started {
        name: name.into(),
        url,
        bearer: Some(bearer),
        work: format!("{HOME}/work"),
        caps: None,
        suites: None,
        vars: BTreeMap::from([
            ("SPOOL_STATE".into(), STATE_DIR.into()),
            ("SPOOL_JOBS".into(), JOBS_DIR.into()),
            (
                "EXECD_RESTART".into(),
                format!("sudo {HOME}/bin/execd-restart"),
            ),
        ]),
        lease: Some(Arc::new({
            let vm = vm.clone();
            move || {
                let vm = vm.clone();
                Box::pin(async move { vm.lease().await })
            }
        })),
        host: Some(host),
        own: None,
        _guard: Box::new(vm),
    })
}

/// Wait until the public URL answers `401` to a caller without the bearer: the front sees execd's port open and execd
/// is serving it. Within [`READY_WITHIN`], else the error carries what the VM can say of why: the last HTTP status,
/// execd's log and the listening sockets. A restart waits for this too, so an execd the front never sees again fails
/// the host step at once; it is never left to a client, which waits out a `502` for as long as it lasts.
async fn public_ready(vm: &Vm, url: &str) -> Result<(), String> {
    let t = Instant::now();
    loop {
        let code = curl(
            &[],
            &[
                "-o",
                "/dev/null",
                "-w",
                "%{http_code}",
                "-m",
                "5",
                "-X",
                "POST",
                url,
                "-d",
                "{}",
            ],
            None,
        )
        .await
        .unwrap_or_default();
        if code == b"401" {
            return Ok(());
        }
        if t.elapsed() > READY_WITHIN {
            let log = vm
                .run(
                    "tail -n 40 /tmp/execd.log /tmp/execd.restart.log 2>&1; ss -ltnp 2>&1 | head -20; pgrep -fa execd",
                    json!({}),
                )
                .await
                .map(|r| r.1)
                .unwrap_or_default();
            return Err(format!(
                "e2b: execd never answered 401 at {url} (last HTTP {}): {log}",
                String::from_utf8_lossy(&code)
            ));
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

/// What a `host` step does inside the VM: the execd there is a root process (started by the install
/// above), so it is signalled with `sudo`, and a new one is started with the very command that started
/// the first (same port, root, state and jobs directories and bearer), so the URL holds and the
/// ledger on the VM's tmpfs finds the jobs. Terminal keepers are execd's own binary in keeper mode.
struct E2bHost {
    vm: Arc<Vm>,
    launch: String,
    /// The public URL of execd's port.
    url: String,
    bearer: Arc<String>,
    /// The VM is one scenario's own, which may delete it.
    own: bool,
}

impl E2bHost {
    /// The server's pid is the process whose command line is exactly the binary (a keeper has
    /// arguments); its signal and a new launch, then wait for the port to answer in the VM and at the public URL.
    async fn restart(&self, signal: &str) -> Result<Value, String> {
        let script = format!(
            "pid=$(pgrep -fx {HOME}/bin/execd | head -1)\n\
             [ -n \"$pid\" ] || {{ echo 'no execd' >&2; exit 1; }}\n\
             sudo kill {signal} \"$pid\"\n\
             for i in $(seq 100); do kill -0 \"$pid\" 2>/dev/null || break; sleep 0.1; done\n\
             if kill -0 \"$pid\" 2>/dev/null; then echo 'execd did not exit' >&2; exit 1; fi\n\
             {launch}\n\
             for i in $(seq 100); do curl -s -o /dev/null -m 1 -X POST http://127.0.0.1:{PORT}/exec -d '{{}}' && break; sleep 0.1; done",
            launch = self.launch
        );
        let (c, o, e) = self
            .vm
            .run(&script, json!({"BEARER": &*self.bearer}))
            .await?;
        if c != 0 {
            return Err(format!("e2b host: exited {c}: {o}{e}"));
        }
        public_ready(&self.vm, &self.url).await?;
        Ok(json!({}))
    }
}

#[async_trait::async_trait]
impl crate::run::Host for E2bHost {
    fn actions(&self) -> &'static [&'static str] {
        if self.own {
            &[
                "restart_execd",
                "crash_execd",
                "kill_keepers",
                "delete_sandbox",
            ]
        } else {
            &["restart_execd", "crash_execd", "kill_keepers"]
        }
    }

    async fn act(&self, action: &str) -> Result<Value, String> {
        match action {
            // The backend's own delete: the VM, and with it the endpoint, are gone. Idempotent (a VM already
            // gone answers 404), and the guard's delete at the end of the cell finds nothing to do.
            "delete_sandbox" if self.own => {
                let vm = self.vm.clone();
                tokio::task::spawn_blocking(move || delete(&vm.key, &vm.id))
                    .await
                    .map_err(|e| e.to_string())?;
                Ok(json!({}))
            }
            "restart_execd" => self.restart("-HUP").await,
            "crash_execd" => self.restart("-KILL").await,
            "kill_keepers" => {
                let (_, out, _) = self
                    .vm
                    .run(
                        "pids=$(pgrep -f -- '--execd-run-as-helper keep '); \
                         for p in $pids; do sudo kill -KILL $p; done; echo $pids | wc -w",
                        json!({}),
                    )
                    .await?;
                Ok(json!({ "killed": out.trim().parse::<u64>().unwrap_or(0) }))
            }
            other => Err(format!("no host action {other:?}")),
        }
    }
}
