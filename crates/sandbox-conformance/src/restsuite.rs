//! Run execd's own test suites inside real E2B VMs, on E2B's kernel, from a template that holds the
//! toolchain, the pre-fetched dependencies and a pre-built `beyond-execd` test tree.
//!
//! Three things live here, all over the one E2B client in [`crate::e2b`] (`curl` on a stdin config, the
//! envd Connect process API, the reaper registry): building the template ([`build_template`]), running
//! suites one per VM ([`run_suites`]) and the parser of libtest's text ([`parse_libtest`]).
//!
//! The VM's tree is the repo at the template's pinned commit (`/work/pin`). A run syncs only what differs
//! from that commit (`git diff <pin>` plus untracked files, tarred, extracted with fresh mtimes so cargo
//! rebuilds exactly those crates), then `cargo test` runs in the VM's warm target directory. Every VM is
//! created through [`crate::e2b::create_vm`], so it is on the reaper's registry until it is deleted, and
//! its `Drop` deletes it; [`run_suites`] additionally lists the run's VMs afterwards and fails if any is left.
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use base64::Engine as _;
use serde_json::{Value, json};
use tokio::process::Command;

use crate::e2b::{API, create_vm, curl, curl_for};

/// The tag every VM and template of this tool carries in its metadata.
pub const MARKER: &str = "beyond-rest-e2b";
/// Where the template keeps the tree, the pin, the environment and the target directory.
const WORK: &str = "/work";
/// The most VMs at once (billing cap).
pub const MAX_PARALLEL: usize = 4;
/// Each VM's lifetime is [`crate::e2b::LIFETIME_SECS`] (25 min), under the 30 minute cap.
const SUITE_DEADLINE: Duration = Duration::from_secs(crate::e2b::LIFETIME_SECS - 120);

const ENV_SH: &str = "export PATH=/usr/local/cargo/bin:$PATH RUSTUP_HOME=/usr/local/rustup \
CARGO_HOME=/work/cargo CARGO_TARGET_DIR=/work/target CARGO_PROFILE_DEV_DEBUG=0 \
CARGO_PROFILE_TEST_DEBUG=0 CARGO_TERM_COLOR=never RUSTC_WRAPPER= TERM=dumb\n";

fn sh_quote(s: &str) -> String {
    format!("'{}'", s.replace('\'', "'\\''"))
}

async fn sh(dir: &Path, cmd: &str, args: &[&str]) -> Result<Vec<u8>, String> {
    let out = Command::new(cmd)
        .args(args)
        .current_dir(dir)
        .output()
        .await
        .map_err(|e| format!("{cmd}: {e}"))?;
    if !out.status.success() {
        return Err(format!(
            "{cmd} {}: {}",
            args.join(" "),
            String::from_utf8_lossy(&out.stderr).trim()
        ));
    }
    Ok(out.stdout)
}

// ---- API helpers ----------------------------------------------------------------------------

async fn api_json(
    key: &str,
    method: &str,
    path: &str,
    body: Option<&Value>,
) -> Result<Value, String> {
    let url = format!("{API}{path}");
    let mut args = vec!["-X", method, url.as_str()];
    let b;
    if let Some(v) = body {
        b = v.to_string();
        args.extend(["-d", b.as_str()]);
    }
    let out = curl(
        &[("X-API-Key", key), ("Content-Type", "application/json")],
        &args,
        None,
    )
    .await?;
    if out.is_empty() {
        return Ok(Value::Null);
    }
    let v: Value = serde_json::from_slice(&out)
        .map_err(|e| format!("{path}: {e}: {}", String::from_utf8_lossy(&out)))?;
    if v.get("code").is_some() && v.get("message").is_some() {
        return Err(format!("{method} {path}: {v}"));
    }
    Ok(v)
}

/// The running sandboxes that carry this tool's marker in their metadata: (id, run id).
pub async fn list_ours(key: &str) -> Result<Vec<(String, String)>, String> {
    let v = api_json(key, "GET", "/sandboxes", None).await?;
    Ok(v.as_array()
        .map(|a| {
            a.iter()
                .filter_map(|s| {
                    let run = s["metadata"][MARKER].as_str()?;
                    Some((s["sandboxID"].as_str()?.to_string(), run.to_string()))
                })
                .collect()
        })
        .unwrap_or_default())
}

/// Delete the running sandboxes this tool made: every one, or with `orphans_only` only those whose run (the
/// `<pid>-<time>` in their metadata) has no live process on this host, so a run never deletes a sibling's VMs.
/// Returns the ids it deleted.
pub async fn kill_ours(key: &str, orphans_only: bool) -> Result<Vec<String>, String> {
    let mut gone = vec![];
    for (id, run) in list_ours(key).await? {
        let alive = run
            .split('-')
            .next()
            .is_some_and(|pid| Path::new(&format!("/proc/{pid}")).exists());
        if orphans_only && alive {
            continue;
        }
        crate::e2b::delete_sandbox(key, &id);
        gone.push(id);
    }
    Ok(gone)
}

// ---- the template ---------------------------------------------------------------------------

#[derive(Debug)]
pub struct BuildReport {
    pub template_id: String,
    pub pin: String,
    pub cpu: u32,
    pub memory_mb: u32,
    pub secs: f64,
}

/// Build (or rebuild) the template `name` from the repo at `repo`'s HEAD: Debian with the pinned Rust
/// toolchain, `sudo` and `rg`, the tree at HEAD, and `cargo test -p beyond-execd --no-run` run once so the
/// dependencies and every test binary are in the image's target directory.
pub async fn build_template(
    key: &str,
    repo: &Path,
    name: &str,
    cpu: u32,
    memory_mb: u32,
) -> Result<BuildReport, String> {
    let t0 = Instant::now();
    let toolchain = std::fs::read_to_string(repo.join("crates/job-client-ffi/toolchain"))
        .map_err(|e| format!("crates/job-client-ffi/toolchain: {e}"))?
        .trim()
        .to_string();
    let pin = String::from_utf8_lossy(&sh(repo, "git", &["rev-parse", "HEAD"]).await?)
        .trim()
        .to_string();

    // The layer: a tar.gz holding `src.tgz`, the tree at the pin.
    let tmp = tempfile::tempdir().map_err(|e| e.to_string())?;
    let src = tmp.path().join("src.tgz");
    sh(
        repo,
        "git",
        &[
            "archive",
            "--format=tar.gz",
            "-o",
            src.to_str().unwrap(),
            "HEAD",
        ],
    )
    .await?;
    let layer = tmp.path().join("layer.tgz");
    sh(
        tmp.path(),
        "tar",
        &["-czf", layer.to_str().unwrap(), "src.tgz"],
    )
    .await?;
    let hash = {
        use sha2::{Digest, Sha256};
        hex::encode(Sha256::digest(
            std::fs::read(&layer).map_err(|e| e.to_string())?,
        ))
    };

    let created = api_json(
        key,
        "POST",
        "/v3/templates",
        Some(&json!({"name": name, "cpuCount": cpu, "memoryMB": memory_mb})),
    )
    .await?;
    let (Some(tid), Some(bid)) = (created["templateID"].as_str(), created["buildID"].as_str())
    else {
        return Err(format!("template not created: {created}"));
    };
    eprintln!("template {name}: id {tid} build {bid} (pin {pin}, {cpu} vCPU, {memory_mb} MiB)");

    let up = api_json(key, "GET", &format!("/templates/{tid}/files/{hash}"), None).await?;
    if up["present"].as_bool() != Some(true) {
        let url = up["url"].as_str().ok_or("no upload url")?.to_string();
        let hdrs: Vec<(String, String)> = up["headers"]
            .as_object()
            .map(|m| {
                m.iter()
                    .map(|(k, v)| (k.clone(), v.as_str().unwrap_or("").to_string()))
                    .collect()
            })
            .unwrap_or_default();
        let hdr_refs: Vec<(&str, &str)> =
            hdrs.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
        // `-T` sends no content type: the signed URL covers none.
        curl_for(
            600,
            &hdr_refs,
            &["-f", "-T", layer.to_str().unwrap(), &url],
            None,
        )
        .await?;
    }

    let setup = format!(
        "id user >/dev/null 2>&1 || useradd -m -s /bin/bash user; \
         mkdir -p {WORK}/ai {WORK}/cargo {WORK}/target; \
         echo 'user ALL=(ALL) NOPASSWD:ALL' > /etc/sudoers.d/user; chmod 440 /etc/sudoers.d/user; \
         tar -xzf {WORK}/src.tgz -C {WORK}/ai && rm {WORK}/src.tgz; \
         echo {pin} > {WORK}/pin; printf %s {env} > {WORK}/env.sh; \
         chown -R user:user {WORK}",
        env = sh_quote(ENV_SH)
    );
    let steps = json!([
        {"type": "USER", "args": ["root"]},
        {"type": "RUN", "args": [
            "mkdir -p /work && apt-get update && apt-get install -y --no-install-recommends \
             sudo ripgrep procps curl ca-certificates tar xz-utils iproute2 && rm -rf /var/lib/apt/lists/*"]},
        {"type": "COPY", "args": ["src.tgz", format!("{WORK}/src.tgz")], "filesHash": hash},
        {"type": "RUN", "args": [setup]},
        {"type": "USER", "args": ["user"]},
        {"type": "RUN", "args": [format!(
            ". {WORK}/env.sh && cd {WORK}/ai && cargo test -p beyond-execd --no-run")]},
    ]);
    api_json(
        key,
        "POST",
        &format!("/v2/templates/{tid}/builds/{bid}"),
        Some(&json!({"fromImage": format!("rust:{toolchain}-bookworm"), "steps": steps})),
    )
    .await?;

    let mut off = 0usize;
    loop {
        tokio::time::sleep(Duration::from_secs(5)).await;
        let st = api_json(
            key,
            "GET",
            &format!("/templates/{tid}/builds/{bid}/status?logsOffset={off}&limit=100"),
            None,
        )
        .await?;
        for e in st["logEntries"].as_array().into_iter().flatten() {
            off += 1;
            let m = e["message"].as_str().unwrap_or("");
            if !m.trim().is_empty() && !m.contains("Compiling") && !m.contains("Download") {
                eprintln!("  build: {}", m.trim_end());
            }
        }
        match st["status"].as_str() {
            Some("ready") => break,
            Some("error") => return Err(format!("template build failed: {}", st["reason"])),
            _ => {}
        }
        if t0.elapsed() > Duration::from_secs(3600) {
            return Err("template build took over an hour".into());
        }
    }
    Ok(BuildReport {
        template_id: tid.into(),
        pin,
        cpu,
        memory_mb,
        secs: t0.elapsed().as_secs_f64(),
    })
}

// ---- libtest ---------------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, serde::Serialize)]
pub struct TestRow {
    pub suite: String,
    pub name: String,
    /// `ok`, `FAILED`, `ignored` or `skipped` (the test passed by printing `SKIPPED:`).
    pub status: String,
    pub why: String,
}

/// Parse `cargo test ... -- --show-output` text. Suite = the `Running tests/<x>.rs` header above the line.
pub fn parse_libtest(text: &str) -> Vec<TestRow> {
    let mut rows: Vec<TestRow> = vec![];
    let mut suite = String::new();
    let mut blocks: BTreeMap<(String, String), String> = BTreeMap::new();
    let mut cur: Option<(String, String)> = None;
    for line in text.lines() {
        if let Some(rest) = line.trim_start().strip_prefix("Running ") {
            let p = rest.split_whitespace().next().unwrap_or("");
            suite = Path::new(p)
                .file_stem()
                .map(|s| s.to_string_lossy().into_owned())
                .unwrap_or_default();
            cur = None;
            continue;
        }
        if let Some(n) = line
            .strip_prefix("---- ")
            .and_then(|r| r.strip_suffix(" stdout ----"))
        {
            cur = Some((suite.clone(), n.to_string()));
            continue;
        }
        if let Some((n, st)) = line
            .strip_prefix("test ")
            .and_then(|rest| rest.rsplit_once(" ... "))
        {
            let st = st.split_whitespace().next().unwrap_or("");
            if matches!(st, "ok" | "FAILED" | "ignored") {
                rows.push(TestRow {
                    suite: suite.clone(),
                    name: n.to_string(),
                    status: st.to_string(),
                    why: String::new(),
                });
                cur = None;
                continue;
            }
        }
        if line == "failures:" || line == "successes:" || line.starts_with("test result:") {
            // `failures:` lists names after the blocks; a block ends here.
            if line.starts_with("test result:") || line == "failures:" || line == "successes:" {
                cur = None;
            }
            continue;
        }
        if let Some(k) = &cur {
            let b = blocks.entry(k.clone()).or_default();
            b.push_str(line);
            b.push('\n');
        }
    }
    for r in &mut rows {
        if let Some(b) = blocks.get(&(r.suite.clone(), r.name.clone())) {
            let b = b.trim();
            if r.status == "ok" {
                if let Some(l) = b.lines().find(|l| l.contains("SKIPPED:")) {
                    r.status = "skipped".into();
                    r.why = l.trim().to_string();
                }
            } else {
                r.why = b.chars().take(3000).collect();
            }
        }
    }
    rows
}

// ---- running suites --------------------------------------------------------------------------

#[derive(Debug, serde::Serialize)]
pub struct SuiteReport {
    pub suite: String,
    pub sandbox: String,
    pub template: String,
    pub pin: String,
    /// Seconds from the create call to the first command answered.
    pub vm_start_s: f64,
    pub synced_files: usize,
    pub sync_s: f64,
    pub build_s: f64,
    /// A second, no-op build in the same VM (`--probe-warm`), else 0.
    pub rebuild_s: f64,
    pub test_s: f64,
    pub total_s: f64,
    pub exit: i64,
    pub infra_error: Option<String>,
    pub tests: Vec<TestRow>,
}

pub struct RunOpts {
    pub repo: PathBuf,
    pub template: String,
    pub run_id: String,
    pub test_args: Vec<String>,
    pub verbose: bool,
    /// After the build, build again (a no-op) and record how long that took: the cost of a VM's cold disk.
    pub probe_warm: bool,
}

fn want_line(l: &str, verbose: bool) -> bool {
    verbose || {
        let t = l.trim_start();
        !(t.starts_with("Compiling ")
            || t.starts_with("Downloading ")
            || t.starts_with("Downloaded ")
            || t.starts_with("Fresh ")
            || t.starts_with("Locking ")
            || t.starts_with("Updating "))
    }
}

/// Run each suite (`--test <suite>` of `beyond-execd`) in a VM of its own, at most `parallel` at once (and at
/// most [`MAX_PARALLEL`]). Returns every suite's report; each VM is deleted when its suite ends, and the
/// run's VMs are listed afterwards: any left is an error.
pub async fn run_suites(
    key: &str,
    suites: &[String],
    parallel: usize,
    opts: Arc<RunOpts>,
) -> Result<Vec<SuiteReport>, String> {
    let sem = Arc::new(tokio::sync::Semaphore::new(parallel.clamp(1, MAX_PARALLEL)));
    let mut set = tokio::task::JoinSet::new();
    for s in suites {
        let (s, key, opts, sem) = (s.clone(), key.to_string(), opts.clone(), sem.clone());
        set.spawn(async move {
            let _permit = sem.acquire().await.expect("semaphore open");
            run_suite(&key, &s, &opts).await
        });
    }
    let mut out = vec![];
    while let Some(r) = set.join_next().await {
        out.push(r.map_err(|e| format!("suite task: {e}"))?);
    }
    out.sort_by(|a, b| a.suite.cmp(&b.suite));
    // Verify the teardown: the API's own list of running sandboxes, filtered by this run's marker.
    let mut left = vec![];
    for _ in 0..10 {
        left = list_ours(key)
            .await?
            .into_iter()
            .filter(|(_, r)| *r == opts.run_id)
            .map(|(i, _)| i)
            .collect();
        if left.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    if !left.is_empty() {
        for id in &left {
            crate::e2b::delete_sandbox(key, id);
        }
        return Err(format!(
            "sandboxes left running after the run: {left:?} (deleted now)"
        ));
    }
    eprintln!(
        "teardown verified: no sandbox of run {} is running",
        opts.run_id
    );
    Ok(out)
}

async fn run_suite(key: &str, suite: &str, o: &RunOpts) -> SuiteReport {
    let t0 = Instant::now();
    let mut rep = SuiteReport {
        suite: suite.into(),
        sandbox: String::new(),
        template: o.template.clone(),
        pin: String::new(),
        vm_start_s: 0.0,
        synced_files: 0,
        sync_s: 0.0,
        build_s: 0.0,
        rebuild_s: 0.0,
        test_s: 0.0,
        total_s: 0.0,
        exit: -1,
        infra_error: None,
        tests: vec![],
    };
    if let Err(e) = run_suite_inner(key, suite, o, &mut rep).await {
        eprintln!("[{suite}] infra error: {e}");
        rep.infra_error = Some(e);
    }
    rep.total_s = t0.elapsed().as_secs_f64();
    rep
}

async fn run_suite_inner(
    key: &str,
    suite: &str,
    o: &RunOpts,
    rep: &mut SuiteReport,
) -> Result<(), String> {
    let t0 = Instant::now();
    let vm = create_vm(key, &o.template, json!({MARKER: o.run_id})).await?;
    rep.sandbox = vm.id.clone();
    // The first command answers once envd is up (a fresh VM refuses for a moment).
    let mut pin = String::new();
    for _ in 0..60 {
        match vm.run_for(30, &format!("cat {WORK}/pin"), json!({})).await {
            Ok((0, out, _)) => {
                pin = out.trim().to_string();
                break;
            }
            Ok((c, _, e)) => return Err(format!("{WORK}/pin missing (exit {c}): {e}")),
            Err(_) => tokio::time::sleep(Duration::from_secs(1)).await,
        }
    }
    if pin.is_empty() {
        return Err("envd never answered".into());
    }
    rep.pin = pin.clone();
    rep.vm_start_s = t0.elapsed().as_secs_f64();
    eprintln!("[{suite}] VM {} up in {:.1}s", vm.id, rep.vm_start_s);

    // Sync: what differs from the pin, as a tar extracted with fresh mtimes.
    let t1 = Instant::now();
    let (n, tgz) = delta_tar(&o.repo, &pin).await?;
    rep.synced_files = n;
    if let Some(p) = tgz.as_ref() {
        vm.upload(p.path(), &format!("{WORK}/delta.tgz")).await?;
    }
    let deleted = deleted_files(&o.repo, &pin).await?;
    let apply = format!(
        "set -e; cd {WORK}/ai; {}{}",
        if tgz.is_some() {
            format!("tar -xmzf {WORK}/delta.tgz; ")
        } else {
            String::new()
        },
        deleted
            .iter()
            .map(|f| format!("rm -f -- {}; ", sh_quote(f)))
            .collect::<String>()
    );
    let (c, so, se) = vm.run_for(120, &apply, json!({})).await?;
    if c != 0 {
        return Err(format!("sync exited {c}: {so}{se}"));
    }
    rep.sync_s = t1.elapsed().as_secs_f64();

    // The run: build, then test, in the background; polled so a long run is never one long HTTP call.
    let targs: String = o
        .test_args
        .iter()
        .map(|a| sh_quote(a))
        .collect::<Vec<_>>()
        .join(" ");
    let script = format!(
        ". {WORK}/env.sh; cd {WORK}/ai\n\
         s=$(date +%s.%N)\n\
         cargo test -p beyond-execd --test {suite} --no-run > {WORK}/run.log 2>&1; rc=$?\n\
         b=$(date +%s.%N)\n\
         {probe}\
         if [ $rc = 0 ]; then echo '=== tests' >> {WORK}/run.log; \
         cargo test -p beyond-execd --test {suite} -- --show-output {targs} >> {WORK}/run.log 2>&1; rc=$?; fi\n\
         e=$(date +%s.%N)\n\
         echo \"$rc $s $b $e $w\" > {WORK}/done\n",
        probe = if o.probe_warm {
            format!(
                "w0=$(date +%s.%N); cargo test -p beyond-execd --test {suite} --no-run >/dev/null 2>&1; \
                 w=$(awk -v a=$(date +%s.%N) -v b=$w0 'BEGIN{{print a-b}}')\n"
            )
        } else {
            "w=0\n".into()
        }
    );
    let launch = format!(
        "cat > {WORK}/run.sh <<'EOS'\n{script}EOS\n\
         rm -f {WORK}/done; setsid nohup bash {WORK}/run.sh >/dev/null 2>&1 </dev/null &\nsleep 0.2"
    );
    let (c, so, se) = vm.run_for(30, &launch, json!({})).await?;
    if c != 0 {
        return Err(format!("launch exited {c}: {so}{se}"));
    }
    let mut off = 0usize;
    let mut log: Vec<u8> = vec![];
    let mut tail = String::new();
    let done = loop {
        tokio::time::sleep(Duration::from_secs(3)).await;
        let poll = format!(
            "tail -c +{} {WORK}/run.log 2>/dev/null | base64 -w0; echo; cat {WORK}/done 2>/dev/null || true",
            off + 1
        );
        let (_, out, _) = match vm.run_for(30, &poll, json!({})).await {
            Ok(r) => r,
            Err(e) => {
                eprintln!("[{suite}] poll: {e}");
                if t0.elapsed() > SUITE_DEADLINE {
                    return Err("the suite outlived its deadline".into());
                }
                continue;
            }
        };
        let mut it = out.splitn(2, '\n');
        let chunk = base64::engine::general_purpose::STANDARD
            .decode(it.next().unwrap_or("").trim())
            .unwrap_or_default();
        off += chunk.len();
        tail.push_str(&String::from_utf8_lossy(&chunk));
        while let Some(i) = tail.find('\n') {
            let l: String = tail.drain(..=i).collect();
            if want_line(&l, o.verbose) {
                eprint!("[{suite}] {l}");
            }
        }
        log.extend(chunk);
        let d = it.next().unwrap_or("").trim().to_string();
        if !d.is_empty() {
            break d;
        }
        if t0.elapsed() > SUITE_DEADLINE {
            return Err(
                "the suite outlived its deadline (the VM's lifetime is shorter than the cap)"
                    .into(),
            );
        }
    };
    let f: Vec<&str> = done.split_whitespace().collect();
    if f.len() != 5 {
        return Err(format!("done file: {done:?}"));
    }
    let num = |i: usize| f[i].parse::<f64>().unwrap_or(0.0);
    rep.exit = f[0].parse().unwrap_or(-1);
    rep.rebuild_s = num(4);
    rep.build_s = num(2) - num(1);
    rep.test_s =
        if num(3) > num(2) && rep.exit != -1 && String::from_utf8_lossy(&log).contains("=== tests")
        {
            num(3) - num(2) - num(4)
        } else {
            0.0
        };
    let text = String::from_utf8_lossy(&log).into_owned();
    let tests_part = text.split("=== tests").nth(1).unwrap_or("");
    rep.tests = parse_libtest(tests_part);
    for r in &mut rep.tests {
        if r.suite.is_empty() {
            r.suite = suite.into();
        }
    }
    if !rep.tests.is_empty() && rep.exit != 0 && !rep.tests.iter().any(|t| t.status == "FAILED") {
        // The binary died (an OOM kill, a crash) with no test failed: the tests it never finished are not
        // a pass, and the run is red. One row says so, with the log's last lines.
        rep.tests.push(TestRow {
            suite: suite.into(),
            name: "(the test binary did not finish)".into(),
            status: "FAILED".into(),
            why: format!(
                "cargo exited {}: {}",
                rep.exit,
                text.lines()
                    .rev()
                    .take(6)
                    .collect::<Vec<_>>()
                    .into_iter()
                    .rev()
                    .collect::<Vec<_>>()
                    .join(" / ")
            ),
        });
    }
    if rep.tests.is_empty() && rep.exit != 0 {
        // A build failure: keep its tail as the why.
        return Err(format!(
            "cargo exited {} before any test ran: {}",
            rep.exit,
            text.lines()
                .rev()
                .take(25)
                .collect::<Vec<_>>()
                .into_iter()
                .rev()
                .collect::<Vec<_>>()
                .join("\n")
        ));
    }
    Ok(())
}

/// Files that differ from `pin` in the worktree (tracked changes, staged or not, and untracked files), as a
/// tar.gz made from a list; `None` when nothing differs.
async fn delta_tar(
    repo: &Path,
    pin: &str,
) -> Result<(usize, Option<tempfile::NamedTempFile>), String> {
    let changed = sh(
        repo,
        "git",
        &[
            "diff",
            "--name-only",
            "--no-renames",
            "--diff-filter=ACMRT",
            "-z",
            pin,
        ],
    )
    .await?;
    let untracked = sh(repo, "git", &["ls-files", "-o", "--exclude-standard", "-z"]).await?;
    let mut list: Vec<u8> = vec![];
    let mut n = 0;
    for f in changed
        .split(|b| *b == 0)
        .chain(untracked.split(|b| *b == 0))
    {
        if f.is_empty() {
            continue;
        }
        let p = String::from_utf8_lossy(f);
        if repo.join(p.as_ref()).is_file() {
            list.extend(f);
            list.push(0);
            n += 1;
        }
    }
    if n == 0 {
        return Ok((0, None));
    }
    let lf = tempfile::NamedTempFile::new().map_err(|e| e.to_string())?;
    std::fs::write(lf.path(), &list).map_err(|e| e.to_string())?;
    let out = tempfile::NamedTempFile::new().map_err(|e| e.to_string())?;
    sh(
        repo,
        "tar",
        &[
            "-czf",
            out.path().to_str().unwrap(),
            "--null",
            "-T",
            lf.path().to_str().unwrap(),
        ],
    )
    .await?;
    Ok((n, Some(out)))
}

async fn deleted_files(repo: &Path, pin: &str) -> Result<Vec<String>, String> {
    let out = sh(
        repo,
        "git",
        &[
            "diff",
            "--name-only",
            "--no-renames",
            "--diff-filter=D",
            "-z",
            pin,
        ],
    )
    .await?;
    Ok(out
        .split(|b| *b == 0)
        .filter(|f| !f.is_empty())
        .map(|f| String::from_utf8_lossy(f).into_owned())
        .collect())
}

// ---- the report ------------------------------------------------------------------------------

/// A markdown report: a timing table, then every test, with the host's result beside E2B's when `host` is given.
pub fn markdown(reports: &[SuiteReport], host: &[TestRow]) -> String {
    markdown_for("E2B", reports, host)
}

/// [`markdown`] for another provider (`Fargate`): its name heads the report and the provider column.
pub fn markdown_for(provider: &str, reports: &[SuiteReport], host: &[TestRow]) -> String {
    let hostmap: BTreeMap<(&str, &str), &TestRow> = host
        .iter()
        .map(|r| ((r.suite.as_str(), r.name.as_str()), r))
        .collect();
    let mut s = format!("# execd REST suites on {provider}\n\n");
    s.push_str("| suite | VM start | sync (files) | build | tests | total | pass | fail | skipped |\n|---|---|---|---|---|---|---|---|---|\n");
    for r in reports {
        let c = |st: &str| r.tests.iter().filter(|t| t.status == st).count();
        s.push_str(&format!(
            "| {} | {:.1}s | {:.1}s ({}) | {:.1}s | {:.1}s | {:.1}s | {} | {} | {} |\n",
            r.suite,
            r.vm_start_s,
            r.sync_s,
            r.synced_files,
            r.build_s,
            r.test_s,
            r.total_s,
            c("ok"),
            c("FAILED"),
            c("skipped")
        ));
    }
    s.push('\n');
    for r in reports {
        if let Some(e) = &r.infra_error {
            s.push_str(&format!("**{}: infrastructure error**: {e}\n\n", r.suite));
        }
    }
    s.push_str(&format!(
        "| suite | test | {provider} | host | note |\n|---|---|---|---|---|\n"
    ));
    for r in reports {
        for t in &r.tests {
            let h = hostmap.get(&(t.suite.as_str(), t.name.as_str()));
            let hs = h.map(|h| h.status.as_str()).unwrap_or("-");
            let note = if t.status == "FAILED" && hs == "ok" {
                &format!("FINDING: green on host, red on {provider}")
            } else if t.status == "skipped" {
                &format!("skipped on {provider}")
            } else {
                ""
            };
            let why = t.why.lines().next().unwrap_or("").replace('|', "\\|");
            s.push_str(&format!(
                "| {} | {} | {} | {} | {} {} |\n",
                t.suite, t.name, t.status, hs, note, why
            ));
        }
    }
    s
}
