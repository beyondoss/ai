//! `EXECD_CGROUP_PARENT`: everything execd starts for a caller is born under the named cgroup, and
//! none of it in execd's own; execd refuses to start on a cgroup it cannot use; and a protected
//! execd (a lowered `oom_score_adj`) hands none of its protection on. With `EXECD_CGROUP_MEMORY` a command
//! and a job say whether they ran out of memory, and everything still starts there. Runs execd as root (the CI's
//! and this host's `sudo -n`) and fails when it cannot: a test that lacks its environment never
//! skips. Red under `mut_unfenced_left_outside`, `mut_oom_score_inherited` and `mut_oom_blames_next`.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use base64::Engine as _;
use serde_json::{Value, json};
use support::Execd;
use support::http::{post, send};
use tokio::io::AsyncWriteExt as _;

fn sudo(script: &str) -> bool {
    Command::new("sudo")
        .args(["-n", "sh", "-c", script])
        .status()
        .unwrap()
        .success()
}

/// A cgroup of the test's own, removed with whatever is left in it.
struct Parent(PathBuf);

impl Parent {
    fn new() -> Self {
        static N: AtomicUsize = AtomicUsize::new(0);
        let dir = PathBuf::from(format!(
            "/sys/fs/cgroup/execd-parent-{}-{}",
            std::process::id(),
            N.fetch_add(1, Ordering::Relaxed)
        ));
        assert!(
            sudo(&format!("mkdir {}", dir.display())),
            "cannot make {dir:?}"
        );
        Self(dir)
    }

    /// One whose processes have 64 MiB between them, as a sandbox's have its memory. Its children are not
    /// counted: that is for execd to turn on.
    fn small() -> Self {
        let p = Self::new();
        assert!(sudo(&format!(
            "echo +memory > /sys/fs/cgroup/cgroup.subtree_control; echo 64M > {0}/memory.max; \
             [ ! -e {0}/memory.swap.max ] || echo 0 > {0}/memory.swap.max",
            p.path()
        )));
        p
    }

    fn path(&self) -> &str {
        self.0.to_str().unwrap()
    }

    /// As `/proc/<pid>/cgroup` names it.
    fn rel(&self) -> String {
        format!("0::/{}", self.0.file_name().unwrap().to_str().unwrap())
    }
}

impl Parent {
    /// Where what has no cgroup of its own is born.
    fn shared(&self) -> String {
        format!("{}/execd-shared", self.rel())
    }
}

impl Drop for Parent {
    fn drop(&mut self) {
        let d = self.0.display();
        let _ = sudo(&format!(
            "echo 1 > {d}/cgroup.kill; for i in $(seq 200); do rmdir {d}/*/ 2>/dev/null; rmdir {d} && exit 0; sleep 0.01; done"
        ));
    }
}

/// `sh`, `tar` and `mkdir` wrappers that note where they were born before running the real one.
fn fakes() -> (tempfile::TempDir, PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    std::fs::set_permissions(
        dir.path(),
        std::os::unix::fs::PermissionsExt::from_mode(0o755),
    )
    .unwrap();
    let log = dir.path().join("born");
    std::fs::write(&log, "").unwrap();
    std::fs::set_permissions(&log, std::os::unix::fs::PermissionsExt::from_mode(0o666)).unwrap();
    for name in ["sh", "tar", "mkdir"] {
        let real = ["/usr/bin", "/bin"]
            .iter()
            .map(|d| format!("{d}/{name}"))
            .find(|p| Path::new(p).exists())
            .unwrap();
        let script = format!(
            "#!/bin/sh\nread -r c < /proc/self/cgroup\nread -r o < /proc/self/oom_score_adj\necho \"{name} $c $o\" >> {}\nexec {real} \"$@\"\n",
            log.display()
        );
        let p = dir.path().join(name);
        std::fs::write(&p, script).unwrap();
        std::fs::set_permissions(&p, std::os::unix::fs::PermissionsExt::from_mode(0o755)).unwrap();
    }
    (dir, log)
}

/// execd as root under `parent`, protected from the OOM killer as a deployment would have it.
fn start(parent: &Parent, fake: &Path, settings: &[(&str, &str)]) -> Execd {
    let prelude = format!(
        "echo -999 > /proc/self/oom_score_adj; PATH={}:$PATH exec \"$0\"",
        fake.display()
    );
    let mut all = vec![("EXECD_CGROUP_PARENT", parent.path())];
    all.extend_from_slice(settings);
    Execd::start_as_root_with(None, &["sh", "-c", &prelude], &all, &[])
}

/// Where a process says it is: its cgroup line and its `oom_score_adj`.
const WHERE: &str = "cat /proc/self/cgroup /proc/self/oom_score_adj";

fn assert_born(what: &str, said: &str, parent: &Parent, job: bool) {
    let mut lines = said.lines().map(str::trim).filter(|l| !l.is_empty());
    let cgroup = lines.next().unwrap_or_default();
    let want = if job {
        format!("{}/job-", parent.rel())
    } else {
        parent.shared()
    };
    let ok = if job {
        cgroup.starts_with(&want)
    } else {
        cgroup == want
    };
    assert!(ok, "{what} was born in {cgroup:?}, not {want:?}: {said:?}");
    assert_eq!(lines.next(), Some("0"), "{what}'s oom_score_adj: {said:?}");
}

/// The `/proc` directory of every process whose command line holds `args`.
fn processes(args: &str) -> Vec<PathBuf> {
    std::fs::read_dir("/proc")
        .unwrap()
        .flatten()
        .map(|p| p.path())
        .filter(|p| {
            let cmd = std::fs::read(p.join("cmdline")).unwrap_or_default();
            String::from_utf8_lossy(&cmd).contains(args)
        })
        .collect()
}

fn b64(v: &Value) -> String {
    String::from_utf8(
        base64::engine::general_purpose::STANDARD
            .decode(v.as_str().unwrap_or_default())
            .unwrap(),
    )
    .unwrap()
}

async fn job_output(addr: SocketAddr, id: &str) -> String {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let a = post(
            addr,
            &[],
            &json!({"command":"true","job":{"op":"read","scope":"s","id":id,"offset":0,"max":1 << 16}}),
        )
        .await;
        assert_eq!(a.status, 200, "{}", String::from_utf8_lossy(&a.body));
        let text = b64(&a.json()["data"]).replace('\r', "");
        if text.lines().count() >= 2 {
            return text;
        }
        assert!(Instant::now() < deadline, "job {id} said {text:?}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn rest(addr: SocketAddr, method: &str, path: &str, body: &[u8]) -> (u16, Vec<u8>) {
    let a = send(addr, method, path, &[], body).await;
    (a.status, a.body)
}

#[tokio::test]
async fn everything_execd_starts_is_born_under_the_named_parent() {
    // Counted or not, everything starts, and in the same places.
    for memory in ["0", "1"] {
        everything_is_born_under(&[("EXECD_CGROUP_MEMORY", memory)]).await;
    }
}

async fn everything_is_born_under(settings: &[(&str, &str)]) {
    let parent = Parent::small();
    let (fake, born) = fakes();
    let e = start(&parent, fake.path(), settings);
    let addr = SocketAddr::V4(e.addr);

    let one = post(addr, &[], &json!({"command":"sh","args":["-c",WHERE]})).await;
    assert_born("a one-shot", &b64(&one.json()["stdout"]), &parent, true);

    let streamed = post(
        addr,
        &[],
        &json!({"command":"sh","args":["-c",WHERE],"stream":true}),
    )
    .await;
    let said: String = streamed
        .frames()
        .iter()
        .filter_map(|f| f.get("stdout"))
        .map(b64)
        .collect();
    assert_born("a streamed command", &said, &parent, true);

    for (id, pty) in [
        ("plain", None),
        ("term", Some(json!({"cols":80,"rows":24}))),
    ] {
        let mut op = json!({"op":"start","scope":"s","id":id,"hold":false});
        if let Some(p) = pty {
            op["pty"] = p;
        }
        let script = format!("{WHERE}; sleep 30");
        let a = post(
            addr,
            &[],
            &json!({"command":"sh","args":["-c",script],"job":op}),
        )
        .await;
        assert_eq!(a.status, 200, "{}", String::from_utf8_lossy(&a.body));
        assert_born(id, &job_output(addr, id).await, &parent, true);
    }
    // The terminal's keeper is a process of the job's, in the job's cgroup, not in execd's.
    let keepers: Vec<String> = processes("\0--execd-run-as-helper\0keep\0")
        .into_iter()
        .filter_map(|p| std::fs::read_to_string(p.join("cgroup")).ok())
        .filter(|c| c.starts_with(&parent.rel()))
        .collect();
    assert_eq!(keepers.len(), 1, "{keepers:?}");
    assert!(keepers[0].contains("/job-"), "{keepers:?}");

    // The file and archive helpers: an archive written (`mkdir`, `tar -x`, the apply's `sh`) and read (`tar -c`).
    let work = tempfile::tempdir().unwrap();
    std::fs::write(work.path().join("a"), "x").unwrap();
    let (status, tar) = rest(
        addr,
        "GET",
        &format!("/v1/files/archive?path={}", work.path().display()),
        b"",
    )
    .await;
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&tar));
    let into = work.path().join("into");
    let (status, body) = rest(
        addr,
        "PUT",
        &format!("/v1/files/archive?path={}", into.display()),
        &tar,
    )
    .await;
    assert_eq!(status, 204, "{}", String::from_utf8_lossy(&body));
    let text = std::fs::read_to_string(&born).unwrap();
    let lines: Vec<&str> = text.lines().collect();
    for name in ["tar", "mkdir", "sh"] {
        assert!(
            lines.iter().any(|l| l.starts_with(name)),
            "no {name} ran: {text}"
        );
    }
    for l in &lines {
        // A command's `sh` is in its job's cgroup; a helper is in the shared one. None is in the parent itself.
        let mut f = l.split(' ');
        let (_, cgroup, oom) = (f.next(), f.next().unwrap(), f.next().unwrap());
        assert!(
            cgroup.starts_with(&format!("{}/job-", parent.rel())) || cgroup == parent.shared(),
            "born elsewhere: {l}"
        );
        assert_eq!(oom, "0", "inherited execd's oom_score_adj: {l}");
    }

    // execd itself keeps its protection and stays outside: the reset is each child's own.
    let mine = std::fs::read_to_string(format!("/proc/{}/oom_score_adj", e.pid())).unwrap();
    assert_eq!(mine.trim(), "-999");
    let at = std::fs::read_to_string(format!("/proc/{}/cgroup", e.pid())).unwrap();
    assert!(!at.starts_with(&parent.rel()), "{at}");
}

#[tokio::test]
async fn the_run_as_file_helper_is_born_under_the_named_parent() {
    let parent = Parent::new();
    let (fake, _) = fakes();
    let e = start(&parent, fake.path(), &[("EXECD_RUN_AS", "nobody")]);
    let addr = SocketAddr::V4(e.addr);
    // A write whose body has not all arrived holds the helper where it can be looked at.
    let work = tempfile::tempdir().unwrap();
    std::fs::set_permissions(
        work.path(),
        std::os::unix::fs::PermissionsExt::from_mode(0o777),
    )
    .unwrap();
    let head = format!(
        "PUT /v1/files?path={}/f HTTP/1.1\r\nHost: x\r\nContent-Length: 10\r\n\r\nabc",
        work.path().display()
    );
    let mut sock = tokio::net::TcpStream::connect(addr).await.unwrap();
    sock.write_all(head.as_bytes()).await.unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    let helper = loop {
        let found = processes("\0--execd-run-as-helper\0fs\0")
            .into_iter()
            .find(|p| {
                std::fs::read_to_string(p.join("cgroup"))
                    .is_ok_and(|c| c.starts_with(&parent.rel()))
            });
        if let Some(p) = found {
            break p;
        }
        assert!(Instant::now() < deadline, "no file helper under the parent");
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    let cgroup = std::fs::read_to_string(helper.join("cgroup")).unwrap();
    assert_eq!(cgroup.trim(), parent.shared(), "the helper's cgroup");
    let oom = std::fs::read_to_string(helper.join("oom_score_adj")).unwrap();
    assert_eq!(oom.trim(), "0", "the helper's oom_score_adj");
    drop(sock);
    let one = post(
        addr,
        &[],
        &json!({"command":"sh","args":["-c",WHERE],"cwd":"/"}),
    )
    .await;
    assert_born(
        "a run-as one-shot",
        &b64(&one.json()["stdout"]),
        &parent,
        true,
    );
}

/// A restart adopts the jobs of the named parent and sweeps its orphans.
#[tokio::test]
async fn a_restart_finds_its_jobs_under_the_named_parent() {
    let parent = Parent::new();
    let (fake, _) = fakes();
    let state = tempfile::tempdir().unwrap();
    let dirs = [("EXECD_STATE_DIR", state.path().to_str().unwrap())];
    let e = start(&parent, fake.path(), &dirs);
    let op = json!({"command":"sleep","args":["60"],"job":{"op":"start","scope":"s","id":"a","hold":false}});
    let a = post(SocketAddr::V4(e.addr), &[], &op).await;
    assert_eq!(a.json()["fenced"], json!(true), "{}", a.json());
    assert!(sudo(&format!("kill -KILL {}", e.pid())));
    drop(e);
    let e = start(&parent, fake.path(), &dirs);
    let l = post(
        SocketAddr::V4(e.addr),
        &[],
        &json!({"command":"true","job":{"op":"list","scope":"s"}}),
    )
    .await
    .json();
    assert_eq!(l["jobs"][0]["fenced"], json!(true), "{l}");
    assert_eq!(l["jobs"][0]["state"], json!("running"), "{l}");
}

#[test]
fn execd_refuses_to_start_on_a_parent_it_cannot_use() {
    let refused = |parent: &str| {
        let (status, log) = Execd::run_to_exit(
            &[
                ("EXECD_LISTEN", beyond_test_support::ports::CHILD_LISTEN),
                ("EXECD_CGROUP_PARENT", parent),
            ],
            &[],
            true,
        );
        assert!(!status.success(), "started on {parent}: {log}");
        assert!(
            log.contains("cannot use the cgroup"),
            "{parent}: {status:?} {log}"
        );
    };
    let tmp = tempfile::tempdir().unwrap();
    refused(tmp.path().to_str().unwrap());
    refused("/sys/fs/cgroup/execd-no-such-cgroup");
    refused("relative");
}

/// Fills memory until something stops it: the last line of an endless input with none.
const HOG: &str = "tail /dev/zero";

async fn sh(addr: SocketAddr, script: &str) -> Value {
    let a = post(addr, &[], &json!({"command":"sh","args":["-c",script]})).await;
    assert_eq!(a.status, 200, "{}", String::from_utf8_lossy(&a.body));
    a.json()
}

async fn job(addr: SocketAddr, mut op: Value, script: &str) -> Value {
    op["scope"] = json!("s");
    let a = post(
        addr,
        &[],
        &json!({"command":"sh","args":["-c",script],"job":op}),
    )
    .await;
    assert_eq!(a.status, 200, "{}", String::from_utf8_lossy(&a.body));
    a.json()
}

/// The job's row once it ended.
async fn ended(addr: SocketAddr, id: &str) -> Value {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let l = job(addr, json!({"op":"list"}), "").await;
        let rows = l["jobs"].as_array().unwrap();
        let row = rows.iter().find(|r| r["id"] == id).unwrap().clone();
        if row["state"] == "ended" {
            return row;
        }
        assert!(row.get("oom_killed").is_none(), "said while it runs: {row}");
        assert!(Instant::now() < deadline, "{id} did not end: {row}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

const MEMORY: (&str, &str) = ("EXECD_CGROUP_MEMORY", "1");

/// A command says that the kernel killed something of it for want of memory, whatever it exits with, and
/// nothing else says so: not another `SIGKILL`, not the next command in the same cgroup, not a neighbour.
#[tokio::test]
async fn a_command_that_ran_out_of_memory_says_so_and_no_other_does() {
    let parent = Parent::small();
    let (fake, _) = fakes();
    let e = start(&parent, fake.path(), &[MEMORY]);
    let addr = SocketAddr::V4(e.addr);
    let own = "sed s/.*job/job/ /proc/self/cgroup";
    for (script, code, oom) in [
        (format!("{own}; exec {HOG}"), 137, true),
        // The cgroup just used, with its kill counted.
        (own.to_string(), 0, false),
        (format!("{own}; {HOG}; echo after"), 0, true),
        (format!("{own}; kill -9 $$"), 137, false),
        (format!("{own}; exit 137"), 137, false),
    ] {
        let a = sh(addr, &script).await;
        assert_eq!(
            (&a["exit_code"], &a["oom_killed"]),
            (&json!(code), &json!(oom)),
            "{script}: {a}"
        );
    }
    // The commands above ran in one cgroup, or the second and later say nothing about a kept one.
    let (a, b) = (sh(addr, own).await, sh(addr, own).await);
    assert_eq!(a["stdout"], b["stdout"], "not a kept cgroup");

    for (script, oom) in [(HOG, true), ("exit 137", false), ("kill -9 $$", false)] {
        let a = post(
            addr,
            &[],
            &json!({"command":"sh","args":["-c",script],"stream":true}),
        )
        .await;
        let frames = a.frames();
        assert_eq!(
            frames.last().unwrap()["oom_killed"],
            json!(oom),
            "{script}: {frames:?}"
        );
    }

    let (beside, hog) = tokio::join!(sh(addr, "sleep 1"), sh(addr, HOG));
    assert_eq!(hog["oom_killed"], json!(true), "{hog}");
    assert_eq!(beside["oom_killed"], json!(false), "{beside}");
}

/// A job says it wherever its end is told, and still does after a restart, whether it ended before execd
/// went away, after, or in between.
#[tokio::test]
async fn a_job_that_ran_out_of_memory_says_so_across_a_restart() {
    let parent = Parent::small();
    let (fake, _) = fakes();
    let (state, jobs) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let settings = [
        ("EXECD_STATE_DIR", state.path().to_str().unwrap()),
        ("EXECD_JOBS_DIR", jobs.path().to_str().unwrap()),
        MEMORY,
    ];
    let e = start(&parent, fake.path(), &settings);
    let addr = SocketAddr::V4(e.addr);
    let go = state.path().join("go");
    let begin = |id: &'static str, script: String| async move {
        let op = json!({"op":"start","id":id,"name":id,"hold":false});
        job(addr, op, &script).await
    };
    begin("before", HOG.to_string()).await;
    begin("fine", "exit 3".to_string()).await;
    let expected = [("before", true), ("fine", false)];
    for (id, oom) in expected {
        let row = ended(addr, id).await;
        assert_eq!(row["oom_killed"], json!(oom), "{row}");
        let read = job(addr, json!({"op":"read","id":id,"offset":0,"max":1}), "").await;
        assert_eq!(read["oom_killed"], json!(oom), "{read}");
        let attach = json!({"command":"true","job":{"op":"attach","scope":"s","id":id,"offset":0}});
        let frames = post(addr, &[], &attach).await.frames();
        assert_eq!(
            frames.last().unwrap()["oom_killed"],
            json!(oom),
            "{frames:?}"
        );
        let (status, logs) = rest(addr, "GET", &format!("/v1/logs?scope=s&job={id}"), b"").await;
        let logs: Value = serde_json::from_slice(&logs).unwrap();
        let entries = logs["entries"].as_array().unwrap();
        let exited = entries.iter().find(|e| e["type"] == "exited").unwrap();
        assert_eq!(
            (status, &exited["oom_killed"]),
            (200, &json!(oom)),
            "{logs}"
        );
    }
    // One ends while no execd runs, one once the next has adopted it.
    let wait = |more: &str| {
        format!(
            "while [ ! -e {}{more} ]; do sleep 0.05; done; {HOG}",
            go.display()
        )
    };
    begin("between", wait("")).await;
    begin("adopted", wait("2")).await;
    assert!(sudo(&format!("kill -KILL {}", e.pid())));
    std::fs::write(&go, "").unwrap();
    let deadline = Instant::now() + Duration::from_secs(20);
    while !processes(&format!("{} ]", go.display())).is_empty() {
        assert!(Instant::now() < deadline, "the job did not end");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    drop(e);
    let e = start(&parent, fake.path(), &settings);
    let addr = SocketAddr::V4(e.addr);
    std::fs::write(state.path().join("go2"), "").unwrap();
    for (id, oom) in expected
        .into_iter()
        .chain([("between", true), ("adopted", true)])
    {
        let row = ended(addr, id).await;
        assert_eq!(row["oom_killed"], json!(oom), "{row}");
    }
}

/// Where it cannot be counted nothing is claimed: not asked for, or refused by a parent that has a process of
/// its own, which execd starts on all the same.
#[tokio::test]
async fn what_cannot_be_counted_is_not_said() {
    for (settings, holds) in [(&[][..], false), (&[MEMORY][..], true)] {
        let parent = Parent::small();
        let mut inside = holds.then(|| {
            Command::new("sudo")
                .args(["-n", "sh", "-c"])
                .arg(format!(
                    "echo $$ > {}/cgroup.procs; exec sleep 60",
                    parent.path()
                ))
                .spawn()
                .unwrap()
        });
        let deadline = Instant::now() + Duration::from_secs(10);
        while holds
            && std::fs::read_to_string(parent.0.join("cgroup.procs"))
                .unwrap()
                .is_empty()
        {
            assert!(Instant::now() < deadline);
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let (fake, _) = fakes();
        let e = start(&parent, fake.path(), settings);
        let a = sh(SocketAddr::V4(e.addr), HOG).await;
        assert_eq!(a["exit_code"], json!(137), "{a}");
        assert!(a.get("oom_killed").is_none(), "{a}");
        drop(e);
        drop(parent);
        if let Some(p) = &mut inside {
            p.wait().unwrap();
        }
    }
}
