//! `GET /v1/files/search` is bounded (F5 "prove bounded scans"): it reads at most a fixed number of bytes and
//! visits at most a fixed number of entries, and when that ends the walk the answer says so
//! (`truncated: true`, `truncated_by: "scan"`) and keeps what it found. A client that leaves stops the work.
//!
//! The budget is the constants in `fsops.rs`; a debug build lets a test shrink it with the fault
//! `search_budget=<bytes>:<entries>` (`EXECD_TEST_FAULT`), and slow the walk with `search_slow=<ms>` and
//! `search_progress=<file>`, so a test reaches the end of a budget and sees a search stop without a quarter
//! gigabyte of files or a guess about time.
//!
//! `measure_*` are `#[ignore]`d: they build a release execd and time searches over big trees, the numbers
//! `docs/rest/DESIGN.md` states the budget from (`cargo test ... --test rest_search_budget -- --ignored`).
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use std::io::Write as _;
use std::net::TcpStream;
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use serde_json::Value;
use support::Execd;
use support::http::{Answer, request};
use support::rest::Rest;

struct Fx {
    e: Execd,
    rest: Rest,
    work: PathBuf,
    /// Keeps the fault file's directory.
    _scratch: tempfile::TempDir,
}

impl Fx {
    /// A server whose fault file says `fault` (one `point=what` per line).
    fn with(fault: &str) -> Self {
        let scratch = tempfile::tempdir().unwrap();
        let file = scratch.path().join("fault");
        std::fs::write(&file, fault).unwrap();
        let e = Execd::start(&[], &[("EXECD_TEST_FAULT", file.to_str().unwrap())]);
        let work = e.dir.path().join("work");
        std::fs::create_dir(&work).unwrap();
        Self {
            rest: Rest::new(e.addr.into(), None),
            e,
            work,
            _scratch: scratch,
        }
    }

    async fn search(&self, params: &str) -> Answer {
        self.rest
            .call(
                "GET",
                &format!("/v1/files/search?path=work&{params}"),
                &[],
                b"",
            )
            .await
    }
}

/// `n` files `f00.txt`.. of `size` bytes each: lines of `x` and a newline, so a cut can land anywhere in a line.
fn filler(dir: &Path, n: usize, size: usize) {
    for i in 0..n {
        let mut body = "xxxxxxxxx\n".repeat(size / 10);
        body.truncate(size);
        std::fs::write(dir.join(format!("f{i:02}.txt")), body).unwrap();
    }
}

fn paths(a: &Answer) -> Vec<(String, u64)> {
    a.json()["matches"]
        .as_array()
        .unwrap()
        .iter()
        .map(|h| {
            (
                h["path"].as_str().unwrap().to_string(),
                h["line"].as_u64().unwrap(),
            )
        })
        .collect()
}

fn cause(a: &Answer) -> (bool, Option<String>) {
    let v = a.json();
    (
        v["truncated"].as_bool().unwrap(),
        v.get("truncated_by")
            .map(|c| c.as_str().unwrap().to_string()),
    )
}

/// A no-match search over a tree bigger than its byte budget ends at the budget: `200`, `truncated: true`,
/// `truncated_by: "scan"`, and the matches found before the end are kept.
/// row: F5
#[tokio::test]
async fn a_byte_budget_that_ends_the_walk_says_scan_and_keeps_the_hits() {
    // 20 files of 1000 bytes; the budget is 5,500 bytes: five whole files and half of the sixth.
    let fx = Fx::with("search_budget=5500:1000\n");
    filler(&fx.work, 20, 1000);
    std::fs::write(
        fx.work.join("f00.txt"),
        "needle\n".to_string() + &"x\n".repeat(496),
    )
    .unwrap();
    let a = fx.search("q=needle").await;
    assert_eq!(a.status, 200);
    assert_eq!(
        paths(&a),
        [("f00.txt".to_string(), 1)],
        "the hit before the end is kept"
    );
    assert_eq!(cause(&a), (true, Some("scan".into())));
    // The same tree, a regex that cannot match: still the budget, not a hit limit.
    let a = fx.search("q=zz%2B").await;
    assert_eq!(cause(&a), (true, Some("scan".into())));
    assert!(paths(&a).is_empty());
}

/// A budget that is exactly the tree is not a cut: nothing was left unread. One byte less is.
/// row: F5
#[tokio::test]
async fn a_budget_equal_to_the_tree_is_not_a_cut() {
    let exact = Fx::with("search_budget=3000:1000\n");
    filler(&exact.work, 3, 1000);
    let a = exact.search("q=needle").await;
    assert_eq!(cause(&a), (false, None), "{}", a.json());
    drop(exact);
    let short = Fx::with("search_budget=2999:1000\n");
    filler(&short.work, 3, 1000);
    let a = short.search("q=needle").await;
    assert_eq!(cause(&a), (true, Some("scan".into())));
}

/// The entry budget ends a walk over many entries: the root counts as one, each entry read counts, and a
/// directory is read only if the budget reaches it. 20 directories of one file: the root and its 20 entries
/// are 21, then `d00`..`d03` hold 4 more (25); the file of `d04` is the 26th.
/// row: F5
#[tokio::test]
async fn an_entry_budget_that_ends_the_walk_says_scan() {
    let fx = Fx::with("search_budget=1000000:25\n");
    for i in 0..20 {
        let d = fx.work.join(format!("d{i:02}"));
        std::fs::create_dir(&d).unwrap();
        std::fs::write(d.join("f.txt"), "needle\n").unwrap();
    }
    let a = fx.search("q=needle").await;
    assert_eq!(
        paths(&a).iter().map(|p| p.0.as_str()).collect::<Vec<_>>(),
        ["d00/f.txt", "d01/f.txt", "d02/f.txt", "d03/f.txt"],
        "d04 and the rest are past the budget"
    );
    assert_eq!(cause(&a), (true, Some("scan".into())));
    // One more entry of budget and the same walk reaches one more file; 41 is the whole tree: no cut.
    let all = Fx::with("search_budget=1000000:41\n");
    for i in 0..20 {
        let d = all.work.join(format!("d{i:02}"));
        std::fs::create_dir(&d).unwrap();
        std::fs::write(d.join("f.txt"), "needle\n").unwrap();
    }
    let a = all.search("q=needle&limit=100").await;
    assert_eq!(paths(&a).len(), 20);
    assert_eq!(cause(&a), (false, None), "{}", a.json());
}

/// The hit limit still reports its own cause, and wins when the budget would also have ended the walk.
/// row: F5
#[tokio::test]
async fn the_hit_limit_reports_limit_and_beats_the_scan_budget() {
    let fx = Fx::with("search_budget=1000000:1000\n");
    filler(&fx.work, 5, 100);
    for i in 0..5 {
        std::fs::write(fx.work.join(format!("g{i}.txt")), "needle\nneedle\n").unwrap();
    }
    let a = fx.search("q=needle&limit=3").await;
    assert_eq!(paths(&a).len(), 3);
    assert_eq!(cause(&a), (true, Some("limit".into())));
    // Neither: no `truncated_by` at all.
    let a = fx.search("q=needle&limit=100").await;
    assert_eq!(cause(&a), (false, None));
    drop(fx);
    // Both could apply: the limit is reached in the first file, the budget ends inside the second.
    let fx = Fx::with("search_budget=15:1000\n");
    std::fs::write(fx.work.join("a.txt"), "needle\nneedle\n").unwrap();
    std::fs::write(fx.work.join("b.txt"), "needle\n".repeat(10)).unwrap();
    let a = fx.search("q=needle&limit=1").await;
    assert_eq!(cause(&a), (true, Some("limit".into())), "{}", a.json());
}

/// A budget that ends inside a multibyte character never splits it in the answer: the line the cut fell in is
/// half a line, and it is dropped whole.
/// row: F5
#[tokio::test]
async fn a_cut_inside_a_multibyte_character_returns_no_half_line() {
    // "needle one\n" is 11 bytes; "needle é\n": `é` is bytes 18 and 19, the newline is 20: 19 ends after its first byte, 20 before the newline.
    for budget in [19u64, 18, 20, 21, 11, 12] {
        let fx = Fx::with(&format!("search_budget={budget}:1000\n"));
        std::fs::write(
            fx.work.join("a.txt"),
            "needle one\nneedle é\nneedle three\n",
        )
        .unwrap();
        let a = fx.search("q=needle").await;
        let v = a.json();
        for h in v["matches"].as_array().unwrap() {
            let t = h["text"].as_str().unwrap();
            assert!(
                !t.contains('\u{FFFD}'),
                "budget {budget}: a split character in {t:?}"
            );
            assert!(
                t == "needle one" || t == "needle é",
                "budget {budget}: a half line {t:?}"
            );
        }
        assert_eq!(cause(&a), (true, Some("scan".into())), "budget {budget}");
        let want = if budget >= 21 { 2 } else { 1 };
        assert_eq!(paths(&a).len(), want, "budget {budget}: {v}");
    }
}

/// A search over a single file is bounded too.
/// row: F5
#[tokio::test]
async fn a_single_file_search_is_bounded_too() {
    let fx = Fx::with("search_budget=100:1000\n");
    std::fs::write(fx.work.join("big.txt"), "x\n".repeat(1000)).unwrap();
    let a = fx
        .rest
        .call(
            "GET",
            "/v1/files/search?path=work/big.txt&q=needle",
            &[],
            b"",
        )
        .await;
    assert_eq!(cause(&a), (true, Some("scan".into())));
}

fn progress(file: &Path) -> u64 {
    std::fs::read_to_string(file)
        .ok()
        .and_then(|t| t.trim().parse().ok())
        .unwrap_or(0)
}

/// Every entry the walk reads counts against the entry budget, whether or not the search would look at it:
/// a directory of gitignored files and no match is a scan the budget ends (`scan`), not a free walk.
/// row: F5
#[tokio::test]
async fn gitignored_entries_count_against_the_entry_budget() {
    let fx = Fx::with("search_budget=1000000:10\n");
    std::fs::write(fx.work.join(".gitignore"), "*.log\n").unwrap();
    for i in 0..40 {
        std::fs::write(fx.work.join(format!("i{i:02}.log")), "needle\n").unwrap();
    }
    let a = fx.search("q=needle").await;
    assert_eq!(a.status, 200);
    assert!(paths(&a).is_empty(), "ignored files are not searched");
    assert_eq!(cause(&a), (true, Some("scan".into())), "{}", a.json());
}

/// The gitignore rules still decide what is searched, and a tree of ignored files within budget is no cut.
/// row: F5
#[tokio::test]
async fn gitignore_still_hides_files_and_an_ignored_tree_within_budget_is_no_cut() {
    let fx = Fx::with("search_budget=1000000:100\n");
    std::fs::write(fx.work.join(".gitignore"), "*.log\nsub/\n").unwrap();
    std::fs::create_dir(fx.work.join("sub")).unwrap();
    std::fs::write(fx.work.join("sub/in.txt"), "needle\n").unwrap();
    std::fs::write(fx.work.join("a.log"), "needle\n").unwrap();
    std::fs::write(fx.work.join("b.txt"), "needle\n").unwrap();
    let a = fx.search("q=needle").await;
    assert_eq!(paths(&a), [("b.txt".to_string(), 1)]);
    assert_eq!(cause(&a), (false, None));
}

/// A directory that cannot be read is an error the walk meets, and it costs budget too: 20 unreadable
/// directories with a budget of 25 are 21 entries plus 20 errors. (The helper runs as `nobody`, so mode 000
/// bars it whoever the test is.)
/// row: F5
#[tokio::test]
async fn unreadable_directories_count_against_the_entry_budget() {
    assert!(
        Execd::can_be_root(),
        "this test needs root or passwordless sudo"
    );
    let keep = tempfile::tempdir_in("/var/tmp").unwrap();
    std::fs::set_permissions(keep.path(), std::fs::Permissions::from_mode(0o777)).unwrap();
    let fault = keep.path().join("fault");
    std::fs::write(&fault, "search_budget=1000000:25\n").unwrap();
    std::fs::set_permissions(&fault, std::fs::Permissions::from_mode(0o644)).unwrap();
    let top = keep.path().join("top");
    std::fs::create_dir(&top).unwrap();
    std::fs::set_permissions(&top, std::fs::Permissions::from_mode(0o777)).unwrap();
    let e = Execd::start_as_root_in(
        Some(&top),
        &[("EXECD_RUN_AS", "nobody")],
        &[("EXECD_TEST_FAULT", fault.to_str().unwrap())],
    );
    let work = top.join("work");
    std::fs::create_dir(&work).unwrap();
    std::fs::set_permissions(&work, std::fs::Permissions::from_mode(0o777)).unwrap();
    for i in 0..20 {
        let d = work.join(format!("d{i:02}"));
        std::fs::create_dir(&d).unwrap();
        std::fs::set_permissions(&d, std::fs::Permissions::from_mode(0o000)).unwrap();
    }
    let rest = Rest::new(e.addr.into(), None);
    let a = rest
        .call("GET", "/v1/files/search?path=work&q=needle", &[], b"")
        .await;
    assert_eq!(a.status, 200);
    assert_eq!(cause(&a), (true, Some("scan".into())), "{}", a.json());
    let _ = std::process::Command::new("sudo")
        .args(["-n", "rm", "-rf"])
        .arg(keep.path())
        .status();
}

/// A client that leaves stops a walk that only meets ignored entries: nothing is searched, nothing is a hit,
/// and the walk still notices the connection is gone.
/// row: F5
#[tokio::test]
async fn a_client_that_disconnects_stops_a_walk_over_ignored_entries() {
    let scratch = tempfile::tempdir().unwrap();
    let seen = scratch.path().join("seen");
    let fault = format!("search_slow=20\nsearch_progress={}\n", seen.display());
    let fx = Fx::with(&fault);
    std::fs::write(fx.work.join(".gitignore"), "*.log\n").unwrap();
    for i in 0..90 {
        std::fs::write(fx.work.join(format!("i{i:02}.log")), "needle\n").unwrap();
    }
    let mut sock = TcpStream::connect(fx.e.addr).unwrap();
    sock.write_all(&request(
        "GET",
        "/v1/files/search?path=work&q=needle",
        &[],
        b"",
    ))
    .unwrap();
    let deadline = Instant::now() + Duration::from_secs(20);
    while progress(&seen) < 5 {
        assert!(Instant::now() < deadline, "the walk never counted an entry");
        std::thread::sleep(Duration::from_millis(10));
    }
    drop(sock);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let stopped = progress(&seen);
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert_eq!(
        progress(&seen),
        stopped,
        "the walk kept going after the client left"
    );
    assert!(stopped < 90, "the walk had already finished");
}

/// A client that leaves stops the search: the walk's progress, written as it visits, stops growing once the
/// connection closes (the walk takes `20 ms` a file, so a search that kept going would show it).
/// row: F5
#[tokio::test]
async fn a_client_that_disconnects_stops_the_search() {
    let scratch = tempfile::tempdir().unwrap();
    let seen = scratch.path().join("seen");
    let fault = format!("search_slow=20\nsearch_progress={}\n", seen.display());
    let fx = Fx::with(&fault);
    filler(&fx.work, 90, 10);
    let mut sock = TcpStream::connect(fx.e.addr).unwrap();
    sock.write_all(&request(
        "GET",
        "/v1/files/search?path=work&q=needle",
        &[],
        b"",
    ))
    .unwrap();
    let deadline = Instant::now() + Duration::from_secs(20);
    while progress(&seen) < 5 {
        assert!(Instant::now() < deadline, "the search never started");
        std::thread::sleep(Duration::from_millis(10));
    }
    drop(sock);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let stopped = progress(&seen);
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert_eq!(
        progress(&seen),
        stopped,
        "the search kept walking after the client left"
    );
    assert!(
        stopped < 90,
        "the walk had already finished: nothing was stopped"
    );
    // And the server is still serving.
    let a = fx.search("q=needle&limit=1").await;
    assert_eq!(a.status, 200);
}

/// The same under `EXECD_RUN_AS`: the file helper, a process of its own, is killed.
/// row: F5
#[tokio::test]
async fn a_client_that_disconnects_stops_the_run_as_helper() {
    assert!(
        Execd::can_be_root(),
        "this test needs root or passwordless sudo"
    );
    let keep = tempfile::tempdir_in("/var/tmp").unwrap();
    std::fs::set_permissions(keep.path(), std::fs::Permissions::from_mode(0o777)).unwrap();
    let seen = keep.path().join("seen");
    std::fs::write(&seen, "0").unwrap();
    std::fs::set_permissions(&seen, std::fs::Permissions::from_mode(0o666)).unwrap();
    let fault = keep.path().join("fault");
    std::fs::write(
        &fault,
        format!("search_slow=20\nsearch_progress={}\n", seen.display()),
    )
    .unwrap();
    std::fs::set_permissions(&fault, std::fs::Permissions::from_mode(0o644)).unwrap();
    let top = keep.path().join("top");
    std::fs::create_dir(&top).unwrap();
    std::fs::set_permissions(&top, std::fs::Permissions::from_mode(0o777)).unwrap();
    let e = Execd::start_as_root_in(
        Some(&top),
        &[("EXECD_RUN_AS", "nobody")],
        &[("EXECD_TEST_FAULT", fault.to_str().unwrap())],
    );
    let work = top.join("work");
    std::fs::create_dir(&work).unwrap();
    std::fs::set_permissions(&work, std::fs::Permissions::from_mode(0o777)).unwrap();
    filler(&work, 90, 10);
    for i in 0..90 {
        std::fs::set_permissions(
            work.join(format!("f{i:02}.txt")),
            std::fs::Permissions::from_mode(0o644),
        )
        .unwrap();
    }
    let mut sock = TcpStream::connect(e.addr).unwrap();
    sock.write_all(&request(
        "GET",
        "/v1/files/search?path=work&q=needle",
        &[],
        b"",
    ))
    .unwrap();
    let deadline = Instant::now() + Duration::from_secs(20);
    while progress(&seen) < 5 {
        assert!(
            Instant::now() < deadline,
            "the helper's search never started"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    drop(sock);
    tokio::time::sleep(Duration::from_millis(400)).await;
    let stopped = progress(&seen);
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert_eq!(
        progress(&seen),
        stopped,
        "the helper kept walking after the client left"
    );
    assert!(stopped < 90);
    let rest = Rest::new(e.addr.into(), None);
    let a = rest
        .call(
            "GET",
            "/v1/files/search?path=work&q=needle&limit=1",
            &[],
            b"",
        )
        .await;
    assert_eq!(a.status, 200);
    let _ = std::process::Command::new("sudo")
        .args(["-n", "rm", "-rf"])
        .arg(keep.path())
        .status();
}

// ---------------------------------------------------------------------------------------------
// Measurement (ignored): the numbers the budget is chosen from.
// ---------------------------------------------------------------------------------------------

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
}

const WORDS: &[&str] = &[
    "function",
    "return",
    "const",
    "module",
    "exports",
    "require",
    "string",
    "value",
    "options",
    "callback",
    "undefined",
    "prototype",
    "length",
    "if",
    "else",
    "for",
    "while",
    "var",
    "let",
    "this",
    "null",
    "true",
    "false",
    "new",
    "throw",
    "error",
    "buffer",
    "stream",
    "path",
    "resolve",
    "version",
    "license",
    "the",
    "of",
    "and",
    "to",
    "in",
    "is",
    "that",
    "for",
    "with",
    "as",
    "on",
    "by",
];

/// Source-like text of about `size` bytes.
fn text(rng: &mut Rng, size: usize) -> String {
    let mut s = String::with_capacity(size + 100);
    while s.len() < size {
        let words = 3 + rng.next() % 12;
        for _ in 0..words {
            s.push_str(WORDS[(rng.next() % WORDS.len() as u64) as usize]);
            s.push(if rng.next().is_multiple_of(5) {
                '_'
            } else {
                ' '
            });
        }
        s.push_str(&format!("id{}\n", rng.next() % 100_000));
    }
    s
}

/// A `node_modules`-shaped tree of about `total` bytes: many small files, a few big, nested directories.
fn realistic(root: &Path, total: usize, seed: u64) -> (usize, usize) {
    let mut rng = Rng(seed);
    let (mut bytes, mut files) = (0usize, 0usize);
    while bytes < total {
        let size = match rng.next() % 100 {
            0..=59 => 500 + (rng.next() % 3500) as usize,
            60..=89 => 4_000 + (rng.next() % 28_000) as usize,
            90..=98 => 32_000 + (rng.next() % 224_000) as usize,
            _ => 256_000 + (rng.next() % 1_800_000) as usize,
        };
        let dir = root.join(format!(
            "pkg{}/lib{}/sub{}",
            rng.next() % 300,
            rng.next() % 8,
            rng.next() % 5
        ));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join(format!("m{files}.js")), text(&mut rng, size)).unwrap();
        bytes += size;
        files += 1;
    }
    (files, bytes)
}

fn pct(v: &mut [f64], p: f64) -> f64 {
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    v[((v.len() as f64 - 1.0) * p).round() as usize]
}

/// Release `execd`, built once in `/tmp`-independent `EXECD_REL_TARGET` (default beside the test target).
fn release_bin() -> String {
    let target = std::env::var("EXECD_REL_TARGET").unwrap_or_else(|_| "/work/target-rel".into());
    let st = std::process::Command::new("cargo")
        .args(["build", "--release", "-p", "beyond-execd", "--bin", "execd"])
        .env("CARGO_TARGET_DIR", &target)
        .status()
        .unwrap();
    assert!(st.success());
    format!("{target}/release/execd")
}

async fn timed(rest: &Rest, query: &str, n: usize, label: &str, shown: (usize, usize)) {
    let mut ms = Vec::new();
    let mut last = None;
    for _ in 0..n {
        let t = Instant::now();
        let a = rest
            .call(
                "GET",
                &format!("/v1/files/search?path=tree&{query}"),
                &[],
                b"",
            )
            .await;
        ms.push(t.elapsed().as_secs_f64() * 1000.0);
        assert_eq!(a.status, 200);
        last = Some(a.json());
    }
    let v: Value = last.unwrap();
    let (p50, p95) = (pct(&mut ms.clone(), 0.5), pct(&mut ms, 0.95));
    println!(
        "MEASURE {label} n={n} files={} bytes={} p50={p50:.1}ms p95={p95:.1}ms MiB/s(p50)={:.0} entries/s(p50)={:.0} truncated={} by={}",
        shown.0,
        shown.1,
        shown.1 as f64 / 1048576.0 / (p50 / 1000.0),
        shown.0 as f64 / (p50 / 1000.0),
        v["truncated"],
        v.get("truncated_by").unwrap_or(&Value::Null)
    );
}

/// Throughput of a no-match search: a realistic tree under the budget (rate), then trees past each limit
/// (the wall time of the worst case: a search that runs to the budget and stops).
/// `EXECD_MEASURE_MIB` sizes the realistic tree, `EXECD_MEASURE_N` the runs.
#[tokio::test]
#[ignore = "a measurement: builds a release execd and writes hundreds of MiB"]
async fn measure_search_scan_rate() {
    let n: usize = std::env::var("EXECD_MEASURE_N")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(30);
    let mib: usize = std::env::var("EXECD_MEASURE_MIB")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(200);
    support::BIN_OVERRIDE.set(release_bin()).unwrap();
    let e = Execd::start(&[], &[]);
    let rest = Rest::new(e.addr.into(), None);
    let tree = e.dir.path().join("tree");

    // Realistic mix, under the budget: the rate.
    let t = Instant::now();
    let shown = realistic(&tree, mib * 1024 * 1024, 0x9e37_79b9_7f4a_7c15);
    println!(
        "MEASURE built realistic tree in {:.1}s",
        t.elapsed().as_secs_f64()
    );
    // The first search reads cold pages unless the writes are still cached: say which.
    timed(
        &rest,
        "q=zzzneedle&literal=true",
        1,
        "realistic literal first (cache as left by the writes)",
        shown,
    )
    .await;
    timed(
        &rest,
        "q=zzzneedle&literal=true",
        n,
        "realistic literal no-match",
        shown,
    )
    .await;
    timed(
        &rest,
        "q=%5Ba-z%5D%2B_%5B0-9%5D%7B7%7Dx&",
        n,
        "realistic regex no-match",
        shown,
    )
    .await;
    timed(
        &rest,
        "q=zzzneedle&literal=true&ignore_case=true",
        n,
        "realistic ignore_case no-match",
        shown,
    )
    .await;
    timed(
        &rest,
        "q=function&limit=1",
        n,
        "realistic limit=1 first-file hit",
        shown,
    )
    .await;
    // Page cache dropped (needs root; E2B's user has sudo): the cold-disk rate.
    let dropped = std::process::Command::new("sudo")
        .args(["-n", "sh", "-c", "sync; echo 3 > /proc/sys/vm/drop_caches"])
        .status()
        .map(|s| s.success())
        .unwrap_or(false);
    println!("MEASURE drop_caches={dropped}");
    if dropped {
        timed(
            &rest,
            "q=zzzneedle&literal=true",
            1,
            "realistic literal no-match, cold cache",
            shown,
        )
        .await;
    }
    std::fs::remove_dir_all(&tree).unwrap();

    // Many tiny files: the entry rate.
    let mut rng = Rng(7);
    let mut files = 0;
    for d in 0..1000 {
        let dir = tree.join(format!("d{d}"));
        std::fs::create_dir_all(&dir).unwrap();
        for f in 0..100 {
            std::fs::write(dir.join(format!("t{f}.js")), text(&mut rng, 80)).unwrap();
            files += 1;
        }
    }
    timed(
        &rest,
        "q=zzzneedle&literal=true",
        n,
        "100k tiny files literal no-match",
        (files, files * 90),
    )
    .await;
    std::fs::remove_dir_all(&tree).unwrap();

    // Past the byte budget: three big files.
    std::fs::create_dir_all(&tree).unwrap();
    let big = text(&mut rng, 128 * 1024 * 1024);
    for i in 0..4 {
        std::fs::write(tree.join(format!("big{i}.log")), &big).unwrap();
    }
    timed(
        &rest,
        "q=zzzneedle&literal=true",
        n,
        "4x128MiB literal no-match",
        (4, 4 * big.len()),
    )
    .await;
    timed(
        &rest,
        "q=%5Ba-z%5D%2B_%5B0-9%5D%7B7%7Dx",
        n,
        "4x128MiB regex no-match",
        (4, 4 * big.len()),
    )
    .await;
}

/// A list reads at most the entry budget, and says so.
/// row: F5
#[tokio::test]
async fn a_list_the_budget_ends_says_scan_and_keeps_what_it_read() {
    let fx = Fx::with("search_budget=1000000:20\n");
    for d in ["d0", "d1", "d2"] {
        std::fs::create_dir(fx.work.join(d)).unwrap();
        filler(&fx.work.join(d), 10, 10);
    }
    let a = fx
        .rest
        .call("GET", "/v1/files/list?path=work&depth=2", &[], b"")
        .await;
    assert_eq!(a.status, 200);
    assert_eq!(cause(&a), (true, Some("scan".into())), "{}", a.json());
    // `d0` whole; of `d1`, the six entries the budget still reached, in name order; `d2` is past it.
    let got: Vec<String> = a.json()["entries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["path"].as_str().unwrap().to_string())
        .collect();
    let mut want = vec!["d0".to_string()];
    want.extend((0..10).map(|i| format!("d0/f{i:02}.txt")));
    want.push("d1".to_string());
    let mut sample = first_read(&fx.work.join("d1"), 6);
    sample.sort();
    want.extend(sample.into_iter().map(|n| format!("d1/{n}")));
    assert_eq!(got, want);
}

/// The first `n` names of `dir` in the order it is read, which execd's walk reads it in too.
fn first_read(dir: &Path, n: usize) -> Vec<String> {
    std::fs::read_dir(dir)
        .unwrap()
        .take(n)
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect()
}

/// A flat directory over the budget answers with what was read, under an ignore file the budget never
/// reached: the ignore files are asked for by name.
/// row: F5
#[tokio::test]
async fn a_directory_over_the_budget_is_sampled_under_its_ignore_files() {
    let scratch = tempfile::tempdir().unwrap();
    let dir = scratch.path().join("flat");
    std::fs::create_dir(&dir).unwrap();
    for name in [".gitignore", ".ignore"] {
        std::fs::write(dir.join(name), "").unwrap();
    }
    for i in 0..300 {
        std::fs::write(dir.join(format!("f{i:03}.txt")), "needle\n").unwrap();
        std::fs::write(dir.join(format!("i{i:03}.log")), "needle\n").unwrap();
    }
    // The rule goes in whichever ignore file is read later, and the budget ends before it.
    let order = first_read(&dir, usize::MAX);
    let at = |n: &str| order.iter().position(|e| e == n).unwrap();
    let late = [".gitignore", ".ignore"]
        .into_iter()
        .max_by_key(|n| at(n))
        .unwrap();
    let n = at(late);
    assert!(
        n >= 20,
        "both ignore files are read in the first {n} entries"
    );
    std::fs::write(dir.join(late), "*.log\n").unwrap();
    assert_eq!(
        first_read(&dir, usize::MAX),
        order,
        "a rewrite moves nothing"
    );

    let fx = Fx::with(&format!("search_budget=1000000:{}\n", n + 1));
    std::fs::rename(&dir, fx.work.join("flat")).unwrap();
    let mut want: Vec<String> = order[..n].to_vec();
    want.retain(|e| !e.ends_with(".log"));
    want.sort();
    for (limit, take) in [(10_000, want.len()), (3, 3)] {
        let url = format!("/v1/files/list?path=work/flat&limit={limit}");
        let a = fx.rest.call("GET", &url, &[], b"").await;
        assert_eq!(a.status, 200);
        assert_eq!(cause(&a), (true, Some("scan".into())), "limit {limit}");
        let got: Vec<String> = a.json()["entries"]
            .as_array()
            .unwrap()
            .iter()
            .map(|e| e["path"].as_str().unwrap().to_string())
            .collect();
        assert_eq!(got, want[..take], "limit {limit}");
    }
    let url = "/v1/files/search?path=work/flat&q=needle&limit=10000";
    let a = fx.rest.call("GET", url, &[], b"").await;
    assert_eq!(cause(&a), (true, Some("scan".into())));
    let got: Vec<String> = paths(&a).into_iter().map(|p| p.0).collect();
    want.retain(|e| e.ends_with(".txt"));
    assert!(!want.is_empty());
    assert_eq!(got, want);
}

/// row: F5
#[tokio::test]
async fn a_client_that_disconnects_stops_a_list() {
    let scratch = tempfile::tempdir().unwrap();
    let seen = scratch.path().join("seen");
    let fault = format!("search_slow=20\nsearch_progress={}\n", seen.display());
    let fx = Fx::with(&fault);
    filler(&fx.work, 90, 10);
    let mut sock = TcpStream::connect(fx.e.addr).unwrap();
    sock.write_all(&request("GET", "/v1/files/list?path=work", &[], b""))
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(20);
    while progress(&seen) < 5 {
        assert!(Instant::now() < deadline, "the walk never counted an entry");
        std::thread::sleep(Duration::from_millis(10));
    }
    drop(sock);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let stopped = progress(&seen);
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert_eq!(progress(&seen), stopped, "the list kept going");
    assert!(stopped < 90, "the walk had already finished");
}

/// utime + stime of `pid` in clock ticks (100 a second), all threads.
fn ticks(pid: u32) -> u64 {
    let s = std::fs::read_to_string(format!("/proc/{pid}/stat")).unwrap();
    let f: Vec<&str> = s.rsplit(')').next().unwrap().split_whitespace().collect();
    f[11].parse::<u64>().unwrap() + f[12].parse::<u64>().unwrap()
}

/// Hashing 64 GiB takes minutes: once nobody is waiting, it stops.
#[tokio::test]
async fn a_client_that_disconnects_stops_a_stat_and_a_read_hashing() {
    let fx = Fx::with("");
    let f = fx.work.join("sparse");
    std::fs::File::create(&f)
        .unwrap()
        .set_len(64 << 30)
        .unwrap();
    for route in [
        "/v1/files/stat?path=work/sparse",
        "/v1/files?path=work/sparse",
    ] {
        let mut sock = TcpStream::connect(fx.e.addr).unwrap();
        sock.write_all(&request("GET", route, &[], b"")).unwrap();
        let deadline = Instant::now() + Duration::from_secs(20);
        let start = ticks(fx.e.pid());
        while ticks(fx.e.pid()) < start + 10 {
            assert!(Instant::now() < deadline, "{route}: the hash never began");
            std::thread::sleep(Duration::from_millis(10));
        }
        drop(sock);
        tokio::time::sleep(Duration::from_millis(500)).await;
        let left = ticks(fx.e.pid());
        tokio::time::sleep(Duration::from_secs(2)).await;
        let spent = ticks(fx.e.pid()) - left;
        assert!(spent < 20, "{route}: {spent} ticks after the client left");
    }
}
