use super::answer::Answer as _;
use super::answer::Stream;
use super::cursor::{CursorDoc, Given, Left, Named, from_token, query_hash, to_token, wire_key};
use super::drive::run;
use super::entry::written_len;
use super::lines::{ERR, Ln, OUT, PART_MAX};
use super::long::LEVEL_MAX;
use super::merge::Reader;
use super::merge::Round;
use super::order::ZERO;
use super::select::Want;
use super::source::{Bound, Src};
use super::*;
use execd_jobs::logs::AnswerEnd;
use std::collections::HashMap;
use std::sync::atomic::Ordering;

use execd_jobs::logs::item_time;

fn ctx() -> Arc<Ctx> {
    let activity = Arc::new(tokio::sync::watch::Sender::new(0));
    Arc::new(Ctx {
        opts: crate::Options::new("/"),
        cors: crate::cors::Cors::Off,
        scrub: Vec::new(),
        jobs: Jobs::new(activity.clone(), Ledger::disabled()),
        spool: crate::spool::JobsDir::open(None, None).unwrap(),
        cgroups: Arc::new(crate::fence::Base::open(None, false).unwrap()),
        hub: crate::watch::Hub::new().unwrap(),
        stopping: std::sync::atomic::AtomicBool::new(false),
        restarting: std::sync::atomic::AtomicBool::new(false),
        groups: proc::Groups::new(false),
        client: tokio::sync::OnceCell::new(),
        epoch: std::time::Instant::now(),
        lease_clock: Default::default(),
        next_seq: std::sync::atomic::AtomicU64::new(0),
        in_flight: crate::admit::InFlightCount::new(1),
        disk_slots: Arc::new(tokio::sync::Semaphore::new(1)),
        sync_slots: tokio::sync::Semaphore::new(1),
        pipes: std::sync::Mutex::new(None),
        pipes_starting: tokio::sync::Mutex::new(()),
        activity,
        sockets: Default::default(),
    })
}

fn named_job(mark: &str) -> Job {
    let mut k = kernel::State::new(0, false, None);
    k.phase = kernel::Phase::Running { pgid: 7 };
    let mut job = Job {
        mark: mark.into(),
        fence: None,
        sp: 1,
        label: String::new(),
        name: Some("svc".into()),
        run: 1,
        last: false,
        retain: 1024,
        argv: Argv::default(),
        out_base: 0,
        out_end: 0,
        output: Default::default(),
        spool_dir: None,
        k,
        notify: None,
        notify_lost: false,
        notifier: Notifier::default(),
        born: 0,
        end_ns: 0,
        last_ns: 0,
        follow: None,
        unseen: false,
        end_lost: false,
        said: None,
        told: 0,
        telling: false,
        stdin: None,
        streams: 0,
        idem: None,
        tombstoned: false,
        keeper: None,
        pipes_lost: false,
        unsynced: false,
        oom_killed: None,
        unvouched: false,
        intent: false,
    };
    job.push(b"abc\n", false);
    job
}

/// A follow that finds a job whose cursor entry is past the job's end ends with an `error` frame naming it,
/// never a quiet end of the answer.
#[tokio::test]
async fn a_follow_that_cannot_resolve_its_cursor_ends_with_an_error_frame() {
    let ctx = ctx();
    let cell: JobCell = Arc::new(Mutex::new(named_job("m")));
    locked(&ctx.jobs.map).insert(("s".into(), "j".into()), cell);
    let cell = locked(&ctx.jobs.map).all().remove(0).1;
    let born = locked(&cell).born;
    let want = Want {
        names: Vec::new(),
        run: None,
        stream: [true, true],
        query: None,
        context: 0,
        counted: false,
    };
    let cin = Given {
        query: query_hash(Some("s"), &want),
        mark: Some(ZERO),
        seen: born,
        range: [0, u64::MAX],
        page: None,
        open: HashMap::from([(
            born,
            Named::new(
                born,
                1,
                Some(Left {
                    at: [1000, 1000],
                    line: [1000, 1000],
                    skip: [false; 2],
                    exited: false,
                    short: [false; 2],
                    owed: [0; 2],
                    quiet: [0; 2],
                }),
                "svc".into(),
                String::new(),
                String::new(),
            ),
        )]),
    };
    let mut r = Reader::new(ctx.clone(), Some("s".into()), want, None, None, cin);
    let (tx, mut rx) = tokio::sync::mpsc::channel::<Bytes>(4);
    let mut sink = Stream::new(Sink::new(tx, Duration::from_secs(60), None));
    let _ = run(&mut r, true, None, &mut sink).await;
    drop(sink);
    let frame = rx.recv().await.expect("a frame: the follow ended silently");
    let v: Value = serde_json::from_slice(&frame).unwrap();
    assert!(
        v["error"]
            .as_str()
            .is_some_and(|e| e.contains("past the end")),
        "{v}"
    );
    assert!(rx.recv().await.is_none());
}

// ---- the reader against a plain model of what was written ----

/// A job of the model: its cell, and every line written, `(time, offset, stderr, text)`.
struct Modelled {
    cell: JobCell,
    born: u64,
    /// Each write's offset and time.
    times: Vec<(u64, u64)>,
    lines: Vec<(u64, u64, bool, String)>,
    /// Each stream's unterminated line: its time, each byte's offset, its text.
    open: [Option<(u64, Vec<u64>, String)>; 2],
    ended: bool,
}

/// The count of readers, which sizes each read's piece, is the process's: the test that crowds it holds this to
/// write, and a test that bounds what answers cover holds it to read.
static CROWD: tokio::sync::RwLock<()> = tokio::sync::RwLock::const_new(());

/// Times stand still, move, or go back, as a clock may.
struct Rng(u64);
impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (self.0 >> 33) % n
    }
}

fn start(ctx: &Arc<Ctx>, i: u64, born: u64, dir: &std::path::Path) -> Modelled {
    start_keeping(ctx, i, born, dir, 64 << 20)
}

/// [`start`], a run whose log keeps `keep` bytes.
fn start_keeping(
    ctx: &Arc<Ctx>,
    i: u64,
    born: u64,
    _dir: &std::path::Path,
    keep: usize,
) -> Modelled {
    let mut job = named_job(&format!("m{i}"));
    job.name = Some(format!("j{i}"));
    job.retain = keep;
    job.output = Default::default();
    (job.out_base, job.out_end, job.born, job.last_ns) = (0, 0, born, 0);
    let cell: JobCell = Arc::new(Mutex::new(job));
    locked(&ctx.jobs.map).insert(("s".into(), format!("j{i}")), cell.clone());
    Modelled {
        cell,
        born,
        lines: Vec::new(),
        times: Vec::new(),
        open: [None, None],
        ended: false,
    }
}

impl Modelled {
    /// What the keeper and the follower do with a read: its time, then its bytes.
    fn write(&mut self, text: &str, stderr: bool, ns: u64) {
        let at = {
            let mut j = locked(&self.cell);
            let at = j.out_end;
            j.push_at(text.as_bytes(), stderr, ns);
            at
        };
        // A record says its time in microseconds.
        let last = self.times.last().map_or(0, |t| t.1);
        self.times.push((at, (ns / 1000 * 1000).max(last)));
        let mut whole = Vec::new();
        let s = usize::from(stderr);
        let mut off = at;
        for piece in text.split_inclusive('\n') {
            let t = self.time_at(off);
            let line = self.open[s].get_or_insert((t, Vec::new(), String::new()));
            let text = piece.trim_end_matches('\n');
            line.1.extend(off..off + text.len() as u64);
            line.2.push_str(text);
            while line.2.len() > PART_MAX {
                let rest = line.2.split_off(PART_MAX);
                let at = line.1.split_off(PART_MAX);
                whole.push((
                    line.0,
                    std::mem::replace(&mut line.1, at),
                    std::mem::replace(&mut line.2, rest),
                ));
                let first = line.1[0];
                let i = self.times.partition_point(|&(o, _)| o <= first);
                line.0 = item_time(self.times[i - 1].1, self.born);
            }
            off += piece.len() as u64;
            if piece.ends_with('\n') {
                whole.extend(self.open[s].take());
            }
        }
        for (t, at, text) in whole {
            self.close(t, &at, stderr, text);
        }
    }

    fn time_at(&self, off: u64) -> u64 {
        let i = self.times.partition_point(|&(o, _)| o <= off);
        item_time(self.times[i - 1].1, self.born)
    }

    /// A line, or the parts of a long one, each a line of the model.
    fn close(&mut self, t: u64, offsets: &[u64], stderr: bool, text: String) {
        let n = text.len().div_ceil(PART_MAX).max(1);
        for i in 0..n {
            let at = offsets[i * PART_MAX];
            let part = &text[i * PART_MAX..text.len().min((i + 1) * PART_MAX)];
            let t = if i == 0 { t } else { self.time_at(at) };
            self.lines.push((t, at, stderr, part.to_string()));
        }
    }

    fn end(&mut self, ns: u64) {
        for s in 0..2 {
            if let Some((t, at, text)) = self.open[s].take() {
                self.close(t, &at, s == ERR, text);
            }
        }
        let mut j = locked(&self.cell);
        j.k.phase = kernel::Phase::Ended {
            pgid: 7,
            code: 1,
            signal: None,
            at: 0,
            shell_told: true,
        };
        j.end_ns = ns.max(j.last_ns).max(j.born);
        // Nothing more is written: the writer's descriptors go, so a thousand runs fit under the limit.
        if let Some((_, writer)) = &mut j.output.try_lock().expect("unshared").test {
            *writer = None;
        }
        self.ended = true;
    }
}

/// What one read answered: its entry frames, its cursor, and what it said is older.
struct Answer {
    entries: Vec<Value>,
    cursor: Option<String>,
    before: Value,
    /// The lines it says it left out.
    skipped: u64,
    /// Whether it says there is more to read.
    more: bool,
}

async fn ask(ctx: &Arc<Ctx>, query: crate::LogsQuery) -> Answer {
    ask_reading(ctx, query, None).await
}

/// [`ask`], by a reader whose answers read for `budget`.
async fn ask_reading(ctx: &Arc<Ctx>, query: crate::LogsQuery, budget: Option<Duration>) -> Answer {
    ask_capped(ctx, query, budget, None).await
}

/// [`ask_reading`], by a reader whose answers stop waiting to have read enough after `cap`.
async fn ask_capped(
    ctx: &Arc<Ctx>,
    mut query: crate::LogsQuery,
    budget: Option<Duration>,
    cap: Option<Duration>,
) -> Answer {
    query.scope = Some("s".into());
    let mut r = open(ctx, query, false).unwrap();
    r.budget = budget.unwrap_or(r.budget);
    r.cap = cap.unwrap_or(r.cap);
    let (tx, mut rx) = tokio::sync::mpsc::channel::<Bytes>(64);
    let mut sink = Stream::new(Sink::new(tx, Duration::from_secs(60), None));
    let collect = tokio::spawn(async move {
        let mut got = Vec::new();
        while let Some(chunk) = rx.recv().await {
            got.extend_from_slice(&chunk);
        }
        got
    });
    let _ = run(&mut r, false, None, &mut sink).await;
    drop(sink);
    let got = collect.await.unwrap();
    let mut answer = Answer {
        entries: Vec::new(),
        cursor: None,
        before: Value::Null,
        skipped: 0,
        more: false,
    };
    for line in got.split(|&b| b == b'\n').filter(|l| !l.is_empty()) {
        let f: Value = serde_json::from_slice(line).unwrap();
        if f.get("type").is_some() {
            answer.entries.push(f);
            continue;
        }
        if let Some(c) = f["cursor"].as_str() {
            answer.cursor = Some(c.to_string());
        }
        answer.more |= f["more"] == true;
        answer.skipped += f["skipped_long_lines"].as_u64().unwrap_or(0);
        if let Some(b) = f.get("before") {
            answer.before = b.clone();
        }
    }
    answer
}

/// One read: its entry frames and its cursor.
async fn read_once(
    ctx: &Arc<Ctx>,
    cursor: Option<String>,
    limit: Option<u64>,
    tail: Option<u64>,
) -> (Vec<Value>, String) {
    let query = crate::LogsQuery {
        cursor,
        limit,
        tail,
        ..Default::default()
    };
    let a = ask(ctx, query).await;
    (a.entries, a.cursor.expect("a cursor"))
}

/// The newest `n` of a read, then every page before it, oldest first; and how many pages there were.
async fn page_back(ctx: &Arc<Ctx>, n: u64, range: &crate::LogsQuery) -> Vec<Value> {
    let mut query = range.clone();
    query.tail = Some(n);
    let mut got = Vec::new();
    for _ in 0..10_000 {
        let a = ask(ctx, query.clone()).await;
        let lines = a.entries.iter().filter(|e| e["type"] == "line").count() as u64;
        assert!(lines <= n, "a page of {n} holds {lines}");
        // A page back has no cursor: what comes next is the first answer's.
        assert_eq!(a.cursor.is_none(), query.before.is_some());
        got.splice(0..0, a.entries);
        match a.before.as_str() {
            Some(b) => query.before = Some(b.to_string()),
            None => return got,
        }
    }
    panic!("paging back did not end")
}

/// An entry by what identifies it.
fn ids(entries: &[Value]) -> Vec<String> {
    let mut ids: Vec<String> = entries
        .iter()
        .map(|e| {
            format!(
                "{} {} {} {} {}",
                e["job"], e["type"], e["stream"], e["offset"], e["t"]
            )
        })
        .collect();
    ids.sort();
    ids
}

/// P5, P6: pages back from the newest give every entry of a full read once; two ranges that meet give every
/// entry of the range they cover once, each on its own side; a tail or pages inside a range are that range.
async fn check_back_and_ranges(ctx: &Arc<Ctx>, jobs: &[Modelled], rng: &mut Rng, seed: u64) {
    let all = ask(ctx, crate::LogsQuery::default()).await.entries;
    let n = 1 + rng.below(9);
    let paged = page_back(ctx, n, &crate::LogsQuery::default()).await;
    assert_eq!(ids(&paged), ids(&all), "seed {seed}: pages of {n}");

    let mut times: Vec<u64> = jobs
        .iter()
        .flat_map(|j| j.lines.iter().map(|l| l.0))
        .collect();
    if times.is_empty() {
        return;
    }
    times.sort_unstable();
    // Ends on a line's own time, or just beside it.
    let mut end = || times[rng.below(times.len() as u64) as usize] + rng.below(3) - 1;
    let mut ends = [end(), end(), end()];
    ends.sort_unstable();
    let [a, b, c] = ends;
    let range = |since: u64, until: u64| crate::LogsQuery {
        since: Some(stamp::rfc3339(since)),
        until: Some(stamp::rfc3339(until)),
        ..Default::default()
    };
    for (since, until) in [(a, b), (b, c), (a, c)] {
        if since == until {
            continue;
        }
        let got = ask(ctx, range(since, until)).await.entries;
        let inside: Vec<Value> = all
            .iter()
            .filter(|e| {
                let t = e["t"].as_str().unwrap();
                *t >= *stamp::rfc3339(since) && *t < *stamp::rfc3339(until)
            })
            .cloned()
            .collect();
        assert_eq!(ids(&got), ids(&inside), "seed {seed}: {since}..{until}");
        let mut want: Vec<&str> = jobs
            .iter()
            .flat_map(|j| j.lines.iter())
            .filter(|l| (since..until).contains(&l.0))
            .map(|l| l.3.as_str())
            .collect();
        let mut had: Vec<&str> = got.iter().filter_map(|e| e["line"].as_str()).collect();
        want.sort_unstable();
        had.sort_unstable();
        assert!(had == want, "seed {seed}: {since}..{until}: lines differ");
        let paged = page_back(ctx, n, &range(since, until)).await;
        assert_eq!(
            ids(&paged),
            ids(&got),
            "seed {seed}: pages in {since}..{until}"
        );
    }
}

fn name_of(e: &Value) -> usize {
    e["job"].as_str().unwrap()[1..].parse().unwrap()
}

/// P1, P2, P4, P9: jobs that write whole lines, halves of lines and lines of many chunks on both streams, at
/// equal times and with the clock stepping back, start and end while a reader pages through them by cursor:
/// every line once, each stream of a job in order, one `started` and one `exited` after the job's lines. A tail
/// taken on the way holds exactly the newest lines by `(time, born, offset)`, and its cursor continues with
/// no line twice.
#[tokio::test]
async fn p1_p4_a_paged_read_and_a_tail_match_what_was_written() {
    for seed in 0..60u64 {
        let ctx = ctx();
        let dir = tempfile::tempdir().unwrap();
        let mut rng = Rng(seed * 977 + 5);
        let mut clock = 1_000_000_000u64;
        let mut jobs: Vec<Modelled> = Vec::new();
        let mut cursor = None;
        let mut got: Vec<Value> = Vec::new();
        let mut born = 0;
        let mut n = 0u64;
        for _step in 0..60 {
            match rng.below(8) {
                0 if jobs.len() < 5 => {
                    born += 1;
                    // A run born after another may still be born at an earlier clock.
                    jobs.push(start(
                        &ctx,
                        jobs.len() as u64,
                        1_000_000_000 + born,
                        dir.path(),
                    ));
                }
                1..=4 if !jobs.is_empty() => {
                    let j = rng.below(jobs.len() as u64) as usize;
                    if jobs[j].ended {
                        continue;
                    }
                    clock += [0, 0, 2_000_000, 5_000_000][rng.below(4) as usize];
                    let at = if rng.below(10) == 0 {
                        clock - 3_000_000
                    } else {
                        clock
                    };
                    let stderr = rng.below(3) == 0;
                    let mut text = String::new();
                    for _ in 0..=rng.below(4) {
                        n += 1;
                        let long = match rng.below(40) {
                            0 => 20_000,
                            1 => 90_000,
                            _ => 0,
                        };
                        text.push_str(&format!("{n}{}", "x".repeat(long)));
                        if rng.below(5) != 0 {
                            text.push('\n');
                        }
                    }
                    jobs[j].write(&text, stderr, at);
                }
                5 if !jobs.is_empty() => {
                    let j = rng.below(jobs.len() as u64) as usize;
                    if !jobs[j].ended && rng.below(3) == 0 {
                        jobs[j].end(clock);
                    }
                }
                6 => {
                    let limit = Some(1 + rng.below(6));
                    let (e, c) = read_once(&ctx, cursor.clone(), limit, None).await;
                    got.extend(e);
                    cursor = Some(c);
                }
                7 => check_tail(&ctx, &jobs, 1 + rng.below(12), seed).await,
                _ if rng.below(3) == 0 => {
                    check_back_and_ranges(&ctx, &jobs, &mut rng, seed).await;
                }
                _ => {}
            }
        }
        for j in &mut jobs {
            if !j.ended {
                j.end(clock);
            }
        }
        check_tail(&ctx, &jobs, 1 + rng.below(12), seed).await;
        check_back_and_ranges(&ctx, &jobs, &mut rng, seed).await;
        loop {
            let (e, c) = read_once(&ctx, cursor.clone(), Some(3), None).await;
            cursor = Some(c);
            if e.is_empty() {
                break;
            }
            got.extend(e);
        }
        for (i, job) in jobs.iter().enumerate() {
            let mine: Vec<&Value> = got.iter().filter(|e| name_of(e) == i).collect();
            for stderr in [false, true] {
                let mut want: Vec<_> = job.lines.iter().filter(|l| l.2 == stderr).collect();
                want.sort_by_key(|l| l.1);
                let want: Vec<(u64, &str)> = want.iter().map(|l| (l.1, l.3.as_str())).collect();
                let had: Vec<(u64, &str)> = mine
                    .iter()
                    .filter(|e| e["type"] == "line" && (e["stream"] == "stderr") == stderr)
                    .map(|e| (e["offset"].as_u64().unwrap(), e["line"].as_str().unwrap()))
                    .collect();
                let short =
                    |v: &[(u64, &str)]| v.iter().map(|l| (l.0, l.1.len())).collect::<Vec<_>>();
                assert!(
                    had == want,
                    "seed {seed} job {i} stderr {stderr}: (offset, length) {:?} / {:?}",
                    short(&had),
                    short(&want),
                );
            }
            let kinds: Vec<&str> = mine.iter().map(|e| e["type"].as_str().unwrap()).collect();
            assert_eq!(
                kinds.iter().filter(|k| **k == "started").count(),
                1,
                "seed {seed}"
            );
            assert_eq!(
                kinds.iter().filter(|k| **k == "exited").count(),
                1,
                "seed {seed}"
            );
            assert_eq!(
                kinds.first(),
                Some(&"started"),
                "seed {seed} job {i}: {kinds:?}"
            );
            assert_eq!(
                kinds.last(),
                Some(&"exited"),
                "seed {seed} job {i}: {kinds:?}"
            );
        }
    }
}

async fn check_tail(ctx: &Arc<Ctx>, jobs: &[Modelled], n: u64, seed: u64) {
    let (tail, cursor) = read_once(ctx, None, None, Some(n)).await;
    let mut all: Vec<_> = jobs
        .iter()
        .flat_map(|j| j.lines.iter().map(|l| ((l.0, j.born, l.1), l.3.as_str())))
        .collect();
    all.sort();
    let mut want: Vec<&str> = all[all.len().saturating_sub(n as usize)..]
        .iter()
        .map(|l| l.1)
        .collect();
    let mut had: Vec<&str> = tail
        .iter()
        .filter(|e| e["type"] == "line")
        .map(|e| e["line"].as_str().unwrap())
        .collect();
    want.sort_unstable();
    had.sort_unstable();
    let short = |v: &[&str]| {
        v.iter()
            .map(|l| l[..l.len().min(8)].to_string())
            .collect::<Vec<_>>()
    };
    assert!(
        had == want,
        "seed {seed} tail {n}: {:?} / {:?}",
        short(&had),
        short(&want)
    );
    let (next, _) = read_once(ctx, Some(cursor), None, None).await;
    assert!(next.is_empty(), "seed {seed} after tail {n}: {next:?}");
}

/// P11: 1,000 finished runs cost the cursor nothing, read to the end, part of the way or as a tail.
// A unit test: the state needs a cursor that leaves a run out with its mark past a line that ends late, which
// the server makes only when its hints do not fit (many runs), at a point no caller chooses.
/// LG43: a run left out of a cursor is read again by the mark. A page that ends before that read is past what was
/// given never names the run behind it: each line comes once, and the pages end. Two runs written at the same
/// times, so lines sit at the mark's time in both.
#[tokio::test]
async fn a_run_read_again_by_the_mark_is_never_named_behind_what_was_given() {
    const AFTER: u64 = 1200;
    let ctx = ctx();
    let dir = tempfile::tempdir().unwrap();
    let mut jobs = [0, 1].map(|i| start(&ctx, i, 1_000_000_000 + i, dir.path()));
    for j in &mut jobs {
        j.write("head", false, 2_000_000_000);
    }
    // More than one read takes, so that the first read of a run ends with the line still open.
    for i in 0..AFTER {
        for j in &mut jobs {
            j.write(&format!("{i:070}\n"), true, 3_000_000_000 + i * 2_000_000);
        }
    }
    for j in &mut jobs {
        j.write(" tail\n", false, 9_000_000_000);
        j.end(9_000_000_000);
    }
    // What a page that gave both heads, each in one read with its end, leaves: no run named, the mark at the
    // later head.
    let head = execd_jobs::logs::Key {
        time: 2_000_000_000,
        job: jobs[1].born,
        pos: 0,
        rank: execd_jobs::logs::LINE,
    };
    let want = Want {
        names: Vec::new(),
        run: None,
        stream: [true, true],
        query: None,
        context: 0,
        counted: false,
    };
    let mut cursor = to_token(&CursorDoc {
        v: 4,
        q: query_hash(Some("s"), &want),
        k: wire_key(head),
        s: jobs[1].born,
        r: [0, u64::MAX],
        o: Vec::new(),
        p: None,
    });
    let mut got: HashMap<(usize, String), u64> = HashMap::new();
    let mut pages = 0;
    loop {
        let (entries, next) = read_once(&ctx, Some(cursor), Some(100), None).await;
        cursor = next;
        let lines = entries.iter().filter(|e| e["type"] == "line");
        let before = got.len();
        for e in lines.clone() {
            let line = e["line"].as_str().unwrap().to_string();
            *got.entry((name_of(e), line)).or_default() += 1;
        }
        if lines.count() == 0 {
            break;
        }
        assert!(got.len() > before, "a page with nothing new: {entries:?}");
        pages += 1;
        assert!(pages < 100, "the pages do not end");
    }
    let twice: Vec<_> = got.iter().filter(|(_, n)| **n != 1).take(4).collect();
    assert!(twice.is_empty(), "given more than once: {twice:?}");
    for j in 0..2 {
        for i in 0..AFTER {
            assert!(got.contains_key(&(j, format!("{i:070}"))), "{j}: {i} lost");
        }
    }
    assert_eq!(got.len() as u64, 2 * AFTER, "a head was given again");
}

/// The cursor of `query` that names no run: what was at or before `mark` was given.
fn naming_no_run(ctx: &Arc<Ctx>, query: &crate::LogsQuery, mark: (u64, u64), seen: u64) -> String {
    let mut query = query.clone();
    query.scope = Some("s".into());
    let r = open(ctx, query, false).unwrap();
    let mut doc: CursorDoc = from_token(&r.cursor()).unwrap();
    doc.k = wire_key(execd_jobs::logs::Key {
        time: mark.0,
        job: mark.1,
        pos: 0,
        rank: execd_jobs::logs::LINE,
    });
    doc.s = seen;
    doc.o = Vec::new();
    to_token(&doc)
}

/// A search nothing matches, its answers reading for no time.
fn absent() -> crate::LogsQuery {
    crate::LogsQuery {
        query: Some("absent".into()),
        ..Default::default()
    }
}

/// LG29, LG43: a search with context holds the last lines of a run it reads again by the mark, and so does not
/// name the run even at its end. It may not end its answer there as if it had got somewhere.
#[tokio::test]
async fn a_search_with_context_that_reads_a_run_again_moves_its_cursor() {
    let _shared = CROWD.read().await;
    let ctx = ctx();
    let dir = tempfile::tempdir().unwrap();
    let mut j = start(&ctx, 0, 1_000_000_000, dir.path());
    for i in 0..3 {
        j.write("x\n", false, 2_000_000_000 + i * 2_000_000);
    }
    j.end(3_000_000_000);
    let query = crate::LogsQuery {
        context: Some(3),
        ..absent()
    };
    let mut cursor = naming_no_run(&ctx, &query, (2_004_000_000, j.born), j.born);
    for _ in 0..5 {
        let mut query = query.clone();
        query.cursor = Some(cursor.clone());
        let a = ask_reading(&ctx, query, Some(Duration::ZERO)).await;
        if !a.more {
            return;
        }
        let next = a.cursor.expect("a cursor");
        assert_ne!(next, cursor, "an answer that got nowhere: {:?}", a.entries);
        cursor = next;
    }
    panic!("reading on does not end");
}

// A unit test, as those below: the cursor is one the server makes only when its hints do not fit.
/// LG29, LG43: a search of a long ended run read again by the mark, matching next to nothing, past a line that
/// stays open for many reads. It lets another search read while it goes, every answer that says there is more
/// moves the cursor, the answers are few, and each match past the mark comes once.
#[tokio::test]
async fn a_search_of_a_long_run_read_again_by_the_mark_gets_through_it() {
    let _shared = CROWD.read().await;
    let ctx = ctx();
    let dir = tempfile::tempdir().unwrap();
    let mut j = start(&ctx, 0, 1_000_000_000, dir.path());
    j.write("head", false, 2_000_000_000);
    let at = |i: u64| 3_000_000_000 + i * 2_000_000;
    // Some 300 KiB while the line is open, several reads of it.
    for i in 0..4200 {
        let what = match i {
            500 => "needle given",
            1500 => "needle early",
            _ => "hay",
        };
        j.write(&format!("{what} {i:060}\n"), true, at(i));
    }
    j.write(" tail\n", false, at(4200));
    for i in 4201..5000 {
        let what = if i == 4500 { "needle late" } else { "hay" };
        j.write(&format!("{what} {i:060}\n"), true, at(i));
    }
    j.end(at(5000));
    // Another run beside it: the mark passes nothing until both have been read, so an answer is two reads at least.
    let mut other_run = start(&ctx, 1, 1_000_000_001, dir.path());
    other_run.write("hay\n", false, at(1100));
    other_run.end(at(5000));
    for (text, want) in [
        ("absent", &[][..]),
        ("needle", &["needle early", "needle late"][..]),
    ] {
        let query = crate::LogsQuery {
            query: Some(text.into()),
            ..Default::default()
        };
        let mut cursor = naming_no_run(&ctx, &query, (at(1000), j.born), other_run.born);

        // Another search asks for the turn while the first answer is being read.
        let mut r = open(
            &ctx,
            crate::LogsQuery {
                scope: Some("s".into()),
                cursor: Some(cursor.clone()),
                ..query.clone()
            },
            false,
        )
        .unwrap();
        r.budget = Duration::ZERO;
        assert!(r.take_turn().await);
        let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let other = tokio::spawn({
            let done = done.clone();
            async move {
                let _turn = super::turn::TURN.acquire().await.unwrap();
                !done.load(Ordering::Relaxed)
            }
        });
        let (tx, mut rx) = tokio::sync::mpsc::channel::<Bytes>(64);
        let drain = tokio::spawn(async move { while rx.recv().await.is_some() {} });
        let mut sink = Stream::new(Sink::new(tx, Duration::from_secs(60), None));
        let _ = run(&mut r, false, None, &mut sink).await;
        done.store(true, Ordering::Relaxed);
        drop(sink);
        drain.await.unwrap();
        assert!(
            other.await.unwrap(),
            "{text}: the turn was kept to the answer's end"
        );

        let (mut got, mut answers) = (Vec::new(), 0);
        loop {
            let mut query = query.clone();
            query.cursor = Some(cursor.clone());
            let a = ask_reading(&ctx, query, Some(Duration::ZERO)).await;
            answers += 1;
            assert!(answers <= 20, "{text}: {answers} answers for one run");
            for e in a.entries.iter().filter(|e| e["type"] == "line") {
                let line = e["line"].as_str().unwrap();
                got.push(
                    line.trim_end_matches(|c: char| c.is_ascii_digit() || c == ' ')
                        .to_string(),
                );
            }
            if !a.more {
                break;
            }
            let next = a.cursor.expect("a cursor");
            assert_ne!(next, cursor, "{text}: an answer that got nowhere");
            cursor = next;
        }
        assert_eq!(got, want, "{text}");
    }
}

// A unit test, as the two below: the cursor that leaves a run out with its mark inside the run is one the
// server makes only when its hints do not fit, at a point no caller chooses.
/// LG29, LG43: a run read again by the mark whose output, all of it given, was evicted since is not left out for
/// ever: every answer that says there is more moves the cursor.
#[tokio::test]
async fn a_skipped_run_whose_output_was_evicted_does_not_hold_the_cursor() {
    let _shared = CROWD.read().await;
    let ctx = ctx();
    let dir = tempfile::tempdir().unwrap();
    let mut j = start(&ctx, 0, 1_000_000_000, dir.path());
    for i in 0..3 {
        j.write("x\n", false, 2_000_000_000 + i * 2_000_000);
    }
    j.end(3_000_000_000);
    {
        let mut job = locked(&j.cell);
        // Every byte of it is gone.
        job.output = Default::default();
        job.out_base = job.out_end;
    }
    let mut cursor = naming_no_run(&ctx, &absent(), (2_004_000_000, j.born), j.born);
    for _ in 0..5 {
        let mut query = absent();
        query.cursor = Some(cursor.clone());
        let a = ask_reading(&ctx, query, Some(Duration::ZERO)).await;
        if !a.more {
            return;
        }
        let next = a.cursor.expect("a cursor");
        assert_ne!(next, cursor, "an answer that got nowhere: {:?}", a.entries);
        cursor = next;
    }
    panic!("reading on does not end");
}

/// LG16, LG29: a run that can still write is never left out, and a search that reads it again by the mark, with a
/// line it holds open from before the mark and a writer that does not stop, ends its answer at its budget: not
/// only once the ring has dropped that line.
#[tokio::test]
async fn a_search_of_a_running_run_read_by_the_mark_ends_its_answer() {
    let ctx = ctx();
    let dir = tempfile::tempdir().unwrap();
    let mut j = start(&ctx, 0, 1_000_000_000, dir.path());
    j.write("head", false, 2_000_000_000);
    j.write("x\n", true, 3_000_000_000);
    let asked = naming_no_run(&ctx, &absent(), (3_000_000_000, j.born), j.born);
    let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let writer = tokio::task::spawn_blocking({
        let (cell, done) = (j.cell.clone(), done.clone());
        move || {
            let chunk = format!("{:070}\n", 0).repeat(4096);
            let start = std::time::Instant::now();
            for ns in (4_000_000_000_u64..).step_by(2_000_000) {
                if done.load(Ordering::Relaxed) || start.elapsed() > Duration::from_secs(20) {
                    break;
                }
                crate::jobs::output::push_running(&cell, chunk.as_bytes(), true, ns);
            }
        }
    });
    let mut query = absent();
    query.cursor = Some(asked.clone());
    let began = std::time::Instant::now();
    let a = ask_reading(&ctx, query, Some(Duration::ZERO)).await;
    let took = began.elapsed();
    let dropped = locked(&j.cell).out_base;
    done.store(true, Ordering::Relaxed);
    writer.await.unwrap();
    assert!(took < Duration::from_secs(10), "the answer took {took:?}");
    assert_eq!(dropped, 0, "the answer came only once the ring had lapped");
    assert!(a.more, "nothing more, with a writer writing");
    let next = a.cursor.expect("a cursor");
    assert_ne!(next, asked);
    let doc: CursorDoc = from_token(&next).unwrap();
    assert_eq!(doc.o.len(), 1, "a running run was left out");
}

/// What a search of `query` gives read on answer by answer until none says more. Every answer that does comes
/// with a cursor none before it had.
async fn read_through(
    ctx: &Arc<Ctx>,
    query: &crate::LogsQuery,
    mut cursor: Option<String>,
    mut rng: Option<&mut Rng>,
    what: &str,
) -> (Vec<Value>, usize) {
    let (mut got, mut seen) = (Vec::new(), std::collections::HashSet::new());
    for answers in 1.. {
        let mut query = query.clone();
        query.cursor.clone_from(&cursor);
        let mut budget = None;
        if let Some(rng) = rng.as_deref_mut() {
            query.limit = [None, Some(1 + rng.below(6)), Some(100)][rng.below(3) as usize];
            budget = [None, Some(Duration::ZERO)][rng.below(2) as usize];
        }
        let a = ask_reading(ctx, query, budget).await;
        got.extend(a.entries);
        if !a.more {
            return (got, answers);
        }
        let next = a.cursor.expect("a cursor");
        assert!(seen.insert(next.clone()), "{what}: a cursor given before");
        cursor = Some(next);
        assert!(answers < 20_000, "{what}: reading on does not end");
    }
    unreachable!()
}

/// The lines among `entries`, each as its job, stream, offset and length, sorted.
fn lines_given(entries: &[Value]) -> Vec<(usize, bool, u64, String)> {
    let mut lines: Vec<_> = entries
        .iter()
        .filter(|e| e["type"] == "line")
        .map(|e| {
            (
                name_of(e),
                e["stream"] == "stderr",
                e["offset"].as_u64().unwrap(),
                e["line"].as_str().unwrap().to_owned(),
            )
        })
        .collect();
    lines.sort_unstable();
    lines
}

/// P1, LG29, LG43: searches read on in answers of random sizes, many runs writing and ending between them at
/// equal times and later ones, some keeping less than they write: together the answers are the matching lines of
/// a plain list, each once. A run that lost output may miss lines, and no other. With context, on runs that are
/// done, they are the lines one answer gives.
#[tokio::test]
async fn p1_a_search_read_on_in_any_answers_gives_each_match_once() {
    let mut laps = 0;
    for seed in 0..40u64 {
        let ctx = ctx();
        let dir = tempfile::tempdir().unwrap();
        let mut rng = Rng(seed * 7919 + 3);
        let mut clock = 2_000_000_000u64;
        let mut jobs: Vec<Modelled> = Vec::new();
        let query = crate::LogsQuery {
            query: Some("7".into()),
            ..Default::default()
        };
        let (mut got, mut cursor, mut n) = (Vec::new(), None, 0u64);
        // Some seeds have more runs than a cursor names part read.
        let most = [3, 8, 45][(seed % 3) as usize];
        let keep = if seed % 4 == 0 { 1500 } else { 64 << 20 };
        for _step in 0..250 {
            match rng.below(10) {
                0 | 1 if jobs.len() < most => {
                    let i = jobs.len() as u64;
                    jobs.push(start_keeping(&ctx, i, 1_000_000_000 + i, dir.path(), keep));
                }
                2..=6 if !jobs.is_empty() => {
                    let j = rng.below(jobs.len() as u64) as usize;
                    if jobs[j].ended {
                        continue;
                    }
                    clock += [0, 0, 2_000_000][rng.below(3) as usize];
                    let mut text = String::new();
                    // Where the rings drop output, a write now and then is long enough to fill a chunk or more.
                    let long = keep < 64 << 20 && rng.below(6) == 0;
                    for _ in 0..=if long {
                        500 + rng.below(2000)
                    } else {
                        rng.below(6)
                    } {
                        n += 1;
                        text.push_str(&format!("{n}-{}", "x".repeat(rng.below(60) as usize)));
                        if rng.below(5) != 0 {
                            text.push('\n');
                        }
                    }
                    jobs[j].write(&text, rng.below(3) == 0, clock);
                }
                7 if !jobs.is_empty() => {
                    let j = rng.below(jobs.len() as u64) as usize;
                    if !jobs[j].ended && rng.below(2) == 0 {
                        jobs[j].end(clock);
                    }
                }
                8 => {
                    let mut query = query.clone();
                    query.cursor.clone_from(&cursor);
                    query.limit = Some(1 + rng.below(8));
                    let budget = [None, Some(Duration::ZERO)][rng.below(2) as usize];
                    let a = ask_reading(&ctx, query, budget).await;
                    got.extend(a.entries);
                    cursor = a.cursor;
                }
                _ => {}
            }
        }
        for j in &mut jobs {
            if !j.ended {
                j.end(clock);
            }
        }
        let what = format!("seed {seed}");
        let (rest, _) = read_through(&ctx, &query, cursor, Some(&mut rng), &what).await;
        got.extend(rest);
        let had = lines_given(&got);
        for (i, job) in jobs.iter().enumerate() {
            let lapped = locked(&job.cell).out_base > 0;
            for stderr in [false, true] {
                let mine: Vec<(u64, &str)> = had
                    .iter()
                    .filter(|l| l.0 == i && l.1 == stderr)
                    .map(|l| (l.2, l.3.as_str()))
                    .collect();
                let mut want: Vec<(u64, &str)> = job
                    .lines
                    .iter()
                    .filter(|l| l.2 == stderr && l.3.contains('7'))
                    .map(|l| (l.1, l.3.as_str()))
                    .collect();
                want.sort_unstable();
                laps += usize::from(lapped);
                if lapped {
                    let mut once = mine.clone();
                    once.dedup();
                    assert_eq!(once, mine, "{what} job {i}: a line twice");
                    // The rest of a line whose start the ring dropped is not one of the list's.
                    assert!(
                        mine.iter().all(|l| want.contains(l)),
                        "{what} job {i}: {mine:?} not of {want:?}"
                    );
                } else {
                    assert_eq!(mine, want, "{what} job {i} stderr {stderr}");
                }
            }
        }
        if keep < 64 << 20 {
            continue;
        }
        for context in [1, 3] {
            let query = crate::LogsQuery {
                context: Some(context),
                ..query.clone()
            };
            let (whole, _) = read_through(&ctx, &query, None, None, &what).await;
            let (paged, _) = read_through(&ctx, &query, None, Some(&mut rng), &what).await;
            assert_eq!(
                lines_given(&paged),
                lines_given(&whole),
                "{what} context {context}"
            );
        }
    }
    assert!(laps > 0, "no run dropped output");
}

/// LG29, LG43: a thousand runs that wrote side by side and ended, and a search that matches nothing: it ends, on a
/// cursor that stays small, having read little more than is held.
#[tokio::test]
async fn p11_a_search_nothing_matches_gets_through_a_thousand_runs_side_by_side() {
    let _shared = CROWD.read().await;
    gets_through_side_by_side(1000, None).await;
}

/// LG29, LG43: the same on a machine so slow that an answer's time is gone at its first read. What an answer
/// reads again to get back to where the last one ended does not come out of that time.
#[tokio::test]
async fn a_search_whose_answers_have_no_time_reads_little_more_than_is_held() {
    let _shared = CROWD.read().await;
    gets_through_side_by_side(100, Some(Duration::ZERO)).await;
}

/// LG29: an answer that has read for its cap ends at its first later cursor, short of having read as much again,
/// and the answers still give every match once.
#[tokio::test]
async fn a_search_whose_answers_are_past_their_cap_stops_at_a_later_cursor() {
    let _shared = CROWD.read().await;
    let ctx = ctx();
    let dir = tempfile::tempdir().unwrap();
    let mut jobs: Vec<Modelled> = (0..100)
        .map(|i| start(&ctx, i, 1_000_000_000 + i, dir.path()))
        .collect();
    for j in &mut jobs {
        j.write("hay\nneedle\n", false, 2_000_000_000);
        j.end(3_000_000_000);
    }
    let query = crate::LogsQuery {
        query: Some("needle".into()),
        ..Default::default()
    };
    let (mut cursor, mut got) = (None, Vec::new());
    let mut seen = std::collections::HashSet::new();
    let mut answers = 0;
    loop {
        let mut query = query.clone();
        query.cursor.clone_from(&cursor);
        let zero = Some(Duration::ZERO);
        let a = ask_capped(&ctx, query, zero, zero).await;
        answers += 1;
        got.extend(a.entries);
        if !a.more {
            break;
        }
        let next = a.cursor.expect("a cursor");
        assert!(seen.insert(next.clone()), "a cursor given before");
        cursor = Some(next);
        assert!(answers < 1000, "reading on does not end");
    }
    let lines = lines_given(&got);
    assert_eq!(lines.len(), 100);
    assert!(lines.windows(2).all(|w| w[0] != w[1]), "a match twice");
    // Each answer that waited to read as much again would take in many runs at once.
    assert!(answers > 100, "only {answers} answers");
}

/// `runs` runs that wrote side by side and ended, searched for what none says, by answers that each read for
/// `budget`.
async fn gets_through_side_by_side(runs: u64, budget: Option<Duration>) {
    let ctx = ctx();
    let dir = tempfile::tempdir().unwrap();
    let mut jobs: Vec<Modelled> = (0..runs)
        .map(|i| start(&ctx, i, 1_000_000_000 + i, dir.path()))
        .collect();
    let chunk = format!("{}\n", "h".repeat(200)).repeat(5);
    // One run at a time, its writer gone with its end: a thousand fit under the descriptor limit.
    for j in &mut jobs {
        for tick in 0..4 {
            j.write(&chunk, false, 2_000_000_000 + tick * 2_000_000);
        }
        j.end(3_000_000_000);
    }
    let held = 4 * runs * chunk.len() as u64;
    let before = super::source::READ.get();
    let mut cursor: Option<String> = None;
    let mut seen = std::collections::HashSet::new();
    let mut answers = 0;
    loop {
        let mut query = absent();
        query.cursor.clone_from(&cursor);
        let began = std::time::Instant::now();
        let a = ask_reading(&ctx, query, budget).await;
        answers += 1;
        assert!(
            began.elapsed() < Duration::from_secs(10),
            "one answer ran on"
        );
        let next = a.cursor.expect("a cursor");
        assert!(next.len() < 2048, "{} characters", next.len());
        if !a.more {
            break;
        }
        assert!(seen.insert(next.clone()), "a cursor given before");
        cursor = Some(next);
        assert!(answers < 100, "reading on does not end");
    }
    let read = super::source::READ.get() - before;
    println!("{runs} runs: {answers} answers, {read} bytes read of {held} held");
    assert!(read < 4 * held, "{read} bytes read of {held} held");
}

/// LG21, LG43: a run whose lines all have one time, and a search of it read on in answers that read for no
/// time, still gets through: its cursor names it by offsets.
#[tokio::test]
async fn a_search_of_a_run_of_one_time_gets_through_it() {
    let _shared = CROWD.read().await;
    let ctx = ctx();
    let dir = tempfile::tempdir().unwrap();
    let mut j = start(&ctx, 0, 1_000_000_000, dir.path());
    for i in 0..3000u64 {
        let what = if i % 1000 == 7 { "needle" } else { "hay" };
        j.write(&format!("{what} {i:060}\n"), false, 2_000_000_000);
    }
    j.end(2_000_000_000);
    let query = crate::LogsQuery {
        query: Some("needle".into()),
        ..Default::default()
    };
    let mut cursor = None;
    let mut got = Vec::new();
    for answers in 0.. {
        let mut query = query.clone();
        query.cursor.clone_from(&cursor);
        let a = ask_reading(&ctx, query, Some(Duration::ZERO)).await;
        got.extend(a.entries);
        if !a.more {
            break;
        }
        assert_ne!(a.cursor, cursor);
        cursor = a.cursor;
        assert!(answers < 40, "reading on does not end");
    }
    assert_eq!(lines_given(&got).len(), 3);
}

#[tokio::test]
async fn p11_a_thousand_finished_runs_leave_a_small_cursor() {
    let ctx = ctx();
    let dir = tempfile::tempdir().unwrap();
    for i in 0..1000u64 {
        let mut j = start(&ctx, i, 1_000_000_000 + i, dir.path());
        j.write("x\n", false, 2_000_000_000 + i * 2_000_000);
        j.end(2_000_000_000 + i * 2_000_000);
    }
    for (what, limit, tail) in [
        ("all", None, None),
        ("page", Some(100), None),
        ("tail", None, Some(10)),
    ] {
        let (entries, cursor) = read_once(&ctx, None, limit, tail).await;
        assert!(!entries.is_empty());
        println!(
            "p11 {what}: {} entries, cursor {} bytes",
            entries.len(),
            cursor.len()
        );
        assert!(
            cursor.len() < 2048,
            "{what}: {} bytes: {cursor}",
            cursor.len()
        );
    }
}

/// P3: a log that laps a tail between its scan and its read loses nothing silently: the next read says the gap.
#[tokio::test]
async fn a_tail_lapped_by_its_job_says_the_gap() {
    let ctx = ctx();
    let mut job = named_job("m");
    job.retain = 64 * 1024;
    job.output = Default::default();
    (job.out_base, job.out_end) = (0, 0);
    job.push(b"first\n", false);
    let cell: JobCell = Arc::new(Mutex::new(job));
    locked(&ctx.jobs.map).insert(("s".into(), "j".into()), cell.clone());
    let query = crate::LogsQuery {
        scope: Some("s".into()),
        tail: Some(5),
        ..Default::default()
    };
    let mut r = open(&ctx, query, false).unwrap();
    r.tail = None;
    r.tailing = true;
    r.find_tail(5).await;
    for _ in 0..4096 {
        locked(&cell).push(&[b'x'; 63], false);
        locked(&cell).push(b"\n", false);
    }
    let base = locked(&cell).out_base;
    assert!(base > 6, "the ring did not lap the scan: base {base}");
    let (tx, mut rx) = tokio::sync::mpsc::channel::<Bytes>(1);
    let mut out = Stream::new(Sink::new(tx, Duration::from_secs(60), None));
    let _ = r.round(&mut out).await;
    // Whether the scan's segment is still held, lapped as it is, is up to the other outputs read in this
    // process: what the round gave from it is not lost, and the gap is the rest.
    let _ = out.hand(false).await;
    let mut given = 0;
    while let Ok(batch) = rx.try_recv() {
        for entry in batch.split(|&b| b == b'\n').filter(|e| !e.is_empty()) {
            let entry: Value = serde_json::from_slice(entry).unwrap();
            if entry["type"] == "line" {
                assert_eq!(entry["line"], "first", "{entry}");
                given += 6;
            }
        }
    }
    assert!(given <= 6, "a line given twice");
    r.tail_done();
    let cursor = r.cursor();
    let (next, _) = read_once(&ctx, Some(cursor), Some(1), None).await;
    let gap = next.iter().find(|v| v["type"] == "gap");
    // The dropped bytes and the fragment of the line cut at the edge: lines of 64 bytes after 6.
    let whole = 6 + (base - 6).div_ceil(64) * 64;
    let bytes = gap.expect("no gap")["bytes"].as_u64().unwrap();
    assert_eq!(given + bytes, whole, "{given} given: {next:?}");
}

/// P5, P3: a log that has dropped output, paged back to its start: every line held once, and one gap with
/// the bytes dropped, the same as a read from the start tells.
#[tokio::test]
async fn p5_paging_back_a_lapped_ring_ends_at_one_gap() {
    for (lines, page) in [(4096u64, 100u64), (4096, 1), (2000, 7)] {
        let ctx = ctx();
        let mut job = named_job("m");
        job.retain = 64 * 1024;
        job.output = Default::default();
        (job.out_base, job.out_end) = (0, 0);
        for i in 0..lines {
            // 71 bytes, so the log's first byte is inside a line.
            let ns = 2_000_000_000 + i * 2_000_000;
            job.push_at(format!("{i:070}\n").as_bytes(), false, ns);
        }
        assert!(job.out_base > 0);
        locked(&ctx.jobs.map).insert(("s".into(), "j".into()), Arc::new(Mutex::new(job)));
        let all = ask(&ctx, crate::LogsQuery::default()).await.entries;
        let gaps: Vec<&Value> = all.iter().filter(|e| e["type"] == "gap").collect();
        assert_eq!(gaps.len(), 1, "{gaps:?}");
        if page > 1 {
            let paged = page_back(&ctx, page, &crate::LogsQuery::default()).await;
            assert_eq!(ids(&paged), ids(&all), "pages of {page}");
            let again: Vec<&Value> = paged.iter().filter(|e| e["type"] == "gap").collect();
            assert_eq!(again, gaps);
        }
        // Just the lines held, so the oldest page is also the first.
        let held = all.iter().filter(|e| e["type"] == "line").count() as u64;
        let a = ask(
            &ctx,
            crate::LogsQuery {
                tail: Some(held),
                ..Default::default()
            },
        )
        .await;
        assert_eq!(a.before, Value::Null, "nothing older is kept");
        assert_eq!(ids(&a.entries), ids(&all));
    }
}

/// P1: a follower cut again and again, each time resuming from its last cursor frame while the job writes,
/// is given every line once.
#[tokio::test]
async fn p1_a_follower_cut_twenty_times_misses_and_repeats_nothing() {
    let ctx = ctx();
    let dir = tempfile::tempdir().unwrap();
    let mut job = start(&ctx, 0, 1_000, dir.path());
    let mut written = 0u64;
    let mut got: Vec<String> = Vec::new();
    let mut cursor: Option<String> = None;
    for cut in 0..20u64 {
        let query = crate::LogsQuery {
            scope: Some("s".into()),
            follow: true,
            cursor: cursor.clone(),
            ..Default::default()
        };
        let mut r = open(&ctx, query, false).unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::channel::<Bytes>(1);
        let mut sink = Stream::new(Sink::new(tx, Duration::from_secs(60), None));
        let follower = tokio::spawn(async move {
            let _ = run(&mut r, true, None, &mut sink).await;
        });
        // Read some batches, committing each at its cursor frame, then leave.
        let mut pending: Vec<String> = Vec::new();
        let mut commits = 0;
        while commits <= cut % 3 {
            // Several batches a write, so a cut falls inside one read.
            // Once no read holds the output: nothing is awaited between this and the write.
            let output = locked(&job.cell).output.clone();
            drop(output.lock().await);
            let from = written + 1;
            written += 100 * (1 + cut % 5);
            let text: String = (from..=written).map(|n| format!("{n:0400}\n")).collect();
            job.write(&text, false, 2_000_000_000 + written * 2_000_000);
            ctx.jobs.changed.send_modify(|_| {});
            let chunk = rx.recv().await.expect("a batch");
            for line in chunk.split(|&b| b == b'\n').filter(|l| !l.is_empty()) {
                let f: Value = serde_json::from_slice(line).unwrap();
                if let Some(c) = f["cursor"].as_str() {
                    cursor = Some(c.to_string());
                    got.append(&mut pending);
                    commits += 1;
                } else if let Some(l) = f["line"].as_str() {
                    pending.push(l.to_string());
                }
            }
        }
        drop(rx);
        follower.await.unwrap();
    }
    let (rest, _) = read_once(&ctx, cursor, None, None).await;
    got.extend(
        rest.iter()
            .filter_map(|e| e["line"].as_str().map(str::to_string)),
    );
    let got: Vec<u64> = got.iter().map(|l| l.parse().unwrap()).collect();
    let want: Vec<u64> = (1..=written).collect();
    assert!(written > 1000);
    assert_eq!(got, want);
}

/// P3: a run removed while its reader was not done with it is one gap with no size, naming it, told once;
/// one that had been read to its end is nothing.
#[tokio::test]
async fn p3_a_run_removed_before_it_was_read_is_announced_once() {
    let ctx = ctx();
    let dir = tempfile::tempdir().unwrap();
    let mut half = start(&ctx, 0, 1_000, dir.path());
    half.write("a\nb\nc\n", false, 2_000_000_000);
    let mut done = start(&ctx, 1, 2_000, dir.path());
    done.write("x\n", false, 1_500_000_000);
    done.end(1_500_000_000);
    let (first, cursor) = read_once(&ctx, None, Some(2), None).await;
    assert!(first.iter().any(|e| e["line"] == "a"), "{first:?}");
    for name in ["j0", "j1"] {
        let mut map = locked(&ctx.jobs.map);
        let cell = map.get(&("s".into(), name.into())).expect("there");
        assert_eq!(
            map.take(&[(("s".into(), name.into()), cell.clone())]).len(),
            1
        );
        locked(&cell).k.removed = true;
    }
    let (next, cursor) = read_once(&ctx, Some(cursor), None, None).await;
    assert_eq!(next.len(), 1, "{next:?}");
    assert_eq!(next[0]["type"], "gap");
    assert_eq!(
        (&next[0]["job"], &next[0]["run"]),
        (&json!("j0"), &json!(1))
    );
    assert_eq!(next[0].get("bytes"), None);
    let (again, _) = read_once(&ctx, Some(cursor), None, None).await;
    assert!(again.is_empty(), "told once: {again:?}");
}

/// P5, P6: a line that ends after lines past the end of a range or a page is still in it.
#[tokio::test]
async fn p6_a_line_that_ends_late_is_in_its_range_and_its_page() {
    let ctx = ctx();
    let dir = tempfile::tempdir().unwrap();
    let mut job = start(&ctx, 0, 1_000, dir.path());
    job.write("open ", true, 2_000_000_000);
    job.write("later\n", false, 3_000_000_000);
    job.write("done\n", true, 4_000_000_000);
    let early = crate::LogsQuery {
        until: Some(stamp::rfc3339(2_500_000_000)),
        ..Default::default()
    };
    let got = ask(&ctx, early).await.entries;
    let lines: Vec<&str> = got.iter().filter_map(|e| e["line"].as_str()).collect();
    assert_eq!(lines, ["open done"], "{got:?}");
    let newest = ask(
        &ctx,
        crate::LogsQuery {
            tail: Some(1),
            ..Default::default()
        },
    )
    .await;
    let older = ask(
        &ctx,
        crate::LogsQuery {
            before: newest.before.as_str().map(str::to_string),
            ..Default::default()
        },
    )
    .await
    .entries;
    let lines: Vec<&str> = older.iter().filter_map(|e| e["line"].as_str()).collect();
    assert_eq!(lines, ["open done"], "{older:?}");
}

/// P5: a line begun before the newest page was read and ended after it comes once: from the cursor, in no
/// page back.
#[tokio::test]
async fn p5_a_line_open_at_the_first_answer_comes_once() {
    let ctx = ctx();
    let dir = tempfile::tempdir().unwrap();
    let mut job = start(&ctx, 0, 1_000, dir.path());
    job.write("zero\n", false, 2_000_000_000);
    job.write("open ", true, 3_000_000_000);
    job.write("one\ntwo\n", false, 4_000_000_000);
    let tail = |before: Option<String>| crate::LogsQuery {
        tail: Some(1),
        before,
        ..Default::default()
    };
    let first = ask(&ctx, tail(None)).await;
    job.write("done\n", true, 5_000_000_000);
    job.end(5_000_000_000);
    let mut all = first.entries;
    let mut before = first.before;
    while let Some(b) = before.as_str() {
        let page = ask(&ctx, tail(Some(b.to_string()))).await;
        all.extend(page.entries);
        before = page.before;
    }
    all.extend(read_once(&ctx, first.cursor, None, None).await.0);
    let mut lines: Vec<&str> = all.iter().filter_map(|e| e["line"].as_str()).collect();
    lines.sort_unstable();
    assert_eq!(lines, ["one", "open done", "two", "zero"]);
}

/// P6: a follow with an end still to come gives what is before it, waits for a line begun before it, and
/// closes with `end`; one whose end has passed gives the range and closes.
#[tokio::test]
async fn p6_a_followed_range_ends_when_it_has_passed() {
    for ahead in [true, false] {
        let ctx = ctx();
        let dir = tempfile::tempdir().unwrap();
        let now = stamp::now_ns();
        let mut job = start(&ctx, 0, 1_000, dir.path());
        job.write("a\n", false, now - 1_000_000_000);
        job.write("open ", true, now - 900_000_000);
        let until = if ahead {
            now + 300_000_000
        } else {
            now - 500_000_000
        };
        let query = crate::LogsQuery {
            scope: Some("s".into()),
            follow: true,
            until: Some(stamp::rfc3339(until)),
            ..Default::default()
        };
        let mut r = open(&ctx, query, false).unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::channel::<Bytes>(64);
        let mut sink = Stream::new(Sink::new(tx, Duration::from_secs(60), None));
        let follower = tokio::spawn(async move {
            let _ = run(&mut r, true, None, &mut sink).await;
        });
        tokio::time::sleep(Duration::from_millis(600)).await;
        assert!(!follower.is_finished(), "a line begun in the range is open");
        job.write("done\n", true, stamp::now_ns());
        job.write("late\n", false, stamp::now_ns());
        ctx.jobs.changed.send_modify(|_| {});
        tokio::time::timeout(Duration::from_secs(10), follower)
            .await
            .expect("closes")
            .unwrap();
        let mut got = Vec::new();
        while let Some(chunk) = rx.recv().await {
            got.extend_from_slice(&chunk);
        }
        let frames: Vec<Value> = got
            .split(|&b| b == b'\n')
            .filter(|l| !l.is_empty())
            .map(|l| serde_json::from_slice(l).unwrap())
            .collect();
        let lines: Vec<&str> = frames.iter().filter_map(|f| f["line"].as_str()).collect();
        assert_eq!(lines, ["a", "open done"], "ahead {ahead}: {frames:?}");
        let last = frames.last().unwrap();
        assert!(
            last["cursor"].is_string() && last["end"] == true,
            "{frames:?}"
        );
    }
}

/// `runs` finished runs of 2,000 lines each, their output interleaved in time, paged 1,000 lines at a time:
/// the lines given, each page's time in ms, and the longest cursor.
async fn paged(runs: u64, long: bool) -> (usize, Vec<f64>, usize) {
    let ctx = ctx();
    let dir = tempfile::tempdir().unwrap();
    let mut jobs: Vec<Modelled> = (0..runs)
        .map(|i| start(&ctx, i, 1_000 + i, dir.path()))
        .collect();
    if long {
        for (i, j) in jobs.iter().enumerate() {
            locked(&j.cell).name = Some(format!("{i:064}"));
        }
    }
    let chunk = format!("{}\n", "x".repeat(99)).repeat(100);
    for c in 0..20u64 {
        for (i, j) in jobs.iter_mut().enumerate() {
            j.write(
                &chunk,
                false,
                1_000_000_000 + (c * runs + i as u64) * 2_000_000,
            );
        }
    }
    for j in &mut jobs {
        j.end(9_000_000_000_000);
    }
    let (mut lines, mut took, mut size, mut cursor) = (0, Vec::new(), 0, None);
    loop {
        let start = std::time::Instant::now();
        let (entries, c) = read_once(&ctx, cursor, Some(1000), None).await;
        if entries.is_empty() {
            return (lines, took, size);
        }
        took.push(start.elapsed().as_secs_f64() * 1000.0);
        lines += entries.iter().filter(|e| e["type"] == "line").count();
        size = size.max(c.len());
        cursor = Some(c);
    }
}

/// P11: however many finished runs a paged read is partway through, and however long their names, the cursor
/// stays under 2,048 characters, and every line still comes once.
#[tokio::test]
async fn p11_interleaved_finished_runs_leave_a_cursor_under_2048() {
    for long in [false, true] {
        let (lines, _, size) = paged(32, long).await;
        println!("p11 interleaved long_names={long}: cursor max {size}");
        assert_eq!(lines, 64_000);
        assert!(size < 2048, "long names {long}: {size} characters");
    }
}

// Inside: the reread happens only where the scan reaches the first byte a lapped log holds, which a job's
// 8 MiB floor puts at a place a test cannot choose.
#[tokio::test]
async fn a_search_of_a_lapped_ring_keeps_the_lines_before_its_match() {
    let ctx = ctx();
    let dir = tempfile::tempdir().unwrap();
    let mut job = start(&ctx, 0, 1_000, dir.path());
    locked(&job.cell).retain = 16;
    locked(&job.cell).output = Default::default();
    // One whole chunk, which the log drops, and then less than a tail's first step.
    let filler = "x".repeat(crate::frame::FRAME_MAX - 1);
    let text = format!("{filler}\nold-ERR\nx1\nx2\nx3\na\nb\nnew-ERR\n");
    job.write(&text, false, 2_000_000_000);
    let query = crate::LogsQuery {
        query: Some("ERR".into()),
        context: Some(2),
        tail: Some(1),
        ..Default::default()
    };
    let got = ask(&ctx, query).await.entries;
    let lines: Vec<&str> = got.iter().filter_map(|e| e["line"].as_str()).collect();
    assert!(locked(&job.cell).out_base > 0, "the ring lapped");
    assert_eq!(lines, ["a", "b", "new-ERR"]);
}

// Inside: only a bug elsewhere leaves a reader with a line past a loss and no gap entered.
#[tokio::test]
async fn a_line_past_a_loss_with_no_gap_entered_still_tells_it() {
    let ctx = ctx();
    let cell: JobCell = Arc::new(Mutex::new(named_job("m")));
    let mut src = Src::new(cell, 1, "s".into(), "svc".into(), 1);
    (src.gap_from, src.lost_at) = (Some(100), [100, 100]);
    src.ready[OUT].push_back(Ln {
        stream: OUT,
        skipped: false,
        seen: false,
        start: 500,
        line: 500,
        said: None,
        ns: 7,
        partial: false,
        matched: false,
        cut: false,
        owed: 0,
        text: Bytes::from_static(b"after"),
    });
    drop(ctx);
    let (key, bytes) = src.gap_before(OUT).expect("the loss is told");
    assert_eq!((key.pos, key.time, bytes), (500, 7, Some(400)));
    assert!(
        src.gap_before(OUT).is_none(),
        "told once, the line goes out"
    );
}

// Inside: a log that ends before a position already read is a job that started over, which no request reaches.
#[tokio::test]
async fn a_read_that_starts_over_gives_its_gap_before_every_line() {
    let ctx = ctx();
    let dir = tempfile::tempdir().unwrap();
    let mut job = start(&ctx, 0, 1_000, dir.path());
    job.write(
        &format!("{}\n", "x".repeat(99)).repeat(2_000),
        false,
        5_000_000_000,
    );
    let cursor = read_once(&ctx, None, None, None).await.1;
    let mut r = open(
        &ctx,
        crate::LogsQuery {
            scope: Some("s".into()),
            cursor: Some(cursor),
            ..Default::default()
        },
        false,
    )
    .unwrap();
    // As a follower that has read everything stands: nothing unread is before the last line's time.
    r.srcs[0].bound = Bound::Read(execd_jobs::logs::Key {
        time: 5_000_000_000,
        ..r.srcs[0].bound.key()
    });
    // The output starts over, shorter than what was read, lapped, and timed before the last read.
    {
        let mut j = locked(&job.cell);
        j.output = Default::default();
        (j.out_base, j.out_end, j.retain) = (0, 0, 16);
    }
    for text in ["dropped\n", "after-it-started-over\nand-once-more\n"] {
        job.write(text, false, 2_000_000_000);
    }
    let (tx, mut rx) = tokio::sync::mpsc::channel::<Bytes>(64);
    let mut sink = Stream::new(Sink::new(tx, Duration::from_secs(60), None));
    let _ = run(&mut r, false, None, &mut sink).await;
    drop(sink);
    let mut got = Vec::new();
    while let Some(chunk) = rx.recv().await {
        got.extend_from_slice(&chunk);
    }
    let entries: Vec<Value> = got
        .split(|&b| b == b'\n')
        .filter_map(|l| serde_json::from_slice::<Value>(l).ok())
        .filter(|f| f.get("type").is_some())
        .collect();
    let kinds: Vec<&str> = entries
        .iter()
        .map(|e| e["type"].as_str().unwrap())
        .collect();
    assert_eq!(kinds, ["gap", "line", "line"], "{entries:?}");
}

/// Not a test of anything: what paging finished runs by cursor costs.
#[tokio::test]
#[ignore = "a measurement"]
async fn paging_cost() {
    for (runs, long) in [(8u64, false), (8, true), (32, false), (32, true)] {
        let (_, mut took, size) = paged(runs, long).await;
        let total: f64 = took.iter().sum();
        took.sort_by(f64::total_cmp);
        println!(
            "paging_cost runs={runs} long_names={long} pages={} p50={:.2}ms p95={:.2}ms total={total:.0}ms cursor_max={size}",
            took.len(),
            took[took.len() / 2],
            took[took.len() * 95 / 100],
        );
    }
}

/// P3: of a run read halfway, output dropped by the retention is a gap of exactly the bytes not read; the
/// run removed instead is a gap with no size.
#[tokio::test]
async fn p3_dropped_output_keeps_its_size_and_a_removed_run_has_none() {
    for removed in [false, true] {
        let ctx = ctx();
        let dir = tempfile::tempdir().unwrap();
        let mut job = start(&ctx, 0, 1_000, dir.path());
        job.write("a\nb\nc\n", false, 2_000_000_000);
        job.end(2_000_000_000);
        let (first, cursor) = read_once(&ctx, None, Some(1), None).await;
        assert!(first.iter().any(|e| e["line"] == "a"), "{first:?}");
        if removed {
            let mut map = locked(&ctx.jobs.map);
            let key = ("s".into(), "j0".into());
            let cell = map.get(&key).expect("there").clone();
            assert_eq!(map.take(&[(key, cell.clone())]).len(), 1);
            locked(&cell).k.removed = true;
        } else {
            // What the retention does: the output goes, the entry and its offsets stay.
            let mut j = locked(&job.cell);
            j.out_base = j.out_end;
            j.tombstoned = true;
            j.output = Default::default();
        }
        let (next, _) = read_once(&ctx, Some(cursor), None, None).await;
        let gaps: Vec<&Value> = next.iter().filter(|e| e["type"] == "gap").collect();
        assert_eq!(gaps.len(), 1, "removed {removed}: {next:?}");
        assert_eq!(
            gaps[0].get("bytes").and_then(Value::as_u64),
            (!removed).then_some(4),
            "removed {removed}: {next:?}"
        );
    }
}

/// Not a test of anything: what `tail=200` costs with 1, 10 and 100 full logs.
/// `cargo test --release -p beyond-execd --lib tail_cost -- --ignored --nocapture`
#[tokio::test]
#[ignore = "a measurement"]
async fn tail_cost() {
    for (jobs, running) in [(1u64, false), (10, false), (100, false), (100, true)] {
        let ctx = ctx();
        let now = stamp::now_ns();
        for i in 0..jobs {
            let mut job = named_job(&format!("m{i}"));
            job.name = Some(format!("j{i}"));
            job.retain = 8 << 20;
            job.output = Default::default();
            (job.out_base, job.out_end) = (0, 0);
            let chunk = format!("{}\n", "x".repeat(99)).repeat(640);
            for c in 0..132u64 {
                // Running jobs write in turns, ended ones one after another.
                let ns = now + 2_000_000 * if running { c * jobs + i } else { i * 132 + c };
                job.push_at(chunk.as_bytes(), false, ns);
                job.last_ns = ns; // new
            }
            if !running {
                job.k.phase = kernel::Phase::Ended {
                    pgid: 7,
                    code: 0,
                    signal: None,
                    at: now / 1_000_000_000 + 60,
                    shell_told: true,
                };
            }
            locked(&ctx.jobs.map).insert(("s".into(), format!("j{i}")), Arc::new(Mutex::new(job)));
        }
        let mut took = Vec::new();
        for _ in 0..30 {
            let query = crate::LogsQuery {
                scope: Some("s".into()),
                tail: Some(200),
                ..Default::default()
            };
            let start = std::time::Instant::now();
            let mut r = open(&ctx, query, false).unwrap();
            let (tx, mut rx) = tokio::sync::mpsc::channel::<Bytes>(64);
            let mut sink = Stream::new(Sink::new(tx, Duration::from_secs(60), None));
            let read = tokio::spawn(async move {
                let mut n = 0;
                while let Some(c) = rx.recv().await {
                    n += c.len();
                }
                n
            });
            let _ = run(&mut r, false, None, &mut sink).await;
            drop(sink);
            assert!(read.await.unwrap() > 200 * 100);
            took.push(start.elapsed().as_secs_f64() * 1000.0);
        }
        took.sort_by(f64::total_cmp);
        println!(
            "tail_cost jobs={jobs} running={running} p50={:.2}ms p95={:.2}ms",
            took[14], took[28]
        );
        // A page halfway back, and a read of the last tenth by time.
        let mut before = None;
        let tail = crate::LogsQuery {
            tail: Some(10_000),
            ..Default::default()
        };
        let mut query = tail.clone();
        for _ in 0..4 {
            before = ask(&ctx, query.clone())
                .await
                .before
                .as_str()
                .map(str::to_string);
            query.before.clone_from(&before);
        }
        let page = crate::LogsQuery {
            tail: Some(100),
            before,
            ..Default::default()
        };
        let at = now + 2_000_000 * 120 * if running { jobs } else { 1 };
        let since = crate::LogsQuery {
            since: Some(stamp::rfc3339(at)),
            limit: Some(200),
            ..Default::default()
        };
        for (what, query) in [("page_back", page), ("since", since)] {
            let mut took = Vec::new();
            for _ in 0..30 {
                let start = std::time::Instant::now();
                let a = ask(&ctx, query.clone()).await;
                assert!(!a.entries.is_empty(), "{what}");
                took.push(start.elapsed().as_secs_f64() * 1000.0);
            }
            took.sort_by(f64::total_cmp);
            println!(
                "{what} jobs={jobs} running={running} p50={:.2}ms p95={:.2}ms",
                took[14], took[28]
            );
        }
    }
}

/// Each entry is written by hand as `serde_json` writes the struct of those members, byte for byte, in both
/// orders.
#[test]
fn an_entry_is_what_serde_writes() {
    let texts = [
        "",
        "plain text 12345",
        "quote \" back \\ slash",
        "tab\tnl\nbell\u{7} del\u{7f}\u{8}\u{c}\r\u{1}",
        "unicode \u{e9}\u{4e16}\u{1f600}",
        "0123456789012345678901234567890\"2",
        "0123456789012345678901234567890123456789012345678901234567890\"\u{1f}",
    ];
    for text in texts {
        let full = Entry {
            kind: "line",
            ns: 1,
            t: "2026-12-22T17:00:00.000000000Z",
            job: text,
            run: u64::MAX,
            stream: Some("stderr"),
            offset: Some(0),
            level: Some(text),
            message: Some(text),
            matched: true,
            context_cut: true,
            line: Some(text.into()),
            partial: true,
            continued: true,
            code: Some(-1),
            signal: Some(i32::MAX),
            oom_killed: Some(false),
            bytes: Some(10),
            mark: Some(text),
            scope: Some(text),
        };
        let bare = Entry {
            kind: "gap",
            t: "2026-12-22T17:00:00.000000000Z",
            job: text,
            ..Entry::default()
        };
        for e in [full, bare] {
            // A `Value` sorts its names: the document's order.
            let mut document = Vec::new();
            e.write(Order::Document, &mut document);
            let value: Value = serde_json::from_slice(&document).unwrap();
            assert_eq!(String::from_utf8_lossy(&document), value.to_string());
            let mut stream = Vec::new();
            e.write(Order::Stream, &mut stream);
            assert_eq!(serde_json::from_slice::<Value>(&stream).unwrap(), value);
            assert!(stream.starts_with(b"{\"type\":"));
            assert_eq!(stream.len(), document.len());
        }
    }
}

/// A reader that lets go of everything it loaded after every batch, of a log that has lapped, gives what one
/// that never does gives: nothing lost, repeated or told twice.
#[tokio::test]
async fn a_reader_that_lets_go_of_what_it_loaded_reads_it_again_exactly() {
    let ctx = ctx();
    for j in 0..3u64 {
        let mut job = named_job(&format!("m{j}"));
        job.name = Some(format!("j{j}"));
        job.retain = 128 * 1024;
        job.output = Default::default();
        (job.out_base, job.out_end) = (0, 0);
        for i in 0..4096u64 {
            let ns = 2_000_000_000 + (i * 3 + j) * 2_000_000;
            // Some on stderr for one job; the others' stderr skips to the end.
            job.push_at(
                format!("{j}-{i:068}\n").as_bytes(),
                j == 0 && i % 7 == 0,
                ns,
            );
        }
        assert!(job.out_base > 0);
        locked(&ctx.jobs.map).insert(("s".into(), format!("j{j}")), Arc::new(Mutex::new(job)));
    }
    let want = ask(&ctx, crate::LogsQuery::default()).await.entries;
    let query = crate::LogsQuery {
        scope: Some("s".into()),
        ..Default::default()
    };
    let mut r = open(&ctx, query, false).unwrap();
    let (tx, mut rx) = tokio::sync::mpsc::channel::<Bytes>(1);
    let mut out = Stream::new(Sink::new(tx, Duration::from_secs(60), None));
    let (mut got, mut batches) = (Vec::new(), 0);
    loop {
        let drained = matches!(r.round(&mut out).await, Round::Drained);
        let _ = out.hand(false).await;
        for line in rx.recv().await.unwrap().split(|&b| b == b'\n') {
            if !line.is_empty() {
                got.push(serde_json::from_slice::<Value>(line).unwrap());
            }
        }
        if drained {
            break;
        }
        assert!(r.live.is_some(), "a reader that has loaded is counted");
        r.let_go();
        assert!(
            r.live.is_none() || r.srcs.iter().any(|s| s.loaded()),
            "a reader that holds nothing is not counted"
        );
        assert!(
            !r.srcs
                .iter()
                .any(|s| { s.loaded() && s.gap_from.is_none() && s.gaps.is_empty() })
        );
        batches += 1;
    }
    assert!(batches > 5);
    assert_eq!(ids(&got), ids(&want));
    let gaps = |of: &[Value]| {
        of.iter()
            .filter(|e| e["type"] == "gap")
            .cloned()
            .collect::<Vec<_>>()
    };
    assert_eq!(gaps(&got), gaps(&want));
}

/// No byte is skipped without a gap (#885's promise), whatever is let go of and loaded again: a writer laps the
/// log while a reader with 4 KiB pieces lets go after every batch and now and then goes on from its cursor.
/// Each line begins where the last ended, or a gap counts at least what lies between; none comes twice.
#[tokio::test]
async fn what_is_let_go_of_and_loaded_again_skips_no_byte_without_a_gap() {
    // Enough reads that each takes the least piece.
    let _alone = CROWD.write().await;
    let _crowd: Vec<_> = (0..1000).map(|_| super::turn::Live::new()).collect();
    let (mut gaps, mut overstated) = (0, 0);
    for seed in 1..=60u64 {
        let ctx = ctx();
        let mut job = named_job("m");
        job.retain = 192 * 1024;
        job.output = Default::default();
        (job.out_base, job.out_end) = (0, 0);
        let cell: JobCell = Arc::new(Mutex::new(job));
        locked(&ctx.jobs.map).insert(("s".into(), "j".into()), cell.clone());
        let mut rng = Rng(seed);
        let mut ns = 2_000_000_000u64;
        let mut write = |rng: &mut Rng, most: u64| {
            for _ in 0..rng.below(most) {
                // Some lines longer than a part.
                let len = match rng.below(40) {
                    0 => 70_000 + rng.below(30_000),
                    1..=4 => 1_000 + rng.below(8_000),
                    _ => 1 + rng.below(200),
                };
                let mut j = locked(&cell);
                ns += 2_000_000;
                j.push_at(
                    format!("{}\n", "x".repeat(len as usize)).as_bytes(),
                    false,
                    ns,
                );
            }
        };
        write(&mut rng, 400);
        let query = |cursor: Option<String>| crate::LogsQuery {
            scope: Some("s".into()),
            cursor,
            ..Default::default()
        };
        let mut r = open(&ctx, query(None), false).unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::channel::<Bytes>(4);
        let mut out = Stream::new(Sink::new(tx, Duration::from_secs(60), None));
        let (mut got, mut rounds) = (Vec::new(), 0);
        loop {
            let round = r.round(&mut out).await;
            r.cursor_frame(&mut out, false, AnswerEnd::Drained);
            if out.held() > 0 {
                let _ = out.hand(false).await;
                for line in rx.recv().await.unwrap().split(|&b| b == b'\n') {
                    if !line.is_empty() {
                        got.push(serde_json::from_slice::<Value>(line).unwrap());
                    }
                }
            }
            let drained = matches!(round, Round::Drained);
            rounds += 1;
            if rounds < 40 {
                let most = if rng.below(8) == 0 { 2_000 } else { 30 };
                write(&mut rng, most);
            } else if drained {
                break;
            }
            r.let_go();
            if drained || rng.below(4) == 0 {
                // As a client does: the next answer goes on from the last cursor frame.
                if let Some(cursor) = got.iter().rev().find_map(|f| f["cursor"].as_str()) {
                    r = open(&ctx, query(Some(cursor.to_owned())), false).unwrap();
                }
            }
        }
        let (mut expected, mut told) = (0u64, 0u64);
        for e in &got {
            if e["type"] == "gap" {
                told += e["bytes"].as_u64().expect("a gap's size");
                gaps += 1;
            } else if e["type"] == "line" {
                let at = e["offset"].as_u64().unwrap();
                assert!(
                    at >= expected,
                    "seed {seed}: {at} comes again, {expected} next"
                );
                assert!(
                    at - expected <= told,
                    "seed {seed}: {} bytes before {at} skipped, a gap told {told}",
                    at - expected
                );
                overstated += u64::from(told > at - expected);
                let part = e["partial"] == true;
                expected = at + e["line"].as_str().unwrap().len() as u64 + u64::from(!part);
                told = 0;
            }
        }
        let end = locked(&cell).out_end;
        assert_eq!(expected, end, "seed {seed}: the read stops short");
    }
    eprintln!("gaps {gaps}, told more than was lost {overstated}");
    assert!(gaps > 100, "the ring was not lapped: {gaps}");
}

/// A cursor inside a long line whose start the log has since dropped: the line cannot be judged, so what is left
/// of it is given, and it is not counted as too long to search.
#[tokio::test]
async fn the_rest_of_a_long_line_whose_start_was_dropped_is_given() {
    let ctx = ctx();
    let mut job = named_job("m");
    job.retain = 256 * 1024;
    job.output = Default::default();
    (job.out_base, job.out_end) = (0, 0);
    let cell: JobCell = Arc::new(Mutex::new(job));
    locked(&ctx.jobs.map).insert(("s".into(), "j".into()), cell.clone());
    let push = |text: String| {
        let mut j = locked(&cell);
        let ns = 2_000_000_000 + j.out_end * 2_000_000;
        j.push_at(text.as_bytes(), false, ns);
    };
    let long = 200_000u64;
    push(format!("{}\n", "x".repeat(long as usize)));
    let query = |cursor: Option<String>| crate::LogsQuery {
        query: Some("xxx".into()),
        limit: Some(1),
        cursor,
        ..Default::default()
    };
    let first = ask(&ctx, query(None)).await;
    let given = first.entries.iter().find(|e| e["type"] == "line").unwrap();
    let part = given["line"].as_str().unwrap().len() as u64;
    while locked(&cell).out_base == 0 {
        push(format!("{}\n", "y".repeat(1000)));
    }
    assert!(
        locked(&cell).out_base <= part,
        "the cursor's place is still held"
    );
    let next = ask(&ctx, query(first.cursor)).await;
    let rest = next
        .entries
        .iter()
        .find(|e| e["type"] == "line")
        .expect("what is left of the line");
    assert_eq!(rest["offset"], part, "{:?}", next.entries);
    assert!(rest["line"].as_str().unwrap().starts_with("xxx"));
    assert!(
        next.entries.iter().all(|e| e["type"] != "gap"),
        "{:?}",
        next.entries
    );
    assert_eq!(next.skipped, 0);
}

/// A tail's cap counts at least what a line's entry takes as written, whatever the line, and the longest it can
/// count is within the cap, so the newest line is always kept.
#[test]
fn a_tail_never_counts_an_entry_short() {
    let control = "\u{1}".repeat(PART_MAX);
    let texts: [Vec<u8>; 8] = [
        b"plain".to_vec(),
        (0..=255).collect(),
        br#"{"level":50,"message":"a \"q\" \u0001 \\","x":1}"#.to_vec(),
        br#"  {"severity":"WARNING","msg":"leading space"}"#.to_vec(),
        b"\x1b[31m{\"level\":10,\"msg\":\"colour\"}\x1b[0m".to_vec(),
        br#"{"log":{"level":30},"fields":{"message":"nested"}}"#.to_vec(),
        control.clone().into_bytes(),
        format!("{{{}", "\u{1}".repeat(PART_MAX - 1)).into_bytes(),
    ];
    let (job, scope) = ("web", "a \"scope\"\u{1}");
    for text in &texts {
        for (first, partial) in [(true, false), (true, true), (false, true), (false, false)] {
            // What a part says of its line, at the most it can.
            let (level, message) = match (first, partial) {
                (true, false) => {
                    let s = logs_query::summarize(text);
                    (s.level, s.message)
                }
                _ => (
                    Some(control[..LEVEL_MAX].to_owned()),
                    first.then(|| control.clone()),
                ),
            };
            let entry = Entry {
                kind: "line",
                t: "2026-12-22T17:00:00.000000000Z",
                job,
                run: u64::MAX,
                stream: Some("stdout"),
                offset: Some(u64::MAX),
                level: level.as_deref(),
                message: message.as_deref(),
                matched: true,
                context_cut: true,
                line: Some(String::from_utf8_lossy(text)),
                partial: true,
                scope: Some(scope),
                ..Entry::default()
            };
            for order in [Order::Stream, Order::Document] {
                let mut out = Vec::new();
                entry.write(order, &mut out);
                let counted = written_len(job, scope, text, first, partial);
                assert!(
                    (out.len() as u64) < counted,
                    "{} written, {counted} counted, first {first}, partial {partial}",
                    out.len()
                );
                assert!(counted <= execd_jobs::logs::TAIL_BYTES, "{counted}");
            }
        }
    }
}

/// A line of 58 bytes that says its number.
fn numbered(i: u64) -> String {
    format!("{i:08}{}\n", "y".repeat(50))
}

/// A follower over a job of the given retention, to be driven a round at a time.
struct Following {
    ctx: Arc<Ctx>,
    cell: JobCell,
    r: Reader,
    out: Stream,
    rx: tokio::sync::mpsc::Receiver<Bytes>,
}

fn following(retain: usize, query: crate::LogsQuery, write: impl FnOnce(&mut Job)) -> Following {
    let ctx = ctx();
    let mut job = named_job("m");
    job.retain = retain;
    job.output = Default::default();
    (job.out_base, job.out_end) = (0, 0);
    write(&mut job);
    let cell: JobCell = Arc::new(Mutex::new(job));
    locked(&ctx.jobs.map).insert(("s".into(), "j".into()), cell.clone());
    let r = open(&ctx, query, false).unwrap();
    let (tx, rx) = tokio::sync::mpsc::channel::<Bytes>(4);
    let out = Stream::new(Sink::new(tx, Duration::from_secs(60), None));
    Following {
        ctx,
        cell,
        r,
        out,
        rx,
    }
}

impl Following {
    /// Rounds until everything read is delivered; panics on a reader that does not get there.
    async fn drain(&mut self) -> Vec<Value> {
        let mut got = Vec::new();
        // As a follower woken by a write: every run is asked again.
        self.r.queue();
        for _ in 0..10_000 {
            let round = self.r.round(&mut self.out).await;
            if self.out.held() > 0 {
                let _ = self.out.hand(false).await;
                let frames = self.rx.recv().await.unwrap();
                let lines = frames.split(|&b| b == b'\n').filter(|l| !l.is_empty());
                got.extend(lines.map(|l| serde_json::from_slice::<Value>(l).unwrap()));
            }
            if matches!(round, Round::Drained) {
                return got;
            }
        }
        panic!("never drained");
    }
}

/// The text of each line given, of one stream or both.
fn texts<'a>(got: &'a [Value], stream: Option<&str>) -> Vec<&'a str> {
    got.iter()
        .filter(|e| e["type"] == "line" && stream.is_none_or(|s| e["stream"] == s))
        .map(|e| e["line"].as_str().unwrap())
        .collect()
}

fn whole(line: &str) -> bool {
    line.len() == 58 && line[..8].bytes().all(|b| b.is_ascii_digit())
}

/// A job that writes several times its retention between any two reads: every read gives a gap and whole lines,
/// whether or not the job's numbers have caught up with what its log dropped.
#[tokio::test]
async fn a_follower_that_is_outwritten_moves_on_every_time() {
    let mut f = following(16 * 1024, crate::LogsQuery::default(), |job| {
        job.push(numbered(0).as_bytes(), false);
    });
    f.drain().await;
    let mut n = 1;
    for turn in 0..20 {
        let flood = |job: &mut Job, n: &mut u64, seen: bool| {
            for _ in 0..1000 {
                let line = numbered(*n);
                match seen {
                    true => job.push(line.as_bytes(), false),
                    false => job.keep(line.as_bytes(), false, 2_000_000_000 + *n),
                }
                *n += 1;
            }
        };
        if turn % 2 == 1 {
            // All the job's numbers know of is gone, and they do not yet say what there is instead.
            flood(&mut locked(&f.cell), &mut n, false);
            let early = f.drain().await;
            assert!(texts(&early, None).iter().all(|l| whole(l)), "{early:?}");
        }
        flood(&mut locked(&f.cell), &mut n, true);
        let got = f.drain().await;
        let lines = texts(&got, None);
        assert!(
            got.iter().any(|e| e["type"] == "gap"),
            "turn {turn}: no gap"
        );
        assert!(
            !lines.is_empty() && lines.iter().all(|l| whole(l)),
            "turn {turn}: {lines:?}"
        );
        assert_eq!(
            lines.last(),
            Some(&numbered(n - 1).trim_end()),
            "turn {turn}"
        );
    }
}

/// A stream inside a line when the log drops its start stays silent for as long as it likes: what it writes of
/// that line later is never a line.
#[tokio::test]
async fn the_rest_of_a_dropped_line_written_later_is_not_a_line() {
    let mut f = following(16 * 1024, crate::LogsQuery::default(), |job| {
        job.push(b"a line begun", true);
        for i in 0..1000 {
            job.push(numbered(i).as_bytes(), false);
        }
    });
    f.drain().await;
    locked(&f.cell).push(b" and ended\nafter\n", true);
    let got = f.drain().await;
    assert_eq!(texts(&got, Some("stderr")), ["after"]);
}

/// `since`, where one stream has written nothing from there back to where the log begins and is inside a line.
#[tokio::test]
async fn since_never_gives_the_rest_of_a_dropped_line() {
    // Ahead of the log's own start, so that the times written are the times kept.
    let later = stamp::now_ns() + 3_600_000_000_000;
    let since = later + 1_000_000;
    let query = crate::LogsQuery {
        since: Some(crate::stamp::rfc3339(since)),
        ..Default::default()
    };
    let mut f = following(16 * 1024, query, |job| {
        job.push_at(b"a line begun", true, later);
        for i in 0..1000 {
            job.push_at(numbered(i).as_bytes(), false, later);
        }
        job.push_at(b" and ended\nafter\n", true, since + 1_000);
    });
    let got = f.drain().await;
    assert_eq!(texts(&got, Some("stderr")), ["after"]);
}

/// A tail whose log drops what it was about to scan, before the job's numbers say so: the newest lines asked for,
/// whole, and no more.
#[tokio::test]
async fn a_tail_outrun_by_retention_still_gives_only_what_was_asked() {
    let query = crate::LogsQuery {
        tail: Some(5),
        ..Default::default()
    };
    let mut f = following(6 * 1024, query, |job| {
        for i in 0..1000 {
            job.push(numbered(i).as_bytes(), false);
        }
    });
    for i in 1000..1030 {
        locked(&f.cell).keep(numbered(i).as_bytes(), false, stamp::now_ns());
    }
    f.r.find_tail(5).await;
    f.r.tail = None;
    let got = f.drain().await;
    let want: Vec<String> = (995..1000)
        .map(|i| numbered(i).trim_end().to_owned())
        .collect();
    assert_eq!(texts(&got, None), want);
}

/// LG12: a tail whose job wrote past everything it was about to scan, before the job's numbers say so, looks
/// again and gives the newest lines there are: never an empty tail while there is output.
#[tokio::test]
async fn a_tail_whose_scan_was_all_dropped_gives_the_newest_lines() {
    let query = crate::LogsQuery {
        tail: Some(5),
        ..Default::default()
    };
    let mut f = following(6 * 1024, query, |job| {
        for i in 0..1000 {
            job.push(numbered(i).as_bytes(), false);
        }
    });
    // Far more than the log keeps: nothing below the published end is left.
    for i in 1000..2000 {
        locked(&f.cell).keep(numbered(i).as_bytes(), false, stamp::now_ns());
    }
    f.r.find_tail(5).await;
    f.r.tail = None;
    let got = f.drain().await;
    let want: Vec<String> = (1995..2000)
        .map(|i| numbered(i).trim_end().to_owned())
        .collect();
    assert_eq!(texts(&got, None), want);
}

/// LG5, LG38: a follower that lost a stream inside a line still being written, and resumes from its cursor with
/// none of that line held, gives the rest of it, written later, as no line.
#[tokio::test]
async fn a_cut_line_written_on_after_a_follower_resumed_is_not_given() {
    let query = crate::LogsQuery::default();
    let mut f = following(16 * 1024, query.clone(), |_| {});
    let ctx = f.ctx.clone();
    let first = ask(&ctx, query).await;
    {
        let mut j = locked(&f.cell);
        j.push(b"a line begun", false);
        for i in 0..1000 {
            j.push(numbered(i).as_bytes(), true);
        }
    }
    let next = |cursor| crate::LogsQuery {
        cursor,
        ..Default::default()
    };
    let lapped = ask(&ctx, next(first.cursor)).await;
    locked(&f.cell).push(b" and ended\nafter\n", false);
    let got = ask(&ctx, next(lapped.cursor)).await.entries;
    assert_eq!(texts(&got, Some("stdout")), ["after"]);
    f.drain().await;
}

/// LG25: a stream with no byte between the ring's first and the place a time is sought to, and whose first byte
/// held is inside a line, gives that line's end as no line: neither to a `since` read nor to a run read on by the
/// mark. The other stream's writes are all the index has there, as when one pipe is read far behind the other.
#[tokio::test]
async fn a_stream_silent_up_to_the_sought_place_gives_no_end_of_a_cut_line() {
    let ctx = ctx();
    let dir = tempfile::tempdir().unwrap();
    let mut j = start_keeping(&ctx, 0, 1_000_000_000, dir.path(), 128 << 10);
    let line = |i: u64| format!("{i:09} {}\n", "x".repeat(89));
    let mut ns = 2_000_000_000;
    let mut write = |j: &mut Modelled, text: &str, stderr: bool| {
        ns += 2_000_000;
        j.write(text, stderr, ns);
        ns
    };
    // Stdout up to 36 bytes short of the first chunk's end, then a line cut there.
    for i in 0..655 {
        write(&mut j, &line(i), false);
    }
    write(&mut j, &line(655)[..36], false);
    let cut_end = locked(&j.cell).out_end;
    // Stderr alone from there on; the time sought is that of one of its lines.
    let (mut mark, mut sought) = (0, 0);
    for i in 0..1000 {
        if i == 700 {
            sought = locked(&j.cell).out_end;
        }
        let at = write(&mut j, &line(i), true);
        if i == 700 {
            mark = at;
        }
    }
    write(&mut j, &line(655)[36..], false);
    let mut i = 0;
    while locked(&j.cell).out_base < cut_end {
        write(&mut j, &line(656 + i), false);
        i += 1;
    }
    let end_ns = write(&mut j, "last\n", false);
    j.end(end_ns + 1);
    let base = locked(&j.cell).out_base;
    assert!(
        base < sought,
        "the place sought was dropped: {base} of {sought}"
    );
    let want = |from: u64| {
        let mut want: Vec<_> = j
            .lines
            .iter()
            .filter(|l| l.0 >= from && l.1 >= base)
            .map(|l| (0, l.2, l.1, l.3.clone()))
            .collect();
        want.sort_unstable();
        want
    };
    let since = crate::LogsQuery {
        since: Some(stamp::rfc3339(mark)),
        ..Default::default()
    };
    let got = ask(&ctx, since).await.entries;
    assert_eq!(lines_given(&got), want(mark), "since");
    let query = crate::LogsQuery::default();
    let asked = naming_no_run(&ctx, &query, (mark, j.born), j.born);
    let (got, _) = read_through(&ctx, &query, Some(asked), None, "by the mark").await;
    // The line at the mark's time sorts after it: it is given.
    assert_eq!(lines_given(&got), want(mark), "by the mark");
}

/// LG5, LG38: a follower that lost a stream inside a line still being written, and is caught up with none of it
/// held, gives the rest of that line, written later, as no line.
#[tokio::test]
async fn a_cut_line_written_on_after_a_follower_caught_up_is_not_given() {
    let ctx = ctx();
    let dir = tempfile::tempdir().unwrap();
    let mut j = start_keeping(&ctx, 0, 1_000_000_000, dir.path(), 128 << 10);
    let line = |i: u64| format!("{i:09} {}\n", "x".repeat(89));
    let mut ns = 2_000_000_000;
    let mut write = |j: &mut Modelled, text: &str, stderr: bool| {
        ns += 2_000_000;
        j.write(text, stderr, ns);
    };
    let query = crate::LogsQuery::default();
    let first = ask(&ctx, query.clone()).await;
    for i in 0..655 {
        write(&mut j, &line(i), false);
    }
    write(&mut j, &line(655)[..36], false);
    let cut_end = locked(&j.cell).out_end;
    let mut i = 0;
    while locked(&j.cell).out_base < cut_end {
        write(&mut j, &line(i), true);
        i += 1;
    }
    let next = |cursor| crate::LogsQuery {
        cursor,
        ..Default::default()
    };
    let lapped = ask(&ctx, next(first.cursor)).await;
    write(&mut j, &line(655)[36..], false);
    write(&mut j, "after\n", false);
    let got = ask(&ctx, next(lapped.cursor)).await.entries;
    let given: Vec<&str> = got
        .iter()
        .filter(|e| e["type"] == "line")
        .map(|e| e["line"].as_str().unwrap())
        .collect();
    assert_eq!(given, ["after"]);
}

/// LG5, LG25: runs whose two streams write in long turns that lap their rings, leaving lines unfinished behind
/// them, read by a follower that falls behind, `since` a time, and by a cursor's mark: whatever a read gives is a
/// line of a plain list, whole, at its offset, and a follower gives none twice.
#[tokio::test]
async fn p1_no_read_of_a_lapped_run_gives_part_of_a_line() {
    let mut laps = 0;
    for seed in 0..16u64 {
        let ctx = ctx();
        let dir = tempfile::tempdir().unwrap();
        let mut rng = Rng(seed * 7919 + 11);
        let mut j = start_keeping(&ctx, 0, 1_000_000_000, dir.path(), 128 << 10);
        let (mut ns, mut n, mut stderr) = (2_000_000_000u64, 0u64, false);
        let mut times = Vec::new();
        let query = crate::LogsQuery::default();
        let (mut followed, mut read, mut cursor) = (Vec::new(), Vec::new(), None);
        for _turn in 0..12 {
            stderr ^= rng.below(4) != 0;
            // Short turns, and ones that fill a chunk of the ring or more by themselves.
            let lines = if rng.below(2) == 0 {
                rng.below(4)
            } else {
                700 + rng.below(500)
            };
            let mut text = String::new();
            for _ in 0..lines {
                n += 1;
                text.push_str(&format!("{n:09} {}\n", "x".repeat(rng.below(180) as usize)));
            }
            if rng.below(2) == 0 {
                n += 1;
                text.push_str(&format!("{n:09} {}", "y".repeat(rng.below(120) as usize)));
            }
            if text.is_empty() {
                continue;
            }
            // A turn is read from its pipe in pieces, each at its own time.
            let mut rest = text.as_str();
            while !rest.is_empty() {
                ns += 2_000_000;
                times.push(ns);
                let (now, later) = rest.split_at(rest.len().min(1 + rng.below(40_000) as usize));
                j.write(now, stderr, ns);
                rest = later;
            }
            if rng.below(2) == 0 {
                loop {
                    let mut query = query.clone();
                    query.cursor.clone_from(&cursor);
                    let a = ask(&ctx, query).await;
                    followed.extend(a.entries);
                    cursor = a.cursor;
                    if !a.more {
                        break;
                    }
                }
            }
            if rng.below(3) == 0 {
                let since = crate::LogsQuery {
                    since: Some(stamp::rfc3339(
                        times[rng.below(times.len() as u64) as usize],
                    )),
                    ..Default::default()
                };
                read.extend(read_through(&ctx, &since, None, None, "since").await.0);
            }
        }
        j.end(ns + 1);
        let (rest, _) = read_through(&ctx, &query, cursor, None, "the follower").await;
        followed.extend(rest);
        for _ in 0..3 {
            let mark = times[rng.below(times.len() as u64) as usize];
            let asked = naming_no_run(&ctx, &query, (mark, j.born), j.born);
            read.extend(
                read_through(&ctx, &query, Some(asked), None, "by the mark")
                    .await
                    .0,
            );
        }
        laps += usize::from(locked(&j.cell).out_base > 0);
        let want: std::collections::HashSet<(bool, u64, &str)> =
            j.lines.iter().map(|l| (l.2, l.1, l.3.as_str())).collect();
        let followed = lines_given(&followed);
        for (what, had) in [("followed", &followed), ("read", &lines_given(&read))] {
            for (_, stderr, at, text) in had {
                assert!(
                    want.contains(&(*stderr, *at, text.as_str())),
                    "seed {seed} {what}: not a line: stderr {stderr} at {at}, {} bytes {:?}",
                    text.len(),
                    &text[..text.len().min(20)]
                );
            }
        }
        let mut once = followed.clone();
        once.dedup();
        assert_eq!(
            once.len(),
            followed.len(),
            "seed {seed}: a line followed twice"
        );
    }
    assert!(laps > 8, "too few runs dropped output: {laps}");
}

/// LG15, LG43: a search over more runs than a read holds output of, stopped at every place it can be and read on:
/// a run it let go of, to read again, is never one its cursor's mark says was read. Only here can the stop be put
/// right after the letting go: by the limit, a line at a time.
#[tokio::test]
async fn a_search_stopped_after_a_run_is_let_go_of_loses_no_line() {
    let ctx = ctx();
    let dir = tempfile::tempdir().unwrap();
    let runs = 80;
    let mut jobs: Vec<Modelled> = (0..runs)
        .map(|i| start(&ctx, i, 1_000_000_000 + i, dir.path()))
        .collect();
    for line in 0..3 {
        for (i, j) in jobs.iter_mut().enumerate() {
            let ns = 2_000_000_000 + line * 1_000_000_000 + i as u64 * 2_000_000;
            j.write(&format!("x {line} of {i}\n"), false, ns);
        }
    }
    for j in &mut jobs {
        j.end(9_000_000_000);
    }
    let query = crate::LogsQuery {
        query: Some("x".into()),
        ..Default::default()
    };
    let mut want: Vec<String> = jobs
        .iter()
        .flat_map(|j| j.lines.iter().map(|l| l.3.clone()))
        .collect();
    want.sort_unstable();
    for stop in 1..=(runs as usize * 3) {
        let first = crate::LogsQuery {
            limit: Some(stop as u64),
            ..query.clone()
        };
        let a = ask_reading(&ctx, first, None).await;
        let mut got = a.entries;
        if a.more {
            let (rest, _) = read_through(&ctx, &query, a.cursor, None, "stopped").await;
            got.extend(rest);
        }
        let mut lines: Vec<String> = lines_given(&got).into_iter().map(|l| l.3).collect();
        lines.sort_unstable();
        let lost: Vec<_> = want.iter().filter(|l| !lines.contains(l)).collect();
        assert_eq!(lines, want, "stopped after {stop}: lost {lost:?}");
    }
}

/// A long poll's wait asks only whether something new is there: with a long backlog behind its cursor, in one run
/// or in many, it reads a piece or two of each run and stops. A unit test: what a read took from the rings is seen
/// nowhere else.
#[tokio::test]
async fn a_long_poll_wait_reads_only_what_it_takes_to_find_an_entry() {
    let _shared = CROWD.read().await;
    let mut over = Vec::new();
    for runs in [1u64, 64] {
        let ctx = ctx();
        let dir = tempfile::tempdir().unwrap();
        let jobs: Vec<Modelled> = (0..runs)
            .map(|i| start_keeping(&ctx, i, 1_000_000_000 + i, dir.path(), 1 << 20))
            .collect();
        let cursor = ask(&ctx, crate::LogsQuery::default()).await.cursor;
        let piece = format!("{}\n", "x".repeat(99)).repeat(640);
        for (i, j) in jobs.iter().enumerate() {
            for n in 0..(1 << 20) / piece.len() as u64 {
                let ns = 2_000_000_000 + n * 2_000_000 + i as u64;
                locked(&j.cell).push_at(piece.as_bytes(), false, ns);
            }
        }
        let query = crate::LogsQuery {
            scope: Some("s".into()),
            follow: true,
            cursor,
            ..Default::default()
        };
        let reader = open(&ctx, query, false).unwrap();
        let (caller, _here) = tokio::sync::mpsc::channel(1);
        super::source::READ.set(0);
        // Run where it is called, so that its reads are this thread's.
        let waited = super::drive(reader, true, None, crate::rest::logs::Waiter::new(caller)).await;
        let read = super::source::READ.get();
        assert!(waited.entry().unwrap(), "no entry seen");
        over.extend((read > runs * (256 << 10)).then_some((runs, read)));
    }
    assert!(over.is_empty(), "runs and bytes read: {over:?}");
}

/// A forward read's full chunk ends where a record does, which may be past what it was to stop at: nothing from
/// there on is given, so a tail's one batch holds no line past the end it was found by.
#[tokio::test]
async fn a_read_on_to_a_stop_inside_a_record_gives_nothing_past_it() {
    use super::source::CHUNK;
    let ctx = ctx();
    let dir = tempfile::tempdir().unwrap();
    let mut job = start(&ctx, 0, 1_000, dir.path());
    // A short write, then one that nearly fills a read: the second is read whole after the first.
    job.write(&format!("{}\n", "x".repeat(999)), false, 2_000_000_000);
    job.write(
        &format!("{}\n", "x".repeat(CHUNK - 100)),
        false,
        2_000_000_001,
    );
    let out = locked(&job.cell).output.clone();
    let out = out.lock_owned().await;
    let src = Src::new(job.cell.clone(), job.born, "s".into(), "j0".into(), 1);
    let (_, window) = src.read_on(out, 0, CHUNK, CHUNK as u64).await.unwrap();
    assert_eq!((window.from, window.data.len()), (0, CHUNK));
}
