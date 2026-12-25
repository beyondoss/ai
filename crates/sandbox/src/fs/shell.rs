//! [`ShellFs`] — the same filesystem operations expressed as *commands*, over any
//! [`CommandRunner`](crate::exec::CommandRunner).
//!
//! This backend assumes nothing is installed on the target beyond ordinary Linux utilities. It probes
//! once for what's actually there ([`Capabilities`]) and picks the best available translation, so the
//! same code works against a box we control and one we don't.
//!
//! Because it is generic over the runner rather than over a transport, the same helpers run over a
//! host `sh` transport in tests (and over HTTP in production) against the same files a host-disk
//! backend would see. That is what makes the backends differentially testable in CI with no VM, no
//! container, and no infrastructure.
//!
//! ## Never build a shell string
//!
//! [`CommandRunner::run`](crate::exec::CommandRunner::run) takes `program` and `args`
//! separately, so every path and pattern here rides as its own argv entry and is never interpolated
//! into text a shell will parse. A model-supplied path of `'; rm -rf /` is inert — it is one argument
//! containing those characters, not a command. Nothing in this module may construct a command string;
//! if a pipeline ever becomes unavoidable, pass paths as positional parameters to a *fixed* script,
//! never as substituted text.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;

use super::{
    DirEntry, FileKind, FsBackend, FsError, GlobOutcome, GlobQuery, Hit, MAX_CONTEXT, Meta,
    PathWorld, SearchOutcome, SearchQuery, finalize, trim_eol,
};
use crate::exec::{CommandRunner, ExecResult};

/// A command's result with its output read as text: invalid UTF-8 becomes U+FFFD. The one place the
/// file helpers turn the bytes a command wrote into text.
struct Text {
    code: Option<i32>,
    stdout: String,
    stderr: String,
    truncated: bool,
    timed_out: bool,
}

impl From<ExecResult> for Text {
    fn from(r: ExecResult) -> Self {
        Self {
            code: r.code,
            stdout: String::from_utf8_lossy(&r.stdout).into_owned(),
            stderr: String::from_utf8_lossy(&r.stderr).into_owned(),
            truncated: r.truncated,
            timed_out: r.timed_out,
        }
    }
}

/// How long a single backend command may run before it is reaped.
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(120);
/// Capability probes answer in milliseconds or not at all; they must never hold up an attach.
const PROBE_TIMEOUT: Duration = Duration::from_secs(10);
/// The one probe: every check in a single `sh -c`, one line of output per capability the target has.
/// Each check is a flag test, not a search: exit 1 from `grep` means "ran fine, found nothing" and only a
/// usage error (2 on GNU and busybox alike) means the flag is unsupported; busybox `find` has no
/// `-printf` and answers usage, so only the exact `c` (the type of `/dev/null`) proves it; the read
/// pipeline is the one `READ_WINDOW_SCRIPT` ends in, on three bytes, where `Yg==` is "b" and nothing
/// else (judged on stdout, because the pipeline's exit status is `base64`'s alone).
const PROBE_SCRIPT: &str = r#"rg --version >/dev/null 2>&1 && echo rg
grep -rnZ -e __cap_probe__ -- /dev/null >/dev/null 2>&1; [ $? -le 1 ] && echo grep_null
[ "$(find /dev/null -maxdepth 0 -printf %y 2>/dev/null)" = c ] && echo find_printf
[ "$(printf abc | dd iflag=skip_bytes,count_bytes skip=1 count=1 status=none 2>/dev/null | base64 -w0 2>/dev/null)" = Yg== ] && echo read_window
true"#;
/// Raw bytes per `read_bytes` command: 96 KiB, which base64s to exactly 128 KiB — the head a runner's
/// capture keeps whole ([`crate::exec::STREAM_HEAD`]), so a chunk is never cut.
const READ_CHUNK: usize = 96 * 1024;
const _: () = assert!(READ_CHUNK.div_ceil(3) * 4 <= crate::exec::STREAM_HEAD);

/// What the target actually has, probed once at attach.
///
/// Recorded rather than assumed so the choice is *reportable*: an operator can see that a box fell
/// back to POSIX `grep` and therefore lost `.gitignore` awareness, instead of discovering it from a
/// search that walked `target/` and returned ten thousand irrelevant hits.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Capabilities {
    /// `rg` is present. Its flags map nearly 1:1 onto [`SearchQuery`] and it uses the same regex
    /// engine as a host-disk ripgrep walker, so results match. Without it, see
    /// [`Capabilities::search_engine`].
    pub rg: bool,
    /// `grep -Z` — a NUL after the filename, so a path containing `:` or a newline stays parseable.
    /// GNU grep has it; **busybox does not**, and busybox is what Alpine ships, which is what a large
    /// share of real containers are.
    pub grep_null: bool,
    /// `find -printf` — type and size in one pass. GNU find and `bfs` have it; **busybox does not**.
    pub find_printf: bool,
    /// The target's `dd` or `base64` lacks the flags a read leans on (`dd iflag=skip_bytes,count_bytes`,
    /// `base64 -w0`): older busybox, for one. Negative so an unprobed [`Capabilities::default`] reads
    /// as capable.
    ///
    /// **Reads then fail, loudly.** In a pipeline whose last command is `base64`, a `dd` that rejects
    /// its flags still leaves `base64` succeeding on empty input, so an existing file would read back
    /// as an *empty* one, and a model that believes a file is empty overwrites it.
    pub no_read_window: bool,
}

/// Which program a search will actually use — the fallback ladder, named so it can be logged.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SearchEngine {
    /// `rg`. Same regex crate, same `.gitignore` semantics, same binary-file skipping as a host walker.
    Ripgrep,
    /// GNU-flavored `grep -rnZIE`. **Does not honor `.gitignore`** — it will walk `target/` and
    /// `node_modules/` — and its ERE dialect is not Rust's regex dialect.
    PosixGrep,
    /// Busybox `grep -rn`, the rung Alpine gets. Everything `PosixGrep` gives up, plus: no `-Z`, so a
    /// path containing `:` cannot be told from the `path:line:` separator; no `--include`, so glob
    /// filtering happens host-side; and no `-I`, so binary files are not skipped by the tool.
    BusyboxGrep,
}

impl Capabilities {
    /// Probe the target: one command, [`PROBE_SCRIPT`]. A probe that *ran* gives its answer, and a
    /// capability it did not name is absent: a missing optional tool is a degraded search, not a
    /// broken box. A probe whose *request* failed (unreachable, `401`, a timeout, a protocol error)
    /// says nothing about the box and is returned: caching it as "no `dd`" would turn an outage or a
    /// wrong bearer into a misleading failure later.
    pub async fn probe(runner: &dyn CommandRunner) -> std::io::Result<Self> {
        let r = match runner
            .run(
                "sh",
                &["-c".to_string(), PROBE_SCRIPT.to_string()],
                None,
                PROBE_TIMEOUT,
            )
            .await
        {
            Ok(r) => r,
            // The command ran and the endpoint answered; the answer was too big or cannot be run:
            // nothing is known to be present.
            Err(e)
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::NotFound
                        | std::io::ErrorKind::Unsupported
                        | std::io::ErrorKind::FileTooLarge
                ) =>
            {
                return Ok(Self {
                    no_read_window: true,
                    ..Self::default()
                });
            }
            Err(e) => return Err(e),
        };
        // The script ends in true even when optional programs are missing.
        // A killed or timed-out shell gave us only a prefix. Do not cache it.
        if r.timed_out {
            return Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "file capability probe timed out",
            ));
        }
        if r.code != Some(0) {
            return Err(std::io::Error::other(
                "file capability probe did not finish",
            ));
        }
        let out = r.stdout_text();
        let has = |name: &str| out.lines().any(|l| l.trim() == name);
        Ok(Self {
            rg: has("rg"),
            grep_null: has("grep_null"),
            find_printf: has("find_printf"),
            no_read_window: !has("read_window"),
        })
    }

    /// Which engine [`ShellFs::search`] will use.
    pub fn search_engine(&self) -> SearchEngine {
        match (self.rg, self.grep_null) {
            (true, _) => SearchEngine::Ripgrep,
            (false, true) => SearchEngine::PosixGrep,
            (false, false) => SearchEngine::BusyboxGrep,
        }
    }
}

/// A filesystem reached by running commands on it.
pub struct ShellFs {
    runner: Arc<dyn CommandRunner>,
    /// What the target has, probed on the first operation that needs it (never by a write).
    caps: tokio::sync::OnceCell<Capabilities>,
    timeout: Duration,
    /// The target's `$HOME`, for expanding a leading `~`. `None` leaves `~` untouched rather than
    /// guessing — a wrong home silently produces a plausible path for the wrong user.
    home: Option<String>,
    /// Memoized "is this root inside a git repository", answered **on the target** — see
    /// [`ShellFs::root_in_git_repo`].
    ///
    /// A `Mutex<HashMap>` rather than anything fancier because the map holds one entry per distinct
    /// search root a session ever uses (in practice: one), and the lock is never held across an
    /// `await`. Probing per search would otherwise add a round trip to every `grep` and `find`.
    git_roots: std::sync::Mutex<std::collections::HashMap<PathBuf, bool>>,
}

impl ShellFs {
    /// The file helpers over any exec: [`connect`](Self::connect) by the layer-2 name.
    pub async fn over(exec: Arc<dyn CommandRunner>) -> std::io::Result<Self> {
        Self::connect(exec).await
    }

    /// Build a backend over `runner`. Nothing is sent: the target is probed, once and in one round
    /// trip, by the first operation that needs to know what it has.
    pub async fn connect(runner: Arc<dyn CommandRunner>) -> std::io::Result<Self> {
        Ok(Self::new(runner))
    }

    fn new(runner: Arc<dyn CommandRunner>) -> Self {
        Self {
            runner,
            caps: tokio::sync::OnceCell::new(),
            timeout: DEFAULT_TIMEOUT,
            home: None,
            git_roots: std::sync::Mutex::new(std::collections::HashMap::new()),
        }
    }

    /// Build with capabilities already known — used by tests to exercise a specific rung of the
    /// fallback ladder (notably: pretending `rg` is absent on a box that has it, which is how the
    /// POSIX path gets real coverage instead of only running where nobody installed ripgrep).
    pub fn with_capabilities(runner: Arc<dyn CommandRunner>, caps: Capabilities) -> Self {
        let me = Self::new(runner);
        let _ = me.caps.set(caps);
        me
    }

    /// Tell this backend the target's `$HOME`, so a model-supplied `~/notes.md` expands against the
    /// right user. Without it a leading `~` is left alone — see [`ShellFs::home`].
    pub fn with_home(mut self, home: impl Into<String>) -> Self {
        self.home = Some(home.into());
        self
    }

    /// What the target has, probing it the first time. A probe whose request failed is the runner's
    /// error and is asked again next time.
    pub async fn capabilities(&self) -> std::io::Result<Capabilities> {
        self.caps
            .get_or_try_init(|| Capabilities::probe(self.runner.as_ref()))
            .await
            .copied()
    }

    async fn caps(&self) -> Result<Capabilities, FsError> {
        self.capabilities()
            .await
            .map_err(|e| FsError::Backend(format!("probing the target: {e}")))
    }

    /// [`FsBackend::write_bytes`] over borrowed bytes, which `write_if_unchanged` also writes
    /// through.
    async fn write_slice(&self, path: &Path, bytes: &[u8]) -> Result<(), FsError> {
        let target = path.to_string_lossy().into_owned();
        // The temp's suffix. Chosen here rather than by the script's `$$` because the chunked path
        // spans several shells, and unpredictable for the reason `LocalFs`'s is: a preplanted name
        // cannot redirect the write. Every script resolves the target the same way (`RESOLVE_TARGET`)
        // and names the temp beside the file it resolves to.
        let suffix = super::shell_temp_suffix();
        let args = sh_script(
            WRITE_STDIN_SCRIPT,
            &[target.clone(), suffix.clone(), bytes.len().to_string()],
        );
        let outcome = self
            .runner
            .run_with_stdin("sh", &args, None, self.timeout, bytes)
            .await
            .map(Text::from)
            .map_err(|e| FsError::Backend(format!("sh: {e}")));
        match outcome {
            Ok(result) if result.code == Some(0) => Ok(()),
            failed => {
                // The compensating action. The scripts remove the temp on every failure *they* see;
                // this covers the ones they cannot — a transport error or a timeout between chunks.
                let _ = self
                    .exec("sh", &sh_script(REMOVE_TEMP_SCRIPT, &[target, suffix]))
                    .await;
                Err(match failed {
                    Ok(result) => FsError::Backend(format!(
                        "write {}: {}",
                        path.display(),
                        first_line_or(&result.stderr, "command failed")
                    )),
                    Err(e) => e,
                })
            }
        }
    }
}

impl ShellFs {
    /// GNU `grep` reports no match column, so the long match lines of a run (`longs`) are found a
    /// second time, with `-o -b` and no context: the file offset of each match less the line's
    /// offset (`-b` of the first run) is the byte column `rg --column` would have given. Only lines
    /// that need it cost the run; a run that fails leaves them clipped at their head.
    async fn window_long_lines(&self, hits: &mut [Hit], longs: &[Long], q: &SearchQuery) {
        let mut q2 = q.clone();
        q2.before = 0;
        q2.after = 0;
        let mut args = posix_grep_args(&q2, true);
        args.insert(0, "-o".to_string());
        let Ok(result) = self.runner.run("grep", &args, None, self.timeout).await else {
            return;
        };
        let result = Text::from(result);
        // Exit 2 is per-path read errors here too (the first run already reported them).
        if !matches!(result.code, Some(0..=2)) {
            return;
        }
        // The first match of each line: `PATH NUL LINE:OFFSET:MATCH`.
        let mut first: std::collections::HashMap<(&str, usize), usize> = Default::default();
        let out = &result.stdout;
        let mut i = 0;
        while let Some(nul) = memchr_from(out.as_bytes(), i, b'\0') {
            let nl = memchr_from(out.as_bytes(), nul, b'\n').unwrap_or(out.len());
            let mut it = out[nul + 1..nl].splitn(3, ':');
            if let (Some(l), Some(o)) = (it.next(), it.next())
                && let (Ok(l), Ok(o)) = (l.parse::<usize>(), o.parse::<usize>())
            {
                first.entry((&out[i..nul], l)).or_insert(o);
            }
            i = nl + 1;
        }
        for long in longs {
            let hit = &mut hits[long.index];
            let Some(off) = hit
                .path
                .to_str()
                .and_then(|p| first.get(&(p, hit.line)))
                .and_then(|o| o.checked_sub(long.line_start))
            else {
                continue;
            };
            if let Some(cs) = super::match_offset(&long.raw, off + 1) {
                hit.text = super::clip_at(&trim_eol(&long.raw), cs);
            }
        }
    }
}

#[async_trait]
impl FsBackend for ShellFs {
    /// Never [`PathWorld::Local`], even when the runner happens to be `RealRunner` and the files
    /// really are on this host — as they are throughout the differential test suite.
    ///
    /// That case is *exactly* why this is not conditional on the runner. A `ShellFs` whose world
    /// depended on which runner it held would take the local path in every test and the remote path
    /// only in production, so the resolution logic that ships would be the one never exercised. The
    /// world is a property of the abstraction, not of today's transport.
    fn world(&self) -> PathWorld {
        PathWorld::Remote {
            home: self.home.clone(),
        }
    }

    async fn search(&self, q: &SearchQuery) -> Result<SearchOutcome, FsError> {
        let engine = self.caps().await?.search_engine();
        // Ripgrep gets only a restricting glob, so an excluding one is checked here: a bad one is
        // still the caller's `invalid_query`, not a silently unfiltered search.
        let excluded = match (&q.glob, engine) {
            (Some((pattern, true)), SearchEngine::Ripgrep) => Some(
                globset::Glob::new(pattern)
                    .map_err(|e| FsError::InvalidQuery(format!("bad glob: {e}")))?
                    .compile_matcher(),
            ),
            _ => None,
        };
        // Whose per-path errors are not worth a note: rg and busybox grep open the files an excluding
        // glob skips (it is applied to their hits), so an unreadable one is not the caller's concern.
        let skipped_errors = match (&q.glob, engine) {
            (Some((_, true)), SearchEngine::Ripgrep) => excluded.clone(),
            (Some((pattern, true)), SearchEngine::BusyboxGrep) => {
                globset::GlobBuilder::new(pattern)
                    .case_insensitive(q.ignore_case)
                    .build()
                    .ok()
                    .map(|g| g.compile_matcher())
            }
            _ => None,
        };
        let args = match engine {
            // The git-repo question is asked only on the rung that can act on it: `--no-require-git`
            // is a ripgrep flag, and the POSIX rungs honor no `.gitignore` at all.
            SearchEngine::Ripgrep => rg_args(q, self.root_in_git_repo(&q.root).await),
            SearchEngine::PosixGrep => posix_grep_args(q, true),
            SearchEngine::BusyboxGrep => posix_grep_args(q, false),
        };
        let program = match engine {
            SearchEngine::Ripgrep => "rg",
            SearchEngine::PosixGrep | SearchEngine::BusyboxGrep => "grep",
        };

        let mut result = self.exec(program, &args).await?;
        if let Some(matcher) = &skipped_errors
            && !result.stderr.is_empty()
        {
            let stderr = std::mem::take(&mut result.stderr);
            result.stderr = self
                .drop_excluded_errors(stderr, matcher, &q.root.to_string_lossy())
                .await;
            // Every complaint was about an excluded file: the run was a success.
            if result.stderr.is_empty() && result.code == Some(2) {
                result.code = Some(0);
            }
        }

        // Both `rg` and `grep` use exit 1 for "no matches" — a perfectly ordinary outcome, not a
        // failure. Exit 2 is shared by three different situations that must not be conflated: a
        // pattern the target's regex dialect rejected (the caller's mistake), a missing root, and
        // per-path read errors (the matches found elsewhere are still good).
        let mut skipped_note = None;
        match result.code {
            Some(0) | Some(1) => {}
            _ if result.timed_out || result.code == Some(124) => {
                return Err(FsError::Backend(format!(
                    "{program} timed out after {}s",
                    self.timeout.as_secs()
                )));
            }
            _ => match classify_search_failure(&result.stderr, &q.root.to_string_lossy()) {
                SearchFailure::BadRegex => {
                    let detail = result.stderr.trim();
                    return Err(FsError::InvalidQuery(format!(
                        "bad regex: {}",
                        if detail.is_empty() {
                            format!("{program} rejected the pattern")
                        } else {
                            detail.to_string()
                        }
                    )));
                }
                SearchFailure::MissingRoot(line) => return Err(FsError::Backend(line)),
                SearchFailure::Skipped(note) => skipped_note = Some(note),
            },
        }

        let mut longs = Vec::new();
        let mut hits = if engine == SearchEngine::BusyboxGrep {
            // No `-Z`, so records are `path:line:text` with no unambiguous path terminator, and no
            // `--include`, so the glob is applied here instead.
            parse_colon_records(&result.stdout, q)
        } else {
            let cols = match engine {
                SearchEngine::Ripgrep => Cols::Rg,
                _ => Cols::Gnu,
            };
            parse_core(&result.stdout, cols, &mut longs)
        };
        if !longs.is_empty() {
            self.window_long_lines(&mut hits, &longs, q).await;
        }
        // The engine was asked to skip `.git` where it can; this is the guarantee for the rungs that
        // can't (busybox `grep`, and a `.git` *file* GNU `--exclude-dir` does not cover).
        hits.retain(|h| !super::is_under_git_dir(&q.root, &h.path));
        if let Some(matcher) = &excluded {
            // Files only: the glob never decides whether a directory is descended. A root that is
            // itself a file is searched whatever the glob says, as ripgrep does for a restricting one.
            hits.retain(|h| h.path.as_ref() == q.root || !matcher.is_match(&*h.path));
        }
        // (A line longer than the runner's 128 KiB capture arrives already cut, which is flagged as
        // truncation below.)
        // `ExecResult` keeps only the first and last 128 KiB of each stream and drops the middle. On a
        // large result set that silently removes records from the middle of the output — so the flag
        // must reach the outcome, or this backend would report a confidently incomplete result as
        // complete. Treated as "stopped early", which is exactly what it is.
        let (hits, truncated) = finalize(hits, q.limit, result.truncated);
        let mut first_error = skipped_note.or_else(|| incomplete_note(&result));
        if first_error.is_none() && engine == SearchEngine::PosixGrep && q.glob.is_some() {
            first_error = self.unsearchable_dirs_note(&q.root).await;
        }
        Ok(SearchOutcome {
            hits,
            truncated,
            // Unlike the in-process walker, a command gives us no per-path error stream to mine: an
            // unreadable subdirectory shows up only as noise on stderr, in a format that varies by
            // implementation. Reported when the command still succeeded but said something — enough
            // for the "search was incomplete" notice to fire, without pretending to name the path.
            first_error,
        })
    }

    async fn stat(&self, path: &Path) -> Result<Option<Meta>, FsError> {
        let args = sh_script(STAT_SCRIPT, &[path.to_string_lossy().into_owned()]);
        let result = self.exec("sh", &args).await?;
        // Exit 1 is the script's `[ -e ]` miss: an ordinary absence, `None`, as `LocalFs`'s
        // `metadata().ok()?` is. A timeout, a signal, or any other status is a failed stat — mapping
        // it to absence would let `write_if_unchanged` treat `None` as "unchanged" and write.
        if result.timed_out {
            return Err(FsError::Backend(format!(
                "stat {}: command exceeded its timeout",
                path.display()
            )));
        }
        match result.code {
            Some(0) if !result.stdout.trim().is_empty() => Ok(parse_stat(&result.stdout)),
            Some(0) | Some(1) => Ok(None),
            Some(code) => Err(FsError::Backend(format!(
                "stat {}: command exited {code}: {}",
                path.display(),
                first_line_or(&result.stderr, "command failed")
            ))),
            None => Err(FsError::Backend(format!(
                "stat {}: command failed: {}",
                path.display(),
                first_line_or(&result.stderr, "command failed")
            ))),
        }
    }

    /// One command per [`READ_CHUNK`] bytes, so every command's output fits the runner's capture
    /// whole. A window bigger than that cannot be one command: the capture keeps the head and tail of
    /// a stream and drops the middle, and base64 of a glued head and tail still decodes, into a file
    /// that never existed. A short chunk is end-of-file and ends the loop.
    async fn read_bytes(&self, path: &Path, offset: u64, max: usize) -> Result<Vec<u8>, FsError> {
        if self.caps().await?.no_read_window {
            return Err(FsError::Backend(format!(
                "read {}: this target's dd or base64 does not support iflag=skip_bytes,count_bytes / -w0, so files cannot be read",
                path.display()
            )));
        }
        let target = path.to_string_lossy().into_owned();
        let mut out = Vec::new();
        loop {
            let want = (max - out.len()).min(READ_CHUNK);
            let args = sh_script(
                READ_WINDOW_SCRIPT,
                &[
                    target.clone(),
                    (offset + out.len() as u64).to_string(),
                    want.to_string(),
                ],
            );
            let result = self.exec("sh", &args).await?;
            if result.code != Some(0) {
                return Err(FsError::Backend(format!(
                    "read {}: {}",
                    path.display(),
                    first_line_or(&result.stderr, "command failed")
                )));
            }
            // The backstop for a runner whose capture is smaller than the chunk: refuse a cut-short
            // read rather than return it as the file.
            if result.truncated {
                return Err(FsError::Backend(format!(
                    "read {}: the command's output was cut short",
                    path.display()
                )));
            }
            let chunk = decode_base64(result.stdout.trim())
                .map_err(|e| FsError::Backend(format!("read {}: {e}", path.display())))?;
            let short = chunk.len() < want;
            if out.is_empty() && (short || want == max) {
                return Ok(chunk); // the common case: the whole window in one command, no copy
            }
            out.extend_from_slice(&chunk);
            if short || out.len() >= max {
                return Ok(out);
            }
        }
    }

    /// Write-temp-then-`mv`, the same shape a host atomic write uses locally, so a reader or
    /// a crash sees the old file or the new one and never a partial. The scripts keep the rest of the
    /// [`FsBackend::write_bytes`] contract too: the target is resolved through a symlink first
    /// (`resolve_target!`), and the temp is given the existing file's mode just before the `mv`
    /// (`copy_mode!`; until then it is 0600, so the size check can read it). A bare `mv` would replace a link with a regular file and give the file the temp's
    /// default mode — 0600 became 0644, 0755 lost its execute bits. The content travels on stdin when
    /// the target has proven it delivers stdin ([`Capabilities::stdin`]) and as argv-sized base64
    /// chunks otherwise — never as one argv entry, which Linux caps at 128 KiB.
    ///
    /// Either way the temp's size is checked against `bytes.len()` before the `mv`, so a transport
    /// that silently dropped or cut short the content fails the write instead of committing it.
    async fn write_bytes(&self, path: &Path, bytes: Vec<u8>) -> Result<(), FsError> {
        self.write_slice(path, &bytes).await
    }

    async fn write_if_unchanged(
        &self,
        path: &Path,
        bytes: Vec<u8>,
        expected: Option<std::time::SystemTime>,
    ) -> Result<bool, FsError> {
        // Two round trips, and therefore a genuinely wider race window than `LocalFs`'s single
        // blocking check-then-write. This is honest rather than hidden: the guard exists to catch a
        // *human or another agent* editing the file between this edit's read and its write — a
        // multi-second window — not to be a lock. Narrowing it to one command would mean shipping the
        // mtime comparison into the shell script, where a mismatch could not be reported as cleanly.
        let current = self.stat(path).await?.and_then(|m| m.mtime);
        if !mtimes_match(current, expected) {
            return Ok(false);
        }
        self.write_slice(path, &bytes).await?;
        Ok(true)
    }

    async fn create_dir_all(&self, path: &Path) -> Result<(), FsError> {
        let result = self
            .exec(
                "mkdir",
                &[
                    "-p".to_string(),
                    "--".to_string(),
                    path.to_string_lossy().into_owned(),
                ],
            )
            .await?;
        if result.code != Some(0) {
            return Err(FsError::Backend(format!(
                "create {}: {}",
                path.display(),
                first_line_or(&result.stderr, "command failed")
            )));
        }
        Ok(())
    }

    async fn list_dir(
        &self,
        path: &Path,
        cap: usize,
        include_hidden: bool,
    ) -> Result<Vec<DirEntry>, FsError> {
        let root = path.to_string_lossy().into_owned();
        if self.caps().await?.find_printf {
            // `%Y` is the type *after* following a symlink, so a link to a directory lists as a
            // directory — matching `LocalFs`'s use of `metadata` rather than `symlink_metadata`. A
            // broken link reports `N`/`?` and is skipped, matching the local `metadata().ok()` skip.
            // NUL record separators, because a filename may contain a newline.
            let result = self
                .exec(
                    "find",
                    &[
                        "-H".into(),
                        root.clone(),
                        "-mindepth".into(),
                        "1".into(),
                        "-maxdepth".into(),
                        "1".into(),
                        "-printf".into(),
                        "%Y\\t%s\\t%f\\0".into(),
                    ],
                )
                .await?;
            if result.code != Some(0) && result.stdout.is_empty() {
                return Err(FsError::Backend(format!(
                    "ls {}: {}",
                    path.display(),
                    first_line_or(&result.stderr, "command failed")
                )));
            }
            return Ok(parse_dir_entries(&result.stdout, cap, include_hidden));
        }

        // Busybox has no `-printf`, so type comes from a second pass restricted to directories. Two
        // execs instead of one; `ls` renders only the directory distinction (the trailing `/`) and
        // never reads a size, so nothing else is lost.
        let listing = self
            .exec(
                "find",
                &[
                    "-H".into(),
                    root.clone(),
                    "-mindepth".into(),
                    "1".into(),
                    "-maxdepth".into(),
                    "1".into(),
                    "-print0".into(),
                ],
            )
            .await?;
        if listing.code != Some(0) && listing.stdout.is_empty() {
            return Err(FsError::Backend(format!(
                "ls {}: {}",
                path.display(),
                first_line_or(&listing.stderr, "command failed")
            )));
        }
        let dirs = self
            .exec(
                "find",
                &[
                    "-H".into(),
                    root,
                    "-mindepth".into(),
                    "1".into(),
                    "-maxdepth".into(),
                    "1".into(),
                    "-type".into(),
                    "d".into(),
                    "-print0".into(),
                ],
            )
            .await?;
        let dir_set: std::collections::BTreeSet<&str> =
            dirs.stdout.split('\0').filter(|r| !r.is_empty()).collect();
        let mut out = Vec::new();
        for raw in listing.stdout.split('\0') {
            if raw.is_empty() || out.len() >= cap {
                continue;
            }
            let name = Path::new(raw)
                .file_name()
                .map(|n| n.to_string_lossy().into_owned())
                .unwrap_or_default();
            if name.is_empty() || (!include_hidden && name.starts_with('.')) {
                continue;
            }
            out.push(DirEntry {
                name,
                kind: if dir_set.contains(raw) {
                    FileKind::Dir
                } else {
                    FileKind::File
                },
                len: 0,
            });
        }
        Ok(out)
    }

    async fn glob(&self, q: &GlobQuery) -> Result<GlobOutcome, FsError> {
        // The target enumerates candidate paths; the **glob match runs host-side against our own
        // `globset`**. That is deliberate: it makes glob semantics — `**`, character classes, case
        // folding — structurally incapable of differing from `LocalFs`, because it is literally the
        // same matcher. Only *which paths get enumerated* can differ, which is what the two rungs
        // below are careful about.
        let matcher = compile_glob_matcher(q)?;
        let root = q.root.to_string_lossy().into_owned();
        let mut entries: Vec<(PathBuf, bool)> = Vec::new();
        let stderr_note;

        match self.caps().await?.search_engine() {
            SearchEngine::Ripgrep => {
                // Pass 1: `rg --files` — a `.gitignore`-aware listing of *files*, the same set
                // `LocalFs`'s walk yields. `--null` for the reason the search parser scans for NUL:
                // the default is newline-separated, so a filename legally containing a newline would
                // be split into two bogus paths and the real one lost.
                let mut a = vec![
                    "--files".to_string(),
                    "--null".to_string(),
                    "--hidden".to_string(),
                    "--glob".to_string(),
                    format!("!{}", super::GIT_DIR),
                ];
                // The target's answer, not this host's — see `ShellFs::root_in_git_repo`.
                if !self.root_in_git_repo(&q.root).await {
                    a.push("--no-require-git".to_string());
                }
                a.push("--".to_string());
                a.push(root.clone());
                let files = self.exec("rg", &a).await?;
                if files.code != Some(0)
                    && files.stdout.is_empty()
                    && !files.stderr.trim().is_empty()
                {
                    return Err(FsError::Backend(format!(
                        "rg: {}",
                        first_line_or(&files.stderr, "command failed")
                    )));
                }
                stderr_note = incomplete_note(&files);
                for raw in files.stdout.split('\0').filter(|r| !r.is_empty()) {
                    entries.push((PathBuf::from(raw), false));
                }

                // Pass 2: what `rg --files` structurally cannot report, both found by randomized
                // differential testing rather than by inspection.
                //
                //   * **Symlinks.** `rg` neither follows nor lists them; `LocalFs`'s walk yields the
                //     entry itself (its `file_type` is lstat-like, so a link — even a broken one — is
                //     a file and matches). Their absence was a *false negative*, the invisible kind.
                //   * **Empty directories.** Non-empty directories are derived below from the
                //     ancestors of listed files, which inherits ignore-awareness for free; an empty
                //     one has no files and so no ancestors to derive it from.
                //
                // Narrow, accepted consequence: this pass is not `.gitignore`-filtered, so an ignored
                // symlink or ignored *empty* directory can appear here where it would not locally.
                // That trades an invisible false negative for a visible false positive.
                let extra = self
                    .exec(
                        "find",
                        &[
                            root.clone(),
                            "(".into(),
                            "-type".into(),
                            "l".into(),
                            "-o".into(),
                            "(".into(),
                            "-type".into(),
                            "d".into(),
                            "-empty".into(),
                            ")".into(),
                            ")".into(),
                            "-printf".into(),
                            "%y\\t%p\\0".into(),
                        ],
                    )
                    .await?;
                entries.extend(parse_typed_paths(&extra.stdout));
            }
            SearchEngine::PosixGrep | SearchEngine::BusyboxGrep => {
                // One pass when `-printf` exists: with no ignore-awareness to preserve there is
                // nothing to derive, so every entry is enumerated directly *with its type* — which is
                // also how a directory keeps its trailing slash in the rendered output. Busybox has
                // no `-printf`, so it takes two `-print0` passes instead (all, then directories).
                if !self.caps().await?.find_printf {
                    let all = self.exec("find", &[root.clone(), "-print0".into()]).await?;
                    if all.code != Some(0) && all.stdout.is_empty() && !all.stderr.trim().is_empty()
                    {
                        return Err(FsError::Backend(format!(
                            "find: {}",
                            first_line_or(&all.stderr, "command failed")
                        )));
                    }
                    let dirs = self
                        .exec(
                            "find",
                            &[root.clone(), "-type".into(), "d".into(), "-print0".into()],
                        )
                        .await?;
                    let dir_set: std::collections::BTreeSet<&str> =
                        dirs.stdout.split('\0').filter(|r| !r.is_empty()).collect();
                    stderr_note = incomplete_note(&all);
                    for raw in all.stdout.split('\0').filter(|r| !r.is_empty()) {
                        entries.push((PathBuf::from(raw), dir_set.contains(raw)));
                    }
                    let matcher2 = matcher;
                    let mut paths: Vec<(PathBuf, bool)> = Vec::new();
                    let mut hit_hard_cap = false;
                    for (p, is_dir) in entries {
                        if paths.len() >= super::HARD_CAP {
                            hit_hard_cap = true;
                            break;
                        }
                        if p == q.root || super::is_under_git_dir(&q.root, &p) {
                            continue;
                        }
                        let candidate = if q.basename_only {
                            p.file_name()
                                .map(|n| n.to_string_lossy())
                                .unwrap_or(std::borrow::Cow::Borrowed(""))
                        } else {
                            p.to_string_lossy()
                        };
                        if matcher2.is_match(&*candidate) {
                            paths.push((p.clone(), is_dir));
                        }
                    }
                    let (paths, truncated) = super::finalize_glob(paths, q.limit, hit_hard_cap);
                    return Ok(GlobOutcome {
                        paths,
                        truncated,
                        first_error: stderr_note,
                    });
                }
                let all = self
                    .exec(
                        "find",
                        &[root.clone(), "-printf".into(), "%y\\t%p\\0".into()],
                    )
                    .await?;
                if all.code != Some(0) && all.stdout.is_empty() && !all.stderr.trim().is_empty() {
                    return Err(FsError::Backend(format!(
                        "find: {}",
                        first_line_or(&all.stderr, "command failed")
                    )));
                }
                stderr_note = incomplete_note(&all);
                entries.extend(parse_typed_paths(&all.stdout));
            }
        }

        // Derive the non-empty directories from the listed files' ancestors (ripgrep rung only — the
        // POSIX rung already enumerated them). Bounded by the root, and dedup'd against what is
        // already present so an empty directory found above is not added twice.
        if matches!(self.caps().await?.search_engine(), SearchEngine::Ripgrep) {
            let known: std::collections::BTreeSet<PathBuf> =
                entries.iter().map(|(p, _)| p.clone()).collect();
            let mut derived: std::collections::BTreeSet<PathBuf> = Default::default();
            for (p, _) in &entries {
                let mut cur = p.parent();
                while let Some(d) = cur {
                    if d == q.root || d.as_os_str().is_empty() || known.contains(d) {
                        break;
                    }
                    if !derived.insert(d.to_path_buf()) {
                        break; // this ancestor chain is already recorded
                    }
                    cur = d.parent();
                }
            }
            entries.extend(derived.into_iter().map(|d| (d, true)));
        }

        let mut paths: Vec<(PathBuf, bool)> = Vec::new();
        let mut hit_hard_cap = false;
        for (p, is_dir) in entries {
            if paths.len() >= super::HARD_CAP {
                hit_hard_cap = true;
                break;
            }
            // `.git` is skipped by `rg --glob !.git` on pass 1, but not by `find` (pass 2, and the
            // POSIX rungs) — one host-side rule covers every rung identically.
            if p == q.root || super::is_under_git_dir(&q.root, &p) {
                continue;
            }
            let candidate = if q.basename_only {
                p.file_name()
                    .map(|n| n.to_string_lossy())
                    .unwrap_or(std::borrow::Cow::Borrowed(""))
            } else {
                p.to_string_lossy()
            };
            if matcher.is_match(&*candidate) {
                paths.push((p.clone(), is_dir));
            }
        }
        let (paths, truncated) = super::finalize_glob(paths, q.limit, hit_hard_cap);
        Ok(GlobOutcome {
            paths,
            truncated,
            first_error: stderr_note,
        })
    }
}

impl ShellFs {
    /// Whether `root` — or any of its ancestors — holds a `.git`, asked **on the target** and cached.
    ///
    /// The agent's host backend answers the same question with host `stat`s, which is
    /// right on this machine and meaningless here: the replica's `/work` is not the
    /// sandbox's, so the host answer is a coin flip that decides whether `rg` gets `--no-require-git`
    /// and therefore whether `.gitignore` is honored at all. Getting it wrong is invisible — a search
    /// that quietly walks `node_modules/`, or one that quietly doesn't.
    ///
    /// Cached per root: the answer changes only if someone runs `git init` mid-session, and paying a
    /// round trip on every `grep` to catch that would be the wrong trade. A transport failure answers
    /// `false`, matching what the local version reports for a root it cannot stat.
    async fn root_in_git_repo(&self, root: &Path) -> bool {
        if let Ok(cache) = self.git_roots.lock()
            && let Some(hit) = cache.get(root)
        {
            return *hit;
        }
        let answer = self
            .exec(
                "sh",
                &sh_script(GIT_REPO_SCRIPT, &[root.to_string_lossy().into_owned()]),
            )
            .await
            .is_ok_and(|r| r.code == Some(0));
        if let Ok(mut cache) = self.git_roots.lock() {
            cache.insert(root.to_path_buf(), answer);
        }
        answer
    }

    /// The note GNU `grep` does not give: a directory that can be listed but not entered.
    ///
    /// `grep` cannot stat what is inside such a directory, and a path it cannot stat is judged by
    /// name alone, as a file: with `--include` it is skipped, without a word, unless its name
    /// satisfies the glob; with `--exclude` it is skipped when its name matches. Either way a whole
    /// subtree vanishes with no stderr. `find ! -executable` lists the directories the sandbox user
    /// cannot enter (the unreadable ones `grep` reports itself, so this is asked only when it said
    /// nothing, and only when the search had a glob). It costs one more command and about a
    /// twentieth of the grep's own walk. A `find` without `-executable`, or a transport error, gives
    /// no note, which is the old behavior.
    async fn unsearchable_dirs_note(&self, root: &Path) -> Option<String> {
        let args = [
            "-H".to_string(),
            root.to_string_lossy().into_owned(),
            "-type".into(),
            "d".into(),
            "!".into(),
            "-executable".into(),
            "-print0".into(),
        ];
        let found = self.exec("find", &args).await.ok()?;
        let dirs: Vec<&str> = found
            .stdout
            .split('\0')
            .filter(|d| !d.is_empty() && !super::is_under_git_dir(root, Path::new(d)))
            .collect();
        let first = dirs.first()?;
        Some(format!(
            "{} path(s) could not be searched; first: grep: {first}: Permission denied",
            dirs.len()
        ))
    }

    /// `stderr` without the per-path errors about files an excluding glob skips. The glob never
    /// excludes a directory, though, and an unreadable directory named like it still hides files the
    /// caller wanted, so the matching paths are asked about in one more command and the errors about
    /// directories stay. A failed command keeps every error. Only when something matched.
    async fn drop_excluded_errors(
        &self,
        stderr: String,
        excluded: &globset::GlobMatcher,
        root: &str,
    ) -> String {
        let Some(records) = excluded_error_records(&stderr, excluded, root) else {
            return stderr;
        };
        let matching: Vec<String> = records
            .iter()
            .filter_map(|(_, p)| p.map(str::to_string))
            .collect();
        if matching.is_empty() {
            return stderr;
        }
        let dirs: Option<std::collections::HashSet<String>> =
            match self.exec("sh", &sh_script(DIRS_SCRIPT, &matching)).await {
                Ok(r) => Some(
                    r.stdout
                        .split('\0')
                        .filter(|d| !d.is_empty())
                        .map(str::to_string)
                        .collect(),
                ),
                Err(_) => None,
            };
        records
            .iter()
            .filter(|(_, p)| match (p, &dirs) {
                (Some(p), Some(dirs)) => dirs.contains(*p),
                _ => true,
            })
            .map(|(r, _)| *r)
            .collect::<Vec<_>>()
            .join("\n")
    }

    /// One command, one place: every operation's timeout, error wrapping and argv discipline.
    async fn exec(&self, program: &str, args: &[String]) -> Result<Text, FsError> {
        self.runner
            .run(program, args, None, self.timeout)
            .await
            .map(Text::from)
            .map_err(|e| FsError::Backend(format!("{program}: {e}")))
    }
}

/// Compile the glob with exactly the settings a host-disk walker uses, so the two backends
/// share one definition of what a pattern means.
fn compile_glob_matcher(q: &GlobQuery) -> Result<globset::GlobMatcher, FsError> {
    globset::GlobBuilder::new(&q.pattern)
        .case_insensitive(q.case_insensitive)
        .build()
        .map(|g| g.compile_matcher())
        .map_err(|e| FsError::InvalidQuery(format!("bad glob: {e}")))
}

/// `SECS` or `SECS.FRAC` to whole seconds and nanoseconds; the fraction is padded or cut to nine digits.
fn parse_mtime(s: &str) -> (u64, u32) {
    let (secs, frac) = s.split_once('.').unwrap_or((s, ""));
    let nanos = frac
        .bytes()
        .chain(std::iter::repeat(b'0'))
        .take(9)
        .try_fold(0u32, |n, c| {
            c.is_ascii_digit().then(|| n * 10 + u32::from(c - b'0'))
        })
        .unwrap_or(0);
    (secs.parse().unwrap_or(0), nanos)
}

/// Parse `w|-` + `\t<type>\t<size>\t<mtime>` from the one-shot stat command.
fn parse_stat(stdout: &str) -> Option<Meta> {
    let line = stdout.lines().next()?;
    let mut parts = line.split('\t');
    let writable = parts.next()? == "w";
    let kind = match parts.next()? {
        "f" => FileKind::File,
        "d" => FileKind::Dir,
        _ => FileKind::Other,
    };
    let len: u64 = parts.next()?.trim().parse().ok()?;
    // `SECS.FRAC`: the script prints the fraction `stat` reports (nine digits of nanoseconds on GNU and
    // busybox), `0` where it reports none.
    let (secs, nanos) = parts
        .next()
        .map(|s| parse_mtime(s.trim()))
        .unwrap_or((0, 0));
    // `SystemTime + Duration` panics past what the platform can hold; an out-of-range mtime is unknown.
    let mtime = std::time::UNIX_EPOCH.checked_add(std::time::Duration::new(secs, nanos));
    Some(Meta {
        kind,
        len,
        mtime,
        writable,
    })
}

/// Parse busybox `grep -rn` output: `<path><sep><line><sep><text>`, where `<sep>` is `:` for a match
/// and `-` for a context line.
///
/// Without `-Z` there is no unambiguous end-of-path marker, so the split is the **first** separator
/// followed by digits followed by the same separator. That is correct for every path without a `:` or
/// `-` immediately preceding digits, and this is the documented cost of the busybox rung — see
/// [`SearchEngine::BusyboxGrep`]. A path containing a newline cannot be represented at all here,
/// which is why the NUL-capable rungs are preferred whenever available.
///
/// The `glob` is applied here too, because busybox `grep` has no `--include`. It is the same
/// `globset` matcher a host-disk walker uses, so glob *semantics* stay identical; only where
/// the filtering happens changes.
fn parse_colon_records(stdout: &str, q: &SearchQuery) -> Vec<Hit> {
    let glob = q.glob.as_ref().and_then(|(pattern, negate)| {
        globset::GlobBuilder::new(pattern)
            .case_insensitive(q.ignore_case)
            .build()
            .ok()
            .map(|g| (g.compile_matcher(), *negate))
    });
    let mut hits = Vec::new();
    for line in stdout.lines() {
        if line == "--" {
            continue; // context-group separator
        }
        let Some((path, line_no, is_match, text)) = split_colon_record(line) else {
            continue;
        };
        if let Some((matcher, negate)) = &glob {
            let matched = matcher.is_match(Path::new(path));
            if if *negate { matched } else { !matched } {
                continue;
            }
        }
        hits.push(Hit {
            path: Arc::from(Path::new(path)),
            line: line_no,
            text: super::clip(&trim_eol(text)),
            is_match,
        });
    }
    hits
}

/// Find the first `<sep><digits><sep>` boundary and split around it.
fn split_colon_record(line: &str) -> Option<(&str, usize, bool, &str)> {
    let bytes = line.as_bytes();
    for (i, &c) in bytes.iter().enumerate() {
        if c != b':' && c != b'-' {
            continue;
        }
        let rest = &bytes[i + 1..];
        let digits = rest.iter().take_while(|b| b.is_ascii_digit()).count();
        if digits == 0 || rest.get(digits) != Some(&c) {
            continue;
        }
        let line_no: usize = line[i + 1..i + 1 + digits].parse().ok()?;
        return Some((&line[..i], line_no, c == b':', &line[i + 1 + digits + 1..]));
    }
    None
}

/// Parse NUL-terminated `<type>\t<path>` records from `find -printf '%y\t%p\0'`.
fn parse_typed_paths(stdout: &str) -> Vec<(PathBuf, bool)> {
    let mut out = Vec::new();
    for record in stdout.split('\0') {
        if record.is_empty() {
            continue;
        }
        let Some((kind, path)) = record.split_once('\t') else {
            continue;
        };
        // `%y` is the entry's own type (lstat-like), matching `LocalFs`, where a symlink — including
        // one pointing at a directory — is reported as a non-directory and rendered without a slash.
        out.push((PathBuf::from(path), kind == "d"));
    }
    out
}

/// Parse NUL-terminated `<type>\t<size>\t<name>` records.
///
/// Hidden entries are dropped *before* the cap is applied, matching the local backend — see
/// [`FsBackend::list_dir`](super::FsBackend::list_dir).
fn parse_dir_entries(stdout: &str, cap: usize, include_hidden: bool) -> Vec<DirEntry> {
    let mut out = Vec::new();
    for record in stdout.split('\0') {
        if record.is_empty() || out.len() >= cap {
            break;
        }
        let mut parts = record.splitn(3, '\t');
        let Some(kind) = parts.next() else { continue };
        let Some(size) = parts.next() else { continue };
        let Some(name) = parts.next() else { continue };
        if !include_hidden && name.starts_with('.') {
            continue;
        }
        let kind = match kind {
            "f" => FileKind::File,
            "d" => FileKind::Dir,
            // `N` (broken link) / `?` (unstattable) — skipped, matching the local backend's
            // `metadata().ok()` skip rather than reported as an entry of unknown type.
            "N" | "?" => continue,
            _ => FileKind::Other,
        };
        out.push(DirEntry {
            name: name.to_string(),
            kind,
            len: size.trim().parse().unwrap_or(0),
        });
    }
    out
}

/// Compare two mtimes as doubles of epoch seconds, which keeps the nanoseconds `stat` reports (a
/// double resolves 0.24 µs at present epochs, finer than any filesystem records) and is what a client
/// whose numbers are doubles (TypeScript, Python, the JSON driver protocol) compares, so every client
/// agrees. A change made within the same second as the read is therefore caught.
fn mtimes_match(a: Option<std::time::SystemTime>, b: Option<std::time::SystemTime>) -> bool {
    a.map(super::epoch_f64) == b.map(super::epoch_f64)
}

/// The `detail` of a failed command (spec 3.3): the first line of trimmed stderr; and when that line
/// names no OS error, the lines through the first one that does, because a path containing a newline
/// splits the message and the OS error is on a later line. Always a slice of `stderr`.
fn first_line_or<'a>(stderr: &'a str, fallback: &'a str) -> &'a str {
    const NAMES: [&str; 6] = [
        "no such file or directory",
        "directory nonexistent",
        "nonexistent directory",
        "is a directory",
        "not a directory",
        "permission denied",
    ];
    let t = stderr.trim();
    let mut end = None;
    for line in t.split_inclusive('\n') {
        let line_end = (line.as_ptr() as usize - t.as_ptr() as usize) + line.len();
        let end_of_line = line.trim_end().len() + (line_end - line.len());
        let low = line.to_ascii_lowercase();
        if NAMES.iter().any(|n| low.contains(n)) {
            return &t[..end_of_line];
        }
        end.get_or_insert(end_of_line);
    }
    match end {
        Some(e) => &t[..e],
        None => fallback,
    }
}

/// Minimal base64, both directions. Written here rather than pulled in as a dependency: the crate
/// needs exactly these two functions, over data it already holds in memory, and the encoding is
/// twenty lines that can be tested exhaustively against a round trip.
fn encode_base64(bytes: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let b = [
            chunk[0],
            *chunk.get(1).unwrap_or(&0),
            *chunk.get(2).unwrap_or(&0),
        ];
        let n = ((b[0] as u32) << 16) | ((b[1] as u32) << 8) | b[2] as u32;
        out.push(TABLE[(n >> 18) as usize & 63] as char);
        out.push(TABLE[(n >> 12) as usize & 63] as char);
        out.push(if chunk.len() > 1 {
            TABLE[(n >> 6) as usize & 63] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            TABLE[n as usize & 63] as char
        } else {
            '='
        });
    }
    out
}

fn decode_base64(s: &str) -> Result<Vec<u8>, String> {
    fn val(c: u8) -> Option<u32> {
        Some(match c {
            b'A'..=b'Z' => (c - b'A') as u32,
            b'a'..=b'z' => (c - b'a') as u32 + 26,
            b'0'..=b'9' => (c - b'0') as u32 + 52,
            b'+' => 62,
            b'/' => 63,
            _ => return None,
        })
    }
    let cleaned: Vec<u8> = s
        .bytes()
        .filter(|b| !b.is_ascii_whitespace() && *b != b'=')
        .collect();
    let mut out = Vec::with_capacity(cleaned.len() / 4 * 3);
    for chunk in cleaned.chunks(4) {
        let mut n = 0u32;
        for (i, c) in chunk.iter().enumerate() {
            let v = val(*c).ok_or_else(|| format!("invalid base64 byte {c:?}"))?;
            n |= v << (18 - 6 * i);
        }
        // A 4-char group carries 3 bytes, a 3-char tail 2, a 2-char tail 1.
        let keep = match chunk.len() {
            4 => 3,
            3 => 2,
            2 => 1,
            _ => return Err("truncated base64".to_string()),
        };
        for i in 0..keep {
            out.push((n >> (16 - 8 * i)) as u8);
        }
    }
    Ok(out)
}

// ---------------------------------------------------------------------------------------------
// The non-search operations.
//
// Two constraints shape all of these.
//
// 1. `ExecResult::stdout` is a `String`, so any byte a command emits that isn't valid UTF-8 is
//    lossily replaced before this code ever sees it. Reading a PNG through it would silently corrupt
//    the image. Every operation that moves file *content* through a string therefore base64s it —
//    pure ASCII, losslessly survivable. (A write whose target delivers stdin sends raw bytes there
//    instead; stdin is bytes, not a string, so the problem never arises.)
// 2. A byte *window* (`read_bytes(path, offset, max)`) has no argv-only spelling: `head -c` cannot
//    skip, `base64` cannot window; and a write must be assembled in a temp and renamed. These are the
//    module's only pipelines, and they use the sanctioned form — a **fixed** script with paths passed
//    as positional parameters, never interpolated.

/// Build argv for `sh -c <fixed script> sh <arg>...`.
///
/// The script text is always a compile-time constant and the caller's values arrive as `$1`, `$2`, …
/// so a path of `'; rm -rf /` is a positional parameter's *value*, not syntax the shell parses. This
/// is the only sanctioned way to run a pipeline here; see the module doc.
fn sh_script(script: &'static str, args: &[String]) -> Vec<String> {
    let mut v = vec!["-c".to_string(), script.to_string(), "sh".to_string()];
    v.extend(args.iter().cloned());
    v
}

/// One `stat`, one round trip: writability, kind, size and mtime together.
///
/// `-writable` runs a real access check as the invoking user rather than reporting mode bits, which
/// is what [`Meta::writable`] promises. `%y` is the entry's own type and `%s`/`%T@` its size and
/// mtime. Works on GNU find and on `bfs`, which is what `find` actually is on some hosts.
/// One `stat`, one round trip, portable everywhere.
///
/// Built from shell builtins (`[ -e ]`, `[ -d ]`, `[ -w ]`) plus `stat -c`, rather than
/// `find -printf`, because busybox `find` has no `-printf` — and busybox is what Alpine ships, which
/// is what a large share of real sandboxes are. The `[ -w ]` test is a real access check as the
/// invoking user, which is what `Meta::writable` promises.
const STAT_SCRIPT: &str = r#"[ -e "$1" ] || exit 1
if [ -d "$1" ]; then t=d
elif [ -f "$1" ]; then t=f
else t=o
fi
if [ -w "$1" ]; then w=w; else w=-; fi
printf '%s	%s	' "$w" "$t"
if s=$(stat -L -c '%s %Y %y' -- "$1" 2>/dev/null); then
  set -- $s
  f=${4#*.}
  [ "$f" = "$4" ] && f=0
  printf '%s	%s.%s' "$1" "$2" "$f"
else
  printf '0	0'
fi
printf '
'"#;

/// Which of the arguments are directories, NUL-terminated (appendix J).
const DIRS_SCRIPT: &str = r#"for p; do [ -d "$p" ] && printf '%s\0' "$p"; done"#;

/// Walk `$1` and its ancestors looking for a `.git`, exiting 0 the moment one is found — the
/// target-side twin of the agent's host git-root probe, step for step, so the two backends
/// make the same `--no-require-git` decision about the same tree.
///
/// Built from `dirname` and `[ -e ]` rather than `git rev-parse`: git is a *development* tool and a
/// sandbox that has none is ordinary, whereas a missing `.git` genuinely means "not a repository"
/// here. The `[ "$n" = "$d" ]` guard is the loop's only termination proof — `dirname /` is `/`, and
/// `dirname` of a bare relative name is `.`, both fixed points.
const GIT_REPO_SCRIPT: &str = r#"d="$1"
[ -d "$d" ] || d="$(dirname "$d")"
while [ -n "$d" ]; do
  [ -e "$d/.git" ] && exit 0
  n="$(dirname "$d")"
  [ "$n" = "$d" ] && break
  d="$n"
done
exit 1"#;

/// Read a byte window and base64 it. `dd`'s `skip_bytes`/`count_bytes` are what make an arbitrary
/// offset expressible at all.
///
/// **The readability guard is load-bearing, not defensive.** A shell pipeline exits with the status of
/// its *last* command, and POSIX `sh` has no `pipefail`. Without the guard, `dd` failing on a missing
/// or unreadable file still leaves `base64` succeeding on empty input, so the whole command exits 0
/// with empty output — and a missing file reads back as an *empty file* rather than an error. The
/// directory test is part of the same check: `-r` is true for a directory, but `dd` cannot read one.
/// The guard reports the *specific* condition using the same wording `std::io::Error` renders for it,
/// because the error text is part of what the model reads and must not depend on which backend ran.
/// A randomized differential run caught this: every missing-file read diverged, local saying
/// "No such file or directory (os error 2)" and this saying "cannot read <path>". These are the
/// standard messages for the conditions actually being tested (`-e` is false for a broken symlink
/// too, matching `File::open` following it to ENOENT), not invented errnos.
const READ_WINDOW_SCRIPT: &str = r#"if [ ! -e "$1" ]; then
  echo "No such file or directory (os error 2)" >&2
  exit 1
fi
if [ -d "$1" ]; then
  echo "Is a directory (os error 21)" >&2
  exit 1
fi
if [ ! -r "$1" ]; then
  echo "Permission denied (os error 13)" >&2
  exit 1
fi
exec dd if="$1" iflag=skip_bytes,count_bytes skip="$2" count="$3" status=none | base64 -w0"#;

/// The opening of every write script: resolve the target `$1` to the file a write lands in, as `$t`,
/// and name the temp `$tmp` beside it with the host's unpredictable suffix `$2`. The shell spelling of
/// `LocalFs`'s `resolve_symlink_target`, so both backends write through a symlink rather than replacing
/// it: every link, live or dangling, is followed one `readlink` hop at a time, each relative target
/// joined to the directory of the link it came from, for at most 40 hops (Linux's ELOOP limit,
/// MAXSYMLINKS); a path still a link after that is a loop and fails with ELOOP before any temp exists.
/// `readlink -f` is not used: it is unbounded in time and memory on an adversarial chain, and busybox
/// resolves a dangling link's relative target against the working directory, not the link's. The temp sits beside the resolved file, so the
/// final `mv` is a rename within one filesystem.
///
/// A path starting with `-` is prefixed with `./` so no command reads it as an option; `--` would do
/// the same, but not every busybox applet takes it.
macro_rules! resolve_target {
    () => {
        r#"t="$1"
case "$t" in -*) t="./$t" ;; esac
n=0
while [ -L "$t" ] && [ $n -lt 40 ]; do
  l=$(readlink "$t") || exit 1
  case "$l" in
    /*) t="$l" ;;
    *) case "$t" in */*) t="${t%/*}/$l" ;; *) t="$l" ;; esac ;;
  esac
  case "$t" in -*) t="./$t" ;; esac
  n=$((n + 1))
done
if [ -L "$t" ]; then
  echo "Too many levels of symbolic links (os error 40)" >&2
  exit 1
fi
case "$t" in */*) tmp="${t%/*}/.tmp.$2" ;; *) tmp=".tmp.$2" ;; esac
"#
    };
}

/// Refuse a target that is a directory, with the message `std` gives (so both backends read alike).
/// Without it the final `mv -f "$tmp" "$t"` moves the temp *into* the directory and exits 0: a write
/// that reports success and leaves `DIR/.tmp.SUFFIX` inside the directory. `mv -T` would refuse atomically, but
/// it is GNU-only; busybox has no such flag. So the check runs twice, before the temp exists and
/// again immediately before the `mv`; a directory created at the target inside that last instant is
/// the one remaining window, the same width as any check-then-rename on a shell.
macro_rules! not_a_directory {
    () => {
        r#"if [ -d "$t" ]; then
  echo "Is a directory (os error 21)" >&2
  exit 1
fi
"#
    };
}

/// Refuse a target whose parent directory is missing, in plain words that name the directory (and
/// end in the OS message, so every client classifies it `not_found`). Without it the failure is the
/// shell's own `cannot create DIR/.tmp.SUFFIX: Directory nonexistent`, which names a temp file and
/// a script line number the caller never wrote. Only a parent that `ls` reports missing is named: one that exists
/// but is not a directory, or that cannot be resolved (a symlink loop), still fails at the temp with its own error.
///
/// Create the empty temp `$tmp`, mode 0600 when `$t` exists (a new file's temp gets the default mode,
/// which is the file's mode), then refuse a target the caller may not write, by `[ -w ]`, with the
/// message `std` gives. The refusal comes after the temp is created so that a read-only or full
/// filesystem reports its own error (`Read-only file system`), not `Permission denied`. The write needs
/// no read permission on the file. The temp is 0600 so the size check can read it back whatever the file's mode is (a
/// file its owner may write but not read, mode 0200, is replaced); [`copy_mode!`] gives it the file's
/// mode just before the `mv`, and a 0600 file's bytes are never in a world-readable temp.
///
/// `set -C` is the shell's `create_new`: the temp is refused, not followed, if anything was preplanted
/// at its name.
macro_rules! new_temp {
    () => {
        concat!(
            not_a_directory!(),
            r#"case "$t" in */*) d="${t%/*}"; d="${d:-/}" ;; *) d=. ;; esac
if [ ! -e "$d" ]; then
  case "$(LC_ALL=C ls -d "$d" 2>&1)" in
    *"No such file or directory"*)
      echo "parent directory $d does not exist: No such file or directory (os error 2)" >&2
      exit 1 ;;
  esac
fi
set -C
if [ -e "$t" ]; then (umask 077; : > "$tmp") || exit 1; else : > "$tmp" || exit 1; fi
set +C
if [ -e "$t" ] && [ ! -w "$t" ]; then
  echo "Permission denied (os error 13)" >&2
  rm -f "$tmp"
  exit 1
fi
"#
        )
    };
}

/// Give the finished temp `$tmp` the mode of `$t`, when `$t` exists, just before the `mv`: so the
/// replacement keeps the file's mode. `chmod --reference` is GNU; busybox, which Alpine ships, has no
/// `--reference`, so its fallback is the octal mode from `stat -L -c %a`. A mode that cannot be
/// copied fails the write: committing would change the file's permissions, which is exactly what
/// this exists to prevent.
macro_rules! copy_mode {
    () => {
        r#"if [ -e "$t" ]; then
  chmod --reference="$t" "$tmp" 2>/dev/null || chmod "$(stat -L -c %a "$t")" "$tmp" || {
    echo "cannot give the new file the mode of $t" >&2
    rm -f "$tmp"
    exit 1
  }
fi
"#
    };
}

/// Write stdin into a temp, check it holds exactly `$3` bytes, and `mv` it over the target. `$1` is the
/// target and `$2` the temp's suffix (see [`resolve_target!`]). The temp is removed on any failure.
///
/// **The size check is what makes a lost stdin a failed write rather than an empty file.** The probe
/// already refuses this path to a transport that drops stdin, but a probe is one sample: an endpoint
/// behind a load balancer mid-rollout can pass it on one replica and answer the write from another.
/// `$n` is unquoted on purpose: some `wc` implementations pad the count with spaces.
const WRITE_STDIN_SCRIPT: &str = concat!(
    resolve_target!(),
    new_temp!(),
    r#"if cat >> "$tmp"; then
  n=$(wc -c < "$tmp")
  if [ $n -eq "$3" ]; then
    if [ -d "$t" ]; then echo "Is a directory (os error 21)" >&2; rm -f "$tmp"; exit 1; fi
"#,
    copy_mode!(),
    r#"    mv -f "$tmp" "$t" && exit 0
  else
    echo "short write: $n of $3 bytes arrived on stdin" >&2
  fi
fi
rm -f "$tmp"
exit 1"#
);

/// The host's compensating action for a write that failed where the scripts could not clean up (a
/// transport error, a timeout between chunks): remove the temp, found the way the write named it.
const REMOVE_TEMP_SCRIPT: &str = concat!(resolve_target!(), r#"rm -f "$tmp""#);

/// What a search exit above 1 means, from stderr alone (the three causes share the exit code).
enum SearchFailure {
    /// The engine rejected the pattern.
    BadRegex,
    /// The search root itself does not exist, or lies below a file (`Not a directory`); carries the
    /// engine's message, whose wording decides `not_found` or `not_a_directory`.
    MissingRoot(String),
    /// Only per-path read errors: the hits on stdout are still valid. Carries the note.
    Skipped(String),
}

const OS_ERRORS: [&str; 7] = [
    "No such file or directory",
    "Permission denied",
    "Is a directory",
    "Not a directory",
    "Too many levels of symbolic links",
    "Input/output error",
    // rg reading a `.git` file (a gitdir pointer) that is not text.
    "stream did not contain valid UTF-8",
];

/// `rg` appends ` (os error N)` to the OS message; the message is what a record ends in.
fn strip_os_error(l: &str) -> &str {
    let l = l.trim_end();
    l.strip_suffix(')')
        .and_then(|x| x.rsplit_once(" (os error ").map(|p| p.0))
        .unwrap_or(l)
}

/// stderr as records that each end in an OS error (see [`classify_search_failure`]); `None` when it
/// has none, or has text after the last one (the engine complaining about something else).
fn os_error_records(stderr: &str) -> Option<Vec<&str>> {
    let mut records: Vec<&str> = Vec::new();
    let mut start = 0;
    for line in stderr.split_inclusive('\n') {
        let end = (line.as_ptr() as usize - stderr.as_ptr() as usize) + line.len();
        let l = strip_os_error(line);
        if OS_ERRORS.iter().any(|e| l.ends_with(e)) {
            records.push(stderr[start..end].trim());
            start = end;
        }
    }
    (!records.is_empty() && stderr[start..].trim().is_empty()).then_some(records)
}

/// The per-path errors of stderr, each with its path when the excluding glob matches it: ripgrep and
/// busybox `grep` open the files the glob skips (it is applied to their hits), so an unreadable
/// excluded file is no reason for a note. `None` when stderr is not purely per-path errors.
fn excluded_error_records<'a>(
    stderr: &'a str,
    excluded: &globset::GlobMatcher,
    root: &str,
) -> Option<Vec<(&'a str, Option<&'a str>)>> {
    let records = os_error_records(stderr)?;
    Some(
        records
            .into_iter()
            .map(|r| {
                let msg = strip_os_error(r);
                let path = OS_ERRORS
                    .iter()
                    .find_map(|e| msg.strip_suffix(e))
                    .and_then(|m| m.strip_suffix(": "))
                    .map(|m| {
                        let m = m.strip_prefix("rg: ").unwrap_or(m);
                        m.strip_prefix("grep: ").unwrap_or(m)
                    })
                    // The root's own error decides not_found / not_a_directory for the whole search:
                    // never dropped, whatever the root is called (rg adds `: IO error for operation
                    // on ROOT` after the root for some of them).
                    .filter(|p| {
                        excluded.is_match(p)
                            && *p != root
                            && !p.strip_prefix(root).is_some_and(|r| r.starts_with(": "))
                    });
                (r, path)
            })
            .collect(),
    )
}

/// Per-path read errors name the path and end in the OS message (`rg` appends ` (os error N)`).
/// Anything else on stderr is the engine complaining about the pattern.
///
/// A path may contain a newline, which splits one error over two lines, so stderr is read as
/// *records* that end at an OS error, not as lines: a record runs from where the previous one ended
/// through the first line that ends in an OS message. The search root is known, so its own error is
/// found by looking for that exact string, newlines and all.
fn classify_search_failure(stderr: &str, root: &str) -> SearchFailure {
    let Some(records) = os_error_records(stderr) else {
        return SearchFailure::BadRegex;
    };
    // The root's own error is `PROGRAM: ROOT: [IO error for operation on ROOT: ]No such file or
    // directory`; a path under the root carries more path after ROOT, so matching the exact
    // `: ROOT: ` form tells them apart. ripgrep before 14 names no program: its record starts at ROOT.
    let root_prefix = format!(": {root}: ");
    let bare_prefix = format!("{root}: ");
    let io_prefix = format!("IO error for operation on {root}: ");
    let missing = |rest: &str| {
        let rest = rest.strip_prefix(&io_prefix).unwrap_or(rest);
        rest.starts_with("No such file or directory") || rest.starts_with("Not a directory")
    };
    if let Some(r) = records.iter().find(|r| {
        r.strip_prefix(&bare_prefix).is_some_and(missing)
            || r.match_indices(&root_prefix)
                .any(|(at, _)| missing(&r[at + root_prefix.len()..]))
    }) {
        return SearchFailure::MissingRoot((*r).to_string());
    }
    SearchFailure::Skipped(format!(
        "{} path(s) could not be searched; first: {}",
        records.len(),
        records[0]
    ))
}

/// stderr from a *successful* search — an unreadable path, typically. Empty stderr means nothing to
/// report, which is the common case.
fn incomplete_note(result: &Text) -> Option<String> {
    let detail = result.stderr.trim();
    if detail.is_empty() {
        return None;
    }
    // Keep it to the first line: these tools emit one message per unreadable path, and the tool's
    // notice only has room to name the first anyway — matching `LocalFs`, which records only the
    // first error it saw.
    Some(detail.lines().next().unwrap_or(detail).to_string())
}

/// `rg` invocation. Flags chosen to match a host-disk ripgrep walker's configuration exactly:
/// `--hidden` mirrors `WalkBuilder::hidden(false)`, and `--no-require-git` mirrors the
/// `require_git(false)` applied outside a real repository so a plain checkout still honors its
/// `.gitignore`.
///
/// `in_git_repo` is the target's answer (see [`ShellFs::root_in_git_repo`]), not this host's — the
/// host's would be about a different tree.
fn rg_args(q: &SearchQuery, in_git_repo: bool) -> Vec<String> {
    let mut args = vec![
        "--null".to_string(),
        // Like `grep -H`: a single-file root otherwise prints no path, and the record parser needs one.
        "--with-filename".to_string(),
        "--line-number".to_string(),
        // The byte column of a match line's first match: what the long-line clip is centred on.
        "--column".to_string(),
        "--no-heading".to_string(),
        "--color=never".to_string(),
        "--hidden".to_string(),
        // `$` matches before `\r\n` too — the same `crlf(true)` `LocalFs` compiles with.
        "--crlf".to_string(),
    ];
    if !in_git_repo {
        args.push("--no-require-git".to_string());
    }
    if q.ignore_case {
        args.push("--ignore-case".to_string());
    }
    if q.literal {
        args.push("--fixed-strings".to_string());
    }
    // Only a restricting glob goes to ripgrep. Its `--glob '!G'` also matches *directories*, so
    // `!*.txt` would never descend into `d.txt/` and silently skip everything under it; no override
    // form re-includes the directories without also whitelisting every file and directory past
    // `.gitignore`. An excluding glob is applied to the hits instead (see [`drop_excluded`]).
    if let Some((pattern, false)) = &q.glob {
        args.push("--glob".to_string());
        args.push(pattern.clone());
    }
    // After the caller's glob on purpose: ripgrep gives the *last* matching glob precedence. Never
    // applied to the root itself, so an explicit search of `repo/.git` still searches it.
    args.push("--glob".to_string());
    args.push(format!("!{}", super::GIT_DIR));
    push_context(&mut args, q);
    // No `--` line between context groups. It is the one record with no NUL, so it cannot be told
    // from a path that starts with `--` + newline; without it the stream is only path records.
    args.push("--no-context-separator".to_string());
    // `-e` and `--` so a pattern or path beginning with `-` is never read as a flag.
    args.push("-e".to_string());
    args.push(q.pattern.clone());
    args.push("--".to_string());
    args.push(q.root.to_string_lossy().into_owned());
    args
}

/// POSIX `grep` invocation — the no-ripgrep rung.
///
/// `-Z` makes the filename NUL-terminated, which is what lets [`parse_records`] serve both engines
/// unchanged. `-I` skips binary files, matching ripgrep's default (and `LocalFs`'s
/// `BinaryDetection::quit`). `-E` selects extended regex, without which the default BRE dialect would
/// treat `+`, `?`, `|` and `()` as literals — a silent and very confusing difference. It is still not
/// Rust's regex dialect: `\d`, `\b`, and non-greedy quantifiers are GNU extensions at best and absent
/// at worst. **This rung does not honor `.gitignore`.**
fn posix_grep_args(q: &SearchQuery, gnu: bool) -> Vec<String> {
    // `-H`: name the file even when the root *is* a single file — without it `grep` prints bare
    // `line:text` records, which neither parser can attribute, so a file-path search came back empty.
    let mut args = vec!["-r".to_string(), "-n".to_string(), "-H".to_string()];
    if gnu {
        // Busybox has neither: `-Z` (NUL after the filename) nor `-I` (skip binary files), and
        // rejects `--color` outright.
        args.push("-Z".to_string());
        args.push("-I".to_string());
        // The byte offset of each line: with a second run's `-o -b` match offsets it gives a long
        // line's match column (`window_long_lines`).
        args.push("-b".to_string());
        args.push("--color=never".to_string());
    }
    if q.literal {
        // `-F` and `-E` are mutually exclusive; a literal search needs no dialect at all.
        args.push("-F".to_string());
    } else {
        args.push("-E".to_string());
    }
    if q.ignore_case {
        args.push("-i".to_string());
    }
    // `--include`/`--exclude` are GNU-only; on busybox the glob is applied host-side instead (see
    // `parse_colon_records`), which is the same `globset` matcher `LocalFs` uses either way.
    if gnu && let Some((pattern, negate)) = &q.glob {
        args.push(if *negate {
            format!("--exclude={pattern}")
        } else {
            format!("--include={pattern}")
        });
    }
    // GNU `--exclude-dir` also skips a *command-line* directory whose name matches, so it is left off
    // when the root is itself a `.git` — the caller asked for that tree. The host-side
    // `is_under_git_dir` filter covers what this flag cannot (busybox, a worktree's `.git` file).
    if gnu && q.root.file_name().is_none_or(|n| n != super::GIT_DIR) {
        args.push(format!("--exclude-dir={}", super::GIT_DIR));
    }
    push_context(&mut args, q);
    // GNU grep only (busybox rejects it, and prints its `--` where `parse_colon_records` skips it): drop
    // the NUL-less `--` group line, which is indistinguishable from a path starting `--` + newline.
    if gnu {
        args.push("--no-group-separator".to_string());
    }
    args.push("-e".to_string());
    args.push(if q.literal {
        q.pattern.clone()
    } else {
        crlf_tolerant_ere(&q.pattern).into_owned()
    });
    args.push("--".to_string());
    args.push(q.root.to_string_lossy().into_owned());
    args
}

/// Make an ERE's end-of-line anchors tolerate a CRLF line ending — the POSIX rungs' stand-in for
/// `rg --crlf`, which GNU and busybox `grep` have no equivalent of.
///
/// Both split lines on `\n` alone, so on a CRLF file every line ends in `\r` and `foo$` matches
/// nothing. Each `$` that is an anchor at the end of a branch (end of pattern, or before `|` or `)`)
/// becomes `\r?$`, with a literal carriage-return byte, which both dialects accept. A `$` that is
/// escaped or inside a bracket expression is a literal and stays. Post-filtering cannot do this: the
/// lines `grep` failed to match never reach us.
fn crlf_tolerant_ere(pattern: &str) -> std::borrow::Cow<'_, str> {
    if !pattern.contains('$') {
        return std::borrow::Cow::Borrowed(pattern);
    }
    let chars: Vec<char> = pattern.chars().collect();
    let mut out = String::with_capacity(pattern.len() + 4);
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        match c {
            '\\' => {
                out.push(c);
                if let Some(&next) = chars.get(i + 1) {
                    out.push(next);
                    i += 1;
                }
            }
            '[' => {
                // A bracket expression: `]` right after `[` or `[^` is literal, and `[:class:]`,
                // `[=x=]`, `[.x.]` nest. Copied verbatim through its closing `]`.
                let start = i;
                i += 1;
                if chars.get(i) == Some(&'^') {
                    i += 1;
                }
                if chars.get(i) == Some(&']') {
                    i += 1;
                }
                while i < chars.len() && chars[i] != ']' {
                    if chars[i] == '['
                        && let Some(&d @ (':' | '=' | '.')) = chars.get(i + 1)
                    {
                        i += 2;
                        while i + 1 < chars.len() && !(chars[i] == d && chars[i + 1] == ']') {
                            i += 1;
                        }
                        i += 1;
                    }
                    i += 1;
                }
                let end = i.min(chars.len() - 1);
                out.extend(&chars[start..=end]);
            }
            '$' if matches!(chars.get(i + 1), None | Some('|') | Some(')')) => out.push_str("\r?$"),
            _ => out.push(c),
        }
        i += 1;
    }
    std::borrow::Cow::Owned(out)
}

/// `-B`/`-A` context flags, clamped the same way the query itself is. Shared because both engines
/// spell them identically and a divergence here would be invisible until someone asked for context.
fn push_context(args: &mut Vec<String>, q: &SearchQuery) {
    let before = q.before.min(MAX_CONTEXT);
    let after = q.after.min(MAX_CONTEXT);
    if before > 0 {
        args.push("-B".to_string());
        args.push(before.to_string());
    }
    if after > 0 {
        args.push("-A".to_string());
        args.push(after.to_string());
    }
}

/// Parse `<path>\0<line><sep><text>\n` records, where `<sep>` is `:` for a match and `-` for a context
/// line. Both `rg --null` and `grep -Z` emit exactly this, which is why one parser serves both.
///
/// **Scans for the NUL, not for newlines.** A filename may legally contain a newline, so splitting the
/// stream on `\n` first would shred such a record into pieces and attribute its text to a path that
/// doesn't exist. The NUL is unambiguous: everything from the start of a record to the NUL is the
/// path, and everything from the NUL to the next newline is `line`+`sep`+`text` (which cannot contain
/// a newline, because that is what ended the line).
///
/// There is no group-separator line to skip: the engines are run with it turned off (see `rg_args` and
/// `posix_grep_args`), because `--` + newline is also a legal start of a path. Every record is
/// `PATH NUL ...`, so a path beginning with `--` + newline round-trips.
/// What follows the line number in a `PATH NUL` record.
#[derive(Clone, Copy, PartialEq)]
enum Cols {
    /// Nothing.
    None,
    /// `rg --column`: a match record is `LINE:COL:TEXT`, a context record `LINE-TEXT`.
    Rg,
    /// GNU `grep -b`: `LINE:OFFSET:TEXT` and `LINE-OFFSET-TEXT`, the byte offset of the line start.
    Gnu,
}

/// A long match line of a GNU `grep` run, whose column the second run finds.
struct Long {
    /// Index into the hits.
    index: usize,
    /// Byte offset of the line start in its file.
    line_start: usize,
    /// The text as printed, CRs included.
    raw: String,
}

fn parse_records(stdout: &str, columns: bool) -> Vec<Hit> {
    parse_core(
        stdout,
        if columns { Cols::Rg } else { Cols::None },
        &mut Vec::new(),
    )
}

fn parse_core(stdout: &str, cols: Cols, longs: &mut Vec<Long>) -> Vec<Hit> {
    let bytes = stdout.as_bytes();
    let mut hits = Vec::new();
    let mut i = 0usize;
    let mut prev_path = "";
    while i < bytes.len() {
        // `rg` follows the records of a file it stopped searching at a NUL byte with a line of its
        // own on stdout, which has no NUL and so must not be read as the start of a record.
        let first_nl = memchr_from(bytes, i, b'\n').unwrap_or(bytes.len());
        if is_binary_warning(&stdout[i..first_nl], prev_path) {
            i = first_nl + 1;
            continue;
        }
        let Some(nul) = memchr_from(bytes, i, b'\0') else {
            break; // no NUL anywhere in the remainder — nothing parseable is left
        };
        // Searched from the NUL, not from the record start: everything before the NUL is the path and
        // may contain newlines, so only the terminator *after* the path ends this record.
        let nl = memchr_from(bytes, nul, b'\n').unwrap_or(bytes.len());
        let path = &stdout[i..nul];
        prev_path = path;
        let rest = &stdout[nul + 1..nl];
        if let Some((hit, long)) = parse_body(path, rest, cols) {
            if let Some((line_start, raw)) = long {
                longs.push(Long {
                    index: hits.len(),
                    line_start,
                    raw,
                });
            }
            hits.push(hit);
        }
        i = nl + 1;
    }
    hits
}

/// `PATH: WARNING: stopped searching binary file after match (found "\0" byte around offset N)`,
/// where PATH is the file of the record just before it: `rg` prints it after the matches it found
/// ahead of a NUL byte. Matching the previous record's path (not just the text) is what keeps a
/// file whose name happens to contain these words a path.
fn is_binary_warning(line: &str, prev_path: &str) -> bool {
    const MID: &str =
        ": WARNING: stopped searching binary file after match (found \"\\0\" byte around offset ";
    let Some(rest) = line
        .strip_prefix(prev_path)
        .filter(|_| !prev_path.is_empty())
    else {
        return false;
    };
    let Some(rest) = rest.strip_prefix(MID) else {
        return false;
    };
    rest.strip_suffix(')')
        .is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
}

/// Split `<line><sep><text>` into its parts. Returns `None` for a record whose line number isn't
/// digits — malformed output from an implementation we didn't anticipate, dropped rather than
/// surfaced as a bogus hit at line 0. The second part is a GNU long match line left for the second
/// run: its line-start offset and raw text.
fn parse_body(path: &str, rest: &str, cols: Cols) -> Option<(Hit, Option<(usize, String)>)> {
    let digits_end = rest.find(|c: char| !c.is_ascii_digit())?;
    if digits_end == 0 {
        return None;
    }
    let line: usize = rest[..digits_end].parse().ok()?;
    let sep = rest.as_bytes()[digits_end];
    let is_match = match sep {
        b':' => true,
        b'-' => false,
        _ => return None,
    };
    let mut text = &rest[digits_end + 1..];
    let mut col = None;
    let mut line_start = None;
    if cols == Cols::Gnu || (cols == Cols::Rg && is_match) {
        let n_end = text.find(|c: char| !c.is_ascii_digit())?;
        // The number ends in `:` (rg's column; GNU's offset of a match line) or `-` (GNU, context).
        if n_end == 0 || text.as_bytes()[n_end] != sep {
            return None;
        }
        let n = text[..n_end].parse::<usize>().ok();
        if cols == Cols::Rg {
            col = n;
        } else {
            line_start = n;
        }
        text = &text[n_end + 1..];
    }
    let normalized = trim_eol(text);
    let mut long = None;
    // The same normalization and clip `LocalFs`'s sink applies, from the same functions — see
    // `super`. A match line is clipped around the column the engine reported.
    let text = if is_match && text.len() > super::MAX_LINE && line_start.is_some() {
        long = line_start.map(|s| (s, text.to_string()));
        super::clip(&normalized)
    } else {
        match col
            .filter(|_| text.len() > super::MAX_LINE)
            .and_then(|c| super::match_offset(text, c))
        {
            Some(cs) => super::clip_at(&normalized, cs),
            None => super::clip(&normalized),
        }
    };
    Some((
        Hit {
            path: Arc::from(Path::new(path)),
            line,
            text,
            is_match,
        },
        long,
    ))
}

/// `bytes[from..]`-relative byte search returning an absolute index. A tiny helper rather than pulling
/// `memchr` in for two call sites on strings that are already bounded by the runner's capture cap.
fn memchr_from(bytes: &[u8], from: usize, needle: u8) -> Option<usize> {
    bytes[from..]
        .iter()
        .position(|b| *b == needle)
        .map(|p| p + from)
}

/// Build a [`SearchQuery`] the way the `grep` tool does, for tests.
#[doc(hidden)]
pub fn query(pattern: &str, root: PathBuf, limit: usize) -> SearchQuery {
    super::query(pattern, root, limit)
}

/// Entry points for the fuzz targets (`crates/agent/fuzz`); not part of the API. The parsers stay
/// private to this module, as the fuzz crate lives outside the workspace and can reach only `pub`
/// items. Same shape as `execd::__fuzz`: thin wrappers, no logic of their own.
#[doc(hidden)]
pub mod __fuzz {
    use std::path::PathBuf;

    use crate::fs::{DirEntry, Hit, Meta};

    /// `rg --null` / `grep -Z` records.
    pub fn records(stdout: &str) -> Vec<Hit> {
        super::parse_records(stdout, false)
    }

    /// busybox `grep -rn` records (no glob).
    pub fn colon_records(stdout: &str) -> Vec<Hit> {
        super::parse_colon_records(stdout, &super::query("x", PathBuf::from("."), 1))
    }

    /// The one-shot stat line.
    pub fn stat(stdout: &str) -> Option<Meta> {
        super::parse_stat(stdout)
    }

    /// `find -printf '%y\t%p\0'`.
    pub fn typed_paths(stdout: &str) -> Vec<(PathBuf, bool)> {
        super::parse_typed_paths(stdout)
    }

    /// `<type>\t<size>\t<name>\0` directory listing.
    pub fn dir_entries(stdout: &str, cap: usize, include_hidden: bool) -> Vec<DirEntry> {
        super::parse_dir_entries(stdout, cap, include_hidden)
    }

    pub fn encode_base64(bytes: &[u8]) -> String {
        super::encode_base64(bytes)
    }

    pub fn decode_base64(s: &str) -> Result<Vec<u8>, String> {
        super::decode_base64(s)
    }
}

/// The scripts printed in the appendix of `sdk/conformance/FILES-OVER-EXEC.md` are the ones this file
/// sends, byte for byte. Other clients test their scripts against the same appendix.
#[cfg(test)]
mod appendix_tests {
    const SPEC: &str = include_str!("../../../../sdk/conformance/FILES-OVER-EXEC.md");

    /// The `sh` block under the heading that starts with `### {letter}. `.
    fn appendix(letter: char) -> String {
        let head = format!("### {letter}. ");
        let rest = &SPEC[SPEC
            .find(&head)
            .unwrap_or_else(|| panic!("no appendix {letter}"))..];
        let rest = &rest[rest.find("```sh\n").unwrap() + 6..];
        rest[..rest.find("\n```").unwrap()].to_string()
    }

    /// Scripts known to differ from the appendix until the pending fixes land; each names its fix.
    /// An entry here that now matches fails the test, so it cannot outlive its fix.
    const KNOWN_DIFFERENT: &[(char, &str)] = &[];

    #[test]
    fn the_appendix_scripts_are_the_scripts_sent() {
        let scripts: [(char, &str); 7] = [
            ('A', super::STAT_SCRIPT),
            ('B', super::READ_WINDOW_SCRIPT),
            ('C', super::WRITE_STDIN_SCRIPT),
            ('D', super::REMOVE_TEMP_SCRIPT),
            ('E', super::GIT_REPO_SCRIPT),
            ('F', super::PROBE_SCRIPT),
            ('J', super::DIRS_SCRIPT),
        ];
        let mut wrong = Vec::new();
        for (letter, code) in scripts {
            let same = appendix(letter) == code.trim_end_matches('\n');
            let known = KNOWN_DIFFERENT.iter().find(|(l, _)| *l == letter);
            match (same, known) {
                (false, None) => wrong.push(format!("{letter} differs from the appendix")),
                (true, Some((_, why))) => wrong.push(format!(
                    "{letter} now matches ({why}); remove it from KNOWN_DIFFERENT"
                )),
                _ => {}
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stat_keeps_the_nanoseconds_and_the_guard_compares_them() {
        let a = parse_stat("w\tf\t3\t1793127211.536029123\n").unwrap().mtime;
        let b = parse_stat("w\tf\t3\t1793127211.536029999\n").unwrap().mtime;
        let c = parse_stat("w\tf\t3\t1793127211.5\n").unwrap().mtime;
        let whole = parse_stat("w\tf\t3\t1793127211\n").unwrap().mtime;
        assert_eq!(parse_mtime("5.25"), (5, 250_000_000));
        assert_eq!(parse_mtime("5.1234567891"), (5, 123_456_789));
        assert!(mtimes_match(a, a));
        assert!(!mtimes_match(a, c), "same second, other fraction");
        assert!(!mtimes_match(c, whole), "a truncated second does not match");
        // 876 ns apart: above a double's 0.24 us resolution, so a change that small is caught.
        assert!(!mtimes_match(a, b));
    }

    #[test]
    fn rgs_binary_file_warning_is_not_the_start_of_a_record() {
        let w = ": WARNING: stopped searching binary file after match (found \"\\0\" byte around offset 3)";
        let out = format!("a\u{0}1:1:x\nb\u{0}1:1:y\nb{w}\nc\u{0}1:1:z\n");
        let paths: Vec<_> = parse_records(&out, true)
            .iter()
            .map(|h| h.path.to_string_lossy().into_owned())
            .collect();
        assert_eq!(paths, ["a", "b", "c"]);
        // Not the previous record's file: a path that merely contains the words.
        let out = format!("a\u{0}1:1:x\nb{w}\nc\u{0}1:1:z\n");
        let paths: Vec<_> = parse_records(&out, true)
            .iter()
            .map(|h| h.path.to_string_lossy().into_owned())
            .collect();
        assert_eq!(paths, ["a".to_string(), format!("b{w}\nc")]);
    }

    #[test]
    fn stat_mtime_past_systemtime_range_is_unknown_not_a_panic() {
        let m = parse_stat("w\tf\t1\t18446744073709551615\n").expect("a well-formed line parses");
        assert_eq!(m.mtime, None);
        assert_eq!(m.len, 1);
    }

    #[test]
    fn stat_script_follows_a_symlink_for_size_and_mtime() {
        let dir = tempfile::tempdir().unwrap();
        let d = dir.path();
        std::fs::write(d.join("t"), "hello world\n").unwrap();
        std::os::unix::fs::symlink("t", d.join("a-rather-long-link-name")).unwrap();
        std::os::unix::fs::symlink("gone", d.join("dangling")).unwrap();
        let run = |name: &str| {
            std::process::Command::new("sh")
                .args(["-c", STAT_SCRIPT, "sh"])
                .arg(d.join(name))
                .output()
                .unwrap()
        };
        let out = run("a-rather-long-link-name");
        let line = String::from_utf8(out.stdout).unwrap();
        let f: Vec<&str> = line.trim_end().split('\t').collect();
        assert_eq!((f[1], f[2]), ("f", "12"), "{line:?}");
        assert_eq!(run("dangling").status.code(), Some(1));
    }

    /// A write through a dangling link lands beside the link, not in the working directory: the
    /// script is run from a different cwd, which is where busybox's `readlink -f` would look.
    #[test]
    fn write_through_dangling_links_resolves_against_each_links_directory() {
        use std::io::Write;
        use std::os::unix::fs::symlink;
        let dir = tempfile::tempdir().unwrap();
        let d = dir.path();
        std::fs::create_dir_all(d.join("a/b")).unwrap();
        std::fs::create_dir(d.join("a/c")).unwrap();
        std::fs::create_dir(d.join("elsewhere")).unwrap();
        symlink("made", d.join("a/rel")).unwrap();
        symlink("b/m", d.join("a/l1")).unwrap();
        symlink("../l1", d.join("a/c/l2")).unwrap();
        symlink("../c/l2", d.join("a/b/l3")).unwrap();
        symlink("b/l3", d.join("a/l4")).unwrap();
        symlink(d.join("elsewhere/abs"), d.join("a/abs")).unwrap();
        let write = |link: &str| {
            let mut c = std::process::Command::new("sh")
                .args(["-c", WRITE_STDIN_SCRIPT, "sh"])
                .arg(d.join(link))
                .args(["sfx", "2"])
                .current_dir(d.join("elsewhere"))
                .stdin(std::process::Stdio::piped())
                .spawn()
                .unwrap();
            c.stdin.take().unwrap().write_all(b"hi").unwrap();
            assert!(c.wait().unwrap().success(), "{link}");
        };
        for (link, target) in [
            ("a/rel", "a/made"),
            ("a/l4", "a/b/m"),
            ("a/abs", "elsewhere/abs"),
        ] {
            write(link);
            assert_eq!(std::fs::read(d.join(target)).unwrap(), b"hi", "{link}");
            assert!(d.join(link).symlink_metadata().unwrap().is_symlink());
        }
        assert!(!d.join("elsewhere/made").exists());
    }

    #[test]
    fn search_exit_two_is_told_apart_by_stderr() {
        let root = "/work/proj";
        for bad in [
            "regex parse error:\n    (\n    ^\nerror: unclosed group",
            "grep: Unmatched ( or \\(",
            "grep: bad regex '(': Unmatched ( or \\(",
            "",
        ] {
            assert!(
                matches!(classify_search_failure(bad, root), SearchFailure::BadRegex),
                "{bad:?}"
            );
        }
        for missing in [
            "rg: /work/proj: IO error for operation on /work/proj: Not a directory (os error 20)",
            "grep: /work/proj: Not a directory",
            "rg: /work/proj: No such file or directory (os error 2)",
            "rg: /work/proj: IO error for operation on /work/proj: No such file or directory (os error 2)",
            "grep: /work/proj: No such file or directory",
            // ripgrep 13
            "/work/proj: No such file or directory (os error 2)",
            "/work/proj: Not a directory (os error 20)",
        ] {
            assert!(
                matches!(
                    classify_search_failure(missing, root),
                    SearchFailure::MissingRoot(_)
                ),
                "{missing:?}"
            );
        }
        let SearchFailure::Skipped(note) = classify_search_failure(
            "rg: /work/proj/a: Permission denied (os error 13)\nrg: /work/proj/b: Permission denied (os error 13)\n",
            root,
        ) else {
            panic!("per-file errors must keep the matches");
        };
        assert!(note.starts_with("2 path(s)"), "{note}");
        assert!(matches!(
            classify_search_failure("grep: /work/proj/x: No such file or directory", root),
            SearchFailure::Skipped(_)
        ));
        assert!(matches!(
            classify_search_failure("/work/proj/x: No such file or directory (os error 2)", root),
            SearchFailure::Skipped(_)
        ));
    }

    #[test]
    fn a_path_with_a_newline_does_not_hide_the_os_error() {
        let root = "/work/no\nwhere";
        for missing in [
            "rg: /work/no\nwhere: No such file or directory (os error 2)\n",
            "rg: /work/no\nwhere: IO error for operation on /work/no\nwhere: No such file or directory (os error 2)\n",
            "grep: /work/no\nwhere: No such file or directory\n",
        ] {
            assert!(
                matches!(
                    classify_search_failure(missing, root),
                    SearchFailure::MissingRoot(_)
                ),
                "{missing:?}"
            );
        }
        let SearchFailure::Skipped(note) = classify_search_failure(
            "rg: /work/proj/a\nb: Permission denied (os error 13)\nrg: /work/proj/c: Permission denied (os error 13)\n",
            "/work/proj",
        ) else {
            panic!("per-file errors must keep the matches");
        };
        assert!(note.starts_with("2 path(s)"), "{note}");
        // The detail of a failed command is cut at the OS error, not at the first newline.
        assert_eq!(
            first_line_or("cat: a\nb: No such file or directory\n", "x"),
            "cat: a\nb: No such file or directory"
        );
        assert_eq!(first_line_or("one\ntwo\n", "x"), "one");
        assert_eq!(first_line_or("  \n", "x"), "x");
    }

    /// This host's `sh`, with a prelude run before every script. A `PATH` shim, not a shell function,
    /// because the read script `exec`s `dd`, which skips functions.
    struct Prelude(String);

    #[async_trait]
    impl CommandRunner for Prelude {
        async fn run(
            &self,
            program: &str,
            args: &[String],
            cwd: Option<&str>,
            timeout: Duration,
        ) -> std::io::Result<ExecResult> {
            let mut args = args.to_vec();
            if let ("sh", Some(script)) = (program, args.get_mut(1)) {
                *script = format!("{}\n{script}", self.0);
            }
            crate::testing::Host.run(program, &args, cwd, timeout).await
        }

        async fn run_with_stdin(
            &self,
            program: &str,
            args: &[String],
            cwd: Option<&str>,
            timeout: Duration,
            stdin: &[u8],
        ) -> std::io::Result<ExecResult> {
            crate::testing::Host
                .run_with_stdin(program, args, cwd, timeout, stdin)
                .await
        }

        async fn run_streaming(
            &self,
            _: &str,
            _: &[String],
            _: Option<&str>,
            _: std::time::Duration,
            _: crate::exec::ChunkSink<'_>,
        ) -> std::io::Result<crate::exec::ExecResult> {
            unreachable!("a test double that only runs to completion")
        }

        async fn run_streaming_tracked(
            &self,
            _: &str,
            _: &[String],
            _: Option<&str>,
            _: &crate::exec::JobHooks<'_>,
        ) -> std::io::Result<crate::exec::ExecResult> {
            unreachable!("a test double that only runs to completion")
        }

        async fn run_attached(
            &self,
            _: &str,
            _: &[String],
            _: Option<&str>,
            _: crate::exec::ChunkSink<'_>,
            _: crate::exec::ChunkSink<'_>,
        ) -> std::io::Result<crate::exec::ExecResult> {
            unreachable!("a test double that only runs to completion")
        }
    }

    /// A directory whose `dd`/`base64` reject the flags, as a busybox without them does, and the
    /// prelude that puts it first on `PATH`.
    fn shim(dir: &Path, tool: &str) -> Prelude {
        use std::os::unix::fs::PermissionsExt;
        let bin = dir.join("shim");
        std::fs::create_dir_all(&bin).unwrap();
        let f = bin.join(tool);
        std::fs::write(
            &f,
            format!("#!/bin/sh\necho '{tool}: unrecognized option' >&2\nexit 1\n"),
        )
        .unwrap();
        std::fs::set_permissions(&f, std::fs::Permissions::from_mode(0o755)).unwrap();
        Prelude(format!("PATH={}:$PATH", bin.display()))
    }

    #[tokio::test]
    async fn a_target_whose_dd_lacks_the_flags_never_reads_an_existing_file_as_empty() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("precious.txt");
        std::fs::write(&path, "keep me\n").unwrap();
        let fs = ShellFs::connect(Arc::new(shim(dir.path(), "dd")))
            .await
            .unwrap();
        assert!(fs.capabilities().await.unwrap().no_read_window);
        let err = fs.read_bytes(&path, 0, 1024).await.unwrap_err();
        assert!(err.to_string().contains("cannot be read"), "{err}");
        // A target with the flags reads it, and the probe agrees.
        let fs = ShellFs::connect(Arc::new(Prelude(":".into())))
            .await
            .unwrap();
        assert!(!fs.capabilities().await.unwrap().no_read_window);
        assert_eq!(fs.read_bytes(&path, 0, 1024).await.unwrap(), b"keep me\n");
    }

    #[tokio::test]
    async fn a_target_whose_base64_lacks_dash_w_is_probed_as_unable_to_read() {
        let dir = tempfile::tempdir().unwrap();
        let caps = Capabilities::probe(&shim(dir.path(), "base64"))
            .await
            .unwrap();
        assert!(caps.no_read_window);
    }

    #[tokio::test]
    async fn busybox_find_usage_and_exit_one_is_probed_as_no_printf() {
        // Busybox prints its usage and exits 1 for an unknown `-printf`: only the exact `c` proves it.
        let dir = tempfile::tempdir().unwrap();
        let caps = Capabilities::probe(&shim(dir.path(), "find"))
            .await
            .unwrap();
        assert!(!caps.find_printf);
        let caps = Capabilities::probe(&Prelude(":".into())).await.unwrap();
        assert!(caps.find_printf);
    }

    /// A runner whose every request fails, as a wrong bearer's does.
    struct Refused;

    #[async_trait::async_trait]
    impl CommandRunner for Refused {
        async fn run(
            &self,
            _: &str,
            _: &[String],
            _: Option<&str>,
            _: Duration,
        ) -> std::io::Result<ExecResult> {
            Err(std::io::Error::other(
                "exec endpoint http://x returned 401: unauthorized",
            ))
        }

        async fn run_streaming(
            &self,
            _: &str,
            _: &[String],
            _: Option<&str>,
            _: std::time::Duration,
            _: crate::exec::ChunkSink<'_>,
        ) -> std::io::Result<crate::exec::ExecResult> {
            unreachable!("a test double that only runs to completion")
        }

        async fn run_streaming_tracked(
            &self,
            _: &str,
            _: &[String],
            _: Option<&str>,
            _: &crate::exec::JobHooks<'_>,
        ) -> std::io::Result<crate::exec::ExecResult> {
            unreachable!("a test double that only runs to completion")
        }

        async fn run_attached(
            &self,
            _: &str,
            _: &[String],
            _: Option<&str>,
            _: crate::exec::ChunkSink<'_>,
            _: crate::exec::ChunkSink<'_>,
        ) -> std::io::Result<crate::exec::ExecResult> {
            unreachable!("a test double that only runs to completion")
        }
    }

    /// A runner whose every answer exceeds the response cap.
    struct TooBig;

    #[async_trait::async_trait]
    impl CommandRunner for TooBig {
        async fn run(
            &self,
            _: &str,
            _: &[String],
            _: Option<&str>,
            _: Duration,
        ) -> std::io::Result<ExecResult> {
            Err(std::io::Error::new(
                std::io::ErrorKind::FileTooLarge,
                "the response exceeded the 9-byte cap",
            ))
        }

        async fn run_streaming(
            &self,
            _: &str,
            _: &[String],
            _: Option<&str>,
            _: std::time::Duration,
            _: crate::exec::ChunkSink<'_>,
        ) -> std::io::Result<crate::exec::ExecResult> {
            unreachable!("a test double that only runs to completion")
        }

        async fn run_streaming_tracked(
            &self,
            _: &str,
            _: &[String],
            _: Option<&str>,
            _: &crate::exec::JobHooks<'_>,
        ) -> std::io::Result<crate::exec::ExecResult> {
            unreachable!("a test double that only runs to completion")
        }

        async fn run_attached(
            &self,
            _: &str,
            _: &[String],
            _: Option<&str>,
            _: crate::exec::ChunkSink<'_>,
            _: crate::exec::ChunkSink<'_>,
        ) -> std::io::Result<crate::exec::ExecResult> {
            unreachable!("a test double that only runs to completion")
        }
    }

    /// A runner that returns one fixed result, for `stat`'s status mapping.
    struct Canned(ExecResult);

    #[async_trait::async_trait]
    impl CommandRunner for Canned {
        async fn run(
            &self,
            _: &str,
            _: &[String],
            _: Option<&str>,
            _: Duration,
        ) -> std::io::Result<ExecResult> {
            Ok(self.0.clone())
        }

        async fn run_streaming(
            &self,
            _: &str,
            _: &[String],
            _: Option<&str>,
            _: std::time::Duration,
            _: crate::exec::ChunkSink<'_>,
        ) -> std::io::Result<crate::exec::ExecResult> {
            unreachable!("a test double that only runs to completion")
        }

        async fn run_streaming_tracked(
            &self,
            _: &str,
            _: &[String],
            _: Option<&str>,
            _: &crate::exec::JobHooks<'_>,
        ) -> std::io::Result<crate::exec::ExecResult> {
            unreachable!("a test double that only runs to completion")
        }

        async fn run_attached(
            &self,
            _: &str,
            _: &[String],
            _: Option<&str>,
            _: crate::exec::ChunkSink<'_>,
            _: crate::exec::ChunkSink<'_>,
        ) -> std::io::Result<crate::exec::ExecResult> {
            unreachable!("a test double that only runs to completion")
        }
    }

    #[tokio::test]
    async fn a_failed_stat_is_an_error_and_a_missing_path_is_absence() {
        let missing = ShellFs::connect(Arc::new(Canned(ExecResult {
            code: Some(1),
            ..ExecResult::default()
        })))
        .await
        .unwrap();
        assert!(missing.stat(Path::new("/no/such")).await.unwrap().is_none());

        let timed_out = ShellFs::connect(Arc::new(Canned(ExecResult {
            timed_out: true,
            ..ExecResult::default()
        })))
        .await
        .unwrap();
        let err = timed_out.stat(Path::new("/x")).await.unwrap_err();
        assert!(err.to_string().contains("timeout"), "{err}");

        let other = ShellFs::connect(Arc::new(Canned(ExecResult {
            code: Some(2),
            stderr: b"boom".to_vec(),
            ..ExecResult::default()
        })))
        .await
        .unwrap();
        let err = other.stat(Path::new("/x")).await.unwrap_err();
        assert!(err.to_string().contains("exited 2"), "{err}");
        assert!(err.to_string().contains("boom"), "{err}");

        let killed = ShellFs::connect(Arc::new(Canned(ExecResult::default())))
            .await
            .unwrap();
        let err = killed.stat(Path::new("/x")).await.unwrap_err();
        assert!(err.to_string().contains("command failed"), "{err}");
    }

    #[tokio::test]
    async fn a_probe_that_ran_but_answered_too_much_reads_as_absent() {
        let fs = ShellFs::connect(Arc::new(TooBig)).await.unwrap();
        assert!(!fs.capabilities().await.unwrap().rg);
    }

    #[tokio::test]
    async fn an_interrupted_probe_never_caches_partial_output() {
        for timed_out in [true, false] {
            let fs = ShellFs::connect(Arc::new(Canned(ExecResult {
                timed_out,
                stdout: b"rg\n".to_vec(),
                ..ExecResult::default()
            })))
            .await
            .unwrap();
            let err = fs.capabilities().await.unwrap_err();
            assert_eq!(err.kind() == std::io::ErrorKind::TimedOut, timed_out);
            assert!(fs.caps.get().is_none());
        }
    }

    #[tokio::test]
    async fn a_probe_whose_request_failed_is_an_error_instead_of_reading_as_absent() {
        let fs = ShellFs::connect(Arc::new(Refused)).await.unwrap();
        let err = fs.capabilities().await.unwrap_err();
        assert!(err.to_string().contains("returned 401"), "got: {err}");
        // Nothing is cached: the next operation asks again.
        assert!(fs.capabilities().await.is_err());
    }

    #[tokio::test]
    async fn a_write_onto_a_directory_fails_and_leaves_nothing_behind() {
        let dir = tempfile::tempdir().unwrap();
        let d = dir.path().join("d");
        std::fs::create_dir(&d).unwrap();
        let fs = ShellFs::connect(Arc::new(Prelude(":".into())))
            .await
            .unwrap();
        let err = fs.write_bytes(&d, b"x".to_vec()).await.unwrap_err();
        assert!(err.to_string().contains("Is a directory"), "{err}");
        let err = fs
            .write_if_unchanged(&d, b"x".to_vec(), fs.stat(&d).await.unwrap().unwrap().mtime)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("Is a directory"), "{err}");
        assert_eq!(std::fs::read_dir(&d).unwrap().count(), 0);
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
    }

    #[test]
    fn parses_a_match_record() {
        let hits = parse_records("src/a.rs\u{0}12:let x = 1;\n", false);
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].path.to_string_lossy(), "src/a.rs");
        assert_eq!(hits[0].line, 12);
        assert_eq!(hits[0].text, "let x = 1;");
        assert!(hits[0].is_match);
    }

    #[test]
    fn distinguishes_context_lines_from_matches() {
        let hits = parse_records(
            "a.rs\u{0}1-before\na.rs\u{0}2:hit\na.rs\u{0}3-after\n",
            false,
        );
        let flags: Vec<bool> = hits.iter().map(|h| h.is_match).collect();
        assert_eq!(flags, vec![false, true, false]);
    }

    #[test]
    fn a_path_starting_with_dashes_and_a_newline_is_not_a_group_separator() {
        // The engines are run without a group separator, so `--` + newline can only be a path.
        let hits = parse_records("--\nb\u{0}2-y\n--\r\nc\u{0}3:z\r\n", false);
        let got: Vec<_> = hits
            .iter()
            .map(|h| (h.path.to_string_lossy().into_owned(), h.line))
            .collect();
        assert_eq!(got, [("--\nb".into(), 2), ("--\r\nc".into(), 3)]);
    }

    #[test]
    fn engines_are_told_not_to_print_group_separators() {
        let q = query("x", PathBuf::from("."), 10);
        assert!(
            rg_args(&q, true)
                .iter()
                .any(|a| a == "--no-context-separator")
        );
        assert!(
            posix_grep_args(&q, true)
                .iter()
                .any(|a| a == "--no-group-separator")
        );
        assert!(
            !posix_grep_args(&q, false)
                .iter()
                .any(|a| a == "--no-group-separator")
        );
    }

    #[test]
    fn files_named_like_a_separator_are_not_skipped() {
        let hits = parse_records("--\u{0}1:x\n--\r\u{0}2:y\n--\u{0}3:--\n", false);
        let got: Vec<_> = hits
            .iter()
            .map(|h| (h.path.to_string_lossy().into_owned(), h.line))
            .collect();
        assert_eq!(
            got,
            [("--".into(), 1), ("--\r".into(), 2), ("--".into(), 3)]
        );
        assert_eq!(hits[2].text, "--");
    }

    #[test]
    fn a_newline_inside_a_filename_does_not_shred_the_record() {
        // The reason this parser scans for NUL rather than splitting on newlines. A path containing a
        // newline is legal on every Unix filesystem, and line-splitting would attribute "9:two" to a
        // path of "line2" that never existed.
        let hits = parse_records("we\nird.rs\u{0}9:two\n", false);
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].path.to_string_lossy(), "we\nird.rs");
        assert_eq!(hits[0].line, 9);
        assert_eq!(hits[0].text, "two");
    }

    #[test]
    fn a_colon_in_the_path_is_not_mistaken_for_the_separator() {
        // The NUL, not the first colon, ends the path — otherwise `odd:name.rs` would parse as a path
        // of "odd" with an unparseable line number.
        let hits = parse_records("odd:name.rs\u{0}3:body\n", false);
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].path.to_string_lossy(), "odd:name.rs");
        assert_eq!(hits[0].text, "body");
    }

    #[test]
    fn strips_carriage_returns_the_same_way_the_local_backend_does() {
        let hits = parse_records("a.rs\u{0}1:crlf line\r\n", false);
        assert_eq!(hits[0].text, "crlf line");
    }

    #[test]
    fn rg_args_put_the_pattern_behind_dash_e_and_the_path_behind_dash_dash() {
        // A pattern or path starting with `-` must never be read as a flag.
        let q = query("-v", PathBuf::from("-weird-dir"), 100);
        let args = rg_args(&q, false);
        let e = args.iter().position(|a| a == "-e").unwrap();
        assert_eq!(args[e + 1], "-v");
        let dd = args.iter().position(|a| a == "--").unwrap();
        assert_eq!(args[dd + 1], "-weird-dir");
    }

    #[test]
    fn a_negated_glob_is_not_an_rg_glob() {
        // `--glob '!G'` also prunes a directory whose name matches; the hits are filtered instead.
        let mut q = query("x", PathBuf::from("."), 100);
        q.glob = Some(("*.test.rs".into(), true));
        let args = rg_args(&q, false);
        assert!(!args.iter().any(|a| a.contains("test.rs")), "{args:?}");
        assert_eq!(
            args.iter().filter(|a| *a == "--glob").count(),
            1,
            "only !.git"
        );
    }

    #[test]
    fn rg_skips_git_metadata_with_a_glob_that_outranks_the_callers() {
        // Ripgrep gives the *last* matching glob precedence, so `!.git` must follow a caller's own.
        let mut q = query("x", PathBuf::from("."), 100);
        q.glob = Some(("*".into(), false));
        let args = rg_args(&q, false);
        let globs: Vec<_> = args
            .iter()
            .enumerate()
            .filter(|(_, a)| *a == "--glob")
            .map(|(i, _)| args[i + 1].as_str())
            .collect();
        assert_eq!(globs, ["*", "!.git"]);
    }

    #[test]
    fn gnu_grep_excludes_git_unless_the_root_is_git_itself() {
        let q = query("x", PathBuf::from("/repo"), 100);
        assert!(
            posix_grep_args(&q, true)
                .iter()
                .any(|a| a == "--exclude-dir=.git")
        );
        // GNU `--exclude-dir` would skip the command-line directory itself.
        let q = query("x", PathBuf::from("/repo/.git"), 100);
        assert!(
            !posix_grep_args(&q, true)
                .iter()
                .any(|a| a.starts_with("--exclude-dir"))
        );
        // Busybox has no such flag; the host-side filter covers it.
        let q = query("x", PathBuf::from("/repo"), 100);
        assert!(
            !posix_grep_args(&q, false)
                .iter()
                .any(|a| a.starts_with("--exclude-dir"))
        );
    }

    #[test]
    fn a_negated_glob_becomes_an_exclude_for_posix_grep() {
        let mut q = query("x", PathBuf::from("."), 100);
        q.glob = Some(("*.test.rs".into(), true));
        assert!(
            posix_grep_args(&q, true)
                .iter()
                .any(|a| a == "--exclude=*.test.rs")
        );
        q.glob = Some(("*.rs".into(), false));
        assert!(
            posix_grep_args(&q, true)
                .iter()
                .any(|a| a == "--include=*.rs")
        );
    }

    #[test]
    fn end_anchors_tolerate_a_crlf_line_ending_for_posix_grep() {
        assert_eq!(crlf_tolerant_ere("end$"), "end\r?$");
        assert_eq!(crlf_tolerant_ere("(one$|two$)"), "(one\r?$|two\r?$)");
        assert_eq!(crlf_tolerant_ere("a$|b"), "a\r?$|b");
        // Literals stay literal: escaped, or inside a bracket expression (incl. `]` first, classes).
        assert_eq!(crlf_tolerant_ere("cost\\$"), "cost\\$");
        assert_eq!(crlf_tolerant_ere("[$]"), "[$]");
        assert_eq!(crlf_tolerant_ere("[]$]x$"), "[]$]x\r?$");
        assert_eq!(crlf_tolerant_ere("[[:space:]$]$"), "[[:space:]$]\r?$");
        // No anchor at all borrows.
        assert!(matches!(
            crlf_tolerant_ere("plain"),
            std::borrow::Cow::Borrowed(_)
        ));
        // A literal search is not rewritten, and rg gets `--crlf` instead.
        let mut q = query("end$", PathBuf::from("."), 10);
        assert!(posix_grep_args(&q, true).iter().any(|a| a == "end\r?$"));
        q.literal = true;
        assert!(posix_grep_args(&q, true).iter().any(|a| a == "end$"));
        assert!(rg_args(&q, false).iter().any(|a| a == "--crlf"));
    }

    #[test]
    fn literal_mode_uses_fixed_strings_and_never_pairs_f_with_e() {
        let mut q = query("a.b(c)", PathBuf::from("."), 100);
        q.literal = true;
        let args = posix_grep_args(&q, true);
        assert!(args.iter().any(|a| a == "-F"));
        assert!(
            !args.iter().any(|a| a == "-E"),
            "-F and -E are mutually exclusive: {args:?}"
        );
    }
}
