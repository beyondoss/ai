//! The file operations, run by whoever holds the identity files are touched as.
//!
//! Every operation is a synchronous function over `std::fs` that reads its request body from a [`Read`]
//! and answers through an [`Out`]: a head (status and headers, or an error), then body bytes. Without
//! `EXECD_RUN_AS` execd runs it on a blocking thread, with channels as the `Read` and the `Out`. With it,
//! execd runs it in the run-as helper (`runas.rs`, mode `fs`): a short-lived child of execd's own binary
//! that has switched to the target's uid, gid and supplementary groups before it reads the request, so
//! the kernel makes every permission decision as the target. The request arrives on its stdin as one JSON
//! line then, for a write, the body as `u32` big-endian length-prefixed frames ended by a zero-length
//! frame; the head is one JSON line on its stdout, then the body bytes. A write whose stdin ends before the
//! final frame is aborted: its temporary file is removed and nothing is committed.
//!
//! Decisions made here are the kernel's ([`crate::file_kernel`]) and the filesystem's; the HTTP side
//! (`files.rs`) only translates.

use std::cell::Cell;
use std::ffi::CString;
use std::fs::{File, Metadata, OpenOptions};
use std::io::{self, BufRead as _, Read, Seek, Write as _};
use std::os::unix::fs::{MetadataExt as _, OpenOptionsExt as _, PermissionsExt as _};
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use ignore::WalkBuilder;
use ignore::overrides::OverrideBuilder;
use nix::errno::Errno;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};

use crate::fault::{self, At, Who};
use crate::file_kernel::{Conditions, Verdict, decide, not_modified};

/// A chunk of a read or a copy.
const CHUNK: usize = 256 * 1024;
/// `fs.rs` `MAX_LINE`: the characters of a search hit's text.
const MAX_LINE: usize = 500;
const TRUNCATED: &str = "… [truncated]";
/// What is read of a file that states no size (`/proc`): its bytes are held to be counted and hashed, so a
/// file holding more is refused.
const UNSIZED_MAX: u64 = 16 * 1024 * 1024;

/// One operation. Paths are absolute; `shown` is the path as the request wrote it.
#[derive(Debug, Serialize, Deserialize)]
pub(crate) enum Req {
    Stat {
        path: PathBuf,
        shown: String,
        /// `false`: nothing is hashed and no ETag is answered.
        etag: bool,
    },
    Read {
        path: PathBuf,
        range: Option<String>,
        if_none_match: Vec<String>,
        if_range: Option<String>,
        etag: bool,
    },
    Write {
        path: PathBuf,
        shown: String,
        cond: Conditions,
    },
    Delete {
        path: PathBuf,
        recursive: bool,
    },
    List {
        path: PathBuf,
        glob: Option<String>,
        depth: Option<usize>,
        limit: usize,
        /// `false`: what the ignore files name is listed too, and `.git`.
        ignore: bool,
    },
    Search {
        path: PathBuf,
        shown: String,
        q: String,
        literal: bool,
        ignore_case: bool,
        glob: Option<String>,
        before: usize,
        after: usize,
        limit: usize,
        /// As [`Req::List`]'s.
        ignore: bool,
    },
}

/// Why an operation failed, as the HTTP side names it.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) enum FsErr {
    NotFound,
    IsDirectory,
    NotADirectory,
    PermissionDenied,
    DirectoryNotEmpty,
    PreconditionFailed,
    RangeNotSatisfiable {
        size: u64,
    },
    InvalidQuery(String),
    InvalidRequest(String),
    /// `ENOSPC` or `EDQUOT`: no room for the bytes or the directory entry.
    DiskFull,
    /// `EROFS`: nothing on that filesystem can be changed, whoever asks.
    ReadOnly,
    /// A replacement could not be given what the file it replaces has, so nothing was replaced.
    CannotKeep(String),
    Io(String),
}

/// The first thing an operation says.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) enum Head {
    Ok {
        status: u16,
        headers: Vec<(String, String)>,
    },
    Err(FsErr),
}

/// Where an operation's answer goes.
pub(crate) trait Out {
    /// The head, once; before any body.
    fn head(&mut self, head: &Head) -> io::Result<()>;
    /// Body bytes.
    fn body(&mut self, bytes: Vec<u8>) -> io::Result<()>;
    /// Whether the reader is still there. A long operation that answers only at its end asks between
    /// steps, so a client that left stops the work instead of letting it run to the end.
    fn alive(&self) -> bool {
        true
    }
}

enum Fail {
    Fs(FsErr),
    /// The answer could not be delivered: the reader is gone.
    Out(io::Error),
}

impl From<FsErr> for Fail {
    fn from(e: FsErr) -> Self {
        Fail::Fs(e)
    }
}

impl From<io::Error> for Fail {
    fn from(e: io::Error) -> Self {
        Fail::Fs(fs_err(&e))
    }
}

fn out_err(e: io::Error) -> Fail {
    Fail::Out(e)
}

type R<T = ()> = Result<T, Fail>;

/// An `io::Error` from the filesystem, in the vocabulary of the API.
pub(crate) fn fs_err(e: &io::Error) -> FsErr {
    match e.raw_os_error().map(Errno::from_raw) {
        Some(Errno::ENOENT) => FsErr::NotFound,
        Some(Errno::ENOTDIR) => FsErr::NotADirectory,
        Some(Errno::EISDIR) => FsErr::IsDirectory,
        Some(Errno::EACCES | Errno::EPERM) => FsErr::PermissionDenied,
        Some(Errno::EROFS) => FsErr::ReadOnly,
        Some(Errno::ENOTEMPTY | Errno::EEXIST) => FsErr::DirectoryNotEmpty,
        Some(Errno::ENOSPC | Errno::EDQUOT) => FsErr::DiskFull,
        Some(Errno::ENAMETOOLONG) => FsErr::InvalidRequest("a path name is too long".into()),
        Some(Errno::ELOOP) => FsErr::InvalidRequest("too many levels of symbolic links".into()),
        _ => FsErr::Io(crate::exec::strip_os_code(e)),
    }
}

/// Run one operation: its head and body go to `out`, a write's body comes from `body`. An `Err` means the
/// answer could not be delivered (the reader left); a refused or failed operation is an `Ok` that said so.
pub(crate) fn run(req: Req, body: &mut dyn Read, out: &mut dyn Out) -> io::Result<()> {
    let r = match req {
        Req::Stat { path, shown, etag } => stat(&path, &shown, etag, out),
        Req::Read {
            path,
            range,
            if_none_match,
            if_range,
            etag,
        } => {
            let cond = ReadCond {
                if_none_match: &if_none_match,
                if_range: if_range.as_deref(),
            };
            read(&path, range.as_deref(), cond, etag, out)
        }
        Req::Write { path, shown, cond } => write(&path, &shown, &cond, body, out),
        Req::Delete { path, recursive } => delete(&path, recursive, out),
        Req::List {
            path,
            glob,
            depth,
            limit,
            ignore,
        } => list(&path, glob.as_deref(), depth, limit, ignore, out),
        Req::Search {
            path,
            shown,
            q,
            literal,
            ignore_case,
            glob,
            before,
            after,
            limit,
            ignore,
        } => search(
            &path,
            &shown,
            &Search {
                q,
                literal,
                ignore_case,
                glob,
                before,
                after,
                limit,
                ignore,
            },
            out,
        ),
    };
    answer(r, out)
}

/// Say why an operation failed; `Err` when there is nobody to say it to.
fn answer(r: R, out: &mut dyn Out) -> io::Result<()> {
    match r {
        Ok(()) => Ok(()),
        Err(Fail::Fs(e)) => out.head(&Head::Err(e)),
        Err(Fail::Out(e)) => Err(e),
    }
}

// ---------------------------------------------------------------------------------------------
// The helper's side of the pipe
// ---------------------------------------------------------------------------------------------

/// A write's body as frames on a stream: ends at the zero-length frame; the stream ending first is an abort.
struct FrameReader<R: Read> {
    inner: R,
    left: usize,
    done: bool,
}

impl<R: Read> Read for FrameReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.done || buf.is_empty() {
            return Ok(0);
        }
        if self.left == 0 {
            let mut len = [0u8; 4];
            self.inner.read_exact(&mut len)?;
            self.left = u32::from_be_bytes(len) as usize;
            if self.left == 0 {
                self.done = true;
                return Ok(0);
            }
        }
        let n = self.left.min(buf.len());
        let got = self.inner.read(&mut buf[..n])?;
        if got == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        self.left -= got;
        Ok(got)
    }
}

/// The head as a line, the body as bytes, on stdout.
struct PipeOut(io::Stdout);

impl Out for PipeOut {
    fn head(&mut self, head: &Head) -> io::Result<()> {
        let mut line = serde_json::to_vec(head).map_err(io::Error::other)?;
        line.push(b'\n');
        let mut o = self.0.lock();
        o.write_all(&line)?;
        o.flush()
    }
    fn body(&mut self, bytes: Vec<u8>) -> io::Result<()> {
        self.0.lock().write_all(&bytes)
    }
}

/// The `fs` mode of the run-as helper, after the switch: serve the one request on stdin.
pub(crate) fn helper_run() -> ExitCode {
    let mut stdin = io::BufReader::new(io::stdin());
    let mut line = String::new();
    let req = match stdin.read_line(&mut line) {
        Ok(n) if n > 0 => serde_json::from_str::<Req>(&line),
        _ => {
            eprintln!("execd: file helper: no request");
            return ExitCode::from(2);
        }
    };
    let Ok(req) = req else {
        eprintln!("execd: file helper: bad request");
        return ExitCode::from(2);
    };
    let mut body = FrameReader {
        inner: stdin,
        left: 0,
        done: false,
    };
    match run(req, &mut body, &mut PipeOut(io::stdout())) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("execd: file helper: {e}");
            ExitCode::from(1)
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Answers
// ---------------------------------------------------------------------------------------------

fn reply_json(out: &mut dyn Out, status: u16, extra: Vec<(String, String)>, v: &Value) -> R {
    let bytes = serde_json::to_vec(v).map_err(io::Error::other)?;
    let mut headers = vec![
        ("content-type".to_owned(), "application/json".to_owned()),
        ("content-length".to_owned(), bytes.len().to_string()),
    ];
    headers.extend(extra);
    out.head(&Head::Ok { status, headers }).map_err(out_err)?;
    out.body(bytes).map_err(out_err)
}

fn kind_of(m: &Metadata) -> &'static str {
    if m.is_file() {
        "file"
    } else if m.is_dir() {
        "directory"
    } else {
        "other"
    }
}

/// RFC 3339 UTC with nine fractional digits.
pub(crate) fn rfc3339(secs: i64, nanos: i64) -> String {
    let (days, rem) = (secs.div_euclid(86_400), secs.rem_euclid(86_400));
    // Civil date from days since 1970-01-01 (Howard Hinnant's algorithm).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}.{nanos:09}Z",
        rem / 3600,
        rem % 3600 / 60,
        rem % 60
    )
}

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    bytes.iter().fold(String::new(), |mut s, b| {
        let _ = write!(s, "{b:02x}");
        s
    })
}

/// A strong ETag: the SHA-256 of the bytes joined to what identifies this incarnation of the file (device,
/// inode, size, mtime, ctime), truncated to 128 bits.
///
/// - It follows the bytes: a rewrite of the same size inside the same clock tick, with the mtime put back,
///   is a different file, which no combination of the times alone can tell.
/// - It follows the commit: a REST write puts a new inode in place, so a write of identical bytes is still a
///   new ETag, and an `If-Match` writer holding the old one is refused. Compare-and-set is then free of the ABA
///   case (the file was changed, then changed back).
fn make_etag(content: Option<&[u8]>, m: &Metadata) -> String {
    let mut h = Sha256::new();
    if let Some(c) = content {
        h.update(c);
    }
    for v in [
        m.dev(),
        m.ino(),
        m.size(),
        m.mtime() as u64,
        m.mtime_nsec() as u64,
        m.ctime() as u64,
        m.ctime_nsec() as u64,
    ] {
        h.update(v.to_be_bytes());
    }
    format!("\"{}\"", hex(&h.finalize()[..16]))
}

/// Open `path` for reading, waiting on nothing: a FIFO, or a link to one, opens at once (`O_NONBLOCK`) and a
/// read of it ends or fails instead of blocking.
fn open_nowait(path: &Path) -> io::Result<File> {
    OpenOptions::new()
        .read(true)
        .custom_flags(nix::libc::O_NONBLOCK | nix::libc::O_NOCTTY)
        .open(path)
}

/// [`open_nowait`], refusing anything that is not a regular file.
fn open_regular(path: &Path) -> io::Result<(File, Metadata)> {
    let f = open_nowait(path)?;
    let m = f.metadata()?;
    if !m.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "not a regular file",
        ));
    }
    Ok((f, m))
}

/// Read `f` to its end, a chunk at a time into `each`, for as long as `alive` says somebody wants it. More
/// than `max` bytes is `FileTooLarge`.
fn read_through(
    f: &mut File,
    max: u64,
    alive: &dyn Fn() -> bool,
    each: &mut dyn FnMut(&[u8]),
) -> io::Result<()> {
    let mut buf = vec![0u8; CHUNK];
    let mut total = 0u64;
    loop {
        if !alive() {
            return Err(io::ErrorKind::BrokenPipe.into());
        }
        let n = f.read(&mut buf)?;
        if n == 0 {
            return Ok(());
        }
        total += n as u64;
        if total > max {
            return Err(io::ErrorKind::FileTooLarge.into());
        }
        each(&buf[..n]);
    }
}

/// The most that is read of a file of the size `m` states.
fn read_bound(m: &Metadata) -> u64 {
    if m.len() == 0 { UNSIZED_MAX } else { u64::MAX }
}

/// The ETag of an open regular file: its bytes (from the start) and its metadata.
fn etag_of_open(f: &mut File, m: &Metadata, alive: &dyn Fn() -> bool) -> io::Result<String> {
    let mut h = Sha256::new();
    read_through(f, read_bound(m), alive, &mut |b| h.update(b))?;
    Ok(make_etag(Some(&h.finalize()), m))
}

/// The current ETag of what `path` resolves to. Stat needs no read right, so a file that cannot be read has
/// a tag from its metadata alone (a read of it is `403` anyway). `BrokenPipe`: nobody wants it any more.
fn etag_of_path(path: &Path, m: &Metadata, alive: &dyn Fn() -> bool) -> io::Result<String> {
    if m.is_file()
        && let Ok((mut f, open)) = open_regular(path)
    {
        match etag_of_open(&mut f, &open, alive) {
            Err(e) if e.kind() == io::ErrorKind::BrokenPipe && !alive() => return Err(e),
            Err(_) => {}
            tag => return tag,
        }
    }
    Ok(make_etag(None, m))
}

fn writable(path: &Path) -> bool {
    nix::unistd::access(path, nix::unistd::AccessFlags::W_OK).is_ok()
}

/// The stat object (DESIGN.md "Response shapes").
fn stat_object(
    shown: &str,
    req_path: &Path,
    m: &Metadata,
    etag: Option<&str>,
    may_write: bool,
) -> Value {
    let mut v = json!({
        "path": shown,
        "kind": kind_of(m),
        "size": m.len(),
        "mtime": rfc3339(m.mtime(), m.mtime_nsec()),
        "mode": format!("{:04o}", m.mode() & 0o7777),
        "writable": may_write,
    });
    if let Some(etag) = etag {
        v["etag"] = json!(etag);
    }
    if let Ok(link) = std::fs::read_link(req_path)
        && let Some(text) = link.to_str()
    {
        v["symlink"] = json!(text);
    }
    v
}

fn etag_header(tag: &str) -> (String, String) {
    ("etag".to_owned(), tag.to_owned())
}

// ---------------------------------------------------------------------------------------------
// stat, read
// ---------------------------------------------------------------------------------------------

fn stat(path: &Path, shown: &str, etag: bool, out: &mut dyn Out) -> R {
    let m = std::fs::metadata(path)?;
    let tag = etag
        .then(|| etag_of_path(path, &m, &|| out.alive()))
        .transpose()
        .map_err(out_err)?;
    let v = stat_object(shown, path, &m, tag.as_deref(), writable(path));
    let headers = tag.iter().map(|t| etag_header(t)).collect();
    reply_json(out, 200, headers, &v)
}

/// The bytes a `Range` header selects of `size`: `Ok(None)` when the header is not one this serves (answered
/// as the whole file, as RFC 9110 allows), `Err` when it selects nothing.
fn byte_range(header: Option<&str>, size: u64) -> Result<Option<(u64, u64)>, FsErr> {
    let Some(spec) = header.and_then(|h| h.trim().strip_prefix("bytes=")) else {
        return Ok(None);
    };
    if spec.contains(',') {
        return Ok(None);
    }
    let Some((a, b)) = spec.split_once('-') else {
        return Ok(None);
    };
    let unsatisfiable = FsErr::RangeNotSatisfiable { size };
    let (a, b) = (a.trim(), b.trim());
    if a.is_empty() {
        let Ok(n) = b.parse::<u64>() else {
            return Ok(None);
        };
        if n == 0 || size == 0 {
            return Err(unsatisfiable);
        }
        return Ok(Some((size.saturating_sub(n), size - 1)));
    }
    let Ok(start) = a.parse::<u64>() else {
        return Ok(None);
    };
    let end = if b.is_empty() {
        u64::MAX
    } else {
        match b.parse::<u64>() {
            Ok(e) if e >= start => e,
            _ => return Ok(None),
        }
    };
    if start >= size {
        return Err(unsatisfiable);
    }
    Ok(Some((start, end.min(size - 1))))
}

/// The conditions a read was sent with.
#[derive(Clone, Copy)]
pub(crate) struct ReadCond<'a> {
    pub(crate) if_none_match: &'a [String],
    pub(crate) if_range: Option<&'a str>,
}

fn read(path: &Path, range: Option<&str>, cond: ReadCond<'_>, etag: bool, out: &mut dyn Out) -> R {
    let (head, mut download) = open_read(path, range, cond, etag, &|| out.alive())?;
    out.head(&head).map_err(out_err)?;
    while let Some(chunk) = download.next().map_err(out_err)? {
        out.body(chunk).map_err(out_err)?;
    }
    Ok(())
}

/// What is left to send of a read, a piece at a time, for a caller that holds no thread between pieces.
pub(crate) struct Download {
    src: Box<dyn Read + Send>,
    left: u64,
}

impl Download {
    fn nothing() -> Self {
        Self {
            src: Box::new(io::empty()),
            left: 0,
        }
    }

    /// The next piece, `None` after the last.
    pub(crate) fn next(&mut self) -> io::Result<Option<Vec<u8>>> {
        if self.left == 0 {
            return Ok(None);
        }
        let want = self.left.min(CHUNK as u64);
        let mut chunk = Vec::with_capacity(want as usize);
        let n = (&mut self.src).take(want).read_to_end(&mut chunk)?;
        if n == 0 {
            // The file shrank under us: the declared length cannot be met. Fail loud, the reader sees a short body.
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        self.left -= n as u64;
        Ok(Some(chunk))
    }
}

/// The head of a read and what follows it. A refusal is its own head, with nothing to follow.
pub(crate) fn begin_read(
    path: &Path,
    range: Option<&str>,
    cond: ReadCond<'_>,
    etag: bool,
    out: &dyn Out,
) -> (Head, Download) {
    match open_read(path, range, cond, etag, &|| out.alive()) {
        Ok(r) => r,
        Err(Fail::Fs(e)) => (Head::Err(e), Download::nothing()),
        // The client left while the file was hashed: there is nobody to tell.
        Err(Fail::Out(e)) => (Head::Err(fs_err(&e)), Download::nothing()),
    }
}

fn open_read(
    path: &Path,
    range: Option<&str>,
    cond: ReadCond<'_>,
    etag: bool,
    alive: &dyn Fn() -> bool,
) -> R<(Head, Download)> {
    let m = std::fs::metadata(path)?;
    if m.is_dir() {
        return Err(FsErr::IsDirectory.into());
    }
    if !m.is_file() {
        return Err(not_regular().into());
    }
    let (mut f, m) = open_regular(path)?;
    if m.len() > 0 {
        let tag = etag.then(|| etag_of_open(&mut f, &m, alive)).transpose()?;
        return select(f, m.len(), tag.as_deref(), range, cond);
    }
    // No stated size is not no bytes (`/proc`): what there is, is read once, and it is what is counted,
    // tagged and sent.
    let mut data = Vec::new();
    read_through(&mut f, UNSIZED_MAX, alive, &mut |b| {
        data.extend_from_slice(b);
    })
    .map_err(|e| {
        if e.kind() == io::ErrorKind::FileTooLarge {
            Fail::Fs(FsErr::InvalidRequest(format!(
                "the file states no size and holds more than {UNSIZED_MAX} bytes"
            )))
        } else {
            e.into()
        }
    })?;
    let tag = etag.then(|| make_etag(Some(&Sha256::digest(&data)), &m));
    let size = data.len() as u64;
    select(io::Cursor::new(data), size, tag.as_deref(), range, cond)
}

fn not_regular() -> FsErr {
    FsErr::InvalidRequest("not a regular file".into())
}

/// What a read of the `size` bytes of `f` answers.
fn select(
    mut f: impl Read + Seek + Send + 'static,
    size: u64,
    tag: Option<&str>,
    range: Option<&str>,
    cond: ReadCond<'_>,
) -> R<(Head, Download)> {
    // No tag means no condition was sent (`files.rs` refuses the two together).
    if let Some(tag) = tag
        && not_modified(tag, cond.if_none_match)
    {
        let head = Head::Ok {
            status: 304,
            headers: vec![etag_header(tag)],
        };
        return Ok((head, Download::nothing()));
    }
    // RFC 9110 13.1.5: the range is served only while `If-Range` names these very bytes, compared strongly
    // (a weak tag or a date never does). Else there is no range: the whole file, `200`.
    let range = range.filter(|_| cond.if_range.is_none_or(|t| tag == Some(t.trim())));
    let (status, start, len, content_range) = match byte_range(range, size)? {
        Some((s, e)) => (206, s, e - s + 1, Some(format!("bytes {s}-{e}/{size}"))),
        None => (200, 0, size, None),
    };
    let mut headers = vec![
        (
            "content-type".to_owned(),
            "application/octet-stream".to_owned(),
        ),
        ("accept-ranges".to_owned(), "bytes".to_owned()),
        ("content-length".to_owned(), len.to_string()),
    ];
    headers.extend(tag.map(etag_header));
    if let Some(cr) = content_range {
        headers.push(("content-range".to_owned(), cr));
    }
    f.seek(io::SeekFrom::Start(start))?;
    let download = Download {
        src: Box::new(f),
        left: len,
    };
    Ok((Head::Ok { status, headers }, download))
}

// ---------------------------------------------------------------------------------------------
// write
// ---------------------------------------------------------------------------------------------

/// Follow the last component's symlinks (at most 40 hops): the path a write lands on, and what is there.
fn resolve_leaf(path: &Path) -> Result<(PathBuf, Option<Metadata>), FsErr> {
    let mut p = path.to_path_buf();
    for _ in 0..40 {
        match std::fs::symlink_metadata(&p) {
            Ok(m) if m.file_type().is_symlink() => {
                let link = std::fs::read_link(&p).map_err(|e| fs_err(&e))?;
                p = p.parent().unwrap_or(Path::new("/")).join(link);
            }
            Ok(m) => return Ok((p, Some(m))),
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok((p, None)),
            Err(e) => return Err(fs_err(&e)),
        }
    }
    Err(FsErr::InvalidRequest(
        "too many levels of symbolic links".into(),
    ))
}

/// `create_dir_all`, with a component that is a file named for what it is. A failure removes the directories
/// this call made (and only those), so a refused write leaves no parent behind.
fn make_parents(dir: &Path) -> Result<(), FsErr> {
    // The missing components, nearest the root first.
    let mut missing: Vec<&Path> = dir
        .ancestors()
        .take_while(|a| {
            std::fs::symlink_metadata(a).is_err_and(|e| e.kind() == io::ErrorKind::NotFound)
        })
        .collect();
    missing.reverse();
    let mut made: Vec<&Path> = Vec::new();
    for d in missing {
        match fault::io(At::FilesMkdir, Who::Path(d), || std::fs::create_dir(d)) {
            Ok(()) => made.push(d),
            // Another writer made it first: it is theirs.
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists && d.is_dir() => {}
            Err(e) => {
                for d in made.iter().rev() {
                    if let Some(re) = rollback_dir(d) {
                        crate::log_error!(
                            "write: could not remove the parent {} made for a refused write: {}",
                            d.display(),
                            crate::exec::strip_os_code(&re)
                        );
                    }
                }
                return Err(if e.kind() == io::ErrorKind::AlreadyExists {
                    FsErr::NotADirectory
                } else {
                    fs_err(&e)
                });
            }
        }
    }
    // Every missing component exists; if `dir` or a parent is a file, say so.
    match std::fs::metadata(dir) {
        Ok(m) if m.is_dir() => Ok(()),
        Ok(_) => Err(FsErr::NotADirectory),
        Err(e) => Err(fs_err(&e)),
    }
}

/// Remove a directory `make_parents` made, for a refused write. Gone (`ENOENT`) and in use (`ENOTEMPTY`: a
/// concurrent writer adopted it and has put something in it) are benign: the directory is not ours to remove any
/// more. Any other refusal is returned for the caller to make visible; the write's own error still wins.
fn rollback_dir(d: &Path) -> Option<io::Error> {
    match fault::io(At::FilesRmdir, Who::Path(d), || std::fs::remove_dir(d)) {
        Ok(()) => None,
        Err(e)
            if matches!(
                e.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::DirectoryNotEmpty
            ) =>
        {
            None
        }
        Err(e) => Some(e),
    }
}

/// Attempts to open the temporary file while parents are made and removed under us.
const OPEN_ATTEMPTS: usize = 8;

/// Create the temporary file, making the missing parents first when there are none. A writer that adopted a
/// directory another writer made can have it rolled back (removed while still empty) before its own file is
/// in it. The rollback is not made to wait for adopters: the adopter makes the parents again and retries. After
/// `OPEN_ATTEMPTS` the loss is reported, not retried forever.
fn open_tmp(
    tmp_path: &Path,
    mut make: impl FnMut() -> Result<(), FsErr>,
) -> Result<std::fs::File, Fail> {
    let open = || {
        fault::io(At::FilesCreate, Who::Path(tmp_path), || {
            OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o666)
                .open(tmp_path)
        })
    };
    for _ in 1..OPEN_ATTEMPTS {
        match open() {
            Err(e) if e.kind() == io::ErrorKind::NotFound => make()?,
            r => return Ok(r?),
        }
    }
    Ok(open()?)
}

/// A temporary file that is removed unless it was committed.
struct Temp {
    path: PathBuf,
    armed: bool,
}

impl Drop for Temp {
    fn drop(&mut self) {
        if self.armed
            && let Err(e) = fault::io(At::FilesUnlink, Who::Path(&self.path), || {
                std::fs::remove_file(&self.path)
            })
            && e.kind() != std::io::ErrorKind::NotFound
        {
            crate::log_warn!(
                "a temporary file is left behind path={}: {e}",
                self.path.display()
            );
        }
    }
}

fn unique_suffix() -> u64 {
    getrandom::u64().unwrap_or_else(|_| u64::from(std::process::id()))
}

/// Atomic against readers, other REST writers and an execd that dies mid-write (rename). Not synced to the
/// device: like the route this replaces (Beyond's `PUT /files`), a power loss on the host may lose a write that
/// was answered. An `fsync` per write costs milliseconds (p50 8 ms, p95 0.7 s on the homelab disk, DESIGN.md).
fn write(path: &Path, shown: &str, cond: &Conditions, body: &mut dyn Read, out: &mut dyn Out) -> R {
    let mut staged = Staged::begin(path, cond)?;
    let mut buf = vec![0u8; CHUNK];
    loop {
        let n = body.read(&mut buf)?;
        if n == 0 {
            break;
        }
        staged.push(&buf[..n])?;
    }
    staged.commit(path, shown, cond, out)
}

/// A write in progress: the temporary file beside its target, removed unless [`commit`](Self::commit)ted.
struct Staged {
    target: PathBuf,
    file: File,
    temp: Temp,
    hash: Sha256,
}

/// The file's ETag for a condition, `None` for no file.
fn tag_for(target: &Path, m: Option<&Metadata>, cond: &Conditions) -> io::Result<Option<String>> {
    m.map(|m| {
        if cond.needs_etag() {
            // Never abandoned: a write whose body arrived whole is finished though its client has gone.
            etag_of_path(target, m, &|| true)
        } else {
            // Only existence can matter: every condition is `*` or absent.
            Ok(String::new())
        }
    })
    .transpose()
}

/// Only a regular file is replaced.
fn replaceable(m: Option<&Metadata>) -> Result<(), FsErr> {
    match m {
        Some(m) if m.is_dir() => Err(FsErr::IsDirectory),
        Some(m) if !m.is_file() => Err(not_regular()),
        _ => Ok(()),
    }
}

impl Staged {
    fn begin(path: &Path, cond: &Conditions) -> R<Self> {
        let (target, existing) = resolve_leaf(path)?;
        replaceable(existing.as_ref())?;
        // Refuse before making anything, so a refused write leaves no parent directory behind.
        if decide(tag_for(&target, existing.as_ref(), cond)?.as_deref(), cond) == Verdict::Refuse {
            return Err(FsErr::PreconditionFailed.into());
        }
        if existing.is_some()
            && let Err(e) = nix::unistd::access(&target, nix::unistd::AccessFlags::W_OK)
        {
            // The kernel answers for the file's owner and mode before it looks at the mount. On a read-only one no
            // change of either would help, so that is what is said.
            let on = nix::sys::statvfs::statvfs(&target).map(|s| s.flags());
            let read_only = on.is_ok_and(|f| f.contains(nix::sys::statvfs::FsFlags::ST_RDONLY));
            return Err(if read_only {
                FsErr::ReadOnly.into()
            } else {
                fs_err(&e.into()).into()
            });
        }
        let parent = target.parent().unwrap_or(Path::new("/"));
        // A valid target can already use every byte of NAME_MAX. Keep the
        // temporary sibling independent of its name and distinct even on a collision.
        let mut tmp_path = parent.join(format!(".execd-{:016x}.tmp", unique_suffix()));
        if tmp_path == target {
            tmp_path.set_extension("temp");
        }
        let file = open_tmp(&tmp_path, || make_parents(parent))?;
        Ok(Self {
            target,
            file,
            temp: Temp {
                path: tmp_path,
                armed: true,
            },
            hash: Sha256::new(),
        })
    }

    fn push(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.hash.update(bytes);
        fault::write_all(At::FilesWrite, Who::Path(&self.target), bytes, |b| {
            self.file.write_all(b)
        })
    }

    fn commit(mut self, path: &Path, shown: &str, cond: &Conditions, out: &mut dyn Out) -> R {
        // The authoritative decision, at the last moment before the file becomes visible.
        let now = match std::fs::metadata(&self.target) {
            Ok(m) => Some(m),
            Err(e) if e.kind() == io::ErrorKind::NotFound => None,
            Err(e) => return Err(Fail::Fs(fs_err(&e))),
        };
        replaceable(now.as_ref())?;
        if decide(tag_for(&self.target, now.as_ref(), cond)?.as_deref(), cond) == Verdict::Refuse {
            return Err(FsErr::PreconditionFailed.into());
        }
        if let Some(old) = &now {
            keep(&self.file, &self.target, old)?;
        }
        fault::io(At::FilesRename, Who::Path(&self.target), || {
            std::fs::rename(&self.temp.path, &self.target)
        })?;
        self.temp.armed = false;
        // After the rename: its ctime is the one a later read will see.
        let m = self.file.metadata()?;
        let tag = make_etag(Some(&self.hash.finalize()), &m);
        let v = stat_object(shown, path, &m, Some(&tag), true);
        let status = if now.is_some() { 200 } else { 201 };
        reply_json(out, status, vec![etag_header(&tag)], &v)
    }
}

/// A write fed in pieces, for a caller that must hold no thread while it waits for the next one.
pub(crate) struct Upload {
    path: PathBuf,
    shown: String,
    cond: Conditions,
    staged: Option<Staged>,
}

impl Upload {
    pub(crate) fn new(path: PathBuf, shown: String, cond: Conditions) -> Self {
        Self {
            path,
            shown,
            cond,
            staged: None,
        }
    }

    /// Write `chunks`, and with `last` commit. `Some`: it wants more. `None`: it has answered, and nothing
    /// of a refused or failed write is left. `Err` as [`run`]'s.
    pub(crate) fn step<B: AsRef<[u8]>>(
        mut self,
        chunks: &[B],
        last: bool,
        out: &mut dyn Out,
    ) -> io::Result<Option<Self>> {
        let done = (|| -> R<Option<Staged>> {
            let mut staged = match self.staged.take() {
                Some(s) => s,
                None => Staged::begin(&self.path, &self.cond)?,
            };
            for c in chunks {
                staged.push(c.as_ref())?;
            }
            if !last {
                return Ok(Some(staged));
            }
            staged.commit(&self.path, &self.shown, &self.cond, out)?;
            Ok(None)
        })();
        match done {
            Ok(staged) => {
                self.staged = staged;
                Ok(self.staged.is_some().then_some(self))
            }
            Err(e) => answer(Err(e), out).map(|()| None),
        }
    }

    /// The body ended short of its end: remove what was staged and say so.
    pub(crate) fn abort(self, out: &mut dyn Out) -> io::Result<()> {
        drop(self);
        out.head(&Head::Err(fs_err(&io::ErrorKind::UnexpectedEof.into())))
    }
}

/// Give the replacement `new` what the file it replaces, `old` at `target`, has: its owner and group, then its
/// mode, then its extended attributes and POSIX ACL.
///
/// - `setuid` and `setgid` are not carried to new content, as the kernel clears them when a process without
///   the privilege writes a file. Nor is any `security.*` attribute (file capabilities, the same; a label is
///   the system's to set).
/// - A replacement that cannot be given the rest is not made (`CannotKeep`): an ACL lost would widen or
///   narrow who may use the file.
fn keep(new: &File, target: &Path, old: &Metadata) -> Result<(), FsErr> {
    let cannot = |what: &str, e: io::Error| match fs_err(&e) {
        FsErr::DiskFull => FsErr::DiskFull,
        _ => FsErr::CannotKeep(format!(
            "the file's {what} cannot be kept, so it was not replaced ({}); it is uid {} gid {}: write it in \
             place with a command, or delete it and write it again to own it",
            crate::exec::strip_os_code(&e),
            old.uid(),
            old.gid()
        )),
    };
    let made = new.metadata().map_err(|e| fs_err(&e))?;
    // Owner before mode: a change of owner clears mode bits.
    if (made.uid(), made.gid()) != (old.uid(), old.gid()) {
        fault::io(At::FilesOwner, Who::Path(target), || {
            std::os::unix::fs::fchown(new, Some(old.uid()), Some(old.gid()))
        })
        .map_err(|e| cannot("owner and group", e))?;
    }
    let had = xattr_names(|buf| rustix::fs::llistxattr(target, buf))
        .map_err(|e| cannot("extended attributes", e))?;
    let mut acl = None;
    for name in &had {
        if name.to_bytes().starts_with(b"security.") {
            continue;
        }
        let value = xattr(|buf| rustix::fs::lgetxattr(target, name, buf))
            .map_err(|e| cannot("extended attributes", e))?;
        if name.as_c_str() == ACL {
            acl = Some(value);
            continue;
        }
        fault::io(At::FilesOwner, Who::Path(target), || {
            rustix::fs::fsetxattr(new, name, &value, rustix::fs::XattrFlags::empty())
        })
        .map_err(|e| cannot("extended attributes", e.into()))?;
    }
    fault::io(At::FilesOwner, Who::Path(target), || {
        new.set_permissions(std::fs::Permissions::from_mode(old.mode() & 0o1777))
    })
    .map_err(|e| cannot("mode", e))?;
    match acl {
        // After the mode: the ACL's mask is the mode's group bits.
        Some(acl) => fault::io(At::FilesOwner, Who::Path(target), || {
            rustix::fs::fsetxattr(new, ACL, &acl, rustix::fs::XattrFlags::empty())
        })
        .map_err(|e| cannot("ACL", e.into()))?,
        // The directory's default ACL gave the temporary one the old file did not have.
        None => {
            let has = xattr_names(|buf| rustix::fs::flistxattr(new, buf))
                .map_err(|e| cannot("ACL", e))?;
            if has.iter().any(|n| n.as_c_str() == ACL) {
                fault::io(At::FilesOwner, Who::Path(target), || {
                    rustix::fs::fremovexattr(new, ACL)
                })
                .map_err(|e| cannot("ACL", e.into()))?;
            }
        }
    }
    Ok(())
}

const ACL: &std::ffi::CStr = c"system.posix_acl_access";

/// Read an attribute or a list of them into a buffer grown until it fits (the kernel's cap is 64 KiB).
fn xattr(mut get: impl FnMut(&mut [u8]) -> rustix::io::Result<usize>) -> io::Result<Vec<u8>> {
    let mut buf = vec![0u8; 256];
    loop {
        match get(&mut buf) {
            Ok(n) => {
                buf.truncate(n);
                return Ok(buf);
            }
            Err(rustix::io::Errno::RANGE) if buf.len() < 1 << 20 => buf.resize(buf.len() * 4, 0),
            Err(e) => return Err(e.into()),
        }
    }
}

/// The names of a file's attributes; none on a file system that has none.
fn xattr_names(
    list: impl FnMut(&mut [u8]) -> rustix::io::Result<usize>,
) -> io::Result<Vec<CString>> {
    let names = match xattr(list) {
        Err(e) if e.kind() == io::ErrorKind::Unsupported => Vec::new(),
        r => r?,
    };
    Ok(names
        .split(|b| *b == 0)
        .filter(|n| !n.is_empty())
        .filter_map(|n| CString::new(n).ok())
        .collect())
}

// ---------------------------------------------------------------------------------------------
// delete
// ---------------------------------------------------------------------------------------------

fn delete(path: &Path, recursive: bool, out: &mut dyn Out) -> R {
    let m = std::fs::symlink_metadata(path)?;
    if m.is_dir() {
        if recursive {
            fault::io(At::FilesDelete, Who::Path(path), || {
                crate::rmtree::remove_dir_all(path)
            })?;
        } else {
            fault::io(At::FilesDelete, Who::Path(path), || {
                std::fs::remove_dir(path)
            })?;
        }
    } else {
        fault::io(At::FilesDelete, Who::Path(path), || {
            std::fs::remove_file(path)
        })?;
    }
    out.head(&Head::Ok {
        status: 204,
        headers: Vec::new(),
    })
    .map_err(out_err)
}

// ---------------------------------------------------------------------------------------------
// list, search
// ---------------------------------------------------------------------------------------------

/// A request's `glob`: a gitignore-style pattern, as `rg --glob` takes, tested against a path after the walk.
/// It is not handed to the walker as an override, because an override that matches beats the ignore files,
/// and a list or a search must honour them. A leading `!` excludes what matches.
struct Pattern {
    matcher: Option<ignore::gitignore::Gitignore>,
    exclude: bool,
}

impl Pattern {
    fn new(root: &Path, glob: Option<&str>) -> Result<Self, FsErr> {
        let Some(glob) = glob else {
            return Ok(Self {
                matcher: None,
                exclude: false,
            });
        };
        let (exclude, pat) = glob.strip_prefix('!').map_or((false, glob), |p| (true, p));
        let bad = |e: ignore::Error| FsErr::InvalidQuery(format!("bad glob: {e}"));
        // A gitignore line takes a pattern `rg --glob` refuses (`[`): the glob compiler is the judge.
        OverrideBuilder::new(root).add(pat).map_err(bad)?;
        let mut b = ignore::gitignore::GitignoreBuilder::new(root);
        b.add_line(None, pat).map_err(bad)?;
        Ok(Self {
            matcher: Some(b.build().map_err(bad)?),
            exclude,
        })
    }

    fn admits(&self, path: &Path, is_dir: bool) -> bool {
        match &self.matcher {
            None => true,
            Some(m) => m.matched_path_or_any_parents(path, is_dir).is_ignore() != self.exclude,
        }
    }
}

/// The reference `walk_paid` is held to: the tree under `root` as `rg --files --hidden --no-require-git --glob '!.git'` sees it: hidden files in,
/// `.git` out, ignore files honoured with or without a repository, and no global ignore file (the answer
/// must not depend on whose home directory execd runs in). Entries come in path order, component by
/// component, byte order within a directory. An unreadable subdirectory is skipped, as `rg` skips it.
fn walk(root: &Path, depth: Option<usize>) -> ignore::Walk {
    let mut b = WalkBuilder::new(root);
    b.hidden(false)
        .git_global(false)
        .require_git(false)
        .max_depth(depth)
        .sort_by_file_name(|a, b| a.cmp(b))
        .filter_entry(|e| e.depth() == 0 || e.file_name() != ".git");
    b.build()
}

/// The ignore files of one directory, by class: `.ignore`, `.gitignore`, then `.git/info/exclude`.
struct Rules {
    files: [Option<ignore::gitignore::Gitignore>; 3],
    /// A parent of the canonical root: matched against the canonical path, as `ignore` does.
    absolute: bool,
}

impl Rules {
    /// What `dir` carries. `present` is `(.ignore, .gitignore, .git)` as the directory listing showed them;
    /// a file that does not parse is no rule, as in `ignore`.
    fn of(dir: &Path, present: (bool, bool, bool), absolute: bool) -> Self {
        let load = |here: bool, file: PathBuf| {
            if !here {
                return None;
            }
            // As `GitignoreBuilder::add`, which would wait on a FIFO.
            let (f, m) = open_regular(&file).ok()?;
            let mut b = ignore::gitignore::GitignoreBuilder::new(dir);
            for (i, line) in io::BufReader::new(f.take(read_bound(&m)))
                .lines()
                .enumerate()
            {
                let Ok(line) = line else { break };
                let line = if i == 0 {
                    line.trim_start_matches('\u{feff}')
                } else {
                    &line
                };
                let _ = b.add_line(Some(file.clone()), line);
            }
            b.build().ok()
        };
        Self {
            files: [
                load(present.0, dir.join(".ignore")),
                load(present.1, dir.join(".gitignore")),
                load(present.2, dir.join(".git/info/exclude")),
            ],
            absolute,
        }
    }
}

/// Whether the ignore files of `levels` (root's parents first, the directory being listed last) ignore `path`,
/// decided as `ignore` does (`Ignore::matched_ignore`): one class at a time, in the order `.ignore`,
/// `.gitignore`, `.git/info/exclude`, and within a class the deepest directory with an opinion decides. So a
/// `!x` in a parent's `.ignore` beats a `x` in a child's `.gitignore`. No opinion at all: not ignored.
fn ignored(levels: &[Rules], path: &Path, abs: &Path, is_dir: bool) -> bool {
    (0..3)
        .find_map(|class| {
            levels.iter().rev().find_map(|r| {
                let g = r.files[class].as_ref()?;
                match g.matched(if r.absolute { abs } else { path }, is_dir) {
                    ignore::Match::Ignore(_) => Some(true),
                    ignore::Match::Whitelist(_) => Some(false),
                    ignore::Match::None => None,
                }
            })
        })
        .unwrap_or(false)
}

/// What a search's walk has read. Every directory entry read (listed, ignored, a name it never opens) and every
/// failure to list a directory or to type an entry costs one of `left`; `out` is asked before each, so a walk
/// that meets only ignored entries still ends when the client leaves and when the budget does.
struct Spent<'a> {
    left: u64,
    taken: u64,
    /// Entries the walk has handed to `visit` or skipped as ignored, in walk order (not read order): what
    /// `search_progress` reports, so it only grows.
    visited: u64,
    cut: bool,
    /// Directories and entries that were there and could not be read (what is gone is not counted).
    skipped: u64,
    out: &'a dyn Out,
}

impl Spent<'_> {
    /// Pay for one entry or one failure: `Ok(false)` when the budget is spent (`cut` says why the walk ends).
    fn take(&mut self) -> Result<bool, Fail> {
        if !self.out.alive() {
            return Err(Fail::Out(io::ErrorKind::BrokenPipe.into()));
        }
        if self.left == 0 {
            self.cut = true;
            return Ok(false);
        }
        self.left -= 1;
        self.taken += 1;
        Ok(true)
    }

    /// Count `e` as something left unread, unless it says the thing is gone: nothing was missed there.
    fn skip(&mut self, e: &io::Error) {
        self.skipped += u64::from(e.kind() != io::ErrorKind::NotFound);
    }
}

/// The walk of `search` and `list`: what `ignore::Walk` yields (hidden files included, `.git` skipped,
/// `.ignore`, `.gitignore` and `.git/info/exclude` of the root, its parents and each directory honoured, names in
/// order, symlinks not followed, at most `depth` levels) but with every entry read paid for in `spent`, ignored
/// or not, because `ignore` drops ignored entries and errors before any hook sees them, and with its ignore files
/// opened so that none can make it wait. `visit(path, n)` gets each non-ignored regular file, and with `all`
/// every other entry too (`n` of them so far, ignored ones counted), and answers whether the walk ends. In a
/// directory the budget ends mid-listing, the entries that were read are visited, in name order, under its
/// ignore files (opened by name, read or not), and the walk ends with them: a sample of the directory, not its
/// first names. The walk keeps its place on the heap, so no depth of tree overflows a stack.
fn walk_paid(
    root: &Path,
    depth: Option<usize>,
    all: bool,
    ignore: bool,
    spent: &mut Spent<'_>,
    visit: &mut dyn FnMut(&Path, u64) -> Result<bool, Fail>,
) -> Result<(), Fail> {
    // As `ignore` does (`Ignore::add_parents`): the parents' rules are those of the canonical root's
    // ancestors, matched against the canonical path; none at all when the root cannot be canonicalized.
    let canon = root.canonicalize().ok();
    let mut rules: Vec<Rules> = canon
        .iter()
        .filter(|_| ignore)
        .flat_map(|c| c.ancestors().skip(1))
        .map(|a| Rules::of(a, (true, true, true), true))
        .collect();
    rules.reverse();
    let base = Base {
        root,
        canon: canon.as_deref().unwrap_or(root),
    };
    // The directories being visited, the deepest last; its rules are the last of `rules`.
    let mut open: Vec<Listed> = Vec::new();
    if spent.take()? {
        open.extend(Listed::of(root.to_path_buf(), &mut rules, ignore, spent)?);
    }
    loop {
        let level = open.len();
        let Some(dir) = open.last_mut() else { break };
        let Some((name, is_dir, is_file)) = dir.names.next() else {
            // The directory the budget ended in is finished: nothing above it goes on.
            if spent.cut {
                break;
            }
            open.pop();
            rules.pop();
            continue;
        };
        if ignore && name == ".git" {
            continue;
        }
        let path = dir.path.join(&name);
        if !spent.out.alive() {
            return Err(Fail::Out(io::ErrorKind::BrokenPipe.into()));
        }
        if ignored(&rules, &path, &base.abs(&path), is_dir) {
            // Ignored: not searched, and a directory is not entered. It was paid for when read; the pause
            // here is where a test (and an operator) can see the walk move.
            spent.visited += 1;
            fault::point_blocking(At::SearchVisit, Who::Execd);
            continue;
        }
        if is_file || all {
            spent.visited += 1;
            if visit(&path, spent.visited)? {
                break;
            }
        }
        if is_dir && !spent.cut && depth.is_none_or(|d| level < d) {
            match Listed::of(path, &mut rules, ignore, spent)? {
                Some(below) => open.push(below),
                None if spent.cut => break,
                None => {}
            }
        }
    }
    Ok(())
}

/// A directory whose entries have been read: `(name, is_dir, is_file)`, in name order.
struct Listed {
    path: PathBuf,
    names: std::vec::IntoIter<(std::ffi::OsString, bool, bool)>,
}

impl Listed {
    /// Read `path`, pushing its ignore files on `rules` (none are read without `ignore`); as much of it as the budget allows (`spent.cut` says
    /// it was not all). `None`: it cannot be listed.
    fn of(
        path: PathBuf,
        rules: &mut Vec<Rules>,
        ignore: bool,
        spent: &mut Spent<'_>,
    ) -> Result<Option<Self>, Fail> {
        let listing = match std::fs::read_dir(&path) {
            Ok(listing) => listing,
            Err(e) => {
                spent.skip(&e);
                spent.take()?;
                return Ok(None);
            }
        };
        let mut names: Vec<(std::ffi::OsString, bool, bool)> = Vec::new();
        for e in listing {
            if !spent.take()? {
                break;
            }
            let e = match e {
                Ok(e) => e,
                Err(e) => {
                    spent.skip(&e);
                    continue;
                }
            };
            let t = e.file_type().inspect_err(|e| spent.skip(e)).ok();
            if t.is_none() && !spent.take()? {
                break;
            }
            names.push((
                e.file_name(),
                t.is_some_and(|t| t.is_dir()),
                t.is_some_and(|t| t.is_file()),
            ));
        }
        names.sort_by(|a, b| a.0.cmp(&b.0));
        let has = |n: &str| names.iter().any(|e| e.0 == n);
        // A listing that was cut does not show what the directory lacks: the ignore files are asked for.
        let present = if !ignore {
            (false, false, false)
        } else if spent.cut {
            (true, true, true)
        } else {
            (has(".ignore"), has(".gitignore"), has(".git"))
        };
        rules.push(Rules::of(&path, present, false));
        Ok(Some(Self {
            path,
            names: names.into_iter(),
        }))
    }
}

/// The root as the client named it, and as the file system names it.
struct Base<'a> {
    root: &'a Path,
    canon: &'a Path,
}

impl Base<'_> {
    /// `path` (under the named root) as the canonical root's parents' rules see it.
    fn abs(&self, path: &Path) -> PathBuf {
        self.canon
            .join(path.strip_prefix(self.root).unwrap_or(path))
    }
}

/// `path` must be a directory the caller may read and enter.
fn check_dir(path: &Path) -> Result<(), FsErr> {
    let m = std::fs::metadata(path).map_err(|e| fs_err(&e))?;
    if !m.is_dir() {
        return Err(FsErr::NotADirectory);
    }
    std::fs::read_dir(path).map_err(|e| fs_err(&e))?;
    // Reading names is not enough: without search permission every entry is out of reach, and a listing or a
    // search would answer "empty".
    std::fs::metadata(path.join(".")).map_err(|e| fs_err(&e))?;
    Ok(())
}

fn rel_text(root: &Path, p: &Path) -> String {
    p.strip_prefix(root)
        .unwrap_or(p)
        .to_string_lossy()
        .into_owned()
}

/// `skipped_unreadable`, absent when nothing was.
fn mark_skipped(answer: &mut Value, skipped: u64) {
    if skipped > 0 {
        answer["skipped_unreadable"] = json!(skipped);
    }
}

fn list(
    path: &Path,
    glob: Option<&str>,
    depth: Option<usize>,
    limit: usize,
    ignore: bool,
    out: &mut dyn Out,
) -> R {
    check_dir(path)?;
    let pat = Pattern::new(path, glob)?;
    let depth = depth.or(if glob.is_none() { Some(1) } else { None });
    let mut entries = Vec::new();
    let mut over_limit = false;
    let mut spent = Spent {
        left: scan_budget().1,
        taken: 0,
        visited: 0,
        cut: false,
        skipped: 0,
        out: &*out,
    };
    // Entries whose kind could not be asked; [`Spent::skipped`] has the directories.
    let mut unreadable = 0u64;
    let mut visit = |p: &Path, _: u64| -> Result<bool, Fail> {
        fault::point_blocking(At::SearchVisit, Who::Execd);
        // Kind and size are the target's. A link to nothing is not listed, and one that cannot be asked is counted.
        let m = match std::fs::metadata(p) {
            Ok(m) => m,
            Err(e) => {
                if glob.is_none() || pat.admits(p, false) {
                    unreadable += u64::from(e.kind() != io::ErrorKind::NotFound);
                }
                return Ok(false);
            }
        };
        if glob.is_some() && (m.is_dir() || !pat.admits(p, false)) {
            return Ok(false);
        }
        if entries.len() == limit {
            over_limit = true;
            return Ok(true);
        }
        let mut v = json!({"path": rel_text(path, p), "kind": kind_of(&m), "size": m.len()});
        if let Ok(link) = std::fs::read_link(p)
            && let Some(text) = link.to_str()
        {
            v["symlink"] = json!(text);
        }
        entries.push(v);
        Ok(false)
    };
    walk_paid(path, depth, true, ignore, &mut spent, &mut visit)?;
    // A budget cut wins over the limit here: a caller must not read a sample as the first names.
    let cause = if spent.cut {
        Some(Cut::Scan)
    } else {
        over_limit.then_some(Cut::Limit)
    };
    let skipped = unreadable + spent.skipped;
    let mut answer = json!({"entries": entries});
    mark_cut(&mut answer, cause);
    mark_skipped(&mut answer, skipped);
    reply_json(out, 200, Vec::new(), &answer)
}

struct Search {
    q: String,
    literal: bool,
    ignore_case: bool,
    glob: Option<String>,
    before: usize,
    after: usize,
    limit: usize,
    ignore: bool,
}

/// A line of at most [`MAX_LINE`] characters as it is. A longer one is its first `MAX_LINE` and the suffix that
/// says so, unless its first match, at character `at`, starts past the middle of them: then `MAX_LINE`
/// characters around the match (the last ones of the line when it is near the end), marked on each cut side,
/// with the columns they are.
fn clip(line: &str, at: Option<usize>) -> String {
    let Some((head, _)) = line.char_indices().nth(MAX_LINE) else {
        return line.to_owned();
    };
    let total = MAX_LINE + line[head..].chars().count();
    let start = at
        .map_or(0, |at| at.saturating_sub(MAX_LINE / 2))
        .min(total - MAX_LINE);
    if start == 0 {
        return format!("{}{TRUNCATED}", &line[..head]);
    }
    let window: String = line.chars().skip(start).take(MAX_LINE).collect();
    let end = start + MAX_LINE;
    let more = if end < total { " …" } else { "" };
    format!(
        "… {window}{more} [truncated; columns {}-{end} of {total}]",
        start + 1
    )
}

/// The character at which the first match of `matcher` in `line` starts, in the line's text as answered.
fn match_at(matcher: &grep_regex::RegexMatcher, line: &[u8]) -> Option<usize> {
    let end = line.iter().rposition(|b| !matches!(b, b'\n' | b'\r'))?;
    let found = grep_matcher::Matcher::find(matcher, &line[..=end]).ok()??;
    Some(
        String::from_utf8_lossy(&line[..found.start()])
            .chars()
            .count(),
    )
}

/// What one search may read (F5 "bounded scans"): the bytes the matcher is fed and the entries the walk
/// yields. Counts, never time, so the same tree and query end at the same place on every host. A caller
/// cannot raise or lower them: the answer says `truncated_by: "scan"` and the caller narrows `path` or `glob`.
pub(crate) const SEARCH_MAX_BYTES: u64 = 256 * 1024 * 1024;
pub(crate) const SEARCH_MAX_ENTRIES: u64 = 200_000;

/// The budget of this scan (a list pays entries only): the constants, or what a test says (`search.budget`:
/// `<bytes>:<entries>`, `off` lifts both), so a test reaches the end of a budget without a quarter gigabyte of files.
fn scan_budget() -> (u64, u64) {
    match fault::knob(At::SearchBudget, Who::Execd).as_deref() {
        Some("off") => (u64::MAX, u64::MAX),
        Some(v) => v
            .split_once(':')
            .and_then(|(b, e)| Some((b.parse().ok()?, e.parse().ok()?)))
            .unwrap_or((SEARCH_MAX_BYTES, SEARCH_MAX_ENTRIES)),
        None => (SEARCH_MAX_BYTES, SEARCH_MAX_ENTRIES),
    }
}

/// A file as the matcher sees it: at most `left` more bytes of the search's byte budget. When the budget
/// ends before the file does, the stream ends and `cut` says so (it is not a plain end of file).
struct Capped<'a, R> {
    inner: R,
    left: &'a mut u64,
    cut: &'a Cell<bool>,
    out: &'a dyn Out,
}

impl<R: Read> Read for Capped<'_, R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if !self.out.alive() {
            return Err(io::ErrorKind::BrokenPipe.into());
        }
        if *self.left == 0 {
            // Budget spent: one byte tells a file that ends here from one that goes on.
            let mut one = [0u8; 1];
            if self.inner.read(&mut one)? > 0 {
                self.cut.set(true);
            }
            return Ok(0);
        }
        let n = usize::try_from(*self.left).map_or(buf.len(), |l| l.min(buf.len()));
        let got = self.inner.read(&mut buf[..n])?;
        *self.left -= got as u64;
        Ok(got)
    }
}

/// Why a list's or a search's answer is not the whole answer.
#[derive(Clone, Copy, PartialEq)]
enum Cut {
    Limit,
    Scan,
}

// A search's: the limit stops the walk the moment it is reached, so when both are set the limit came first.
fn cut_cause(over_limit: bool, over_budget: bool) -> Option<Cut> {
    match (over_limit, over_budget) {
        (true, _) => Some(Cut::Limit),
        (false, true) => Some(Cut::Scan),
        _ => None,
    }
}

/// `truncated`, and `truncated_by` when it is.
fn mark_cut(answer: &mut Value, cause: Option<Cut>) {
    answer["truncated"] = json!(cause.is_some());
    match cause {
        Some(Cut::Limit) => answer["truncated_by"] = json!("limit"),
        Some(Cut::Scan) => answer["truncated_by"] = json!("scan"),
        None => {}
    }
}

/// What a search has gathered so far.
#[derive(Default)]
struct Found {
    hits: Vec<Value>,
    matched: usize,
    truncated: bool,
    /// Files below the root that could not be read; [`Spent::skipped`] has the directories.
    skipped: u64,
}

struct Collect<'a> {
    rel: &'a str,
    matcher: &'a grep_regex::RegexMatcher,
    found: &'a mut Found,
    limit: usize,
    /// Set when the byte budget ended the stream inside this file: a last line without its newline is
    /// then half a line (possibly half a character), and is not reported.
    cut: &'a Cell<bool>,
    /// Where the context lines before a not-yet-seen match began in `hits`.
    before_at: Option<usize>,
}

impl Collect<'_> {
    /// The stream was cut by the budget and this line has no newline: the cut fell inside it.
    fn partial(&self, bytes: &[u8]) -> bool {
        self.cut.get() && !bytes.ends_with(b"\n")
    }

    fn push(&mut self, line: Option<u64>, bytes: &[u8], is_match: bool) {
        let text = String::from_utf8_lossy(bytes);
        let text = text.trim_end_matches(['\n', '\r']);
        // Only a match line that is cut is searched again for where: every other line costs nothing more.
        let at = (is_match && text.len() > MAX_LINE)
            .then(|| match_at(self.matcher, bytes))
            .flatten();
        let text = clip(text, at);
        self.found
            .hits
            .push(json!({"path": self.rel, "line": line.unwrap_or(0), "text": text, "is_match": is_match}));
    }
}

impl grep_searcher::Sink for Collect<'_> {
    type Error = io::Error;

    fn matched(
        &mut self,
        _: &grep_searcher::Searcher,
        m: &grep_searcher::SinkMatch<'_>,
    ) -> Result<bool, io::Error> {
        if self.partial(m.bytes()) {
            return Ok(true);
        }
        if self.found.matched >= self.limit {
            // One more match than asked for: the answer is cut. Its leading context is not part of it.
            self.found.truncated = true;
            if let Some(at) = self.before_at {
                self.found.hits.truncate(at);
            }
            return Ok(false);
        }
        self.found.matched += 1;
        self.before_at = None;
        self.push(m.line_number(), m.bytes(), true);
        Ok(true)
    }

    fn context(
        &mut self,
        _: &grep_searcher::Searcher,
        c: &grep_searcher::SinkContext<'_>,
    ) -> Result<bool, io::Error> {
        if self.partial(c.bytes()) {
            return Ok(true);
        }
        if matches!(c.kind(), grep_searcher::SinkContextKind::Before) && self.before_at.is_none() {
            self.before_at = Some(self.found.hits.len());
        }
        self.push(c.line_number(), c.bytes(), false);
        Ok(true)
    }
}

fn search(root: &Path, shown: &str, s: &Search, out: &mut dyn Out) -> R {
    use grep_searcher::{BinaryDetection, SearcherBuilder};
    let meta = std::fs::metadata(root)?;
    if meta.is_dir() {
        check_dir(root)?;
    } else if !meta.is_file() {
        return Err(not_regular().into());
    }
    if s.q.is_empty() {
        return Err(FsErr::InvalidQuery("q is empty".into()).into());
    }
    let matcher = grep_regex::RegexMatcherBuilder::new()
        .case_insensitive(s.ignore_case)
        .fixed_strings(s.literal)
        .build(&s.q)
        .map_err(|e| FsErr::InvalidQuery(format!("bad query: {e}")))?;
    let pat = Pattern::new(root, s.glob.as_deref())?;
    let mut searcher = SearcherBuilder::new()
        .line_number(true)
        .before_context(s.before)
        .after_context(s.after)
        .binary_detection(BinaryDetection::quit(0))
        .build();
    let mut found = Found::default();
    let (mut bytes_left, entries_left) = scan_budget();
    let mut scan_cut = false;
    let mut one =
        |file: &Path, rel: &str, found: &mut Found, out: &dyn Out| -> Result<bool, Fail> {
            let cut = Cell::new(false);
            let sink = Collect {
                rel,
                matcher: &matcher,
                found,
                limit: s.limit,
                before_at: None,
                cut: &cut,
            };
            // The walk saw a regular file; what replaced it since cannot make the open or a read wait.
            let res = open_nowait(file).and_then(|f| {
                let reader = Capped {
                    inner: f,
                    left: &mut bytes_left,
                    cut: &cut,
                    out,
                };
                searcher.search_reader(&matcher, reader, sink)
            });
            match res {
                Ok(()) => Ok(cut.get()),
                // The reader left: stop, nobody is waiting for the answer.
                Err(e) if e.kind() == io::ErrorKind::BrokenPipe && !out.alive() => {
                    Err(Fail::Out(e))
                }
                // A file below the root that cannot be read is skipped and counted; one that is gone is only
                // skipped. The root's own failure is the search's.
                Err(e) if file != root => {
                    found.skipped += u64::from(e.kind() != io::ErrorKind::NotFound);
                    Ok(cut.get())
                }
                Err(e) => Err(Fail::Fs(fs_err(&e))),
            }
        };
    if meta.is_dir() {
        let mut spent = Spent {
            left: entries_left,
            taken: 0,
            visited: 0,
            cut: false,
            skipped: 0,
            out: &*out,
        };
        let mut visit = |path: &Path, _: u64| -> Result<bool, Fail> {
            if !pat.admits(path, false) {
                return Ok(false);
            }
            fault::point_blocking(At::SearchVisit, Who::Execd);
            scan_cut |= one(path, &rel_text(root, path), &mut found, &*out)?;
            Ok(found.truncated || scan_cut)
        };
        walk_paid(root, None, false, s.ignore, &mut spent, &mut visit)?;
        scan_cut |= spent.cut;
        found.skipped += spent.skipped;
    } else {
        scan_cut |= one(root, shown, &mut found, out)?;
    }
    let cause = cut_cause(found.truncated, scan_cut);
    let mut answer = json!({"matches": found.hits});
    mark_cut(&mut answer, cause);
    mark_skipped(&mut answer, found.skipped);
    reply_json(out, 200, Vec::new(), &answer)
}

/// For the walk's differential test (`tests/search_walk.rs`, through `__walk`): what `walk_paid` visits
/// under `root` with an unlimited budget, in order, and what `ignore::Walk` yields. With `all`, to `depth`,
/// every entry as a list sees them; without, the files a search reads.
pub(crate) fn walk_both(
    root: &Path,
    depth: Option<usize>,
    all: bool,
) -> (Vec<PathBuf>, Vec<PathBuf>) {
    struct Nobody;
    impl Out for Nobody {
        fn head(&mut self, _: &Head) -> io::Result<()> {
            Ok(())
        }
        fn body(&mut self, _: Vec<u8>) -> io::Result<()> {
            Ok(())
        }
    }
    let mut spent = Spent {
        left: u64::MAX,
        taken: 0,
        visited: 0,
        cut: false,
        skipped: 0,
        out: &Nobody,
    };
    let mut paid = Vec::new();
    let ok = walk_paid(root, depth, all, true, &mut spent, &mut |p: &Path, _| {
        paid.push(p.to_path_buf());
        Ok(false)
    })
    .is_ok();
    assert!(ok, "walk_paid failed under {}", root.display());
    let theirs = walk(root, depth)
        .filter_map(Result::ok)
        .filter(|e| e.depth() > 0 && (all || e.file_type().is_some_and(|t| t.is_file())))
        .map(ignore::DirEntry::into_path)
        .collect();
    (paid, theirs)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    /// A writer that adopted a directory another writer made, and whose temp file is not yet open, must not be
    /// failed (ENOENT, 404) by that writer's rollback removing the directory under it.
    #[test]
    fn a_rollback_under_an_adopting_writer_does_not_fail_it() {
        let dir = tempfile::tempdir().unwrap();
        let parent = dir.path().join("a/b");
        let tmp = parent.join(".f.tmp");
        let mut calls = 0;
        let f = open_tmp(&tmp, || {
            calls += 1;
            make_parents(&parent)?;
            if calls == 1 {
                // The other writer's rollback lands between our adopt and our open.
                std::fs::remove_dir(&parent).unwrap();
                std::fs::remove_dir(dir.path().join("a")).unwrap();
            }
            Ok(())
        });
        assert!(f.is_ok(), "the adopting writer failed");
        assert!(tmp.exists());
    }

    /// Only a directory that is gone or in use is a benign rollback; any other refusal is returned to be seen.
    #[test]
    fn a_rollback_error_that_is_not_benign_is_returned() {
        let dir = tempfile::tempdir().unwrap();
        // gone: benign
        assert!(rollback_dir(&dir.path().join("gone")).is_none());
        // in use by another writer: benign
        let used = dir.path().join("used");
        std::fs::create_dir(&used).unwrap();
        std::fs::write(used.join("f"), b"x").unwrap();
        assert!(rollback_dir(&used).is_none());
        assert!(used.exists());
        // a path through a file (ENOTDIR): not benign
        let file = dir.path().join("file");
        std::fs::write(&file, b"x").unwrap();
        assert!(rollback_dir(&file.join("d")).is_some());
        // an empty directory is removed
        let empty = dir.path().join("empty");
        std::fs::create_dir(&empty).unwrap();
        assert!(rollback_dir(&empty).is_none());
        assert!(!empty.exists());
    }

    /// A write that finds no room (`ENOSPC`) or no quota (`EDQUOT`) is `DiskFull`, not a bare `Io`.
    #[test]
    fn no_space_and_no_quota_are_disk_full() {
        for errno in [Errno::ENOSPC, Errno::EDQUOT] {
            let e = io::Error::from_raw_os_error(errno as i32);
            assert!(matches!(fs_err(&e), FsErr::DiskFull), "{errno}");
        }
    }

    /// The bytes are part of an ETag. Two writes of equal size inside one clock tick leave the same device,
    /// inode and times (the kernel stamps files with a coarse clock), so with the metadata held equal here only
    /// the bytes can tell the files apart.
    #[test]
    fn an_etag_follows_the_bytes_when_the_metadata_is_the_same() {
        let dir = tempfile::tempdir().unwrap();
        let f = dir.path().join("f");
        std::fs::write(&f, b"aaaa").unwrap();
        let m = std::fs::metadata(&f).unwrap();
        let (a, b) = (
            make_etag(Some(&Sha256::digest(b"aaaa")), &m),
            make_etag(Some(&Sha256::digest(b"bbbb")), &m),
        );
        assert_ne!(a, b);
        assert_eq!(a, make_etag(Some(&Sha256::digest(b"aaaa")), &m));
    }

    #[test]
    fn rfc3339_matches_known_instants() {
        assert_eq!(
            rfc3339(1_700_000_000, 123_456_789),
            "2023-11-14T22:13:20.123456789Z"
        );
        assert_eq!(rfc3339(0, 0), "1970-01-01T00:00:00.000000000Z");
        assert_eq!(rfc3339(951_782_400, 5), "2000-02-29T00:00:00.000000005Z");
    }

    #[test]
    fn ranges() {
        let r = |h, s| byte_range(Some(h), s);
        assert_eq!(r("bytes=2-5", 10).unwrap(), Some((2, 5)));
        assert_eq!(r("bytes=7-", 10).unwrap(), Some((7, 9)));
        assert_eq!(r("bytes=-3", 10).unwrap(), Some((7, 9)));
        assert_eq!(r("bytes=0-999", 10).unwrap(), Some((0, 9)));
        assert!(matches!(
            r("bytes=10-", 10),
            Err(FsErr::RangeNotSatisfiable { size: 10 })
        ));
        assert!(r("bytes=-0", 10).is_err());
        assert!(r("bytes=0-", 0).is_err());
        assert_eq!(r("bytes=5-2", 10).unwrap(), None);
        assert_eq!(r("bytes=1-2,4-5", 10).unwrap(), None);
        assert_eq!(r("items=1-2", 10).unwrap(), None);
        assert_eq!(byte_range(None, 10).unwrap(), None);
    }

    #[test]
    fn clip_keeps_the_match_in_500_characters() {
        let long = "x".repeat(2000);
        let head = format!("{}{TRUNCATED}", "x".repeat(500));
        assert_eq!(clip(&long, None), head);
        assert_eq!(clip(&long, Some(250)), head);
        assert_eq!(clip("short", Some(3)), "short");
        assert_eq!(clip(&"é".repeat(500), Some(499)), "é".repeat(500));
        // In the middle: both sides cut. Characters, not bytes, are counted.
        let mid = format!("{}needle{}", "é".repeat(600), "y".repeat(600));
        assert_eq!(
            clip(&mid, Some(600)),
            format!(
                "… {}needle{} … [truncated; columns 351-850 of 1206]",
                "é".repeat(250),
                "y".repeat(244)
            )
        );
        // Near the end: the last 500, nothing cut after them.
        let tail = format!("{}needle", "a".repeat(600));
        assert_eq!(
            clip(&tail, Some(600)),
            format!(
                "… {}needle [truncated; columns 107-606 of 606]",
                "a".repeat(494)
            )
        );
    }
}
