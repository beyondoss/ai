//! The check an uploaded tar passes before any byte of it reaches `tar -x` (K5: `400 invalid_archive`).
//!
//! A streaming reader of the 512-byte block format: it verifies each header's checksum, resolves each member's
//! effective name (ustar prefix, GNU `L`/`K` long names, pax `path`/`linkpath`/`size`) and refuses the members a
//! safe extraction cannot have: a name that is absolute, has a `..` component, is not UTF-8 or is one the kernel
//! could never create (`PATH_MAX`, `NAME_MAX`); a member whose path
//! goes through a symlink the archive itself made; a hard link to such a path or out of the archive's root;
//! devices, fifos, sparse files and unknown member types. It works on arbitrary chunks, so the upload is checked
//! as it streams and nothing is held but one header and the symlinks' names. Its work is linear in the bytes fed,
//! and one call does no more than its chunk and one metadata member ([`META_MAX`]), so it runs between the reads
//! of the upload on the runtime thread.
//!
//! [`Checker::feed`] hands back the bytes to forward to `tar -x`: a header only once it has passed, data as it
//! arrives. The end marker is not forwarded; the caller writes its own, so what extracts is what was checked.

use std::collections::HashMap;

const BLOCK: usize = 512;
/// A pax or long-name member's text: more than this is not a name.
const META_MAX: u64 = 1 << 20;
/// `PATH_MAX` counts the NUL: the longest path a system call takes is one byte less.
const PATH_BYTES: usize = 4095;
/// `NAME_MAX`.
const NAME_BYTES: usize = 255;

/// The archive's symlinks as a tree of their components, so a path is checked against all of them in one walk.
/// Flat (nodes by index), so dropping it does not recurse.
struct Links(Vec<Node>);

#[derive(Default)]
struct Node {
    children: HashMap<Box<str>, usize>,
    link: bool,
}

impl Links {
    fn new() -> Self {
        Self(vec![Node::default()])
    }

    fn add(&mut self, path: &str) {
        let mut at = 0;
        for part in path.split('/') {
            at = match self.0[at].children.get(part) {
                Some(&next) => next,
                None => {
                    let next = self.0.len();
                    self.0.push(Node::default());
                    self.0[at].children.insert(part.into(), next);
                    next
                }
            };
        }
        self.0[at].link = true;
    }

    /// Whether `path` itself is a symlink.
    fn is(&self, path: &str) -> bool {
        path.split('/')
            .try_fold(0, |at, part| self.0[at].children.get(part).copied())
            .is_some_and(|at| self.0[at].link)
    }

    /// Whether one of `path`'s parents is a symlink.
    fn above(&self, path: &str) -> bool {
        let mut at = 0;
        let mut parts = path.split('/').peekable();
        while let Some(part) = parts.next() {
            let Some(&next) = self.0[at].children.get(part) else {
                return false;
            };
            if parts.peek().is_some() && self.0[next].link {
                return true;
            }
            at = next;
        }
        false
    }
}

/// Why the archive is refused.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Invalid(pub String);

fn bad<T>(why: impl Into<String>) -> Result<T, Invalid> {
    Err(Invalid(why.into()))
}

#[derive(Debug)]
enum State {
    /// Collecting the next 512-byte header.
    Header,
    /// Passing through `left` bytes of a member's padded data.
    Data { left: u64 },
    /// Collecting `left` more bytes of a metadata member (`L`, `K`, `x`, `g`) whose text is `size` bytes.
    Meta { kind: u8, size: u64, left: u64 },
    /// The end-of-archive block was read.
    Ended,
}

#[derive(Default)]
struct Pending {
    name: Option<String>,
    link: Option<String>,
    size: Option<u64>,
}

pub(crate) struct Checker {
    state: State,
    block: Vec<u8>,
    meta: Vec<u8>,
    pending: Pending,
    symlinks: Links,
}

impl Checker {
    pub(crate) fn new() -> Self {
        Self {
            state: State::Header,
            block: Vec::with_capacity(BLOCK),
            meta: Vec::new(),
            pending: Pending::default(),
            symlinks: Links::new(),
        }
    }

    /// Whether the archive may end here: after its end marker, or at a header boundary (an archive with no end
    /// marker reads as complete, as `tar` reads it). Anywhere else a member is cut short.
    pub(crate) fn complete(&self) -> bool {
        match self.state {
            State::Ended => true,
            State::Header => self.block.is_empty(),
            State::Data { .. } | State::Meta { .. } => false,
        }
    }

    /// Check `chunk`, appending to `out` the bytes that are archive and passed. Returns `true` once the end
    /// marker has been read: the rest of the stream is padding.
    pub(crate) fn feed(&mut self, chunk: &[u8], out: &mut Vec<u8>) -> Result<bool, Invalid> {
        let mut at = 0;
        while at < chunk.len() {
            match self.state {
                State::Ended => return Ok(true),
                State::Data { left } => {
                    let n = take(left, chunk.len() - at);
                    out.extend_from_slice(&chunk[at..at + n]);
                    at += n;
                    let left = left - n as u64;
                    self.state = if left == 0 {
                        State::Header
                    } else {
                        State::Data { left }
                    };
                }
                State::Meta { kind, size, left } => {
                    let n = take(left, chunk.len() - at);
                    self.meta.extend_from_slice(&chunk[at..at + n]);
                    out.extend_from_slice(&chunk[at..at + n]);
                    at += n;
                    let left = left - n as u64;
                    if left == 0 {
                        self.meta
                            .truncate(usize::try_from(size).unwrap_or(usize::MAX));
                        let text = std::mem::take(&mut self.meta);
                        self.take_meta(kind, &text)?;
                        self.state = State::Header;
                    } else {
                        self.state = State::Meta { kind, size, left };
                    }
                }
                State::Header => {
                    let n = (BLOCK - self.block.len()).min(chunk.len() - at);
                    self.block.extend_from_slice(&chunk[at..at + n]);
                    at += n;
                    if self.block.len() < BLOCK {
                        continue;
                    }
                    let block = std::mem::replace(&mut self.block, Vec::with_capacity(BLOCK));
                    if block.iter().all(|b| *b == 0) {
                        self.state = State::Ended;
                        return Ok(true);
                    }
                    self.header(&block)?;
                    out.extend_from_slice(&block);
                }
            }
        }
        Ok(matches!(self.state, State::Ended))
    }

    fn header(&mut self, h: &[u8]) -> Result<(), Invalid> {
        verify_checksum(h)?;
        let kind = h[156];
        let size = number(&h[124..136])?;
        match kind {
            b'x' | b'g' | b'L' | b'K' => {
                if size > META_MAX {
                    return bad("a metadata member is too large");
                }
                self.meta.clear();
                let left = padded(size)?;
                self.state = if left == 0 {
                    State::Header
                } else {
                    State::Meta { kind, size, left }
                };
                if left == 0 {
                    self.take_meta(kind, &[])?;
                }
                return Ok(());
            }
            _ => {}
        }
        let pending = std::mem::take(&mut self.pending);
        let name = match pending.name {
            Some(n) => n,
            None => ustar_name(h)?,
        };
        let path = normal(&name)?;
        self.not_through_a_link(&path)?;
        let data = match kind {
            0 | b'0' | b'7' => {
                if path.is_empty() {
                    return bad("a file member has no name");
                }
                pending.size.unwrap_or(size)
            }
            b'5' => {
                if size != 0 {
                    return bad("a directory member has data");
                }
                0
            }
            b'2' => {
                if size != 0 || path.is_empty() {
                    return bad("a symlink member is malformed");
                }
                self.symlinks.add(&path);
                0
            }
            b'1' => {
                if size != 0 || path.is_empty() {
                    return bad("a hard link member is malformed");
                }
                let link = match pending.link {
                    Some(l) => l,
                    None => text(&h[157..257])?,
                };
                let target = normal(&link)?;
                if self.symlinks.is(&target) {
                    return bad("a hard link to a symlink");
                }
                self.not_through_a_link(&target)?;
                0
            }
            b'3' | b'4' | b'6' => return bad("a device or fifo member"),
            b'S' => return bad("a sparse member"),
            _ => return bad("an unsupported member type"),
        };
        let left = padded(data)?;
        self.state = if left == 0 {
            State::Header
        } else {
            State::Data { left }
        };
        Ok(())
    }

    /// A member whose path has a symlink of this archive's own among its parents would extract outside the
    /// tree it is in.
    fn not_through_a_link(&self, path: &str) -> Result<(), Invalid> {
        if self.symlinks.above(path) {
            return bad("a member path goes through a symlink");
        }
        Ok(())
    }

    fn take_meta(&mut self, kind: u8, text_bytes: &[u8]) -> Result<(), Invalid> {
        match kind {
            b'L' => self.pending.name = Some(text(text_bytes)?),
            b'K' => self.pending.link = Some(text(text_bytes)?),
            b'x' | b'g' => {
                let global = kind == b'g';
                let mut rest = text_bytes;
                while !rest.is_empty() {
                    let sp = rest.iter().position(|b| *b == b' ');
                    let Some(sp) = sp else {
                        return bad("a pax record has no length");
                    };
                    let len: usize = std::str::from_utf8(&rest[..sp])
                        .ok()
                        .and_then(|s| s.parse().ok())
                        .ok_or_else(|| Invalid("a pax record's length is not a number".into()))?;
                    if len <= sp + 1 || len > rest.len() || rest[len - 1] != b'\n' {
                        return bad("a pax record is malformed");
                    }
                    let record = std::str::from_utf8(&rest[sp + 1..len - 1])
                        .map_err(|_| Invalid("a pax record is not UTF-8".into()))?;
                    rest = &rest[len..];
                    let (key, value) = record
                        .split_once('=')
                        .ok_or_else(|| Invalid("a pax record has no `=`".into()))?;
                    if key.starts_with("GNU.sparse") {
                        return bad("a sparse member");
                    }
                    match key {
                        "path" | "linkpath" | "size" if global => {
                            return bad("a global pax header names a member's path or size");
                        }
                        "path" => self.pending.name = Some(value.to_owned()),
                        "linkpath" => self.pending.link = Some(value.to_owned()),
                        "size" => {
                            self.pending.size = Some(
                                value
                                    .parse()
                                    .map_err(|_| Invalid("a pax size is not a number".into()))?,
                            );
                        }
                        _ => {}
                    }
                }
            }
            _ => {}
        }
        Ok(())
    }
}

/// Where a tar stream stands in its blocks: at a header, or inside a member's data. Used on what `tar -c` wrote
/// (trusted, so no checks): a stream that must end in failure ends at a header with a block no tar reads, and
/// anywhere else by stopping short, which every tar reads as a cut member.
#[derive(Default)]
pub(crate) struct Tracker {
    block: Vec<u8>,
    left: u64,
}

impl Tracker {
    pub(crate) fn feed(&mut self, chunk: &[u8]) {
        let mut at = 0;
        while at < chunk.len() {
            if self.left > 0 {
                let n = take(self.left, chunk.len() - at);
                at += n;
                self.left -= n as u64;
                continue;
            }
            let n = (BLOCK - self.block.len()).min(chunk.len() - at);
            self.block.extend_from_slice(&chunk[at..at + n]);
            at += n;
            if self.block.len() == BLOCK {
                let h = std::mem::take(&mut self.block);
                let data = matches!(
                    h[156],
                    0 | b'0' | b'7' | b'x' | b'g' | b'L' | b'K' | b'S' | b'D' | b'M' | b'N'
                );
                if data {
                    self.left = number(&h[124..136]).and_then(padded).unwrap_or(0);
                }
            }
        }
    }

    pub(crate) fn at_header(&self) -> bool {
        self.left == 0 && self.block.is_empty()
    }
}

fn take(left: u64, avail: usize) -> usize {
    usize::try_from(left).map_or(avail, |l| l.min(avail))
}

fn padded(size: u64) -> Result<u64, Invalid> {
    size.checked_add(BLOCK as u64 - 1)
        .map(|s| s / BLOCK as u64 * BLOCK as u64)
        .ok_or_else(|| Invalid("a member's size is out of range".into()))
}

fn verify_checksum(h: &[u8]) -> Result<(), Invalid> {
    let stored =
        number(&h[148..156]).map_err(|_| Invalid("a header's checksum is unreadable".into()))?;
    let (mut unsigned, mut signed) = (0u64, 0i64);
    for (i, b) in h.iter().enumerate() {
        let b = if (148..156).contains(&i) { b' ' } else { *b };
        unsigned += u64::from(b);
        signed += i64::from(b as i8);
    }
    if stored == unsigned || i64::try_from(stored).is_ok_and(|s| s == signed) {
        Ok(())
    } else {
        bad("a header's checksum does not match (not a tar archive, or it is damaged)")
    }
}

/// An octal number padded with spaces and NULs, or a GNU base-256 number.
pub(super) fn number(f: &[u8]) -> Result<u64, Invalid> {
    if f[0] & 0x80 != 0 {
        if f[0] & 0x40 != 0 {
            return bad("a negative number in a header");
        }
        let mut v = u64::from(f[0] & 0x3f);
        for b in &f[1..] {
            v = v
                .checked_mul(256)
                .and_then(|v| v.checked_add(u64::from(*b)))
                .ok_or_else(|| Invalid("a number in a header is out of range".into()))?;
        }
        return Ok(v);
    }
    let s: &[u8] = {
        let start = f.iter().position(|b| *b != b' ').unwrap_or(f.len());
        let f = &f[start..];
        let end = f
            .iter()
            .position(|b| *b == 0 || *b == b' ')
            .unwrap_or(f.len());
        &f[..end]
    };
    let mut v = 0u64;
    for b in s {
        if !(b'0'..=b'7').contains(b) {
            return bad("a number in a header is not octal");
        }
        v = v
            .checked_mul(8)
            .and_then(|v| v.checked_add(u64::from(b - b'0')))
            .ok_or_else(|| Invalid("a number in a header is out of range".into()))?;
    }
    Ok(v)
}

/// A NUL-terminated field as UTF-8.
fn text(f: &[u8]) -> Result<String, Invalid> {
    let end = f.iter().position(|b| *b == 0).unwrap_or(f.len());
    String::from_utf8(f[..end].to_vec()).map_err(|_| Invalid("a member name is not UTF-8".into()))
}

/// The name a ustar header gives: the prefix field joins the name field only under the POSIX magic (a GNU header
/// uses those bytes for other things).
fn ustar_name(h: &[u8]) -> Result<String, Invalid> {
    let name = text(&h[0..100])?;
    if &h[257..263] == b"ustar\0" {
        let prefix = text(&h[345..500])?;
        if !prefix.is_empty() {
            return Ok(format!("{prefix}/{name}"));
        }
    }
    Ok(name)
}

/// `name` as a path under the archive's root, without `.` parts and slashes at the ends; `""` is the root itself.
fn normal(name: &str) -> Result<String, Invalid> {
    if name.starts_with('/') {
        return bad("a member name is absolute");
    }
    if name.trim_end_matches('/').len() > PATH_BYTES {
        return bad("a member name is longer than a path can be");
    }
    let mut parts = Vec::new();
    for part in name.split('/') {
        match part {
            "" | "." => {}
            ".." => return bad("a member name has a `..` component"),
            p if p.len() > NAME_BYTES => {
                return bad("a member name has a component longer than a file name can be");
            }
            p => parts.push(p),
        }
    }
    Ok(parts.join("/"))
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    fn header(name: &str, kind: u8, size: usize, link: &str) -> Vec<u8> {
        let mut h = [0u8; 512];
        h[..name.len()].copy_from_slice(name.as_bytes());
        h[100..108].copy_from_slice(b"0000644\0");
        h[124..136].copy_from_slice(format!("{size:011o}\0").as_bytes());
        h[148..156].copy_from_slice(b"        ");
        h[156] = kind;
        h[157..157 + link.len()].copy_from_slice(link.as_bytes());
        h[257..263].copy_from_slice(b"ustar\0");
        h[263..265].copy_from_slice(b"00");
        let sum: u32 = h.iter().map(|b| u32::from(*b)).sum();
        h[148..156].copy_from_slice(format!("{sum:06o}\0 ").as_bytes());
        h.to_vec()
    }

    fn member(name: &str, kind: u8, data: &[u8], link: &str) -> Vec<u8> {
        let mut m = header(name, kind, data.len(), link);
        m.extend_from_slice(data);
        m.resize(m.len().div_ceil(512) * 512, 0);
        m
    }

    fn run(tar: &[u8], step: usize) -> Result<(Vec<u8>, bool), Invalid> {
        let mut c = Checker::new();
        let mut out = Vec::new();
        let mut ended = false;
        for chunk in tar.chunks(step) {
            ended = c.feed(chunk, &mut out)?;
        }
        if !c.complete() {
            return bad("truncated");
        }
        Ok((out, ended))
    }

    /// A pax record: its length counts its own digits.
    fn pax(key: &str, value: &str) -> String {
        let body = format!(" {key}={value}\n");
        let mut len = body.len() + 1;
        while len.to_string().len() + body.len() != len {
            len = len.to_string().len() + body.len();
        }
        format!("{len}{body}")
    }

    fn end() -> Vec<u8> {
        vec![0u8; 1024]
    }

    #[test]
    fn a_good_archive_passes_whole_at_any_chunking() {
        let tar = [
            member("d/", b'5', b"", ""),
            member("d/f", b'0', &[7u8; 1300], ""),
            member("l", b'2', b"", "../anywhere"),
            member("h", b'1', b"", "d/f"),
            end(),
        ]
        .concat();
        let want = tar[..tar.len() - 1024].to_vec();
        for step in [1, 7, 511, 512, 513, 100_000] {
            let (out, ended) = run(&tar, step).unwrap();
            assert!(ended && out == want, "step {step}");
        }
    }

    #[test]
    fn what_a_safe_extraction_cannot_have_is_refused() {
        let cases: Vec<(&str, Vec<u8>)> = vec![
            ("dotdot", member("../x", b'0', b"x", "")),
            ("inner dotdot", member("a/../../x", b'0', b"x", "")),
            ("absolute", member("/etc/x", b'0', b"x", "")),
            (
                "through a link",
                [member("l", b'2', b"", ".."), member("l/x", b'0', b"x", "")].concat(),
            ),
            (
                "through a nested link",
                [
                    member("a/l", b'2', b"", "/"),
                    member("a/l/x", b'0', b"x", ""),
                ]
                .concat(),
            ),
            ("device", member("dev", b'3', b"", "")),
            ("fifo", member("f", b'6', b"", "")),
            ("unknown type", member("f", b'Z', b"", "")),
            ("hard link out", member("h", b'1', b"", "../x")),
            ("hard link absolute", member("h", b'1', b"", "/etc/passwd")),
            (
                "hard link to a link",
                [member("l", b'2', b"", "/"), member("h", b'1', b"", "l")].concat(),
            ),
            ("dir with data", member("d", b'5', b"data", "")),
            ("file without a name", member("./", b'0', b"x", "")),
        ];
        for (what, body) in cases {
            let tar = [body, end()].concat();
            // A name the checksum no longer covers is refused too, for that reason.
            assert!(run(&tar, 512).is_err(), "{what} passed");
        }
    }

    #[test]
    fn a_damaged_or_cut_archive_is_refused() {
        let good = [member("f", b'0', &[1u8; 600], ""), end()].concat();
        let mut sum = good.clone();
        sum[148..156].copy_from_slice(b"0000001\0");
        assert!(run(&sum, 512).is_err(), "bad checksum");
        let mut noise = good.clone();
        noise[512 * 3..512 * 4].fill(0xAB);
        assert!(run(&noise, 512).is_err(), "noise header");
        assert!(run(&vec![0x5A; 3000], 512).is_err(), "not a tar");
        assert!(run(&good[..700], 512).is_err(), "cut in a header");
        assert!(run(&good[..1100], 512).is_err(), "cut in data");
        assert!(
            run(&good[..1536], 512).is_ok(),
            "a boundary without an end marker reads as complete"
        );
        assert!(run(&end(), 512).unwrap().1, "an empty archive");
    }

    /// A name the kernel could never create is refused, and the longest it could is taken.
    #[test]
    fn a_name_no_filesystem_call_takes_is_refused() {
        let longest = |part: usize, len: usize| {
            let mut n = "a".repeat(part);
            while n.len() < len {
                n.push('/');
                n.push_str(&"b".repeat((len - n.len()).min(200)));
            }
            n
        };
        assert!(normal(&"a".repeat(255)).is_ok());
        assert!(normal(&"a".repeat(256)).is_err());
        let max = longest(200, 4095);
        assert_eq!(max.len(), 4095);
        assert!(normal(&max).is_ok());
        assert!(normal(&format!("{max}/")).is_ok());
        assert!(normal(&format!("{max}x")).is_err());
    }

    /// Only a path's parents count, and a hard link sees the link itself.
    #[test]
    fn the_symlink_tree_answers_for_parents_and_for_the_path_itself() {
        let mut l = Links::new();
        l.add("a/b");
        l.add("c");
        assert!(l.above("a/b/x") && l.above("c/x/y"));
        assert!(!l.above("a/b") && !l.above("a/x") && !l.above("ab/x") && !l.above(""));
        assert!(l.is("a/b") && l.is("c"));
        assert!(!l.is("a") && !l.is("a/b/x") && !l.is("x"));
    }

    #[test]
    fn long_names_and_pax_paths_are_the_names_that_are_checked() {
        let name = |n: &str| {
            let mut t = n.as_bytes().to_vec();
            t.push(0);
            t
        };
        let gnu = [
            member("././@LongLink", b'L', &name("../../escape"), ""),
            member("harmless", b'0', b"x", ""),
            end(),
        ]
        .concat();
        assert!(run(&gnu, 512).is_err(), "a GNU long name that escapes");
        let rec = pax("path", "../../escape-via-pax");
        let escaping = [
            member("PaxHeader/x", b'x', rec.as_bytes(), ""),
            member("harmless", b'0', b"x", ""),
            end(),
        ]
        .concat();
        assert!(run(&escaping, 512).is_err(), "a pax path that escapes");
        let ok = pax("path", "fine/name");
        let fine = [
            member("PaxHeader/x", b'x', ok.as_bytes(), ""),
            member("harmless", b'0', b"x", ""),
            end(),
        ]
        .concat();
        assert!(run(&fine, 512).is_ok(), "a pax path that stays");
    }
}
