//! The frames written out, as NDJSON.

use super::lines::Ln;
use logs_query::summarize;
use serde::Serialize;

/// What of a line's frame depends on its job and stream, not on the line: `"job":..,"run":..,"stream":".."` (a
/// JSON member list). Made once for each of a job's streams.
pub(super) fn line_head(job: &str, run: u64, stream: &str) -> Vec<u8> {
    let mut h = Vec::with_capacity(48 + job.len());
    h.extend_from_slice(b"\"job\":");
    let _ = serde_json::to_writer(&mut h, job);
    h.extend_from_slice(b",\"run\":");
    push_u64(&mut h, run);
    h.extend_from_slice(b",\"stream\":\"");
    h.extend_from_slice(stream.as_bytes());
    h.push(b'"');
    h
}

/// What ends a line's frame after the line: `,"mark":".."` for the library's read, `,"scope":".."` for a query
/// over every scope.
pub(super) fn line_tail(mark: Option<&str>, scope: Option<&str>) -> Vec<u8> {
    let mut t = Vec::new();
    for (key, value) in [(&b",\"mark\":"[..], mark), (&b",\"scope\":"[..], scope)] {
        if let Some(v) = value {
            t.extend_from_slice(key);
            let _ = serde_json::to_writer(&mut t, v);
        }
    }
    t
}

pub(super) fn push_u64(out: &mut Vec<u8>, mut n: u64) {
    let mut d = [0u8; 20];
    let mut i = d.len();
    loop {
        i -= 1;
        d[i] = b'0' + (n % 10) as u8;
        n /= 10;
        if n == 0 {
            break;
        }
    }
    out.extend_from_slice(&d[i..]);
}

/// A string's bytes as JSON string contents, as `serde_json` writes them: a byte is copied as it is unless it is
/// `"`, `\\` or a control character, which get `serde_json`'s escapes.
pub(super) fn push_json_text(out: &mut Vec<u8>, text: &str) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let needs = |b: u8| b < 0x20 || b == b'"' || b == b'\\';
    let bytes = text.as_bytes();
    let mut run = 0;
    for (ci, chunk) in bytes.chunks(32).enumerate() {
        // A branch-free pass over each 32 bytes (the compiler vectorizes it): most chunks have nothing to escape.
        if !chunk.iter().fold(false, |bad, &b| bad | needs(b)) {
            continue;
        }
        for (j, &c) in chunk.iter().enumerate() {
            if !needs(c) {
                continue;
            }
            let at = ci * 32 + j;
            out.extend_from_slice(&bytes[run..at]);
            run = at + 1;
            match c {
                b'"' => out.extend_from_slice(b"\\\""),
                b'\\' => out.extend_from_slice(b"\\\\"),
                0x08 => out.extend_from_slice(b"\\b"),
                0x0c => out.extend_from_slice(b"\\f"),
                b'\n' => out.extend_from_slice(b"\\n"),
                b'\r' => out.extend_from_slice(b"\\r"),
                b'\t' => out.extend_from_slice(b"\\t"),
                _ => out.extend_from_slice(&[
                    b'\\',
                    b'u',
                    b'0',
                    b'0',
                    HEX[usize::from(c >> 4)],
                    HEX[usize::from(c & 15)],
                ]),
            }
        }
    }
    out.extend_from_slice(&bytes[run..]);
}

/// One line's frame,
/// `{"type":"line","t":..,"job":..,"run":..,"stream":..,"offset":..,"line":..,"partial"?:true,"scope"?:..}` and a
/// newline: byte for byte what `serde_json` writes for the struct of those members (a test holds it to that).
/// `offset` is that of the line's first byte, of a part's own for a part: with the job, run and stream it is the
/// line's identity (ADR 0005, L7).
pub(super) fn write_line(out: &mut Vec<u8>, t: &str, head: &[u8], l: &Ln, tail: Option<&[u8]>) {
    out.extend_from_slice(b"{\"type\":\"line\",\"t\":\"");
    out.extend_from_slice(t.as_bytes());
    out.extend_from_slice(b"\",");
    out.extend_from_slice(head);
    out.extend_from_slice(b",\"offset\":");
    push_u64(out, l.start);
    write_members(out, l);
    out.extend_from_slice(b",\"line\":\"");
    match std::str::from_utf8(&l.text) {
        Ok(text) => push_json_text(out, text),
        Err(_) => push_json_text(out, &String::from_utf8_lossy(&l.text)),
    }
    out.push(b'"');
    if l.partial {
        out.extend_from_slice(b",\"partial\":true");
    }
    if let Some(t) = tail {
        out.extend_from_slice(t);
    }
    out.extend_from_slice(b"}\n");
}

/// What a line's frame says beside the line: its `level` and `message` where it has them, `match` where context
/// was asked and it is one, `context_cut` where lines before it were let go of for their size.
pub(super) fn write_members(out: &mut Vec<u8>, l: &Ln) {
    let own;
    let (level, message, unsearched) = match &l.said {
        Some(said) => (&said.level, &said.message, said.unsearched),
        None => {
            own = summarize(&l.text);
            (&own.level, &own.message, false)
        }
    };
    for (key, value) in [
        (&b",\"level\":"[..], level),
        (&b",\"message\":"[..], message),
    ] {
        if let Some(v) = value {
            out.extend_from_slice(key);
            let _ = serde_json::to_writer(&mut *out, v);
        }
    }
    if unsearched {
        out.extend_from_slice(b",\"unsearched\":true");
    } else if l.matched {
        out.extend_from_slice(b",\"match\":true");
    }
    if l.cut {
        out.extend_from_slice(b",\"context_cut\":true");
    }
}

/// A `started`, `exited` or `gap` frame.
#[derive(Serialize)]
pub(super) struct EventFrame<'a> {
    pub(super) r#type: &'static str,
    pub(super) t: String,
    pub(super) job: &'a str,
    pub(super) run: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) code: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) signal: Option<i32>,
    /// A `gap`'s size; absent when it is not known.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) mark: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) scope: Option<&'a str>,
}
