//! The bytes of the one log (format 4): segment names, the segment header, the record header and their CRC32C.

/// The segment size, measured: a segment at least this long is finished.
pub const SEGMENT: u64 = 256 << 10;
/// Bytes of a segment header.
pub const HEADER: usize = 40;
/// Bytes of a record header, and the room a caller of `Writer::append` leaves before the bytes it read.
pub const RECORD: usize = 12;
/// The most bytes of one record: one read of a pipe.
pub const RECORD_MAX: usize = 64 << 10;

const MAGIC: [u8; 4] = *b"LOG4";
const VERSION: u32 = 4;
const PREFIX: &str = "seg.";

/// Which pipe a record was read from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stream {
    Stdout = 0,
    Stderr = 1,
}

/// What a segment header says, once it checks.
#[derive(Clone, Copy, Debug)]
pub(super) struct Head {
    /// The text offset of its first record.
    pub off: u64,
    /// Unix microseconds its records' times are counted from.
    pub base: u64,
    /// Whether each stream was mid-line before it.
    pub mid: [bool; 2],
}

/// What a record's header says, once header and bytes check.
#[derive(Clone, Copy, Debug)]
pub(super) struct Record {
    pub stream: Stream,
    pub len: usize,
    pub time: u64,
}

pub(super) fn name(number: u64) -> String {
    format!("{PREFIX}{number:016x}")
}

/// The number of a segment's name; `None` for any other name.
pub(super) fn number(name: &[u8]) -> Option<u64> {
    let hex = name.strip_prefix(PREFIX.as_bytes())?;
    if hex.len() != 16 || !hex.iter().all(|c| matches!(c, b'0'..=b'9' | b'a'..=b'f')) {
        return None;
    }
    u64::from_str_radix(std::str::from_utf8(hex).ok()?, 16).ok()
}

fn at<const N: usize>(b: &[u8], i: usize) -> Option<[u8; N]> {
    b.get(i..)?.first_chunk().copied()
}

pub(super) fn header(number: u64, off: u64, base: u64, mid: [bool; 2]) -> [u8; HEADER] {
    let mut h = [0; HEADER];
    h[..4].copy_from_slice(&MAGIC);
    h[4..8].copy_from_slice(&VERSION.to_le_bytes());
    h[8..16].copy_from_slice(&number.to_le_bytes());
    h[16..24].copy_from_slice(&off.to_le_bytes());
    h[24..32].copy_from_slice(&base.to_le_bytes());
    h[32] = u8::from(mid[0]);
    h[33] = u8::from(mid[1]);
    let crc = crc32c::crc32c(&h[..36]);
    h[36..].copy_from_slice(&crc.to_le_bytes());
    h
}

/// The header of segment `number`, from the segment's first bytes; `None` when it has none that checks.
pub(super) fn judge_header(b: &[u8], number: u64) -> Option<Head> {
    let h = b.first_chunk::<HEADER>()?;
    if at(h, 0)? != MAGIC
        || u32::from_le_bytes(at(h, 4)?) != VERSION
        || u64::from_le_bytes(at(h, 8)?) != number
        || u32::from_le_bytes(at(h, 36)?) != crc32c::crc32c(&h[..36])
    {
        return None;
    }
    Some(Head {
        off: u64::from_le_bytes(at(h, 16)?),
        base: u64::from_le_bytes(at(h, 24)?),
        mid: [h[32] != 0, h[33] != 0],
    })
}

fn record_crc(number: u64, off: u64, time: u64, stream: Stream, data: &[u8]) -> u32 {
    let mut h = [0; 29];
    h[..8].copy_from_slice(&number.to_le_bytes());
    h[8..16].copy_from_slice(&off.to_le_bytes());
    h[16..24].copy_from_slice(&time.to_le_bytes());
    h[24] = stream as u8;
    // At most `RECORD_MAX`.
    h[25..].copy_from_slice(&(data.len() as u32).to_le_bytes());
    crc32c::crc32c_append(crc32c::crc32c(&h), data)
}

/// Write the header of the record `frame[RECORD..]` into `frame[..RECORD]`. The caller holds the record to
/// 1 to `RECORD_MAX` bytes and `time - base` to 40 bits.
pub(super) fn record(
    frame: &mut [u8],
    number: u64,
    off: u64,
    base: u64,
    time: u64,
    stream: Stream,
) {
    let (head, data) = frame.split_at_mut(RECORD);
    head[0] = 0x80 | stream as u8;
    head[1..3].copy_from_slice(&((data.len() - 1) as u16).to_le_bytes());
    head[3..8].copy_from_slice(&(time - base).to_le_bytes()[..5]);
    head[8..].copy_from_slice(&record_crc(number, off, time, stream, data).to_le_bytes());
}

/// Bytes of the record at the start of `b`, header and all, once its header is there to say.
pub(super) fn record_size(b: &[u8]) -> Option<usize> {
    let h = b.first_chunk::<RECORD>()?;
    Some(RECORD + 1 + usize::from(u16::from_le_bytes(at(h, 1)?)))
}

/// The record at the start of `b`, expected at text offset `off` of segment `number`; `None` when nothing that
/// checks is there.
pub(super) fn judge_record(b: &[u8], number: u64, off: u64, base: u64) -> Option<Record> {
    let h = b.first_chunk::<RECORD>()?;
    let stream = match h[0] {
        0x80 => Stream::Stdout,
        0x81 => Stream::Stderr,
        _ => return None,
    };
    let len = usize::from(u16::from_le_bytes(at(h, 1)?)) + 1;
    let data = b.get(RECORD..RECORD + len)?;
    let mut delta = [0; 8];
    delta[..5].copy_from_slice(&h[3..8]);
    let time = base.checked_add(u64::from_le_bytes(delta))?;
    (u32::from_le_bytes(at(h, 8)?) == record_crc(number, off, time, stream, data))
        .then_some(Record { stream, len, time })
}
