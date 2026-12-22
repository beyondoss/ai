//! Numbers and times, as a query or a line prints them.

use std::cmp::Ordering;

/// A number in JSON syntax. Whole ones compare exactly.
#[derive(Clone, Copy, Debug, PartialEq)]
#[non_exhaustive]
pub enum Number {
    Int(i128),
    Float(f64),
}

impl Number {
    pub(crate) fn parse(s: &str) -> Option<Number> {
        let b = s.as_bytes();
        let mut i = usize::from(b.first() == Some(&b'-'));
        let digits = |i: &mut usize| {
            let start = *i;
            while b.get(*i).is_some_and(u8::is_ascii_digit) {
                *i += 1;
            }
            *i - start
        };
        let lead = b.get(i) == Some(&b'0');
        let n = digits(&mut i);
        if n == 0 || (lead && n > 1) {
            return None;
        }
        let mut whole = true;
        if b.get(i) == Some(&b'.') {
            i += 1;
            whole = false;
            if digits(&mut i) == 0 {
                return None;
            }
        }
        if matches!(b.get(i), Some(b'e' | b'E')) {
            i += 1;
            whole = false;
            if matches!(b.get(i), Some(b'+' | b'-')) {
                i += 1;
            }
            if digits(&mut i) == 0 {
                return None;
            }
        }
        if i != b.len() {
            return None;
        }
        if whole && let Ok(v) = s.parse() {
            return Some(Number::Int(v));
        }
        s.parse()
            .ok()
            .filter(|f: &f64| f.is_finite())
            .map(Number::Float)
    }

    pub(crate) fn of(n: &serde_json::Number) -> Number {
        if let Some(v) = n.as_i64() {
            Number::Int(v.into())
        } else if let Some(v) = n.as_u64() {
            Number::Int(v.into())
        } else {
            Number::Float(n.as_f64().unwrap_or(f64::MAX))
        }
    }

    pub(crate) fn as_f64(self) -> f64 {
        match self {
            Number::Int(v) => v as f64,
            Number::Float(v) => v,
        }
    }

    pub(crate) fn cmp(self, other: Number) -> Ordering {
        match (self, other) {
            (Number::Int(a), Number::Int(b)) => a.cmp(&b),
            (a, b) => a
                .as_f64()
                .partial_cmp(&b.as_f64())
                .unwrap_or(Ordering::Equal),
        }
    }
}

/// A written time, as the half-open span of milliseconds since the epoch it names: a date is its
/// whole day, `03:02` its whole minute.
pub fn parse_time(s: &str) -> Option<(i64, i64)> {
    let b = s.as_bytes();
    let num = |from: usize, len: usize| -> Option<i64> {
        let part = b.get(from..from + len)?;
        part.iter().try_fold(0i64, |n, c| {
            c.is_ascii_digit().then(|| n * 10 + i64::from(c - b'0'))
        })
    };
    let is = |at: usize, c: u8| b.get(at) == Some(&c);
    let (y, m, d) = (num(0, 4)?, num(5, 2)?, num(8, 2)?);
    if !is(4, b'-') || !is(7, b'-') || !(1..=12).contains(&m) || d < 1 || d > month_days(y, m) {
        return None;
    }
    let mut at = 10;
    let mut ms = days_from_civil(y, m, d) * 86_400_000;
    let mut span = 86_400_000;
    if matches!(b.get(at), Some(b'T' | b't')) {
        let (h, min) = (num(11, 2)?, num(14, 2)?);
        if !is(13, b':') || h > 23 || min > 59 {
            return None;
        }
        ms += h * 3_600_000 + min * 60_000;
        span = 60_000;
        at = 16;
        if is(at, b':') {
            let sec = num(at + 1, 2)?;
            if sec > 60 {
                return None;
            }
            ms += sec * 1000;
            span = 1000;
            at += 3;
            if is(at, b'.') {
                at += 1;
                let mut scale = 100;
                let start = at;
                while let Some(c) = b.get(at).filter(|c| c.is_ascii_digit()) {
                    // Digits past the millisecond are below what a line's time holds.
                    ms += i64::from(c - b'0') * scale;
                    scale /= 10;
                    at += 1;
                }
                if at == start {
                    return None;
                }
                span = 1;
            }
        }
        match b.get(at) {
            Some(b'Z' | b'z') => at += 1,
            Some(&sign @ (b'+' | b'-')) => {
                let (h, min) = (num(at + 1, 2)?, num(at + 4, 2)?);
                if !is(at + 3, b':') || h > 23 || min > 59 {
                    return None;
                }
                let off = h * 3_600_000 + min * 60_000;
                ms -= if sign == b'+' { off } else { -off };
                at += 6;
            }
            _ => {}
        }
    }
    (at == b.len()).then_some((ms, ms + span))
}

fn month_days(y: i64, m: i64) -> i64 {
    match m {
        4 | 6 | 9 | 11 => 30,
        2 if y % 4 == 0 && (y % 100 != 0 || y % 400 == 0) => 29,
        2 => 28,
        _ => 31,
    }
}

/// Days from 1970-01-01 (Howard Hinnant's `days_from_civil`).
fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let doy = (153 * ((m + 9) % 12) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}
