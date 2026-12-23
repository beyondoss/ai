//! `since` and `until` as written: how long ago (`30s`, `10m`, `2h`, `7d`) or an RFC 3339 time, resolved once
//! against the time the request arrived. What a range holds is `execd_jobs::logs` ([`time_floor`],
//! [`time_ceil`], [`in_span`]).
//!
//! [`time_floor`]: execd_jobs::logs::time_floor
//! [`time_ceil`]: execd_jobs::logs::time_ceil
//! [`in_span`]: execd_jobs::logs::in_span

/// The two ends asked for, in unix nanoseconds.
pub(super) struct Range {
    since: Option<u64>,
    until: Option<u64>,
}

impl Range {
    pub fn parse(since: Option<&str>, until: Option<&str>, now: u64) -> Result<Self, String> {
        let one = |name: &str, text: Option<&str>| {
            text.filter(|t| !t.is_empty())
                .map(|t| {
                    time(t, now).ok_or_else(|| {
                        format!("{name} is how long ago (30s, 10m, 2h, 7d) or an RFC 3339 time")
                    })
                })
                .transpose()
        };
        Ok(Self {
            since: one("since", since)?,
            until: one("until", until)?,
        })
    }

    /// `[since, until]` as a cursor carries them (0 and `u64::MAX` for none), unless nothing could be in it.
    pub fn resolved(&self) -> Result<[u64; 2], &'static str> {
        let (since, until) = (self.since.unwrap_or(0), self.until.unwrap_or(u64::MAX));
        if since >= until {
            return Err("the range is empty: since is not before until");
        }
        Ok([since, until])
    }
}

fn time(text: &str, now: u64) -> Option<u64> {
    let unit = match text.as_bytes().last()? {
        b's' => Some(1),
        b'm' => Some(60),
        b'h' => Some(3600),
        b'd' => Some(86_400),
        _ => None,
    };
    if let Some(unit) = unit {
        let n: u64 = digits(&text[..text.len() - 1])?;
        let ago = n.saturating_mul(unit).saturating_mul(1_000_000_000);
        // 0 means "no bound" to a cursor: nothing is timed there.
        return Some(now.saturating_sub(ago).max(1));
    }
    rfc3339(text)
}

fn digits(s: &str) -> Option<u64> {
    (!s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()))
        .then(|| s.parse().ok())
        .flatten()
}

/// An RFC 3339 time with its zone, to the nanosecond: a line's `t` given back means that line's time.
fn rfc3339(text: &str) -> Option<u64> {
    let b = text.as_bytes();
    let zoned = matches!(b.last(), Some(b'Z' | b'z'))
        || b.len() > 6 && matches!(b[b.len() - 6], b'+' | b'-');
    if !text.is_ascii() || b.len() < 20 || !matches!(b[10], b'T' | b't') || !zoned {
        return None;
    }
    // The fraction is read here: the calendar parser holds milliseconds.
    let (mut whole, mut nanos) = (text.to_string(), 0);
    if b[19] == b'.' {
        let len = b[20..].iter().take_while(|c| c.is_ascii_digit()).count();
        if len == 0 {
            return None;
        }
        let kept = &text[20..20 + len.min(9)];
        nanos = digits(kept)? * 10u64.pow(9 - u32::try_from(kept.len()).ok()?);
        whole.replace_range(19..20 + len, "");
    }
    let (ms, _) = logs_query::parse_time(&whole)?;
    let ns = u64::try_from(ms).ok()?.checked_mul(1_000_000)? + nanos;
    (ns > 0).then_some(ns)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn a_time_is_how_long_ago_or_rfc_3339_to_the_nanosecond() {
        let now = 1_000_000_000_000_000_000;
        assert_eq!(time("10m", now), Some(now - 600_000_000_000));
        assert_eq!(time("2h", now), Some(now - 7_200_000_000_000));
        let t = 1_700_000_000_123_456_789;
        assert_eq!(time(&crate::times::rfc3339(t), now), Some(t));
        assert_eq!(
            time("2023-11-14T23:13:20+01:00", now),
            Some(1_700_000_000_000_000_000)
        );
        for bad in [
            "",
            "m",
            "10",
            "-1m",
            "1w",
            "2023-11-14",
            "2023-11-14T22:13:20",
            "x10s",
        ] {
            assert_eq!(time(bad, now), None, "{bad}");
        }
        let empty = Range::parse(Some("1m"), Some("2m"), now).unwrap();
        assert!(empty.resolved().is_err());
    }
}
