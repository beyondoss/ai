//! The wall clock, as the job log stamps and says it.

/// The unix time now, in nanoseconds.
pub(crate) fn now_ns() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX))
}

/// `ns` unix nanoseconds as RFC 3339 UTC with nine fractional digits (a log line's `t`).
pub(crate) fn rfc3339(ns: u64) -> String {
    crate::rest::fsops::rfc3339(
        i64::try_from(ns / 1_000_000_000).unwrap_or(0),
        i64::try_from(ns % 1_000_000_000).unwrap_or(0),
    )
}
