//! The six levels and the names loggers print them under.

use std::borrow::Cow;

/// A severity, ordered.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Level {
    Trace,
    Debug,
    Info,
    Warn,
    Error,
    Fatal,
}

/// The keys a line's level is read from, in order.
pub(crate) const LEVEL_KEYS: [&str; 9] = [
    "level",
    "severity",
    "lvl",
    "log.level",
    "levelname",
    "loglevel",
    "@level",
    "severity_text",
    "SeverityText",
];

/// The keys a line's message is read from, in order.
pub(crate) const MESSAGE_KEYS: [&str; 5] =
    ["message", "msg", "@message", "fields.message", "event"];

const NAMES: [(Level, &[&str]); 6] = [
    (Level::Trace, &["trace", "trc"]),
    (Level::Debug, &["debug", "dbg"]),
    (
        Level::Info,
        &["info", "information", "informational", "inf", "notice"],
    ),
    (Level::Warn, &["warn", "warning", "wrn"]),
    (Level::Error, &["error", "err", "eror", "severe"]),
    (
        Level::Fatal,
        &[
            "fatal",
            "critical",
            "crit",
            "panic",
            "dpanic",
            "alert",
            "emergency",
            "emerg",
        ],
    ),
];

impl Level {
    pub fn name(self) -> &'static str {
        match self {
            Level::Trace => "trace",
            Level::Debug => "debug",
            Level::Info => "info",
            Level::Warn => "warn",
            Level::Error => "error",
            Level::Fatal => "fatal",
        }
    }

    /// The level a printed name or two-digit number means.
    pub fn parse(s: &str) -> Option<Level> {
        let base = match s.rfind(['+', '-']) {
            Some(i) if i + 1 < s.len() && s[i + 1..].bytes().all(|c| c.is_ascii_digit()) => &s[..i],
            _ => s,
        };
        if let [tens @ b'1'..=b'6', b'0'..=b'9'] = base.as_bytes() {
            if cfg!(feature = "mut_level_numbers_ignored") {
                return None;
            }
            return NAMES.get(usize::from(tens - b'1')).map(|(l, _)| *l);
        }
        NAMES
            .iter()
            .find(|(_, names)| names.iter().any(|n| base.eq_ignore_ascii_case(n)))
            .map(|(l, _)| *l)
    }

    /// What `level` reads as for a printed value: the level's name, or the text itself.
    pub(crate) fn text(printed: Cow<'_, str>) -> Cow<'_, str> {
        match Level::parse(&printed) {
            Some(l) => Cow::Borrowed(l.name()),
            None => printed,
        }
    }

    /// A pattern every line with one of these levels holds in its raw text (absent `\u` escapes).
    pub(crate) fn raw_pattern(want: impl Fn(Level) -> bool) -> String {
        let mut alts = Vec::new();
        for (i, (level, names)) in NAMES.iter().enumerate() {
            if want(*level) {
                alts.extend(names.iter().map(|n| (*n).to_owned()));
                alts.push(format!("{}[0-9]", i + 1));
            }
        }
        format!(
            r#"(?i)(?:level|levelname|lvl|severity|severity_text|severitytext)"[ \t\r\n]*:[ \t\r\n]*"?(?:{})"#,
            alts.join("|")
        )
    }
}
