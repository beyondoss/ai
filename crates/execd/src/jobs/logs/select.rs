//! Selection: whether a line counts. `query=` is `logs_query` (`crates/logs-query/RULES.md`).

use super::lines::STREAMS;
use logs_query::{Meta, ParseError, Query, Summary};

/// What the query asks to see: which runs and streams, and which of their lines.
pub(super) struct Want {
    pub(super) names: Vec<String>,
    pub(super) run: Option<u64>,
    pub(super) stream: [bool; 2],
    /// The query as written, and parsed.
    pub(super) query: Option<(String, logs_query::Query)>,
    pub(super) context: u64,
    /// The read is counted and not shown: it takes turns as a search does.
    pub(super) counted: bool,
}

impl Want {
    /// Whether the read takes a search's turn and time budget.
    pub(super) fn searches(&self) -> bool {
        self.query.is_some() || self.counted
    }

    /// Whether the query takes the line of `job`'s `run` on stream `s`, read at `ns`: its exact bytes and its
    /// facts. With no query every line does. `None`: it does not; else the line's `level` and `message`, where
    /// deciding read them.
    pub(super) fn keep(
        &self,
        job: &str,
        run: u64,
        s: usize,
        ns: u64,
        text: &[u8],
    ) -> Option<Option<Summary>> {
        let Some((_, q)) = &self.query else {
            return Some(None);
        };
        let meta = Meta {
            job,
            run,
            stream: STREAMS[s],
            time_ms: i64::try_from(ns / 1_000_000).unwrap_or(i64::MAX),
        };
        q.find(text, &meta)
    }
}

/// The query as written and parsed; `None` for none.
pub(super) fn parse(text: Option<&str>) -> Result<Option<(String, Query)>, ParseError> {
    let Some(text) = text.filter(|t| !t.is_empty()) else {
        return Ok(None);
    };
    logs_query::parse(text).map(|q| Some((text.to_owned(), q)))
}
