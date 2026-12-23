//! What one `logs` answer is worth keeping.
//!
//! The endpoint's answer is NDJSON: entry frames (each with a `type`) and `{"cursor"}` frames (ADR 0005, "Logs"). A cursor
//! frame "names exactly what the batch gave": a client counts a line once the frame after it arrived. So a page keeps
//! frames only up to the last cursor frame it saw, and hands that cursor back; frames after it (a batch cut short by
//! the page's size, the follow deadline or a broken connection) are dropped, and the next call, resumed from the
//! cursor, is given them again. That is the whole of "no gap and no duplicate across a reconnect".

use serde_json::{Value, json};

/// The committed part of an answer.
#[derive(Debug, Default, PartialEq)]
pub struct Page {
    /// The entry frames in the order they came: `line` (`t`, `job`, `run`, `stream`, `offset`, `line`, and `partial` when
    /// the line is a part), `started`, `gap` (with `bytes`) and `exited` (with `code` and maybe `signal`).
    pub entries: Vec<Value>,
    /// Where the next call resumes: the last cursor frame, else the one the call was resumed from.
    pub cursor: Option<String>,
    /// The size of the committed lines' text.
    pub bytes: usize,
    /// The committed line frames: what the endpoint's `limit` counts.
    pub read: usize,
    /// The endpoint said it ended early with more to give (a search out of time).
    pub more: bool,
    /// Lines a search left out for their size, as the committed frames count them.
    pub skipped_long_lines: u64,
}

/// Frames in, a [`Page`] out.
pub struct Collector {
    page: Page,
    pending: Vec<Value>,
    pending_bytes: usize,
    pending_read: usize,
}

impl Collector {
    /// `resume` is the cursor the request carried: it stays the answer's cursor until a frame moves it, so a
    /// call that heard nothing new does not lose its place.
    pub fn new(resume: Option<String>) -> Self {
        Self {
            page: Page {
                cursor: resume,
                ..Page::default()
            },
            pending: Vec::new(),
            pending_bytes: 0,
            pending_read: 0,
        }
    }

    /// One decoded frame. An `Err` is a frame that is none of the four kinds the endpoint sends.
    pub fn push(&mut self, frame: Value) -> Result<(), String> {
        let Some(obj) = frame.as_object() else {
            return Err(format!("a logs frame that is not an object: {frame}"));
        };
        if let Some(c) = obj.get("cursor") {
            let c = c
                .as_str()
                .ok_or_else(|| format!("a cursor frame without a text cursor: {frame}"))?;
            self.page.entries.append(&mut self.pending);
            self.page.bytes += std::mem::take(&mut self.pending_bytes);
            self.page.read += std::mem::take(&mut self.pending_read);
            self.page.cursor = Some(c.to_string());
            self.page.more = obj.contains_key("more");
            self.page.skipped_long_lines += obj
                .get("skipped_long_lines")
                .and_then(Value::as_u64)
                .unwrap_or(0);
        } else if obj.contains_key("type") {
            if let Some(line) = obj.get("line") {
                self.pending_read += 1;
                self.pending_bytes += line.as_str().map_or(0, str::len);
            }
            self.pending.push(frame);
        } else if !obj.is_empty() {
            return Err(format!(
                "a logs frame that is neither an entry nor a cursor: {frame}"
            ));
        }
        // `{}` is a heartbeat.
        Ok(())
    }

    /// Whether the committed lines reach `max_bytes`: the caller stops reading and resumes from the cursor.
    pub fn full(&self, max_bytes: usize) -> bool {
        self.page.bytes >= max_bytes
    }

    /// The committed page. Whatever followed the last cursor frame is dropped.
    pub fn finish(self) -> Page {
        self.page
    }
}

impl Page {
    /// The tool's result. `more` says a call with the cursor has more to give: the page stopped at its size
    /// or at `limit` lines, not at the end of what exists.
    pub fn into_result(self, scope: &str, more: bool) -> Value {
        let mut result = json!({
            "scope": scope,
            "entries": self.entries,
            "cursor": self.cursor,
            "more": more,
        });
        if self.skipped_long_lines > 0 {
            result["skipped_long_lines"] = self.skipped_long_lines.into();
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn line(run: u64, n: u64) -> Value {
        json!({"type": "line", "t": "2026-01-01T00:00:00.000000000Z", "job": "web", "run": run, "stream": "stdout", "offset": n, "line": format!("l{n}")})
    }

    fn feed(c: &mut Collector, frames: Vec<Value>) {
        for f in frames {
            c.push(f).unwrap();
        }
    }

    #[test]
    fn frames_after_the_last_cursor_are_dropped_so_a_resume_repeats_nothing_and_misses_nothing() {
        let mut c = Collector::new(None);
        feed(
            &mut c,
            vec![
                line(1, 0),
                line(1, 3),
                json!({"cursor": "c1"}),
                json!({}),
                line(1, 6),
                // the connection broke here: this line was never counted
            ],
        );
        let page = c.finish();
        assert_eq!(page.entries, vec![line(1, 0), line(1, 3)]);
        assert_eq!(page.cursor.as_deref(), Some("c1"));
    }

    #[test]
    fn a_page_that_heard_nothing_keeps_the_cursor_it_was_resumed_from() {
        let mut c = Collector::new(Some("c0".into()));
        feed(&mut c, vec![json!({}), json!({}), line(1, 0)]);
        let page = c.finish();
        assert!(page.entries.is_empty());
        assert_eq!(page.cursor.as_deref(), Some("c0"));
    }

    #[test]
    fn a_gap_is_kept_with_its_byte_count_in_its_place() {
        let mut c = Collector::new(None);
        feed(
            &mut c,
            vec![
                json!({"type": "gap", "job": "web", "run": 1, "bytes": 77}),
                line(1, 77),
                json!({"cursor": "c1"}),
            ],
        );
        let page = c.finish();
        assert_eq!(page.entries[0]["bytes"], 77);
        assert_eq!(page.entries[1], line(1, 77));
    }

    #[test]
    fn the_size_counts_committed_text_only() {
        let mut c = Collector::new(None);
        feed(&mut c, vec![line(1, 0)]);
        assert!(!c.full(1));
        feed(&mut c, vec![json!({"cursor": "c"})]);
        assert!(c.full(2));
        assert!(!c.full(3));
    }

    #[test]
    fn a_search_that_ran_out_of_time_says_there_is_more() {
        let mut c = Collector::new(None);
        feed(&mut c, vec![json!({"cursor": "c1", "more": true})]);
        let page = c.finish();
        assert!(page.more);
        assert_eq!(page.cursor.as_deref(), Some("c1"));
    }

    #[test]
    fn lines_left_out_are_counted_by_the_frames_that_committed_them() {
        let mut c = Collector::new(None);
        feed(
            &mut c,
            vec![
                json!({"cursor": "a", "skipped_long_lines": 1}),
                line(1, 0),
                json!({"cursor": "b", "skipped_long_lines": 2}),
            ],
        );
        let out = c.finish().into_result("", false);
        assert_eq!(out["skipped_long_lines"], 3);
        let none = Collector::new(None).finish().into_result("", false);
        assert!(none.get("skipped_long_lines").is_none());
    }

    #[test]
    fn a_frame_of_no_known_kind_is_an_error_not_a_skip() {
        let mut c = Collector::new(None);
        assert!(c.push(json!({"unexpected": 1})).is_err());
        assert!(c.push(json!([1])).is_err());
    }
}
