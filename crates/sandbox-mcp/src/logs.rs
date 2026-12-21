//! What one `logs` answer is worth keeping.
//!
//! The endpoint's answer is NDJSON: line frames, event frames and `{"cursor"}` frames (ADR 0005, "Logs"). A cursor
//! frame "names exactly what the batch gave": a client counts a line once the frame after it arrived. So a page keeps
//! frames only up to the last cursor frame it saw, and hands that cursor back; frames after it (a batch cut short by
//! the page's size, the follow deadline or a broken connection) are dropped, and the next call, resumed from the
//! cursor, is given them again. That is the whole of "no gap and no duplicate across a reconnect".

use serde_json::{Map, Value, json};

/// The committed part of an answer.
#[derive(Debug, Default, PartialEq)]
pub struct Page {
    /// Line frames: `t`, `name`, `run`, `stream`, `offset`, `line`, and `partial` when the line is a part.
    pub lines: Vec<Value>,
    /// Event frames: `started`, `gap` (with `bytes`) and `exited` (with `code` and maybe `signal`).
    pub events: Vec<Value>,
    /// Where the next call resumes: the last cursor frame, else the one the call was resumed from.
    pub cursor: Option<String>,
    /// The size of the committed lines' text.
    pub bytes: usize,
    /// The committed line frames the endpoint sent, those the run filter dropped included: what its `limit` counts.
    pub read: usize,
}

/// Frames in, a [`Page`] out.
pub struct Collector {
    page: Page,
    run: Option<u64>,
    pending_lines: Vec<Value>,
    pending_events: Vec<Value>,
    pending_bytes: usize,
    pending_read: usize,
}

impl Collector {
    /// `resume` is the cursor the request carried: it stays the answer's cursor until a frame moves it, so a
    /// call that heard nothing new does not lose its place. `run` keeps only that run's lines and events (the
    /// cursor still moves past the rest: they were read, and filtered out on purpose).
    pub fn new(resume: Option<String>, run: Option<u64>) -> Self {
        Self {
            page: Page {
                cursor: resume,
                ..Page::default()
            },
            run,
            pending_lines: Vec::new(),
            pending_events: Vec::new(),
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
            self.page.lines.append(&mut self.pending_lines);
            self.page.events.append(&mut self.pending_events);
            self.page.bytes += std::mem::take(&mut self.pending_bytes);
            self.page.read += std::mem::take(&mut self.pending_read);
            self.page.cursor = Some(c.to_string());
        } else if obj.contains_key("event") {
            if self.wanted(obj) {
                self.pending_events.push(frame);
            }
        } else if let Some(line) = obj.get("line") {
            self.pending_read += 1;
            if self.wanted(obj) {
                self.pending_bytes += line.as_str().map_or(0, str::len);
                self.pending_lines.push(frame);
            }
        } else if !obj.is_empty() {
            return Err(format!(
                "a logs frame that is none of line, event, cursor: {frame}"
            ));
        }
        // `{}` is a heartbeat.
        Ok(())
    }

    fn wanted(&self, obj: &Map<String, Value>) -> bool {
        self.run
            .is_none_or(|r| obj.get("run").and_then(Value::as_u64) == Some(r))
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
        json!({
            "scope": scope,
            "lines": self.lines,
            "events": self.events,
            "cursor": self.cursor,
            "more": more,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn line(run: u64, n: u64) -> Value {
        json!({"t": "2026-01-01T00:00:00.000000000Z", "name": "web", "run": run, "stream": "stdout", "offset": n, "line": format!("l{n}")})
    }

    fn feed(c: &mut Collector, frames: Vec<Value>) {
        for f in frames {
            c.push(f).unwrap();
        }
    }

    #[test]
    fn frames_after_the_last_cursor_are_dropped_so_a_resume_repeats_nothing_and_misses_nothing() {
        let mut c = Collector::new(None, None);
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
        assert_eq!(page.lines, vec![line(1, 0), line(1, 3)]);
        assert_eq!(page.cursor.as_deref(), Some("c1"));
    }

    #[test]
    fn a_page_that_heard_nothing_keeps_the_cursor_it_was_resumed_from() {
        let mut c = Collector::new(Some("c0".into()), None);
        feed(&mut c, vec![json!({}), json!({}), line(1, 0)]);
        let page = c.finish();
        assert!(page.lines.is_empty());
        assert_eq!(page.cursor.as_deref(), Some("c0"));
    }

    #[test]
    fn a_gap_event_is_kept_with_its_byte_count_and_in_its_own_list() {
        let mut c = Collector::new(None, None);
        feed(
            &mut c,
            vec![
                json!({"event": "gap", "name": "web", "run": 1, "bytes": 77}),
                line(1, 77),
                json!({"cursor": "c1"}),
            ],
        );
        let page = c.finish();
        assert_eq!(page.events[0]["bytes"], 77);
        assert_eq!(page.lines.len(), 1);
    }

    #[test]
    fn a_run_filter_drops_other_runs_but_the_cursor_moves_past_them() {
        let mut c = Collector::new(None, Some(2));
        feed(
            &mut c,
            vec![line(1, 0), line(2, 0), json!({"cursor": "c1"})],
        );
        let page = c.finish();
        assert_eq!(page.lines, vec![line(2, 0)]);
        assert_eq!(page.cursor.as_deref(), Some("c1"));
        // The endpoint's `limit` counted both lines, so both decide whether there is more to read.
        assert_eq!(page.read, 2);
    }

    #[test]
    fn the_size_counts_committed_text_only() {
        let mut c = Collector::new(None, None);
        feed(&mut c, vec![line(1, 0)]);
        assert!(!c.full(1));
        feed(&mut c, vec![json!({"cursor": "c"})]);
        assert!(c.full(2));
        assert!(!c.full(3));
    }

    #[test]
    fn a_frame_of_no_known_kind_is_an_error_not_a_skip() {
        let mut c = Collector::new(None, None);
        assert!(c.push(json!({"unexpected": 1})).is_err());
        assert!(c.push(json!([1])).is_err());
    }
}
