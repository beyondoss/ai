//! `GET /v1/logs/fields` and `POST /v1/logs/aggregations` (DESIGN.md "Logs"): which fields the lines have, and
//! counts of them over time. Both are [`logs_query`]'s [`FieldCatalog`] and [`Aggregator`] as a sink of the one
//! reader ([`Answer`]): each line is counted as the reader gives it, borrowed, and no text of it is written.
//!
//! What the query takes, the order, the cursor and what a search leaves out are the reader's, so a count is that
//! of the lines `GET /v1/logs` gives for the same filters. A line given in parts is one line, counted at its first
//! part, and its fields are not read: `unread_long_lines` says how many such lines wanted them. A counted read is a search's: it takes the turn, query
//! or none, holds it to its end, and reads for [`TURNS`] budgets. One that is not whole ([`insight_step`]) says
//! `more: true`, the `cursor` to count the rest from and `counted_until`, the time of the newest line counted.
//! Nothing is written to disk, and what is held is what [`logs_query`] caps.

use bytes::Bytes;
use execd_jobs::logs::{InsightStep, insight_step};
use logs_query::{
    AggRequest, AggResult, Aggregator, Calculation, FieldCatalog, Fields, GROUP_BYTES, MAX_FIELDS,
    Meta, Op as CalcOp, TOP, VALUE_BYTES, parse_time,
};
use serde::Deserialize;
use serde_json::{Map, Value, json};
use tokio::sync::mpsc;

use super::logs::{Gathered, ended, form_query, gather, number, reader, scope_of};
use super::{ApiError, Call, Op, Query, decode, held, read_body};
use crate::LogsQuery;
use crate::exec::Cut;
use crate::http::{self, Resp};
use crate::jobs::logs::{Answer, Commit, Entry, Failure};

/// How many searches' time budgets one answer reads for before it gives what it has counted.
// PLACEHOLDER: row 15 of the logs design (search limits, measured in the smallest sandbox) sets it, with
// `SEARCH_BUDGET`.
const TURNS: u32 = 10;

/// The longest name a chart takes for a `field` or a breakdown: the longest the field list gives. An answer writes
/// them again in every series.
const NAME_BYTES: usize = VALUE_BYTES;
/// A byte of a string is at most this many bytes of JSON.
const ESCAPED: usize = 6;
/// What an answer of either kind says around its lists: the cursor, the times, what was capped.
const AROUND: usize = 8 << 10;
/// The most a field list can be: every field, its name and its commonest values as long as they may be.
const FIELDS_MOST: usize =
    AROUND + MAX_FIELDS * (ESCAPED * VALUE_BYTES + 128 + TOP * (ESCAPED * VALUE_BYTES + 48));

pub(crate) async fn serve(call: Call, op: Op) -> Resp {
    let line = http::Line::new("job", "true");
    let out = match op {
        Op::LogsFields => fields(&call).await,
        _ => aggregations(call).await,
    };
    let resp = out.unwrap_or_else(ApiError::into_resp);
    line.done(resp.status().as_u16(), "answered");
    resp
}

/// What a read's lines are counted into. An enum, not a type parameter of the sink: each sink type is a copy of
/// the whole reader in the binary.
enum Counts {
    Fields(Box<FieldCatalog>),
    Chart(Box<Aggregator>),
}

impl Counts {
    fn line(&mut self, line: &[u8], meta: &Meta<'_>) {
        match self {
            Self::Fields(c) => c.add(line),
            Self::Chart(a) => a.add(line, meta),
        }
    }

    /// A line over a part, of which only its facts and `level` are known. Whether the count wanted more of it.
    fn unread(&mut self, meta: &Meta<'_>, level: Option<&str>) -> bool {
        match self {
            Self::Fields(_) => true,
            Self::Chart(a) => a.add_unread(meta, level),
        }
    }
}

/// The sink of one counted answer.
pub(super) struct Tally {
    caller: mpsc::Sender<Bytes>,
    into: Counts,
    /// A cursor followed the last entry; a commit said the read stopped early.
    placed: bool,
    more: bool,
    cursor: Option<String>,
    skipped: u64,
    /// Lines over a part whose fields the count wanted.
    unread: u64,
    /// The time of the newest line counted, and of the newest output dropped before it could be: 0 for none.
    until: u64,
    reaches_from: u64,
    /// The place its count holds ([`held`]), here so that it is held while the reader's task runs.
    room: Option<held::Room>,
    /// Line bytes since the last hand.
    pending: usize,
    failed: Option<Failure>,
}

impl Answer for Tally {
    fn entry(&mut self, e: &Entry<'_>) {
        self.placed = false;
        if e.kind == "gap" {
            self.reaches_from = self.reaches_from.max(e.ns);
        }
        // A line is counted once, at its first part.
        let Some(line) = e.line.as_deref().filter(|_| !e.continued) else {
            return;
        };
        let meta = Meta {
            job: e.job,
            run: e.run,
            stream: e.stream.unwrap_or_default(),
            time_ms: i64::try_from(e.ns / 1_000_000).unwrap_or(i64::MAX),
        };
        if e.partial {
            self.unread += u64::from(self.into.unread(&meta, e.level));
        } else {
            self.into.line(line.as_bytes(), &meta);
        }
        self.until = self.until.max(e.ns);
        self.pending += line.len();
    }

    fn shows(&self) -> bool {
        false
    }

    fn commit(&mut self, c: Commit) {
        if c.cursor.is_some() {
            self.cursor = c.cursor;
            self.placed = true;
        }
        self.more |= c.more;
        self.skipped += c.skipped_long_lines;
    }

    fn fail(&mut self, f: Failure) {
        self.failed = Some(f);
    }

    fn held(&self) -> usize {
        // At least one once there is something to commit, so that a batch of empty lines is committed too.
        self.pending + usize::from(!self.placed)
    }

    async fn hand(&mut self, _: bool) -> Result<(), Cut> {
        self.pending = 0;
        Ok(())
    }

    fn caller(&self) -> mpsc::Sender<Bytes> {
        self.caller.clone()
    }

    // A count is never a follow.
    async fn quiet(&mut self) -> Result<(), Cut> {
        std::future::pending().await
    }

    fn beat(&mut self) {}
}

/// The members every answer of this kind has, and those only one that is not whole has.
struct Counted {
    rest: Option<String>,
    until: u64,
    reaches_from: u64,
    skipped: u64,
    unread: u64,
}

impl Counted {
    fn say(self, doc: &mut Map<String, Value>) {
        let time = |ns: u64| (ns > 0).then(|| crate::stamp::rfc3339(ns));
        doc.insert("reaches_from".into(), json!(time(self.reaches_from)));
        if self.skipped > 0 {
            doc.insert("skipped_long_lines".into(), json!(self.skipped));
        }
        if self.unread > 0 {
            doc.insert("unread_long_lines".into(), json!(self.unread));
        }
        if let Some(cursor) = self.rest {
            doc.insert("more".into(), json!(true));
            doc.insert("cursor".into(), json!(cursor));
            doc.insert("counted_until".into(), json!(time(self.until)));
        }
    }
}

/// Count what `query` reads into `into`, until it is all read or time is up.
async fn count(
    call: &Call,
    query: LogsQuery,
    into: Counts,
) -> Result<(Counts, Counted, held::Room), ApiError> {
    let mut reader = reader(call, query)?;
    // The one count's place, held until the answer is made. Its room it takes when it has counted ([`take`]):
    // nothing of the answer exists before.
    let place = held::counting().await?;
    reader.count(TURNS);
    let sink = gather(reader, false, |caller| {
        Gathered::Count(Box::new(Tally {
            caller,
            into,
            placed: false,
            more: false,
            cursor: None,
            skipped: 0,
            unread: 0,
            until: 0,
            reaches_from: 0,
            room: Some(place),
            pending: 0,
            failed: None,
        }))
    })
    .await?;
    let Gathered::Count(tally) = sink else {
        return Err(ApiError::new(500, "internal_error", "the logs read failed"));
    };
    let tally = *tally;
    // Before the step is asked: a read that failed is its error, cursor or none. A counted read holds its turn to
    // its end, so it is busy only before it has counted anything.
    if let Some(f) = tally.failed {
        return Err(ended(f));
    }
    let rest = match insight_step(tally.placed, tally.more) {
        InsightStep::Complete => None,
        InsightStep::Partial => tally.cursor,
        InsightStep::Broken => {
            return Err(ApiError::new(
                500,
                "internal_error",
                "the logs read ended without a cursor for its last lines",
            ));
        }
    };
    let counted = Counted {
        rest,
        until: tally.until,
        reaches_from: tally.reaches_from,
        skipped: tally.skipped,
        unread: tally.unread,
    };
    let room = tally.room.unwrap_or_else(held::Room::none);
    Ok((tally.into, counted, room))
}

/// The room of an answer of at most `most` bytes, taken when what was counted has been made into its result, which
/// is small: a count that waits holds that, not what it counted with.
async fn take(room: &mut held::Room, most: usize) -> Result<(), ApiError> {
    room.take(u32::try_from(most.div_ceil(1 << 10)).unwrap_or(u32::MAX))
        .await
}

async fn fields(call: &Call) -> Result<Resp, ApiError> {
    let raw = call.parts.uri.query().map(form_query);
    let (q, names) = Query::parse_repeating(
        raw.as_deref(),
        &[
            "scope",
            "all_scopes",
            "job",
            "run",
            "stream",
            "since",
            "until",
            "query",
            "cursor",
        ],
        "job",
    )?;
    let text = |k: &str| q.get(k).filter(|v| !v.is_empty()).map(str::to_owned);
    let query = LogsQuery {
        scope: scope_of(call, &q)?,
        names,
        run: number(&q, "run")?,
        stream: text("stream"),
        query: text("query"),
        since: text("since"),
        until: text("until"),
        cursor: text("cursor"),
        ..LogsQuery::default()
    };
    let into = Counts::Fields(Box::default());
    let (into, counted, mut room) = count(call, query, into).await?;
    let found = match into {
        Counts::Fields(catalog) => Some(catalog.finish()),
        Counts::Chart(_) => None,
    };
    take(&mut room, FIELDS_MOST).await?;
    let mut doc = found.map(fields_doc).unwrap_or_default();
    counted.say(&mut doc);
    answer(call, doc, room).await
}

/// The document, holding of `room` what it takes until it has left.
async fn answer(
    call: &Call,
    doc: Map<String, Value>,
    mut room: held::Room,
) -> Result<Resp, ApiError> {
    let body = Value::Object(doc).to_string().into_bytes();
    // The room was taken for the most the lists can be. The cursor names runs, and has no such most.
    room.cover(body.len()).await?;
    Ok(held::send(call, body, 0, room))
}

/// The most a chart of at most `groups` groups over `buckets` buckets can be.
fn chart_most(request: &AggRequest, groups: usize, buckets: usize) -> usize {
    let group: usize = request
        .breakdowns
        .iter()
        .map(|name| ESCAPED * (name.len() + GROUP_BYTES) + 8)
        .sum();
    // No calculation is `count`.
    let fields = request
        .calculations
        .iter()
        .map(|c| c.field.as_ref().map_or(0, |f| ESCAPED * f.len()));
    let written = fields
        .map(|f| 200 + f + group)
        .sum::<usize>()
        .max(200 + group);
    let series = request.calculations.len().max(1) * groups;
    // A time is 23 bytes, a number and its comma at most 25.
    AROUND + buckets * 23 + groups * written + series * buckets * 25
}

fn fields_doc(found: Fields) -> Map<String, Value> {
    let fields: Vec<Value> = found
        .fields
        .into_iter()
        .map(|f| {
            let values: Vec<Value> = f
                .values
                .into_iter()
                .map(|(value, count)| json!({ "value": value, "count": count }))
                .collect();
            json!({
                "name": f.name,
                "type": f.kind.name(),
                "count": f.count,
                "values": values,
                "capped": f.capped,
            })
        })
        .collect();
    let mut doc = Map::new();
    doc.insert("fields".into(), Value::Array(fields));
    doc.insert("capped".into(), json!(found.capped));
    doc
}

/// The history API's request (`POST /v1/logs/aggregations`), without the members that name whose logs: here the
/// address does.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Chart {
    start: String,
    end: String,
    granularity: Option<u64>,
    query: Option<String>,
    #[serde(default)]
    calculations: Option<Vec<Calc>>,
    #[serde(default)]
    breakdowns: Option<Vec<String>>,
    /// The `cursor` of an answer that was not whole.
    cursor: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Calc {
    op: String,
    field: Option<String>,
}

/// An RFC 3339 time with its zone, in milliseconds.
fn instant(name: &str, text: &str) -> Result<i64, ApiError> {
    let b = text.as_bytes();
    let zoned = b.len() >= 20
        && matches!(b[10], b'T' | b't')
        && (matches!(b.last(), Some(b'Z' | b'z')) || matches!(b[b.len() - 6], b'+' | b'-'));
    zoned
        .then(|| parse_time(text))
        .flatten()
        .map(|t| t.0)
        .ok_or_else(|| ApiError::invalid_request(format!("`{name}` is an RFC 3339 time")))
}

/// `2026-12-22T10:00:00Z`, as the history API writes a time.
fn seconds(ms: i64) -> String {
    let mut t = super::fsops::rfc3339(ms.div_euclid(1000), 0);
    t.truncate(19);
    t.push('Z');
    t
}

async fn aggregations(mut call: Call) -> Result<Resp, ApiError> {
    let body = read_body(&mut call).await?;
    let chart: Chart = decode(&body)?;
    let q = Query::parse(call.parts.uri.query(), &["scope", "all_scopes"])?;
    let scope = scope_of(&call, &q)?;
    let start_ms = instant("start", &chart.start)?;
    // The reader holds lines to the window exactly; the aggregator counts in whole milliseconds, so an end part
    // way into one is rounded up.
    let end_ms = instant("end", &chart.end)? + i64::from(past_millisecond(&chart.end));
    let calculations = chart
        .calculations
        .unwrap_or_default()
        .into_iter()
        .map(|c| {
            let op = CalcOp::parse(&c.op)
                .ok_or_else(|| ApiError::invalid_request("unknown calculation `op`"))?;
            let field = c.field.filter(|f| !f.is_empty());
            Ok(Calculation { op, field })
        })
        .collect::<Result<Vec<_>, ApiError>>()?;
    let breakdowns = chart.breakdowns.unwrap_or_default();
    let names = calculations.iter().filter_map(|c| c.field.as_ref());
    if names.chain(&breakdowns).any(|n| n.len() > NAME_BYTES) {
        return Err(ApiError::invalid_request(format!(
            "a `field` or breakdown name is at most {NAME_BYTES} bytes"
        )));
    }
    let request = AggRequest {
        start_ms,
        end_ms,
        granularity_s: chart.granularity,
        calculations,
        breakdowns,
    };
    let aggregator =
        Aggregator::new(request.clone()).map_err(|e| ApiError::invalid_request(e.to_string()))?;
    let (groups, buckets) = aggregator.most_cells();
    let most = chart_most(&request, groups, buckets);
    // A cursor goes with its window: the reader's says nothing of `start` and `end`.
    let window = format!("{start_ms}.{end_ms}.");
    let cursor = match chart.cursor.as_deref().filter(|c| !c.is_empty()) {
        None => None,
        Some(c) => Some(
            c.strip_prefix(&window)
                .ok_or_else(|| super::jobs::api(crate::refused::Refused::CursorQuery))?
                .to_owned(),
        ),
    };
    let query = LogsQuery {
        scope,
        query: chart.query.filter(|v| !v.trim().is_empty()),
        since: Some(chart.start),
        until: Some(chart.end),
        cursor,
        ..LogsQuery::default()
    };
    let (into, mut counted, mut room) =
        count(&call, query, Counts::Chart(Box::new(aggregator))).await?;
    counted.rest = counted.rest.map(|c| format!("{window}{c}"));
    let found = match into {
        Counts::Chart(a) => Some(a.finish()),
        Counts::Fields(_) => None,
    };
    take(&mut room, most).await?;
    let mut doc = found
        .map(|chart| chart_doc(chart, start_ms, end_ms))
        .unwrap_or_default();
    counted.say(&mut doc);
    answer(&call, doc, room).await
}

/// A count as the history API writes it: a whole number has no fraction.
fn whole(v: f64) -> Value {
    if v.fract() == 0.0 && v.abs() < 9e15 {
        #[allow(clippy::cast_possible_truncation, reason = "checked whole and small")]
        return json!(v as i64);
    }
    json!(v)
}

/// Whether an RFC 3339 time has a part finer than a millisecond.
fn past_millisecond(text: &str) -> bool {
    text.split_once('.').is_some_and(|(_, rest)| {
        rest.bytes()
            .take_while(u8::is_ascii_digit)
            .skip(3)
            .any(|d| d != b'0')
    })
}

fn chart_doc(chart: AggResult, start_ms: i64, end_ms: i64) -> Map<String, Value> {
    let series: Vec<Value> = chart
        .series
        .into_iter()
        .map(|s| {
            let mut calculation = json!({ "op": s.calculation.op.name() });
            if let Some(field) = s.calculation.field {
                calculation["field"] = json!(field);
            }
            // Inserted one by one: `collect` sorts, with a sort of its own in the binary.
            let mut group = Map::new();
            for (k, v) in s.group {
                group.insert(k, json!(v));
            }
            let values: Vec<Value> = s.values.into_iter().map(whole).collect();
            let mut one = json!({ "calculation": calculation, "group": group, "values": values });
            if let Some(total) = s.total {
                one["total"] = whole(total);
            }
            one
        })
        .collect();
    let timestamps: Vec<String> = chart.timestamps.into_iter().map(seconds).collect();
    let mut doc = Map::new();
    doc.insert("period_start".into(), json!(seconds(start_ms)));
    doc.insert("period_end".into(), json!(seconds(end_ms)));
    doc.insert("granularity".into(), json!(chart.granularity_s));
    doc.insert("timestamps".into(), json!(timestamps));
    doc.insert("series".into(), Value::Array(series));
    let capped = chart.capped;
    if capped != Default::default() {
        doc.insert(
            "capped".into(),
            json!({
                "lines_dropped": capped.lines_dropped,
                "entries": capped.entries,
                "values": capped.values,
            }),
        );
    }
    doc
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every cap the aggregator reaches is said by the answer: the percentile one is `entries`.
    #[test]
    fn a_chart_says_the_caps_it_reached() {
        let mut found = Aggregator::new(AggRequest {
            start_ms: 0,
            end_ms: 60_000,
            ..AggRequest::default()
        })
        .map(Aggregator::finish)
        .ok();
        if let Some(chart) = found.as_mut() {
            chart.capped.entries = true;
        }
        let doc = found.map(|c| chart_doc(c, 0, 60_000)).unwrap_or_default();
        assert_eq!(doc["capped"]["entries"], true);
    }
}
