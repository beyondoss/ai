//! Charts over lines: calculations by time bucket and by field, in the shape of the history API
//! (`POST /v1/logs/aggregations`). The caller feeds it the lines its query matched.
//!
//! What it holds is bounded whatever it is fed: at most [`MAX_GROUPS`] groups and [`MAX_CELLS`]
//! cells, and between all of them [`MAX_ENTRIES`] distinct values and [`MAX_BINS`] percentile
//! counters (plus what one value adds past that). Percentiles are `sketches-ddsketch`'s.

use std::collections::HashSet;
use std::fmt;
use std::hash::{DefaultHasher, Hash, Hasher};

use sketches_ddsketch::{Config, DDSketch};

use crate::fields::{Doc, Table};
use crate::level::{LEVEL_KEYS, MESSAGE_KEYS};
use crate::record::{Meta, clean};
use crate::tree::Tree;

pub const MAX_GROUPS: usize = 50;
/// Groups × calculations × buckets: a long window or many calculations leaves room for fewer groups.
pub const MAX_CELLS: usize = 100_000;
pub const MAX_BUCKETS: usize = 1500;
pub const MAX_ENTRIES: usize = 100_000;
/// Percentile counters, 8 bytes each. A sketch takes them 128 at a time, one for each 2% step
/// between the least and the greatest value it has seen.
pub const MAX_BINS: usize = 1 << 19;
pub const MAX_CALCULATIONS: usize = 8;
pub const MAX_BREAKDOWNS: usize = 4;
/// A group's value is kept up to this many bytes.
pub const GROUP_BYTES: usize = 256;
/// Percentiles are within this of a value that was seen.
const ERROR: f64 = 0.01;
/// Magnitudes up to this count as 0 in a percentile.
const ZERO: f64 = 1e-9;
/// The most counters a sketch may take for one sign: more than lie between [`ZERO`] and the
/// greatest number there is, so it never folds values together.
const SKETCH_BINS: u32 = 40_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Op {
    Count,
    CountDistinct,
    Sum,
    Avg,
    Max,
    Min,
    P50,
    P75,
    P90,
    P95,
    P99,
    P999,
}

impl Op {
    const ALL: [(&str, Op); 12] = [
        ("count", Op::Count),
        ("count_distinct", Op::CountDistinct),
        ("sum", Op::Sum),
        ("avg", Op::Avg),
        ("max", Op::Max),
        ("min", Op::Min),
        ("p50", Op::P50),
        ("p75", Op::P75),
        ("p90", Op::P90),
        ("p95", Op::P95),
        ("p99", Op::P99),
        ("p999", Op::P999),
    ];

    pub fn parse(s: &str) -> Option<Op> {
        Self::ALL.iter().find(|(n, _)| *n == s).map(|(_, o)| *o)
    }

    pub fn name(self) -> &'static str {
        Self::ALL
            .iter()
            .find(|(_, o)| *o == self)
            .map_or("", |(n, _)| n)
    }

    fn quantile(self) -> Option<f64> {
        match self {
            Op::P50 => Some(0.5),
            Op::P75 => Some(0.75),
            Op::P90 => Some(0.9),
            Op::P95 => Some(0.95),
            Op::P99 => Some(0.99),
            Op::P999 => Some(0.999),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Calculation {
    pub op: Op,
    /// Needed by every op but `count`, which takes none.
    pub field: Option<String>,
}

#[derive(Clone, Debug, Default)]
pub struct AggRequest {
    /// Lines at or after this, and before `end_ms`.
    pub start_ms: i64,
    pub end_ms: i64,
    /// Seconds in a bucket, a multiple of 60. `None`: about 250 buckets over the window.
    pub granularity_s: Option<u64>,
    /// Empty: `count`.
    pub calculations: Vec<Calculation>,
    pub breakdowns: Vec<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AggError {
    Window,
    Granularity,
    TooManyBuckets,
    TooManyCalculations,
    TooManyBreakdowns,
    FieldNeeded(Op),
    FieldNotTaken(Op),
}

impl fmt::Display for AggError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            AggError::Window => f.write_str("start must be before end"),
            AggError::Granularity => {
                f.write_str("granularity must be a positive multiple of 60 seconds")
            }
            AggError::TooManyBuckets => {
                write!(
                    f,
                    "more than {MAX_BUCKETS} buckets; use a larger granularity"
                )
            }
            AggError::TooManyCalculations => {
                write!(f, "more than {MAX_CALCULATIONS} calculations")
            }
            AggError::TooManyBreakdowns => write!(f, "more than {MAX_BREAKDOWNS} breakdowns"),
            AggError::FieldNeeded(op) => write!(f, "{} requires a field", op.name()),
            AggError::FieldNotTaken(op) => write!(f, "{} takes no field", op.name()),
        }
    }
}

impl std::error::Error for AggError {}

/// Which caps were reached. With any set, the numbers are of what was counted, not of everything.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Capped {
    /// Lines left out because their group was one too many.
    pub lines_dropped: u64,
    /// Distinct counts stopped taking new values, or percentiles any.
    pub entries: bool,
    /// A group's value was cut short.
    pub values: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Series {
    pub calculation: Calculation,
    /// Breakdown field and value, in the order asked; a line without the field has `""`.
    pub group: Vec<(String, String)>,
    /// One per timestamp; 0 where there is no data.
    pub values: Vec<f64>,
    /// The window's total, for `count` and `sum`.
    pub total: Option<f64>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct AggResult {
    pub granularity_s: u64,
    /// Bucket starts, in milliseconds since the epoch. The first holds `start_ms`.
    pub timestamps: Vec<i64>,
    /// By calculation as asked, then by group.
    pub series: Vec<Series>,
    pub capped: Capped,
}

#[derive(Default)]
struct Cell {
    count: u64,
    value: f64,
    seen: HashSet<u64>,
    sketch: Option<Box<DDSketch>>,
}

pub struct Aggregator {
    request: AggRequest,
    first_ms: i64,
    step_ms: i64,
    buckets: usize,
    /// Where in `cells` a group is, by its values.
    groups: Table<usize, Vec<String>>,
    /// Per group: its cells, `calculations × buckets`.
    cells: Vec<Vec<Cell>>,
    entries: usize,
    /// Percentile counters held.
    bins: usize,
    capped: Capped,
    /// The members of a line's object the chart reads; `None` for a chart that reads none, whose lines are not
    /// parsed.
    names: Option<Vec<String>>,
    /// What one line is read into, used again for the next: counting a line allocates nothing but what is new.
    tree: Tree,
    key: Vec<String>,
    number: String,
}

impl Aggregator {
    pub fn new(mut request: AggRequest) -> Result<Aggregator, AggError> {
        let AggRequest {
            start_ms, end_ms, ..
        } = request;
        if start_ms >= end_ms {
            return Err(AggError::Window);
        }
        let span = end_ms.saturating_sub(start_ms);
        let step_s = match request.granularity_s {
            Some(g) if g < 60 || g % 60 != 0 => return Err(AggError::Granularity),
            Some(g) => g,
            None => (span as u64)
                .div_ceil(1000)
                .div_ceil(250)
                .div_ceil(60)
                .max(1)
                .saturating_mul(60),
        };
        let step_ms =
            i64::try_from(step_s.saturating_mul(1000)).map_err(|_| AggError::Granularity)?;
        let first_ms = start_ms.div_euclid(step_ms).saturating_mul(step_ms);
        let buckets = (end_ms.saturating_sub(first_ms) as u64).div_ceil(step_ms as u64);
        if buckets > MAX_BUCKETS as u64 {
            return Err(AggError::TooManyBuckets);
        }
        if request.calculations.is_empty() {
            request.calculations.push(Calculation {
                op: Op::Count,
                field: None,
            });
        }
        if request.calculations.len() > MAX_CALCULATIONS {
            return Err(AggError::TooManyCalculations);
        }
        if request.breakdowns.len() > MAX_BREAKDOWNS {
            return Err(AggError::TooManyBreakdowns);
        }
        for c in &request.calculations {
            match (c.op, &c.field) {
                (Op::Count, Some(_)) => return Err(AggError::FieldNotTaken(c.op)),
                (Op::Count, None) | (_, Some(_)) => {}
                (op, None) => return Err(AggError::FieldNeeded(op)),
            }
        }
        request.granularity_s = Some(step_s);
        let fields = request.calculations.iter().filter_map(|c| c.field.as_ref());
        let mut names = Vec::new();
        for name in request.breakdowns.iter().chain(fields) {
            match name.as_str() {
                // Facts about the line, not members of it.
                "job" | "run" | "stream" | "timestamp" => {}
                "level" => names.extend(LEVEL_KEYS.map(str::to_owned)),
                "message" => names.extend(MESSAGE_KEYS.map(str::to_owned)),
                _ => names.push(name.clone()),
            }
        }
        let key = vec![String::new(); request.breakdowns.len()];
        Ok(Aggregator {
            names: (!names.is_empty()).then_some(names),
            tree: Tree::default(),
            key,
            number: String::new(),
            request,
            first_ms,
            step_ms,
            buckets: buckets as usize,
            groups: Table::default(),
            cells: Vec::new(),
            entries: 0,
            bins: 0,
            capped: Capped::default(),
        })
    }

    /// The most groups an answer of this chart can have, and its buckets.
    pub fn most_cells(&self) -> (usize, usize) {
        let width = self.request.calculations.len() * self.buckets;
        let groups = if self.request.breakdowns.is_empty() {
            1
        } else {
            MAX_GROUPS.min(MAX_CELLS / width)
        };
        (groups, self.buckets)
    }

    /// Count one line. One outside the window is ignored.
    pub fn add(&mut self, line: &[u8], meta: &Meta<'_>) {
        if !self.holds(meta) {
            return;
        }
        let text = clean(line);
        // Taken out while the line is counted: what is read from them is borrowed while `self` is written.
        let mut tree = std::mem::take(&mut self.tree);
        let names = self.names.take();
        let doc = Doc::new(&text, meta, &mut tree, names.as_deref());
        self.count(meta.time_ms, &doc);
        tree.give_back();
        (self.tree, self.names) = (tree, names);
    }

    /// Count a line too long to read fields from, of which its facts and `level` are known. Whether the chart
    /// groups by or calculates over something that was not known.
    pub fn add_unread(&mut self, meta: &Meta<'_>, level: Option<&str>) -> bool {
        if !self.holds(meta) {
            return false;
        }
        self.count(meta.time_ms, &Doc::unread(meta, level));
        let fields = self
            .request
            .calculations
            .iter()
            .filter_map(|c| c.field.as_ref());
        self.request
            .breakdowns
            .iter()
            .chain(fields)
            .any(|name| match name.as_str() {
                "job" | "run" | "stream" | "timestamp" => false,
                "level" => level.is_none(),
                _ => true,
            })
    }

    fn holds(&self, meta: &Meta<'_>) -> bool {
        meta.time_ms >= self.request.start_ms && meta.time_ms < self.request.end_ms
    }

    fn count(&mut self, time_ms: i64, doc: &Doc<'_>) {
        let slot = ((time_ms - self.first_ms) / self.step_ms) as usize;
        for (field, kept) in self.request.breakdowns.iter().zip(&mut self.key) {
            kept.clear();
            let cut = doc.value(field, &mut self.number, |value| {
                let end = value.floor_char_boundary(GROUP_BYTES);
                kept.push_str(&value[..end]);
                end < value.len()
            });
            self.capped.values |= cut.unwrap_or_default();
        }
        let width = self.request.calculations.len() * self.buckets;
        let room = MAX_GROUPS.min(MAX_CELLS / width);
        // One lookup a line; the key is copied for a group's first line alone.
        let place = match self.groups.get(self.key.as_slice()) {
            Some(&place) => place,
            None if self.cells.len() < room => {
                self.groups.insert(self.key.clone(), self.cells.len());
                self.cells
                    .push((0..width).map(|_| Cell::default()).collect());
                self.cells.len() - 1
            }
            None => {
                self.capped.lines_dropped += 1;
                return;
            }
        };
        let Some(cells) = self.cells.get_mut(place) else {
            return;
        };
        for (i, calc) in self.request.calculations.iter().enumerate() {
            let Some(cell) = cells.get_mut(i * self.buckets + slot) else {
                continue;
            };
            let field = calc.field.as_deref().unwrap_or_default();
            match calc.op {
                Op::Count => cell.count += 1,
                Op::CountDistinct => {
                    let hash = |value: &str| {
                        let mut h = DefaultHasher::new();
                        value.hash(&mut h);
                        h.finish()
                    };
                    let Some(h) = doc.value(field, &mut self.number, hash) else {
                        continue;
                    };
                    if !cell.seen.contains(&h) {
                        if self.entries < MAX_ENTRIES {
                            cell.seen.insert(h);
                            self.entries += 1;
                        } else {
                            self.capped.entries = true;
                        }
                    }
                }
                op => {
                    let Some(v) = doc.number(field) else {
                        continue;
                    };
                    if op.quantile().is_some() {
                        if self.bins >= MAX_BINS {
                            self.capped.entries = true;
                            continue;
                        }
                        let sketch = cell.sketch.get_or_insert_with(|| {
                            Box::new(DDSketch::new(Config::new(ERROR, SKETCH_BINS, ZERO)))
                        });
                        let had = sketch.length();
                        sketch.add(v);
                        self.bins += sketch.length() - had;
                    } else if cell.count == 0 {
                        cell.value = v;
                    } else {
                        cell.value = match op {
                            Op::Max => cell.value.max(v),
                            Op::Min => cell.value.min(v),
                            _ => cell.value + v,
                        };
                    }
                    cell.count += 1;
                }
            }
        }
    }

    pub fn finish(self) -> AggResult {
        let timestamps = (0..self.buckets)
            .map(|i| self.first_ms + i as i64 * self.step_ms)
            .collect();
        let mut cells = self.cells;
        let mut groups: Vec<_> = self
            .groups
            .into_iter()
            .map(|(key, place)| {
                let cells = cells.get_mut(place).map(std::mem::take);
                (key, cells.unwrap_or_default())
            })
            .collect();
        groups.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        if groups.is_empty() {
            groups.push((
                vec![String::new(); self.request.breakdowns.len()],
                Vec::new(),
            ));
        }
        let mut series = Vec::with_capacity(groups.len() * self.request.calculations.len());
        for (i, calc) in self.request.calculations.iter().enumerate() {
            for (key, cells) in &groups {
                let values: Vec<f64> = (0..self.buckets)
                    .map(|slot| {
                        cells
                            .get(i * self.buckets + slot)
                            .map_or(0.0, |c| read(calc.op, c))
                    })
                    .collect();
                let total = matches!(calc.op, Op::Count | Op::Sum).then(|| values.iter().sum());
                series.push(Series {
                    calculation: calc.clone(),
                    group: self
                        .request
                        .breakdowns
                        .iter()
                        .cloned()
                        .zip(key.iter().cloned())
                        .collect(),
                    values,
                    total,
                });
            }
        }
        AggResult {
            granularity_s: self.step_ms as u64 / 1000,
            timestamps,
            series,
            capped: self.capped,
        }
    }
}

fn read(op: Op, cell: &Cell) -> f64 {
    match op {
        Op::Count => cell.count as f64,
        Op::CountDistinct => cell.seen.len() as f64,
        Op::Sum | Op::Max | Op::Min => cell.value,
        Op::Avg if cell.count > 0 => cell.value / cell.count as f64,
        Op::Avg => 0.0,
        op => op
            .quantile()
            .zip(cell.sketch.as_ref())
            .and_then(|(q, sketch)| sketch.quantile(q).ok().flatten())
            .unwrap_or(0.0),
    }
}
