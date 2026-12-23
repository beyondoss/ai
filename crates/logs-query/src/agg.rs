//! Charts over lines: calculations by time bucket and by field, in the shape of the history API
//! (`POST /v1/logs/aggregations`). The caller feeds it the lines its query matched.
//!
//! What it holds is bounded whatever it is fed: at most [`MAX_GROUPS`] groups and [`MAX_CELLS`]
//! cells, and [`MAX_ENTRIES`] distinct values and percentile buckets between all of them.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt;
use std::hash::{DefaultHasher, Hash, Hasher};

use crate::fields::{Doc, truncate};
use crate::level::{LEVEL_KEYS, MESSAGE_KEYS};
use crate::record::Meta;

pub const MAX_GROUPS: usize = 50;
/// Groups × calculations × buckets: a long window or many calculations leaves room for fewer groups.
pub const MAX_CELLS: usize = 100_000;
pub const MAX_BUCKETS: usize = 1500;
pub const MAX_ENTRIES: usize = 100_000;
pub const MAX_CALCULATIONS: usize = 8;
pub const MAX_BREAKDOWNS: usize = 4;
/// A group's value is kept up to this many bytes.
const GROUP_BYTES: usize = 256;
/// Percentiles are within this of a value that was seen.
const ERROR: f64 = 0.01;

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
    /// Distinct counts and percentiles stopped taking new values.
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

/// A percentile bucket, ordered as the values are: sign, then magnitude.
type Bin = (i8, i32);

#[derive(Default)]
struct Cell {
    count: u64,
    value: f64,
    seen: HashSet<u64>,
    bins: BTreeMap<Bin, u64>,
}

pub struct Aggregator {
    request: AggRequest,
    first_ms: i64,
    step_ms: i64,
    buckets: usize,
    /// Per group: its cells, `calculations × buckets`.
    groups: HashMap<Vec<String>, Vec<Cell>>,
    entries: usize,
    capped: Capped,
    /// The members of a line's object the chart reads.
    names: Vec<String>,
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
        let names = LEVEL_KEYS
            .into_iter()
            .chain(MESSAGE_KEYS)
            .map(str::to_owned)
            .chain(request.breakdowns.iter().cloned())
            .chain(request.calculations.iter().filter_map(|c| c.field.clone()))
            .collect();
        Ok(Aggregator {
            names,
            request,
            first_ms,
            step_ms,
            buckets: buckets as usize,
            groups: HashMap::new(),
            entries: 0,
            capped: Capped::default(),
        })
    }

    /// Count one line. One outside the window is ignored.
    pub fn add(&mut self, line: &[u8], meta: &Meta<'_>) {
        if meta.time_ms < self.request.start_ms || meta.time_ms >= self.request.end_ms {
            return;
        }
        let slot = ((meta.time_ms - self.first_ms) / self.step_ms) as usize;
        let doc = Doc::new(line, meta, &self.names);
        let mut key = Vec::with_capacity(self.request.breakdowns.len());
        for field in &self.request.breakdowns {
            let mut value = doc.value(field).unwrap_or_default();
            self.capped.values |= truncate(&mut value, GROUP_BYTES);
            key.push(value);
        }
        let width = self.request.calculations.len() * self.buckets;
        let room = MAX_GROUPS.min(MAX_CELLS / width);
        if !self.groups.contains_key(&key) && self.groups.len() >= room {
            self.capped.lines_dropped += 1;
            return;
        }
        let cells = self
            .groups
            .entry(key)
            .or_insert_with(|| (0..width).map(|_| Cell::default()).collect());
        for (i, calc) in self.request.calculations.iter().enumerate() {
            let Some(cell) = cells.get_mut(i * self.buckets + slot) else {
                continue;
            };
            let field = calc.field.as_deref().unwrap_or_default();
            match calc.op {
                Op::Count => cell.count += 1,
                Op::CountDistinct => {
                    let Some(value) = doc.value(field) else {
                        continue;
                    };
                    let mut h = DefaultHasher::new();
                    value.hash(&mut h);
                    let h = h.finish();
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
                        let bin = bin_of(v);
                        if let Some(n) = cell.bins.get_mut(&bin) {
                            *n += 1;
                        } else if self.entries < MAX_ENTRIES {
                            cell.bins.insert(bin, 1);
                            self.entries += 1;
                        } else {
                            self.capped.entries = true;
                            continue;
                        }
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
        let mut groups: Vec<_> = self.groups.into_iter().collect();
        groups.sort_by(|a, b| a.0.cmp(&b.0));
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
        op => {
            let Some(q) = op.quantile() else { return 0.0 };
            // Nearest rank: the smallest value with a `q` share at or below it.
            let rank = ((q * cell.count as f64).ceil() as u64).max(1);
            let mut below = 0;
            for (bin, n) in &cell.bins {
                below += n;
                if below >= rank {
                    return value_of(*bin);
                }
            }
            0.0
        }
    }
}

fn gamma() -> f64 {
    (1.0 + ERROR) / (1.0 - ERROR)
}

fn bin_of(v: f64) -> Bin {
    if v == 0.0 {
        return (0, 0);
    }
    let i = (v.abs().ln() / gamma().ln()).ceil() as i32;
    if v > 0.0 { (1, i) } else { (-1, -i) }
}

fn value_of((sign, i): Bin) -> f64 {
    if sign == 0 {
        return 0.0;
    }
    let magnitude = 2.0 * gamma().powi(i * i32::from(sign)) / (gamma() + 1.0);
    f64::from(sign) * magnitude
}
