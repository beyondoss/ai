//! The log query language. [`parse`] a query once, then ask it about lines; [`Aggregator`] counts
//! over them and [`FieldCatalog`] says which fields they have. What a query means is `RULES.md`.
//!
//! Pure: no I/O, no async, no clock. Every buffer here has a fixed cap, and reaching one is said.

mod agg;
mod eval;
mod fields;
mod level;
mod parse;
mod record;
mod value;
mod view;

pub use agg::{
    AggError, AggRequest, AggResult, Aggregator, Calculation, Capped, MAX_BREAKDOWNS, MAX_BUCKETS,
    MAX_CALCULATIONS, MAX_CELLS, MAX_ENTRIES, MAX_GROUPS, Op, Series,
};
pub use eval::Query;
pub use fields::{FieldCatalog, FieldInfo, FieldType, Fields, MAX_FIELDS, MAX_VALUES, VALUE_BYTES};
pub use level::Level;
pub use parse::{MAX_DEPTH, MAX_QUERY_BYTES, MAX_TERMS, ParseError, parse};
pub use record::{Meta, Summary, summarize};
pub use value::{Number, parse_time};
pub use view::{End, Field, Node, Piece, Predicate, Term, Value};
