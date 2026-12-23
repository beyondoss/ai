//! A parsed query as data, for a caller that narrows a search somewhere else first (SQL) and then
//! asks [`Query::matches`] about each line it got back. Such a filter must select a **superset** of
//! what `matches` accepts. It says what was asked, never how it is compiled.
//!
//! `RULES.md` is the definition. What makes a filter drop a real match:
//!
//! - **`not`** turns the need round: under an odd number of [`Node::Not`] the filter for the inside
//!   must select a *subset* of what it matches. When unsure there, the whole negation selects
//!   everything.
//! - **Unknown variants** (these types grow): select everything, and under a `not` the same, for the
//!   whole negation.
//! - **Colour codes** are removed before matching, from the line and from decoded JSON strings:
//!   stored text may hold them inside a word.
//! - **Case** is ignored by Unicode simple case folding, not ASCII: `é` finds `É`, `k` finds the
//!   Kelvin sign, `s` finds `ſ`.
//! - **Numbers**: `500` matches `500`, `"500"`, `500.0` and `5e2`. Booleans and null match printed
//!   either way.
//! - **JSON text** may spell any character as a `\u` escape, and `/` as `\/`, `"` as `\"`. A word
//!   on [`Field::Line`] sees the raw text; every other field sees the decoded value. So a `not` or a
//!   substring test over raw JSON text does not say what a field holds.
//! - **JSON shape**: a repeated key's last value wins; an array matches if any element does; a line
//!   that is not one object has no fields.
//! - **Bytes**: invalid UTF-8 reads as `U+FFFD`, and a trailing `\r` is dropped.
//!
//! [`Query::matches`]: crate::Query::matches

use crate::eval::{Bound, Expr, Field as Inner, Pred, Query, Said, Val};
use crate::level::Level;
use crate::value::Number;

#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub enum Node {
    /// Every line.
    All,
    Term(Term),
    Not(Box<Node>),
    /// All of them; never empty.
    And(Vec<Node>),
    /// Any of them; never empty.
    Or(Vec<Node>),
}

#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct Term {
    pub field: Field,
    pub predicate: Predicate,
}

/// What a term looks at. All but [`Field::Line`] and [`Field::Named`] have rules of their own.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Field {
    /// The line's text: in a JSON line the raw text, keys and punctuation included.
    Line,
    /// The program's name or id. This and the next three are facts about the line, never JSON keys.
    Job,
    Run,
    /// `stdout` or `stderr`.
    Stream,
    /// When the line was written, to the millisecond.
    Timestamp,
    /// The level's name (`trace` to `fatal`) however the line printed it (`WARNING`, `40`), or the
    /// line's own word when it is none of them. Read from the first of several keys (`level`,
    /// `severity`, ...; see `RULES.md`), so no single column holds it. Plain lines have none.
    Level,
    /// The first of `message`, `msg`, `@message`, `fields.message`, `event` holding a string; in a
    /// plain line the whole line.
    Message,
    /// A JSON field as written in the query, case-sensitive. A dot is undecided: `a.b` is matched
    /// by a key `"a.b"` and by `b` inside `a`, and so on for every dot.
    Named(String),
}

/// A part of a word as written.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Piece {
    /// These characters, escapes already taken out.
    Literal(String),
    /// `*`: any run of characters, also none and also newlines.
    AnyRun,
    /// `?`: exactly one character.
    AnyOne,
}

#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub enum Predicate {
    /// The field is there and not null; an empty array is not there.
    Exists,
    /// A word or a phrase, in any case.
    #[non_exhaustive]
    Text {
        /// Empty for `""`.
        pieces: Vec<Piece>,
        /// The whole value has to be this; otherwise it is found anywhere in it.
        whole: bool,
        /// Set when the text reads as a number: a value that also does is compared as a number
        /// and not as text.
        number: Option<Number>,
    },
    /// `/source/`, found anywhere in the value.
    #[non_exhaustive]
    Pattern {
        /// In the syntax of Rust's `regex`, flags included. Other engines differ: here `\d`, `\w`,
        /// `\s` and `\b` are Unicode, which in RE2 they are not.
        source: String,
        /// Some part of it ignores case (an `i` flag is set somewhere).
        ignore_case: bool,
    },
    /// Inside both ends; at least one is there. A value of another kind than an end never is.
    #[non_exhaustive]
    Range { low: Option<End>, high: Option<End> },
    /// `word~`: some word of the value within `distance` edits of `word` (a character added,
    /// dropped or changed, or two neighbours swapped, each one edit). A word is a longest run of
    /// letters, digits and `_`; compare in any case (simple folding, as elsewhere).
    #[non_exhaustive]
    Fuzzy {
        /// Folded to one case.
        word: String,
        distance: u8,
    },
    /// `"a b"~3`: these words of the value, near each other. Give each word a place of its own in
    /// the value's words and subtract its place here: the largest result is at most `slop` above
    /// the smallest.
    #[non_exhaustive]
    Near {
        /// Folded to one case, never empty.
        words: Vec<String>,
        slop: u32,
    },
}

#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct End {
    pub value: Value,
    /// The value itself is inside.
    pub inclusive: bool,
}

#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub enum Value {
    /// Compares with numbers and with strings that read as numbers.
    Number(Number),
    /// The time written, as the milliseconds since the epoch it names, `from_ms` included and
    /// `to_ms` not: a date is its whole day. A time inside counts as equal to it, so `>=` is
    /// `t >= from_ms`, `>` is `t >= to_ms`, `<=` is `t < to_ms` and `<` is `t < from_ms`.
    #[non_exhaustive]
    Time { from_ms: i64, to_ms: i64 },
    /// Already lowercased; compare the value's characters lowercased, in code point order. Only
    /// strings.
    Text(String),
    /// By severity. A line's own word for a level is in no range.
    Level(Level),
}

impl Query {
    /// What the query asks.
    pub fn view(&self) -> Node {
        node(self.expr())
    }
}

fn node(expr: &Expr) -> Node {
    let many = |of: &[Expr]| of.iter().map(node).collect();
    match expr {
        Expr::All => Node::All,
        Expr::Not(e) => Node::Not(Box::new(node(e))),
        Expr::And(all) => Node::And(many(all)),
        Expr::Or(any) => Node::Or(many(any)),
        Expr::Term(t) => Node::Term(Term {
            field: match &t.field {
                Inner::Text => Field::Line,
                Inner::Job => Field::Job,
                Inner::Run => Field::Run,
                Inner::Stream => Field::Stream,
                Inner::Time => Field::Timestamp,
                Inner::Level => Field::Level,
                Inner::Message => Field::Message,
                Inner::Path(name) => Field::Named(name.clone()),
            },
            predicate: predicate(&t.pred),
        }),
    }
}

fn predicate(pred: &Pred) -> Predicate {
    match pred {
        Pred::Exists => Predicate::Exists,
        Pred::Regex(_, Said::Pattern(source)) => Predicate::Pattern {
            source: source.clone(),
            ignore_case: ignores_case(source),
        },
        Pred::Regex(_, Said::Text(pieces)) => Predicate::Text {
            pieces: pieces.clone(),
            whole: false,
            number: None,
        },
        Pred::Equals(_, number, pieces) => Predicate::Text {
            pieces: pieces.clone(),
            whole: true,
            number: *number,
        },
        Pred::Fuzzy(fuzzy) => Predicate::Fuzzy {
            word: fuzzy.word.clone(),
            distance: fuzzy.distance,
        },
        Pred::Near(words, slop) => Predicate::Near {
            words: words.clone(),
            slop: *slop,
        },
        Pred::Range(low, high) => Predicate::Range {
            low: low.as_ref().map(end),
            high: high.as_ref().map(end),
        },
    }
}

fn end(bound: &Bound) -> End {
    End {
        value: match &bound.value {
            Val::Num(n) => Value::Number(*n),
            Val::Time((from_ms, to_ms)) => Value::Time {
                from_ms: *from_ms,
                to_ms: *to_ms,
            },
            Val::Text(s) => Value::Text(s.clone()),
            Val::Level(l) => Value::Level(*l),
        },
        inclusive: bound.inclusive,
    }
}

/// Whether a flag group, `(?i)` or `(?si:`, turns `i` on anywhere. A look-alike inside a class
/// counts too: saying yes wrongly only widens a filter.
fn ignores_case(source: &str) -> bool {
    let mut rest = source;
    while let Some(at) = rest.find(['\\', '(']) {
        let escape = rest[at..].starts_with('\\');
        rest = &rest[at + 1..];
        if escape {
            let mut chars = rest.chars();
            chars.next();
            rest = chars.as_str();
        } else if let Some(flags) = rest.strip_prefix('?')
            && flags
                .chars()
                .take_while(|c| "imsxuUR".contains(*c))
                .any(|c| c == 'i')
        {
            return true;
        }
    }
    false
}
