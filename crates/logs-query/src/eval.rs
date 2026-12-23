//! Matching. A line is decided from its text where it can be, and its JSON is read only otherwise:
//! a term that needs the JSON answers "unknown" until then, or "no" when the text lacks something
//! every match would spell.

use std::borrow::Cow;
use std::cmp::Ordering;

use memchr::memmem;
use regex::Regex;
use serde_json::{Map, Value};

use crate::level::{LEVEL_KEYS, Level, MESSAGE_KEYS};
use crate::record::{
    Meta, Summary, any_at, clean, decoded, level_of, looks_like_object, message_of, named, object,
};
use crate::value::{Number, parse_time};
use crate::view::Piece;
use crate::words::{Fuzzy, near};

#[derive(Debug)]
pub(crate) enum Expr {
    All,
    Term(Box<Term>),
    Not(Box<Expr>),
    And(Vec<Expr>),
    Or(Vec<Expr>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Field {
    /// No field: the line's text.
    Text,
    Job,
    Run,
    Stream,
    Time,
    Level,
    Message,
    Path(String),
}

#[derive(Debug)]
pub(crate) struct Term {
    pub(crate) field: Field,
    pub(crate) pred: Pred,
    /// What the raw text of a matching JSON line holds, when it has no `\u` escape.
    pub(crate) needs: Vec<Need>,
}

#[derive(Debug)]
pub(crate) enum Need {
    Exact(Box<memmem::Finder<'static>>),
    Folded(Regex),
}

#[derive(Debug)]
pub(crate) enum Pred {
    /// Found anywhere in the value. The second part is what was written, for [`Query::view`].
    Regex(Regex, Said),
    /// The whole value: by number when both are numbers, else by the pattern.
    Equals(Regex, Option<Number>, Vec<Piece>),
    Exists,
    Range(Option<Bound>, Option<Bound>),
    Fuzzy(Box<Fuzzy>),
    Near(Vec<String>, u32),
}

#[derive(Debug)]
pub(crate) enum Said {
    Text(Vec<Piece>),
    Pattern(String),
}

#[derive(Debug)]
pub(crate) enum Val {
    Num(Number),
    Time((i64, i64)),
    Text(String),
    Level(Level),
}

/// One end of a range: which way it points, and whether it takes the value itself.
#[derive(Debug)]
pub(crate) struct Bound {
    side: Ordering,
    pub(crate) inclusive: bool,
    pub(crate) value: Val,
}

impl Bound {
    pub(crate) fn of(side: Ordering, inclusive: bool, value: Val) -> Bound {
        Bound {
            side,
            inclusive,
            value,
        }
    }

    /// Whether a value comparing `ord` with this end is inside it.
    pub(crate) fn holds(&self, ord: Ordering) -> bool {
        ord == self.side || (self.inclusive && ord == Ordering::Equal)
    }

    /// Whether a printed value is inside. A value of another kind never is.
    fn takes(&self, value: &Scalar<'_>) -> bool {
        match &self.value {
            Val::Num(n) => value.number().is_some_and(|v| self.holds(v.cmp(*n))),
            Val::Time((from, to)) => {
                let time = match value {
                    Scalar::Time(t) => Some(*t),
                    Scalar::Text(s) => parse_time(s).map(|(t, _)| t),
                    _ => None,
                };
                // The written time is a span: below it, inside it (equal) or above it.
                time.is_some_and(|t| {
                    self.holds(if t < *from {
                        Ordering::Less
                    } else if t >= *to {
                        Ordering::Greater
                    } else {
                        Ordering::Equal
                    })
                })
            }
            Val::Text(want) => match value {
                Scalar::Text(s) => {
                    self.holds(s.chars().flat_map(char::to_lowercase).cmp(want.chars()))
                }
                _ => false,
            },
            Val::Level(want) => match value {
                Scalar::Text(s) => Level::parse(s).is_some_and(|l| self.holds(l.cmp(want))),
                _ => false,
            },
        }
    }
}

/// One value of a line.
pub(crate) enum Scalar<'a> {
    Text(Cow<'a, str>),
    Number(&'a serde_json::Number),
    Run(u64),
    Time(i64),
    Bool(bool),
    Null,
    Object,
}

impl<'a> Scalar<'a> {
    pub(crate) fn of(v: &'a Value) -> Scalar<'a> {
        match v {
            Value::String(s) => Scalar::Text(decoded(s)),
            Value::Number(n) => Scalar::Number(n),
            Value::Bool(b) => Scalar::Bool(*b),
            Value::Null => Scalar::Null,
            Value::Object(_) | Value::Array(_) => Scalar::Object,
        }
    }

    pub(crate) fn text(&self) -> Option<Cow<'_, str>> {
        Some(match self {
            Scalar::Text(s) => Cow::Borrowed(s.as_ref()),
            Scalar::Number(n) => Cow::Owned(n.to_string()),
            Scalar::Run(n) => Cow::Owned(n.to_string()),
            Scalar::Time(t) => Cow::Owned(t.to_string()),
            Scalar::Bool(b) => Cow::Borrowed(if *b { "true" } else { "false" }),
            Scalar::Null => Cow::Borrowed("null"),
            Scalar::Object => return None,
        })
    }

    pub(crate) fn number(&self) -> Option<Number> {
        match self {
            Scalar::Number(n) => Some(Number::of(n)),
            Scalar::Run(n) => Some(Number::Int((*n).into())),
            Scalar::Text(s) if !cfg!(feature = "mut_number_text_only") => Number::parse(s),
            _ => None,
        }
    }
}

impl Pred {
    fn holds(&self, value: &Scalar<'_>) -> bool {
        match self {
            Pred::Regex(re, _) => value.text().is_some_and(|t| re.is_match(&t)),
            Pred::Equals(re, number, _) => match (number, value.number()) {
                (Some(want), Some(got)) => got.cmp(*want) == Ordering::Equal,
                _ => value.text().is_some_and(|t| re.is_match(&t)),
            },
            Pred::Exists => !matches!(value, Scalar::Null),
            Pred::Range(low, high) => [low, high].into_iter().flatten().all(|b| b.takes(value)),
            Pred::Fuzzy(fuzzy) => value.text().is_some_and(|t| fuzzy.found(&t)),
            Pred::Near(phrase, slop) => value.text().is_some_and(|t| near(&t, phrase, *slop)),
        }
    }
}

/// A parsed query.
#[derive(Debug)]
pub struct Query {
    expr: Expr,
    /// The members of a line's object a match reads: the fields the query names, and the keys a `level` and a
    /// `message` are taken from, for the query and for the [`Summary`].
    names: Vec<String>,
}

fn names_of(expr: &Expr, names: &mut Vec<String>) {
    match expr {
        Expr::All => {}
        Expr::Not(e) => names_of(e, names),
        Expr::And(of) | Expr::Or(of) => of.iter().for_each(|e| names_of(e, names)),
        Expr::Term(term) => {
            if let Field::Path(name) = &term.field {
                names.push(name.clone());
            }
        }
    }
}

struct Line<'a> {
    text: Cow<'a, str>,
    meta: Meta<'a>,
    /// Whether a `\u` escape could spell what the text does not.
    escaped: Option<bool>,
}

enum Json<'a> {
    /// Not read yet: the line looks like an object.
    Unread,
    Object(&'a Map<String, Value>),
    Plain,
}

impl Query {
    pub(crate) fn new(expr: Expr) -> Query {
        let mut names: Vec<String> = LEVEL_KEYS
            .into_iter()
            .chain(MESSAGE_KEYS)
            .map(str::to_owned)
            .collect();
        names_of(&expr, &mut names);
        Query { expr, names }
    }

    pub(crate) fn expr(&self) -> &Expr {
        &self.expr
    }

    /// Whether the line is one the query asks for.
    pub fn matches(&self, line: &[u8], meta: &Meta<'_>) -> bool {
        self.decide(line, meta, true).0
    }

    /// [`Query::matches`], for a caller that shows what it finds: `None` for no match, else the line's
    /// [`Summary`] where deciding read its JSON, so that it is not read again.
    pub fn find(&self, line: &[u8], meta: &Meta<'_>) -> Option<Option<Summary>> {
        let (matched, read) = self.decide(line, meta, true);
        matched.then(|| read.as_ref().map(Summary::of))
    }

    /// The same answer with every JSON line read first, and whole. For tests of what `matches` skips.
    #[doc(hidden)]
    pub fn matches_without_prefilter(&self, line: &[u8], meta: &Meta<'_>) -> bool {
        self.decide(line, meta, false).0
    }

    /// The answer, and the line's JSON when it was read to give it.
    fn decide(
        &self,
        line: &[u8],
        meta: &Meta<'_>,
        prefilter: bool,
    ) -> (bool, Option<Map<String, Value>>) {
        let mut line = Line {
            text: clean(line),
            meta: *meta,
            escaped: None,
        };
        let candidate = looks_like_object(&line.text);
        let first = if candidate { Json::Unread } else { Json::Plain };
        if (prefilter || !candidate)
            && let Some(answer) = eval(&self.expr, &mut line, &first)
        {
            return (answer, None);
        }
        let map = if prefilter {
            named(&line.text, &self.names)
        } else {
            object(&line.text)
        };
        let json = map.as_ref().map_or(Json::Plain, Json::Object);
        // Every term answers once the JSON is read, so this is never unknown.
        let answer = eval(&self.expr, &mut line, &json) == Some(true);
        (answer, map)
    }
}

/// `None`: cannot say without the JSON.
fn eval(expr: &Expr, line: &mut Line<'_>, json: &Json<'_>) -> Option<bool> {
    match expr {
        Expr::All => Some(true),
        Expr::Not(e) => eval(e, line, json).map(|b| !b),
        Expr::And(all) => join(all, line, json, false),
        Expr::Or(any) => join(any, line, json, true),
        Expr::Term(t) => eval_term(t, line, json),
    }
}

/// `decides` is the answer that settles the whole: false for AND, true for OR.
fn join(of: &[Expr], line: &mut Line<'_>, json: &Json<'_>, decides: bool) -> Option<bool> {
    let mut answer = Some(!decides);
    for e in of {
        match eval(e, line, json) {
            Some(b) if b == decides => return Some(decides),
            Some(_) => {}
            None => answer = None,
        }
    }
    answer
}

fn eval_term(term: &Term, line: &mut Line<'_>, json: &Json<'_>) -> Option<bool> {
    let pred = &term.pred;
    let fact = |v: Scalar<'_>| Some(pred.holds(&v));
    match &term.field {
        Field::Text => fact(Scalar::Text(Cow::Borrowed(&line.text))),
        Field::Job => fact(Scalar::Text(Cow::Borrowed(line.meta.job))),
        Field::Stream => fact(Scalar::Text(Cow::Borrowed(line.meta.stream))),
        Field::Run => fact(Scalar::Run(line.meta.run)),
        Field::Time => fact(Scalar::Time(line.meta.time_ms)),
        field => match json {
            Json::Plain => Some(
                *field == Field::Message && pred.holds(&Scalar::Text(Cow::Borrowed(&line.text))),
            ),
            Json::Object(map) => Some(eval_json(field, pred, map)),
            Json::Unread => (!could_match(term, line)).then_some(false),
        },
    }
}

/// Whether the text holds everything a match would spell.
fn could_match(term: &Term, line: &mut Line<'_>) -> bool {
    if term.needs.is_empty() {
        return true;
    }
    let text = line.text.as_bytes();
    let escaped = *line.escaped.get_or_insert_with(|| {
        !cfg!(feature = "mut_prefilter_trusts_escapes") && memmem::find(text, b"\\u").is_some()
    });
    escaped
        || term.needs.iter().all(|need| match need {
            Need::Exact(f) => f.find(text).is_some(),
            Need::Folded(re) => re.is_match(&line.text),
        })
}

fn eval_json(field: &Field, pred: &Pred, map: &Map<String, Value>) -> bool {
    let derived = match field {
        Field::Level => level_of(map),
        Field::Message => message_of(map),
        Field::Path(name) => {
            let found = any_at(map, name, &mut |v| pred.holds(&Scalar::of(v)));
            let absent = cfg!(feature = "mut_missing_matches_range")
                && matches!(pred, Pred::Range(..))
                && !any_at(map, name, &mut |_| true);
            return found || absent;
        }
        _ => None,
    };
    derived.is_some_and(|d| pred.holds(&Scalar::Text(d)))
}
