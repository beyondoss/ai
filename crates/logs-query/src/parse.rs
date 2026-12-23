//! `tantivy-query-grammar` reads the query. This turns its tree into ours, and checks every value.
//! Nothing here looks at the query's text.

use std::cmp::Ordering;
use std::fmt;

use memchr::memmem;
use regex::{Regex, RegexBuilder};
use tantivy_query_grammar::{
    Delimiter, Occur, UserInputAst, UserInputBound, UserInputLeaf, UserInputLiteral, parse_query,
    parse_query_lenient,
};

use crate::eval::{Bound, Expr, Field, Need, Pred, Query, Said, Term, Val};
use crate::level::Level;
use crate::value::{Number, parse_time};
use crate::view::Piece;
use crate::words::{self, Fuzzy, NEAR_WORDS};

/// The longest query taken, in bytes. The library recurses on every bracket, so this is also what
/// keeps the stack bounded: the worst 512 bytes need about 1.5 MiB in a release build, under the
/// 2 MiB of the smallest thread a search runs on (execd's; `tests/random.rs` holds it to that).
pub const MAX_QUERY_BYTES: usize = 512;
/// The most one pattern may compile to, and how deeply it may nest.
const PATTERN_BYTES: usize = 256 * 1024;
const PATTERN_NESTING: u32 = 32;

/// Why a query was refused.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParseError {
    /// The character it was found at, from 1, when the parser says.
    pub at: Option<usize>,
    /// What was wrong.
    pub message: String,
}

impl fmt::Display for ParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.at {
            Some(at) => write!(f, "{} at character {at}", self.message),
            None => f.write_str(&self.message),
        }
    }
}

impl std::error::Error for ParseError {}

fn refuse(message: impl Into<String>) -> ParseError {
    ParseError {
        at: None,
        message: message.into(),
    }
}

/// Parse a query. An empty one matches every line.
pub fn parse(query: &str) -> Result<Query, ParseError> {
    if query.len() > MAX_QUERY_BYTES {
        return Err(refuse(format!(
            "a search can be at most {MAX_QUERY_BYTES} bytes, this one is {}",
            query.len()
        )));
    }
    match parse_query(query) {
        Ok(tree) => node(&tree)
            .map(Query::new)
            .map_err(|e| at_the_end(e, query)),
        // The forgiving parser is asked only where it gave up: its tree is never used.
        Err(_) => {
            let (tree, errors) = parse_query_lenient(query);
            // `!field:value` is the one spelling the library refuses whole: name the other one.
            let bang = bang(&tree);
            if let Some(rest) = bang.filter(|rest| rest.contains(':')) {
                return Err(refuse(format!("write `-{rest}` instead of `!{rest}`")));
            }
            let mut refused = match errors.first() {
                Some(e) => ParseError {
                    at: query.get(..e.pos).map(|head| head.chars().count() + 1),
                    message: e.message.clone(),
                },
                None => refuse("the query could not be read"),
            };
            if bang.is_some() {
                refused
                    .message
                    .push_str(" (before a phrase or a bracket write `-` or `NOT`, not `!`)");
            }
            Err(refused)
        }
    }
}

/// What follows the first `!` that starts a word of the tree. Asked of a refused query only, to
/// word the refusal.
fn bang(tree: &UserInputAst) -> Option<&str> {
    match tree {
        UserInputAst::Leaf(leaf) => match &**leaf {
            UserInputLeaf::Literal(l) => l.phrase.strip_prefix('!'),
            _ => None,
        },
        UserInputAst::Boost(inner, _) => bang(inner),
        UserInputAst::Clause(items) => items.iter().find_map(|(_, item)| bang(item)),
    }
}

/// `&&`, `||` or `!` standing alone: the library reads each as a word. Inside `field:(...)` the
/// word carries the field's name.
fn operator(tree: &UserInputAst) -> Option<&str> {
    let UserInputAst::Leaf(leaf) = tree else {
        return None;
    };
    match &**leaf {
        UserInputLeaf::Literal(l)
            if l.delimiter == Delimiter::None && matches!(l.phrase.as_str(), "&&" | "||" | "!") =>
        {
            Some(&l.phrase)
        }
        _ => None,
    }
}

/// A comparison with nothing after it is read by the library as a word, so it has no position to give. Where the
/// query ends with it, and has it nowhere before, the value was expected at the end.
fn at_the_end(mut e: ParseError, query: &str) -> ParseError {
    let written = e
        .message
        .strip_prefix(NO_VALUE)
        .and_then(|m| m.strip_suffix('`'));
    let head = query.trim_end();
    if let Some(written) = written
        && head
            .find(written)
            .is_some_and(|i| i + written.len() == head.len())
    {
        e.at = Some(head.chars().count() + 1);
    }
    e
}

/// How the refusal of a comparison with nothing to compare to begins.
const NO_VALUE: &str = "expected a value after `";

/// The characters whose `\` the library has already taken out of a word.
const UNESCAPED_BY_LIBRARY: &str = "^`:{}\"'[]()-";

/// An unquoted word as its pieces: `*` and `?` are wildcards, and a `\` the library left before
/// punctuation makes it an ordinary character. Before a letter or digit it is itself.
fn pieces(word: &str) -> Vec<Piece> {
    let mut pieces = Vec::new();
    let mut run = String::new();
    let mut chars = word.chars().peekable();
    while let Some(c) = chars.next() {
        let wild = match c {
            '*' => Piece::AnyRun,
            '?' => Piece::AnyOne,
            '\\' => {
                let escaped = chars.next_if(|n| {
                    !n.is_alphanumeric() && !n.is_whitespace() && !UNESCAPED_BY_LIBRARY.contains(*n)
                });
                run.push(escaped.unwrap_or(c));
                continue;
            }
            c => {
                run.push(c);
                continue;
            }
        };
        if !run.is_empty() {
            pieces.push(Piece::Literal(std::mem::take(&mut run)));
        }
        pieces.push(wild);
    }
    if !run.is_empty() {
        pieces.push(Piece::Literal(run));
    }
    pieces
}

fn quoted(phrase: &str) -> Vec<Piece> {
    if phrase.is_empty() {
        Vec::new()
    } else {
        vec![Piece::Literal(phrase.to_owned())]
    }
}

/// A word as written.
struct Word {
    pieces: Vec<Piece>,
}

impl Word {
    /// As written, wildcards included.
    fn text(&self) -> String {
        self.pieces
            .iter()
            .map(|p| match p {
                Piece::Literal(s) => s.as_str(),
                Piece::AnyRun => "*",
                Piece::AnyOne => "?",
            })
            .collect()
    }

    fn stars_only(&self) -> bool {
        !self.pieces.is_empty() && self.pieces.iter().all(|p| *p == Piece::AnyRun)
    }

    fn wild(&self) -> bool {
        self.pieces.iter().any(|p| !matches!(p, Piece::Literal(_)))
    }

    /// The pattern its pieces make.
    fn pattern(&self) -> String {
        self.pieces
            .iter()
            .map(|p| match p {
                Piece::Literal(s) => regex::escape(s),
                Piece::AnyRun => ".*".to_owned(),
                Piece::AnyOne => ".".to_owned(),
            })
            .collect()
    }

    /// Its longest run of plain text.
    fn literal(&self) -> &str {
        let runs = self.pieces.iter().filter_map(|p| match p {
            Piece::Literal(s) => Some(s.as_str()),
            _ => None,
        });
        runs.max_by_key(|s| s.len()).unwrap_or_default()
    }
}

/// The bytes the raw line must hold for a decoded value to hold `s`, when that follows at all: a
/// JSON string spells `"`, `\`, `/` and controls in escapes of their own.
fn raw_literal(s: &str) -> bool {
    !s.is_empty()
        && !s
            .chars()
            .any(|c| matches!(c, '"' | '\\' | '/') || c.is_control())
}

/// The same for a value, which may also be a number the line spells another way (`5e2`).
fn value_literal(s: &str) -> bool {
    raw_literal(s) && !s.chars().all(|c| c.is_ascii_digit() || "+-.eE".contains(c))
}

/// Whether what is compared for `field` is text the line spells: a member's own value, or the message, which is
/// taken as it is. A level is not: it is read under the level's name (`severe` and `17` are `error`, `40` is
/// `info`), so no text of it may be required of the line.
fn spelled(field: &Field) -> bool {
    matches!(field, Field::Path(_) | Field::Message)
        || cfg!(feature = "mut_prefilter_requires_a_derived_name") && *field == Field::Level
}

/// The text every match of `pattern` begins with, as something the line must hold, where the line spells what
/// is compared ([`spelled`]) as it is. None for a pattern with no such beginning (an alternation of different
/// words, a leading class).
fn pattern_needs(field: &Field, pattern: &str) -> Vec<Need> {
    if !spelled(field) {
        return Vec::new();
    }
    let Ok(hir) = regex_syntax::Parser::new().parse(pattern) else {
        return Vec::new();
    };
    let literals = regex_syntax::hir::literal::Extractor::new().extract(&hir);
    let common = if cfg!(feature = "mut_prefilter_takes_one_prefix") {
        literals
            .literals()
            .and_then(|of| of.first())
            .map(|l| l.as_bytes())
    } else {
        literals.longest_common_prefix()
    };
    common
        .and_then(|bytes| std::str::from_utf8(bytes).ok())
        .filter(|text| value_literal(text))
        .map(|text| Need::Exact(Box::new(memmem::Finder::new(text.as_bytes()).into_owned())))
        .into_iter()
        .collect()
}

fn field_of(name: &str) -> Result<Field, ParseError> {
    Ok(match name {
        "job" => Field::Job,
        "run" => Field::Run,
        "stream" => Field::Stream,
        "timestamp" => Field::Time,
        "level" => Field::Level,
        "message" => Field::Message,
        "_exists_" => return Err(bad_exists()),
        _ => Field::Path(name.to_owned()),
    })
}

fn bad_exists() -> ParseError {
    refuse("`_exists_` takes a field's name, as in `_exists_:error`")
}

fn name_of(field: &Field) -> &str {
    match field {
        Field::Text => "",
        Field::Job => "job",
        Field::Run => "run",
        Field::Stream => "stream",
        Field::Time => "timestamp",
        Field::Level => "level",
        Field::Message => "message",
        Field::Path(name) => name,
    }
}

fn bad_time(field: &Field) -> ParseError {
    refuse(format!(
        "{}: expected a time like 2026-12-22T03:02:00Z",
        name_of(field)
    ))
}

/// A value to compare against, typed by what it looks like and what the field holds.
fn bound_value(field: &Field, text: &str) -> Result<Val, ParseError> {
    let name = name_of(field);
    Ok(match field {
        Field::Level => Val::Level(Level::parse(text).ok_or_else(|| {
            refuse("level: expected a level: trace, debug, info, warn, error or fatal")
        })?),
        Field::Time => Val::Time(parse_time(text).ok_or_else(|| bad_time(field))?),
        Field::Run => {
            Val::Num(Number::parse(text).ok_or_else(|| refuse("run: expected a number"))?)
        }
        _ => {
            if let Some(n) = Number::parse(text) {
                Val::Num(n)
            } else if let Some(span) = parse_time(text) {
                Val::Time(span)
            } else if text.starts_with(|c: char| c.is_ascii_digit()) {
                return Err(refuse(format!(
                    "{name}: expected a number or a time, found `{text}`"
                )));
            } else {
                Val::Text(text.chars().flat_map(char::to_lowercase).collect())
            }
        }
    })
}

fn node(tree: &UserInputAst) -> Result<Expr, ParseError> {
    match tree {
        UserInputAst::Leaf(leaf) => self::leaf(leaf),
        UserInputAst::Boost(_, boost) => Err(refuse(format!(
            "boost (`^{boost}`) is not supported: quote the text to search for it"
        ))),
        UserInputAst::Clause(items) => clause(items),
    }
}

/// One list of the tree. A bare term and `+` must hold, `-` must not; `?` marks a side of `OR`,
/// and also the `AND` chain the library puts beside other terms, which alone must hold.
fn clause(items: &[(Option<Occur>, UserInputAst)]) -> Result<Expr, ParseError> {
    let either = items
        .iter()
        .filter(|(o, _)| *o == Some(Occur::Should))
        .count();
    let operators: Vec<_> = items.iter().map(|(_, item)| operator(item)).collect();
    if operators.iter().any(Option::is_some) {
        return joined_by_signs(items, &operators, either);
    }
    if either > 1 && either < items.len() {
        return Err(ambiguous(items));
    }
    build(
        items.iter(),
        either > 1 || cfg!(feature = "mut_and_chain_optional") && either == 1,
    )
}

/// A list with `&&` or `||` in it. The library keeps one of each repeated part, so only what its
/// list still says for certain is taken.
fn joined_by_signs(
    items: &[(Option<Occur>, UserInputAst)],
    operators: &[Option<&str>],
    either: usize,
) -> Result<Expr, ParseError> {
    if operators.contains(&Some("!")) {
        return Err(refuse(
            "write `!` against what it negates: `!term`, `-term` or `NOT term`",
        ));
    }
    if let [Some(sign), ..] = operators {
        return Err(refuse(format!("expected a term before `{sign}`")));
    }
    if let [.., Some(sign)] = operators {
        return Err(refuse(format!("expected a term after `{sign}`")));
    }
    if let Some([Some(sign), Some(_)]) =
        operators.windows(2).find(|w| w.iter().all(Option::is_some))
    {
        return Err(refuse(format!("expected a term after `{sign}`")));
    }
    let terms = items.iter().zip(operators).filter(|(_, o)| o.is_none());
    let terms = terms.map(|(item, _)| item);
    if operators.contains(&Some("||")) {
        // Three parts can only have been two sides of one `||`.
        return match operators {
            [None, Some("||"), None] => build(terms, true),
            _ => Err(refuse(
                "`||` beside other terms can be read two ways: write `OR` in its place",
            )),
        };
    }
    if either > 1 {
        return Err(refuse(
            "`&&` beside `OR` can be read two ways: write `AND` in its place",
        ));
    }
    build(terms, false)
}

/// The terms of one list, those marked `-` negated, joined by `OR` or `AND`.
fn build<'a>(
    items: impl Iterator<Item = &'a (Option<Occur>, UserInputAst)>,
    any: bool,
) -> Result<Expr, ParseError> {
    let mut built = Vec::new();
    for (occur, item) in items {
        let expr = node(item)?;
        built.push(if *occur == Some(Occur::MustNot) {
            Expr::Not(Box::new(expr))
        } else {
            expr
        });
    }
    if built.is_empty() {
        return Ok(Expr::All);
    }
    let join = if any { Expr::Or } else { Expr::And };
    Ok(one_or(built, join))
}

fn leaf(leaf: &UserInputLeaf) -> Result<Expr, ParseError> {
    match leaf {
        UserInputLeaf::All => Ok(Expr::All),
        UserInputLeaf::Literal(literal) => word_leaf(literal),
        UserInputLeaf::Exists { field } => exists(field_of(field)?),
        UserInputLeaf::Regex { field, pattern } => {
            let field = field.as_deref().map_or(Ok(Field::Text), field_of)?;
            let re = compile(pattern)?;
            let needs = pattern_needs(&field, pattern);
            term(
                field,
                Pred::Regex(re, Said::Pattern(pattern.clone())),
                needs,
            )
        }
        UserInputLeaf::Range {
            field,
            lower,
            upper,
        } => {
            let Some(field) = field.as_deref().map(field_of).transpose()? else {
                return Err(refuse("a range needs a field, as in `status:>=500`"));
            };
            let end = |side, bound: &UserInputBound| {
                Ok(match bound {
                    UserInputBound::Unbounded => None,
                    UserInputBound::Inclusive(text) => {
                        Some(Bound::of(side, true, bound_value(&field, text)?))
                    }
                    UserInputBound::Exclusive(text) => {
                        Some(Bound::of(side, false, bound_value(&field, text)?))
                    }
                })
            };
            let low = end(Ordering::Greater, lower)?;
            let high = end(Ordering::Less, upper)?;
            if let (Some(a), Some(b)) = (&low, &high)
                && std::mem::discriminant(&a.value) != std::mem::discriminant(&b.value)
            {
                return Err(refuse(format!(
                    "{}: expected both ends of the range to be of one kind",
                    name_of(&field)
                )));
            }
            range_term(&field, low, high)
        }
        UserInputLeaf::Set { field, elements } => {
            let Some(field) = field.as_deref().map(field_of).transpose()? else {
                return Err(refuse("`IN` needs a field, as in `status:IN [502 503]`"));
            };
            if elements.is_empty() {
                return Err(refuse(format!(
                    "{}: expected a value inside `IN [...]`",
                    name_of(&field)
                )));
            }
            let mut any = Vec::with_capacity(elements.len());
            for element in elements {
                let word = Word {
                    pieces: quoted(element),
                };
                any.push(text_term(&field, word)?);
            }
            Ok(one_or(any, Expr::Or))
        }
    }
}

fn word_leaf(literal: &UserInputLiteral) -> Result<Expr, ParseError> {
    let UserInputLiteral {
        field_name,
        phrase,
        delimiter,
        slop,
        prefix,
    } = literal;
    let plain = *delimiter == Delimiter::None;
    let name = field_name.as_deref();
    if plain && matches!(phrase.as_str(), "&&" | "||" | "!") {
        return Err(refuse(format!(
            "expected a term, found `{phrase}` (quote it to search for the text)"
        )));
    }
    if name == Some("_exists_") {
        let named = if plain {
            pieces(phrase)
        } else {
            quoted(phrase)
        };
        return match named.as_slice() {
            [Piece::Literal(field)] => exists(field_of(field)?),
            _ => Err(bad_exists()),
        };
    }
    let field = name.map_or(Ok(Field::Text), field_of)?;
    if *slop > 0 {
        return near_term(&field, phrase, *slop);
    }
    if !plain {
        let mut pieces = quoted(phrase);
        if *prefix {
            pieces.push(Piece::AnyRun);
        }
        return text_term(&field, Word { pieces });
    }
    if let Some(rest) = phrase.strip_prefix('!')
        && !rest.is_empty()
    {
        // `!x` is `NOT x`. After a field Lucene has no such form, and inside `field:(...)` the
        // library does not say which was written.
        if let Some(name) = name {
            return Err(refuse(format!("write `-{name}:{rest}` instead of `!`")));
        }
        if rest.starts_with(['!', '-']) {
            return Err(refuse(format!("expected a term after `!`, found `{rest}`")));
        }
        return Ok(Expr::Not(Box::new(plain_word(field, rest)?)));
    }
    if let Some(name) = name {
        // `scheme://...` is an address to search for.
        if phrase.starts_with("//") {
            return plain_word(Field::Text, &format!("{name}:{phrase}"));
        }
        if phrase.starts_with(['<', '>']) {
            // The library reads a comparison with nothing to compare to as a word.
            return Err(refuse(format!("{NO_VALUE}{name}:{phrase}`")));
        }
    }
    plain_word(field, phrase)
}

/// An unquoted word: fuzzy if it ends in an unescaped `~` or `~N`.
fn plain_word(field: Field, written: &str) -> Result<Expr, ParseError> {
    if let Some((term, distance)) = written.rsplit_once('~')
        && distance.bytes().all(|b| b.is_ascii_digit() || b == b'.')
        && !term.is_empty()
        && term.bytes().rev().take_while(|b| *b == b'\\').count() % 2 == 0
    {
        return fuzzy_term(&field, term, distance);
    }
    let word = Word {
        pieces: pieces(written),
    };
    if word.stars_only() {
        return match field {
            Field::Text => Ok(Expr::All),
            field => exists(field),
        };
    }
    text_term(&field, word)
}

fn fuzzy_term(field: &Field, term: &str, distance: &str) -> Result<Expr, ParseError> {
    let distance = match distance {
        "" | "2" => 2,
        "0" => 0,
        "1" => 1,
        _ => {
            return Err(refuse(format!(
                "`~{distance}`: the edit distance is 0, 1 or 2"
            )));
        }
    };
    match pieces(term).as_slice() {
        [Piece::Literal(word)] if word.chars().all(words::is_word) && *field != Field::Time => {
            let fuzzy = Box::new(Fuzzy::new(word, distance));
            self::term(field.clone(), Pred::Fuzzy(fuzzy), Vec::new())
        }
        _ => Err(refuse(format!(
            "`{term}~`: a fuzzy term is one word of letters, digits and `_`; quote the text to \
             search for it"
        ))),
    }
}

fn near_term(field: &Field, phrase: &str, slop: u32) -> Result<Expr, ParseError> {
    let words = words::split(phrase);
    if words.is_empty() || words.len() > NEAR_WORDS || *field == Field::Time {
        return Err(refuse(format!(
            "`\"{phrase}\"~{slop}`: expected a phrase of 1 to {NEAR_WORDS} words"
        )));
    }
    term(field.clone(), Pred::Near(words, slop), Vec::new())
}

fn compile(source: &str) -> Result<Regex, ParseError> {
    RegexBuilder::new(source)
        .nest_limit(PATTERN_NESTING)
        .size_limit(PATTERN_BYTES)
        .dfa_size_limit(PATTERN_BYTES)
        .build()
        .map_err(|e| {
            // The crate's message draws the pattern over several lines; its last says what.
            let full = e.to_string();
            let why = full
                .lines()
                .last()
                .unwrap_or_default()
                .trim_start_matches("error: ");
            refuse(format!("expected a valid pattern ({why}) in `/{source}/`"))
        })
}

/// A pattern matching in any case.
fn folded(body: &str, whole: bool) -> Result<Regex, ParseError> {
    let flags = if cfg!(feature = "mut_case_matters") {
        "(?s)"
    } else {
        "(?si)"
    };
    let source = if whole && !cfg!(feature = "mut_value_is_substring") {
        format!("{flags}\\A(?:{body})\\z")
    } else {
        format!("{flags}{body}")
    };
    compile(&source)
}

/// A word or phrase as the field takes it.
fn text_term(field: &Field, word: Word) -> Result<Expr, ParseError> {
    let mut needs = Vec::new();
    let pred = match field {
        Field::Text => Pred::Regex(folded(&word.pattern(), false)?, Said::Text(word.pieces)),
        Field::Message => {
            if value_literal(word.literal()) {
                needs.push(Need::Folded(folded(&regex::escape(word.literal()), false)?));
            }
            Pred::Regex(folded(&word.pattern(), false)?, Said::Text(word.pieces))
        }
        Field::Time => {
            let span = parse_time(&word.text()).ok_or_else(|| bad_time(field))?;
            Pred::Range(
                Some(Bound::of(Ordering::Greater, true, Val::Time(span))),
                Some(Bound::of(Ordering::Less, true, Val::Time(span))),
            )
        }
        Field::Level => {
            let level = (!word.wild()).then(|| Level::parse(&word.text())).flatten();
            if let Some(level) = level {
                needs.push(Need::Folded(compile(&Level::raw_pattern(|l| l == level))?));
                let name = regex::escape(level.name());
                let pieces = vec![Piece::Literal(level.name().to_owned())];
                Pred::Equals(folded(&name, true)?, None, pieces)
            } else {
                Pred::Equals(folded(&word.pattern(), true)?, None, word.pieces)
            }
        }
        Field::Job | Field::Run | Field::Stream | Field::Path(_) => {
            let number = (!word.wild())
                .then(|| Number::parse(&word.text()))
                .flatten();
            let in_json = matches!(field, Field::Path(_));
            if in_json && number.is_none() && value_literal(word.literal()) {
                needs.push(Need::Folded(folded(&regex::escape(word.literal()), false)?));
            }
            Pred::Equals(folded(&word.pattern(), true)?, number, word.pieces)
        }
    };
    term(field.clone(), pred, needs)
}

fn exists(field: Field) -> Result<Expr, ParseError> {
    term(field, Pred::Exists, Vec::new())
}

fn term(field: Field, pred: Pred, mut needs: Vec<Need>) -> Result<Expr, ParseError> {
    // A field term can only hold in a line that spells the field's name.
    if let Field::Path(name) = &field {
        for part in name.split('.').filter(|p| raw_literal(p)) {
            let finder = memmem::Finder::new(part.as_bytes()).into_owned();
            needs.push(Need::Exact(Box::new(finder)));
        }
    }
    Ok(Expr::Term(Box::new(Term { field, pred, needs })))
}

fn range_term(field: &Field, low: Option<Bound>, high: Option<Bound>) -> Result<Expr, ParseError> {
    if low.is_none() && high.is_none() {
        return exists(field.clone());
    }
    let mut needs = Vec::new();
    if *field == Field::Level {
        let pattern = Level::raw_pattern(|l| {
            [&low, &high]
                .into_iter()
                .flatten()
                .all(|b| matches!(&b.value, Val::Level(v) if b.holds(l.cmp(v))))
        });
        needs.push(Need::Folded(compile(&pattern)?));
    }
    term(field.clone(), Pred::Range(low, high), needs)
}

/// The refusal of a list that joins terms both by `OR` and by a space, showing what it could mean.
fn ambiguous(items: &[(Option<Occur>, UserInputAst)]) -> ParseError {
    let (mut either, mut all) = (Vec::new(), Vec::new());
    for (occur, item) in items {
        let written = write(item);
        match occur {
            Some(Occur::Should) => either.push(written),
            Some(Occur::MustNot) => all.push(format!("-{written}")),
            _ => all.push(written),
        }
    }
    let first_is_either = items
        .first()
        .is_some_and(|(o, _)| *o == Some(Occur::Should));
    let all_of = all.join(" ");
    let spread = either.join(" OR ");
    let grouped = if first_is_either {
        let last = either.pop().unwrap_or_default();
        format!("{} OR ({last} {all_of})", either.join(" OR "))
    } else {
        let first = either.remove(0);
        either.insert(0, format!("({all_of} {first})"));
        either.join(" OR ")
    };
    refuse(format!(
        "`OR` beside a space can be read two ways: write `{all_of} ({spread})` or `{grouped}`"
    ))
}

/// A part of the tree written back as a query, for a refusal to show.
fn write(tree: &UserInputAst) -> String {
    match tree {
        UserInputAst::Boost(inner, _) => write(inner),
        UserInputAst::Leaf(leaf) => match &**leaf {
            UserInputLeaf::Literal(l) => {
                let value = match l.delimiter {
                    Delimiter::None => l.phrase.clone(),
                    _ => format!("\"{}\"", l.phrase.replace('"', "\\\"")),
                };
                match &l.field_name {
                    Some(name) => format!("{name}:{value}"),
                    None => value,
                }
            }
            UserInputLeaf::All => "*".to_owned(),
            UserInputLeaf::Exists { field } => format!("{field}:*"),
            UserInputLeaf::Regex { field, pattern } => {
                let pattern = pattern.replace('/', "\\/");
                match field {
                    Some(name) => format!("{name}:/{pattern}/"),
                    None => format!("/{pattern}/"),
                }
            }
            // The library's own form of these reads back.
            other => format!("{other:?}").replace('"', ""),
        },
        UserInputAst::Clause(items) => {
            let either = items.iter().all(|(o, _)| *o == Some(Occur::Should));
            let parts: Vec<_> = items
                .iter()
                .map(|(o, item)| match o {
                    Some(Occur::MustNot) => format!("-{}", write(item)),
                    _ => write(item),
                })
                .collect();
            let joined = parts.join(if either { " OR " } else { " " });
            match parts.len() {
                1 => joined,
                _ => format!("({joined})"),
            }
        }
    }
}

/// One expression as it is, several under `join`.
fn one_or(mut many: Vec<Expr>, join: fn(Vec<Expr>) -> Expr) -> Expr {
    match (many.len(), many.pop()) {
        (1, Some(only)) => only,
        (_, last) => {
            many.extend(last);
            join(many)
        }
    }
}
