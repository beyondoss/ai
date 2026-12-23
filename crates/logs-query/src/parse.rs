//! The parser: one pass, recursive descent, every refusal naming its character.
//!
//! `tantivy-query-grammar` is not used: its tree cannot tell `a b OR c` from the other groupings a
//! space-means-AND language needs, its strict parser reports no position, and it accepts boost and
//! slop by dropping them.

use std::cmp::Ordering;
use std::fmt;

use memchr::memmem;
use regex::{Regex, RegexBuilder};

use crate::eval::{Bound, Expr, Field, Need, Pred, Query, Said, Term, Val};
use crate::level::Level;
use crate::value::{Number, parse_time};
use crate::view::Piece;

/// The longest query taken, in bytes.
pub const MAX_QUERY_BYTES: usize = 4096;
/// The deepest nesting of brackets and negations taken.
pub const MAX_DEPTH: usize = 32;
/// The most terms in one query.
pub const MAX_TERMS: usize = 64;
/// The most one pattern may compile to.
const PATTERN_BYTES: usize = 256 * 1024;

/// Why a query was refused.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParseError {
    /// The character it was found at, from 1.
    pub at: usize,
    /// What was expected there.
    pub message: String,
}

impl fmt::Display for ParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} at character {}", self.message, self.at)
    }
}

impl std::error::Error for ParseError {}

/// Parse a query. An empty one matches every line.
pub fn parse(query: &str) -> Result<Query, ParseError> {
    if query.len() > MAX_QUERY_BYTES {
        return Err(ParseError {
            at: query.chars().count(),
            message: format!("expected a query of at most {MAX_QUERY_BYTES} bytes, found more"),
        });
    }
    let mut p = Parser {
        src: query,
        pos: 0,
        depth: 0,
        terms: 0,
    };
    p.space();
    if p.peek().is_none() {
        return Ok(Query::new(Expr::All));
    }
    let expr = p.or(None)?;
    p.space();
    match p.peek() {
        None => Ok(Query::new(expr)),
        // `or` stops only at the end or at a bracket it did not open.
        Some(_) => Err(p.error("found `)` with no `(` before it")),
    }
}

struct Parser<'a> {
    src: &'a str,
    pos: usize,
    depth: usize,
    terms: usize,
}

/// A word as written.
struct Word {
    text: String,
    pieces: Vec<Piece>,
    stars_only: bool,
}

impl Word {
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

fn boundary(c: Option<char>) -> bool {
    c.is_none_or(|c| c.is_whitespace() || c == ')')
}

fn name_start(c: char) -> bool {
    c.is_alphabetic() || c == '_' || c == '@' || c == '\\'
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

impl<'a> Parser<'a> {
    fn rest(&self) -> &'a str {
        &self.src[self.pos..]
    }

    fn peek(&self) -> Option<char> {
        self.rest().chars().next()
    }

    fn bump(&mut self) -> Option<char> {
        let c = self.peek()?;
        self.pos += c.len_utf8();
        Some(c)
    }

    fn eat(&mut self, c: char) -> bool {
        let found = self.peek() == Some(c);
        if found {
            self.bump();
        }
        found
    }

    fn space(&mut self) {
        while self.peek().is_some_and(char::is_whitespace) {
            self.bump();
        }
    }

    fn column(&self, pos: usize) -> usize {
        self.src[..pos].chars().count() + 1
    }

    fn error_at(&self, pos: usize, message: impl Into<String>) -> ParseError {
        ParseError {
            at: self.column(pos),
            message: message.into(),
        }
    }

    fn error(&self, message: impl Into<String>) -> ParseError {
        self.error_at(self.pos, message)
    }

    /// Whether `word` is next as an operator.
    fn at_keyword(&self, word: &str) -> bool {
        self.rest().strip_prefix(word).is_some_and(|r| {
            let next = r.chars().next();
            boundary(next) || next == Some('(')
        })
    }

    fn keyword(&mut self, word: &str) -> bool {
        let found = self.at_keyword(word);
        if found {
            self.pos += word.len();
        }
        found
    }

    fn deeper(&mut self) -> Result<(), ParseError> {
        self.depth += 1;
        if self.depth > MAX_DEPTH {
            return Err(self.error(format!(
                "expected at most {MAX_DEPTH} nested brackets and negations, found more"
            )));
        }
        Ok(())
    }

    fn or(&mut self, field: Option<&Field>) -> Result<Expr, ParseError> {
        let mut any = vec![self.and(field)?];
        loop {
            self.space();
            if !self.keyword("OR") {
                break;
            }
            self.space();
            self.operand("OR")?;
            any.push(self.and(field)?);
        }
        Ok(one_or(any, Expr::Or))
    }

    fn and(&mut self, field: Option<&Field>) -> Result<Expr, ParseError> {
        let mut all = vec![self.unary(field)?];
        loop {
            self.space();
            if matches!(self.peek(), None | Some(')')) || self.at_keyword("OR") {
                break;
            }
            if self.keyword("AND") {
                self.space();
                self.operand("AND")?;
            }
            if cfg!(feature = "mut_or_binds_tighter") {
                let mut any = vec![self.unary(field)?];
                self.space();
                while self.keyword("OR") {
                    self.space();
                    any.push(self.unary(field)?);
                    self.space();
                }
                all.push(one_or(any, Expr::Or));
                continue;
            }
            all.push(self.unary(field)?);
        }
        Ok(one_or(all, Expr::And))
    }

    /// A term must come next, after `operator`.
    fn operand(&self, operator: &str) -> Result<(), ParseError> {
        if matches!(self.peek(), None | Some(')'))
            || self.at_keyword("AND")
            || self.at_keyword("OR")
        {
            return Err(self.error(format!("expected a term after {operator}")));
        }
        Ok(())
    }

    fn unary(&mut self, field: Option<&Field>) -> Result<Expr, ParseError> {
        if self.at_keyword("AND") || self.at_keyword("OR") {
            return Err(
                self.error("expected a term before the operator (quote it to search for the word)")
            );
        }
        let negated = if self.keyword("NOT") {
            self.space();
            self.operand("NOT")?;
            true
        } else if self.peek() == Some('-') {
            self.bump();
            if boundary(self.peek()) || self.peek() == Some('-') {
                return Err(
                    self.error("expected a term after `-` (quote it to search for the text)")
                );
            }
            true
        } else {
            false
        };
        if negated {
            self.deeper()?;
            let inner = self.unary(field)?;
            self.depth -= 1;
            return Ok(Expr::Not(Box::new(inner)));
        }
        self.primary(field)
    }

    fn primary(&mut self, field: Option<&Field>) -> Result<Expr, ParseError> {
        if self.peek() == Some('(') {
            return self.group(field);
        }
        let start = self.pos;
        let expr = match (field, self.name()) {
            (None, Some(name)) => self.value_of(name, start)?,
            (Some(_), Some(_)) => {
                return Err(self.error_at(
                    start,
                    "expected a value inside `field:(...)`, found another field",
                ));
            }
            (None, None) => self.value(&Field::Text, start)?,
            (Some(field), None) => self.value(field, start)?,
        };
        self.end_of_term()?;
        Ok(expr)
    }

    fn end_of_term(&self) -> Result<(), ParseError> {
        match self.peek() {
            c if boundary(c) => Ok(()),
            Some(c) => Err(self.error(format!(
                "expected a space before `{c}` (quote the text to search for it)"
            ))),
            None => Ok(()),
        }
    }

    fn group(&mut self, field: Option<&Field>) -> Result<Expr, ParseError> {
        let open = self.column(self.pos);
        self.bump();
        self.deeper()?;
        self.space();
        if matches!(self.peek(), None | Some(')')) {
            return Err(self.error("expected a term after `(`"));
        }
        let inner = self.or(field)?;
        self.space();
        if !self.eat(')') {
            return Err(self.error(format!("expected `)` to close the `(` at character {open}")));
        }
        self.depth -= 1;
        self.end_of_term()?;
        Ok(inner)
    }

    /// `name:` if one is next.
    fn name(&mut self) -> Option<String> {
        let mut chars = self.rest().char_indices().peekable();
        if !chars.peek().is_some_and(|(_, c)| name_start(*c)) {
            return None;
        }
        let mut name = String::new();
        while let Some((i, c)) = chars.next() {
            match c {
                // `scheme://...` is an address to search for, not a field.
                ':' if self.rest()[i + 1..].starts_with("//") => return None,
                ':' => {
                    self.pos += i + 1;
                    return Some(name);
                }
                '\\' => name.push(chars.next()?.1),
                c if c.is_alphanumeric() || "_.-@".contains(c) => name.push(c),
                _ => return None,
            }
        }
        None
    }

    /// What follows `name:`.
    fn value_of(&mut self, name: String, start: usize) -> Result<Expr, ParseError> {
        let field = match name.as_str() {
            "job" => Field::Job,
            "run" => Field::Run,
            "stream" => Field::Stream,
            "timestamp" => Field::Time,
            "level" => Field::Level,
            "message" => Field::Message,
            _ => Field::Path(name),
        };
        match self.peek() {
            Some('(') => self.group(Some(&field)),
            c if boundary(c) => Err(self.missing_value(start)),
            _ => self.value(&field, start),
        }
    }

    fn missing_value(&self, start: usize) -> ParseError {
        let written = &self.src[start..self.pos];
        self.error(format!("expected a value after \"{written}\""))
    }

    /// A phrase, a pattern or a word.
    fn value(&mut self, field: &Field, start: usize) -> Result<Expr, ParseError> {
        let at = self.pos;
        if *field != Field::Text {
            match self.peek() {
                Some('>' | '<') => return self.comparison(field, start),
                Some('[' | '{') => return self.range(field),
                _ => {}
            }
        }
        if self.peek() == Some('"') {
            let text = self.quoted()?;
            let pieces = if text.is_empty() {
                Vec::new()
            } else {
                vec![Piece::Literal(text.clone())]
            };
            let word = Word {
                text,
                pieces,
                stars_only: false,
            };
            return self.text_term(field, word, at);
        }
        if let Some((source, len)) = self.pattern() {
            if source.is_empty() {
                return Err(self.error("expected a pattern between the slashes"));
            }
            let re = self.compile(&source, at)?;
            self.pos += len;
            return self.term(
                field.clone(),
                Pred::Regex(re, Said::Pattern(source)),
                Vec::new(),
                at,
            );
        }
        let word = self.word(&[])?;
        if word.text.is_empty() {
            return Err(self.missing_value(start));
        }
        if word.stars_only {
            return match field {
                Field::Text => Ok(Expr::All),
                _ => self.exists(field.clone(), at),
            };
        }
        self.text_term(field, word, at)
    }

    fn quoted(&mut self) -> Result<String, ParseError> {
        let open = self.column(self.pos);
        self.bump();
        let mut text = String::new();
        loop {
            match self.bump() {
                None => {
                    return Err(self.error(format!(
                        "expected `\"` to close the quote at character {open}"
                    )));
                }
                Some('"') => return Ok(text),
                Some('\\') if matches!(self.peek(), Some('"' | '\\')) => {
                    text.extend(self.bump());
                }
                Some(c) => text.push(c),
            }
        }
    }

    /// The `/pattern/` next, if the first unescaped `/` ends the term: its source and its length.
    fn pattern(&self) -> Option<(String, usize)> {
        let mut chars = self.rest().strip_prefix('/')?.char_indices();
        let mut source = String::new();
        while let Some((i, c)) = chars.next() {
            match c {
                '/' => {
                    let len = i + 2;
                    return boundary(self.rest()[len..].chars().next()).then_some((source, len));
                }
                '\\' => {
                    let (_, next) = chars.next()?;
                    if next != '/' {
                        source.push('\\');
                    }
                    source.push(next);
                }
                c => source.push(c),
            }
        }
        None
    }

    /// An unquoted word, up to a space, a bracket, a quote or one of `stop`.
    fn word(&mut self, stop: &[char]) -> Result<Word, ParseError> {
        let (mut text, mut run) = (String::new(), String::new());
        let mut pieces = Vec::new();
        let mut stars_only = true;
        while let Some(c) = self.peek() {
            if c.is_whitespace() || "()\"".contains(c) || stop.contains(&c) {
                break;
            }
            self.bump();
            stars_only &= c == '*';
            if c == '*' || c == '?' {
                text.push(c);
                if !run.is_empty() {
                    pieces.push(Piece::Literal(std::mem::take(&mut run)));
                }
                pieces.push(if c == '*' {
                    Piece::AnyRun
                } else {
                    Piece::AnyOne
                });
                continue;
            }
            let c = if c == '\\' {
                self.bump()
                    .ok_or_else(|| self.error("expected a character after `\\`"))?
            } else {
                c
            };
            text.push(c);
            run.push(c);
        }
        if !run.is_empty() {
            pieces.push(Piece::Literal(run));
        }
        Ok(Word {
            stars_only: stars_only && !text.is_empty(),
            text,
            pieces,
        })
    }

    fn compile(&self, source: &str, at: usize) -> Result<Regex, ParseError> {
        RegexBuilder::new(source)
            .nest_limit(MAX_DEPTH as u32)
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
                self.error_at(at, format!("expected a valid pattern ({why})"))
            })
    }

    /// A pattern matching in any case.
    fn folded(&self, body: &str, whole: bool, at: usize) -> Result<Regex, ParseError> {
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
        self.compile(&source, at)
    }

    /// A word or phrase as the field takes it.
    fn text_term(&mut self, field: &Field, word: Word, at: usize) -> Result<Expr, ParseError> {
        let mut needs = Vec::new();
        let pred = match field {
            Field::Text => Pred::Regex(
                self.folded(&word.pattern(), false, at)?,
                Said::Text(word.pieces),
            ),
            Field::Message => {
                if value_literal(word.literal()) {
                    needs.push(Need::Folded(self.folded(
                        &regex::escape(word.literal()),
                        false,
                        at,
                    )?));
                }
                Pred::Regex(
                    self.folded(&word.pattern(), false, at)?,
                    Said::Text(word.pieces),
                )
            }
            Field::Time => {
                let span = parse_time(&word.text).ok_or_else(|| {
                    self.error_at(at, "expected a time like 2026-12-22T03:02:00Z")
                })?;
                Pred::Range(
                    Some(Bound::of(Ordering::Greater, true, Val::Time(span))),
                    Some(Bound::of(Ordering::Less, true, Val::Time(span))),
                )
            }
            Field::Level => {
                let level = (!word.wild()).then(|| Level::parse(&word.text)).flatten();
                if let Some(level) = level {
                    needs.push(Need::Folded(
                        self.compile(&Level::raw_pattern(|l| l == level), at)?,
                    ));
                    let name = regex::escape(level.name());
                    let pieces = vec![Piece::Literal(level.name().to_owned())];
                    Pred::Equals(self.folded(&name, true, at)?, None, pieces)
                } else {
                    Pred::Equals(self.folded(&word.pattern(), true, at)?, None, word.pieces)
                }
            }
            Field::Job | Field::Run | Field::Stream | Field::Path(_) => {
                let number = (!word.wild()).then(|| Number::parse(&word.text)).flatten();
                let in_json = matches!(field, Field::Path(_));
                if in_json && number.is_none() && value_literal(word.literal()) {
                    needs.push(Need::Folded(self.folded(
                        &regex::escape(word.literal()),
                        false,
                        at,
                    )?));
                }
                Pred::Equals(self.folded(&word.pattern(), true, at)?, number, word.pieces)
            }
        };
        self.term(field.clone(), pred, needs, at)
    }

    fn exists(&mut self, field: Field, at: usize) -> Result<Expr, ParseError> {
        self.term(field, Pred::Exists, Vec::new(), at)
    }

    fn term(
        &mut self,
        field: Field,
        pred: Pred,
        mut needs: Vec<Need>,
        at: usize,
    ) -> Result<Expr, ParseError> {
        self.terms += 1;
        if self.terms > MAX_TERMS {
            return Err(self.error_at(
                at,
                format!("expected at most {MAX_TERMS} terms, found more"),
            ));
        }
        // A field term can only hold in a line that spells the field's name.
        if let Field::Path(name) = &field {
            for part in name.split('.').filter(|p| raw_literal(p)) {
                let finder = memmem::Finder::new(part.as_bytes()).into_owned();
                needs.push(Need::Exact(Box::new(finder)));
            }
        }
        Ok(Expr::Term(Box::new(Term { field, pred, needs })))
    }

    fn comparison(&mut self, field: &Field, start: usize) -> Result<Expr, ParseError> {
        let at = self.pos;
        let side = if self.bump() == Some('>') {
            Ordering::Greater
        } else {
            Ordering::Less
        };
        let inclusive = self.eat('=');
        if boundary(self.peek()) {
            return Err(self.missing_value(start));
        }
        let value = self
            .bound(field, &[])?
            .ok_or_else(|| self.missing_value(start))?;
        let bound = Bound::of(side, inclusive, value);
        let (low, high) = if side == Ordering::Greater {
            (Some(bound), None)
        } else {
            (None, Some(bound))
        };
        self.range_term(field, low, high, at)
    }

    fn range(&mut self, field: &Field) -> Result<Expr, ParseError> {
        let at = self.pos;
        let low_inclusive = self.bump() == Some('[');
        self.space();
        let low = self.end_of_range(field)?;
        self.space();
        if !self.keyword("TO") {
            return Err(self.error("expected TO between the ends of the range"));
        }
        self.space();
        let high = self.end_of_range(field)?;
        self.space();
        let high_inclusive = match self.peek() {
            Some(']') => true,
            Some('}') => false,
            _ => return Err(self.error("expected `]` or `}` to end the range")),
        };
        self.bump();
        if let (Some(a), Some(b)) = (&low, &high)
            && std::mem::discriminant(a) != std::mem::discriminant(b)
        {
            return Err(self.error_at(at, "expected both ends of the range to be of one kind"));
        }
        let low = low.map(|v| Bound::of(Ordering::Greater, low_inclusive, v));
        let high = high.map(|v| Bound::of(Ordering::Less, high_inclusive, v));
        self.range_term(field, low, high, at)
    }

    /// One end of `[a TO b]`: `None` for `*`.
    fn end_of_range(&mut self, field: &Field) -> Result<Option<Val>, ParseError> {
        let stop = [']', '}'];
        if self.rest().starts_with('*')
            && self.rest()[1..]
                .chars()
                .next()
                .is_none_or(|c| c.is_whitespace() || stop.contains(&c))
        {
            self.bump();
            return Ok(None);
        }
        match self.bound(field, &stop)? {
            Some(v) => Ok(Some(v)),
            None => Err(self.error("expected a value or `*` as an end of the range")),
        }
    }

    /// A value to compare against, typed by what it looks like and what the field holds.
    fn bound(&mut self, field: &Field, stop: &[char]) -> Result<Option<Val>, ParseError> {
        let at = self.pos;
        let (text, quoted) = if self.peek() == Some('"') {
            (self.quoted()?, true)
        } else {
            (self.word(stop)?.text, false)
        };
        if text.is_empty() && !quoted {
            return Ok(None);
        }
        let value =
            match field {
                Field::Level => Val::Level(Level::parse(&text).ok_or_else(|| {
                    self.error_at(
                        at,
                        "expected a level: trace, debug, info, warn, error or fatal",
                    )
                })?),
                Field::Time => Val::Time(parse_time(&text).ok_or_else(|| {
                    self.error_at(at, "expected a time like 2026-12-22T03:02:00Z")
                })?),
                Field::Run => Val::Num(
                    Number::parse(&text).ok_or_else(|| self.error_at(at, "expected a number"))?,
                ),
                _ => {
                    if let Some(n) = Number::parse(&text) {
                        Val::Num(n)
                    } else if let Some(span) = parse_time(&text) {
                        Val::Time(span)
                    } else if text.starts_with(|c: char| c.is_ascii_digit()) {
                        return Err(self
                            .error_at(at, format!("expected a number or a time, found `{text}`")));
                    } else {
                        Val::Text(text.chars().flat_map(char::to_lowercase).collect())
                    }
                }
            };
        Ok(Some(value))
    }

    fn range_term(
        &mut self,
        field: &Field,
        low: Option<Bound>,
        high: Option<Bound>,
        at: usize,
    ) -> Result<Expr, ParseError> {
        if low.is_none() && high.is_none() {
            return self.exists(field.clone(), at);
        }
        let mut needs = Vec::new();
        if *field == Field::Level {
            let pattern = Level::raw_pattern(|l| {
                [&low, &high]
                    .into_iter()
                    .flatten()
                    .all(|b| matches!(&b.value, Val::Level(v) if b.holds(l.cmp(v))))
            });
            needs.push(Need::Folded(self.compile(&pattern, at)?));
        }
        self.term(field.clone(), Pred::Range(low, high), needs, at)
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
