//! What `matches` skips (the text prefilter, the members nothing asks for) changes no answer, where the text a
//! query compares is not the text the line spells: level names and numbers, numbers written another way,
//! escapes, colour codes, letters beyond ASCII. Queries and lines are made from one small vocabulary, so that
//! they meet. The reference reads every line whole and requires nothing of its text.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use logs_query::{Meta, parse, summarize};

struct Rng(u64);

impl Rng {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % n as u64) as usize
    }
    fn chance(&mut self, one_in: usize) -> bool {
        self.below(one_in) == 0
    }
    fn pick<'a>(&mut self, of: &[&'a str]) -> &'a str {
        of[self.below(of.len())]
    }
}

/// Keys as a line spells them.
const KEYS: &[&str] = &[
    "level",
    "l\\u0065vel",
    "severity",
    "lvl",
    "log.level",
    "@level",
    "message",
    "msg",
    "m\\u0073g",
    "event",
    "fields",
    "log",
    "status",
    "st\\u0061tus",
    "path",
    "user",
    "é",
];
/// Fields as a query names them.
const FIELDS: &[&str] = &[
    "level",
    "level",
    "message",
    "msg",
    "severity",
    "lvl",
    "log.level",
    "status",
    "path",
    "user",
    "user.msg",
    "fields.message",
    "é",
];
/// Words both sides use.
const WORDS: &[&str] = &[
    "error", "ERROR", "Err", "eror", "severe", "warn", "WARNING", "wrn", "info", "notice", "crit",
    "panic", "fatal", "40", "50", "41", "500", "5e2", "500.0", "1.0", "1", "true", "null", "é",
    "É", "tée", "ab-1", "K", "\u{212a}", "s", "ſevere", "verbose",
];
/// Values as a line spells them.
const SPELLED: &[&str] = &[
    "\"error\"",
    "\"severe\"",
    "\"SEVERE\"",
    "\"Err\"",
    "\"\\u0065rror\"",
    "\"WARNING\"",
    "\"wrn\"",
    "\"notice\"",
    "\"crit\"",
    "\"panic\"",
    "\"verbose\"",
    "\"ſevere\"",
    "\"error+2\"",
    "40",
    "50",
    "41",
    "\"40\"",
    "500",
    "5e2",
    "500.0",
    "5E2",
    "\"500\"",
    "\"5e2\"",
    "1.0",
    "1",
    "true",
    "\"true\"",
    "null",
    "\"é\"",
    "\"É\"",
    "\"\\u00e9\"",
    "\"tée\"",
    "\"ab-1\"",
    "\"ab\\u002d1\"",
    "\"\\u001b[31merror\\u001b[0m\"",
    "\"er\\u001b[0mror\"",
    "\"K\"",
    "\"\u{212a}\"",
    "\"a/b error\"",
    "\"a\\/b\"",
    "\"say \\\"error\\\"\"",
    "\"x\\nerror\"",
    "[\"warn\",500]",
];

fn value(r: &mut Rng, depth: usize) -> String {
    match r.below(12) {
        0 if depth < 2 => object(r, depth + 1),
        1 => format!("\"{} {}\"", r.pick(WORDS), r.pick(WORDS)),
        _ => r.pick(SPELLED).to_owned(),
    }
}

fn object(r: &mut Rng, depth: usize) -> String {
    let members: Vec<String> = (0..1 + r.below(4))
        .map(|_| format!("\"{}\":{}", r.pick(KEYS), value(r, depth)))
        .collect();
    format!("{{{}}}", members.join(","))
}

fn line(r: &mut Rng) -> String {
    let mut line = if r.chance(8) {
        format!("{} {}", r.pick(WORDS), r.pick(WORDS))
    } else {
        object(r, 0)
    };
    if r.chance(10) {
        let mut at = r.below(line.len());
        while !line.is_char_boundary(at) {
            at -= 1;
        }
        line.insert_str(at, "\u{1b}[32m");
    }
    if r.chance(30) {
        line.pop();
    }
    line
}

fn pattern(r: &mut Rng) -> String {
    let w = r.pick(WORDS);
    match r.below(6) {
        0 => format!("{w}[0-9]*"),
        1 => format!("(?i){w}"),
        2 => format!("{w}|{}", r.pick(WORDS)),
        3 => format!("^{w}"),
        _ => w.to_owned(),
    }
}

fn term(r: &mut Rng) -> String {
    let field = r.pick(FIELDS);
    let w = r.pick(WORDS);
    match r.below(10) {
        0 => w.to_owned(),
        1 => format!("\"{w}\""),
        2 | 3 => format!("{field}:{w}"),
        4..=6 => format!("{field}:/{}/", pattern(r)),
        7 => format!("{field}:{w}*"),
        8 => format!(
            "{field}:{}{}",
            r.pick(&[">", ">=", "<", "<="]),
            r.pick(&["warn", "error", "500", "1"])
        ),
        _ => format!("{field}:\"{w}\""),
    }
}

fn query(r: &mut Rng) -> String {
    let one = |r: &mut Rng| {
        let t = term(r);
        if r.chance(4) { format!("NOT {t}") } else { t }
    };
    match r.below(6) {
        0 => format!("{} {}", one(r), one(r)),
        1 => format!("{} OR {}", one(r), one(r)),
        _ => one(r),
    }
}

#[test]
fn skipping_changes_no_answer_over_one_vocabulary() {
    let mut r = Rng(0x0123_4567_89ab_cdef);
    let (mut asked, mut matched, mut wrong) = (0u32, 0u32, Vec::new());
    for _ in 0..40_000 {
        let written = query(&mut r);
        let Ok(q) = parse(&written) else { continue };
        let line = line(&mut r);
        let meta = Meta {
            job: "job",
            run: 1,
            stream: "stdout",
            time_ms: 0,
        };
        let whole = q.matches_without_prefilter(line.as_bytes(), &meta);
        asked += 1;
        matched += u32::from(whole);
        if q.matches(line.as_bytes(), &meta) != whole {
            wrong.push(format!(
                "`{written}` on {line}: reading everything says {whole}"
            ));
        } else if let Some(Some(summary)) = q.find(line.as_bytes(), &meta) {
            assert_eq!(summary, summarize(line.as_bytes()), "`{written}` on {line}");
        }
    }
    println!("{matched} of {asked} queries match their line");
    assert!(
        wrong.is_empty(),
        "{} differ, such as:\n{}",
        wrong.len(),
        wrong[..wrong.len().min(8)].join("\n")
    );
    assert!(
        asked > 300_000 && matched > asked / 20,
        "{matched} of {asked}"
    );
}
