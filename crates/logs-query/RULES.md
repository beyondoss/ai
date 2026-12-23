# The log query rules

What a query means. execd and log history both follow these; where code and this file disagree, the
code is wrong. `tests/cases.json` holds the examples as cases any implementation can run.

## A line

One line of a program's output, without its newline (a trailing `\r` is dropped), with four facts
about it: `job`, `run`, `stream` (`stdout` or `stderr`) and `timestamp`.

| Case                  | Rule                                                                                                                | Example                                   |
| --------------------- | ------------------------------------------------------------------------------------------------------------------- | ----------------------------------------- |
| colour codes          | terminal escape sequences are removed before matching, also from JSON strings                                       | `failed` matches `ESC[31mfailed ESC[0m`   |
| invalid UTF-8         | each bad part reads as `U+FFFD`; the rest of the line matches as usual                                              | `ok` matches `\xff ok`                    |
| a JSON line           | the whole line is one JSON object (spaces around it allowed)                                                        | `{"a":1}` has field `a`                   |
| any other line        | plain text: it has no fields and no `level`. Arrays, a prefix before `{`, or nesting deeper than 127 are plain text | `level:error` does not match `ERROR boom` |
| a repeated key        | the last one wins                                                                                                   | `a:2` matches `{"a":1,"a":2}`             |
| a line cut into parts | each part is a line of its own: a word across the cut is not found, and a part of a JSON line is plain text         |                                           |

## Words, phrases, patterns

A term with no `field:` searches the text of the line, as `grep` does. In a JSON line that is the
raw line, keys and punctuation included, not the decoded values.

| Case                     | Rule                                                                                                                                   | Example                                                                              |
| ------------------------ | -------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------ |
| a word                   | found anywhere, also inside a longer word                                                                                              | `time` matches `timeout`                                                             |
| case                     | any case (Unicode simple case folding)                                                                                                 | `ERROR` matches `error`                                                              |
| a phrase                 | the exact characters, in one run                                                                                                       | `"connection refused"`                                                               |
| a phrase across fields   | only if the raw line has it                                                                                                            | `"\"a\":1,\"b\""`                                                                    |
| JSON escapes             | a word sees the raw text; `message:` and other fields see the decoded value                                                            | `message:"say \"hi\""`                                                               |
| wildcards                | in an unquoted word `*` is any run of characters, `?` is one                                                                           | `time*out`, `v?`                                                                     |
| `*` alone                | every line                                                                                                                             | `*`                                                                                  |
| escaping                 | `\x` in a word is the character `x`. In quotes only `\"` and `\\` are escapes; any other `\` is itself                                 | `a\*b`, `"C:\new"`                                                                   |
| `/pattern/`              | a regular expression ([Rust syntax](https://docs.rs/regex/latest/regex/#syntax)), found anywhere; case matters unless it starts `(?i)` | `/ERR-[0-9]+/`                                                                       |
| what is a pattern        | the term starts with `/` and the next unescaped `/` ends it. Otherwise it is a word                                                    | `/health` and `/api/*` are words; `/tmp/` is a pattern; write `"/tmp/"` for the text |
| a slash inside a pattern | `\/`                                                                                                                                   | `/a\/b/`                                                                             |
| ordinary characters      | `'`, `~`, `^`, `+`, `[`, `]`, `{`, `}` in a word are themselves: no fuzzy, boost or `+term`                                            | `[error]`                                                                            |

## Fields

`name:value`, with no space after the colon. A name starts with a letter, `_` or `@`, and goes on
with letters, digits, `_ . - @` or `\x`. Names are case-sensitive; values are not.

A term with `//` right after its colon is an address, not a field: `http://api.local/x`,
`postgres://db` and `-s3://bucket` search the text, as words do. For a field whose value starts with
`//`, quote the value: `name:"//x"`.

| Case                      | Rule                                                                                                                        | Example                                                                     |
| ------------------------- | --------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------- |
| the value                 | the whole value, any case                                                                                                   | `path:/health` does not match `/healthz`                                    |
| phrase, wildcard, pattern | the same, against the value; a pattern is found anywhere in it                                                              | `path:/api/*`                                                               |
| numbers                   | if both sides are numbers (JSON number syntax) they compare as numbers, printed as `500`, `"500"` or `500.0`. `007` is text | `status:500`                                                                |
| booleans, null            | as the words `true`, `false`, `null`, printed either way                                                                    | `ok:false`                                                                  |
| arrays                    | matches if any element matches, at any depth of the path                                                                    | `tags:db` matches `{"tags":["db"]}`                                         |
| objects                   | have no value of their own, but exist                                                                                       | `error:*`, not `error:boom`                                                 |
| a dot                     | a key with a dot and nesting are the same; either matches                                                                   | `user.plan:pro` matches `{"user":{"plan":"pro"}}` and `{"user.plan":"pro"}` |
| exists                    | `name:*`: present and not `null` (an empty array is not present)                                                            | `error.stack:*`                                                             |
| a field the line lacks    | no match, so its negation matches                                                                                           | `-path:/health`                                                             |
| one of several            | `name:(a OR b)`; inside, `AND`, `OR`, `-` work and apply to the one field (so a negative number there is `\-5`)             | `status:(502 OR 503)`                                                       |

`job`, `run`, `stream` and `timestamp` are the facts about the line, never JSON keys. A program with
no name has its id as `job`.

## `level` and `message`

`level` is the first of these keys holding a string or whole number (not a list): `level`, `severity`, `lvl`,
`log.level`, `levelname`, `loglevel`, `@level`, `severity_text`, `SeverityText`.

| Level   | Also                                                                 | Number (pino, bunyan) |
| ------- | -------------------------------------------------------------------- | --------------------- |
| `trace` | `trc`                                                                | 10 to 19              |
| `debug` | `dbg`                                                                | 20 to 29              |
| `info`  | `information`, `informational`, `inf`, `notice`                      | 30 to 39              |
| `warn`  | `warning`, `wrn`                                                     | 40 to 49              |
| `error` | `err`, `eror`, `severe`                                              | 50 to 59              |
| `fatal` | `critical`, `crit`, `panic`, `dpanic`, `alert`, `emergency`, `emerg` | 60 to 69              |

Any case, and a `+N` or `-N` suffix is ignored (`ERROR+4`). A number counts only as two digits
between 10 and 69, not `3` or `30.0`. Anything else (`audit`) is its own text: `level:audit` finds
it, comparisons do not.

- `level:warn` also finds `WARNING` and `40`. `level:>=warn` is warn, error and fatal.
- A pattern or wildcard on `level` sees the names in the first column.
- Plain text has no level; we never guess one.

`message` is the first of `message`, `msg`, `@message`, `fields.message`, `event` holding a string.
In plain text it is the whole line. Unlike other fields, `message:x` finds `x` anywhere in it.

## Ranges

| Case              | Rule                                                                                                                                       | Example                         |
| ----------------- | ------------------------------------------------------------------------------------------------------------------------------------------ | ------------------------------- |
| forms             | `>`, `>=`, `<`, `<=`; `[a TO b]` includes both ends, `{a TO b}` neither, they mix; `*` is an open end                                      | `duration_ms:[500 TO *]`        |
| numbers           | compare numbers and numeric strings; other values do not match                                                                             | `status:>=500`                  |
| text              | compares character by character after lowercasing; only strings match                                                                      | `name:[a TO c]`                 |
| times             | a date or `YYYY-MM-DDTHH:MM[:SS[.fff]]` with `Z`, `±HH:MM` or nothing (UTC). It names the whole day, minute, second or millisecond written | `timestamp:>=2026-12-22T03:02Z` |
| `timestamp` alone | the same, as a match                                                                                                                       | `timestamp:2026-12-22`          |
| mixed or odd ends | refused: both ends are one kind, and a word starting with a digit must be a number or time                                                 | `duration:>1s` is an error      |
| `level`           | by severity                                                                                                                                | `level:[info TO warn]`          |

## Joining terms

| Case             | Rule                                                                   |
| ---------------- | ---------------------------------------------------------------------- |
| a space or `AND` | both                                                                   |
| `OR`             | either                                                                 |
| `-x` or `NOT x`  | not                                                                    |
| precedence       | `-`/`NOT`, then space and `AND`, then `OR`: `a b OR c` is `(a b) OR c` |
| brackets         | `a (b OR c)`                                                           |
| operators        | capitals only; `and` is a word                                         |
| an empty query   | every line                                                             |

## Refused

A query is refused, never partly run, with what was expected and at which character (counted from 1):
`expected a value after "status:>=" at character 10`. Among others: a missing term, bracket or quote;
`(` or `"` against a word; `name:` with nothing after it (quote it to search for the text); `--x`.

Limits: 4096 bytes, 32 levels of brackets and negations, 64 terms, 256 KiB compiled per pattern.

## Charts and fields

Charts count the lines the query matched, in the history API's shape, with these rules.

- Buckets start on multiples of `granularity`, so the first may begin before `start`; no line in the
  window is left out.
- `sum`, `avg`, `min`, `max` and percentiles skip a line whose field is not a number; it is not a 0.
- A percentile is within 1% of a value that was seen (nearest rank).
- A group or distinct value is the printed text; a line without the field groups under `""`. Arrays
  give their first element.
- Caps, each said in the answer: 50 groups (fewer when buckets × calculations exceed 100,000 cells),
  100,000 distinct values and percentile bins in all, 256 bytes of a group value. 1,500 buckets, 8
  calculations and 4 breakdowns are refused beyond.
- Fields: 200 names, 100 values counted for each, none over 128 bytes; the 10 commonest are given.
