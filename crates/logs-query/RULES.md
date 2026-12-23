# The log query rules

What a query means. It is Lucene's syntax as [`tantivy-query-grammar`](https://crates.io/crates/tantivy-query-grammar)
reads it, with the meaning given here. execd and log history both follow these; where code and this file disagree, the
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

| Case                     | Rule                                                                                                                                                                                                                                                                           | Example                                                                              |
| ------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------ |
| a word                   | found anywhere, also inside a longer word                                                                                                                                                                                                                                      | `time` matches `timeout`                                                             |
| case                     | any case (Unicode simple case folding)                                                                                                                                                                                                                                         | `ERROR` matches `error`                                                              |
| a phrase                 | the exact characters, in one run                                                                                                                                                                                                                                               | `"connection refused"`                                                               |
| a phrase across fields   | only if the raw line has it                                                                                                                                                                                                                                                    | `"\"a\":1,\"b\""`                                                                    |
| JSON escapes             | a word sees the raw text; `message:` and other fields see the decoded value                                                                                                                                                                                                    | `message:"say \"hi\""`                                                               |
| wildcards                | in an unquoted word `*` is any run of characters, `?` is one                                                                                                                                                                                                                   | `time*out`, `v?`                                                                     |
| `*` alone                | every line                                                                                                                                                                                                                                                                     | `*`                                                                                  |
| quotes                   | `"..."` or `'...'` is exact text                                                                                                                                                                                                                                               | `'connection refused'`                                                               |
| fuzzy                    | `word~` or `word~N`: some word within N edits (0, 1 or 2; 2 without a number). An edit adds, drops or changes a character, or swaps two neighbours                                                                                                                             | `conection~1`                                                                        |
| near                     | `"a b"~N`: the words of the phrase near each other, as Lucene's slop: give each a place of its own among the text's words and take away its place in the phrase; the largest result is at most N above the smallest. `b a` needs 2. At most 16 words; `~0` is the plain phrase | `"lost connection"~3`                                                                |
| a word, for both         | a longest run of letters, digits and `_`, so `a.b` is two words and `a_b` one. Any case. A bare term sees a JSON line's raw text, where `\nfoo` holds the word `nfoo`: use `message:`                                                                                          | `message:boom~`                                                                      |
| the term of a fuzzy      | one word: no wildcard, no punctuation (quote the text for that)                                                                                                                                                                                                                | `"~/.cache"`                                                                         |
| a prefix                 | `*` after a phrase: anything may follow (it matters for a field's whole value)                                                                                                                                                                                                 | `path:"/api"*`                                                                       |
| escaping in quotes       | `\` before any character is that character                                                                                                                                                                                                                                     | `"C:\\new"` is `C:\new`; `"C:\new"` is `C:new`                                       |
| escaping in a word       | `\` before punctuation is that character; a literal backslash before `*` needs quotes                                                                                                                                                                                          | `a\*b`                                                                               |
| `/pattern/`              | a regular expression ([Rust syntax](https://docs.rs/regex/latest/regex/#syntax)), found anywhere; case matters unless it starts `(?i)`                                                                                                                                         | `/ERR-[0-9]+/`                                                                       |
| what is a pattern        | the term starts with `/` and an unescaped `/` followed by a space, `)` or the end closes it. Otherwise it is a word                                                                                                                                                            | `/health` and `/api/*` are words; `/tmp/` is a pattern; write `"/tmp/"` for the text |
| a slash inside a pattern | `\/`                                                                                                                                                                                                                                                                           | `/a\/b/`                                                                             |
| not in a bare word       | `:` `'` `"` `[` `]` `{` `}` `(` `)` `^`: quote the text                                                                                                                                                                                                                        | `"can't"`, `"[error]"`                                                               |

## Fields

`name:value` (a space after the colon is allowed). Names are case-sensitive; values are not. A
value holding `:` or another character a bare word cannot is quoted: `addr:"localhost:80"`.
A word with a colon is a field, also `10:02`.

A term with `//` right after its colon is an address, not a field: `http://api.local/x`,
`postgres://db` and `-s3://bucket` search the text, as words do, also inside another field's
brackets. A scheme with `+` (`git+ssh://`) has to be quoted. For a field whose value starts with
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
| exists                    | `name:*` or `_exists_:name`: present and not `null` (an empty array is not present)                                         | `error.stack:*`                                                             |
| a field the line lacks    | no match, so its negation matches                                                                                           | `-path:/health`                                                             |
| one of several            | `name:(a OR b)`; inside, `AND`, `OR`, `-` work and apply to the one field (so a negative number there is `\-5`)             | `status:(502 OR 503)`                                                       |

`job`, `run`, `stream` and `timestamp` are the facts about the line, never JSON keys. A program with
no name has its id as `job`.

A set is another spelling: `status:IN [502 503]`. A field named inside another's brackets wins:
`a:(b:c)` is `b:c`, as in Lucene.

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

| Case                    | Rule                                                                                      |
| ----------------------- | ----------------------------------------------------------------------------------------- |
| a space, `AND`, `&&`    | both. `+x` is `x`                                                                         |
| `OR`, `\|\|`            | either                                                                                    |
| `-x`, `NOT x`, `!x`     | not. `!` stands against its word; before a field, phrase or bracket write `-` or `NOT`    |
| precedence              | `-`/`NOT`, then `AND`, then `OR`: `a AND b OR c` is `(a AND b) OR c`                      |
| `OR` with a space       | refused, as it can be read two ways: `a b OR c` is written `(a b) OR c` or `a (b OR c)`   |
| `\|\|` in a longer list | taken only between two sides (`a \|\| b`, `a AND b \|\| c`); chains are written with `OR` |
| `&&` beside `OR`        | refused: write `AND`                                                                      |
| brackets                | `a (b OR c)`                                                                              |
| operators               | capitals only; `and` is a word. Quoted or escaped (`"&&"`, `\!x`), a sign is text         |
| an empty query          | every line                                                                                |

One shape reads other than it looks: two `AND` chains joined by a space, `a AND b c AND d`, are read
as `(a AND b) OR (c AND d)`. The library gives the two the same tree. Write brackets or `AND`
throughout.

## Refused

A query is refused, never partly run, with what was wrong and, where the library says, at which
character (counted from 1): `missing keyword TO at character 11`. A comparison with nothing after
it at the end of the query names the end: `expected a value after ... at character 10` for
`status:>=`. Where it says nothing: `the query
could not be read`.
execd answers a refused query `400 invalid_query`, and names the place beside the sentence too, as `at`, counted from 0.
Also refused: boost (`^2`, a list has no ranking), `*:*`, `@2`, a range with no
field, `name:>=` with nothing after it, and `IN` as a bare word.

Limits: 512 bytes, 256 KiB compiled per pattern.

## Charts and fields

Charts count the lines the query matched, in the history API's shape, with these rules.

- Buckets start on multiples of `granularity`, so the first may begin before `start`; no line in the
  window is left out.
- `sum`, `avg`, `min`, `max` and percentiles skip a line whose field is not a number; it is not a 0.
- A percentile is within 1% of the value at rank `q × (n − 1)`, rounded down, of those seen. A
  magnitude up to 0.000000001 counts as 0.
- A group or distinct value is the printed text; a line without the field groups under `""`. Arrays
  give their first element.
- Caps, each said in the answer: 50 groups (fewer when buckets × calculations exceed 100,000 cells),
  100,000 distinct values in all, about half a million percentile counters (4 MiB) in all (a percentile series
  takes 128 for each thirteenfold span of its values, in each bucket and group), 256 bytes of a group
  value. 1,500 buckets, 8
  calculations and 4 breakdowns are refused beyond.
- Fields: 200 names, 100 values counted for each, none over 128 bytes; the 10 commonest are given.
