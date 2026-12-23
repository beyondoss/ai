//! The structure of `src/fault.rs`'s points: every effect execd has on the machine goes through `fault`, and every
//! row of the table is used. A direct call here is a place the simulation cannot stall, fail or kill.
//!
//! The source is read as tokens, so what is inside a macro is read too. It cannot see the type a method is on, nor
//! a `write!` or `writeln!` into a file: use `fault::write_all` for those.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::path::{Path, PathBuf};

use proc_macro2::{Delimiter, TokenStream, TokenTree};

/// `(file, function, why)`: a direct call that is right. `*` is every function of the file.
const ALLOWED: &[(&str, &str, &str)] = &[
    (
        "kept.rs",
        "to_file",
        "a write to anonymous memory, part of the spawn whose point is `jobs::start_kept`'s",
    ),
    (
        "kept.rs",
        "spawn",
        "the keeper's spawn of a job: its point is execd's, before it asks (`jobs::start_kept`)",
    ),
    ("fault.rs", "*", "the wrapper itself"),
    ("fault/channel.rs", "*", "the wire to the director"),
    (
        "log.rs",
        "*",
        "a log line: a point that logs would reach itself",
    ),
    (
        "main.rs",
        "*",
        "the binary's start, before and beside the server: the bearer's hand-off and one scan's thread",
    ),
    (
        "rest/fsops.rs",
        "head",
        "the file helper's answer to execd: a message between execd's own processes",
    ),
    (
        "rest/fsops.rs",
        "body",
        "the file helper's answer to execd: a message between execd's own processes",
    ),
    (
        "ring.rs",
        "fuzz_ring_with",
        "the fuzz target's scratch directory",
    ),
    (
        "rest/archive.rs",
        "read_capped",
        "drains a child's stderr into nothing",
    ),
];

/// Calls by path, matched by their last segments.
const PATHS: &[&str] = &[
    "fs::write",
    "fs::rename",
    "fs::remove_file",
    "fs::remove_dir",
    "fs::remove_dir_all",
    "fs::create_dir",
    "fs::create_dir_all",
    "fs::hard_link",
    "fs::set_permissions",
    "fs::copy",
    "fs::symlink",
    "fs::fchown",
    "fs::chown",
    "fs::lchown",
    "fs::mkdirat",
    "fs::unlinkat",
    "fs::renameat",
    "fs::linkat",
    "fs::symlinkat",
    "fs::fchmod",
    "fs::chmodat",
    "fs::chownat",
    "fs::ftruncate",
    "fs::fsync",
    "fs::fdatasync",
    "fs::fsetxattr",
    "fs::fremovexattr",
    "File::create",
    "File::create_new",
    "io::write",
    "io::copy",
    "net::bind",
    "UnixListener::bind",
    "unistd::write",
    "unistd::truncate",
    "unistd::ftruncate",
    "unistd::mkfifo",
    "unistd::unlink",
    "thread::spawn",
    "execd_cgroup::spawn_joined",
    "BufWriter::new",
];

/// The same, imported and called bare.
const BARE: &[&str] = &[
    "mkdirat",
    "unlinkat",
    "renameat",
    "linkat",
    "symlinkat",
    "fallocate",
    "fchown",
    "fchmod",
    "fsetxattr",
    "fremovexattr",
    "ftruncate",
];

/// Methods that are an effect whatever their arguments.
const METHODS: &[&str] = &[
    "write_all",
    "write_all_at",
    "write_at",
    "write_vectored",
    "set_len",
    "sync_data",
    "sync_all",
    "set_permissions",
    "set_times",
    "spawn_scoped",
];

struct Found {
    file: String,
    function: String,
    what: String,
}

fn ident(t: Option<&TokenTree>) -> Option<String> {
    match t {
        Some(TokenTree::Ident(i)) => Some(i.to_string()),
        _ => None,
    }
}

fn punct(t: Option<&TokenTree>, c: char) -> bool {
    matches!(t, Some(TokenTree::Punct(p)) if p.as_char() == c)
}

fn mentions(t: &TokenStream, names: &[&str]) -> bool {
    t.clone().into_iter().any(|t| match t {
        TokenTree::Ident(i) => names.iter().any(|n| i == n),
        TokenTree::Group(g) => mentions(&g.stream(), names),
        _ => false,
    })
}

/// The `a::b::c` that ends at `at`.
fn path_ending_at(t: &[TokenTree], at: usize) -> Vec<String> {
    let mut path = vec![ident(t.get(at)).unwrap_or_default()];
    let mut i = at;
    while i >= 3
        && punct(t.get(i - 1), ':')
        && punct(t.get(i - 2), ':')
        && let Some(seg) = ident(t.get(i - 3))
    {
        path.insert(0, seg);
        i -= 3;
    }
    path
}

/// Whether `word` stands between the start of this statement and `at`.
fn in_statement(t: &[TokenTree], at: usize, word: &str) -> bool {
    t[..at]
        .iter()
        .rev()
        .take_while(|t| !punct(Some(*t), ';'))
        .any(|t| matches!(t, TokenTree::Ident(i) if i == word))
}

/// Why the call of `t[at]` with `args` is an effect, if it is.
fn effect(t: &[TokenTree], at: usize, args: &TokenStream) -> Option<String> {
    let name = ident(t.get(at))?;
    let method = at > 0 && punct(t.get(at - 1), '.');
    let list: Vec<TokenTree> = args.clone().into_iter().collect();
    let flag = matches!(&list[..], [TokenTree::Ident(i)] if i == "true");
    let one = !list.is_empty()
        && !flag
        && list
            .iter()
            .position(|t| punct(Some(t), ','))
            .is_none_or(|i| i + 1 == list.len());
    let creates = (name == "openat" || name == "open") && mentions(args, &["O_CREAT", "CREATE"]);
    if creates {
        return Some(format!("{name} that creates"));
    }
    if method {
        let is = METHODS.contains(&name.as_str())
            || (name == "write" && one)
            || (matches!(name.as_str(), "spawn" | "exec") && list.is_empty())
            || (name == "spawn" && in_statement(t, at, "Builder"))
            || (matches!(name.as_str(), "create" | "create_new") && flag)
            || (name == "create" && in_statement(t, at, "DirBuilder"));
        return is.then(|| format!(".{name}()"));
    }
    let path = path_ending_at(t, at).join("::");
    let is = PATHS
        .iter()
        .any(|p| path == *p || path.ends_with(&format!("::{p}")))
        || BARE.contains(&path.as_str());
    // A declaration is not a call.
    (is && ident(t.get(at.wrapping_sub(1))).as_deref() != Some("fn")).then_some(path)
}

fn scan(stream: TokenStream, file: &str, function: &str, inside: bool, found: &mut Vec<Found>) {
    let t: Vec<TokenTree> = stream.into_iter().collect();
    let mut function = function.to_string();
    let mut i = 0;
    while i < t.len() {
        // `#[cfg(test)]` and what it is on: a test's own effects are not execd's.
        if punct(t.get(i), '#')
            && let Some(TokenTree::Group(g)) = t.get(i + 1)
            && ["cfg(test", "cfg(all(test"]
                .iter()
                .any(|c| g.stream().to_string().replace(' ', "").starts_with(c))
        {
            i += 2;
            while i < t.len()
                && !punct(t.get(i), ';')
                && !matches!(&t[i], TokenTree::Group(g) if g.delimiter() == Delimiter::Brace)
            {
                i += 1;
            }
            i += 1;
            continue;
        }
        if ident(t.get(i)).as_deref() == Some("fn")
            && let Some(name) = ident(t.get(i + 1))
        {
            function = name;
        }
        if let TokenTree::Group(g) = &t[i] {
            let call = g.delimiter() == Delimiter::Parenthesis && i > 0;
            let wrapped = call
                && ident(t.get(i - 1)).is_some()
                && path_ending_at(&t, i - 1).iter().any(|s| s == "fault");
            if call
                && !inside
                && !wrapped
                && let Some(what) = effect(&t, i - 1, &g.stream())
            {
                found.push(Found {
                    file: file.into(),
                    function: function.clone(),
                    what,
                });
            }
            scan(g.stream(), file, &function, inside || wrapped, found);
        }
        i += 1;
    }
}

fn src() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("src")
}

fn sources(dir: &Path, all: &mut Vec<(String, String)>) {
    for e in std::fs::read_dir(dir).unwrap() {
        let path = e.unwrap().path();
        if path.is_dir() {
            sources(&path, all);
        } else if path.extension().is_some_and(|x| x == "rs") {
            let name = path
                .strip_prefix(src())
                .unwrap()
                .to_string_lossy()
                .into_owned();
            all.push((name, std::fs::read_to_string(&path).unwrap()));
        }
    }
}

fn found_in(file: &str, text: &str) -> Vec<Found> {
    let mut found = Vec::new();
    let tokens: TokenStream = text.parse().unwrap_or_else(|e| panic!("{file}: {e}"));
    scan(tokens, file, "", false, &mut found);
    found
}

#[test]
fn every_effect_goes_through_fault() {
    let mut all = Vec::new();
    sources(&src(), &mut all);
    let mut used = vec![false; ALLOWED.len()];
    let mut direct = Vec::new();
    for (file, text) in &all {
        for f in found_in(file, text) {
            match ALLOWED
                .iter()
                .position(|a| a.0 == f.file && (a.1 == "*" || a.1 == f.function))
            {
                Some(i) => used[i] = true,
                None => direct.push(format!("{} fn {}: {}", f.file, f.function, f.what)),
            }
        }
    }
    assert!(
        direct.is_empty(),
        "direct effects (wrap them in `fault::io` or `fault::write`):\n{}",
        direct.join("\n")
    );
    // An entry that allows nothing would let the next direct call through unseen.
    let stale: Vec<_> = ALLOWED
        .iter()
        .zip(&used)
        .filter(|(a, used)| !**used && !a.0.starts_with("fault"))
        .collect();
    assert!(stale.is_empty(), "nothing needs these entries: {stale:?}");
}

/// The check above can see what it is for.
#[test]
fn a_direct_effect_is_seen() {
    for direct in [
        "fn f() { std::fs::rename(a, b) }",
        "fn f() { file.write_all(b) }",
        "fn f() { m! { rustix::io::write(&fd, b) } }",
        "fn f() { OpenOptions::new().create_new(true).open(p) }",
        "fn f() { cmd.spawn() }",
        "fn f() { std::thread::Builder::new().name(n).spawn(move || ()) }",
        "fn f() { DirBuilder::new().mode(0o700).create(p) }",
        "fn f() { openat(d, n, OFlags::CREATE, m) }",
    ] {
        assert_eq!(found_in("x.rs", direct).len(), 1, "{direct}");
    }
    for fine in [
        "fn f() { fault::io(At::X, who, || std::fs::rename(a, b)) }",
        "fn f() { crate::fault::write_all(At::X, who, b, |b| file.write_all(b)) }",
        "#[cfg(test)] mod tests { fn f() { std::fs::rename(a, b) } }",
        "fn f() { lock.write().insert(x); tokio::spawn(task); }",
    ] {
        assert!(found_in("x.rs", fine).is_empty(), "{fine}");
    }
}

/// Every row is reached by some code, through the form it says.
#[test]
fn every_point_in_the_table_is_used_as_it_says() {
    let mut all = Vec::new();
    sources(&src(), &mut all);
    let text: String = all
        .iter()
        .filter(|(f, _)| f != "fault/table.rs")
        .map(|(_, t)| t.as_str())
        .collect::<String>()
        .split_whitespace()
        .collect();
    let table = std::fs::read_to_string(src().join("fault/table.rs")).unwrap();
    let variants: Vec<(&str, &str)> = table
        .lines()
        .filter(|l| l.trim_end().ends_with("\";"))
        .map(|l| {
            let mut w = l.split_whitespace();
            (w.next().unwrap(), w.next().unwrap().trim_matches('"'))
        })
        .collect();
    assert_eq!(variants.len(), execd::__points::TABLE.len());
    let mut names = std::collections::HashSet::new();
    for ((variant, name), row) in variants.iter().zip(execd::__points::TABLE) {
        assert_eq!(*name, row.name);
        assert!(names.insert(row.name), "two rows are named {name}");
        let used = text.match_indices(&format!("At::{variant}")).any(|(i, m)| {
            !text[i + m.len()..].starts_with(|c: char| c.is_alphanumeric() || c == '_')
        });
        assert!(used, "nothing reaches {name} (At::{variant})");
        // A point of an effect made elsewhere (`fault::elsewhere`) is one a hold waits at without a thread,
        // unless the effect is also made at it (`fault::io`), which holds one.
        let asynchronous = text.contains(&format!("::point(At::{variant},"))
            || text.contains(&format!("_async(At::{variant},"))
            || (text.contains(&format!("::elsewhere(At::{variant},"))
                && !text.contains(&format!("::io(At::{variant},")));
        // A point a write goes through must be one a director can cut short.
        let writes = ["write(", "write_all(", "write_async(", "write_all_async("]
            .iter()
            .any(|w| text.contains(&format!("fault::{w}At::{variant},")));
        assert_eq!(
            writes,
            row.words & execd::__points::SHORT != 0,
            "{name}'s words"
        );
        assert_eq!(
            asynchronous,
            row.form == execd::__points::Form::Async,
            "{name}'s form"
        );
    }
}
