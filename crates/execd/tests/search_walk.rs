//! The search walk (`walk_paid`, which pays for every entry it reads) decides exactly as `ignore::Walk` does:
//! the same files, in the same order, whatever ignore files sit at whichever levels. The oracle is the
//! `WalkBuilder` configuration the search used before the budget (`hidden(false)`, no global ignore, no
//! repository needed, `.git` skipped, names sorted).
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
use std::path::Path;

/// `ignore` decides one class of ignore file at a time across every level, deepest first, and only then
/// the next class (`.ignore` before `.gitignore`). A parent's `.ignore` whitelist therefore beats a child's
/// `.gitignore` ignore; the deepest-level-first rule of a single class list gets this wrong.
#[test]
fn a_class_decides_across_levels_before_the_next_class_is_asked() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    std::fs::create_dir(root.join("sub")).unwrap();
    std::fs::write(root.join(".ignore"), "!keep.log\n").unwrap();
    std::fs::write(root.join("sub/.gitignore"), "*.log\n").unwrap();
    std::fs::write(root.join("sub/keep.log"), "x").unwrap();
    std::fs::write(root.join("sub/drop.log"), "x").unwrap();
    let want = execd::__walk::files(root).1;
    assert!(want.contains(&root.join("sub/keep.log")));
    assert!(!want.contains(&root.join("sub/drop.log")));
    assert_eq!(execd::__walk::files(root).0, want);
}

/// `ignore` loads the parents' rules from the canonical root (`Ignore::add_parents` canonicalizes the path), so
/// a root that is a symlink takes the rules of its target's ancestors, not of the link's.
#[test]
fn a_symlinked_root_takes_the_rules_of_its_canonical_ancestors() {
    let t = tempfile::tempdir().unwrap();
    let t = t.path();
    std::fs::create_dir_all(t.join("real/proj")).unwrap();
    std::fs::write(t.join("real/.gitignore"), "*.log\n").unwrap();
    std::fs::write(t.join("real/proj/x.log"), "x").unwrap();
    std::fs::write(t.join("real/proj/y.txt"), "x").unwrap();
    std::os::unix::fs::symlink(t.join("real/proj"), t.join("link")).unwrap();
    let (got, want) = execd::__walk::files(&t.join("link"));
    assert_eq!(want, vec![t.join("link/y.txt")]);
    assert_eq!(got, want);
}

/// And the reverse: the link's own (lexical) parent has rules the target's ancestors do not.
#[test]
fn a_symlinked_root_ignores_the_rules_of_its_lexical_ancestors() {
    let t = tempfile::tempdir().unwrap();
    let t = t.path();
    std::fs::create_dir_all(t.join("real/proj")).unwrap();
    std::fs::create_dir_all(t.join("lex")).unwrap();
    std::fs::write(t.join("lex/.gitignore"), "*.log\n").unwrap();
    std::fs::write(t.join("real/proj/x.log"), "x").unwrap();
    std::fs::write(t.join("real/proj/y.txt"), "x").unwrap();
    std::os::unix::fs::symlink(t.join("real/proj"), t.join("lex/link")).unwrap();
    let (got, want) = execd::__walk::files(&t.join("lex/link"));
    assert_eq!(
        want,
        vec![t.join("lex/link/x.log"), t.join("lex/link/y.txt")]
    );
    assert_eq!(got, want);
}

/// One generated tree: ignore files (and a `.git`) at random levels, the root's parents included.
mod gen_tree {
    use super::*;
    use hegel::TestCase;
    use hegel::generators as gs;

    const PATTERNS: &[&str] = &[
        "*.log",
        "!keep.log",
        "a/",
        "/x.log",
        "**/b",
        "b/**",
        "a/*.log",
        "!a/",
        "/a",
        "*",
        "!*.txt",
        "x*",
        "**/y.txt",
        "a/**/z",
        "# c",
        "!/keep.log",
        "z",
        "!z",
        "c/",
        "!c/",
        "**",
        "a/**",
        "!a/x.log",
        "/b/",
        "*.txt",
        "!**/keep.log",
        "sub?",
        ".hidden",
        "!.hidden",
        "[xy]*",
    ];
    const DIRS: &[&str] = &["a", "b", "c"];
    const FILES: &[&str] = &["x.log", "keep.log", "y.txt", "z", ".hidden", "x"];

    pub fn ignore_text(tc: &TestCase) -> String {
        let n = tc.draw(gs::integers::<u8>().max_value(3));
        (0..n)
            .map(|_| tc.draw(gs::sampled_from(PATTERNS.to_vec())).to_string())
            .collect::<Vec<_>>()
            .join("\n")
    }

    /// Ignore files of `dir`: each of the three at random; `.git` is a directory with `info/exclude`.
    pub fn rules_at(tc: &TestCase, dir: &Path, log: &mut String) {
        for name in [".ignore", ".gitignore"] {
            if tc.draw(gs::integers::<u8>().max_value(2)) == 0 {
                let t = ignore_text(tc);
                std::fs::write(dir.join(name), &t).unwrap();
                log.push_str(&format!("{}: {:?}\n", dir.join(name).display(), t));
            }
        }
        if tc.draw(gs::integers::<u8>().max_value(3)) == 0 {
            std::fs::create_dir_all(dir.join(".git/info")).unwrap();
            if tc.draw(gs::booleans()) {
                let t = ignore_text(tc);
                std::fs::write(dir.join(".git/info/exclude"), &t).unwrap();
                log.push_str(&format!("{}/.git/info/exclude: {:?}\n", dir.display(), t));
            }
        }
    }

    pub fn fill(tc: &TestCase, dir: &Path, depth: usize, log: &mut String) {
        rules_at(tc, dir, log);
        for f in FILES {
            if tc.draw(gs::integers::<u8>().max_value(2)) == 0 {
                std::fs::write(dir.join(f), "x").unwrap();
            }
        }
        if depth == 0 {
            return;
        }
        for d in DIRS {
            match tc.draw(gs::integers::<u8>().max_value(5)) {
                0 => {}
                // A file that shares its name with a directory-only pattern (`a/`).
                1 => std::fs::write(dir.join(d), "x").unwrap(),
                _ => {
                    std::fs::create_dir(dir.join(d)).unwrap();
                    fill(tc, &dir.join(d), depth - 1, log);
                }
            }
        }
        links(tc, dir, log);
    }

    /// Symlinks inside the tree, never followed: to a file, to a directory, to the directory itself's
    /// parent (a loop), and one that dangles.
    fn links(tc: &TestCase, dir: &Path, log: &mut String) {
        let all: [(&str, &str); 4] = [
            ("lf", "x.log"),
            ("ld", "a"),
            ("loop", ".."),
            ("dangling", "nowhere"),
        ];
        for (name, target) in all {
            if tc.draw(gs::integers::<u8>().max_value(3)) == 0 {
                std::os::unix::fs::symlink(target, dir.join(name)).unwrap();
                log.push_str(&format!("{}: -> {target}\n", dir.join(name).display()));
            }
        }
    }
}

/// `walk_paid` visits the files `ignore::Walk` yields, in the same order, over generated trees: ignore
/// files of each class at the root's grandparent, parent, root and every level below, with negations,
/// directory-only, anchored and `**` patterns. A counterexample is a bug in `walk_paid`, not a case to filter.
/// 2,500 trees take about 40 s in CI, whose limit is 180 s; `EXECD_WALK_CASES` asks for more.
#[test]
fn walk_paid_decides_exactly_as_ignore_walk_does() {
    let cases = std::env::var("EXECD_WALK_CASES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(2_500);
    hegel::Hegel::new(|tc: hegel::TestCase| {
        let base = tempfile::tempdir().unwrap();
        let mut log = String::new();
        std::fs::create_dir(base.path().join("p")).unwrap();
        gen_tree::rules_at(&tc, base.path(), &mut log);
        gen_tree::rules_at(&tc, &base.path().join("p"), &mut log);
        // Sometimes the root is a symlink to a tree elsewhere: rules on the lexical ancestors (`p`) and on
        // the canonical ones (`q`) both exist, and only the canonical ones apply.
        let root = if tc.draw(hegel::generators::booleans()) {
            let real = base.path().join("q/real");
            std::fs::create_dir_all(&real).unwrap();
            gen_tree::rules_at(&tc, &base.path().join("q"), &mut log);
            let link = base.path().join("p/link");
            std::os::unix::fs::symlink(&real, &link).unwrap();
            log.push_str("root is a symlink to q/real\n");
            link
        } else {
            let root = base.path().join("p/root");
            std::fs::create_dir(&root).unwrap();
            root
        };
        gen_tree::fill(&tc, &root, 3, &mut log);
        let (got, want) = execd::__walk::files(&root);
        assert_eq!(got, want, "tree:\n{log}");
        // A list sees every entry, to its depth.
        for depth in [None, Some(1), Some(2)] {
            let (got, want) = execd::__walk::entries(&root, depth);
            assert_eq!(got, want, "depth {depth:?}, tree:\n{log}");
        }
    })
    .settings(
        hegel::Settings::new()
            .test_cases(cases)
            .seed(Some(787))
            .database(None)
            .suppress_health_check(hegel::HealthCheck::all()),
    )
    .run();
}
