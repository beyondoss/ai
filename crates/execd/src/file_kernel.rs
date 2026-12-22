//! K4: the decision a conditional file write commits on. Pure: a function from (the file's ETag now,
//! the request's conditions) to commit or refuse, with no I/O. `rest/fsops.rs` calls it, holding the path's lock, with the
//! ETag it has just read from the disk; `tests/file_commit_model.rs` calls the same function.
//!
//! The kernel decides on one input, the ETag of the file *as the caller of this function saw it at that
//! moment*. It does not remember an earlier ETag: execd's belief about a file is never an input, because a
//! writer outside execd can change the disk at any time. What the lock adds is that no other REST writer
//! changes the file between the read of that ETag and the commit.

/// `If-Match` and `If-None-Match` as the request carried them: each a list of entity tags (`"abc"`,
/// `W/"abc"`) or the one member `*`. `None` is a header that was not sent.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Conditions {
    pub if_match: Option<Vec<String>>,
    pub if_none_match: Option<Vec<String>>,
}

/// What a write does.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
    /// Make the write visible.
    Commit,
    /// `412 precondition_failed`: change nothing.
    Refuse,
}

/// Split a header value into its tags: comma separated, whitespace trimmed, empty members dropped.
#[must_use]
pub fn parse_tags(header: &str) -> Vec<String> {
    header
        .split(',')
        .map(str::trim)
        .filter(|t| !t.is_empty())
        .map(str::to_owned)
        .collect()
}

impl Conditions {
    /// Whether the conditions need the file's ETag at all: a write with none never reads the old bytes.
    #[must_use]
    pub fn needs_etag(&self) -> bool {
        self.if_match.as_ref().is_some_and(|l| !is_star(l))
            || self.if_none_match.as_ref().is_some_and(|l| !is_star(l))
    }
}

fn is_star(list: &[String]) -> bool {
    list.iter().any(|t| t == "*")
}

/// Strong comparison (RFC 9110 8.8.3.2): a weak tag never matches.
fn strong_hit(list: &[String], current: &str) -> bool {
    list.iter()
        .any(|t| t == "*" || (t == current && !t.starts_with("W/")))
}

/// Weak comparison, for `If-None-Match`: `W/` is ignored on both sides.
fn weak_hit(list: &[String], current: &str) -> bool {
    let bare = |t: &str| t.strip_prefix("W/").unwrap_or(t).to_owned();
    let cur = bare(current);
    list.iter().any(|t| t == "*" || bare(t) == cur)
}

/// Commit or refuse a write. `current` is the file's ETag, `None` when there is no file.
///
/// - `If-Match`: commit only to a file that exists and whose ETag is listed (or `*`: any file).
/// - `If-None-Match`: refuse when the file exists and its ETag is listed (or `*`: any file).
/// - Both must allow it. With neither the write always commits.
#[must_use]
pub fn decide(current: Option<&str>, c: &Conditions) -> Verdict {
    #[cfg(not(feature = "mut_file_commit_ignores_if_match"))]
    if let Some(list) = &c.if_match {
        match current {
            Some(tag) if strong_hit(list, tag) => {}
            _ => return Verdict::Refuse,
        }
    }
    if let (Some(list), Some(tag)) = (&c.if_none_match, current)
        && weak_hit(list, tag)
    {
        return Verdict::Refuse;
    }
    Verdict::Commit
}

/// Whether a `GET` with this `If-None-Match` is answered `304`: the current tag is listed (weak comparison).
#[must_use]
pub fn not_modified(current: &str, if_none_match: &[String]) -> bool {
    weak_hit(if_none_match, current)
}

/// Whether a request for the write lock on `want` has to wait for the holder of `held` (both lock keys: absolute,
/// canonical). A path conflicts with itself, its ancestors and its descendants, by whole components (`/a/b` and
/// `/a/bc` are siblings); siblings never conflict. So an upload that holds `D` keeps out a write under `D` until it
/// commits or cleans up, and a write under `D` keeps out an upload to `D`.
#[must_use]
pub fn lock_conflict(held: &std::path::Path, want: &std::path::Path) -> bool {
    #[cfg(not(feature = "mut_lock_ignores_descendants"))]
    if want.starts_with(held) {
        return true;
    }
    held.starts_with(want)
}

/// Whether a restart runs an archive upload's journaled apply (K5). `has_steps`: the upload reached its commit.
/// `stage_present`: its staging directory is still there. An apply that is over, however it ended, has had its
/// stage renamed away before its answer is sent and before the path's lock is released, so a record that could
/// not be removed replays nothing over a later write; only an apply that was interrupted still has both.
#[must_use]
pub fn archive_replays(has_steps: bool, stage_present: bool) -> bool {
    #[cfg(feature = "mut_archive_replay_ignores_stage")]
    let stage_present = stage_present || has_steps;
    has_steps && stage_present
}

/// Whether an upload's record removal is synced before it is over: where no synced rename says the stage is gone.
#[must_use]
pub fn archive_syncs_removal(renamed: bool, rename_synced: bool) -> bool {
    if cfg!(feature = "mut_archive_retire_trusts_unsynced") {
        return false;
    }
    !(renamed && rename_synced)
}

/// Whether an upload is over for good, so its path's lock may go: a restart, after a death of execd or of the
/// machine, finds its record or its stage gone. Either the stage was renamed away and that rename synced, or the
/// record was removed and that removal synced. A rename or a removal that was not synced comes back with a power
/// loss, and then [`archive_replays`] runs an upload already answered.
#[must_use]
pub fn archive_over(
    renamed: bool,
    rename_synced: bool,
    record_gone: bool,
    removal_synced: bool,
) -> bool {
    if cfg!(feature = "mut_archive_retire_trusts_unsynced") {
        return renamed || record_gone;
    }
    (renamed && rename_synced) || (record_gone && removal_synced)
}

/// The path lock's table: who holds a path, and who waits for one, in the order they asked. `rest/pathlock.rs`
/// keeps one and only adds the waking; `tests/file_commit_model.rs` drives the same one.
///
/// Conflicting requests are granted first come, first served: a request waits for every held path that
/// conflicts with it ([`lock_conflict`]) **and** for every earlier waiter that does, so a request for a
/// directory is not overtaken for ever by later requests under it. Requests that conflict with neither go
/// ahead.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct LockTable {
    held: Vec<std::path::PathBuf>,
    /// `(ticket, path)`, in arrival order.
    waiting: Vec<(u64, std::path::PathBuf)>,
    next: u64,
    /// Held paths whose release waits on execd's own repair ([`stick`](Self::stick)).
    stuck: Vec<std::path::PathBuf>,
}

impl LockTable {
    #[must_use]
    pub const fn new() -> Self {
        Self {
            held: Vec::new(),
            waiting: Vec::new(),
            next: 0,
            stuck: Vec::new(),
        }
    }

    /// Ask for `want`, with the ticket of an earlier refusal or `None` the first time. `Ok`: `want` is now
    /// held. `Err`: wait, and ask again with this ticket after the next [`release`](Self::release) or
    /// [`leave`](Self::leave).
    pub fn ask(&mut self, ticket: Option<u64>, want: &std::path::Path) -> Result<(), u64> {
        let at = ticket.and_then(|t| self.waiting.iter().position(|w| w.0 == t));
        #[cfg(not(feature = "mut_lock_overtakes"))]
        let ahead = &self.waiting[..at.unwrap_or(self.waiting.len())];
        #[cfg(feature = "mut_lock_overtakes")]
        let ahead: &[(u64, std::path::PathBuf)] = &[];
        let free = !self.held.iter().any(|h| lock_conflict(h, want))
            && !ahead.iter().any(|w| lock_conflict(&w.1, want));
        if free {
            if let Some(i) = at {
                self.waiting.remove(i);
            }
            self.held.push(want.to_path_buf());
            return Ok(());
        }
        Err(ticket.unwrap_or_else(|| {
            self.next += 1;
            self.waiting.push((self.next, want.to_path_buf()));
            self.next
        }))
    }

    /// A waiter gave up.
    pub fn leave(&mut self, ticket: u64) {
        self.waiting.retain(|w| w.0 != ticket);
    }

    /// Hold `path` whatever else is held or waiting: the start-up recovery, before any request.
    pub fn hold(&mut self, path: &std::path::Path) {
        self.held.push(path.to_path_buf());
    }

    /// Mark a held `path` as one that may stay held for long: who would wait for it is told instead
    /// ([`is_stuck`](Self::is_stuck)). Its release clears the mark.
    pub fn stick(&mut self, path: &std::path::Path) {
        self.stuck.push(path.to_path_buf());
    }

    /// Whether asking for `want` would wait on a stuck path.
    #[must_use]
    pub fn is_stuck(&self, want: &std::path::Path) -> bool {
        self.stuck.iter().any(|s| lock_conflict(s, want))
    }

    /// Release one hold of `path`.
    pub fn release(&mut self, path: &std::path::Path) {
        if let Some(i) = self.stuck.iter().position(|p| p == path) {
            self.stuck.swap_remove(i);
        }
        if let Some(i) = self.held.iter().position(|p| p == path) {
            self.held.swap_remove(i);
        }
    }

    #[must_use]
    pub fn held(&self) -> &[std::path::PathBuf] {
        &self.held
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn locks_conflict_along_a_path_not_across_siblings() {
        use std::path::Path;
        let d = Path::new("/x/D");
        assert!(lock_conflict(d, d));
        assert!(
            lock_conflict(d, Path::new("/x/D/sub/f")),
            "a write under a held directory waits"
        );
        assert!(
            lock_conflict(Path::new("/x/D/f"), d),
            "an upload waits for a write under it"
        );
        assert!(lock_conflict(d, Path::new("/x")));
        assert!(!lock_conflict(d, Path::new("/x/E")));
        assert!(!lock_conflict(d, Path::new("/x/Dd")), "whole components");
    }

    fn c(m: Option<&str>, n: Option<&str>) -> Conditions {
        Conditions {
            if_match: m.map(parse_tags),
            if_none_match: n.map(parse_tags),
        }
    }

    #[test]
    fn no_condition_always_commits() {
        assert_eq!(decide(None, &c(None, None)), Verdict::Commit);
        assert_eq!(decide(Some("\"a\""), &c(None, None)), Verdict::Commit);
        assert!(!c(None, None).needs_etag());
    }

    #[test]
    fn if_none_match_star_creates_only() {
        let cond = c(None, Some("*"));
        assert_eq!(decide(None, &cond), Verdict::Commit);
        assert_eq!(decide(Some("\"a\""), &cond), Verdict::Refuse);
        assert!(!cond.needs_etag());
    }

    #[test]
    fn if_match_needs_the_listed_tag_on_an_existing_file() {
        let cond = c(Some("\"a\", \"b\""), None);
        assert_eq!(decide(None, &cond), Verdict::Refuse);
        assert_eq!(decide(Some("\"a\""), &cond), Verdict::Commit);
        assert_eq!(decide(Some("\"b\""), &cond), Verdict::Commit);
        assert_eq!(decide(Some("\"c\""), &cond), Verdict::Refuse);
        assert!(cond.needs_etag());
        // A weak tag never satisfies If-Match.
        assert_eq!(
            decide(Some("W/\"a\""), &c(Some("W/\"a\""), None)),
            Verdict::Refuse
        );
        // `*` is any existing file.
        assert_eq!(decide(Some("\"z\""), &c(Some("*"), None)), Verdict::Commit);
        assert_eq!(decide(None, &c(Some("*"), None)), Verdict::Refuse);
    }

    #[test]
    fn both_conditions_must_allow() {
        let cond = c(Some("\"a\""), Some("\"a\""));
        assert_eq!(decide(Some("\"a\""), &cond), Verdict::Refuse);
        let cond = c(Some("\"a\""), Some("\"b\""));
        assert_eq!(decide(Some("\"a\""), &cond), Verdict::Commit);
    }

    #[test]
    fn a_get_is_not_modified_when_its_tag_is_listed() {
        assert!(not_modified("\"a\"", &parse_tags("\"x\", W/\"a\"")));
        assert!(!not_modified("\"a\"", &parse_tags("\"x\"")));
        assert!(not_modified("\"a\"", &parse_tags("*")));
    }
}
