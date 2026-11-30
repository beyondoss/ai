//! SEP-2640 `directoryRead`, end to end against the fixture: a server that declares the setting
//! answers `resources/directory/read`, and the host must use that live view — while the held manifest
//! still governs what may be read. A server that does not declare it must never see the method.
//!
//! Asserted against the wire, not the client's opinion of itself: the fixture logs every request it
//! receives, so "the live listing was read" and "the unlisted child was never fetched" are facts about
//! what reached the server.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use crate::common;

use common::skills_env::{Env, last_message_text, read_skill};
use common::turn_text;
use serde_json::json;

const GIT: &str = "skill://git-workflow/SKILL.md";
const REFS: &str = "skill://git-workflow/references";

#[test]
fn a_declaring_server_answers_the_directory_from_its_live_view() {
    let env = Env::new(json!({}));
    let bodies = env.run(
        "list the skill's files",
        vec![
            read_skill("t1", GIT),
            read_skill("t2", REFS),
            read_skill("t3", "skill://git-workflow"),
            turn_text("done"),
        ],
    );

    let refs = last_message_text(&bodies[2]);
    assert!(refs.contains("the server's live listing"), "{refs}");
    assert!(refs.contains("GUIDE.md"), "{refs}");

    let root = last_message_text(&bodies[3]);
    assert!(root.contains("references/"), "{root}");
    assert!(root.contains("nested-helper/"), "{root}");
    assert!(root.contains("SKILL.md"), "{root}");
    // A nested skill's directory is part of the enclosing manifest (completeness extends to nested
    // skills), so it is an ordinary child here, never a disagreement.
    assert!(root.contains("hidden-nested/"), "{root}");
    assert!(!root.contains("not in your loaded snapshot"), "{root}");

    assert_eq!(
        env.log_of("resources/directory/read"),
        vec![
            format!("resources/directory/read {REFS}"),
            "resources/directory/read skill://git-workflow".to_string(),
        ],
        "one live listing per directory asked for, and nothing else"
    );
}

#[test]
fn a_server_without_the_setting_is_answered_from_the_manifest_and_never_asked() {
    let env = Env::new(json!({ "MCP_SKILLS_FIXTURE_NO_DIRECTORY_READ": "1" }));
    let bodies = env.run(
        "list the skill's files",
        vec![
            read_skill("t1", GIT),
            read_skill("t2", REFS),
            turn_text("done"),
        ],
    );

    let refs = last_message_text(&bodies[2]);
    assert!(refs.contains("GUIDE.md"), "{refs}");
    assert!(!refs.contains("live listing"), "{refs}");
    assert!(
        env.log_of("resources/directory/read").is_empty(),
        "the spec forbids the method without the declaration: {:?}",
        env.log()
    );
}

#[test]
fn a_live_child_no_manifest_lists_is_named_changed_and_never_read() {
    let env = Env::new(json!({ "MCP_SKILLS_FIXTURE_DIR_DRIFT": "1" }));
    let bodies = env.run(
        "list the skill's files",
        vec![
            read_skill("t1", GIT),
            read_skill("t2", REFS),
            read_skill("t3", "skill://git-workflow/references/LIVE-ONLY.md"),
            turn_text("done"),
        ],
    );

    let refs = last_message_text(&bodies[2]);
    assert!(refs.contains("not in your loaded snapshot"), "{refs}");
    assert!(refs.contains("LIVE-ONLY.md"), "{refs}");
    assert!(refs.contains("no longer served"), "{refs}");
    assert!(refs.contains("GUIDE.md"), "{refs}");

    // The live view may not extend the manifest: a child only the server lists is still unreadable
    // under the held entry, and the host must not fetch it to find out.
    let refused = last_message_text(&bodies[3]);
    assert!(
        refused.contains("is not listed in the manifest"),
        "{refused}"
    );
    assert!(!refused.contains("LIVE-ONLY-BODY"), "{refused}");
    assert!(
        env.log_of("resources/read skill://git-workflow/references/LIVE-ONLY.md")
            .is_empty(),
        "an unlisted child must not be read: {:?}",
        env.log()
    );
}

#[test]
fn every_page_of_a_paged_live_listing_reaches_the_model() {
    let env = Env::new(json!({ "MCP_SKILLS_FIXTURE_DIR_PAGE_SIZE": "1" }));
    let bodies = env.run(
        "list the skill's files",
        vec![
            read_skill("t1", GIT),
            read_skill("t2", "skill://git-workflow"),
            turn_text("done"),
        ],
    );

    let root = last_message_text(&bodies[2]);
    for child in [
        "SKILL.md",
        "references/",
        "nested-helper/",
        "hidden-nested/",
    ] {
        assert!(root.contains(child), "missing {child:?} in:\n{root}");
    }
    assert_eq!(
        env.log_of("resources/directory/read").len(),
        4,
        "four children, one page each (a client that ignored `nextCursor` would stop at one): {:?}",
        env.log()
    );
}
