use super::*;
use agent_core::{ContentBlock, TokenUsage};

/// A session with every shape a load has to reconstruct: tool use/results with usage, a branch
/// (a `Leaf` back to an earlier message, then a different continuation), a custom entry, a label, and a
/// compaction round on top. Returns the live store, the repo, and the live active-path messages.
fn fixture(repo: &SessionRepo) -> (SessionStore, Vec<Message>) {
    let mut store = repo.create(SessionMeta::new("/w", "claude-test")).unwrap();
    let mut session = Session::new();
    for i in 0..4 {
        session.user(format!("question {i} \"quoted\"\nsecond line \u{1f600}"));
        session.push(
            Message::assistant(vec![
                ContentBlock::text(format!("answer {i}")),
                ContentBlock::ToolUse {
                    id: format!("toolu_{i}"),
                    name: "read".into(),
                    input: json!({"path": format!("src/{i}.rs")}),
                    thought_signature: None,
                },
            ])
            .with_model_id("claude-test")
            .with_usage(TokenUsage {
                input_tokens: 100 + i,
                output_tokens: 10,
                ..Default::default()
            }),
        );
    }
    store.append_new(&session.messages).unwrap();
    store
        .append_custom("todo", json!({"items": ["a", "b"]}))
        .unwrap();
    let ids = store.active_ids().to_vec();
    store.set_label(&ids[2], Some("mark")).unwrap();
    // Branch: back to message 3, then a different continuation.
    let mut branch = store.switch_active(&ids[3]).unwrap();
    branch.push(Message::user("take another road"));
    store.append_new(&branch).unwrap();
    // Compaction over the branch.
    let compacted = vec![
        Message::user(format!(
            "{}\n\nrecap of the folded work",
            agent_core::compaction::SUMMARY_MARKER
        )),
        branch.last().unwrap().clone(),
    ];
    store
        .rewrite_compacted(
            &compacted,
            CompactionMeta {
                tokens_before: 777,
                provenance: Default::default(),
            },
        )
        .unwrap();
    (store, compacted)
}

fn tree_json(store: &SessionStore) -> Vec<Value> {
    let mut nodes: Vec<Value> = store
        .tree()
        .iter()
        .map(|n| serde_json::to_value(n).unwrap())
        .collect();
    nodes.sort_by_key(|n| n["id"].to_string());
    nodes
}

#[test]
fn a_reopened_session_is_the_session_that_was_written() {
    let dir = tmpdir();
    let repo = SessionRepo::open(dir.path()).unwrap();
    let (store, live) = fixture(&repo);
    let (reopened, session) = repo.open_id(&store.meta().id.clone()).unwrap();
    assert_eq!(*session.messages, live);
    assert_eq!(reopened.active_ids(), store.active_ids());
    assert_eq!(tree_json(&reopened), tree_json(&store));
    assert_eq!(reopened.meta().compactions, 1);
    assert_eq!(session.compaction.compactions, 1);
    assert_eq!(reopened.get_label(&store.active_ids()[0]), None);
    // Usage restored from the file, not re-estimated: the newest message carrying one.
    let (_, again) = repo.open_id(&store.meta().id.clone()).unwrap();
    assert_eq!(again.last_input_tokens, session.last_input_tokens);
    assert_eq!(
        again.last_usage_message_count,
        session.last_usage_message_count
    );
}

#[test]
fn the_message_fast_path_reads_exactly_what_the_general_parse_reads() {
    let dir = tmpdir();
    let repo = SessionRepo::open(dir.path()).unwrap();
    let (store, _) = fixture(&repo);
    let raw = fs::read_to_string(store.path()).unwrap();
    let mut fast = 0;
    for line in raw.lines() {
        let general = serde_json::from_str::<Entry>(line).unwrap();
        if let Some(entry) = parse_message_line(line) {
            fast += 1;
            assert_eq!(
                serde_json::to_string(&entry).unwrap(),
                serde_json::to_string(&general).unwrap(),
                "{line}"
            );
        } else {
            assert!(!line.starts_with(r#"{"type":"message""#), "{line}");
        }
    }
    assert!(fast >= 10, "message lines take the fast path ({fast})");
    // Shapes that must leave the fast path.
    for line in [
        r#"{"type":"message","parent_id":null,"timestamp":1,"role":"user","content":[]}"#,
        r#"{"type":"message","id":"a","parent_id":null,"role":"user","content":[]}"#,
        r#"{"type":"message","id":"a\"b","parent_id":null,"timestamp":1,"role":"user","content":[]}"#,
        r#"{"type":"message","id":"a","parent_id":null,"timestamp":1,"role":"user","content":null}"#,
        r#"{"type":"message","id":"a","parent_id":null,"timestamp":1,"role":"user","content":[]} x"#,
    ] {
        assert!(parse_message_line(line).is_none(), "{line}");
    }
}
