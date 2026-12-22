//! The operations a plan can ask for are execd's: a new one in execd's OpenAPI document or in its job
//! ops fails here until it is mapped, or excluded with a reason.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::BTreeSet;

use execd_sim::ops::{Covers, JOB_OPS, OpKind, REST};

fn execd(path: &str) -> String {
    let file = format!("{}/../execd/{path}", env!("CARGO_MANIFEST_DIR"));
    std::fs::read_to_string(&file).unwrap_or_else(|e| panic!("{file}: {e}"))
}

fn names(list: &[(&str, Covers)]) -> BTreeSet<String> {
    let names: BTreeSet<String> = list.iter().map(|(n, _)| n.to_string()).collect();
    assert_eq!(names.len(), list.len(), "a name is listed twice");
    names
}

#[test]
fn every_rest_operation_is_listed() {
    let doc: serde_json::Value = serde_json::from_str(&execd("src/rest/openapi.json")).unwrap();
    let theirs: BTreeSet<String> = doc["paths"]
        .as_object()
        .unwrap()
        .values()
        .flat_map(|path| path.as_object().unwrap().values())
        .filter_map(|op| op.get("operationId")?.as_str().map(String::from))
        .collect();
    assert_eq!(names(REST), theirs);
}

/// The names in the arms of `match job.op.as_str()`.
fn job_ops(source: &str) -> BTreeSet<String> {
    let body = source
        .split_once("match job.op.as_str() {\n")
        .expect("jobs.rs dispatches on the op")
        .1;
    let body = body
        .split_once("\n        other => {")
        .expect("a last arm")
        .0;
    body.lines()
        .filter(|l| l.starts_with("        \"") && l.contains("=>"))
        .flat_map(|l| {
            let arm = l.split("=>").next().unwrap_or("");
            arm.split('"').skip(1).step_by(2).map(String::from)
        })
        .collect()
}

#[test]
fn every_job_op_is_listed() {
    assert_eq!(names(JOB_OPS), job_ops(&execd("src/jobs.rs")));
}

#[test]
fn every_operation_a_plan_has_is_one_of_execds() {
    let covered: BTreeSet<OpKind> = REST
        .iter()
        .chain(JOB_OPS)
        .filter_map(|(_, c)| match c {
            Covers::By(kinds) => Some(kinds.iter().copied()),
            Covers::Excluded(why) => {
                assert!(!why.is_empty());
                None
            }
        })
        .flatten()
        .collect();
    assert_eq!(covered, OpKind::ALL.iter().copied().collect());
}
