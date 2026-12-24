//! `GET /openapi.json`: the contract, as static bytes.
//!
//! The document is `openapi.json` beside this file, checked in, OpenAPI 3.0.3 (DESIGN.md "OpenAPI:
//! decisions"). It is `include_bytes!`'d: nothing is built per request and no schema library is
//! linked. The tests below keep it true: it validates, and it lists exactly the routes the router
//! resolves.

use bytes::Bytes;

use super::{Call, Op};
use crate::http::{Resp, json_bytes};

const DOCUMENT: &[u8] = include_bytes!("openapi.json");

pub(crate) async fn serve(call: Call, _op: Op) -> Resp {
    json_bytes(
        200,
        Bytes::from_static(call.ctx.opts.openapi.unwrap_or(DOCUMENT)),
    )
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;
    use crate::rest::{ApiError, resolve};

    /// Every `Op`, by an exhaustive match: a new route does not compile until it is listed here.
    fn all_ops() -> Vec<Op> {
        use Op::*;
        let all = [
            Exec,
            JobStart,
            JobList,
            JobWipe,
            JobGet,
            JobPatch,
            JobDelete,
            JobOutput,
            JobStdin,
            JobSignal,
            JobStop,
            Logs,
            LogsFields,
            LogsAggregations,
            FileRead,
            FileWrite,
            FileDelete,
            FileStat,
            FileList,
            FileSearch,
            ArchiveRead,
            ArchiveWrite,
            OpenApi,
        ];
        for op in all {
            match op {
                Exec | JobStart | JobList | JobWipe | JobGet | JobPatch | JobDelete | JobOutput
                | JobStdin | JobSignal | JobStop | Logs | LogsFields | LogsAggregations
                | FileRead | FileWrite | FileDelete | FileStat | FileList | FileSearch
                | ArchiveRead | ArchiveWrite | OpenApi => {}
            }
        }
        all.to_vec()
    }

    fn doc() -> serde_json::Value {
        serde_json::from_slice(DOCUMENT).expect("openapi.json is JSON")
    }

    const METHODS: [&str; 5] = ["get", "put", "post", "delete", "patch"];
    /// The paths whose `GET` is also `QUERY`.
    const QUERY_TOO: [&str; 2] = ["/v1/logs", "/v1/logs/fields"];

    /// The document's `(METHOD, path)` pairs under `/v1/` and `/openapi.json`.
    fn documented(doc: &serde_json::Value) -> Vec<(String, String)> {
        let mut out = Vec::new();
        for (path, item) in doc["paths"].as_object().unwrap() {
            if !(path.starts_with("/v1/") || path == "/openapi.json") {
                continue;
            }
            for m in METHODS {
                if item.get(m).is_some() {
                    out.push((m.to_uppercase(), path.clone()));
                }
            }
        }
        out
    }

    fn concrete(path: &str) -> String {
        path.replace("{id}", "x")
    }

    fn allow_of(e: &ApiError) -> Option<&str> {
        e.allow.as_deref()
    }

    /// Document -> router and router -> document, from the router's own resolution.
    #[test]
    fn the_document_lists_exactly_the_routes_the_router_resolves() {
        let doc = doc();
        let ops = documented(&doc);
        let mut seen = BTreeSet::new();
        for (m, p) in &ops {
            let (op, _) = resolve(m, &concrete(p))
                .unwrap_or_else(|e| panic!("{m} {p} is documented but the router says {e:?}"));
            assert!(
                seen.insert(format!("{op:?}")),
                "{op:?} is documented twice ({m} {p})"
            );
        }
        let want: BTreeSet<String> = all_ops().into_iter().map(|o| format!("{o:?}")).collect();
        assert_eq!(
            seen, want,
            "an operation the router has and the document lacks"
        );
        // Every other method on a documented path is `405` and its `Allow` is the documented methods.
        for (path, item) in doc["paths"].as_object().unwrap() {
            // `POST /openapi.json` is the RPC's (the REST gate is GET-only), so only `/v1` has a 405.
            if !path.starts_with("/v1/") {
                continue;
            }
            let mut have: BTreeSet<String> = METHODS
                .iter()
                .filter(|m| item.get(**m).is_some())
                .map(|m| m.to_uppercase())
                .collect();
            // OpenAPI 3.0 has no `query` operation: these paths say it in their `get`'s text.
            if QUERY_TOO.contains(&path.as_str()) {
                let get = resolve("GET", &concrete(path)).expect("a GET").0;
                assert_eq!(resolve("QUERY", &concrete(path)).expect("a QUERY").0, get);
                have.insert("QUERY".to_owned());
            }
            for m in ["GET", "PUT", "POST", "DELETE", "PATCH"] {
                if have.contains(m) {
                    continue;
                }
                match resolve(m, &concrete(path)) {
                    Err(e) => {
                        assert_eq!(e.status, 405, "{m} {path}");
                        let allow: BTreeSet<String> = allow_of(&e)
                            .unwrap_or("")
                            .split(", ")
                            .map(str::to_owned)
                            .collect();
                        assert_eq!(allow, have, "Allow on {path}");
                    }
                    Ok(_) => panic!("{m} {path} routes but is undocumented"),
                }
            }
        }
    }

    /// A file or archive write streams to disk with no size limit; the disk is the bound (`507`). The
    /// document must not promise a `413` the server never sends (`tests/rest_files.rs`
    /// `put_has_no_size_limit_below_the_disk` holds the behaviour).
    #[test]
    fn a_file_write_documents_no_413() {
        let d = doc();
        for p in ["/v1/files", "/v1/files/archive"] {
            let r = &d["paths"][p]["put"]["responses"];
            assert!(r.get("413").is_none(), "PUT {p} documents a 413");
            assert!(r.get("507").is_some(), "PUT {p} lacks its 507");
        }
    }

    /// The document is OpenAPI 3.0.x: it parses into the spec's own types, every `$ref` resolves,
    /// every operation has a summary, an id and responses, and every `/v1` operation lists its
    /// error codes.
    #[test]
    fn the_document_validates_as_openapi() {
        let raw = doc();
        let parsed: openapiv3::OpenAPI =
            serde_json::from_value(raw.clone()).expect("a valid OpenAPI 3.0 document");
        assert!(parsed.openapi.starts_with("3.0."), "{}", parsed.openapi);
        let mut ids = BTreeSet::new();
        for (path, item) in parsed.paths.iter() {
            let item = item.as_item().expect("no path-level $ref");
            for (m, op) in item.iter() {
                let what = format!("{m} {path}");
                assert!(
                    op.summary.as_deref().is_some_and(|s| !s.is_empty()),
                    "{what}: summary"
                );
                assert!(
                    op.description.as_deref().is_some_and(|s| !s.is_empty()),
                    "{what}: description"
                );
                assert!(
                    ids.insert(op.operation_id.clone().expect("operationId")),
                    "{what}: id"
                );
                assert!(!op.responses.responses.is_empty(), "{what}: responses");
                if path.starts_with("/v1/") {
                    let c401 = raw["paths"][path.as_str()][m]["responses"]["401"]["x-error-codes"]
                        .as_array()
                        .unwrap_or_else(|| panic!("{what}: lists its 401 codes"));
                    assert_eq!(c401, &[serde_json::json!("unauthorized")]);
                    for (status, r) in raw["paths"][path.as_str()][m]["responses"]
                        .as_object()
                        .unwrap()
                    {
                        if status.parse::<u16>().unwrap() >= 400 {
                            assert!(
                                r["x-error-codes"].as_array().is_some_and(|c| !c.is_empty()),
                                "{what} {status}: error codes listed"
                            );
                        }
                    }
                }
            }
        }
        let mut refs = Vec::new();
        collect_refs(&raw, &mut refs);
        assert!(!refs.is_empty());
        for r in refs {
            let ptr = r.strip_prefix('#').expect("a local ref");
            assert!(raw.pointer(ptr).is_some(), "{r} does not resolve");
        }
    }

    /// The members a client may send or read that a schema left out.
    #[test]
    fn job_names_retention_and_timed_out_are_listed() {
        let doc = doc();
        let schemas = &doc["components"]["schemas"];
        for job in [
            &schemas["JobStartRequest"]["properties"],
            &schemas["RpcRequest"]["properties"]["job"]["properties"],
        ] {
            assert!(job["name"].is_object(), "{job}");
            assert!(job["retain_bytes"].is_object(), "{job}");
        }
        assert!(schemas["ExecResult"]["properties"]["timed_out"].is_object());
    }

    fn collect_refs(v: &serde_json::Value, out: &mut Vec<String>) {
        match v {
            serde_json::Value::Object(o) => {
                for (k, x) in o {
                    match (k.as_str(), x.as_str()) {
                        ("$ref", Some(s)) => out.push(s.to_owned()),
                        _ => collect_refs(x, out),
                    }
                }
            }
            serde_json::Value::Array(a) => a.iter().for_each(|x| collect_refs(x, out)),
            _ => {}
        }
    }
}
