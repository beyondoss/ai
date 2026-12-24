//! The REST suite's answers checked against `src/rest/openapi.json`, the document clients read.
//!
//! [`Rest`](super::rest::Rest) hands every `/v1` answer (and `/openapi.json`, `/livez`, `/healthz`) here:
//! the operation is found by method and templated path; the status must be documented; every header the
//! document marks `required` must be present, and any documented header that is sent must match (an integer
//! where the document says integer); the body's media
//! type must be one the response lists; a JSON body, and each NDJSON frame, must match the response schema;
//! an error's `code` must be in the response's `x-error-codes`. A call to a path or method the document does
//! not have (a 404/405 probe) is checked as the generic `Error`. A mismatch panics with the operation, the
//! status and the JSON pointer inside the body.
//!
//! OpenAPI 3.0 is not JSON Schema: `nullable` is rewritten to a `null` member of the type, and `$ref`s
//! resolve inside a copy of `components` carried by each compiled schema.
#![allow(dead_code, clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Mutex};

use serde_json::{Map, Value, json};

static DOC: LazyLock<Value> = LazyLock::new(|| {
    serde_json::from_str(include_str!("../../src/rest/openapi.json")).expect("openapi.json parses")
});

static COMPONENTS: LazyLock<Value> = LazyLock::new(|| to_json_schema(DOC["components"].clone()));

static VALIDATORS: LazyLock<Mutex<HashMap<String, Arc<jsonschema::Validator>>>> =
    LazyLock::new(Default::default);

/// OpenAPI 3.0 schema to JSON Schema: `nullable: true` adds `null` to `type` (and `enum`).
fn to_json_schema(v: Value) -> Value {
    match v {
        Value::Array(a) => Value::Array(a.into_iter().map(to_json_schema).collect()),
        Value::Object(o) => {
            let nullable = o.get("nullable") == Some(&Value::Bool(true));
            let mut out: Map<String, Value> = o
                .into_iter()
                .filter(|(k, v)| !(k == "nullable" && v.is_boolean()))
                .map(|(k, v)| (k, to_json_schema(v)))
                .collect();
            if nullable {
                match out.get("type").cloned() {
                    Some(Value::String(t)) => {
                        out.insert("type".into(), json!([t, "null"]));
                    }
                    Some(Value::Array(mut ts)) => {
                        ts.push(json!("null"));
                        out.insert("type".into(), Value::Array(ts));
                    }
                    _ => {}
                }
                if let Some(Value::Array(e)) = out.get_mut("enum") {
                    e.push(Value::Null);
                }
            }
            Value::Object(out)
        }
        other => other,
    }
}

fn validator(key: &str, schema: &Value) -> Arc<jsonschema::Validator> {
    let mut cache = VALIDATORS.lock().unwrap();
    if let Some(v) = cache.get(key) {
        return v.clone();
    }
    let mut root = to_json_schema(schema.clone());
    root.as_object_mut()
        .expect("a schema object")
        .insert("components".into(), COMPONENTS.clone());
    let v = Arc::new(
        jsonschema::validator_for(&root)
            .unwrap_or_else(|e| panic!("openapi.json: schema at {key} does not compile: {e}")),
    );
    cache.insert(key.to_string(), v.clone());
    v
}

/// The templated path of the document that `path` (no query) matches.
fn template(path: &str) -> Option<&'static str> {
    let segs: Vec<&str> = path.split('/').collect();
    DOC["paths"].as_object()?.keys().find_map(|t| {
        let ts: Vec<&str> = t.split('/').collect();
        (ts.len() == segs.len()
            && ts
                .iter()
                .zip(&segs)
                .all(|(t, s)| (t.starts_with('{') && !s.is_empty()) || t == s))
        .then_some(t.as_str())
    })
}

/// What a response must satisfy, found from the request and the status line.
pub struct Contract {
    label: String,
    /// The schema for one JSON body or one NDJSON frame; `None` for a binary or empty body.
    schema: Option<Arc<jsonschema::Validator>>,
    ndjson: bool,
    /// `Some` when the response lists `x-error-codes`: the `error.code` must be one of them.
    codes: Option<Vec<String>>,
    empty: bool,
    binary: bool,
    /// A `HEAD`: headers only.
    head: bool,
}

fn header<'a>(headers: &'a [(String, String)], name: &str) -> Option<&'a str> {
    headers
        .iter()
        .find(|(n, _)| n.eq_ignore_ascii_case(name))
        .map(|(_, v)| v.as_str())
}

/// Judge the status line and headers of an answer to `method path`; `None` for the RPC (`/`), which is not REST.
pub fn begin(
    method: &str,
    path: &str,
    status: u16,
    headers: &[(String, String)],
) -> Option<Contract> {
    let bare = path.split('?').next().unwrap_or(path);
    if bare == "/" {
        return None;
    }
    // The RPC answers a POST to any other path (`/exec`): not REST.
    if !bare.starts_with("/v1/")
        && method == "POST"
        && template(bare).is_none_or(|t| DOC["paths"][t].get("post").is_none())
    {
        return None;
    }
    // A HEAD is its GET without the body; a QUERY is its GET with the parameters in a body.
    let head = method == "HEAD";
    let query = method == "QUERY";
    let m = if head || query {
        "get".to_string()
    } else {
        method.to_ascii_lowercase()
    };
    // What only a body can be refused for is not in the GET the document has: the generic error.
    let tmpl = template(bare).filter(|_| !(query && matches!(status, 413 | 415)));
    let op = tmpl.and_then(|t| DOC["paths"][t].get(&m).map(|o| (t, o)));
    let ct = header(headers, "content-type")
        .map(|c| c.split(';').next().unwrap_or(c).trim().to_ascii_lowercase());
    let Some((tmpl, op)) = op else {
        // A probe of a path or method the document does not have: the generic error shape.
        let label = format!("{method} {bare} (undocumented) -> {status}");
        assert_eq!(
            ct.as_deref(),
            Some("application/json"),
            "{label}: Content-Type of the generic error"
        );
        let schema = validator(
            "/components/schemas/Error",
            &json!({"$ref": "#/components/schemas/Error"}),
        );
        return Some(Contract {
            label,
            schema: Some(schema),
            ndjson: false,
            codes: None,
            empty: false,
            binary: false,
            head,
        });
    };
    let label = format!("{method} {tmpl} -> {status}");
    let resp = op["responses"].get(status.to_string()).unwrap_or_else(|| {
        let known: Vec<&String> = op["responses"].as_object().unwrap().keys().collect();
        panic!("{label}: status {status} is not documented (documented: {known:?})")
    });
    for (name, spec) in resp["headers"].as_object().into_iter().flatten() {
        // A header the document marks `required` is on every such answer; any other is checked when sent.
        let Some(got) = header(headers, name) else {
            assert!(
                spec["required"] != true,
                "{label}: required header {name} is missing"
            );
            continue;
        };
        if spec["schema"]["type"] == "integer" {
            assert!(
                got.parse::<i64>().is_ok(),
                "{label}: header {name} is {got:?}, the document says integer"
            );
        }
    }
    let codes = resp.get("x-error-codes").map(|c| {
        c.as_array()
            .unwrap()
            .iter()
            .map(|s| s.as_str().unwrap().to_string())
            .collect()
    });
    let Some(content) = resp.get("content").and_then(Value::as_object) else {
        return Some(Contract {
            label,
            schema: None,
            ndjson: false,
            codes,
            empty: true,
            binary: false,
            head,
        });
    };
    let ct = ct.unwrap_or_else(|| {
        panic!(
            "{label}: no Content-Type; the document lists {:?}",
            content.keys().collect::<Vec<_>>()
        )
    });
    let media = content.get(&ct).unwrap_or_else(|| {
        panic!(
            "{label}: Content-Type {ct:?} is not documented (documented: {:?})",
            content.keys().collect::<Vec<_>>()
        )
    });
    let schema = media.get("schema").map(|s| {
        let key = format!(
            "/paths/{}/{m}/responses/{status}/content/{}/schema",
            tmpl.replace('~', "~0").replace('/', "~1"),
            ct.replace('/', "~1")
        );
        validator(&key, s)
    });
    Some(Contract {
        label,
        schema,
        ndjson: ct == "application/x-ndjson",
        // Bytes (a file, a tar) are not JSON: the media type was the check.
        binary: !ct.ends_with("json"),
        codes,
        empty: false,
        head,
    })
}

/// Whether `v` is a `components/schemas/{name}` of the document.
pub fn is_a(name: &str, v: &Value) -> bool {
    let schema = json!({ "$ref": format!("#/components/schemas/{name}") });
    validator(&format!("/components/schemas/{name}"), &schema).is_valid(v)
}

impl Contract {
    /// One parsed JSON body or NDJSON frame.
    pub fn value(&self, v: &Value) {
        if let Some(s) = &self.schema {
            let errs: Vec<String> = s
                .iter_errors(v)
                .map(|e| {
                    let p = e.instance_path().to_string();
                    format!("at {} : {e}", if p.is_empty() { "(root)" } else { &p })
                })
                .collect();
            assert!(
                errs.is_empty(),
                "{}: the body does not match openapi.json: {}\nbody: {v}",
                self.label,
                errs.join("; ")
            );
        }
        if let Some(codes) = &self.codes {
            let code = v["error"]["code"].as_str().unwrap_or("");
            assert!(
                codes.iter().any(|c| c == code),
                "{}: error code {code:?} at /error/code is not in x-error-codes {codes:?}",
                self.label
            );
        }
    }

    /// The whole body of an answer read to its end.
    pub fn body(&self, body: &[u8]) {
        if self.head {
            // no body to check
        } else if self.empty {
            assert!(
                body.is_empty(),
                "{}: the document says no body, got {} bytes",
                self.label,
                body.len()
            );
        } else if self.binary || self.schema.is_none() {
            // A binary body (file bytes, a tar): the media type was the check.
        } else if self.ndjson {
            for (i, line) in body.split(|b| *b == b'\n').enumerate() {
                if line.is_empty() {
                    continue;
                }
                let v: Value = serde_json::from_slice(line)
                    .unwrap_or_else(|e| panic!("{}: frame {i} is not JSON ({e})", self.label));
                self.value(&v);
            }
        } else {
            let v: Value = serde_json::from_slice(body)
                .unwrap_or_else(|e| panic!("{}: the body is not JSON ({e})", self.label));
            self.value(&v);
        }
    }
}
