//! Use the version that supplied the bytes. Never check a timestamp and then issue a blind write.
use crate::error::ToolError;
use beyond_sandbox::{HttpExec, exec_endpoint::conditional::FileRequest};
use serde_json::Value;

fn unsupported() -> ToolError {
    ToolError::new(
        "unsupported",
        "This guest lacks native conditional files. Use a guest with execd /v1/files support. Do not retry as a plain write.",
    )
}

pub fn conflict(create: bool) -> ToolError {
    ToolError::new(
        "conflict",
        if create {
            "File already exists. create_only prevented replacement. Read the file before editing."
        } else {
            "The file changed or disappeared. Read it again before applying any remaining changes."
        },
    )
}

pub struct Version {
    pub tag: String,
    pub body: Vec<u8>,
}

pub async fn request(
    http: &HttpExec,
    path: &str,
    op: FileRequest<'_>,
) -> Result<Version, ToolError> {
    let create = matches!(op, FileRequest::Create(_));
    let writing = create || matches!(op, FileRequest::Replace(..));
    let uncertain = || {
        ToolError::new(
            "transport",
            if writing {
                "Write outcome unknown. Read the file before deciding whether to retry."
            } else {
                "Could not read the file version. No write attempted."
            },
        )
    };
    let r = http
        .conditional_file(path, op)
        .await
        .map_err(|e| match e.kind() {
            std::io::ErrorKind::Unsupported => unsupported(),
            std::io::ErrorKind::FileTooLarge if !writing => {
                ToolError::invalid("File too large to edit. Use read_file windows.")
            }
            _ => uncertain(),
        })?;
    let expected = if create { 201 } else { 200 };
    if r.status == expected {
        let tag = r
            .tag
            .ok_or_else(|| if writing { uncertain() } else { unsupported() })?;
        return Ok(Version { tag, body: r.body });
    }
    let body = serde_json::from_slice::<Value>(&r.body).unwrap_or_default();
    let code = body["error"]["code"].as_str();
    Err(match (r.status, code) {
        (412, _) => conflict(create),
        (404, Some("not_found")) if !writing => {
            ToolError::new("not_found", "No such file or directory")
        }
        (404, None) | (405, _) | (501, _) => unsupported(),
        // execd checks the target type before evaluating If-None-Match.
        // An existing directory also violates the exclusive-create guard.
        (400, Some("is_directory")) if create => conflict(true),
        (400, Some("is_directory")) => ToolError::new("is_directory", "The path is a directory"),
        (400, Some("not_a_directory")) => {
            ToolError::new("not_a_directory", "A path component is not a directory")
        }
        (400, _) => ToolError::invalid("Check the file path and type"),
        (401, _) => ToolError::new("auth", "Guest authentication failed"),
        (403, Some("permission_denied")) => {
            ToolError::new("permission_denied", "File access denied")
        }
        (403, _) => ToolError::new("auth", "Guest access denied"),
        _ => uncertain(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use beyond_sandbox::TokenSource;
    use std::{
        sync::atomic::{AtomicUsize, Ordering},
        time::Duration,
    };
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};

    #[tokio::test]
    async fn renew_read_once_then_send_exactly_one_versioned_write_even_if_reply_is_lost() {
        let listener = beyond_test_support::ports::tokio_listener().await;
        let minted = AtomicUsize::new(0);
        let token = TokenSource::from_fn(move || {
            let n = minted.fetch_add(1, Ordering::SeqCst);
            async move { Ok(format!("test-{n}")) }
        });
        let http = HttpExec::new(format!("http://{}/exec", listener.local_addr().unwrap()))
            .unwrap()
            .bearer(token)
            .with_header("Beyond-Traffic-Access-Token", "test-ingress");
        let endpoint = async {
            for (i, expected) in ["GET", "GET", "PUT"].iter().enumerate() {
                let (socket, _) = listener.accept().await.unwrap();
                let mut reader = BufReader::new(socket);
                let mut headers = String::new();
                while !headers.ends_with("\r\n\r\n") {
                    assert!(reader.read_line(&mut headers).await.unwrap() > 0);
                }
                assert!(headers.starts_with(&format!("{expected} /v1/files?path=test ")));
                let lower = headers.to_ascii_lowercase();
                assert!(lower.contains("\r\nbeyond-traffic-access-token: test-ingress\r\n"));
                assert!(
                    lower.contains(&format!("\r\nauthorization: bearer test-{}\r\n", i.min(1)))
                );
                match i{
                    0=>reader.get_mut().write_all(b"HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await.unwrap(),
                    1=>reader.get_mut().write_all(b"HTTP/1.1 200 OK\r\nETag: \"abcd\"\r\nContent-Length: 1\r\nConnection: close\r\n\r\na").await.unwrap(),
                    _=>{
                        assert!(lower.contains("\r\nif-match: \"abcd\"\r\n"));
                        assert_eq!(reader.read_u8().await.unwrap(),b'b');
                        // The reply never arrives.
                    }
                }
            }
            assert!(
                tokio::time::timeout(Duration::from_millis(200), listener.accept())
                    .await
                    .is_err()
            );
        };
        let client = async {
            let file = request(&http, "test", FileRequest::Read).await.unwrap();
            assert_eq!(file.body, b"a");
            let err = request(&http, "test", FileRequest::Replace(&file.tag, vec![b'b']))
                .await
                .err()
                .unwrap();
            assert_eq!(err.kind, "transport");
            assert!(err.detail.contains("outcome unknown"));
        };
        tokio::time::timeout(Duration::from_secs(10), async {
            tokio::join!(endpoint, client)
        })
        .await
        .unwrap();
    }
}
