//! Direct conditional requests on the same authenticated transport as exec.
//! There is no unconditional PUT and no redirect or shell fallback.
use super::HttpExecRunner;
use reqwest::{Url, header};
use std::{io, time::Duration};

pub enum FileRequest<'a> {
    Read,
    Stat,
    Create(Vec<u8>),
    Replace(&'a str, Vec<u8>),
}

pub struct FileResponse {
    pub status: u16,
    pub tag: Option<String>,
    pub body: Vec<u8>,
    pub content_range: Option<String>,
}

impl HttpExecRunner {
    /// Never send a guest request to a different origin or guess a route for a
    /// custom exec endpoint. Reuse the transport, private headers and bearer.
    pub async fn conditional_file(
        &self,
        path: &str,
        op: FileRequest<'_>,
    ) -> io::Result<FileResponse> {
        let url = self.file_url(path, matches!(op, FileRequest::Stat))?;
        let cap = if matches!(op, FileRequest::Read) {
            self.max_response_bytes
        } else {
            64 * 1024
        };
        let reading = matches!(op, FileRequest::Read | FileRequest::Stat);
        let request = match op {
            FileRequest::Read | FileRequest::Stat => self.client.get(url),
            FileRequest::Create(bytes) => self
                .client
                .put(url)
                .header(header::IF_NONE_MATCH, "*")
                .body(bytes),
            FileRequest::Replace(tag, bytes) => {
                // execd supplies a quoted, strong tag. Never convert a missing,
                // weak, multi-value or wildcard validator into a broader write.
                if !valid_tag(tag) {
                    return Err(io::ErrorKind::InvalidInput.into());
                }
                self.client
                    .put(url)
                    .header(header::IF_MATCH, tag)
                    .body(bytes)
            }
        };
        self.send_native_request(request, cap, reading).await
    }

    /// Read a byte window with its own validator. An empty file has no
    /// satisfiable range, so request it again with a bounded full GET.
    pub async fn read_file_window(
        &self,
        path: &str,
        offset: u64,
        max: usize,
    ) -> io::Result<FileResponse> {
        if max == 0 {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let url = self.file_url(path, false)?;
        let cap = max.min(self.max_response_bytes).max(65536);
        let end = offset.saturating_add(max as u64 - 1);
        let request = self
            .client
            .get(url.clone())
            .header(header::RANGE, format!("bytes={offset}-{end}"));
        let mut r = self.send_native_request(request, cap, true).await?;
        if r.status == 416 && offset == 0 {
            r = self
                .send_native_request(self.client.get(url), cap, true)
                .await?;
        }
        let valid = match r.status {
            200 => offset == 0 && r.body.len() <= max,
            206 => {
                let last = offset
                    .checked_add(r.body.len() as u64)
                    .and_then(|n| n.checked_sub(1));
                !r.body.is_empty()
                    && last.is_some_and(|n| {
                        n <= end
                            && r.content_range
                                .as_deref()
                                .and_then(|v| v.strip_prefix(&format!("bytes {offset}-{n}/")))
                                .and_then(|v| v.parse::<u64>().ok())
                                .is_some_and(|total| total > n)
                    })
            }
            _ => true,
        };
        if !valid {
            return Err(io::ErrorKind::InvalidData.into());
        }
        Ok(r)
    }

    /// Remove the current path, without a version guard. Never replay a deletion:
    /// a new file may already occupy this path when the first response is lost.
    pub async fn remove_path(&self, path: &str, recursive: bool) -> io::Result<FileResponse> {
        let mut url = self.file_url(path, false)?;
        if recursive {
            url.query_pairs_mut().append_pair("recursive", "true");
        }
        self.send_native_request(self.client.delete(url), 64 * 1024, false)
            .await
    }

    /// Stop only this incarnation. Older RPC servers accept kill but ignore marks.
    /// The REST handler rejects unknown fields before acting.
    pub async fn stop_marked_job(
        &self,
        scope: &super::jobs::JobScope,
        id: &super::jobs::JobId,
        mark: &str,
    ) -> io::Result<(u16, Vec<u8>)> {
        if mark.is_empty() || mark.len() > 32 || !mark.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let url = self.job_url(scope, id, true)?;
        let request = self
            .client
            .post(url)
            .header(header::CONTENT_TYPE, "application/json")
            .body(serde_json::json!({"mark":mark}).to_string());
        let r = self.send_native_request(request, 64 * 1024, false).await?;
        Ok((r.status, r.body))
    }

    /// Inspect a retained job on a guest that implements REST.
    pub async fn get_native_job(
        &self,
        scope: &super::jobs::JobScope,
        id: &super::jobs::JobId,
    ) -> io::Result<(u16, Vec<u8>)> {
        let url = self.job_url(scope, id, false)?;
        let r = self
            .send_native_request(self.client.get(url), 1024 * 1024, true)
            .await?;
        Ok((r.status, r.body))
    }

    fn job_url(
        &self,
        scope: &super::jobs::JobScope,
        id: &super::jobs::JobId,
        stop: bool,
    ) -> io::Result<Url> {
        let mut url = self.native_url()?;
        let suffix = if stop { "/stop" } else { "" };
        url.set_path(&format!("/v1/jobs/{}{suffix}", id.as_str()));
        url.query_pairs_mut().append_pair("scope", scope.name());
        Ok(url)
    }

    fn native_url(&self) -> io::Result<Url> {
        let url = Url::parse(&self.url).map_err(io::Error::other)?;
        if !matches!(url.path(), "/" | "/exec") || url.query().is_some() || url.fragment().is_some()
        {
            return Err(io::ErrorKind::Unsupported.into());
        }
        Ok(url)
    }

    fn file_url(&self, path: &str, stat: bool) -> io::Result<Url> {
        let mut url = self.native_url()?;
        url.set_path(if stat { "/v1/files/stat" } else { "/v1/files" });
        // Form encoding emits + for a space. execd follows RFC 3986 and
        // reads that as a literal plus (a plus in the input is already %2B).
        url.query_pairs_mut().append_pair("path", path);
        url.set_query(Some(&url.query().unwrap_or_default().replace('+', "%20")));
        Ok(url)
    }

    pub(crate) async fn put_archive(
        &self,
        path: &str,
        body: reqwest::Body,
    ) -> io::Result<FileResponse> {
        let mut url = self.file_url(path, false)?;
        url.set_path("/v1/files/archive");
        let request = self
            .client
            .put(url)
            .header(header::CONTENT_TYPE, "application/x-tar")
            .body(body);
        self.send_with_timeout(request, 64 * 1024, false, crate::bulk::BULK_TIMEOUT)
            .await
    }

    async fn send_native_request(
        &self,
        request: reqwest::RequestBuilder,
        cap: usize,
        reading: bool,
    ) -> io::Result<FileResponse> {
        self.send_with_timeout(request, cap, reading, Duration::from_secs(60))
            .await
    }

    async fn send_with_timeout(
        &self,
        mut request: reqwest::RequestBuilder,
        cap: usize,
        reading: bool,
        timeout: Duration,
    ) -> io::Result<FileResponse> {
        for (name, value) in &self.headers {
            request = request.header(name.as_str(), value.as_str());
        }
        let request = request
            .header(header::CACHE_CONTROL, "no-cache")
            .timeout(timeout);
        // Only a read can renew a command-sourced bearer and repeat. Never
        // clone or replay a mutation, even when a response is lost or ambiguous.
        let response = if let Some(auth) = &self.auth {
            let token = auth.token().await?;
            let retry = if reading { request.try_clone() } else { None };
            let first = request
                .bearer_auth(&token)
                .send()
                .await
                .map_err(io::Error::other)?;
            if first.status() == reqwest::StatusCode::UNAUTHORIZED
                && let Some(get) = retry
                && let Some(fresh) = auth.renew(&token).await?
            {
                get.bearer_auth(fresh)
                    .send()
                    .await
                    .map_err(io::Error::other)?
            } else {
                first
            }
        } else {
            request.send().await.map_err(io::Error::other)?
        };
        let status = response.status().as_u16();
        let mut tags = response.headers().get_all(header::ETAG).iter();
        let tag = tags
            .next()
            .and_then(|v| v.to_str().ok())
            .filter(|s| valid_tag(s) && tags.next().is_none())
            .map(str::to_owned);
        let content_range = response
            .headers()
            .get(header::CONTENT_RANGE)
            .and_then(|h| h.to_str().ok())
            .map(str::to_owned);
        let (body, cut) = self.read_capped_to(response, cap).await?;
        if cut {
            return Err(io::ErrorKind::FileTooLarge.into());
        }
        Ok(FileResponse {
            status,
            tag,
            body,
            content_range,
        })
    }
}

fn valid_tag(tag: &str) -> bool {
    tag.strip_prefix('"')
        .and_then(|s| s.strip_suffix('"'))
        .is_some_and(|s| !s.is_empty() && s.bytes().all(|b| b.is_ascii_hexdigit()))
}
