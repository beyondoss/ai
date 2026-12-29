//! CORS: which web pages may call this server from a browser ([`crate::Options::allow_origins`]).
//!
//! Everything is decided from the request's head: `http.rs` answers a preflight from a listed origin here, before
//! authentication and before anything runs, and marks every other answer to a listed origin so the page can read it.
//! Nothing here authenticates: the request a preflight asks about still has to. `Access-Control-Allow-Credentials` is
//! never sent, so a browser adds no cookie of its own to a call.

use std::net::Ipv6Addr;

use hyper::header::{
    ACCESS_CONTROL_ALLOW_CREDENTIALS, ACCESS_CONTROL_ALLOW_HEADERS, ACCESS_CONTROL_ALLOW_METHODS,
    ACCESS_CONTROL_ALLOW_ORIGIN, ACCESS_CONTROL_EXPOSE_HEADERS, ACCESS_CONTROL_MAX_AGE,
    ACCESS_CONTROL_REQUEST_HEADERS, ACCESS_CONTROL_REQUEST_METHOD, HeaderValue, ORIGIN, VARY,
};
use hyper::{HeaderMap, Method, StatusCode};

use crate::http::{Body, Resp};

/// The most bytes of `Access-Control-Request-Method` a preflight answer echoes.
const METHOD_MAX: usize = 32;
/// The most bytes of `Access-Control-Request-Headers` a preflight answer echoes.
const HEADERS_MAX: usize = 1024;
/// How long a browser may reuse a preflight's answer, in seconds (Firefox caps it at 24 h, Chrome at 2 h).
const MAX_AGE: &str = "600";

/// [`crate::Options::allow_origins`], checked.
pub(crate) enum Cors {
    /// No entry: execd does nothing about CORS.
    Off,
    /// `*`.
    Any,
    Exact(Vec<String>),
}

impl Cors {
    /// Fail closed at start: a malformed entry would never match and say nothing, `*` beside other entries says
    /// two things, and `*` with no authentication lets every web page run commands here.
    pub(crate) fn new(entries: &[String], authenticated: bool) -> std::io::Result<Self> {
        let refuse = |why: String| {
            Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("Options::allow_origins (EXECD_ALLOW_ORIGINS): {why}"),
            ))
        };
        match entries {
            [] => Ok(Self::Off),
            [any] if any == "*" => {
                if authenticated {
                    Ok(Self::Any)
                } else {
                    refuse(
                        "\"*\" needs authentication: with none, any web page could run commands here"
                            .into(),
                    )
                }
            }
            _ => match entries.iter().find(|e| !is_origin(e)) {
                Some(bad) if bad == "*" => refuse("\"*\" must be the only entry".into()),
                Some(bad) => refuse(format!(
                    "{bad:?} is not an origin as a browser sends it: scheme://host or scheme://host:port, \
                     lower case, with no path, no trailing slash and no default port"
                )),
                None => Ok(Self::Exact(entries.to_vec())),
            },
        }
    }

    /// The `Access-Control-Allow-Origin` of the answers to this request: `None` when its origin is not listed,
    /// it names none, or it names two.
    pub(crate) fn allow(&self, headers: &HeaderMap) -> Option<HeaderValue> {
        if matches!(self, Self::Off) {
            return None;
        }
        let mut all = headers.get_all(ORIGIN).iter();
        let (Some(origin), None) = (all.next(), all.next()) else {
            return None;
        };
        match self {
            Self::Off => None,
            Self::Any => Some(HeaderValue::from_static("*")),
            Self::Exact(list) => list
                .iter()
                .any(|o| o.as_bytes() == origin.as_bytes())
                .then(|| origin.clone()),
        }
    }

    /// Make the answer to a request [`Self::allow`] said yes to readable by the page that asked.
    pub(crate) fn mark(&self, headers: &mut HeaderMap, origin: HeaderValue) {
        self.name(headers, origin);
        headers.insert(ACCESS_CONTROL_EXPOSE_HEADERS, HeaderValue::from_static("*"));
        // An embedder's claimed answer may carry it; beside our origin it would let a page send cookies.
        headers.remove(ACCESS_CONTROL_ALLOW_CREDENTIALS);
    }

    fn name(&self, headers: &mut HeaderMap, origin: HeaderValue) {
        headers.insert(ACCESS_CONTROL_ALLOW_ORIGIN, origin);
        if matches!(self, Self::Exact(_)) {
            headers.append(VARY, HeaderValue::from_static("origin"));
        }
    }

    /// The answer to a preflight from a listed origin, `None` for any other request. A method or header list
    /// past its limit is allowed nothing.
    pub(crate) fn preflight<B>(
        &self,
        req: &hyper::Request<B>,
        origin: &HeaderValue,
    ) -> Option<Resp> {
        if req.method() != Method::OPTIONS {
            return None;
        }
        let method = req.headers().get(ACCESS_CONTROL_REQUEST_METHOD)?;
        let mut asked = req.headers().get_all(ACCESS_CONTROL_REQUEST_HEADERS).iter();
        let (headers, more) = (asked.next(), asked.next());
        let mut resp = Resp::new(Body::Full(None));
        *resp.status_mut() = StatusCode::NO_CONTENT;
        let fits = method.len() <= METHOD_MAX
            && headers.is_none_or(|h| h.len() <= HEADERS_MAX)
            && more.is_none();
        if fits {
            let out = resp.headers_mut();
            self.name(out, origin.clone());
            out.insert(ACCESS_CONTROL_ALLOW_METHODS, method.clone());
            if let Some(headers) = headers {
                out.insert(ACCESS_CONTROL_ALLOW_HEADERS, headers.clone());
            }
            out.insert(ACCESS_CONTROL_MAX_AGE, HeaderValue::from_static(MAX_AGE));
        }
        Some(resp)
    }
}

/// Whether `s` is an origin exactly as a browser puts it in `Origin`, so that comparing bytes can match it.
fn is_origin(s: &str) -> bool {
    let Some((scheme, authority)) = s.split_once("://") else {
        return false;
    };
    let lower = |b: u8| b.is_ascii_lowercase() || b.is_ascii_digit();
    if !scheme.starts_with(|c: char| c.is_ascii_lowercase())
        || !scheme.bytes().all(|b| lower(b) || b"+.-".contains(&b))
    {
        return false;
    }
    // The host, and what follows it: nothing, or `:port`.
    let (host_ok, rest) = if let Some(v6) = authority.strip_prefix('[') {
        let Some((addr, rest)) = v6.split_once(']') else {
            return false;
        };
        let ok = addr.parse::<Ipv6Addr>().is_ok() && !addr.bytes().any(|b| b.is_ascii_uppercase());
        (ok, rest)
    } else {
        let at = authority.find(':').unwrap_or(authority.len());
        let (host, rest) = authority.split_at(at);
        let ok = !host.is_empty() && host.bytes().all(|b| lower(b) || b"-._".contains(&b));
        (ok, rest)
    };
    let port_ok = rest.is_empty()
        || rest.strip_prefix(':').is_some_and(|p| {
            p.parse::<u16>().is_ok_and(|n| {
                n.to_string() == p && !matches!((scheme, n), ("http", 80) | ("https", 443))
            })
        });
    host_ok && port_ok
}

#[cfg(test)]
mod tests {
    use super::is_origin;

    #[test]
    fn an_origin_is_only_what_a_browser_would_send() {
        for yes in [
            "https://app.example.com",
            "http://localhost:3000",
            "http://127.0.0.1",
            "http://[::1]:8080",
            "tauri://localhost",
            "chrome-extension://abcdefgh",
            "https://xn--bcher-kva.example:8443",
        ] {
            assert!(is_origin(yes), "{yes}");
        }
        for no in [
            "",
            "*",
            "null",
            "app.example.com",
            "https://",
            "https://app.example.com/",
            "https://app.example.com/x",
            "https://app.example.com?x",
            "https://user@app.example.com",
            "https://App.example.com",
            "HTTPS://app.example.com",
            "https://app.example.com:443",
            "http://app.example.com:80",
            "https://app.example.com:",
            "https://app.example.com:0443",
            "https://app.example.com:65536",
            "https://*.example.com",
            "https://bücher.example",
            "http://::1",
            "http://[::1]x",
            "http://[nonsense]",
            " https://app.example.com",
            "https://a.example,https://b.example",
        ] {
            assert!(!is_origin(no), "{no}");
        }
    }
}
