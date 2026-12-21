//! Admin / observability HTTP surface served on the metrics listener: `/livez`, `/readyz`,
//! `/metrics`.
//!
//! Matches the Beyond service convention (cf. `auth`, `objects`): the body is `{"status",
//! "version"}` and there are two probes. `livez` always returns HTTP 200 once the process is
//! answering. The gateway is **fail-open by design** for deny/capture — auth + key swap come from
//! boot config, and a NATS outage degrades only the (stale) deny-set — so readiness does not gate on
//! NATS connectivity as such.
//!
//! It does gate on the **allowance-set**, which is fail-closed: until the first scan or snapshot is
//! stored, every managed request is refused. A pod in that state answers no managed traffic at all,
//! so `readyz` is `503` with a body naming the reason (`"status":"not_ready"`), and the load
//! balancer sends traffic to a pod that can serve it. Once seeded the set never becomes unready
//! again (a later NATS outage keeps the last-known set), so this only holds a pod back at boot. A
//! BYO-only deployment (no `signing_keys`) never consults the allowance-set and is ready at once.
//!
//! `readyz` is a pure function ([`readiness`]) of three facts, and is `200` only when all hold:
//! the allowance-set is seeded, the live signing keys have been read from the store (until then a
//! token under a live-only kid is a 401), and the proxy listener is bound and accepting (probed with
//! a loopback connect; the admin listener can come up first, and a probe that says ready before the
//! proxy binds sends traffic to a refused connection). A `503` body names every missing fact. The
//! allowance and key facts apply to managed deployments only (BYO-only is ready once the proxy
//! accepts). Keys are *read*, not non-empty: an empty read is still the truth, and once read it
//! stays read, so revoking or retiring every live key never flips `readyz` back (config keys still
//! verify, and the refusal for a retired kid is the correct answer, not an outage).
//!
//! `readyz` also carries a distinct *body* signal that `livez` doesn't: when the deny-set
//! watcher is disconnected from NATS, `readyz` reports `"status":"degraded"` (still 200). This lets
//! an operator alert on "readyz has been degraded for >N minutes" — the spend/fraud enforcement is
//! stale — without ever risking an LB eviction. `livez` is pure liveness: 200/`"ok"` whenever the
//! process can answer. (The `ai_nats_connected` gauge is the same signal in Prometheus; the body
//! flag is for orchestrators that probe HTTP but don't scrape.)
//!
//! Implemented as a Pingora `ServeHttp` app so all three paths share the one (internal) metrics
//! port — Pingora's built-in prometheus service only serves `/metrics`, so we hand-route all three.

use crate::metrics::Metrics;
use async_trait::async_trait;
use http::Response;
use pingora_core::apps::http_app::ServeHttp;
use pingora_core::protocols::http::ServerSession;
use prometheus::{Encoder, TextEncoder};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

/// Render one `{"status","version"}` body at compile time. The shape is fixed and the version is a
/// compile-time constant (`CARGO_PKG_VERSION`), so there is nothing to build per probe — `concat!`
/// folds each body into a `&'static str`. It takes literals only, hence `env!` here rather than a
/// `const VERSION`; keeping the shape in one macro is what stops the bodies from drifting apart.
macro_rules! health_body {
    ($status:literal) => {
        concat!(
            r#"{"status":""#,
            $status,
            r#"","version":""#,
            env!("CARGO_PKG_VERSION"),
            r#""}"#
        )
    };
}

/// The health bodies, one per status word this surface reports (the set is closed — adding one means
/// adding a constant here). Matches the sibling services' `{"status","version"}` shape.
pub const HEALTH_OK: &str = health_body!("ok");
pub const HEALTH_DEGRADED: &str = health_body!("degraded");
pub const HEALTH_NOT_FOUND: &str = health_body!("not_found");

/// What `readyz` observes. Each field is one thing a request needs; `readiness` is the whole rule.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReadyFacts {
    /// A managed deployment (config `signing_keys`): the allowance and key facts apply.
    pub managed: bool,
    /// The allowance-set has been read (`ai_allowance_ready`).
    pub allowance_seeded: bool,
    /// The live signing keys have been read from the store (`ai_signing_keys_ready`).
    pub live_keys_read: bool,
    /// Every proxy listener accepted a loopback connect.
    pub proxy_accepting: bool,
}

/// The facts that are missing, in the order `readyz` names them. Empty = ready.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct NotReady {
    pub allowance: bool,
    pub live_keys: bool,
    pub proxy: bool,
}

impl NotReady {
    pub fn is_ready(&self) -> bool {
        !(self.allowance || self.live_keys || self.proxy)
    }

    /// `{"status":"not_ready","missing":[...],"reason":"...","version":"..."}`; fixed words only,
    /// so nothing from config or the store can reach a probe body.
    fn body(&self) -> String {
        let mut missing = Vec::new();
        let mut reason = Vec::new();
        if self.allowance {
            missing.push("\"allowance\"");
            reason.push("allowance set not seeded: managed requests are refused until the control plane is read");
        }
        if self.live_keys {
            missing.push("\"live_keys\"");
            reason.push("live signing keys not read: tokens under a live kid are refused until the control plane is read");
        }
        if self.proxy {
            missing.push("\"proxy_listener\"");
            reason.push("proxy listener not accepting connections");
        }
        format!(
            r#"{{"status":"not_ready","missing":[{}],"reason":"{}","version":"{}"}}"#,
            missing.join(","),
            reason.join("; "),
            env!("CARGO_PKG_VERSION"),
        )
    }
}

/// The readiness rule: pure, no I/O. A request can be served only if the proxy accepts it, and (when
/// managed) its token can be verified against the keys it may name and its allowance can be read.
pub fn readiness(f: ReadyFacts) -> NotReady {
    NotReady {
        allowance: f.managed && !f.allowance_seeded,
        live_keys: !cfg!(feature = "mutant-readyz-drop-keys") && f.managed && !f.live_keys_read,
        proxy: !f.proxy_accepting,
    }
}

/// How long a loopback connect to a local listener may take before it counts as not accepting.
const PROXY_PROBE: std::time::Duration = std::time::Duration::from_millis(500);

/// Where to connect to reach a listener bound at `addr`: a wildcard bind is reached on loopback.
fn probe_target(addr: &str) -> String {
    match addr.parse::<std::net::SocketAddr>() {
        Ok(mut sa) => {
            if sa.ip().is_unspecified() {
                sa.set_ip(match sa {
                    std::net::SocketAddr::V4(_) => std::net::Ipv4Addr::LOCALHOST.into(),
                    std::net::SocketAddr::V6(_) => std::net::Ipv6Addr::LOCALHOST.into(),
                });
            }
            sa.to_string()
        }
        Err(_) => addr.to_string(),
    }
}

/// Floor for the `/metrics` buffer hint, and its value before any scrape has been seen. Only the
/// *cold* scrape depends on it being in the right ballpark — see [`AdminApp::metrics`].
const MIN_SCRAPE_BUF: usize = 8 * 1024;

/// Encoded length of the last scrape (plus headroom), used to pre-size the next one. Process-wide,
/// as the default Prometheus registry it measures is.
static LAST_SCRAPE: AtomicUsize = AtomicUsize::new(MIN_SCRAPE_BUF);

pub struct AdminApp {
    /// Read-only handle to the metric gauges. Used by `/readyz` to reflect NATS connectivity in the
    /// health body (never to gate the HTTP status — see module docs).
    pub metrics: Arc<Metrics>,
    /// Whether this deployment serves managed keys (`signing_keys` configured). Only then does an
    /// unseeded allowance-set make the pod unready.
    pub managed: bool,
    /// Loopback targets of the proxy listeners (plaintext, and TLS when configured) that `/readyz`
    /// must be able to connect to. Built with [`AdminApp::probe_targets`].
    pub proxy_targets: Vec<String>,
}

impl AdminApp {
    /// The loopback connect targets for the proxy's bind addresses.
    pub fn probe_targets<'a>(addrs: impl IntoIterator<Item = &'a str>) -> Vec<String> {
        addrs.into_iter().map(probe_target).collect()
    }

    /// Whether every proxy listener accepts a connection right now.
    async fn proxy_accepting(&self) -> bool {
        for target in &self.proxy_targets {
            let c = tokio::time::timeout(PROXY_PROBE, tokio::net::TcpStream::connect(target)).await;
            if !matches!(c, Ok(Ok(_))) {
                return false;
            }
        }
        true
    }

    /// Build a health response from one of the pre-rendered `HEALTH_*` bodies, whose `status` field
    /// (`"ok"`/`"degraded"`/`"not_found"`) lets a human or a probe read intent without parsing the
    /// code. Header values are all static or integer, so the builder can't fail — `expect` documents
    /// that invariant.
    #[allow(clippy::expect_used)] // builder inputs are all static/integer; cannot fail
    pub fn health(status: u16, health: &'static str) -> Response<Vec<u8>> {
        let body = health.as_bytes().to_vec();
        Response::builder()
            .status(status)
            .header(http::header::CONTENT_TYPE, "application/json")
            .header(http::header::CONTENT_LENGTH, body.len())
            .body(body)
            .expect("static health response is always valid")
    }

    /// The `503` for a gateway that cannot serve: the body names each missing fact.
    #[allow(clippy::expect_used)] // builder inputs are static/integer; cannot fail
    fn not_ready(missing: &NotReady) -> Response<Vec<u8>> {
        let body = missing.body().into_bytes();
        Response::builder()
            .status(503)
            .header(http::header::CONTENT_TYPE, "application/json")
            .header(http::header::CONTENT_LENGTH, body.len())
            .body(body)
            .expect("not-ready response is always valid")
    }

    /// Encode the default Prometheus registry as text (same output as Pingora's built-in service).
    ///
    /// The buffer is pre-sized from the *previous* scrape rather than from a constant. The constant
    /// this replaces (8 KiB, "the fixed metric set renders to a few KiB") stopped being true when the
    /// per-provider labels landed: `ProviderMetrics::resolve` materialises every child series at boot,
    /// so the full provider × (histogram buckets + status classes) cross-product is in the body from
    /// the first scrape — tens of KiB, i.e. two reallocs and a ~24 KiB memcpy every time. A larger
    /// constant would go stale the same way; the last encoded length is a measurement, and it tracks
    /// providers added by config with nobody remembering to update it.
    #[allow(clippy::expect_used)] // builder inputs are encoder-derived/integer; cannot fail
    pub fn metrics() -> Response<Vec<u8>> {
        let encoder = TextEncoder::new();
        // Relaxed on both ends: this is a size hint, not a shared invariant. Concurrent scrapes
        // racing here cost at worst one of them a realloc (or a few unused bytes), never correctness.
        let mut buffer = Vec::with_capacity(LAST_SCRAPE.load(Ordering::Relaxed));
        // `encode` only errors if the writer fails; a `Vec` never does, so the result is infallible
        // here — discard it explicitly (the crate denies `unused_must_use`).
        let _ = encoder.encode(&prometheus::gather(), &mut buffer);
        // A little headroom over what we just measured, so the steady drift of counter values into
        // more digits doesn't cost a realloc on the next scrape. Derived from the fresh length each
        // time (not compounded from the hint), so it converges instead of creeping upward.
        LAST_SCRAPE.store(
            (buffer.len() + buffer.len() / 8).max(MIN_SCRAPE_BUF),
            Ordering::Relaxed,
        );
        Response::builder()
            .status(200)
            .header(http::header::CONTENT_TYPE, encoder.format_type())
            .header(http::header::CONTENT_LENGTH, buffer.len())
            .body(buffer)
            .expect("metrics response is always valid")
    }
}

#[async_trait]
impl ServeHttp for AdminApp {
    async fn response(&self, session: &mut ServerSession) -> Response<Vec<u8>> {
        match session.req_header().uri.path() {
            // Pure liveness: 200/ok whenever the process can answer.
            "/livez" => Self::health(200, HEALTH_OK),
            // Readiness: 503 while the allowance-set is unseeded (every managed request would be
            // refused). Otherwise 200 — a NATS outage after seeding never pulls a serving gateway
            // from the LB — with a `degraded` body when the deny-set watcher is disconnected, so an
            // operator can alert on stale spend/fraud enforcement without an eviction.
            "/readyz" => {
                let missing = readiness(ReadyFacts {
                    managed: self.managed,
                    allowance_seeded: self.metrics.allowance_ready.get() == 1,
                    live_keys_read: self.metrics.signing_keys_ready.get() == 1,
                    proxy_accepting: self.proxy_accepting().await,
                });
                if !missing.is_ready() {
                    return Self::not_ready(&missing);
                }
                let health = if self.metrics.nats_connected.get() == 1 {
                    HEALTH_OK
                } else {
                    HEALTH_DEGRADED
                };
                Self::health(200, health)
            }
            "/metrics" => Self::metrics(),
            _ => Self::health(404, HEALTH_NOT_FOUND),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// claim: O3
    #[test]
    fn health_bodies_keep_the_documented_json_shape() {
        // The bodies are hand-rolled `concat!` now rather than serde output, so a typo would ship a
        // malformed probe body. Pin that they still parse and carry the two fields probes match on.
        for (body, status) in [
            (HEALTH_OK, "ok"),
            (HEALTH_DEGRADED, "degraded"),
            (HEALTH_NOT_FOUND, "not_found"),
        ] {
            let v: serde_json::Value = serde_json::from_str(body).unwrap();
            assert_eq!(v["status"], status, "body: {body}");
            assert_eq!(v["version"], env!("CARGO_PKG_VERSION"), "body: {body}");
        }
    }

    fn facts(managed: bool, a: bool, k: bool, p: bool) -> ReadyFacts {
        ReadyFacts {
            managed,
            allowance_seeded: a,
            live_keys_read: k,
            proxy_accepting: p,
        }
    }

    #[test]
    fn readiness_is_every_fact_at_once() {
        for bits in 0..16u8 {
            let (m, a, k, p) = (bits & 1 != 0, bits & 2 != 0, bits & 4 != 0, bits & 8 != 0);
            let got = readiness(facts(m, a, k, p));
            assert_eq!(got.allowance, m && !a, "{bits:04b}");
            assert_eq!(got.live_keys, m && !k, "{bits:04b}");
            assert_eq!(got.proxy, !p, "{bits:04b}");
            assert_eq!(got.is_ready(), p && (!m || (a && k)), "{bits:04b}");
        }
    }

    #[test]
    fn a_not_ready_body_is_json_naming_each_missing_fact() {
        let v: serde_json::Value =
            serde_json::from_str(&readiness(facts(true, true, false, false)).body()).unwrap();
        assert_eq!(v["status"], "not_ready");
        assert_eq!(
            v["missing"],
            serde_json::json!(["live_keys", "proxy_listener"])
        );
        assert_eq!(v["version"], env!("CARGO_PKG_VERSION"));
    }

    #[tokio::test]
    async fn the_proxy_probe_sees_a_bound_listener_and_a_closed_port() {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let bound = l.local_addr().unwrap().to_string();
        let metrics = Metrics::new().unwrap();
        let app = |t: String| AdminApp {
            metrics: metrics.clone(),
            managed: false,
            proxy_targets: vec![t],
        };
        assert!(app(bound.clone()).proxy_accepting().await);
        drop(l);
        assert!(
            !app(bound).proxy_accepting().await,
            "closed port is not accepting"
        );
    }

    #[test]
    fn a_wildcard_bind_is_probed_on_loopback() {
        assert_eq!(probe_target("0.0.0.0:8080"), "127.0.0.1:8080");
        assert_eq!(probe_target("[::]:8080"), "[::1]:8080");
        assert_eq!(probe_target("127.0.0.2:9"), "127.0.0.2:9");
    }

    #[test]
    fn scrape_hint_covers_the_length_it_just_measured() {
        // The self-tuning hint is only useful if it never undersizes the next scrape: a hint below
        // the body it was derived from would reintroduce the realloc it exists to avoid.
        let len = AdminApp::metrics().body().len();
        let hint = LAST_SCRAPE.load(Ordering::Relaxed);
        assert!(hint >= len, "hint {hint} must cover a {len}-byte body");
        assert!(hint >= MIN_SCRAPE_BUF, "hint {hint} fell below the floor");
    }
}
