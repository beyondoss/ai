//! Prometheus metrics (PATTERNS.md: `Arc<Metrics>`).
//!
//! Registered on the **default** registry so Pingora's built-in `prometheus_http_service`
//! exposes them with no extra wiring. `Metrics::new` is called exactly once (in `main`).

use prometheus::{
    Histogram, HistogramOpts, HistogramVec, IntCounter, IntCounterVec, IntGauge, IntGaugeVec, Opts,
    default_registry,
};
use std::sync::Arc;

/// Why a request was rejected — the closed label set of `ai_rejections_total`.
///
/// An enum rather than bare `&str`s so the children can be resolved once at boot (see
/// [`Metrics::rejection`]). This is the flood path by construction: `proxy`'s rate guardrail exists
/// precisely so a leaked or forged credential can be shed cheaply, so it runs at full request rate
/// exactly when the gateway is least able to afford a map lookup and a lock on every hit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Rejection {
    /// Virtual key failed Ed25519 verification.
    Auth,
    /// Deny-set hit, reason "spend".
    DenySpend,
    /// Deny-set hit, reason "fraud".
    DenyFraud,
    /// Deny-set hit with a reason string this build doesn't recognize — kept distinct from
    /// `DenyFraud` so a control-plane deploy running ahead of a gateway deploy shows up as the
    /// deployment-coordination issue it is instead of spiking the fraud signal.
    DenyUnknown,
    /// Provider's circuit breaker is open.
    CircuitOpen,
    /// The request body crossed `MAX_REQUEST_BODY`: declared by `Content-Length` up front, or
    /// streamed past it.
    BodyTooLarge,
    /// Per-credential rate ceiling.
    RateLimit,
    /// Aggregate BYO rate ceiling.
    RateLimitByoGlobal,
    /// Model-routed request whose model could not be resolved — the routing header named a model
    /// the catalog does not carry, or (headerless `/auto` / managed `/v1`) the body's root `model`
    /// was missing or unknown. The catalog is the allowlist.
    UnknownModel,
    /// Model-routed request whose model resolved, but no candidate is usable: none of the providers
    /// that serve it has a pool key configured. Distinct from `CircuitOpen`, which means the
    /// candidates exist and are being deliberately skipped while they recover.
    NoCandidate,
    /// BYO key presented to the model-routed route, which is managed-only — a BYO token belongs to
    /// one provider, so neither selecting among candidates nor failing over is meaningful for it.
    ByoOnModelRoute,
    /// Catalog walk whose inbound path implies a different wire than the row, on a path we do
    /// not translate (embeddings-class, …), or Responses session state on a row with no Responses
    /// arm. Chat Completions ↔ Messages ↔ Responses is translated instead of rejected.
    /// `/{provider}/…` never hits this — it does not consult the catalog.
    WireMismatch,
    /// Allowance-set hit: this tenant or `bai_v2` key is exhausted. 402 before `upstream_peer`.
    Quota,
    /// Allowance-set has not been read yet (no successful scan or snapshot). Fail-closed 402,
    /// unlike the deny-set's fail-open empty map.
    AllowanceUnavailable,
    /// The tenant already has `tenant_max_in_flight` requests open. The overshoot bound on the
    /// allowance-set's lag: an exhausted tenant can spend at most this many requests' worth before
    /// its exhaust bit lands.
    TenantConcurrency,
    /// A translated response outgrew `translate::MAX_TRANSLATE_BUFFER` (a non-streaming body, or one
    /// unterminated SSE event) and was aborted mid-relay.
    ResponseTooLarge,
    /// A managed key asked for something other than a metered generation call: a method other
    /// than POST on a catalog path, or a `/{provider}/…` endpoint outside the generation allowlist
    /// (files, batches, stored responses, fine-tuning, …). Those would run on the shared pool key,
    /// where one tenant could reach another's stored data and the spend is unmetered. Also a
    /// managed request carrying `Upgrade` (WebSocket), which would be an unmetered opaque relay.
    ManagedEndpoint,
    /// A catalog-walk body with more than one root `model` key. The walk routed and rewrote one;
    /// the provider might serve the other.
    DuplicateModel,
    /// Buffering this request's body would take the process past `max_buffered_body_bytes`. 503
    /// with `Retry-After`: the memory frees as the bodies in flight finish.
    BodyMemory,
    /// A catalog-walk body asks for what the row's card does not accept (an image on a text-only
    /// row, tools on a tool-less one). 400 before any upstream, which would ignore the image or
    /// answer 500, or call the tools badly.
    Modality,
    /// A managed Responses request to a provider's store sent back an id that is not signed for
    /// its tenant (another tenant's, a raw provider id, an altered one: `signed_id.rs`). 400
    /// before any upstream.
    ForeignId,
    /// A managed Responses request to a provider's store with no `id_signing_keys` configured:
    /// 503, fail-closed, rather than relaying ids every tenant could resolve.
    IdSigningUnset,
    /// Translating this request body onto the candidate's API would take more heap than the whole
    /// `max_buffered_body_bytes` budget (`translate::translation_heap`). 413 before any
    /// upstream.
    TranslateTooLarge,
    /// A request outlived `request_max_secs` and was ended: a 504 before its response head, a cut
    /// stream after.
    RequestDeadline,
    /// A managed request asked for something a provider bills outside the usage the gateway can
    /// meter (a container, the image generation tool, an OpenRouter plugin, Anthropic Priority
    /// Tier: `unpriced::feature`). 400 before any upstream, so nothing runs unpriced.
    UnpricedFeature,
    /// A catalog-walk output limit that is not a whole number (a string, a fraction, a negative):
    /// no span to cap it by, so the body is refused. 400 before any upstream.
    OutputLimit,
    /// `/{name}/…` names no provider the gateway routes to. 404 before any upstream.
    UnknownProvider,
    /// A request presented no credential at all (neither `Authorization` nor `x-api-key`), on any
    /// route. 401.
    MissingKey,
    /// The request presents a BYO key for one provider in one header and another in a second one.
    /// 400, since neither key can be chosen. Before any upstream.
    AmbiguousCredential,
    /// A `/{name}/…` route whose provider has no pool key configured: nothing to send on a managed
    /// key. 503 before any upstream.
    NoPoolKey,
    /// A `bai_v3` key past its `exp` (plus leeway). 401, distinct from `Auth` so an integration
    /// that never refreshes its short-lived credential is visible as that, not as a forged key.
    KeyExpired,
}

impl Rejection {
    /// Every variant, in `as_index` order. The array in `Metrics` is built from this, so adding a
    /// variant without adding it here fails the exhaustive `match` in `as_index`.
    pub(crate) const ALL: [Rejection; 31] = [
        Rejection::Auth,
        Rejection::DenySpend,
        Rejection::DenyFraud,
        Rejection::DenyUnknown,
        Rejection::CircuitOpen,
        Rejection::BodyTooLarge,
        Rejection::RateLimit,
        Rejection::RateLimitByoGlobal,
        Rejection::UnknownModel,
        Rejection::NoCandidate,
        Rejection::ByoOnModelRoute,
        Rejection::WireMismatch,
        Rejection::Quota,
        Rejection::AllowanceUnavailable,
        Rejection::TenantConcurrency,
        Rejection::ResponseTooLarge,
        Rejection::ManagedEndpoint,
        Rejection::DuplicateModel,
        Rejection::BodyMemory,
        Rejection::Modality,
        Rejection::ForeignId,
        Rejection::IdSigningUnset,
        Rejection::TranslateTooLarge,
        Rejection::RequestDeadline,
        Rejection::UnpricedFeature,
        Rejection::OutputLimit,
        Rejection::UnknownProvider,
        Rejection::MissingKey,
        Rejection::AmbiguousCredential,
        Rejection::NoPoolKey,
        Rejection::KeyExpired,
    ];

    /// The `reason=` label value. `RateLimit` keeps the original `"rate_limit"` string so existing
    /// dashboards and alerts are unbroken.
    pub fn label(self) -> &'static str {
        match self {
            Rejection::Auth => "auth",
            Rejection::DenySpend => "deny_spend",
            Rejection::DenyFraud => "deny_fraud",
            Rejection::DenyUnknown => "deny_unknown",
            Rejection::CircuitOpen => "circuit_open",
            Rejection::BodyTooLarge => "body_too_large",
            Rejection::RateLimit => "rate_limit",
            Rejection::RateLimitByoGlobal => "rate_limit_byo_global",
            Rejection::UnknownModel => "unknown_model",
            Rejection::NoCandidate => "no_candidate",
            Rejection::ByoOnModelRoute => "byo_on_model_route",
            Rejection::WireMismatch => "wire_mismatch",
            Rejection::Quota => "quota",
            Rejection::AllowanceUnavailable => "allowance_unavailable",
            Rejection::TenantConcurrency => "tenant_concurrency",
            Rejection::ResponseTooLarge => "response_too_large",
            Rejection::ManagedEndpoint => "managed_endpoint",
            Rejection::DuplicateModel => "duplicate_model",
            Rejection::BodyMemory => "body_memory",
            Rejection::Modality => "modality",
            Rejection::ForeignId => "foreign_id",
            Rejection::IdSigningUnset => "id_signing_unset",
            Rejection::TranslateTooLarge => "translate_too_large",
            Rejection::RequestDeadline => "request_deadline",
            Rejection::UnpricedFeature => "unpriced_feature",
            Rejection::OutputLimit => "output_limit",
            Rejection::UnknownProvider => "unknown_provider",
            Rejection::MissingKey => "missing_key",
            Rejection::AmbiguousCredential => "ambiguous_credential",
            Rejection::NoPoolKey => "no_pool_key",
            Rejection::KeyExpired => "key_expired",
        }
    }

    fn as_index(self) -> usize {
        match self {
            Rejection::Auth => 0,
            Rejection::DenySpend => 1,
            Rejection::DenyFraud => 2,
            Rejection::DenyUnknown => 3,
            Rejection::CircuitOpen => 4,
            Rejection::BodyTooLarge => 5,
            Rejection::RateLimit => 6,
            Rejection::RateLimitByoGlobal => 7,
            Rejection::UnknownModel => 8,
            Rejection::NoCandidate => 9,
            Rejection::ByoOnModelRoute => 10,
            Rejection::WireMismatch => 11,
            Rejection::Quota => 12,
            Rejection::AllowanceUnavailable => 13,
            Rejection::TenantConcurrency => 14,
            Rejection::ResponseTooLarge => 15,
            Rejection::ManagedEndpoint => 16,
            Rejection::DuplicateModel => 17,
            Rejection::BodyMemory => 18,
            Rejection::Modality => 19,
            Rejection::ForeignId => 20,
            Rejection::IdSigningUnset => 21,
            Rejection::TranslateTooLarge => 22,
            Rejection::RequestDeadline => 23,
            Rejection::UnpricedFeature => 24,
            Rejection::OutputLimit => 25,
            Rejection::UnknownProvider => 26,
            Rejection::MissingKey => 27,
            Rejection::AmbiguousCredential => 28,
            Rejection::NoPoolKey => 29,
            Rejection::KeyExpired => 30,
        }
    }
}

/// Why a pool key was cooled off — the closed label set of `ai_key_auth_failures_total`.
/// `Revoked` and `KeyNamed403` mean the key needs replacing; `Unfunded` means its account needs
/// funding.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeyCooled {
    /// The provider answered 401.
    Revoked,
    /// The provider's error says the account is out of credit or quota.
    Unfunded,
    /// A 403 whose body names the key itself (`invalid_api_key`, `authentication_error`).
    KeyNamed403,
}

impl KeyCooled {
    pub const ALL: [KeyCooled; 3] = [
        KeyCooled::Revoked,
        KeyCooled::Unfunded,
        KeyCooled::KeyNamed403,
    ];

    /// The `reason=` label value.
    pub fn label(self) -> &'static str {
        match self {
            KeyCooled::Revoked => "revoked",
            KeyCooled::Unfunded => "unfunded",
            KeyCooled::KeyNamed403 => "key_named_403",
        }
    }
}

/// How a drain ended — the closed label set of `ai_usage_drains_total` (see `crate::drain`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DrainEnd {
    /// The upstream stream ran to its end: the row carries the vendor's own final usage.
    Settled,
    /// The request's deadline (`request_max_secs`) ended it first: the row is estimated, as before.
    Deadline,
    /// The upstream failed, or went silent past its read timeout, first: estimated, as before.
    Error,
}

impl DrainEnd {
    pub const ALL: [DrainEnd; 3] = [DrainEnd::Settled, DrainEnd::Deadline, DrainEnd::Error];

    /// The `result=` label value.
    pub fn label(self) -> &'static str {
        match self {
            DrainEnd::Settled => "settled",
            DrainEnd::Deadline => "deadline",
            DrainEnd::Error => "error",
        }
    }
}

pub struct Metrics {
    pub requests_total: IntCounter,
    /// Labeled by reason ("auth", "deny_spend", "deny_fraud") so we can see *why* we rejected.
    pub rejections_total: IntCounterVec,
    /// The `rejections_total` children, resolved once at boot — same rationale as `tokens_*` below,
    /// and for the same reason it matters more here: `with_label_values` is an FNV hash of the label
    /// bytes plus a `RwLock` read, a `HashMap` lookup, an `Arc` clone and an `Arc` drop, and this
    /// path fires at full request rate under a credential-stuffing flood. Measured 14.3 ns vs 1.3 ns
    /// single-threaded, and 808 ns vs 151 ns with 16 threads contending the same lock.
    /// Indexed by [`Rejection::as_index`]; read it through [`Metrics::rejection`].
    rejections: [IntCounter; Rejection::ALL.len()],
    /// Upstream responses by provider + status class ("2xx"/"4xx"/"5xx"). A provider degrading
    /// (429/5xx) is otherwise invisible until it surfaces as latency or missing usage events —
    /// this is the per-provider error-rate signal an oncall pages on.
    pub upstream_responses_total: IntCounterVec,
    /// Upstream **connect** retries by provider (see `proxy::fail_to_connect`). A partially-down
    /// provider TCP layer (or an egress-IP ban) silently retries up to `MAX_CONNECT_RETRIES` times
    /// per request; without this, the extra latency looks like a slow provider, not a connect
    /// problem. Pairs with a `warn!` on the same path so the dashboard spike has a log to grep.
    pub connect_retries_total: IntCounterVec,
    /// Model-routed requests whose routing header and request-body `model` named different models.
    ///
    /// Harmless to the request — the body's `model` is overwritten with the serving candidate's id
    /// regardless — but it means the client believes it asked for something it did not get. A
    /// counter rather than a log line because a client that always disagrees would otherwise emit
    /// one warn per request forever; a non-zero rate here is a client bug to go and find.
    pub model_header_body_mismatch_total: IntCounter,
    /// Requests that hit a retryable upstream status (a 5xx with a candidate left, a 429 with a key
    /// left) and could **not** retry because the request body was not provably replayable.
    ///
    /// Managed catalog walks do not land here for size: a body past pingora's 64 KiB replay
    /// buffer is read in full and re-run as a subrequest that can fail over (`FullBody` in `proxy`).
    /// What remains: `/{provider}/…` requests past the buffer, and small bodies that had not
    /// finished arriving when the upstream answered, so replayability was not yet knowable.
    pub failover_unreplayable_total: IntCounter,
    /// Model-routed requests that gave up on a candidate and moved to the next one.
    ///
    /// Deliberately *not* folded into `connect_retries_total`: that counter means "we retried the
    /// same provider" and existing alerts read it that way. This one means "we abandoned a provider
    /// and something else served the request" — a success story with a hidden cost, and the number
    /// that answers "is failover actually firing, and how often". The per-provider
    /// `connect_retries_total` still fires alongside it, labelled with the candidate we left.
    pub candidate_failovers_total: IntCounter,
    /// Managed requests that retried the same provider with the next unused pool key after a 429 or 401.
    ///
    /// Deliberately *not* folded into `candidate_failovers_total`: that counter means "we abandoned
    /// a vendor". This one means "the credential was throttled and another key on the same provider
    /// served" — a 429 is not a vendor outage.
    pub key_walks_total: IntCounter,
    /// Managed responses where a pool key drew a 401, a 403 whose body names the key (revoked,
    /// invalid), or an out-of-credit answer. Each one cools that key off for later requests;
    /// a 401 also walks to the next key when there is one (also counted on `key_walks_total`). Any
    /// rate here means a pool key needs replacing or its account funding; `reason` says which
    /// ([`KeyCooled`]). Bump it with [`Self::key_cooled`].
    pub key_auth_failures_total: IntCounterVec,
    /// The `key_auth_failures_total` children, resolved once at boot, indexed as
    /// [`KeyCooled::ALL`]. Pre-resolved so every reason is exported at 0 from boot, too.
    key_cooled: [IntCounter; 3],
    /// Managed default walks ordered by the caller's computed session pin (see `pin`). Against
    /// `ai_requests_total` it is the share of traffic whose walk the pin decided; the rest fixed
    /// their own walk with `x-beyond-order` / `split`, or are sub-resources or Responses walks.
    pub session_pinned_total: IntCounter,
    /// Managed requests re-run as a subrequest because finding `model` (or Responses session
    /// state) took the whole body past pingora's 64 KiB replay buffer. Typical for stock Python
    /// SDKs, which put `model` after `messages` / `input`.
    pub full_body_relays_total: IntCounter,
    /// Labeled by kind: input|output|cache_read|cache_write. Cache tokens are also in the `ai.usage`
    /// billing log, but that ships with lag — the Prometheus counter is the alerting surface for
    /// "cache hit rate fell off a cliff after a deploy" (cache write ≈ 3× input, cache read ≈ 0.1×,
    /// so a regression is a real cost event, not just a latency one).
    pub tokens_total: IntCounterVec,
    /// The four `tokens_total` children, resolved once at boot. The label set (`input`/`output`/
    /// `cache_read`/`cache_write`) is fixed and known at compile time, so we pay the
    /// `with_label_values` map lookup once here instead of four times per metered response.
    pub tokens_input: IntCounter,
    pub tokens_output: IntCounter,
    pub tokens_cache_read: IntCounter,
    pub tokens_cache_write: IntCounter,
    /// Labeled by provider: TTFT varies by an order of magnitude across providers (Groq/Cerebras
    /// <100ms vs. a large Anthropic/xAI model at seconds), so an unlabeled histogram can't tell you
    /// *which* provider's first-token time regressed.
    pub ttft_seconds: HistogramVec,
    /// Labeled by provider, same rationale as `ttft_seconds`: full-request duration is dominated by
    /// the model's generation time, which is per-provider.
    pub upstream_latency_seconds: HistogramVec,
    pub active_streams: IntGauge,
    /// Total in-flight requests (streaming + non-streaming), incremented once a request is admitted
    /// in `request_filter` and decremented in `logging`. `active_streams` only covers SSE; under a
    /// burst or a stalled upstream this is what distinguishes "high rps, fast upstreams" from
    /// "connections piling up" — the difference between a perf blip and a connection-exhaustion
    /// incident.
    pub requests_in_flight: IntGauge,
    /// Current deny-set cardinality (denied tenants). The set is `O(denied)` and fed from NATS; a
    /// fraud event or a control-plane bug that mass-denies tenants would otherwise grow it invisibly
    /// until it shows up as memory pressure. Updated on every seed and every applied delta.
    pub deny_set_size: IntGauge,
    /// NATS connectivity for the deny-set watcher (1 = connected, 0 = disconnected). The gateway is
    /// fail-open — it serves on the last-known set when NATS is down — so staleness is otherwise
    /// silent; this is the metric to alert "deny-set has been stale for >N minutes" on.
    pub nats_connected: IntGauge,
    /// Current capture-set cardinality (tenants with payload logging on). Sparse and normally a
    /// handful; a number that climbs and never falls means time-boxed capture entries are being
    /// written without a TTL, which quietly turns a debugging tool into a permanent cost.
    pub capture_set_size: IntGauge,
    /// NATS connectivity for the **capture-set** watcher, separate from `nats_connected`. Two
    /// watchers with independent connections and reconnect loops need independent gauges — one
    /// shared gauge would read "whichever reconnected last", which is precisely wrong during the
    /// partial outage you'd be consulting it for.
    pub capture_nats_connected: IntGauge,
    /// Requests whose payloads were captured. The denominator for "is capture on, and how much of
    /// the tenant's traffic is it actually seeing" after sampling is applied.
    pub captures_total: IntCounter,
    /// Payload bytes handed to the capture sink (request + response). This is the cost signal — it
    /// predicts the log-pipeline and storage bill before the invoice does.
    pub capture_bytes_total: IntCounter,
    /// Captures dropped because the sink queue was full (in lines or in bytes), the
    /// destination refused the write, or shutdown had begun. **The important one.** Capture is
    /// deliberately lossy so a stalled log sink can never backpressure the proxy, which means a
    /// missing payload is ambiguous — was capture off for that request, or did we lose it? Without
    /// this counter that question is unanswerable during the incident capture exists to serve.
    pub capture_dropped_total: IntCounter,
    /// `x-beyond-*` headers that were present but unusable (malformed JSON, oversize, unrecognized
    /// value). These are dropped rather than rejected, so a client whose tags silently never show up
    /// has no other signal to debug against.
    pub control_header_errors_total: IntCounter,
    /// `x-beyond-order` / `only` / `split` named a provider that exists nowhere (a typo).
    pub control_unknown_provider_total: IntCounter,
    /// Managed `2xx` responses that carried no parseable usage block. Such a response still emits a
    /// zero-token `ai.usage` row, which is indistinguishable downstream from a (non-existent)
    /// legitimate zero-token generation — so a provider changing its usage wire shape would silently
    /// zero out billing. This counter (paired with a `warn!`) is the alerting surface for that.
    pub usage_parse_errors_total: IntCounter,
    /// Managed requests whose usage never arrived — a stream or non-stream body cut short, a cancel
    /// before the response head — and whose `ai.usage` row carries estimated tokens
    /// (`usage_estimated=true`) instead of reported ones.
    pub usage_estimated_total: IntCounter,
    /// Cancelled managed streams the gateway is still reading from the upstream after the client
    /// left, so the row gets the vendor's final usage (see `crate::drain`).
    pub usage_drains_in_flight: IntGauge,
    /// Drains by how they ended ([`DrainEnd`]). Bump it with [`Self::drain_ended`].
    pub usage_drains_total: IntCounterVec,
    /// The `usage_drains_total` children, resolved once at boot, indexed as [`DrainEnd::ALL`].
    drain_ends: [IntCounter; 3],
    /// `ai.usage` rows the pricer could not price (`price_status=unpriced`; the reason is
    /// `price_reason` on the row). Each is a request we served and cannot bill until a human
    /// prices it: alert on any.
    pub usage_unpriced_total: IntCounter,
    /// `ai.usage` billing rows whose stdout write failed (a closed or broken pipe). The row is lost
    /// to the log pipeline, so this counter, and the line on stderr, are the only record of it.
    pub usage_write_errors_total: IntCounter,
    /// Diagnostic log lines (every target but `ai.usage` and `ai.payload`) dropped because the log
    /// sink's queue was full or the destination refused the write. Diagnostics are written
    /// off the worker threads, lossy, so a stalled stdout costs log lines rather than parking the
    /// workers that serve traffic; a non-zero rate means the log pipeline is not keeping up.
    pub log_dropped_total: IntCounter,
    /// Current allowance-set cardinality (exhausted tenants + keys). Sparse; a climb that never
    /// falls means the control plane is writing exhaust bits without deleting them on restore.
    pub allowance_set_size: IntGauge,
    /// 1 once the allowance watcher has stored a scan or snapshot (empty is remaining-ok). 0 at
    /// boot: managed traffic 402s fail-closed until this flips.
    pub allowance_ready: IntGauge,
    /// NATS connectivity for the **allowance-set** watcher, separate from deny/capture.
    pub allowance_nats_connected: IntGauge,
    /// Live signing keys held (`signing_key.{kid}` entries; at most `MAX_SIGNING_KEYS`). A value
    /// stuck at the cap means retired kids are not being deleted.
    pub signing_keys_live: IntGauge,
    /// 1 once the live signing keys have been read (scan, snapshot or first delta; an empty read
    /// counts). 0 at boot: a token under a live-only kid is refused until this flips; `/readyz`
    /// gates on it. Never returns to 0.
    pub signing_keys_ready: IntGauge,
    /// NATS connectivity for the **signing-key** watcher, separate from the other sets.
    pub signing_keys_nats_connected: IntGauge,
    /// 1 while a set's on-disk snapshot is being kept current, 0 from the first failed write,
    /// compaction or rebuild until a rebuild lands again (label `set`). The file is the restart
    /// state, so a 0 that lasts means the next restart resumes from a stale cursor, and once NATS
    /// retention passes it, rescans. Alert on `== 0` for more than a few minutes.
    pub snapshot_writer_healthy: IntGaugeVec,
    /// Bytes of raw deltas a down snapshot writer is holding for replay (label `set`); 0 while
    /// healthy. Bounded by the backlog cap, past which the heal is a NATS rescan.
    pub snapshot_backlog_bytes: IntGaugeVec,
    /// Snapshot appends, checkpoints and compactions that failed (label `set`). Each one flips the
    /// writer unhealthy and starts the rebuild retries counted by `snapshot_rebuilds_total`.
    pub snapshot_write_failures_total: IntCounterVec,
    /// Snapshot rebuild attempts (labels `set`, `result` = ok | failed). A `failed` rate that stays
    /// flat at the backoff cap is a disk that is still bad.
    pub snapshot_rebuilds_total: IntCounterVec,
    /// Exact-match cache hits that replayed a stored 2xx and never reached a provider.
    pub cache_hits_total: IntCounter,
    /// Constant `1` with `kind="process"`: the exact-match cache is this pod's table, not a fleet
    /// store. A miss here still goes upstream even if another replica would have hit. Do not read
    /// this as "shared cache is healthy" — there is no shared cache on the miss path.
    pub cache_scope: IntGauge,
}

/// TTFT buckets (seconds). Tuned for LLM latency: sub-second prompts up through the multi-second
/// first-token times of large models. The default prometheus buckets top out at 10s, but TTFT for a
/// busy model can exceed that, so the tail goes to 30s.
const TTFT_BUCKETS: &[f64] = &[0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0];

/// Full-request duration buckets (seconds). A streaming completion runs far longer than the
/// default 10s ceiling (`read_timeout_secs` defaults to 600), so the tail reaches 300s — without
/// these, every long stream lands in `+Inf` and the p99/p999 tail is unrecoverable.
const LATENCY_BUCKETS: &[f64] = &[
    0.1, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 120.0, 300.0, 600.0,
];

impl Metrics {
    /// Build and register every metric on the default registry. Fallible: registering a name that
    /// already exists (a second `Metrics::new()` against the process-wide default registry) returns
    /// `AlreadyRegisteredError` rather than panicking, so a double-init surfaces as an error the
    /// caller can report instead of crashing the process.
    pub fn new() -> prometheus::Result<Arc<Self>> {
        let r = default_registry();

        let requests_total =
            IntCounter::with_opts(Opts::new("ai_requests_total", "Total requests handled"))?;
        let candidate_failovers_total = IntCounter::with_opts(Opts::new(
            "ai_candidate_failovers_total",
            "Model-routed requests that moved to the next candidate provider",
        ))?;
        let key_walks_total = IntCounter::with_opts(Opts::new(
            "ai_key_walks_total",
            "Managed requests that retried the same provider with the next unused pool key after a 429 or 401",
        ))?;
        let key_auth_failures_total = IntCounterVec::new(
            Opts::new(
                "ai_key_auth_failures_total",
                "Managed responses that cooled a pool key off for later requests, by reason: revoked (a 401), key_named_403 (a 403 naming the key), unfunded (an out-of-credit answer)",
            ),
            &["reason"],
        )?;
        let key_cooled =
            KeyCooled::ALL.map(|r| key_auth_failures_total.with_label_values(&[r.label()]));
        let full_body_relays_total = IntCounter::with_opts(Opts::new(
            "ai_full_body_relays_total",
            "Managed requests re-run as a subrequest carrying a body read past the 64 KiB replay buffer",
        ))?;
        let session_pinned_total = IntCounter::with_opts(Opts::new(
            "ai_session_pinned_total",
            "Catalog walks whose primary provider came from a session pin",
        ))?;
        let model_header_body_mismatch_total = IntCounter::with_opts(Opts::new(
            "ai_model_header_body_mismatch_total",
            "Model-routed requests whose routing header and body `model` disagreed",
        ))?;
        let failover_unreplayable_total = IntCounter::with_opts(Opts::new(
            "ai_failover_unreplayable_total",
            "5xx/429 retries declined because the body was not provably replayable (/{provider} or still uploading)",
        ))?;
        let rejections_total = IntCounterVec::new(
            Opts::new("ai_rejections_total", "Requests rejected before upstream"),
            &["reason"],
        )?;
        // Resolve all eight children up front. Also means every reason is present in a scrape from
        // process start, so a dashboard shows an explicit 0 rather than a missing series.
        let rejections = Rejection::ALL.map(|r| rejections_total.with_label_values(&[r.label()]));
        let upstream_responses_total = IntCounterVec::new(
            Opts::new(
                "ai_upstream_responses_total",
                "Upstream responses by provider and status class",
            ),
            &["provider", "status"],
        )?;
        let connect_retries_total = IntCounterVec::new(
            Opts::new(
                "ai_connect_retries_total",
                "Upstream connect retries by provider",
            ),
            &["provider"],
        )?;
        let tokens_total =
            IntCounterVec::new(Opts::new("ai_tokens_total", "Tokens metered"), &["kind"])?;
        // Resolve the fixed-label children once. Created against the (about-to-be-registered) vec, so
        // they export normally; the hot path then bumps a direct handle, no per-call label lookup.
        let tokens_input = tokens_total.with_label_values(&["input"]);
        let tokens_output = tokens_total.with_label_values(&["output"]);
        let tokens_cache_read = tokens_total.with_label_values(&["cache_read"]);
        let tokens_cache_write = tokens_total.with_label_values(&["cache_write"]);
        let ttft_seconds = HistogramVec::new(
            HistogramOpts::new("ai_ttft_seconds", "Time to first byte from upstream")
                .buckets(TTFT_BUCKETS.to_vec()),
            &["provider"],
        )?;
        let upstream_latency_seconds = HistogramVec::new(
            HistogramOpts::new(
                "ai_upstream_latency_seconds",
                "Full upstream request duration",
            )
            .buckets(LATENCY_BUCKETS.to_vec()),
            &["provider"],
        )?;
        let active_streams = IntGauge::with_opts(Opts::new(
            "ai_active_streams",
            "In-flight streaming responses",
        ))?;
        let requests_in_flight = IntGauge::with_opts(Opts::new(
            "ai_requests_in_flight",
            "In-flight requests (streaming + non-streaming)",
        ))?;
        let deny_set_size =
            IntGauge::with_opts(Opts::new("ai_deny_set_size", "Currently denied tenants"))?;
        let nats_connected = IntGauge::with_opts(Opts::new(
            "ai_nats_connected",
            "Deny-set watcher NATS connectivity (1=connected, 0=disconnected)",
        ))?;
        let snapshot_writer_healthy = IntGaugeVec::new(
            Opts::new(
                "ai_snapshot_writer_healthy",
                "1 while the set's on-disk snapshot is current, 0 after a failed write until a rebuild lands",
            ),
            &["set"],
        )?;
        let snapshot_backlog_bytes = IntGaugeVec::new(
            Opts::new(
                "ai_snapshot_backlog_bytes",
                "Bytes of deltas held for replay while the set's snapshot writer is down",
            ),
            &["set"],
        )?;
        let snapshot_write_failures_total = IntCounterVec::new(
            Opts::new(
                "ai_snapshot_write_failures_total",
                "Failed snapshot appends, checkpoints and compactions, by set",
            ),
            &["set"],
        )?;
        let snapshot_rebuilds_total = IntCounterVec::new(
            Opts::new(
                "ai_snapshot_rebuilds_total",
                "Snapshot rebuild attempts by set and result (ok|failed)",
            ),
            &["set", "result"],
        )?;
        let capture_set_size = IntGauge::with_opts(Opts::new(
            "ai_capture_set_size",
            "Tenants with payload capture enabled",
        ))?;
        let capture_nats_connected = IntGauge::with_opts(Opts::new(
            "ai_capture_nats_connected",
            "Capture-set watcher NATS connectivity (1=connected, 0=disconnected)",
        ))?;
        let allowance_set_size = IntGauge::with_opts(Opts::new(
            "ai_allowance_set_size",
            "Currently exhausted tenants and keys (allowance-set cardinality)",
        ))?;
        let allowance_ready = IntGauge::with_opts(Opts::new(
            "ai_allowance_ready",
            "1 after a successful allowance scan or snapshot (empty = remaining-ok); 0 = fail-closed",
        ))?;
        let allowance_nats_connected = IntGauge::with_opts(Opts::new(
            "ai_allowance_nats_connected",
            "Allowance-set watcher NATS connectivity (1=connected, 0=disconnected)",
        ))?;
        let signing_keys_live = IntGauge::with_opts(Opts::new(
            "ai_signing_keys_live",
            "Signing public keys held from the control plane (KV signing_key.{kid})",
        ))?;
        let signing_keys_ready = IntGauge::with_opts(Opts::new(
            "ai_signing_keys_ready",
            "1 once the live signing keys have been read (empty = none published); 0 = live-kid tokens refused",
        ))?;
        let signing_keys_nats_connected = IntGauge::with_opts(Opts::new(
            "ai_signing_keys_nats_connected",
            "Signing-key watcher NATS connectivity (1=connected, 0=disconnected)",
        ))?;
        let captures_total = IntCounter::with_opts(Opts::new(
            "ai_captures_total",
            "Requests whose payloads were captured",
        ))?;
        let capture_bytes_total = IntCounter::with_opts(Opts::new(
            "ai_capture_bytes_total",
            "Payload bytes handed to the capture sink (request + response)",
        ))?;
        let capture_dropped_total = IntCounter::with_opts(Opts::new(
            "ai_capture_dropped_total",
            "Captures dropped: the sink queue was full (lines or bytes), or the write failed",
        ))?;
        let control_header_errors_total = IntCounter::with_opts(Opts::new(
            "ai_control_header_errors_total",
            "x-beyond-* headers present but unusable (dropped, request still served)",
        ))?;
        let control_unknown_provider_total = IntCounter::with_opts(Opts::new(
            "ai_control_unknown_provider_total",
            "x-beyond-order/only/split naming no catalog provider (dropped; request still served)",
        ))?;
        let usage_parse_errors_total = IntCounter::with_opts(Opts::new(
            "ai_usage_parse_errors_total",
            "Managed 2xx responses with no parseable usage (emitted as a zero-token billing row)",
        ))?;
        let usage_estimated_total = IntCounter::with_opts(Opts::new(
            "ai_usage_estimated_total",
            "Managed requests billed estimated tokens: a stream or body cut short, or a cancel before the response head",
        ))?;
        let usage_drains_in_flight = IntGauge::with_opts(Opts::new(
            "ai_usage_drains_in_flight",
            "Cancelled managed streams still being read from the upstream for their final usage",
        ))?;
        let usage_drains_total = IntCounterVec::new(
            Opts::new(
                "ai_usage_drains_total",
                "Cancelled managed streams read on after the client left, by result: settled (the vendor's final usage), deadline or error (estimated)",
            ),
            &["result"],
        )?;
        let drain_ends = DrainEnd::ALL.map(|r| usage_drains_total.with_label_values(&[r.label()]));
        let usage_unpriced_total = IntCounter::with_opts(Opts::new(
            "ai_usage_unpriced_total",
            "ai.usage rows the pricer refused (price_status=unpriced; reason on the row)",
        ))?;
        let usage_write_errors_total = IntCounter::with_opts(Opts::new(
            "ai_usage_write_errors_total",
            "ai.usage billing rows whose stdout write failed (the row is lost)",
        ))?;
        let log_dropped_total = IntCounter::with_opts(Opts::new(
            "ai_log_dropped_total",
            "Diagnostic log lines dropped: the log sink queue was full, or the write failed",
        ))?;
        let cache_hits_total = IntCounter::with_opts(Opts::new(
            "ai_cache_hits_total",
            "Exact-match cache hits that replayed a stored 2xx and skipped the provider",
        ))?;
        let cache_scope = IntGaugeVec::new(
            Opts::new(
                "ai_cache_scope",
                "Exact-match cache scope. kind=process means this pod's table only; hits skip upstream here, misses do not consult another replica or Redis",
            ),
            &["kind"],
        )?;
        let cache_scope_process = cache_scope.with_label_values(&["process"]);
        cache_scope_process.set(1);

        r.register(Box::new(requests_total.clone()))?;
        r.register(Box::new(candidate_failovers_total.clone()))?;
        r.register(Box::new(key_walks_total.clone()))?;
        r.register(Box::new(key_auth_failures_total.clone()))?;
        r.register(Box::new(session_pinned_total.clone()))?;
        r.register(Box::new(full_body_relays_total.clone()))?;
        r.register(Box::new(model_header_body_mismatch_total.clone()))?;
        r.register(Box::new(failover_unreplayable_total.clone()))?;
        r.register(Box::new(rejections_total.clone()))?;
        r.register(Box::new(upstream_responses_total.clone()))?;
        r.register(Box::new(connect_retries_total.clone()))?;
        r.register(Box::new(tokens_total.clone()))?;
        r.register(Box::new(ttft_seconds.clone()))?;
        r.register(Box::new(upstream_latency_seconds.clone()))?;
        r.register(Box::new(active_streams.clone()))?;
        r.register(Box::new(requests_in_flight.clone()))?;
        r.register(Box::new(deny_set_size.clone()))?;
        r.register(Box::new(nats_connected.clone()))?;
        r.register(Box::new(capture_set_size.clone()))?;
        r.register(Box::new(capture_nats_connected.clone()))?;
        r.register(Box::new(allowance_set_size.clone()))?;
        r.register(Box::new(allowance_ready.clone()))?;
        r.register(Box::new(allowance_nats_connected.clone()))?;
        r.register(Box::new(signing_keys_live.clone()))?;
        r.register(Box::new(signing_keys_ready.clone()))?;
        r.register(Box::new(signing_keys_nats_connected.clone()))?;
        r.register(Box::new(snapshot_writer_healthy.clone()))?;
        r.register(Box::new(snapshot_backlog_bytes.clone()))?;
        r.register(Box::new(snapshot_write_failures_total.clone()))?;
        r.register(Box::new(snapshot_rebuilds_total.clone()))?;
        r.register(Box::new(captures_total.clone()))?;
        r.register(Box::new(capture_bytes_total.clone()))?;
        r.register(Box::new(capture_dropped_total.clone()))?;
        r.register(Box::new(control_header_errors_total.clone()))?;
        r.register(Box::new(control_unknown_provider_total.clone()))?;
        r.register(Box::new(usage_parse_errors_total.clone()))?;
        r.register(Box::new(usage_estimated_total.clone()))?;
        r.register(Box::new(usage_drains_in_flight.clone()))?;
        r.register(Box::new(usage_drains_total.clone()))?;
        r.register(Box::new(usage_unpriced_total.clone()))?;
        r.register(Box::new(usage_write_errors_total.clone()))?;
        r.register(Box::new(log_dropped_total.clone()))?;
        r.register(Box::new(cache_hits_total.clone()))?;
        r.register(Box::new(cache_scope.clone()))?;

        Ok(Arc::new(Self {
            requests_total,
            candidate_failovers_total,
            key_walks_total,
            key_auth_failures_total,
            key_cooled,
            session_pinned_total,
            full_body_relays_total,
            model_header_body_mismatch_total,
            failover_unreplayable_total,
            rejections_total,
            rejections,
            upstream_responses_total,
            connect_retries_total,
            tokens_total,
            tokens_input,
            tokens_output,
            tokens_cache_read,
            tokens_cache_write,
            ttft_seconds,
            upstream_latency_seconds,
            active_streams,
            requests_in_flight,
            deny_set_size,
            nats_connected,
            capture_set_size,
            capture_nats_connected,
            allowance_set_size,
            allowance_ready,
            allowance_nats_connected,
            signing_keys_live,
            signing_keys_ready,
            signing_keys_nats_connected,
            snapshot_writer_healthy,
            snapshot_backlog_bytes,
            snapshot_write_failures_total,
            snapshot_rebuilds_total,
            captures_total,
            capture_bytes_total,
            capture_dropped_total,
            control_header_errors_total,
            control_unknown_provider_total,
            usage_parse_errors_total,
            usage_estimated_total,
            usage_drains_in_flight,
            usage_drains_total,
            drain_ends,
            usage_unpriced_total,
            usage_write_errors_total,
            log_dropped_total,
            cache_hits_total,
            cache_scope: cache_scope_process,
        }))
    }

    /// The pre-resolved `ai_rejections_total` child for `reason` — a direct `fetch_add`, with no
    /// label hash, no registry lock, and no `Arc` churn on a path that runs at full request rate
    /// under a flood.
    #[inline]
    pub fn rejection(&self, reason: Rejection) -> &IntCounter {
        &self.rejections[reason.as_index()]
    }

    /// Count a pool key cooled off for `reason` on `ai_key_auth_failures_total`.
    #[inline]
    pub fn key_cooled(&self, reason: KeyCooled) {
        let i = match reason {
            KeyCooled::Revoked => 0,
            KeyCooled::Unfunded => 1,
            KeyCooled::KeyNamed403 => 2,
        };
        self.key_cooled[i].inc();
    }

    /// Count a drain that ended with `end` on `ai_usage_drains_total`.
    #[inline]
    pub fn drain_ended(&self, end: DrainEnd) {
        let i = match end {
            DrainEnd::Settled => 0,
            DrainEnd::Deadline => 1,
            DrainEnd::Error => 2,
        };
        self.drain_ends[i].inc();
    }

    /// Add a metered response's token counts, skipping the ones that are zero.
    ///
    /// `prometheus`'s `IntCounter::inc_by` is an unguarded `fetch_add`, so adding zero still takes
    /// the counter's cache line in Exclusive and invalidates it on every other worker — measured at
    /// 150 ns under 16-thread contention, indistinguishable from adding a real value. Zeros are not
    /// the exception here: `cache_write_tokens` is hardcoded to 0 for *both* OpenAI shapes
    /// (`usage.rs`'s two `From<…> for Usage` impls), so at least one of the four was always a
    /// wasted contended RMW on every OpenAI-dialect request, and on the unparseable-usage path
    /// (`unwrap_or_default`) all four were.
    ///
    /// Guarding here rather than at the call site keeps the "the hot path bumps a direct handle"
    /// invariant documented above in one place.
    #[inline]
    pub fn record_tokens(&self, usage: &crate::usage::Usage) {
        // Counters are monotonic, so skipping a zero is not merely equivalent — Prometheus cannot
        // distinguish "unchanged" from "incremented by zero" in the first place.
        if usage.input_tokens != 0 {
            self.tokens_input.inc_by(usage.input_tokens);
        }
        if usage.output_tokens != 0 {
            self.tokens_output.inc_by(usage.output_tokens);
        }
        if usage.cache_read_tokens != 0 {
            self.tokens_cache_read.inc_by(usage.cache_read_tokens);
        }
        if usage.cache_write_tokens != 0 {
            self.tokens_cache_write.inc_by(usage.cache_write_tokens);
        }
    }
}

/// Per-provider metric handles, resolved once at boot and held on the [`Provider`](crate::route::Provider).
///
/// Every per-provider metric (`ttft_seconds`, `upstream_latency_seconds`, `upstream_responses_total`,
/// `connect_retries_total`) is keyed on the provider name — a label known at boot from the provider
/// registry. Resolving the child handles here lets the response path bump a direct counter/histogram
/// instead of doing a string-keyed `with_label_values` map lookup on every response.
pub struct ProviderMetrics {
    pub ttft_seconds: Histogram,
    pub upstream_latency_seconds: Histogram,
    pub connect_retries_total: IntCounter,
    /// Responses by status class, indexed `[1xx, 2xx, 3xx, 4xx, 5xx]` (see [`Self::record_response`]).
    responses: [IntCounter; 5],
}

impl ProviderMetrics {
    /// Resolve the child handles for `provider` from the shared label vecs. Called once per provider
    /// at boot (see `state::build_providers`).
    pub fn resolve(m: &Metrics, provider: &str) -> Self {
        ProviderMetrics {
            ttft_seconds: m.ttft_seconds.with_label_values(&[provider]),
            upstream_latency_seconds: m.upstream_latency_seconds.with_label_values(&[provider]),
            connect_retries_total: m.connect_retries_total.with_label_values(&[provider]),
            responses: [
                m.upstream_responses_total
                    .with_label_values(&[provider, "1xx"]),
                m.upstream_responses_total
                    .with_label_values(&[provider, "2xx"]),
                m.upstream_responses_total
                    .with_label_values(&[provider, "3xx"]),
                m.upstream_responses_total
                    .with_label_values(&[provider, "4xx"]),
                m.upstream_responses_total
                    .with_label_values(&[provider, "5xx"]),
            ],
        }
    }

    /// Count one upstream response, bucketed by status class (`1xx`/`2xx`/`3xx`/`4xx`/`5xx`).
    /// A `1xx` (e.g. `100 Continue`, `101 Switching Protocols`) gets its own bucket rather than
    /// falling through to `5xx` — providers don't normally emit it, but a misbucketed informational
    /// status would otherwise read as a phantom upstream-error spike on the dashboard.
    pub fn record_response(&self, status: u16) {
        let idx = match status {
            100..=199 => 0,
            200..=299 => 1,
            300..=399 => 2,
            400..=499 => 3,
            _ => 4,
        };
        self.responses[idx].inc();
    }

    /// Standalone, **unregistered** handles for tests that build a `Provider` without a live registry.
    #[cfg(test)]
    pub fn disconnected() -> Self {
        let counter = || IntCounter::new("t", "t").expect("valid counter opts");
        let hist =
            || Histogram::with_opts(HistogramOpts::new("t", "t")).expect("valid histogram opts");
        ProviderMetrics {
            ttft_seconds: hist(),
            upstream_latency_seconds: hist(),
            connect_retries_total: counter(),
            responses: [counter(), counter(), counter(), counter(), counter()],
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn record_response_buckets_by_status_class() {
        // Lock the index mapping: a 1xx must land in its own bucket, never the 5xx fallback (which
        // would read as a phantom upstream-error spike on the provider dashboard).
        let pm = ProviderMetrics::disconnected();
        pm.record_response(100); // 1xx
        pm.record_response(204); // 2xx
        pm.record_response(301); // 3xx
        pm.record_response(404); // 4xx
        pm.record_response(503); // 5xx
        for (idx, status) in [100u16, 204, 301, 404, 503].iter().enumerate() {
            assert_eq!(
                pm.responses[idx].get(),
                1,
                "status {status} landed in the wrong class bucket"
            );
        }
    }

    #[test]
    fn every_rejection_is_counted_in_its_own_index_of_all() {
        // `Metrics::rejection` reads the counter at `as_index`, and the array is built from `ALL`,
        // so a misordered entry would route one reason's count into another's series.
        for (i, r) in Rejection::ALL.iter().enumerate() {
            assert_eq!(r.as_index(), i, "{r:?} is at {i} in ALL");
        }
    }
}
