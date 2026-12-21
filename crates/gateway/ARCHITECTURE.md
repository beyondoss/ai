# Beyond AI Gateway — Architecture

Takes HTTP requests carrying an OpenAI- or Anthropic-dialect payload, authenticates the caller via
Ed25519 virtual key or BYO provider token, swaps in a pool key for managed traffic, relays the
request and response to the upstream provider (byte-for-byte when the inbound path and the catalog
row share an endpoint, including same-endpoint Responses; translated Chat Completions ↔ Messages ↔
Responses when they don't), and
emits a priced billing row (`ai.usage`) on completion. Usage taps the upstream body; the
client sees the inbound dialect.

**Self-contained:** no `path` deps into the `beyond` repo. Depends only on crates.io + the
published `beyond-slipstream` — clones, CI-builds, and publishes anywhere.

---

## Concepts & Terminology

| Term                                       | What It Controls / Gates                                                                                                                                                                                                                                                                                                                                                                                                                                                                 | NOT                                                                                                                                          |
| ------------------------------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------- |
| **Managed key** (`bai_v1.…` / `bai_v2.…`)  | Ed25519-verified identity; enables key swap, deny-set check, allowance check, and `ai.usage` billing. Reaches only `POST` generation calls: catalog paths take `POST` only (plus `GET`/`HEAD /v1/models`), and `/{provider}/…` only a generation endpoint (see Managed endpoint allowlist)                                                                                                                                                                                               | A session token or capability grant — just tenant attribution                                                                                |
| **BYO key** (anything else)                | Forwarded as-is to the provider; no swap, no billing, no deny-set                                                                                                                                                                                                                                                                                                                                                                                                                        | A lesser tier — same proxy, minus attribution and billing                                                                                    |
| **Pool key**                               | Real provider API key(s) held by the gateway; swapped in for managed traffic. A 429 walks the next unused key on the _same_ provider                                                                                                                                                                                                                                                                                                                                                     | Per-tenant — keys are per provider, shared by all managed callers                                                                            |
| **Tenant**                                 | The billing entity from the virtual key payload (`tenant_id: u64`)                                                                                                                                                                                                                                                                                                                                                                                                                       | An org, user, or namespace — an opaque integer the gateway doesn't interpret                                                                 |
| **Dialect**                                | The wire (OpenAI vs Anthropic) a request is answered on, driving usage parsing: the forwarded path's on `/{provider}/…`, the serving candidate's path's on a catalog walk; for a bare-path BYO request it's derived from the path to pick the default provider                                                                                                                                                                                                                           | The provider — one provider can serve both wires (OpenRouter `/api/v1/messages`)                                                             |
| **Provider**                               | The request's **first path segment** (`/{provider}/…`); a named row in the routing table: authority, dialect, auth scheme                                                                                                                                                                                                                                                                                                                                                                | A vendor relationship — just connection facts and auth wiring                                                                                |
| **Model route** (`/auto/…`, managed `/v1`) | Catalog row named by `x-beyond-model` if present, else the body's root `model`; provider, upstream path, and model id come from that row and the body's `model` is rewritten per attempt. Catalog miss → 404. Same-endpoint walks are a byte relay; Chat Completions ↔ Messages ↔ Responses is translated when the inbound path _or this candidate's path_ names a different one of those three. Inbound Responses with session state walks the GPT row's `/v1/responses` arm (or 400s). | Gemini. Not a per-key grant.                                                                                                                 |
| **Candidate**                              | One `(provider, upstream model id, path)` a catalog row will accept. Default walk is the caller's computed session pin; `x-beyond-order` / `split` fix it, `only` filters. Cannot add a provider the row does not list.                                                                                                                                                                                                                                                                  | A parallel pool — still a sequence, entered on failure. Not a cost sort.                                                                     |
| **Deny-set**                               | Sparse maps of denied `tenant_id`s and `key_id`s → reason; gates managed traffic; default-allow; tenant deny kills every key                                                                                                                                                                                                                                                                                                                                                             | An allowlist or ACL — misses are allowed, not blocked                                                                                        |
| **Allowance-set**                          | Sparse maps of exhausted `tenant_id`s and `key_id`s; remaining-ok vs exhausted; 402 **before** `upstream_peer`. Fail-closed (a retryable 503) until the watcher stores a scan/snapshot (empty = remaining-ok). v1 tokens: tenant grain only. Not a price table — the control plane writes the bit.                                                                                                                                                                                       | A price table, remaining-token counter the gateway decrements, or Redis on the miss path                                                     |
| **Tail tap**                               | Bounded 64KB window kept from the end of the response for usage extraction                                                                                                                                                                                                                                                                                                                                                                                                               | A buffer or copy — the response is relayed unbuffered; only the tail is kept                                                                 |
| **Capture-set**                            | Sparse map of `tenant_id`s with payload logging on; default-**off**; watched under its own prefix by its own watcher                                                                                                                                                                                                                                                                                                                                                                     | Retention policy — the gateway emits and forgets; the store owns TTL/erasure                                                                 |
| **Capture tap**                            | Bounded **head**-keeping copy of each body, taken pre-rewrite; relayed bytes are untouched                                                                                                                                                                                                                                                                                                                                                                                               | A buffer — nothing is withheld, so it costs memcpy, never latency                                                                            |
| **Response cache**                         | **Per-pod** exact-match store: identical managed catalog-walk request (pre-rewrite body + inbound path + `tenant_id` + effective candidate order) replays a stored 2xx on **this process**. Off unless `cache_ttl_secs > 0`. Miss is an unbuffered relay; fill is a tap. Replicas do not share entries.                                                                                                                                                                                  | Redis, semantic cache, a pool-key key, or a fleet-wide cache — none of those                                                                 |
| **Cut-short estimate**                     | A managed request the provider took but whose usage never arrived — a 2xx stream ended early, a non-stream body cut off or answered without usage (D195), a cancel before the response head — is billed an **estimate** flagged `usage_estimated`: input from the prompt text's pre-tokens, a lower bound (Anthropic keeps `message_start`'s exact count), output from the relayed delta events and text. Errs low.                                                                      | A reported count, or a way to see hidden reasoning — both estimates are blind to thinking the stream never shows                             |
| **Tenant slot**                            | One of `tenant_max_in_flight` concurrent requests a tenant may hold **on this process**; over it → 429 before the breaker and upstream. The bound on overspend while the allowance-set lags. Off by default.                                                                                                                                                                                                                                                                             | A rate limit or a quota — short fast requests never hit it; N replicas admit N × the limit                                                   |
| **Control header** (`x-beyond-*`)          | Per-request caller input: `metadata` tags, `capture` on/off, `cache` on/off, catalog `order` / `only` / `split`. Managed only; stripped before the upstream                                                                                                                                                                                                                                                                                                                              | A way to 4xx a request — unusable values are dropped and counted; an `only` that leaves no keyed candidate is the same 503 as an unkeyed row |
| **Session pin**                            | The order of a managed default walk (`pin.rs`): the row's leading first-party hosts (Anthropic + Bedrock) by rendezvous hash of `(tenant_id, vpc_id, key_id)` and the row, then catalog order. Computed every turn from the caller alone, so every replica agrees. `session_pins = false` restores static catalog order.                                                                                                                                                                 | Latency ranking, a learned preference, or a cost sort — none of those; nothing a pod observes moves it                                       |
| **Snapshot**                               | On-disk deny-set cache (entries + NATS cursor) for edge/tunnel deployments. Allowance uses `{snapshot_path}.allowance`.                                                                                                                                                                                                                                                                                                                                                                  | Persistent store — a pure cache; delete it and the gateway re-scans NATS                                                                     |
| **Virtual key** (`bai_v1` / `bai_v2`)      | Ed25519-signed token: v1 is `tenant_id`+`vpc_id` (16 B); v2 adds unique `key_id` (24 B). Same keyring.                                                                                                                                                                                                                                                                                                                                                                                   | A session or auth token — stateless, no server-side lookup                                                                                   |

---

## Data Flow

### Happy Path

```
Client (stock OpenAI/Anthropic SDK)
  │
  ▼  request_filter (proxy/hooks.rs → the phases in proxy/phases.rs)
  │  ├─ Route: first segment → provider row (authority, dialect, auth scheme)
  │  │    `/{provider}/…` is the escape hatch (no walk; a managed key: catalog models only, D267)
  │  │    …or `/auto` / managed `/v1` → x-beyond-model if present, else body's root `model`
  │  │      → catalog row → candidate list (default: the caller's computed session pin)
  │  │      x-beyond-order / split fix it; only filters; then the pin (same wire; no new providers)
  │  │      no/unknown model ──────────────────────────────────► 404 (names the miss)
  │  │      inbound path's endpoint ≠ row
  │  │        Chat Completions ↔ Messages ↔ Responses ─► translate
  │  │        Responses + session state ─► GPT `/v1/responses` arm (relay) or 400 naming the field
  │  │        other mismatch ────────────────────────► 400
  │  │      BYO on `/v1` ─ dialect-default passthrough (no catalog); the forwarded BYO key picks
  │  │        its provider (x-api-key / key shape), else the path; keys for two providers → 400
  │  │      no remaining candidate holds a pool key ──────────► 503
  │  ├─ Extract key: x-api-key / api-key / x-goog-api-key / Authorization Bearer / ?key= query param
  │  │    a managed (bai_v1/v2) value in ANY of them wins: every line of a repeated header,
  │  │    every `key` param (`k%65y` too), `Bearer` with any whitespace; empty = absent
  │  ├─ Rate guardrails (BEFORE verify — keeps forged-key floods at ns cost)
  │  │    per-credential count-min  ──────────────────────────────► 429
  │  │    global BYO aggregate (managed exempt)  ─────────────────► 429
  │  ├─ Content-Length abuse guard (declared > 100 MiB) ──────────► 413
  │  ├─ Identity branch:
  │  │    bai_v1/v2.…  → Ed25519 verify → deny-set (tenant OR key_id, O(1))
  │  │    │               │                    │
  │  │    │             401 (bad sig)     402 Spend / 403 Fraud
  │  │    │                                    │
  │  │    │           allowance-set (tenant OR key_id; fail-closed if unread)
  │  │    │             remaining-ok ───────────────────────────────────
  │  │    │             exhausted ──────────────────────────────────── 402
  │  │    │             unread ───────────────────────── 503 + Retry-After
  │  │    │           pool key required ───────────────────────── 503
  │  │    └─ BYO: pass through (no verify, no deny-set, no billing)
  │  ├─ BYO key on `/auto` (managed-only route) ──────────────────► 400
  │  ├─ GET/HEAD /v1/models, managed key (after verify) ► keyed catalog list
  │  │    (a BYO key falls through: relayed to its provider like any BYO `/v1` request)
  │  ├─ Managed endpoint allowlist (method + path) ──────────────► 404 / 405
  │  ├─ Catalog walk: read the body to find `model` (≤ 64 KiB in hand, larger re-run
  │  │    as a `FullBody` subrequest); past 100 MiB ──────────────► 413, before any upstream
  │  ├─ Managed only: parse x-beyond-* control headers (never 4xx; bad values counted)
  │  │    order / only / split, then the session pin unless order/split fixed it, *before* first_usable / breaker skip
  │  │    capture decision = header (wins both ways) else capture-set rule ∧ 1-in-N sample
  │  ├─ Exact-match cache (managed catalog walk, body already in hand, cache_ttl_secs > 0):
  │  │    key = pre-rewrite body + method + inbound path + tenant_id + catalog row
  │  │      + anthropic-version / anthropic-beta values + effective candidate order
  │  │    per-pod table (ai_cache_scope{kind="process"}); miss does not consult Redis
  │  │    x-beyond-cache: off / Cache-Control: no-store ────────── skip lookup and store
  │  │    hit: write stored 2xx (no upstream, no breaker, no key-walk)
  │  │    miss: unbuffered relay; fill is a tap, insert only on complete 2xx
  │  ├─ Tenant slot (managed, tenant_max_in_flight > 0): at ceiling ──► 429
  │  └─ Circuit breaker (per provider, all traffic): if OPEN ─────► 503
  │       (claims a half-open probe permit only on an actual attempt)
  │
  ▼  upstream_peer (proxy/hooks.rs)   — runs once per attempt, before any body byte
  │  Start a fresh `Attempt` (a retry replays bytes through the body filter)
  │  The retry the triggering hook declared: `SameLeg` stays on this provider, keeping its
  │    permit; `NextCandidate` resolves the outgoing candidate's permit as a failure
  │  Model-routed: walk candidates —
  │    skip any whose breaker is OPEN, allow() the one chosen, set forward_path to that
  │    candidate's own catalog path; DNS failure advances rather than ending the request
  │  TTL-cached DNS resolve (60s, every address, 5s lookup bound, serve-stale ≤10 min;
  │    single flight: a due refresh runs once in the background, callers keep the cached answer)
  │    → HttpPeer (TLS, H2 pref, timeouts); a refused connect tries the next address
  │  DNS fail ──────────────────────────────────────────────────── 502
  │  TCP connect fail (retry 2× same peer, or next candidate) ──── 502
  │
  ▼  upstream_request_filter (proxy/hooks.rs)
  │  Managed: remove every static-key header (authorization, x-api-key, api-key,
  │    x-goog-api-key; every repeat) UNCONDITIONALLY → inject the pool key in the
  │    provider's own scheme (never provider A's key on provider B); every `key` query
  │    param, under any spelling a provider decodes to `key`, is dropped from the
  │    forwarded path (other params kept)
  │  Managed: forward only allowlisted client headers (content-type, content-length,
  │    transfer-encoding, expect, accept, user-agent, anthropic-version, anthropic-beta
  │    filtered to known-safe tokens); everything else the client sent is dropped
  │  BYO: leave auth header unchanged (and every other client header)
  │  Managed: accept-encoding: identity (the gateway parses the body; gzip billed 0 tokens)
  │  Strip every x-beyond-* header, any name, every route, managed or BYO (ours)
  │  Set Host; path: verbatim for /{provider} (prefix stripped), or the candidate's
  │    own catalog path for a catalog walk (`/auto`, managed `/v1`)
  │  OpenRouter + managed only: dashboard-attribution headers (HTTP-Referer, X-OpenRouter-*)
  │
  ▼  request_body_filter (proxy/hooks.rs)  — streamed through, except where a rewrite or a refusal check
  │    needs the whole body
  │  Enforce running size cap (chunked-safe) ──────────────────── 413
  │  Capturing: copy chunk into the head-bounded request buffer — PRE-rewrite, so the
  │    capture is what the client sent, not what we spliced (never withheld)
  │  Managed + streamed: feed chunks → ModelScanner (peek.rs), root-level `model`, O(1) mem
  │    (BYO skips it — `model` is only ever read on the managed billing path)
  │  Injection-eligible (managed + OpenAI dialect + path suffix /chat/completions):
  │    buffer full body → ONE fused walk (peek::scan_buffered) yielding `model`, its byte
  │    span, and the splice offset → inject stream_options.include_usage → re-frame chunked
  │    (a client-sent stream_options is rewritten to include_usage:true, never left off)
  │  Managed /{provider}/…/responses: buffered (same body budget); root `background: true`
  │    ─────── 400, aborted before the last byte goes upstream (D202). BYO streams through.
  │  Managed /{provider}/… billable call (all but the free token counts): buffered (same body
  │    budget); root `model` missing or in no catalog row ─────── 404, aborted before the last
  │    byte goes upstream (D267). BYO streams through.
  │  Model-routed or managed /{provider}: two root `model` keys (any spelling) ─────── 400
  │  Model-routed: same buffer, and `model` is spliced to the serving candidate's own id
  │    (before the injection; every edit moves the scan's offsets, see `rewrite.rs`)
  │  Wire-mismatched catalog walk (Chat Completions ↔ Messages ↔ Responses): map the
  │    buffered JSON *before* the model splice. OpenAI→Anthropic does not inject
  │    `stream_options`. Anthropic→OpenAI (and Responses→Chat Completions) injects
  │    `include_usage` on the translated Chat Completions body if it streams.
  │    Inbound Responses, same-endpoint: byte relay (session fields pass through).
  │    Session fields on a non-Responses candidate: skip or 400.
  │  Stream-only candidate (`catalog::stream_only`), client not streaming: splice
  │    `stream: true` (+ `include_usage`) first; the answer is assembled (below)
  │  Chat Completions candidate: a same-wire `developer` message becomes `system` off
  │    OpenAI / OpenRouter (`catalog::reads_developer_role`); a candidate whose thinking
  │    breaks tools (`catalog::tool_thinking`) gets them with `reasoning.enabled: false`
  │
  ▼  Provider upstream  (OpenAI / Anthropic / Groq / DeepSeek / …)
  │
  ▼  response_filter (proxy/hooks.rs)
  │  Record TTFT; detect streaming (Content-Type: text/event-stream)
  │  Count upstream response by provider + status class
  │  Drop any upstream x-beyond-* header, then set x-beyond-request-id, x-beyond-provider,
  │    x-beyond-upstream-model (catalog walk)
  │  Managed: drop any header whose value carries the pool key this attempt sent; a
  │    status >= 400 arms the body scrub below (a JSON one also drops Content-Length: it is
  │    held whole for the account-remedy rewrite)
  │  Translate walk, or a same-endpoint catalog error (re-encoded into the client's
  │    envelope when it is another vendor's shape): drop Content-Length (body length will change)
  │
  ▼  response_body_filter (proxy/hooks.rs)  — response relayed chunk-by-chunk; SSE is never fully buffered
  │  Managed >= 400, first (`Redact`): overwrite the pool key with `[redacted]***` (same
  │    length), holding back a key-sized tail per chunk to catch a split key. A JSON error
  │    (<= 64 KiB) is held whole instead and, once masked, has any provider-account remedy
  │    rewritten (`remedy::neutralize`, D174). Everything below (translation, capture, cache,
  │    usage tail) sees the scrubbed bytes. The key searchers (the key, and its JSON-escaped
  │    spellings, D203) are built once per pool key at boot (`PoolAuth::finders`), not per response
  │  Translate path: convert SSE event-by-event into the inbound dialect (do not wait for `[DONE]`
  │    before forwarding deltas). Non-stream: map the JSON object, including error envelopes.
  │    Assembled walk (stream-only candidate, non-stream client): the stream is read by a quiet
  │    `SseBridge::assembling` and the client's JSON body is written once, at end of stream
  │    Both held buffers (the non-stream body; one not-yet-terminated SSE event) are capped at
  │    MAX_TRANSLATE_BUFFER (32 MiB) — past it the response is aborted
  │    (ai_rejections_total{reason="response_too_large"}). A stream as a whole is never capped,
  │    but what a bridge gathers to the end of it (a Responses client's text, reasoning and
  │    arguments for `response.completed`; tool calls queued onto Messages) is: past
  │    MAX_STREAM_OUTPUT, the largest catalog `max_output_tokens` × 128 bytes (the longest
  │    o200k/cl100k token), 46.9 MiB, the response is aborted the same way (D218). Each event is
  │    mapped in place and the buffer compacted once per chunk; a delta finds its tool call in O(1).
  │  Managed only: feed *upstream* chunks → ModelScanner::for_response → billed model
  │    (accepts Anthropic's nested message.model, so it stops in the first chunk for both dialects)
  │  Append *upstream* bytes to bounded 64KB tail (a ring once it outgrows 64KB; no compaction)
  │  Anthropic SSE only: also keep a bounded 8KB head — message_start carries input + cache
  │    tokens and would otherwise be compacted out of the tail
  │  Capturing: copy chunk into the head-bounded response buffer (same passive-tap contract
  │    as the usage tail; opposite end, because meaning is at the front). Translate walk: client bytes.
  │  Cache fill (catalog-walk miss): copy chunk into a capped tap — never withheld. Insert
  │    only on a complete 2xx; client abort, 4xx/5xx, truncation → do not store.
  │    On a translate walk the tap is the *client* bytes (post-translate).
  │
  ▼  logging (proxy/hooks.rs)
     Parse usage from tail: usage::body / usage::stream on (dialect, framing)
     Managed 2xx stream cut short before its usage block (client cancel / upstream death), or a
       non-stream 2xx without usage that is not an error object (D195):
       estimate the missing side from the request tally + relayed events → usage_estimated
     Emit ai.usage fact (`billing::emit`, from the finished `Ending`): tenant, vpc, key_id, model, requested_model, routed_model, price_model,
       token counts + usage_wire + reasoning / 1h-cache-write / server-tool / service-tier
       breakouts, requested vs served tier / speed / geo, server tools by kind, the serving
       endpoint and its price variant, the vendor's ids and own cost, estimate parts,
       upstream_status + outcome, + x-beyond-metadata tags (managed only) → blocking stdout,
       lossless. `provider` is absent when no provider was called. Field contract: "The
       `ai.usage` row"
     Cache hit: same row with `cache_hit` and the stored tokens; no parse, no upstream latency
     Capturing: emit ai.payload (both bodies, truncation + completeness flags), correlated by
       request_id → bounded queue, DROPPED on overflow so a stalled sink can't backpressure
     Resolve the circuit-breaker permit, only if the leg still owes one: 5xx / upstream
       failure → failure; no head and no provider outcome (client abort, stalled upload)
       → permit released (`CircuitBreaker::release`), never a success
     Decrement requests_in_flight gauge; release the tenant slot
```

### Background: Control-Plane Watchers

Three sparse per-tenant sets, watched independently. The seed → watch → batch-apply → reconnect loop
is written **once**, over the `WatchedSet` trait, and instantiated per set — that loop carries the
non-obvious correctness properties (revision-0 resume trap, scan→subscribe race, batched
apply, backoff crediting), and a second copy would be a standing invitation for the sets to drift.

```
NATS (blackhole.*)     NATS (allowance.*)      NATS (aicapture.*)
  │                      │                       │
  ▼  WatcherService<Deny>│  WatcherService<Allowance>
  │                      │  WatcherService<Capture>
  │  seed snapshot/scan  │  seed snapshot/scan    │  scan only
  │                      │  (empty scan = ready)  │
  ▼  Watched<DenySet>    ▼  Watched<AllowanceSet> ▼  Watched<CaptureSet>
     fail-open                fail-closed until        fail-open (off)
                              first successful read
```

**A batch updates a large set in place, not by copy.** `Watched<T>` is an `ArcSwap<T>`; a seed or
rescan builds a whole new set and replaces it atomically. A batch of deltas does not: the deny and
allowance sets (which can hold hundreds of millions of ids) are `IdMap`s the watch loop mutates
through `&self` while requests read them, so an update is O(batch) with no copy and no transient
second set. (It used to `rcu` a clone of the whole map: one revocation in a 500M-entry set was an
O(N) copy at 2x memory.) The capture set and the live signing keys stay small and are still cloned
and swapped per batch. A batch is reduced to its last delta per id and applied inserts-first, so a
reader that lands mid-batch never sees a deny missing that both the before and after sets have.
The one copy left: when a set outgrows its table (`IdMap` reports `Full`, after it has grown by
about half since its seed), `Watched::apply_growing` publishes a bigger copy with the batch applied.

**The cursor never runs ahead of its data.** `SnapshotSink::persist` appends a batch's deltas and
then checkpoints once. If any append, the checkpoint or a compaction fails, the cursor is not
recorded and the snapshot writer is dropped, so nothing is appended past the gap. The file keeps its
last good cursor, older than the lost delta.

**A failed writer heals itself, without a restart and without a second copy of the set.** From the
failure on, the sink keeps a backlog of the raw deltas applied since the file's last good checkpoint
(starting with the failed batch), capped at 64 MiB (`SNAPSHOT_BACKLOG_MAX_BYTES`): memory is
proportional to churn during the outage, never to set size. On a 1s-doubling, 60s-capped backoff,
woken by a timer even when no delta arrives, the watch loop reopens the file (slipstream truncates a
torn tail on open), appends the backlog in order and checkpoints the current cursor last. Records of
the failed batch that half-landed are re-applied, which is idempotent. Past the cap the backlog is
dropped and the heal is a fresh NATS scan through `rebuild_snapshot` instead. A failed writer open at
boot takes the same path. `ai_snapshot_writer_healthy{set}` is 0 for the outage (an `error!` on the
way down, an `info!` on recovery); `ai_snapshot_backlog_bytes{set}`,
`ai_snapshot_write_failures_total{set}` and `ai_snapshot_rebuilds_total{set,result}` show the backlog
and the attempts. The retry runs while the watch is connected; during a NATS outage the file stays
at its last cursor, which is safe. The in-memory set, fed by NATS, is unaffected throughout.

**One service per set, hence one NATS connection per set.** The extra connections buy independent
failure domains: a capture-set scan that keeps failing backs off on its own schedule and cannot
slow, stall, or reseed deny or allowance enforcement.

**Deny and allowance get on-disk snapshots** (`snapshot_path` and `{snapshot_path}.allowance`). The
snapshot exists so _enforcement_ survives a cold start before NATS reconnects. Capture is not
enforcement — "captured nothing for the first few seconds after a restart" is a non-event — so
`Capture::snapshot_path` returns `None`.

**A snapshot seeds a set by its fail direction** (`WatchedSet::SEED_FROM_CURSORLESS_SNAPSHOT`).
Every writer puts the cursor after the data it covers, so a snapshot with a cursor record (even the
revision 0 of an empty scan) is a complete read, and one without is not. Deny (fail-open) installs
whatever a snapshot holds, cursor or not, because any surviving deny entry is strictly better than
the empty set. Allowance (fail-closed) installs a snapshot only when it has a cursor; otherwise it
stays unseeded (503, `/readyz` 503) until a complete snapshot or a NATS scan, so a partial file can
never flip it ready while missing exhausted tenants (D257). Skipping the scan on connect is a
separate test for every set: only an `is_resumable` cursor (revision > 0) does that.

**The rebuild after a scan is atomic.** `rebuild_snapshot` writes every entry and then the cursor to
`{path}.tmp`, fsyncs it, renames it over `path`, fsyncs the directory, and reopens `path` for
appends. A crash leaves either the old complete file or the new complete one, never `Put`s without
their cursor. A stale `{path}.tmp` from an earlier crash is removed first, and any failure (removal,
rename) aborts the rebuild: the writer stays down (and is retried by scan) rather than append to a stale log.

Deny is **fail-open** on an unread store (empty map = allow). Allowance is **fail-closed** until
`from_entries` has run (even on an empty scan): managed traffic gets a retryable `503` with
`ai_rejections_total{reason="allowance_unavailable"}`. After seed, a NATS blip keeps the last-known
set the same way deny does. Auth, signing keys, and pool keys stay in boot config.
`/readyz` is a pure function (`admin::readiness`) of three facts and is **200** only when all hold:
the allowance-set is seeded (`ai_allowance_ready` = 1), the live signing keys have been read from the
store (`ai_signing_keys_ready` = 1; until then a token under a live-only kid is a 401), and the proxy
listener (and the TLS listener, when configured) is bound. Pingora starts services concurrently, so
the admin listener can answer before the proxy socket exists; readiness reads Pingora's own table of
bound sockets (the one it hands every service, kept by `admin::BindAware`), so there is no probe
connection and a `:0` bind is seen under its configured address. Otherwise it is **503**
(`"status":"not_ready"`) with `missing` naming each absent fact (`allowance`, `live_keys`, `proxy_listener`) and a fixed-text `reason`; no
config or store value reaches the body. The allowance and key facts apply to managed deployments
(config `signing_keys`); a BYO-only deployment is ready once the proxy is bound. "Keys read" means a
scan, snapshot or delta ran, not "non-empty": an empty read is the truth, and once read it stays
read, so retiring or revoking every live key never flips `/readyz` back to 503 (config keys still
verify, and refusing a retired kid is the correct answer, not an outage). Likewise a seeded set never
goes unready, and a later NATS outage leaves `/readyz` 200 (body `degraded` while the deny-set watcher
is disconnected).

---

## Core Mechanism

### Routing (`route.rs`)

Providers are **data rows**, not code paths. `route::known_providers` (the gateway rows of the
shared `providers::PROVIDERS` table, `providers::gateway_providers`) lists 12 built-in providers (openai, anthropic, openrouter, fireworks, groq, deepseek, together, cerebras, mistral,
xai, openai-codex, bedrock); each row carries its authority (host:port), dialect (OpenAI-wire vs
Anthropic-wire), and auth scheme (`Bearer`, `x-api-key`, or `api-key`). The `provider_authorities`
config key adds or overrides rows at boot with zero code change; `provider_dialects`/
`provider_auth_schemes` set the dialect/auth scheme for a **config-added** provider (default
OpenAI/Bearer for backward compatibility — see Configuration). A known provider's dialect/scheme is
always fixed in `providers::PROVIDERS`, never overridable from config. This is how Azure OpenAI is
supported: its per-resource host isn't knowable at compile time, so it's always config-added
(`provider_authorities.azure = "..."` + `provider_auth_schemes.azure = "api-key"`), never a
`providers::PROVIDERS` row — see `config.example.toml`. Bedrock is the opposite case: it has a real
default host (`bedrock-runtime.us-east-1.amazonaws.com`) and a static API key, so it _is_ a
built-in row; override the region with `provider_authorities.bedrock` if you need another one.

The routing rule: **first path segment = provider name**. `/groq/openai/v1/chat/completions` routes
to Groq and forwards `/openai/v1/chat/completions` verbatim. A bare path that is _exactly_ `/v1` or
starts with `/v1/` (boundary-checked — `route::is_default_prefix`, not a raw string-prefix test) is
the drop-in default: BYO dialect-picks OpenAI or Anthropic; a **managed** request there is a catalog
walk (see below). The BYO pick follows the credential the request will forward
(`byo_credential_dialect`), reading **every** value: each `x-api-key` line (Anthropic's header, so
Anthropic unless the key's shape says otherwise) and each `Authorization: Bearer` token, by shape
(`sk-ant-…` Anthropic, any other `sk-…` OpenAI; an opaque token says nothing). Managed and empty
values cast no vote. With no vote the path picks: Anthropic for `/v1/messages…`, else OpenAI.
Picking by path alone sent an Anthropic SDK's `/v1/files` call to OpenAI with its `sk-ant-…` key
attached (D30); picking Anthropic for any stray `x-api-key` sent a `Bearer sk-proj-…` beside it to
Anthropic, and only the first `x-api-key` line was read (D82). BYO keys for **two** providers on one
request are a 400 (every credential is forwarded, so either provider would receive the other's
key). A BYO `x-api-key` on a gateway with no Anthropic provider configured is a 404, never an OpenAI
call. A lookalike like Google Gemini's `/v1beta/…` does **not** qualify and 404s as an
unknown provider instead of being silently absorbed into the OpenAI default. Unknown segment → 404.

In `request_filter` the first segment resolves to a `Route` (`/{provider}`, the bare default, or
`/auto`) or a `RouteMiss` (each its own 4xx). Once the key is known the route becomes one `Plan`,
kept whole through admission: `Plan::Provider` (a named provider, or BYO on the bare default) or
`Plan::Catalog(Walk)` (a managed walk over a resolved row, holding its `Identity` and, for a body
past the replay buffer, the body its `FullBody` re-run carries). A managed walk still to read its
row from `x-beyond-model` or the body is `Admission::NeedsRow` until it does. Which route a request
is on is never re-derived from which locals happen to be set, so a BYO catalog walk, or a walk with
no first candidate, cannot arise to need a fallback answer.

### Model routing (`/auto`, managed `/v1`, `providers::catalog`)

One reserved first segment — and the managed bare `/v1` default — routes by **model** instead of
provider. `/auto/…` and managed `/v1/chat/completions` / `/v1/messages` take the canonical model
name from the `x-beyond-model` header if present, else the body's root `model`, resolve it in the
catalog to an ordered list of candidate providers, and try them in order. The catalog **is** the
allowlist: unknown or missing model → 404, with a message that names the miss (`model "…" is not
in the catalog` vs `missing model: …`). There is no parallel grant set. A candidate's own
`upstream_model` spelling (OpenRouter's `anthropic/claude-opus-4.8`, Bedrock's inference-profile
id) is an alias for the row — those are the ids we already rewrite _to_.

The default walk is the caller's **session pin** (`pin.rs`). It keeps one caller on one provider:
provider prompt caches are per provider, so a walk that moved an agent loop between Anthropic and
Bedrock re-bought the whole prefix on each move (a Claude cache write is 1.25× input against 0.1×
for a read). The pin key is `(tenant_id, vpc_id, key_id)` plus the catalog row: one virtual key is
one app, and an app's sessions share their system prompt and tools, so one pin per key per model is
the grain the provider cache wants. The row enters by its name, never its position in the catalog:
adding a row (catalog-drift does, unattended) used to shift every later row's index and so move
every caller of those rows onto their other host, re-buying their caches the hour it deployed.

**Session pins.** The pin is **computed every turn and never remembered**: no pod keeps any pin
state. A managed default walk (no `order` / `split`) with a verified caller, which is every one, is
the row's leading run of equally-preferred first-party hosts (a provider with its own model-id
prefix: the vendor, or a cloud reselling the model under its ids, so Anthropic + Bedrock, never
OpenRouter or another aggregator) ordered by rendezvous hash of the pin key and the provider name,
then the rest of the row in catalog order. A candidate that cannot be used on this pod (no pool
key, every key cooling, cannot serve the body) moves to the back; an open breaker is skipped by
`upstream_peer`. Nothing else moves the pin: no latency, no failure history. A failure fails over
for that request only, and the next turn starts from the preferred host again. Catalog preference
holds: the hash spreads apps over the pooled first-party hosts and never onto the costlier failover
while one of them can serve, and a row whose primary is an aggregator keeps its catalog order.
`ai_session_pinned_total` counts pinned walks. Every replica computes the same walk from the same
inputs; the residual divergence is an open breaker
([Running several replicas](#running-several-replicas)). `order` / `split` walks skip the pin; an
`only` walk follows the pin computed over what it left. `session_pins = false` restores static
catalog order. What agrees across replicas is computed, never shared: the pin and `x-beyond-split`
(hash of the request counter).

There is no latency ranking. A per-pod TTFT ranker used to order the default walk; once every
managed default walk was pinned (D253) it ordered only walks with no caller identity, which a
managed request never is, and it was removed with its every-8th probe.

A `200` whose body is an error object (OpenRouter's error-in-200: a root `error` key, or Anthropic's
`"type":"error"`) or an SSE stream whose first event is an error is counted against the serving
candidate's breaker (`settle_health`, at most 1 KiB read): the head already resolved the permit as a
success, so `settle_health` records the failure the body showed. Without that a host that keeps
answering errors in 200s would never be routed around, since the pin does not learn from failures.
The verdict is recorded against the permit the head resolved (`record_success_for` hands it back as
an `Answered`, spendable once on `record_late_failure`): a probe that another request owns by the
time the body is read is not reopened by it (D286).

A managed request may also permute that list with headers, still on the same wire, without adding a
provider the row does not already name (`ProviderSpec::name` on that row). Parsed in `control.rs`,
stripped before the upstream, never a 4xx. `order` and `split` **fix** the walk (the session pin does
not run); `only` filters, then the pin applies:

| Header           | Value                     | Walk                                                                                                                                                                                                                                                                               |
| ---------------- | ------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `x-beyond-order` | `bedrock,anthropic`       | those providers first (stable as written), then any remaining row candidates                                                                                                                                                                                                       |
| `x-beyond-only`  | `bedrock,openrouter`      | drop anyone not named                                                                                                                                                                                                                                                              |
| `x-beyond-split` | `anthropic=70,bedrock=30` | pick the primary with those weights (hash of the request counter, not `rand` per replica); leftover stay failover in the current order. A weight above `control::MAX_SPLIT_WEIGHT` (`u32::MAX / MAX_CANDIDATES`, so the sum always fits a `u32`) makes the header malformed (D201) |

Unknown names are dropped. A name that names no catalog provider at all is also counted on
`ai_control_unknown_provider_total` (a typo); a real provider that is off the row is dropped silently.
Unparseable values are dropped, counted on `ai_control_header_errors_total`, and the request uses the default walk (the session pin, or catalog
order when `session_pins = false`). If nothing usable remains (an `only` of an unkeyed or off-row name,
or every remaining candidate unkeyed) → 503, the same as no pool-keyed candidate. Applied
**before** `first_usable` / breaker skip, so failover, breakers, and the 429 key-walk see the
permuted sequence and otherwise behave as they do today.

Not in this surface: cost sort, weighted load-balance across keys, `MODEL_ROUTES` edits, or parsing
Vercel `providerOptions` from the body.

`GET /v1/models` (and `HEAD`) with a managed key lists the catalog in OpenAI list shape. The
Anthropic SDK reads it too: each row has `display_name`, and the list has `has_more: false`.

It lists only the rows this deployment can serve: a row is listed when at least one of its
candidates has a pool key here (D250). A row whose primary is unkeyed but whose fallback is keyed
stays listed, because the fallback serves it. `GatewayState::new` renders the body once at boot
(`state::models_list_body`), so a request clones `Bytes` and does no other work.

A BYO caller never uses the catalog: on `/v1` its key goes straight to its own provider, so its
listing is that provider's (D254). `GET`/`HEAD /v1/models` with a BYO key is not intercepted; it
takes the same route as any BYO `/v1` request (the credential's shape, else the path's default
dialect, which is OpenAI for `/v1/models`) and is a plain relay of the provider's own list with the
caller's key, headers as sent (Anthropic's listing needs the `anthropic-version` its SDK sends),
and no `ai.usage` row. Nothing serves the full, unfiltered catalog. There is no `/v1/models/{id}`
retrieval: a managed key's `GET` on it is refused by the allowlist, and a BYO key's passes through
to the provider.

Each row adds:

| Field                                                       | From                                                                      |
| ----------------------------------------------------------- | ------------------------------------------------------------------------- |
| `wire` (`openai` / `anthropic`)                             | the row; it tells a caller which SDK matches                              |
| `context_window`, `max_output_tokens`                       | `ModelCard`; `max_output_tokens` is `null` on embeddings                  |
| `max_output_published`                                      | `ModelCard`; `false` when `max_output_tokens` is the 32,768 placeholder   |
| `input_modalities` (`text` `image` `file` `audio` `video`)  | `ModelCard`                                                               |
| `output_modalities` (`text` / `embeddings`)                 | the row's endpoint                                                        |
| `capabilities` (`tools` `reasoning` `structured_outputs`)   | `ModelCard`                                                               |
| `endpoints`                                                 | all three generation paths (translation serves each), or `/v1/embeddings` |
| `pricing` (`input` `output` `cache_read` `cache_write`)     | `ListPrice`, USD per million tokens (`pricing_unit` says so once)         |
| `data_use`, `data_use_terms` (only where the vendor trains) | `ModelCard::data_use`: `"trains_on_inputs"` and the vendor's terms page   |

**Rows whose vendor trains on what they serve are reached only by name.** Meta's Muse Spark
Contributor tier (`meta/muse-spark-1.2-contributor`, `meta/muse-spark-1.3-contributor`) is
discounted "in exchange for permission to use your prompts and completions to train future Meta
models". The catalog marks such a row `DataUse::TrainsOnInputs` (owner decision, 2026-10-11), and
`GET /v1/models` lists it with `"data_use": "trains_on_inputs"` and `data_use_terms` (Meta's
pricing page). It is served only when the request names it: by its catalog id (body `model` or
`x-beyond-model`), a candidate's spelling of it, or a dated snapshot. Nothing else picks one. The
walk only reorders or filters the named row's own candidates (`x-beyond-order`, `x-beyond-split`,
`x-beyond-only`, the session pin, failover), and no other row lists a training endpoint. An
`ALIASES` entry never resolves to one (`providers::catalog::for_model`). A name that is not a row
is a 404, never the nearest row. catalog-drift neither aliases a retired name to one nor generates
its successor without a human. Tested end to end in `tests/catalog_data_use.rs` (CAT-17).

`providers::catalog::ModelCard` states the limits **every** candidate of the row enforces, so a
request sized from the card is accepted wherever the walk lands: the primary vendor's
`context_window` and `max_output_tokens`, lowered where a candidate enforces less. OpenAI's GPT-5
family counts output inside the published window and caps input at the window less the max
output, so those cards list 272,000 (of 400,000) or 922,000 (of 1,050,000); a failover host with a
smaller window sets the row's, as does a primary that refuses below its vendor's figure (Together's
Qwen3.8 2.4T A95B, 1,010,000). One figure per row,
not per candidate: the gateway counts no prompt tokens, so it could not choose a candidate by
window anyway. The card lists the input kinds and capabilities the vendor lists **and every
candidate serves on the endpoint it is reached on**: `grok-4.20-multi-agent` lists no tools (xAI
gates its client-side tools behind beta access), and the former `gpt-4` row listed the tools
every candidate called though its model page omitted them. A bit that one failover candidate refuses but the walk can steer
around stays on the card, and a request using it skips that candidate (below): structured outputs
on Bedrock and on OpenRouter's `z-ai/glm-5.2`, file input on OpenRouter's `x-ai/grok-build-0.1`. A
bit no candidate honors is dropped: Kimi K2.6, Kimi K2.7 Code and Qwen3.6 Plus list no structured
outputs, because their hosts accept a JSON schema and answer outside it (OpenRouter's per-endpoint
`supported_parameters` claims otherwise, so it is not taken as ground truth), and GLM 5.3 Flash
lists no tools, because both its candidates call them with junk arguments (D197). Grok rows list file input because
every grok row reaches xAI over `/v1/responses`, where xAI reads PDFs (its Chat Completions answers
400 "File content is not supported on /v1/chat/completions"). Where the vendor publishes no max output, OpenRouter's 0.9x /
0.8x-of-window filler is replaced by `UNPUBLISHED_MAX_OUTPUT` (32,768), a conservative figure and
not a vendor limit: the row lists it with `max_output_published: false`, and the gateway never
enforces it. Prices, `created` and `owned_by` follow the model's maker (OpenAI's and xAI's
own `/v1/models` listings; Moonshot's and Z.ai's price tables for their OpenRouter-only rows),
never OpenRouter's listing; facts no vendor publishes, and open-weight rows whose maker sells no
API, still come from OpenRouter's public card. Each checked value is recorded with its source URL
in `verify/catalog_truth.toml`, with any lower served limit beside it (`input_limit` /
`output_limit` and their evidence), and `catalog_matches_vendor_truth` /
`capability_bits_match_vendor_truth` hold the table to it. The body is built once and cached. It is
served after identity and before the body peek, so an empty GET is not a missing-model 404.

**The card holds the request.** A header-won catalog walk normally relays a small body without
reading it first; on a row where the body decides something (`route::walk_reads_body`: a card
without image input or tools, a candidate that cannot honor an advertised capability, or a
candidate with fast mode) it reads the whole body before choosing, as a headerless walk always
does. Then:

- An image part (Chat `image_url`, Messages `image`, Responses `input_image`) on a row whose card
  lists no image input is a 400 naming the row (`ai_rejections_total{reason="modality"}`), before
  any upstream: o3-mini ignored the image and billed an answer about nothing, gpt-4 answered
  500 (both rows since removed, D243). PDFs on a row without file input are not refused: OpenRouter extracts a PDF's text
  for most models.
- A request that will be **translated** (the client's dialect is not the walk's arm: Chat to a
  Messages candidate, Responses to a Chat row, Messages to a Chat row) and names an image or file
  by a URL translation never forwards (`file://`, `gs://`, a bare path; anything but `http(s)` or
  inline `data:`) is a 400 ("... does not accept an image or file URL that is not http(s) or
  inline data", the same `modality` reason), before any upstream. Translation runs after the
  headers went upstream and cannot answer 400, and dropping the part would bill an answer about
  a picture the model never saw. `route::carries_unforwardable_url` reads it by span with the
  rule translation uses (`translate::is_forwardable_url`); a header-won translated walk reads
  the body for it (`route::walk_reads_urls`). A byte relay forwards the URL as sent.
- A non-empty root `tools` array (any dialect) on a row whose card lists no tools is a 400 naming
  the row ("... does not accept tools", the same `modality` reason), before any upstream. A card
  drops tools when no candidate calls them reliably (GLM 5.3 Flash: junk in a forced call's
  arguments about one time in ten on both candidates, D197) or none takes them (Llama 4 Scout,
  `grok-4.20-multi-agent`), so a provider would call them badly or refuse in its own words. An
  empty `tools: []` offers nothing and is served.
- A body asking for a JSON-schema output (`response_format` / `output_config.format` /
  `text.format`) leaves Amazon Bedrock out of the walk (`providers::catalog::serves_structured_outputs`):
  Bedrock's Messages surface answers `output_config.format` with a 400 (Opus 4.8) or a 404 (Haiku
  4.5). So is a candidate that accepts the schema but does not hold its answer to it
  (`REFUSES_STRUCTURED_OUTPUTS`: OpenRouter's `z-ai/glm-5.2`, whose hosts include one that answers
  `{\n{\n  "answer": 391\n}`). It is left out of the order, failover and session pin alike, unless
  nothing else is usable (an `x-beyond-only: bedrock`), when that provider's own answer is the
  client's.
- A body carrying a file part (Chat `file`, Messages `document`, Responses `input_file`) leaves a
  candidate that reads none out of the walk the same way (`providers::catalog::serves_file_input`):
  OpenRouter's `x-ai/grok-build-0.1` answers a PDF with 404 "No endpoints found that support file
  input" (its other grok ids read the same PDF). Both checks are one mask, `route::unserved`.
- A Messages body asking for Anthropic fast mode (root `speed: "fast"`) is served only by a
  candidate that has it (`providers::catalog::serves_fast_mode`: direct Anthropic for Claude Opus
  5.5, Opus 5 and Opus 4.8), and a walk with none is a 400 ("... does not accept fast mode", the
  `modality` reason) before any upstream (D266; see **Fast mode** below). Unlike the two masks
  above this one is hard: even `x-beyond-only: bedrock` is refused rather than sent.

A large body reaches the same checks in `relay_full_body`, which holds it whole.

**Fast mode** (D266). Anthropic's fast mode is `speed: "fast"` plus the `fast-mode-2026-02-01`
beta, on Claude Opus 5.5, Opus 5 and Opus 4.8, on the Claude API only (not Bedrock, Vertex or
Foundry), at twice the per-token price; the response's `usage.speed` says which speed served
([platform.claude.com/docs/en/build-with-claude/fast-mode](https://platform.claude.com/docs/en/build-with-claude/fast-mode)).
Anthropic's contract is fast or an error: an unsupported model is an error (Opus 4.7) or served at
standard speed and reported so (Opus 4.6), and a shortfall of fast capacity is a 429 or 529, never
a silent downgrade. OpenAI's `service_tier: "priority"` is OpenAI's own fast mode and a best effort:
served at the default tier when priority capacity is short, and reported. The gateway keeps each
API's meaning:

| Client asks                                       | Direct Anthropic, fast model                  | Any other candidate                                                     |
| ------------------------------------------------- | --------------------------------------------- | ----------------------------------------------------------------------- |
| Messages `speed: "fast"`                          | relayed, client's beta kept                   | never sent (left out; none left is a 400)                               |
| Chat / Responses `service_tier: "priority"`       | `speed: "fast"` + the beta, no `service_tier` | served at standard speed (as before); OpenRouter Chat relays it as sent |
| Messages `service_tier` (`auto`, `standard_only`) | relayed                                       | dropped off Messages                                                    |

A Messages client's fast request is not sent to OpenRouter, though OpenRouter forwards `speed:
"fast"` to Anthropic: its priority routing falls back to standard-speed endpoints when the fast one
fails ([openrouter.ai/docs/guides/features/service-tiers](https://openrouter.ai/docs/guides/features/service-tiers)),
which breaks the contract the client coded against, and no fast failover is better than a
downgrade. Nor is it respelled `service_tier: "priority"` onto an OpenAI-wire candidate, for the
same reason. A row without fast mode refuses it at the gateway even where Anthropic would serve
standard speed (Opus 4.6): one list (`FAST_MODE_MODELS` in `providers::catalog`), one answer.
Priority, being a best effort, changes no walk: whichever attempt reaches a direct Anthropic
candidate with fast mode asks it for fast mode, and every other serves at standard speed. One
decision (`proxy::translated_fast`) drives both the attempt's beta header and its translated body,
since headers leave before the body is translated; a row with a fast candidate therefore reads its
body on a header-won walk too. The beta survives the managed header allowlist only on a request to
direct Anthropic (below). Requested and served speed are both on the `ai.usage` row, so a fast
request is billed at the speed that served it.

**Every admission check reads the body by span, never into a `serde_json::Value`** (D215). A body
can be 100 MiB, and a `Value` costs 10-250 bytes of heap per byte of JSON (a `BTreeMap` node per
object): an 8 MiB Responses history of tiny items raised the gateway's peak RSS by 870 MB through
`responses_session_field` and the file check alone. The session check walks the root members
(`peek::members`) and, only when `input` says `item_reference`, its items' `type`s
(`peek::elements`, `peek::last_member`); a body whose root is not one well-formed object is still
session state (fail closed). The image and file checks are gated on each type name as a quoted
string (`"image_url"`, `"image"`, `"input_image"`; `"file"`, `"document"`, `"input_file"`), which
prose never spells (a quote inside a JSON string is escaped), then a walk of the root members and a
`"type"` scan of `messages` / `input` / `system` (`peek::has_typed_member`). The item edits of a
Responses relay (`strip_item_references`, `strip_gateway_reasoning`) read each item's fields by
span too. The same 8 MiB body now raises peak RSS by 17 MB, about two copies of itself
(`tests/body_memory.rs`).

**Translation is held to the body budget** (D216). Translating builds a `Value` of the body and
another of the result, so its heap is bounded before it starts: `translate::translation_heap`
counts the body's non-empty objects and structural tokens in one pass (`peek::structure`) and
charges `5 × len + 2048 × objects + 128 × tokens`, a bound measured over the costliest shapes (one
long string 4.0 bytes of heap per byte; `{"a":1}` parts 249; ordinary chat messages 45; see the
table on the function). For a body past the replay buffer that charge is held in
`max_buffered_body_bytes` for the translation step (`concurrency::BudgetHold`, released on drop):
a body whose charge exceeds the whole budget is a 413 naming translation
(`ai_rejections_total{reason="translate_too_large"}`), one that does not fit beside the bodies in
flight is the budget's 503 with `Retry-After`. The request head may already be with the candidate;
no body byte is. With the default 512 MiB budget a 16 MiB prompt (80 MiB charged) and a 2 MiB
history of 65,536 messages (~180 MiB) translate; 4 MiB of `{"a":1}` items (~1.2 GiB) is refused.

A stock OpenAI or Anthropic SDK pointed at `/v1` with `model` in the JSON body is `/auto` without
the header. Same-wire failover is a byte relay — the gateway rewrites ids, not API shapes, across
candidates in a row. When the inbound path names a different Chat Completions / Messages /
Responses endpoint (`POST /v1/chat/completions` with a Claude row, `/v1/messages` with a GPT row,
or `/v1/responses` with either) the gateway **translates** so the stock SDK completes — except
inbound `/v1/responses` on a row with a Responses arm. GPT rows list a parallel OpenAI
`/v1/responses` arm, and every Responses request on such a row walks it, `store: false` one-shots
included: a **byte relay** so `store`, `previous_response_id`, `include`, `truncation`, and
Responses-only tools (Codex's `namespace` groups and `custom` grammars) pass through. The one
rewrite is the tenant binding on ids: every id OpenAI stores is signed for the calling tenant on
the way out, and checked and stripped on the way back in (see
[Tenant-bound Responses ids](#tenant-bound-responses-ids-signed_idrs)). A Responses
5xx may walk another Responses candidate; it never walks onto Chat Completions/Messages. Rows with
no Responses arm (Claude, DeepSeek, …) translate a one-shot and have no OpenAI store: an
**omitted** `store` there is the stock `responses.create()` call and translates as a one-shot, while
an explicit `store: true`, a `previous_response_id`, a `conversation` or an `item_reference` that
stands for an earlier turn is a **400** naming the field, not a hollow Messages call
(`translate::responses_session_field`; an `item_reference` inside a tool step is dropped instead,
see [Stored-response references](#stored-response-references-item_reference)). A `conversation` (the Conversations API) is the same OpenAI-held
history `previous_response_id` points into, so it is session state too: relayed on a row's
Responses arm, refused elsewhere, never translated with the history dropped (D128). Grok rows have no Responses arm either (xAI's store is not
OpenAI's, and no failover shares it), but their xAI candidate is `/v1/responses`: a Responses
one-shot is relayed there as sent, except that it goes as `store: false`
(`translate::store_false`), because xAI stores every response for 30 days unless told not to (its
`store` defaults to true). So an `item_reference` points at nothing xAI kept (xAI answered it 422
"unknown item type"): one for an earlier turn is refused before xAI like the other session state,
and a tool step's is cut from the body (`translate::strip_item_references`, D175). Usage/billing
still parse the upstream body/SSE;
`ai.usage.model` is what the provider echoed. Same-wire Responses (`/{provider}/v1/responses`)
stays a byte relay. `/{provider}/…` never translates.

**Stream-only candidates.** Together serves Qwen3.6 Plus, Qwen3.7 Plus, Qwen3.7 Max and Qwen3.8
Flash only as streams: a request without `"stream": true` is a 400 `streaming_required` (D147).
`providers::catalog::stream_only` names those candidates. When one serves an attempt whose client
did not ask for a stream, the body goes out with `"stream":true` spliced first and any `stream` the
client sent cut out by span (`translate::force_stream`). Its usage is asked for by the splice every
Chat Completions stream gets (an injected `stream_options`, or the client's own made to include
usage). Every other byte is unchanged.
The streamed answer is
assembled into the client's ordinary JSON body: `TranslateState::assemble` gives the attempt a
`SseBridge::assembling` bridge. That is the bridge a Responses client's stream already uses, which
builds the whole response for `response.completed`, but it writes no event. At the upstream's end
of stream, `assembled` maps that response like any non-stream Responses body (or encodes it as is
for a Responses client). There is one aggregator, not a second one per wire. The client gets
`content-type: application/json` and nothing until the upstream ends, as with a non-stream answer.
The decision is per attempt, so a failover candidate that answers non-streaming requests
(OpenRouter's copy of each row) gets the client's own body. Billing reads the upstream stream:
`ai.usage` has one row with the usage chunk's exact tokens, and its `stream` is `true` because that
is what the provider served and billed. A stream that ends without a finish reason or usage
reaches the client as the `stream_truncated` error in its envelope, and the row is the cut-short
estimate. The status line is already the upstream's 200 by then, as with an error-in-200 from a
non-streaming upstream. The cache stores the assembled JSON (`application/json`) under the
client's non-stream key, so a hit replays JSON. A streaming client on these rows is relayed as
before.

**Thinking and tools on Alibaba's Qwen backend.** Qwen3.7 Plus, Qwen3.8 Flash and Qwen3.8 Omni
Flash, at Together and at OpenRouter (whose only host is Alibaba), think by default and refuse a
forced `tool_choice` (`"required"` or a named function) while thinking: 400 "The tool_choice
parameter does not support being set to required or object in thinking mode" (D172). Thinking,
Qwen3.7 Plus also writes about one tool call in eight as content text ("call\n{\"name\": ...}")
with no `tool_calls`, at both hosts; never with thinking off (D171). Every candidate of each row
behaves the same, so skipping one cannot help; instead the body is adapted per attempt
(`providers::catalog::tool_thinking`, `translate::fit_tools_to_thinking`): a forced tool on any of
them, and any request offering tools on Qwen3.7 Plus whose client asked for no reasoning, goes with
every root `reasoning` / `reasoning_effort` cut out by span and `"reasoning":{"enabled":false}`
spliced first (Together's documented switch for hybrid models, and OpenRouter's unified one). A
Qwen3.7 Plus client that did ask for reasoning gets it, with the risk. Qwen3.8 Max Prime refuses a
forced tool the same way but cannot think off (400 "Reasoning is mandatory for this endpoint and
cannot be disabled", D269), so a forced request goes as `"tool_choice":"auto"` with a closing system
message naming the tool to call (or any of them, for `"required"`), as a Claude model that refuses
forced tool use gets it: a call is very likely, not guaranteed. Meta's Muse Spark (both Contributor rows) accepts only `"auto"`, refusing
`"required"`, a named function and `"none"` with a 400 (D270): a forced request goes the same way,
and `"none"` goes with the root `tools` and `tool_choice` cut out, so no tool can be called
(`ToolThinking::AutoOnly`). Applied after translation, so a Messages `tool_choice` `any` or a
named tool is covered too.

**`developer` off OpenAI.** A same-wire Chat Completions `developer` message is sent as `system` to
any host but OpenAI and OpenRouter (`providers::catalog::reads_developer_role`,
`translate::developer_as_system`: only the role values change). For a model that is not OpenAI's
the two are one role; Together's Qwen backend refuses `developer` (400 "developer is not one of
['system', 'assistant', 'user', 'tool', 'function']") and its Kimi K3, DeepSeek V4 Pro and GLM 5.2
accept it but did not follow it, while OpenRouter maps it per upstream itself (D173).

**Tool-count limits.** OpenAI Chat Completions takes at most 128 tools (400
`array_above_max_length` "Expected an array with maximum length 128"); OpenAI's Responses API took
600 in TOOL-1, xAI documents 350 per request on Responses, and Anthropic publishes no count limit
(600 tested). A Messages client offering more than 128 tools on a row whose primary is Chat
Completions and that has a Responses arm (the GPT rows before 5.4) walks that arm instead,
translated onto `/v1/responses` (`route::tools_need_responses_arm`), so Claude Code with a few MCP
servers works on `gpt-5.1`. That walk has no OpenRouter failover: the arm is OpenAI only. The
count is read from the body before
the walk: a header-won Messages walk on such a row reads the body first (`route::walk_reads_tools`),
and a large one is counted in `relay_full_body`. A Chat Completions client keeps its own endpoint,
so above 128 it gets OpenAI's own 400 naming the limit, as it would calling OpenAI.

**Chat Completions streams from vendors other than OpenAI** are the one same-endpoint walk that
is not a pure byte relay. A stock SDK accumulates every string in a delta except `index` and
`type`. OpenRouter repeats `delta.role` on every chunk and `format` on every `reasoning_details`
entry, so openai-python's `.stream()` built a role of `"assistantassistant…"` for the next turn to
send back. These streams go through `SseBridge` in relay mode: an event is forwarded byte for byte
unless it repeats an identity field, which `translate::ChatIdentity` drops. The identity fields are
`role`, a reasoning entry's `id`/`format`, and a tool call's `id`/name, each tracked per choice and
per entry. OpenAI's own streams stay a zero-copy relay. So do the others' events that name none
of those keys (`memmem` for `"role"`, `"tool_calls"`, `"reasoning_details"`); an event whose only
such key is `role` (every OpenRouter chunk) has a repeat cut by span (`SseBridge::relay_role`),
keeping every other byte as sent; only a chunk carrying tool calls or reasoning details is parsed.
Measured (`benches/unit.rs`, `chat_relay`): an OpenRouter chunk repeating `role` 1.27 µs and 28
allocations → 0.69 µs and 2, a chunk naming no identity field 0.68 µs and 21 → 0.16 µs and 1.

**Embeddings rows.** `text-embedding-3-small` and `-large` are catalog rows whose candidates are
embeddings paths (OpenAI `/v1/embeddings`, then OpenRouter `/api/v1/embeddings`), so a stock
`client.embeddings.create` on managed `/v1` walks, fails over, and bills input tokens like any other
row. A batch past 64 KiB (openai-python puts `input` before `model`) is read in full and re-run
(see the peek below), which is also what lets it fail over on a 5xx or walk keys on a 429.
The row's endpoint is `Endpoint::of_row`: `Embeddings` when its primary's
path is, else what `wire` says.

**Managed endpoint allowlist.** A managed key spends Beyond's shared pool key, so it reaches only
metered generation calls. On `/v1` and `/auto` the method must be `POST` (a managed `GET`/`HEAD /v1/models` is
served before this check). On `/{provider}/…` the method must be `POST` and the forwarded path, query
string excluded, must be exactly a mount prefix followed by a generation endpoint: `/chat/completions`,
`/messages`, `/responses`, `/embeddings`, `/messages/count_tokens`, `/responses/input_tokens` or
`/responses/compact`. The mounts are `/v1`, `/api/v1`, `/openai/v1`, `/inference/v1`,
`/anthropic/v1`, `/backend-api/codex` and Azure's `/openai/deployments/{name}` (one segment, `[A-Za-z0-9._-]+`, not `.` or `..`: a
percent-escape such as `..%2Fv1%2Fthreads%2Ft` is refused, since an upstream that decodes it and drops
dot-segments would reach a non-generation endpoint on the pool key). A path
that merely ends in an endpoint suffix (`/v1/threads/t/messages`, `/v1/x/chat/completions`) is
refused: it would be an unmetered write on the pool key. Wire selection and BYO paths still match
by suffix (`route::forward_endpoint`); only the allowlist is anchored
(`route::anchored_forward_endpoint`). The endpoint list is `route::ENDPOINT_PATHS`, the one table the forwarded wire,
the sub-resources (`SubResource::of_forward_path`, `of_path`), the Chat stream-usage buffer and the
catalog's endpoint names (`implied_endpoint`) read too, so the allowlist cannot drift from routing
(D209; it was five copies). A forwarded path drops its query and one trailing slash (`//` is a path
the provider 404s); a catalog path, the gateway's own name, drops every trailing slash.
Everything else is refused before any upstream contact: 404 for an endpoint
outside the list, whatever the method, and 405 for a wrong method on an allowed endpoint or a catalog
path. Each refusal is a JSON error with `x-beyond-request-id`, counted as
`ai_rejections_total{reason="managed_endpoint"}`. Without this, one tenant could list, read or delete
files, stored responses and batches that another tenant created through the same pool key, and run
unmetered batches, fine-tuning and images. BYO keys belong to the caller and are not checked.

A managed request carrying `Upgrade` (a WebSocket: OpenAI Realtime, Codex) is a 400 on any path,
checked first and counted under the same `managed_endpoint` reason. An upgraded connection is an
opaque relay that no usage tap can meter, so it is refused by name rather than left to the path list.

A managed Responses request with a root `background: true` is a 400 named after the field, counted
under the same reason (D202). OpenAI answers it `200 {"status":"queued","usage":null}` and generates
after the request ends, so no usage tap sees what it bills, and a managed key cannot poll for the
result (GET is refused above). A catalog walk refuses it from the body it already read, before any
upstream (the full-body re-run checks the body it holds). A managed `/{provider}/…/responses` body is
buffered for this (as an OpenAI Chat body is for `stream_options`; the same body budget) and the
request aborted before its last byte goes upstream, the way a duplicate `model` is, so no provider
receives it whole. `background: false` is served; BYO keys relay it as sent (the caller's account
can poll).

**A managed key runs catalog models only, on every route (D267).** `/{provider}/…` does not walk
the catalog, but a managed billable call on it (every allowlisted endpoint except the free
`/messages/count_tokens` and `/responses/input_tokens`) must name a model its billing row can
price: the root `model` must resolve through the lookup `price_model` makes on the requested model
(`proxy::price_row`: a catalog name or any candidate's provider-specific spelling, as spelled or
without a dated snapshot suffix). So `/anthropic/v1/messages` with `claude-opus-4-8`, or
`/openai/v1/chat/completions` with `gpt-4o-mini-2024-07-18`, is served; `my-finetune` is not. A
miss is the catalog walk's own 404 (`invalid_request_error`, `model "…" is not in the catalog; …
GET /v1/models lists them`, or `missing model: …` when the body names none), with
`x-beyond-request-id`, counted as `ai_rejections_total{reason="unknown_model"}`. Without it a
managed key could run any model a pool key reaches, and its row would carry no `price_model`:
usage nothing downstream can price. The body is buffered for the check (as an OpenAI Chat body is
for `stream_options` and a Responses body for `background`, so the new cost is the Messages and
embeddings bodies; the same body budget) and the request aborted before its last byte goes
upstream, so no provider receives it whole. The refusal sits in `request_body_filter` rather than
`request_filter` because a body past the 64 KiB replay buffer cannot be read up front and then
forwarded on a provider route (only a catalog walk has the `FullBody` re-run); the request head
has left by then, but a provider acts on nothing before the body's last byte. A body with two root
`model` keys is a 400 there too: the provider serves the last, the row would name the first. A
refused request bills nothing: the gateway's own refusal is not a client giving up after delivery
(`gave_up_waiting`), so no prompt estimate is written. BYO keys run any slug.

**Which paths name an endpoint.** `route::implied_endpoint` is an exact table:
`/v1/chat/completions`, `/v1/messages`, `/v1/responses`, `/v1/embeddings` (under `/auto` the `/v1`
is optional; a trailing slash is ignored). Bare `/v1` and `/auto` name none and relay onto the row's
primary path. Everything else is a **400** naming the row's endpoint: embeddings against a
generation row or the reverse (translation never involves embeddings), any other API path
(`/v1/moderations`, …), and stateful sub-resources such as `/v1/responses/{id}`. Sub-resources
used to match their parent by prefix and were forwarded to the candidate's generation path, where
they ran and billed as a generation; `/auto/embeddings` and `/auto/responses` used to skip the
check entirely.

**Sub-resources** (`route::SubResource`, also an exact table) are a provider's own API under its
generation endpoint, so they are forwarded, never translated:

| Path                         | Walks                                  | Billed                    |
| ---------------------------- | -------------------------------------- | ------------------------- |
| `/v1/messages/count_tokens`  | Anthropic candidates on `/v1/messages` | no — no ai.usage row      |
| `/v1/responses/input_tokens` | OpenAI candidates on `/v1/responses`   | no — no ai.usage row      |
| `/v1/responses/compact`      | OpenAI candidates on `/v1/responses`   | yes — its top-level usage |

The walk keeps only the candidates that serve the path (OpenAI's `/v1/responses` is in a GPT row's
Responses arm, or first in a Responses-first row's candidates), appends the suffix to the serving
candidate's path, and keeps failover and key rotation. It skips the session pin and walks the row in catalog
order. A row with no serving
candidate is a 400 naming the missing provider (`count_tokens` on a GPT row, `compact` on a Claude
row). OpenRouter candidates are never used for them.

The billing column holds on every route, not only the catalog walk: a `/{provider}` request whose
forwarded path ends in one of these suffixes (`route::SubResource::of_forward_path`) is billed the
same way, so a provider-routed token count writes no ai.usage row and does not count toward
`ai_usage_parse_errors_total`.

v1 mapping is lossy on extras a stock SDK does not need for a tool loop: Responses-only
fields (`store`, `previous_response_id`, `include`, `truncation`, …) are dropped when leaving
Responses; they are **not** dropped when the walk stays on `/v1/responses`. Images convert both
ways: base64 data URIs ↔ Anthropic `base64` sources, and `http(s)` URLs ↔ Anthropic `url` sources
(passed through unchanged between Chat Completions and Responses). The gateway fetches nothing —
each upstream downloads the URL itself; any other URL scheme never crosses, and the request is
refused before translation (see "The card holds the request"). Amazon Bedrock rejects `url` sources, so a URL image that
fails over onto a Bedrock candidate gets Bedrock's 400 rather than an answer about a picture the
model never saw (the walk leaves Bedrock out only for structured outputs, above). `thinking` / `redacted_thinking` blocks, `cache_control`,
`parallel_tool_calls: false` ↔ `tool_choice.disable_parallel_tool_use`, and `user` ↔
`metadata.user_id` pass both ways so an agent workload round-trips. Onto Messages, thinking crosses
only as a block Anthropic can verify — signed, or redacted — from the gateway's `thinking` array,
thinking content parts, or OpenRouter's `reasoning_details` (a turn a Chat client got relayed from
OpenRouter on failover). Bare `reasoning_content` / `reasoning` text is never signed and never
becomes a block: an unsigned block is a 400 on every later turn ("thinking.signature: Field
required"), while a turn without its thinking is accepted (measured on Haiku 4.5 and Sonnet 4.6).
Onto a Claude model behind Chat Completions (OpenRouter's `anthropic/…`), signed blocks also ride
`reasoning_details` (`reasoning.text` with its signature, `reasoning.encrypted` for a redacted
block, `format: "anthropic-claude-v1"`): OpenRouter replays nothing else, and older Claude models
400 a tool turn without its thinking ("a final `assistant` message must start with a thinking
block", measured on claude-sonnet-4). A Responses client echoes the `reasoning` items the gateway
minted (`rs_gw…` id, `encrypted_content` = `rs_gw:` + the Anthropic signature; the prefix still
marks an item a client replays without its id, as Codex and the Agents SDK do); onto a Claude
upstream they become that turn's signed thinking again, while OpenAI's own reasoning items stay
dropped. The reverse holds on a same-wire Responses walk: a catalog walk that relays a Responses body
to an OpenAI Responses upstream (a Responses-first row, a GPT row's Responses arm, a mixed-row
failover) first strips the gateway's own reasoning items, whose id and Anthropic signature OpenAI
rejects; one `memmem` for `rs_gw` keeps every other body a byte relay. The items are cut out by
span (`peek::remove_items`), so every other byte of a stripped body (key order, a strict schema's
property order, spacing) is still the client's, and a prompt-cache prefix still matches. Budget-thinking Claude (before 4.6) 400s a tool loop whose final assistant turn does not
open with its thinking block; when a client sent none back (Vercel, LangChain, a Responses client
that drops reasoning items), that request goes without `thinking`, which Anthropic accepts. The
same rule covers a Claude model behind Chat Completions (OpenRouter's `anthropic/…`: any
Claude row's OpenRouter candidate), on a same-wire
relay and a translated walk alike: when the request asks for reasoning (`reasoning_effort`,
`reasoning`, `include_reasoning`, `thinking`) and its last assistant tool-call turn carries no
`reasoning_details` OpenRouter can replay (a signed `reasoning.text` or an encrypted entry), those
keys are dropped for that request — pi, the stock OpenAI SDK and LangChain echo at most a plain
`reasoning` string. The inverse also holds: a request that does not think loses the thinking its
assistant messages carry, since Anthropic on Bedrock, directly and behind OpenRouter, rejects it in
the final turn ("When thinking is disabled, an `assistant` message in the final position cannot
contain `thinking`"), and a tool loop is one turn: its first call 400s as much as its last
(Anthropic's own API accepts both, and Bedrock accepts thinking in a turn a later user message
answered; measured 2026-10-01). A request that does not think has no use for any of it and
Anthropic ignores it, so it goes from every assistant message rather than from a turn boundary the
gateway would have to guess (a message of only thinking keeps it: an empty one is a 400). "Does not think" is no reasoning key onto Chat Completions, and `thinking:
disabled`, or no `thinking` before 4.7, onto Messages; an adaptive-generation model thinks without
being asked, so its blocks stay. A Responses client with thinking off (pi) replays the gateway's
`reasoning` items, so without this its tool turn 400ed on claude-sonnet-4 (D79). A relayed body
that never says `reasoning` or `thinking` is not parsed (one `memmem` each). Structured output maps
`response_format` `json_schema` ↔ `output_config.format` ↔ Responses `text.format`; OpenAI JSON mode
(`json_object`) has no schema to give Anthropic and is dropped (OpenAI already requires the prompt to
ask for JSON). Inline PDFs map Chat `file` ↔ Anthropic base64 `document` ↔ Responses `input_file`.

**Reasoning and sampling follow the upstream model.** `translate::request` takes the id this
attempt's candidate receives and parses its Claude generation (`ClaudeGen`, any spelling:
`claude-opus-4-8`, `anthropic/claude-opus-4.8`, Bedrock's `global.anthropic.…`). On 4.7 and later
(and Fable, Mythos), `budget_tokens` and non-default `temperature` / `top_p` are 400s, so
`reasoning_effort` becomes `thinking: {type: adaptive}` plus `output_config.effort`, "none" becomes an
omitted `thinking` at effort `low` (several of these models reject `thinking: disabled`), and sampling
is dropped. Sonnet 5.5 is the exception for "none": it rejects `disabled` and an omitted `thinking`
is adaptive thinking, so "none" is `thinking: {type: between_tools}` at effort `low` (no extended
thinking; nothing else may sit in that object, and effort must be `high` or below). When the
history holds thinking and the request carries `block_binding` (below), which `between_tools`
rejects, it stays adaptive at `low`: keeping the conversation answerable outranks skipping the
thinking. 4.6 is the same with `xhigh` → `max`. Before 4.6, and for non-Claude models behind a
Messages-compatible API, effort becomes `budget_tokens` held below `max_tokens` (at most half, at
least 1024, none at all when `max_tokens` ≤ 1024), and sampling is dropped only alongside thinking.
Before this, an OpenAI SDK sending `reasoning_effort` or `temperature` to `claude-opus-4-8` got a
400. A client's own Anthropic `thinking` object on the OpenAI wire goes through the same mapping
(`{type: enabled, budget_tokens}` is a 400 on 4.7+, `{type: enabled}` without a budget a 400
everywhere). Where sampling survives it is clamped to Anthropic's 0–1, and `top_p` yields to
`temperature` (Claude 4.5-era models reject both together). Budget thinking with a forced
`tool_choice` is a 400 ("Thinking may not be enabled when tool_choice forces tool use"); the forced
call is the client's contract and reasoning a hint, so the thinking goes. Adaptive thinking takes
forced tool use (measured on 4.6, 4.8 and Opus 5).

The other direction has the same problem. `translate::OpenAiModel` parses OpenAI's own ids
(`gpt-4*`, `gpt-5*`, `gpt-6*`, `o*`; measured against Chat Completions and Responses on
2026-09-30) and every OpenAI-bound mapping (Messages → Chat Completions, Responses → Chat
Completions, Chat Completions / Messages → Responses) applies it: `max_tokens` becomes
`max_completion_tokens` (a 400 otherwise on every reasoning model), `temperature` / `top_p` go
unless the effort sent is `none` (reasoning models take only the default), and the effort is
clamped to what the family accepts (next value up, else the highest): GPT-4.x has none (the field
is "Unrecognized"), GPT-5 `minimal`–`high`, 5.1 `none`–`high`, 5.2+ `none`–`xhigh`, GPT-6
`low`–`xhigh`, `-pro` variants `medium`–`xhigh` (`gpt-5-pro`: `high` only), o-series `low`–`high`.
So `thinking: disabled` is `minimal` on GPT-5 and omitted on GPT-4.1, and `effort: max` is `xhigh`
or `high`. OpenRouter's `openai/…` ids get only the effort clamp: OpenRouter renames `max_tokens`
and drops sampling itself (measured) but passes `none` and `xhigh` through to a 400. gpt-oss, on
any host and in any spelling, gets the same clamp to `low`–`high` (reasoning is mandatory: `none` is
"Reasoning is mandatory for this endpoint", measured on OpenRouter). Other OpenAI-wire hosts (xAI,
DeepSeek, Kimi, …) keep the body as sent, except that an effort only OpenAI's newer families define
becomes the classic one: `xhigh` / `max` (what a large Anthropic `budget_tokens` or `effort: max`
maps to) → `high`, `minimal` → `low`. `stop` on a
model that rejects it (GPT-5+, o3) is still forwarded: dropping it would return text past
the stop sequence the client asked for.

**Forced tool use on models that reject it.** Claude Fable 5.1, Mythos 5.1, Opus 5.5 and Sonnet 5.5
400 on `tool_choice` `any` / `tool` (`ClaudeModel::forced_tool_choice`). For those, Chat `required`
or a named function becomes `auto` plus a closing mid-conversation system message ("Respond by
calling one of the provided tools." / "Respond by calling the `get_time` tool."), which is
Anthropic's documented migration for these models. Haiku 5.5 is not one of them: it accepts a
forced `tool_choice` (its migration guide; measured 2026-10-11), so it keeps the hard `any` / `tool`. The message is appended after the cache
breakpoints, so the cached prefix is untouched, and only when the request ends on a user turn (the
only place such a message is valid). It is an instruction, not a guarantee. Measured live
(2026-09-30): `required` with no fitting tool ("tell me a joke") still called a tool 6/6 on Sonnet
5.5 and Opus 5.5; a named tool that conflicts with the question was called 8/8, and Sonnet 5.5 also
called the tool that fit the question alongside it 4/4. Limiting it to one call made Sonnet pick the
fitting tool instead, so parallel calls stay allowed. Every other model keeps the hard `any` /
`tool`. `allowed_tools` has no Messages subset: `required` over one tool forces that tool, over
several forces any tool (trimming `tools` instead would rewrite the cached, thinking-bound prefix).

**Preserved thinking on a translated conversation.** Fable 5.1, Opus 5.5 and Sonnet 5.5 bind each
thinking block to the conversation that produced it (system, tools, every earlier message); a
replayed block whose prefix changed is a 400 ("bound to a different conversation") on accounts
created on or after 2026-08-31, and on any account whose request sets
`thinking.block_binding.prefix_mismatch_behavior`. The translator keeps the prefix append-only
where it can: a mid-conversation `system` / `developer` message stays in `messages` as a
`role: "system"` message (Opus 4.8+, Fable, Mythos, Sonnet 5.5+) instead of being folded into
top-level `system`, which used to rewrite the prefix, and the prompt cache, every time a client
appended one. Messages accepts such a message only right after a user turn and before an assistant
turn or at the end, so one placed elsewhere moves past the next user turn; with no user turn after
it (the request ends on an assistant turn) it joins top-level `system`, as it does on every other
model. The forced-tool instruction above cannot be made append-only: it exists only in the
gateway's request, so the client's next turn replays that turn's thinking without it. So every
translated request to one of those models on Anthropic's own API carries `block_binding:
{prefix_mismatch_behavior: "drop_block"}` (on an explicit `{type: adaptive}` when the client sent
no thinking; never with `between_tools`, which rejects it), and `proxy`'s `upstream_request_filter`
adds the `thinking-binding-controls-2026-08-01` beta, merged with any the client sent, from the
same model-id fact (`translate::messages_beta`), since headers leave before the body is
translated. The API then drops that block and every thinking block after it instead of failing.
Always set, not only when the history holds thinking: a thinking parameter that changes between
turns restarts the prompt cache. Measured live on Sonnet 5.5 with enforcement on: turn 2 after a
forced turn was the 400 without the field and a 200 with `thinking_dropped` with it; a client
appending a system message kept every block valid across three turns, where hoisting 400ed.
Bedrock and OpenRouter spellings get neither the field nor the header: whether those hosts accept
the beta is unverified, and the field without it is a 400. No Bedrock candidate serves one of those
models today; one that does would 400 a turn after a forced one on an enforced account.

**Unmappable input is forwarded, not dropped.** `input_audio`, a `file_id` or URL document, a
Files API image, a non-base64 data URI, `n` > 1, `logprobs`, audio output, Anthropic server and
Anthropic-defined tools (`web_search_…`, `bash_…`, `text_editor_…`: as an empty-schema function the
model would call one and nothing would run it), Responses hosted tools (`file_search`, `mcp`,
…), a Chat Completions client's `custom` tools onto Messages, `mcp_servers`, a Responses `prompt`
template and `top_logprobs` (onto Chat Completions and, through the intermediate Chat body, onto
Messages: D129), `stop` onto Responses, and Responses input items with no Chat Completions shape
(`computer_call_output`, `local_shell_call`, …, forwarded whole in their place in `messages`), and
a message whose role no dialect has (a typo, a framework's private role: forwarded whole, in place,
role unchanged, never turned into a user turn) have no equivalent on the other wire and change what
the client gets back. Only records of a hosted tool the provider ran itself (`web_search_call`,
`mcp_call`, …) are dropped: the client wrote none of it, and the answer that used it follows as a
message. So is a `compaction` item, OpenAI-held state (a summary only OpenAI can decrypt) that no
translated upstream can resolve: a compacted Codex session that fails over onto a translated
candidate runs on the history the client holds, a degraded answer rather than a 400. An
`item_reference` reaches translation only from inside a tool step, and is dropped there; one that
stands for an earlier turn is refused before any upstream (D175, see
[Stored-response references](#stored-response-references-item_reference)). The distinction from forwarding:
an item the gateway does not know is forwarded (the provider names it), and a known item that only OpenAI can read is
dropped when translating. A same-wire Responses relay keeps both. OpenAI's hosted search
(`web_search`, `web_search_preview` and dated spellings) is the one tool dropped leaving Responses,
unless the `tool_choice` names it: Codex offers it on every turn, by default over OpenAI's cached
index (`external_web_access: false`), which no other provider has; the model may use it or not and
the client runs nothing for it, so Codex works on with its other tools (it searches only when it
chooses to). Forwarded, it made Codex unusable on every Claude row (D78). Anthropic's server
`web_search` is not substituted: it always fetches the live web (what Codex's default opts out of),
bills per search, and a Claude row's OpenRouter and Bedrock candidates would each need their own
spelling, so a failover would change what the tool does. An explicit `null` (how OpenAI SDKs send
an unset option) is "not set" and is never forwarded; that includes Responses `instructions: null`,
which becomes no system message rather than one with null content (D102). A same-wire Chat
Completions relay to a host other than OpenAI (OpenRouter, xAI, Together, …) drops root-level nulls
too, by span (`peek::remove_root_nulls`; every other byte is the client's): OpenRouter 400s
`user: null`, which openai-python sends for `user=None`, so a Claude row's failover used to change
the outcome (D101). Translation runs in `request_body_filter`, after the request headers went
upstream, so the gateway cannot answer 400 itself; the field is passed through and the provider's
400 names it (each verified live, 2026-09-30). A non-http(s) image or file URL (`file://`) is never
forwarded in any shape, on any wire pair (Chat Completions ↔ Responses included); inline `data:`
URIs are not URLs and pass. Hints that change nothing about the response's shape (`seed`, penalties,
`logit_bias`, `top_k`, a message's `name`) are dropped, and so are `prompt_cache_key`,
`service_tier` and `verbosity` everywhere but OpenAI's own Chat Completions (which takes all three),
except that `service_tier: "priority"` onto a direct Anthropic candidate with fast mode becomes
`speed: "fast"` (D266, **Fast mode** above). A Messages client's `speed: "fast"` onto Chat
Completions or Responses (only a header-won walk that did not read the body can get there) is
forwarded for the provider to refuse.
Equivalents are mapped instead: legacy `functions` / `function_call` become the `tools` loop (a
legacy call gets an id from its message position, reused by its `function` result); a
Responses `custom` tool and its calls map to Chat Completions' `custom`, in requests and in
responses both ways (a Responses `custom_tool_call` item with its raw `input` ↔ a Chat
`tool_calls` entry of `type: "custom"`, streamed as `response.custom_tool_call_input.*` ↔
`custom.input` deltas; a grammar format's flat `{type, syntax, definition}` ↔ Chat's nested
`{type, grammar: {syntax, definition}}`, which OpenAI requires). Onto Messages, which has no
free-form tool, a Responses client's `custom` tool becomes a tool taking one `input` string, its
description carrying the grammar, and a call to it comes back as a `custom_tool_call` whose raw
input is that string (streamed whole once the arguments object is). A Responses `namespace` tool
(Codex groups its multi-agent and MCP tools in one) is flattened onto Chat Completions and Messages:
each member tool is sent as `{namespace}__{name}` (`{namespace}{name}` when the namespace already
ends in `_`), with the namespace's description ahead of its own, and a replayed call carrying
`namespace` is sent under the same flat name. The flat names are per-request state
(`translate::ToolNames`, built from the client's tools as the body is translated): each call that
comes back is named `{name, namespace}` again, in JSON and in streams. The tool message answering a `custom` call becomes a
`custom_tool_call_output` onto Responses (OpenAI rejects a `function_call_output` for it); a custom
call in history onto Messages keeps its name, its raw text as `tool_use.input: {"input": …}` (the
input must be an object); `tool_choice` and `parallel_tool_calls` go onto Chat Completions only
alongside `tools` (OpenAI 400s either without them; Messages and Responses accept both); a Responses named
`tool_choice` or `allowed_tools` nests its name the Chat Completions way and back; consecutive
Responses `function_call` items become one assistant message (OpenAI rejects the split form),
joined to that turn's text; consecutive same-role messages share one Messages turn, each keeping its
own text block (two strings are never fused into one), merged in place so a long run costs time
linear in its length (each merge copied the turn so far: 256 KiB of queued user turns took 4.4 s of
CPU, D217); an assistant refusal is text on Messages; a mid-conversation Anthropic
`system` message stays a Chat Completions `system` message in place; a Responses `developer`
message stays `developer` on OpenAI's own API and becomes `system` on every other Chat Completions
host (DeepSeek, Mistral, OpenRouter, … know no `developer` role; a same-wire Chat body gets the same off OpenAI and OpenRouter, see "`developer` off OpenAI"); tool `strict` crosses both
ways; structured output is `strict: true` onto OpenAI only when the schema qualifies (every object
closed with `additionalProperties: false`, every property required; Anthropic allows optional
ones); an Anthropic `tool_result` that is an error says so in the tool text (`Error: …`); Anthropic
tool search onto Chat Completions (which has no deferred loading) sends a `defer_loading` tool only
once a `tool_reference` in the conversation has loaded it, and the reference reads as
`Loaded tool: <name>` in the tool text; a
Responses `reasoning.summary` asks current Claude for `display: "summarized"`. Images or files a
tool returned stay with it: inside the `tool_result` on Messages, and on Chat Completions (whose
tool message holds text) as a user message right after the run of tool messages. Other hosts' tool
call ids (`functions.get_weather:0`) become `^[a-zA-Z0-9_-]+$` on Messages, identically on the
call and its result, with a hash of the original. An email address as `user` (Anthropic rejects
it as `metadata.user_id`) becomes its FNV-1a hash, stable per user. Chat Completions or Messages → Responses
sends `store: false` unless the client asked to store (OpenAI and xAI both store a response by
default). Tools, text, and usage still
round-trip. Anthropic requires `max_tokens`; a missing OpenAI value becomes 4096. On every catalog
walk, translated or not, a root `max_tokens` / `max_completion_tokens` / `max_output_tokens` above
the row's **published** max output (`ModelCard::output_cap`) is capped to it (never raised; spans
found by the same `peek::scan_buffered` walk that finds `model`, spliced in place by
`rewrite::ScannedBody::clamp_output_limits`). A limit that is
no whole number (a string, a fraction, an exponent, a negative) has no span to cap, so on such a row
the walk refuses the body with a 400 (`ai_rejections_total{reason="output_limit"}`) before any byte
goes upstream; `null` is no value and is left to the existing null handling. Claude Code sends
32000 or 64000, which gpt-4o-class rows (16384) answered with a 400. A row whose vendor publishes no
max output (Grok, Kimi, MiniMax, …) lists the `UNPUBLISHED_MAX_OUTPUT` placeholder and is not
capped: cutting 64000 to a figure that is not the vendor's would end answers early with
`finish_reason: length`. The catalog models one card per row, not a limit per candidate, so the
row's card is the limit on every candidate. The cap runs before translation, so a
thinking budget derived from the limit fits under it too. When the serving candidate is native
OpenAI Chat Completions (provider `openai`, `/v1/chat/completions`), a same-wire relay also respells
a root `max_tokens` as `max_completion_tokens`, which every OpenAI chat model accepts and which
its reasoning models require; with both present, the explicit `max_completion_tokens` stays and
the `max_tokens` member is removed (key offsets from the same scan, edited in place). Other
OpenAI-wire hosts keep `max_tokens`, the spelling they document. OpenAI→Anthropic
does not inject `stream_options`. Anthropic→OpenAI injects `include_usage` on the translated
Chat Completions body when streaming; Responses→Chat Completions does the same because injection
follows the **upstream** endpoint. A stock OpenAI SDK also does not send `anthropic-version`; the
gateway injects `2023-06-01` on a walk that lands on Messages. Usage/billing still parse the
**upstream** body. Responses ↔ Messages is composed through Chat Completions.

**Default cache breakpoints onto Messages.** OpenAI caches a repeated prefix by itself; Anthropic
caches only up to an explicit `cache_control` marker, and a stock OpenAI SDK never sends one. So a
Chat Completions or Responses client on a Claude row used to pay full input price for its whole
prefix every turn. When a request translated onto Messages carries no `cache_control` anywhere,
the gateway adds at most two `{"type":"ephemeral"}` markers: one on the last system block (or the
last tool when there is no system; tools render first, so one marker covers both), and, once the
request holds an assistant turn, one on the last non-thinking block of the last message so the next
turn reads the conversation back. A single-turn request gets only the prefix marker, since a write
costs 1.25× input and a one-shot never reads it. One client marker anywhere disables all of this.
A Chat client's marker on a whole message (rather than a content part) is kept on every role: on
each system or user text block, on an assistant turn's last non-thinking block, and on a tool
message's `tool_result`.
Same-wire Messages traffic is a byte relay and is never touched.

**Who pays for a cache write: whoever chose to cache.** When the gateway added the markers
(`translate::request_with_tools` reports it per attempt, into `TranslateState::gateway_cache`), the
client never asked for caching, so the writes they cause are the gateway's optimization and bill at
the input rate. The row folds them into `input_tokens` (on the `anthropic` wire, whose
`input_tokens` excludes writes; the `openai` wire's already includes them), reports
`cache_write_tokens` and `cache_write_1h_tokens` as 0, and records the count in
`gateway_cache_write_tokens` so the row still reconciles against the provider's usage, which calls
them cache writes (`Usage::bill_gateway_cache_writes`). The client is shown the same: the translated
`prompt_tokens` / Responses `input_tokens` is the whole prompt as before, with
`cache_write_tokens: 0`. An OpenAI-wire harness (the AI SDK's openai-compatible provider, pi's
Responses provider) reads no cache-write field and prices the whole prompt less cache reads at
input, which now matches the bill. A client that sent `cache_control` itself asked for the writes
and is billed and shown true cache writes, exactly as calling Anthropic directly; whether its wire
can display them is a limitation it shares with direct use. Cache reads are unaffected either way.

**A client's 1-hour TTL survives the OpenRouter failover.** A Messages client's `cache_control`
carries its `ttl` onto every candidate:

- **Anthropic and Bedrock:** relayed as bytes.
- **OpenRouter Chat Completions:** `copy_cache_control` copies it.

OpenRouter honours the TTL and bills 1-hour writes at 2× input. Probed on Haiku 4.5: 19,007 written
tokens cost $0.038. But its usage reports writes only as `prompt_tokens_details.cache_write_tokens`,
with no TTL split. So when every breakpoint on the Chat Completions body asks for `1h`
(`translate::chat_cache_is_1h`, reported per attempt into `TranslateState::cache_1h`), the row
records all the writes as `cache_write_1h_tokens` (`Usage::attribute_cache_writes_1h`).

A mixed request leaves the split unknown and reads as 5-minute writes. The price itself was already
right, because OpenRouter's `usage.cost` is pass-through. The token columns now agree with it. The
gateway does not log the request-side TTL; `cache_write_1h_tokens` is its record.

**What the client gets back.** Responses are translated in `translate::response_json_status`
(non-stream, withheld until end of stream) and `translate::SseBridge` (event by event). Every stream
pairing meets in Chat Completions chunks held as values, so Messages → Responses parses each event
once. Every Responses-upstream path (Responses → Chat Completions / Messages) is live for the
Responses-only models the catalog routes to `/v1/responses`, and is held to the same mapping:

- **Usage.** Anthropic's `input_tokens` counts only uncached prompt tokens; OpenAI's
  `prompt_tokens` and Responses `input_tokens` count the whole prompt. So `prompt_tokens` =
  `input_tokens` + `cache_read_input_tokens` + `cache_creation_input_tokens`, with
  `prompt_tokens_details.cached_tokens` = cache reads and `cache_write_tokens` = cache writes (the
  field OpenAI and OpenRouter use); the reverse subtracts. Responses usage always carries
  `input_tokens_details` and `output_tokens_details` (the schema requires them). A `message_delta`'s
  cumulative counts replace `message_start`'s. Billing parses the upstream body. On a request whose
  cache breakpoints the gateway added, cache writes show as uncached input to the client and on the
  row alike (see above).
- **Stop reasons.** `end_turn`/`stop_sequence` ↔ `stop`, `tool_use` ↔ `tool_calls`, `max_tokens` ↔
  `length`, `refusal` ↔ `content_filter`. `model_context_window_exceeded` and `pause_turn` become
  `length`: both leave the turn unfinished, and resending it is the remedy for either. A Responses
  client gets `status: "incomplete"` with `incomplete_details.reason` `max_output_tokens` or
  `content_filter`, and a terminal `response.incomplete`. OpenRouter's `native_finish_reason`, when
  it is an Anthropic stop reason, reaches an Anthropic client exactly. OpenAI's `message.refusal`
  becomes refusal text plus `stop_reason: "refusal"` (and a Responses `refusal` part); Anthropic's
  `stop_details.explanation` becomes `message.refusal`. Tool calls under a plain `stop` are still
  `tool_use`. No empty text block is invented.
- **Thinking.** An Anthropic client only ever receives signed `thinking` or `redacted_thinking`.
  OpenRouter streams Claude's signature in a later `reasoning_details` entry, so the bridge holds a
  thinking block (up to 8 MiB) until its signature arrives and emits it whole; `reasoning.encrypted`
  becomes `redacted_thinking`. Only payloads whose `format` is Anthropic's are trusted. Reasoning
  that never gets a signature — DeepSeek, gpt-oss, OpenAI summaries, a block cut off mid-way — is
  **dropped**: echoed back unsigned, it would 400 every later turn Anthropic serves. A Responses
  client gets each thinking block as a `reasoning` item (text as a summary, signature as
  `encrypted_content`); `redacted_thinking` has no Responses form and is dropped there. A Chat
  client gets what it must send back: `reasoning_content` (the text) plus the `thinking` array
  (the blocks). Streamed, the text arrives as `reasoning_content` deltas and each finished block —
  signed, or redacted — as one `thinking` list entry with its own `index`, so openai-python's
  accumulator (which requires an `index` on every list entry) keeps blocks apart and
  `messages.append(final.choices[0].message)` echoes exactly the signed blocks. A block that never
  got its signature is not offered for replay.
- **The Responses stream** is the full lifecycle: `response.created`, `response.in_progress`, and per
  item `output_item.added` → content events (`content_part.*`, `output_text.*`, `refusal.*`,
  `function_call_arguments.*`, `reasoning_summary_part.*` / `reasoning_summary_text.*`) →
  `output_item.done`, each with `sequence_number`, `output_index` and `item_id`, ending in
  `response.completed` carrying the whole `output` and usage. An upstream error is an `error` event
  (with the envelope under `error`, so an OpenAI SDK raises it) followed by `response.failed`, whose
  `error.code` is one of the closed set the Responses schema allows, plus the two real OpenAI also
  sends there, `context_length_exceeded` and `insufficient_quota` (`server_error` when the
  upstream's code is none of those; the `error` event keeps the upstream's own).
- **Streams that fail or stop mid-way.** OpenRouter reports a provider that died mid-generation as
  a chunk carrying `choices` _and_ an `error` (with `finish_reason: "error"`); that is an error, not
  a finish, for a Messages or Responses client (a Chat client on the same wire gets the relay). A
  stream that ends without saying how — no stop reason, no end marker — was cut short: the client
  gets an error (`code: "stream_truncated"`; a Chat client then its `[DONE]`), never an invented
  `end_turn` / `response.completed`. `proxy` reaches that flush only on a clean end of the upstream
  body (a close-delimited body, or a provider that stopped writing); an upstream that drops a
  chunked, sized or HTTP/2 body mid-way fails the request in Pingora, and the client's connection is
  cut instead.
- **Keep-alives.** Some upstream events map to nothing for the client: Anthropic's `event: ping`,
  OpenRouter's `: OPENROUTER PROCESSING` comment, and thinking the client's dialect does not carry
  or that the bridge holds until its signature arrives. Dropped silently, they left a translated
  client no byte for as long as the model thought, and a load balancer's or proxy's idle timeout
  (commonly 60–100 s) cut a stream that was alive. So a `feed` call that consumed at least one
  upstream event and produced no client output writes one SSE comment, `: keep-alive\n\n` (D251).
  Every SSE parser drops a line that starts with `:` (checked in the openai and anthropic SDKs,
  Python and Node, in `verify/clients`); the bridge writes no `id:` line, so openai-python's
  decoder, which would dispatch a blank event after an id, has nothing to repeat. The cadence is
  the provider's own pings (at most one comment per upstream event, never alongside real output),
  so it needs no timer and holds no state. None is written by a same-wire relay (it forwards the
  provider's pings and comments as they came), by an assembling bridge (its client waits for one
  JSON body), after an error, or after the client's terminal event. Billing reads the upstream
  bytes, so it is unchanged.
- **Nothing follows the client's terminal event.** Once a translated client has its `[DONE]`,
  `message_stop` or `response.completed`, nothing more reaches it: an upstream that writes past its
  own end (an error between a Chat usage chunk and its `[DONE]`, an event after `message_stop`) is
  dropped, where it used to hand the client a second ending on a turn that had completed (D124).
  The stream the client was sent then ends on its terminal event, which is what
  `terminal::TerminalTracker` reads to bill a close after the answer as `ok` (D120).
- **Stream lifecycles are states, not flags.** The bridge tracks the upstream's account as one
  one-way `Lifecycle` (`Open` → `Ended` | `Errored`; an error is itself an end), plus a Chat client's
  `[DONE]`, which follows either end. The Messages and Responses writers each track their client's
  stream as a `Phase` (`Unstarted` → `Open` → `Closed`), closed by the terminal event or an error.
  A combination no stream reaches, such as an error that never ended the response, cannot be
  written down.
- **Tool-call deltas** are keyed by `index`, else by `id`: an id repeated on every delta is one call,
  a reused `index` with a new id is a new call, interleaved deltas land on their own call, and a call
  opens only once its name is known. A `tool_use` block that closes with no argument bytes still
  gives a Chat or Responses client JSON: the `input` its `content_block_start` carried (a
  Messages-compatible host may send it whole there), else `{}` (a zero-argument call), as the
  non-stream body does. Onto Messages, parallel calls stream as sequential `tool_use` blocks
  (Anthropic never opens a block before closing the last): a call that appears while another's
  block is open waits, its arguments gathered, and opens once the open call's arguments are complete
  JSON (no valid byte can follow) or the stream ends. The end is found incrementally, scanning only
  the argument bytes new since the last step, with one parse to confirm it when the outer value
  (or a string argument) closes; a failed parse is not repeated until a byte arrives, and arguments
  that closed without being JSON stay not whole. An open call with no argument bytes is done once a waiting call's arguments start
  arriving (a zero-argument call; the upstream has moved on). A sequential upstream streams each
  call as it comes; one that interleaves argument deltas has the later calls held back.
- **Tool arguments keep their numbers as written.** Translation moves arguments between a JSON
  string (Chat Completions and Responses `arguments`) and a JSON value (Messages `tool_use.input`).
  Parsed into a `serde_json::Value`, an integer past `u64` became an `f64` and a long decimal was
  rounded (`-1.32417719719006e-11` came out `-1.3241771971900598e-11`, D127), so the model's own
  arguments were altered before reaching the client's tool or its replayed history. Arguments
  holding a number a `Value` keeps as an `f64` (a decimal, an exponent, a huge integer) now keep
  their text: a Chat `arguments` string becomes a verbatim stand-in that `translate::Exact` writes
  back as the original text, and every Messages body is parsed once with `KeepInputs`, which keeps
  the text of each `input` holding one (a body with such a number used to be parsed twice: plainly
  to find it, then with `KeepInputs`). Integer-only arguments come out as ordinary values, as they
  always did. serde_json's `arbitrary_precision` would have kept every number,
  but it is crate-wide and breaks `untagged` enums holding numbers, which async-nats' JetStream
  responses are. Measured (`benches/unit.rs`, `translate`): a Messages tool call with a decimal
  onto a Chat client 4.0 → 5.4 µs, the same with integers and 20 replayed Chat calls onto Messages
  unchanged. Streams already passed argument text through untouched.
- **Errors.** Any non-2xx JSON body is an error, whatever its shape (Bedrock's `{"message"}` has no
  `error` key); `message`, `type`, `code` and `param` survive, a string `error` is the message,
  OpenRouter's `metadata.raw` is quoted after its message with the provider's name, and a numeric
  `code` is a string on the OpenAI wire. OpenAI types with an Anthropic name get it
  (`server_error` → `api_error`, rate limits → `rate_limit_error`), and a body that names no type is
  typed from its status (Anthropic's closed set on Messages: 400 `invalid_request_error`, 404
  `not_found_error`, 429 `rate_limit_error`, 529 `overloaded_error`…; on the OpenAI endpoints 4xx
  `invalid_request_error`, 429 `rate_limit_error`, else `api_error`). The same endpoint on another
  vendor gets this too: a catalog walk buffers a non-stream error from a same-endpoint candidate and
  re-encodes it unless it is already the client API's envelope, so xAI's `{"code", "error":
  "<string>"}` reaches an OpenAI SDK as `{"error": {"message", "type", "code"}}` (D100), while
  OpenAI's own errors and OpenRouter's are relayed verbatim except provider-account remedies (see
  "Provider-account remedies" below). A context overflow carries what
  each client's harness compacts on: OpenAI's `context_length_exceeded` reaches a Messages client
  with its message prefixed "prompt is too long: " (Claude Code's trigger), and Anthropic's "prompt
  is too long" reaches a Chat Completions or Responses client with code `context_length_exceeded`
  (Codex's and the Agents SDK's).
- **Fields.** Every `chat.completion` and chunk has `created` and one `id`; Responses objects have
  `created_at`, items have `id`s (`msg_`, `fc_`, `rs_`) and function calls a `call_id`. An id the
  upstream did not give is minted (`…_gw…`), never a shared constant.
- **Not mapped:** server-tool blocks and hosted-tool items (only reachable through tools a
  translated client cannot declare), `choices` past the first, logprobs.

**Provider-account remedies (D174).** A provider error reaches the client verbatim — its status,
`type`, `code`, `param`, `Retry-After` and message — except advice about Beyond's own account with
that provider. OpenRouter's shared-pool 429 says "add your own key to accumulate your rate limits:
https://openrouter.ai/settings/integrations" beside `is_byok`, `limit_source:
upstream_provider_shared_pool` and `remedy_hint`; a gateway client has no OpenRouter account to add
a key to, and the text names the upstream behind the row and describes Beyond's account with it.
Billing and quota remedies do the same with Beyond's account state. So on a managed JSON error the
pool-key scrub (`Redact`, which already rewrites error bodies, before translation, capture and the
cache) also runs `remedy::neutralize` at end of body:

- **What counts.** A `message`, a string `error` (xAI) or OpenRouter's `metadata.raw` containing,
  case-insensitively, a phrase from `remedy::REMEDIES`, on a status about the account (401, 402, 403
  or 429), and always OpenRouter's `metadata.is_byok`, `limit_source` and `remedy_hint`. The
  phrases: "check your plan and billing details" (OpenAI's `insufficient_quota`; Gemini uses the
  same words); "credit balance is too low", `console.anthropic.com/settings` (Anthropic's billing
  400); "purchase more credits", "raise your spending limit", `console.x.ai` (xAI's spent credits
  or spending limit, which name Beyond's team id); "insufficient credits" (OpenRouter's 402);
  "insufficient balance" (DeepSeek's 402); "add your own key", `openrouter.ai/settings`
  (OpenRouter's shared pool, its key, credits and BYOK pages); `platform.openai.com/account`
  (OpenAI's billing page and organization rate limit, which names Beyond's org id);
  `anthropic.com/contact-sales` (Anthropic's organization rate limit, which names Beyond's org id);
  `console.groq.com/settings` (Groq's "Upgrade to Dev Tier"). A 400 or 404 is about the request
  and providers quote the request in it ("The model \`X\` does not exist", "Unrecognized request
  argument supplied: X", "X: Extra inputs are not permitted"), so a phrase there may be the
  tenant's own words and is relayed as written (D200).
- **Out of credit is structured, never a phrase (D200).** Whether the account is out of credit
  (`remedy::Neutralized::unfunded`, which cools Beyond's key for every tenant, below) is read only
  from what the provider sets and the request cannot: a `402` (OpenRouter, DeepSeek, Anthropic's
  `billing_error`), except OpenRouter's "This request requires more credits, or fewer max_tokens"
  (one request bigger than the balance; a smaller one is served); OpenAI's `insufficient_quota`
  `code` or `type` and Anthropic's `billing_error` `type`; and Anthropic's credit-balance `400` and
  xAI's spent-credits `403`, whose message must equal the provider's whole sentence (a prefix would
  not do: Anthropic's "X: Extra inputs are not permitted" starts with a name the tenant chose). A
  phrase anywhere in a message once decided it, so a model named "insufficient balance" cooled the
  key for every tenant, for free and repeatably.
- **What it becomes.** The message says what the error is, without the account behind it. A rate
  limit (a 429 that is not out of credit) reads "The provider is rate-limited upstream; retry
  later.": waiting clears it. A 429 that says the request alone is over the limit (OpenAI's TPM
  "Request too large ... The input or output tokens must be reduced in order to run successfully")
  is the exception, since no wait admits it: it reads "The request is larger than the provider's
  per-minute token limit admits; reduce the input or output tokens. Retrying it unchanged will not
  succeed." (D196; "retry later" sent clients round the same 429). Out of credit or quota, whatever
  its status (Anthropic's is a 400, OpenAI's a 429), or account advice on a 401, 402 or 403, reads "The provider cannot serve this
  request right now; retry later or use another model.": true without saying why, and a retry is
  served, since the walk now leaves that provider out (D180, below). A `raw` carrying a phrase is
  removed (a translation quotes `raw` after the message, so it would repeat), and the three metadata
  keys are removed. `type`, `code`, `param`, `metadata.provider_name` and the status and headers are
  kept, so an SDK raises the same typed error and retries on the same `Retry-After`.
- **What does not count.** Anything the client can act on carries none of those phrases, or
  arrives on a status about the request, and is relayed as sent: a context overflow, an unknown or
  invalid parameter (even one named after a phrase), a content-policy refusal, a plain rate limit,
  OpenRouter quoting an upstream's own error. An OpenRouter 404 naming its privacy settings page is
  relayed too, since a 404 may quote the request. An OpenAI organization rate limit
  does lose its "try again in 2s" with the rest of the message; `Retry-After` still says when.
- **Scope and cost.** Managed only: a BYO error is the caller's own account talking, and its remedy
  is one they can follow. Error paths only: a status >= 400 with a JSON body (<= 64 KiB) is held to
  its end and parsed once; a 2xx is never held or parsed, and the response head drops its
  `Content-Length` only on that error path (the rewrite changes the length). A body that is not a
  JSON object, an SSE error, or an error inside a 2xx stream is not rewritten. OpenRouter's root
  `user_id` on its errors is not a remedy and is relayed.

**Managed responses are never compressed upstream** (`accept-encoding: identity`; see "Usage
Extraction"). For translation it matters as much as for billing: a gzipped body reached a translated
client untranslated, or as plain text under `content-encoding: gzip`.

`/{provider}/…` is the escape hatch and does not consult the catalog. This arm is reached only after
a provider-table miss, so `/{provider}/…` traffic runs exactly the code it always did; `auto` is
refused as a provider name at boot so config cannot shadow it.

The name can live in the body because the gateway peeks it itself. Pingora's 64 KiB retry buffer is
enabled and `ModelScanner` is fed each new chunk once (a `model` after a long prompt is linear, not a
rescan per chunk). The whole body is read, never a stop at `model`: inbound Responses' `store` /
`previous_response_id` can sit after `input`, the cache hashes the whole body, and stock Python SDKs
put `model` **after** `messages` / `input` anyway.

- **A small body** (declared under 64 KiB) fits the buffer, so pingora replays it on the first
  attempt and on every failover.
- **A larger body** (or one of unknown length) outgrows the buffer. That leaves pingora nothing to
  send, since its retry buffer is gone and the client has nothing more to read, so the request is
  re-run as a pingora **subrequest** carrying the body
  (`AiProxy::relay_full_body`), whose response is piped to the client (`pipe_full_body`). The
  subrequest runs this same proxy with a gateway-only context (`FullBody`: the chosen row and
  Responses session field), so it does not peek again, does not charge the rate guardrail twice,
  and does not count as a second request. It does its own auth, walk, translation and `ai.usage`.
  Counted on `ai_full_body_relays_total`.
- **No `model` in the whole body:** 404. **Past `MAX_REQUEST_BODY`:** 413.

The pipe idle-watches the client while the subrequest runs, the way pingora's own proxy loop does
(pingora's `pipe_subrequest` does not poll the client when the body is preset). A client that hangs
up closes the subrequest's channels, so its upstream is aborted at once and a cut-short stream
bills its estimate, instead of a hidden-reasoning model generating for minutes after an ESC.

What the parent does for every attempt, so a relayed request behaves like any other:

- **One request.** Every attempt carries the parent's request id and sequence (`FullBody`), so the
  client's `x-beyond-request-id` names the row that bills, and `x-beyond-split`
  cannot pick a different primary per attempt (a 429 key walk stays on its vendor). An abandoned
  attempt (one that recorded a `RelayRetry`) still feeds the breaker but writes no
  `ai.usage` or `ai.payload` row.
- **One tenant slot, taken before the read.** `tenant_max_in_flight` is checked before the body is
  read in full, so it bounds the bodies held in memory, not only requests in flight: a tenant at its
  cap gets its 429 before uploading. The slot is a move-only guard (`concurrency::TenantSlot`, taken
  only with an `Identity`) that the request context holds and that releases it when dropped, so
  every way a request ends gives it back exactly once. The parent holds the slot across every
  attempt; attempts neither take nor release one. A client that stalls during that read gives it
  back at `client_read_timeout_secs`, HTTP/2 included (D265).
- **Abandoned attempts wind down first.** The next attempt starts after the abandoned one finishes
  (bounded at 2s), since it still holds that candidate's breaker permit and a half-open breaker has
  one.
- **A reset retries only before delivery.** An upstream connection that fails before any response
  header _and before the upstream had the whole body_ (a reset mid-upload, a write error) is retried
  on the same candidate once, then the next, which pingora cannot do for a body past its buffer.
  After delivery it is not retried at all — see "A delivered body is never sent twice" below.
- **HTTP/2 clients.** Pingora builds a subrequest by rendering the parent's header as HTTP/1.1; an H2
  parent renders as `HTTP/2`, which that parser rejects. The header is rendered as HTTP/1.1 with the
  body's real `Content-Length` and a `Host` from `:authority`, then restored.
- **No silent hang.** An attempt that ends with neither a response nor an error (a panic) is a 502,
  never a connection left open with nothing written. The parent awaits the attempt's task (bounded
  at 2s) and logs a panic at error with the request id and the panic message ("full-body attempt
  panicked"), so the 502 has a log line that explains it (D207).
- **A client that left ends the walk.** An attempt whose pipe ended with a downstream error (the
  client hung up, a write to it failed) ends the request, whatever retry the attempt recorded: a
  re-run would send the whole body to another candidate or key for a client that is no longer
  there, a generation billed upstream that nobody reads (D206).
- **`Expect: 100-continue`** is answered before the body is read (curl waits a second for it).

Before this, a body whose `model` was past 64 KiB was a 404, and one where the read that found it
also ended the body hung until the client timed out (openai-python batches of ~150 embeddings
inputs, or any long agent turn). A Responses turn with `previous_response_id` past 64 KiB was taken
for a one-shot and translated onto Chat Completions, which dropped the conversation. And no body
past 64 KiB could fail over (see "Status-based failover, and where it stops").

Three things differ from the provider-routed path, all consequences of the client no longer naming
the provider:

- **The upstream path comes from the catalog, per candidate.** Providers disagree on where an
  endpoint lives and the disagreement is _not_ a prefix: Anthropic serves Messages at `/v1/messages`
  from a base carrying no path, OpenRouter serves Claude at `/api/v1/chat/completions`. No client
  suffix is correct for both, so each candidate states its path outright and the request's
  `ForwardPath::Catalog` is set from it per attempt (a `/{provider}` route sends
  `ForwardPath::Stripped`, its own path less the segment; the bare default
  `ForwardPath::Inbound`). The client points its SDK at `/v1` (or `…/auto`) and the row decides.
- **The model id is rewritten per attempt.** Providers essentially never share a string —
  `claude-opus-4-8` at Anthropic is `anthropic/claude-opus-4.8` at OpenRouter — so the body's `model`
  is spliced to whatever the serving candidate calls it (`peek::scan_buffered` reports the value's
  byte span). Because the body may change length, catalog-walk requests are buffered and re-framed
  exactly as the injection path is; the two are one predicate (`BodyPlan::rewrites_body`, decided
  once per attempt).
- **OpenRouter is asked not to compress.** OpenRouter's context compression is on by default for
  endpoints of 8K context or less: an over-window prompt has its middle dropped and is answered
  (gpt-4 through OpenRouter returned 200 to a 10,601-word prompt). An attempt on an OpenRouter
  Chat Completions candidate gets `"plugins":[{"id":"context-compression","enabled":false}]`
  spliced just inside the root object, OpenRouter's documented switch, so it answers the context
  error every other host does. A body that already names `plugins` is the client's choice and is
  left as sent.
- **It is managed-only on `/auto`, and on `/v1` only for managed keys.** A BYO token belongs to one
  provider, so selecting among candidates would be a guess and failing over would hand one vendor's
  key to another. BYO on `/auto` → 400. BYO on `/v1` is unchanged dialect-default passthrough.

Failover covers both shapes: a candidate that will not **connect** (refused, timed out, or absent
from DNS) and one that **answers with a 5xx**, provided nothing has gone downstream yet and the
request body is still replayable. Candidates whose breaker is open are skipped without an attempt.
See "Status-based failover, and where it stops" for the 5xx path and its one real limit.

Catalog rows live in `providers::catalog`, shared with the agent. A row's `wire` is the _client
default_ (what the primary speaks, and what a bare `/v1` caller is assumed to send). Its `price` is
the standard list card published on `GET /v1/models`, not a rate the proxy applies to `ai.usage`.
Candidates may list Messages and Chat Completions (or Responses) together — Claude's OpenRouter arm is Chat
Completions. Each attempt translates the **original** client body onto **this candidate's** path
(`endpoint_of_path` / `wire_of_path`); injection (`stream_options`) follows the upstream candidate,
not the client. Billing dialect is the serving candidate's path, never the row or the provider
table. Sending the wrong wire would trip the dialect-mismatch guard and emit a zero-token billing
row. `/{provider}/…` never translates. Do not invent mixed endpoint types inside one candidate
path. GPT session-state Responses is a **parallel arm** (`ModelRoute::responses`), not mixed into
`candidates`, so the session pin and `stream_options` injection stay on that walk.

**Wire belongs to the serving candidate's path, not the provider and not only the row.**
`ProviderSpec::wire` is one value per provider and that is an approximation: OpenRouter serves the
OpenAI wire at `/api/v1/chat/completions` _and_ a genuine Anthropic Messages wire at
`/api/v1/messages`, and Fireworks is the same story from the other side
(`agent_core::dialect::is_fireworks_anthropic_wire_model`). `request_filter` seeds dialect from the
row; `upstream_peer` overwrites it from the candidate about to be dialed. Reading the provider there
fails silently in the worst way — an Anthropic response meets the OpenAI extractor, trips the
dialect-mismatch guard, and bills zero tokens. A provider-routed `/{provider}/…` request follows the same rule
with no catalog: its dialect, and with it `stream_options` eligibility, is the **forwarded path's**
wire (`route::Endpoint::of_upstream_path`, a sub-resource reading as its parent), so
`/openrouter/api/v1/messages` meters with the Anthropic extractor and `/anthropic/v1/chat/completions`
with the OpenAI one (and gets `include_usage`).

That is what makes **Claude failover real today**: every Claude row Anthropic still serves
(Fable 5 / 5.1, Opus 5 / 5.5, Sonnet 5 / 5.5, Haiku 4.5 / 5.5, plus the 4.x snapshots Opus 4.5 / 4.6 /
4.7 / 4.8 and Sonnet 4.5 / 4.6) routes to Anthropic first and falls back to OpenRouter's Chat Completions endpoint
under the vendor-slug spelling (`claude-opus-5` → `anthropic/claude-opus-5`; `claude-opus-4-8` →
`anthropic/claude-opus-4.8`). `claude-haiku-4-5`, `claude-haiku-5-5` and `claude-opus-4-8` insert
Amazon Bedrock's Messages API as an independent second source
(`us.anthropic.claude-haiku-4-5-20251001-v1:0` / `us.anthropic.claude-haiku-5-5` /
`us.anthropic.claude-opus-4-8`) before OpenRouter. GPT rows do the same shape on the Chat
Completions wire (`gpt-5.2` → `openai/gpt-5.2`) plus an OpenAI-only `/v1/responses` arm —
the table covers the current 4 / 4.1 / 4o / 5 / 5.x / 6 and o-series ids OpenRouter listed on
2026-09-19. From GPT-5.4 on (`gpt-5.4*`, `gpt-5.5`, `gpt-5.6-*`, `gpt-6-*`, `gpt-6.1-sol`) the OpenAI
candidate is `/v1/responses` too: OpenAI's Chat Completions answers function tools with any
reasoning effort with a 400 ("use /v1/responses or set reasoning_effort to 'none'"), and GPT-5.6
and GPT-6 reason by default, so every tool call failed there; a Chat Completions or Messages
client is translated onto Responses. xAI `grok-*` rows reach xAI over `/v1/responses` too
(`xai_responses_first`; OpenRouter Chat Completions failover, `grok-4.6` → `x-ai/grok-4.6`): xAI
serves multi-agent only there, reads PDFs only there, and calls its Chat Completions deprecated
(docs.x.ai "Migrating to Responses API"). Chat Completions and Messages clients are translated
onto it with `store: false`; checked 2026-10-01 against xAI's docs and API, its Responses usage
counts cached tokens inside `input_tokens` and reasoning inside `output_tokens`, which xAI's own
per-request `cost_in_usd_ticks` matches exactly on every grok row (catalog sweep CAT-7). So a Chat
client on a grok row now sees OpenAI's convention, `completion_tokens` with reasoning inside, where
xAI's own Chat Completions reports reasoning beside it; and the translated answer carries no
`cost_in_usd_ticks` (a Responses client gets xAI's usage as sent). The same
Chat Completions helper covers every other pool-keyed host: DeepSeek (`deepseek-flash` fails
over to Together's `deepseek-ai/DeepSeek-V4.1-Flash`, then `deepseek/deepseek-v4.1-flash`;
`deepseek-v4-pro` to Together's `deepseek-ai/DeepSeek-V4-Pro-0813`, then OpenRouter's
`deepseek/deepseek-v4-pro-0813`, the same snapshot: OpenRouter's bare `deepseek/deepseek-v4-pro` is
the older 0423), and the Groq/Together llama /
qwen / open-weight ids people send (`openai/gpt-oss-120b` names Groq, Together and Fireworks:
one of OpenRouter's hosts answers a forced tool call with an empty `finish_reason: "error"` 200;
Kimi K3 / MiniMax M3 do the Together + Fireworks + OpenRouter shape, and GLM-5.2 Together +
OpenRouter since Fireworks ended its serverless on 2026-09-25). A
fallback must serve the model the row names, so a retired vendor id is removed with its row
(`deepseek-chat`, `deepseek-reasoner` and `mistral-nemo`, whose OpenRouter fallbacks were other
models). The Mistral `-latest` rows (Large, Medium, Small, Ministral 3B / 8B / 14B, Codestral)
were removed by owner decision until there is an `AI_POOL_KEY_MISTRAL` (D156): with no Mistral
key, their only reachable candidate was OpenRouter, whose only host for each is Mistral on
OpenRouter's own upstream key. That limit is shared with every OpenRouter customer, so it 429s
whatever our traffic does, and a pool-key walk cannot help. The `mistral` provider and its
`/mistral/…` route remain, so bringing them back is the key plus the rows. The Together-primary
Qwen rows (Qwen3.6 Plus, 3.7 Plus, 3.7 Max, 3.8 Flash) keep OpenRouter as their failover, though
OpenRouter's only host for them is Alibaba on that same kind of shared upstream limit. Together
serves them first, and the failover works when OpenRouter's pool has room (live, 2026-10-01: all
of their OpenRouter cells pass). When it is saturated, the failover attempt gets OpenRouter's 429,
relayed with its `Retry-After` and with the account remedy rewritten (D174). Expect that
occasionally on these failovers. It is not a gateway fault. Qwen3.8 Max Prime and Omni Flash have
no Together copy and no other OpenRouter host, so they are OpenRouter-only rows on that pool
outright (owner decision, 2026-10-11): the same 429 reaches their clients whenever it is
saturated. Likewise, a candidate the host
reserves for Enterprise or dedicated deployments is not listed
(Groq `llama-3.1-8b-instant` / `llama-3.3-70b-versatile` / `minimaxai/minimax-m2.7`, the
Fireworks Llama 4 / Kimi K2.6 / GLM 5.1 / GLM 5.2 / Llama 3.3 ids, Together Kimi K2.7 Code, GPT-OSS 20B,
Gemma 4 31B, Gemma 4 26B A4B and Qwen2.5 7B Turbo), nor one the host has retired (Together's Llama 3.3 70B Turbo,
gone 2026-10-22, which leaves `llama-3.3-70b-versatile` an OpenRouter-only row).
Rows left with only OpenRouter keep their names as OpenRouter-only rows. These ids are recorded in
`verify/catalog_truth.toml`, and `no_candidate_is_retired_or_not_serverless` keeps them out. Those
rows have no Responses arm — `previous_response_id` is OpenAI's store. OpenAI serves some GPT ids only
on the Responses API (`gpt-5-pro`, `gpt-5.x-pro`, `gpt-5.3-codex`): their OpenAI candidate
is `/v1/responses` (a Chat Completions or Messages client is translated onto it), with OpenRouter
Chat Completions as the failover.
Rows whose first-party API does not serve our keys (the `-pro` ids OpenAI does not serve this
account; the Groq/Fireworks/Together ids above that a serverless key cannot reach) are
OpenRouter-only. Every row and candidate is
verified against the live providers by `catalog_rows_are_servable` in `tests/smoke.rs`, and the
failover itself by `model_route_fails_over_to_a_real_provider`.

**A model its maker retires leaves the catalog, even where another host still runs it.** Claude
Opus 4.1 and Sonnet 4 (retired at Anthropic 2026-08-05 and 2026-06-15) and GPT-5.1-Codex / -Max /
-Mini and GPT-5.2-Codex (shut down by OpenAI 2026-07-23, still in its `/v1/models` listing) were
OpenRouter-only rows served from Bedrock or Azure; they were removed (D181), and a request for one
is a catalog miss (404). The gateway never remaps a requested model to the vendor's successor,
except a name in `providers::catalog::ALIASES`: a row catalog-drift removed because every
candidate retired while a newer row in its line exists, which `for_model` resolves to that row
(served, logged and billed under the successor's name).
So did gpt-4, gpt-4-turbo, gpt-4.1-nano, o1, o1-pro, o3-mini and o4-mini, by owner decision
ahead of OpenAI's 2026-10-23 shutdown (D243): recorded `retired` with that date, a request for one
is a 404 like any unknown model. MiniMax M2.7 went too (D182): its one candidate, OpenRouter, sends every forced tool call and
JSON-schema request for it to hosts that answer 410 Gone, so no candidate could serve its card.
`verify/catalog_truth.toml` `[[retired]]` records each retirement with the vendor's notice: a
`retired` date keeps the row and its candidates from coming back
(`no_candidate_is_retired_or_not_serverless`, `no_catalog_row_outlives_its_retirement`), and a
scheduled `retires` date keeps the row until that day. From 14 days before it the same test
prints a warning naming the row and date; it fails only under `CATALOG_RETIREMENT_STRICT=1`,
which the weekly `deep.yml` job sets, so the calendar never fails an unrelated PR and the row is
still removed before the date (Claude Sonnet 4.5 on 2026-11-30; gpt-5, -mini, -nano, -pro, o3 and o3-pro on
2026-12-11). `GET /v1/models`
does not carry the date: neither the OpenAI list shape nor Anthropic's `/v1/models` has a
deprecation field. The live cells `CAT-16::raw::{provider}::{row}` (`crates/verify/tests/catalog_live.rs`,
listing calls only) hold every candidate to its vendor today: listed by the vendor's own models
API (Together: in its serverless table; Bedrock: an `ACTIVE` inference profile over a model that
is not `LEGACY`), or, on OpenRouter, at least one endpoint up in the last 30 minutes and one that
takes each capability the card lists; and every deprecation notice the vendor (or, for an
OpenRouter slug, its maker) publishes for the id is recorded. `CAT-16::raw::{anthropic,openai,xai}::new-models`
fails on a model those vendors list in a family the catalog carries (Claude; GPT and the o-series;
Grok; text generation only, aliases not snapshots) that is neither a row nor recorded in
`[[not_carried]]` with a reason, so a release shows up as a red cell. Together and OpenRouter list
hundreds of models, so their gaps (recent models in the namespaces the catalog carries) are a
report, `VERIFY_CATALOG_GAPS=1`, not a failure.

**Keeping the catalog current is automatic where a rule decides.** The daily catalog-drift
workflow (`.github/workflows/catalog-drift.yml`; by hand, `gh workflow run catalog-drift.yml`)
runs `rates-sync catalog-drift`, plain Rust over the vendors' listings, deprecation pages and the
rate snapshots. A newer version of a carried line on the same hosts and in the same feature class
becomes a generated row; a candidate retiring within 14 days leaves its row (a whole row becomes
an alias of its successor). Each is one `catalog/<slug>` PR, opened only after that row passes
CAT-1, BIL-13 and CAT-7 live through a gateway built from the PR (`VERIFY_CATALOG_ROW`), and it
merges itself once CI is green. Anything a rule cannot settle (a new family or host, a feature
or pricing-tier difference, a retiring primary, a failed live test) is listed in the open
`catalog-drift` issue. The rules are `crates/providers/ARCHITECTURE.md`, "Catalog maintenance".

**What that failover does and does not cover.** On the three Bedrock-backed rows, Bedrock is the
independent second source: a different account, a different network path, and AWS's own serving of
Claude. OpenRouter is the last candidate and covers failures that are on our side of the wire
(egress blocked, our Anthropic or Bedrock key throttled) but is not independently guaranteed — it
picks its own backend per request and has been observed serving these ids from Anthropic directly
_and_ from Bedrock. A 5xx from Anthropic on those rows therefore fails over to Bedrock first;
OpenRouter is what is left if Bedrock is down or unkeyed too. Other Claude rows still go
Anthropic → OpenRouter until a live-verified Bedrock inference-profile id is added.

**Fine-grained tool streaming on the Bedrock arm (D272).** Claude Code and this repo's agent mark
each tool `eager_input_streaming: true` (the older spelling is the
`fine-grained-tool-streaming-2025-05-14` beta). A Messages client's body is relayed to Bedrock as
bytes, so the field went too. But only Bedrock's newer serving stack takes it. The claude-api
skill says older deployments (Haiku 4.5 among them) answer the unknown field with a 400, and a 400
is relayed, not failed over. So an Anthropic outage would have turned every tool request on those
rows into a hard failure at the very candidate meant to absorb it. Whether a candidate takes the
field is a per-candidate capability, `providers::catalog::serves_eager_input_streaming`: true for
direct Anthropic and for the Bedrock profiles in `BEDROCK_EAGER_INPUT_STREAMING` (an allowlist, so
a new Bedrock row starts without it), false for every other Bedrock candidate. Today the allowlist
is `us.anthropic.claude-opus-4-8` alone. It matches Claude Code's model catalog, which enables the
field on Bedrock for Opus 4.7+, Sonnet 4.6+ and Fable, and never for either Haiku.

On an attempt at a candidate that doesn't take it, `request_body_filter` cuts each root `tools`
element's `eager_input_streaming` member out by span (`translate::strip_eager_input_streaming`;
every other byte stays as sent), and `retain_managed_client_headers` drops the beta token. The only
cost is granularity: Bedrock buffers each tool parameter before streaming it. The cut is per
attempt, on the replayed client body, so direct Anthropic still receives the client's exact bytes,
and its prompt cache key never moves. The Bedrock-bound body is stripped the same way on every
turn, so Bedrock's own cache key is stable too. A candidate on another wire never sees the field:
translation rebuilds each tool from its name, description and schema.

### Stored-response references (`item_reference`)

**What it is.** A Responses input item `{"type":"item_reference","id":"msg_…"}` stands in for an
item of an earlier response that the upstream stored: OpenAI expands it from its own store. The
Vercel AI SDK's default OpenAI model (`openai(model)`, the Responses API) sends no `store`, so it
takes the upstream to be keeping every response, and on every later call it sends each earlier
assistant text or reasoning item that has an id as an `item_reference`
(`convertToOpenAIResponsesInput` in `@ai-sdk/openai`, gated only on
`providerOptions.openai.store ?? true` and the part's `itemId`). Client-executed tool calls always go
in full: a `function_call` and its `function_call_output`.

**Why the gateway cannot resolve it.** The gateway is stateless: it stores no customer content, so
it holds no copy of an answer it translated. On a row with no Responses arm (Claude, Bedrock,
OpenRouter, Together, the failover rows, grok) no upstream holds the item either: Anthropic and
Together have no such store, a translated response was never stored anywhere, and grok goes to xAI
as `store: false` (D145; xAI answers an `item_reference` 422 "unknown item type"). Nor can the response
steer the SDK into sending items in full: it takes `itemId` from each output item's required `id`,
fixed at `response.output_item.added` before the content exists, and never reads
`response.store`. A translated response still says `store: false`, truthfully.

**The rule** (`translate::turn_reference_in_input`, in the same single pass over `input` as the other
session fields; no extra parse). Read `input` as model steps: a **step** is a maximal run of
`item_reference`, `reasoning`, `function_call` and `custom_tool_call` items, ended by any other item
(a user or assistant message, a tool output) or by the end of `input`.

- A reference in a step that holds a call is the preamble text or reasoning of the step that made
  the call. It is **dropped**: translation skips it, and a Responses relay off the row (grok's xAI
  candidate) cuts it from the body (`translate::strip_item_references`). The call and its output
  are sent in full. This covers several references in a row, a reference then a reasoning item then
  the call, parallel calls, text the model wrote after the call (a reference between the call and
  its output), and every step of a multi-step loop.
- A reference in a step with no call stands for an earlier **turn**: followed by a user message,
  at the end of `input`, the whole `input`, or before a tool output with no call in its step. It is
  a **400** `invalid_request_error` that names `item_reference` and the remedy, before any upstream
  is contacted (`translate::session_field_refusal`).

**Why.** Dropping a turn means the model answers a conversation without its own earlier answers, and
says so with confidence: live, Claude replied "NO-REPLY" when asked to repeat what it had said, and
Llama invented a different number. That is never acceptable silently, so it is a named refusal. A
tool step's preamble ("Let me check the weather.") or reasoning is not a turn: the call and its
result say what the step did, the model loses nothing it needs, and refusing it would break every AI
SDK tool loop whose model wrote a sentence before calling a tool (D175's first fix did exactly
that).

**GPT rows** relay every `item_reference`, a tool step's and a turn's alike, to OpenAI's Responses
arm: OpenAI holds the items it stored, and resolves them. Each id must be one the gateway issued to
the same tenant, and goes upstream as OpenAI's own id (see [Tenant-bound Responses ids](#tenant-bound-responses-ids-signed_idrs)). Rows with no store
sign and check nothing, so this rule applies there unchanged.

**OpenRouter's own Responses API** (verified live 2026-10-01) silently drops an `item_reference` it
does not know and answers anyway: the silent loss this rule exists to prevent. Claude rows reach
OpenRouter over Chat Completions, so the gateway's rule applies before it.

**Client remedy.** Send earlier items in full. With the AI SDK's OpenAI provider on a non-GPT model,
set `providerOptions: { openai: { store: false } }` (the SDK then sends every item as content), or
use a provider that never sends references: `@ai-sdk/anthropic` (the `/v1/messages` wire) or
`@ai-sdk/openai-compatible` (Chat Completions). The 400 says this.

### Tenant-bound Responses ids (`signed_id.rs`)

**The problem.** Every managed tenant reaches OpenAI through Beyond's pool key, so every response
OpenAI stores (`store` defaults to true) lives in one organization: its response id (`resp_…`),
its conversation id (`conv_…`) and its output item ids (`msg_…`, `rs_…`, `fc_…`, …). OpenAI
resolves any of them for whoever holds the key. `previous_response_id` and `conversation` continue
the conversation, an `item_reference` expands the item, and so does a **full** input item carrying a
stored item's `id`: OpenAI answers it from the store, not from the content sent (live, 2026-10-01:
an assistant message with a stored `msg_` id and the content "Hello there." was quoted back as the
stored text; D231). A tenant holding another tenant's id (a log, a ticket, a client bug) could read
and continue that tenant's conversation (D230). OpenAI isolates organizations; the gateway isolates
tenants, and stays stateless doing it: no mapping is stored, ids are signed.

**Where it applies.** Managed traffic that relays the Responses wire to a store: inbound
`/v1/responses`, `/v1/responses/compact` and `/v1/responses/input_tokens` on a row with a Responses
arm (every GPT row; `signed_id::catalog_applies`), and a managed `/{provider}/…/responses` (and its
`compact` / `input_tokens`). BYO keys are the caller's own organization and are never touched. A
row with no Responses arm (Claude, grok, …) has no store behind it: a translated answer's ids are
the gateway's or another vendor's, nothing upstream can resolve them, and grok goes to xAI as
`store: false` (D145). Those ids are neither signed nor checked, so D175's `item_reference` rule
runs there unchanged.

**Out.** In a 2xx, every provider id is rewritten to a signed id bound to the caller's tenant: the
response object's `id`, `previous_response_id`, `conversation` (string or `{id}`) and each `output`
item's `id`, in a JSON body and under every SSE event's `response`, plus `item.id`
(`output_item.*`) and `item_id` (every content event). The same provider id signs the same way on
every event and every response, so a client that joins items by id still can. An error body is
relayed as sent. The rewrite runs after the usage taps (which read the upstream body) and before
capture, the cache (keyed by tenant, so a hit replays the tenant's own ids) and the terminal
tracker.

**In.** Root `previous_response_id`, root `conversation` (a string, or an object's `id`) and the
`id` of **every** `input` item are checked against the calling tenant. Every occurrence of each key
is checked, whatever its spelling: a duplicate key, or one written with escapes
(`"previous\u005fresponse_id"`), is what a provider's parser decodes. An id that verifies is
replaced by OpenAI's own id before the body leaves; nothing else changes. One that does not (a raw
`resp_…`, another tenant's, an altered one, one signed under a key since removed, a client's own):

- as `previous_response_id`, `conversation` or an item reference (`type: "item_reference"`, or an
  item with neither `type` nor `role`), which have nothing else to read, is a **400**
  `invalid_request_error` naming the field ("previous_response_id does not belong to this
  tenant…", `ai_rejections_total{reason="foreign_id"}`);
- on a full item, which carries its own content, is **cut**: OpenAI reads an item with no id from
  its content (live, 2026-10-01: a message, and a reasoning item with `encrypted_content`). Codex
  mints its own ids for the messages it writes (`msg_<uuidv7>`), and a translated row's answer
  carries the gateway's or another vendor's; neither is OpenAI's, and neither is refused.

On a catalog walk the body is in hand before
connecting, so the upstream never sees the request (a large body is checked in `relay_full_body`
before its first attempt). A `/{provider}` body streams through, so it is checked as it is
rewritten in `request_body_filter`: its request headers have already left, but not one byte of its
body does, so the provider never processes it. On a catalog walk the gateway's own reasoning items
(`rs_gw…`, D50) are cut first, by the same `translate::strip_gateway_reasoning` the relay uses, so
their ids are neither checked nor sent.

**Format.** The provider id's prefix (everything through its first `_`) is kept, so SDK schemas and
prefix checks pass. When the rest is lowercase hex (every OpenAI id: a prefix and 50 hex digits),
it is packed; any other id is kept verbatim with the tag appended:

```
packed   = prefix "x" kid base64url(hex_decode(rest) || tag)   resp_x1…: 62 chars for a 55-char resp_
verbatim = provider_id "_v" kid base64url(tag)                  25 chars longer
tag      = HMAC-SHA256(secret[kid], "beyond-ai/signed-id/v1" 0x00 || kid || tenant_id_le64 || provider_id)[..16]
```

`kid` is one character `[0-9A-Za-z]`. Only base64url and the provider's own characters appear, so
an id is URL-safe whenever the provider's is. OpenAI caps every id it accepts at 64 characters
(`previous_response_id`, `conversation`, `input[].id`; measured 2026-10-01: "Expected a string with
maximum length 64"). A packed id stays under that cap (`resp_` 55 → 62, `msg_` 54 → 61, `rs_` 53 →
60), so a client that sizes ids by OpenAI's own limit keeps working. The SDKs constrain nothing:
openai-python, openai-node and the AI SDK type ids as plain strings.

**Guarantees.** An id verifies only for the tenant it was issued to (the tenant id is inside the
MAC), so tenant B can present neither A's signed id nor the provider id inside it (a raw id never
verifies). Ids belong to the tenant, not the key: any of a tenant's keys may send them back. The tag
is 128 bits, half of SHA-256's output, the truncation RFC 2104 §5 recommends (no less than half the
hash and no less than 80 bits). A forgery is an online guess through the gateway, which rate-limits
each credential, at 2^-128 per attempt. The provider id inside a signed id is readable, not secret:
what is enforced is the binding.

**Rotation.** `id_signing_keys` maps kid → secret (base64 of at least 32 random bytes;
`AI_ID_SIGNING_KEY_<KID>`), and `id_signing_kid` names the one that signs new ids (optional with
one key). Verification takes the key named by the id's own kid, so ids issued under a previous key
keep verifying while it stays listed. Add the new key to every replica first, then switch
`id_signing_kid`, and keep the old key at least as long as OpenAI keeps the responses (30 days by
default). A replica without the new key refuses an id signed under it (see
[Running several replicas](#running-several-replicas)). A malformed key or kid is a boot failure, and so is **no key on a deployment that has
`signing_keys`** (one that serves managed traffic): it refuses to start, naming
`AI_ID_SIGNING_KEY_1`. A BYO-only deployment stores nothing on Beyond's accounts and needs none.
(The request path still fails closed with a 503, `reason="id_signing_unset"`, if it ever reaches a
store relay without a signer.)

**Cost.** Only these relays pay it. A response line without `id"` is copied after one `memmem`; one
with it gets one structural pass over its root members, and a memo of the last few ids means a
delta event pays no HMAC for an item already signed (see [Benchmarking](#benchmarking)). A JSON
body is held whole (at most `translate::MAX_TRANSLATE_BUFFER`) and loses its `Content-Length`.

### Identity (`key.rs`)

Virtual key format: `bai_vN.{kid}.{payload}.{sig}`. All versions are **stateless Ed25519** — no
database, no network call. The keyring holds multiple `kid` → public key mappings simultaneously
(zero-downtime rotation: add the new kid, deploy, remove the old kid, or publish it at runtime, see
[Live signing keys](#live-signing-keys)). A tampered or forged key
that carries a managed prefix (`bai_v1` / `bai_v2` / `bai_v3`) is **fail-closed: 401**, never BYO. One
branch in `request_filter`: prefix match → verify; verify failure → 401. Anything else is BYO.

**v1** payload is 16 bytes little-endian: `tenant_id u64 || vpc_id u64`. `mint(tenant, vpc)` is
deterministic. There is no per-credential identity, so a v1 token can only be cut off by
`blackhole.{tenant}`.

**v2** payload is 24 bytes little-endian: `tenant_id u64 || vpc_id u64 || key_id u64`. `mint_v2`
takes an **explicit** `key_id` (not derived from tenant+vpc). Two credentials for the same
tenant are distinct tokens. Control-plane mint (Go) must match this layout exactly:

```
token       = "bai_v2" "." kid "." payload_b64 "." sig_b64
payload     = tenant_id || vpc_id || key_id     // 24 bytes, little-endian u64s
payload_b64 = base64url(payload)                // no padding, 32 chars
signed      = "bai_v2" "." kid "." payload_b64  // Ed25519 message
sig_b64     = base64url(sig)                    // no padding, 86 chars
```

**v3** is v2 plus an expiry: the payload is 32 bytes little-endian,
`tenant_id u64 || vpc_id u64 || key_id u64 || exp u64`, `exp` in unix seconds. It is the short-lived
credential the control plane mints in exchange for a workload identity; long-lived keys stay v2, and
`exp` is mandatory in v3 (a key that should not expire is a v2 key). `mint_v3` takes an explicit
`key_id` and `exp`:

```
token       = "bai_v3" "." kid "." payload_b64 "." sig_b64
payload     = tenant_id || vpc_id || key_id || exp  // 32 bytes, little-endian u64s
payload_b64 = base64url(payload)                    // no padding, 43 chars
signed      = "bai_v3" "." kid "." payload_b64      // Ed25519 message
```

The signed bytes name the prefix, so a v2 token relabelled `bai_v3` (or the reverse) fails its
signature, and a correctly signed v3 whose payload is not 32 bytes is malformed. A key is expired
when `now > exp + LEEWAY_SECS` (30 s, covering drift between the minting control plane and the
replica). The check runs **after** the signature, so only an authentic token learns it expired: a
401 with its own message, `key expired`, counted as `ai_rejections_total{reason="key_expired"}`
beside `auth`, so an integration that never refreshes its credential does not read as a forged one.
Expiry is judged **at admission only**. A stream already admitted is not cut when its key passes
`exp`, the same rule as a deny: bounding an admitted request is `request_max_secs`' job. The v3 identity
carries `key_id` as v2 does, so `blackhole.key.{id}` and `allowance.key.{id}` apply unchanged.
The clock is an argument of `Keyring::verify_with` (the proxy passes the system clock), so tests
set the time without a seam in the binary. The argument returns `Option<u64>`: a clock that fails (before the epoch) is `None`, and a v3 key is then refused as expired, not read as 0, which would pass every `exp`. `verify/key_vectors.json` holds deterministic v3
vectors, expired and leeway-edge cases included, that the control plane's minter must reproduce.

Signatures are checked with `verify_strict` for every version, which also refuses a small-order
public key or nonce point that the plain check admits.

`kid` must be the canonical decimal `mint` writes: digits only, no sign, no leading zero. The
signed bytes are rebuilt from the parsed kid, so without this `bai_v1.01.…` and `bai_v1.+1.…` would
verify as the same key while the rate guard, which keys on the raw token, gave each spelling its own
bucket.

`vpc_id` is still not an access check — decoded and emitted on `ai.usage` only. `key_id` is
emitted on `ai.usage` (`None` for v1).

#### Live signing keys

Signing public keys reach the gateway two ways: config (`signing_keys`, fixed for the life of the
process) and KV, so the control plane can rotate without a redeploy. A KV key `signing_key.{kid}`
holds the public key in the encoding config uses (raw 32 bytes, or standard or url-safe base64 of
them). It is watched like the deny-set (`WatchedSet` `SigningKeys`, its own watcher, connection and
`{snapshot_path}.signing_keys` file, read lock-free through the same `ArcSwap` as the other sets).
The trusted set is **config ∪ KV**: `verify_with` asks the config ring first, then the live one, so
a kid in both verifies under the config key. Both reads are a hash lookup and allocate nothing.

- **Bound.** At most `MAX_SIGNING_KEYS` (64) KV keys are held. A `Put` of a new kid past that is
  logged and ignored (a replace of a held kid is taken), and `ai_signing_keys_live` shows the count.
  A KV `Delete` or `Purge` of `signing_key.{kid}` is what frees an entry.
- **Bad entries.** A value that is not a 32-byte Ed25519 key, or a key whose kid is not canonical
  decimal, is logged and ignored; an earlier good value for that kid stays.
- **Distrust.** `blackhole.kid.{kid}` in the deny-set (same watcher as `blackhole.{tenant}` and
  `blackhole.key.{id}`) distrusts a kid. It beats both sources and is checked **before** the
  signature math, so a revoked kid costs no crypto; the token is a plain 401 (`auth`). Deleting the
  entry restores the kid. Revoking by deleting `signing_key.{kid}` alone is not enough: it is
  fail-open if the gateway misses the delete, and it does nothing for a kid that config also names.
  The distrust set is not capped, since refusing to record a distrust would fail unsafe; it holds only
  the kids the control plane has distrusted.
- **Fail direction.** Before the first read (NATS unreachable at a cold start, no snapshot), tokens
  under a KV-only kid 401; config kids are unaffected. A snapshot seeds the set at boot, and a
  cursorless one may, because a missing key refuses and never admits.

`Keyring::verify` returns an `Identity`, which nothing else can construct, and an admitted request
carries `Billing::Managed` (the identity, beside the billing facts its row reads) or
`Billing::Byo` (no identity at all, never a zero tenant). Every tenant-scoped step (the deny and
allowance checks, the concurrency slot, capture, the session pin, signed ids, the cache key, the
`ai.usage` and `ai.payload` rows) reads its tenant from that identity, so an unverified id cannot
reach one.

Verification cost ≈ 28µs per request — this is the gateway's only meaningful per-request CPU cost
(everything else runs in nanoseconds; see Benchmarking). The rate guardrails sit **before** verify
precisely because of this: a forged-key flood is rejected in tens of nanoseconds, not 28µs each.

### Model Extraction (`peek.rs:ModelScanner`)

A streaming structural scanner fed body or response chunks as they arrive. Nesting depth, string
and escape state come from the one JSON lexer (`lex.rs`), which every peek walker and the buffered
scan share; the scanner keeps only its key-level grammar on top. Captures the **root-level
`model` field only** (depth 0 in the object), ignoring nested `model` keys in tool calls or message content. A key
spelled with escapes is decoded before the compare, as the provider decodes it (`"model"` is
`model`); an unescaped key is compared as it stands. The `model` value is decoded the same way
(`"gpt-5"` is `gpt-5`), and an escaped value cut at the cap reads as `unknown`.
SIMD-accelerated via `memchr2` to skip over large string values (base64-encoded images, long
prompts). Root keys and the `model` value are accumulated only up to `MAX_CAPTURE` (256) bytes, so
a multi-megabyte `model` string is never materialized — past the cap it can only miss the catalog
or log as `unknown`. O(1) memory: one struct, no heap growth with payload size — proven by the unit bench
which shows a single allocation independent of whether the body is 0 bytes, 4 KB, or 256 KB.

The billing fact carries **two model fields**:

- `requested_model` — what the client sent (extracted from the request body)
- `model` — what the provider resolved and billed (extracted from the response head; falls back to
  `requested_model` when the response carries no model field, e.g. an error body)

`model` is what reconciles against the provider's invoice (which itemizes by pinned snapshot, e.g.
`gpt-4o-2024-08-06`, not alias). `requested_model` serves product analytics and as a fallback rate
when the snapshot is newer than the downstream price table. The response scanner reads a root
`model`, or one nested a single level under a root `message` (Anthropic `message_start`) or
`response` (Responses `response.created` / `response.completed`) key.

A third field, `price_model`, names the catalog row the row prices at. A model-routed row already
knows it (`routed_model`); a provider-routed one resolves `model`, then `requested_model`, through
`providers::catalog::for_model`, each as spelled and then without a dated snapshot suffix
(`-YYYY-MM-DD`, `-YYYYMMDD`), since the catalog lists aliases and vendor slugs, never snapshots.
Absent when neither names a row: an unpriced model. A managed request cannot get there (D267): a
catalog walk routes on a row, and a managed `/{provider}` billable call whose requested model
resolves to no row (the same lookup, `proxy::price_row`) is refused before the provider has its
body. A BYO request may name any model, and writes no row.

### Usage Extraction (`usage.rs`)

The tail tap feeds the parser after `logging` fires. It reads plain bytes, so managed requests go
upstream with `Accept-Encoding: identity`: stock Python and Node SDKs send `gzip`, OpenAI and
OpenRouter honor it, and a gzipped body parsed as no usage (a **zero-token** billing row) and filled
the cache with gzip bytes that a hit replayed without their `Content-Encoding`. BYO requests keep
the caller's own header.

`logging` calls `usage::body(dialect, tail)` or `usage::stream(dialect, head, tail)`: the dialect
the attempt was answered in (the serving candidate's path's on a catalog walk, the forwarded
path's on `/{provider}/…`) × framing is one `match`, and the endpoint plays no part. It cannot: an
OpenAI-dialect `usage` is billed in whichever OpenAI spelling it arrives — Chat's
`prompt_tokens`/`completion_tokens` or the Responses API's `input_tokens`/`output_tokens` +
`total_tokens` — on any OpenAI path, because the endpoint does not fix the spelling (OpenAI's
images and audio endpoints answer in the Responses one, an OpenAI-compatible `/responses` mount
can answer in Chat's, and a BYO path outside the endpoint table names no endpoint). The keys pick
the mapping within the dialect (`OpenAiUsage::spelling`), and are otherwise only the
dialect-mismatch guard below. `usage/dialect_tests.rs` keeps the four earlier per-dialect parsers
frozen and checks the new path against them, exactly, over a corpus and generated input. Two
dialects:

| Dialect   | Format     | Fields                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| --------- | ---------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| OpenAI    | JSON body  | `usage.prompt_tokens`, `usage.completion_tokens`, `usage.prompt_tokens_details.cached_tokens`, `usage.prompt_tokens_details.cache_write_tokens` (OpenRouter's Claude cache writes), `usage.completion_tokens_details.reasoning_tokens` (Responses API: `usage.input_tokens`, `usage.output_tokens`, `usage.input_tokens_details.cached_tokens`, `usage.input_tokens_details.cache_write_tokens`, `usage.output_tokens_details.reasoning_tokens`) |
| OpenAI    | SSE stream | Terminal `data:` line (before `[DONE]`), same fields (Responses API: nested `response.usage`, `output_tokens_details.reasoning_tokens`)                                                                                                                                                                                                                                                                                                          |
| Anthropic | JSON body  | `usage.input_tokens`, `usage.output_tokens`, `usage.cache_read_input_tokens`, `usage.cache_creation_input_tokens`, `usage.output_tokens_details.thinking_tokens`                                                                                                                                                                                                                                                                                 |
| Anthropic | SSE stream | `message_start` input and cache counts; `message_delta` event with `usage` block (thinking tokens on the same block). Its cumulative input and cache counts, when present (server tools), supersede `message_start`'s                                                                                                                                                                                                                            |

**Reasoning tokens outside `completion_tokens`.** OpenAI counts reasoning inside
`completion_tokens`. xAI reports it beside it (`total_tokens = prompt_tokens + completion_tokens +
reasoning_tokens`) and bills it at the output rate. When a body's arithmetic shows the second
convention, `output_tokens` on the row is `completion_tokens + reasoning_tokens`. Before this, grok
reasoning rows billed only the visible answer (a live grok-4.3 call: 7 of 174 output tokens). On
Responses the same arithmetic runs on `input_tokens` / `output_tokens` / `total_tokens`: xAI's
Responses API counts reasoning inside `output_tokens` (measured against its `cost_in_usd_ticks`),
but its API reference example shows it beside, and either shape bills it once.

**Provider counts are untrusted numbers.** Every sum of provider-supplied counts (this arithmetic,
the translated `usage` a client is shown, and the cut-short estimators' scaling) saturates at
`u64::MAX` instead of overflowing. Release builds keep `overflow-checks` on, so an unchecked `+` on
a garbage count would panic in logging and lose the billing row; a nonsense count now bills a
saturated value instead.

Missing or zero usage fields deserialize to zero (safe default) — **except** `reasoning_tokens`
(`Usage::reasoning_tokens: Option<u64>`), which stays `None` when the provider didn't report it at
all, distinct from `Some(0)` when it reported a real zero; that distinction is unrecoverable once the
request completes, so it's never collapsed to a bare zero. If the tail has dropped the stream's
earlier bytes, the usage chunk is still present because SSE usage is always the final `data:` line and the
tail keeps the last 64KB. OpenAI's parser walks those lines backwards and stops at the first usage
block; the split is `memrchr`, the same reason the forward Anthropic walk uses `memchr` — a tail
with no usage block still has to scan all 64 KiB.

SSE lets one event carry its data on several `data:` lines, joined with `\n` (JSON whitespace), and
the translator and every spec-following SDK join them. Both parsers read line by line, so a line
that names `usage` but is not JSON alone sends them to a slow path that re-reads the view event by
event, each event's `data:` lines joined (each line alone if the joined text is not one JSON value,
for a stream with no blank lines between events). Before this, a usage event written that way
billed an estimate or zero while the client was shown exact usage (D126). OpenAI and Anthropic
write one line per event, so their streams take the slow path only when a retained head or tail
was cut through a usage line (OpenAI's walk, which stops at the first usage block, not even then),
and it bills what the fast path would. The 64 KiB Anthropic tail still measures 9.5 µs.

**`input_tokens` follows its wire, and the row says which.** OpenAI's `prompt_tokens` (and the
Responses API's `input_tokens`) include cached tokens; OpenRouter's also include its Claude cache
writes. Anthropic's `input_tokens` excludes both cache reads and cache writes. So the same Claude
prompt served by Anthropic and by OpenRouter Chat Completions reports `input_tokens` 100 and 1000
for 900 cached. The rows keep each wire's own meaning (downstream consumers rely on it) and carry
`usage_wire` (`openai` | `anthropic`) naming the convention: the whole prompt is `input_tokens` on
`openai`, and `input_tokens + cache_read_tokens + cache_write_tokens` on `anthropic`. It is set by
the extractor that read the usage, so a cache hit replays the convention its fill was parsed under;
an estimate with nothing parsed takes the request's wire.

**A zero-token row says why.** Every row carries `outcome` and, when a response head arrived,
`upstream_status` (the provider's HTTP status; absent on a cache hit, which made no call):

| `outcome`          | When                                                                                 |
| ------------------ | ------------------------------------------------------------------------------------ |
| `ok`               | A complete response, or a cache hit                                                  |
| `upstream_error`   | The provider answered 4xx/5xx, or failed before any response head (connect, timeout) |
| `client_cancelled` | The client went away before the stream's terminal event reached it (drained or not)  |
| `no_candidate`     | No provider was called — every candidate's breaker was open                          |
| `cut_short`        | A response started and then died upstream                                            |

**How a request ended is one type.** `logging` reads the hook's facts once (`proxy::EndFacts`: the
status, whom the error blames, a cache hit, a free sub-resource, an abandoned `FullBody` attempt,
the drain, whether the counts are an estimate) and builds a `proxy::Ending`. The row is then a
total match on it (`Ending::row`): whether one is written, its `outcome`, `cache_hit`,
`usage_estimated` and its parts, `usage_settled`. A new ending does not compile until it is decided
how it bills. In order of precedence:

| `Ending`          | Row                                                                              |
| ----------------- | -------------------------------------------------------------------------------- |
| `RelayAbandoned`  | none: the `FullBody` attempt that serves writes it                               |
| `Free`            | none: a free sub-resource (a token count)                                        |
| `CacheHit`        | `ok`, `cache_hit`, the fill's stored counts                                      |
| `Refused`         | none: the gateway refused it before any response head (D267)                     |
| `UpstreamStatus`  | `upstream_error`, the provider's counts (an error status is never estimated)     |
| `ClientCancelled` | `client_cancelled`, reported or estimated; `drained` when the drain settled      |
| `NoCandidate`     | `no_candidate`, no counts (nothing was called, so nothing to estimate)           |
| `UpstreamFailed`  | `upstream_error`, estimated when the gateway gave up waiting on a delivered body |
| `CutShort`        | `cut_short`, reported or estimated                                               |
| `Completed`       | `ok`, reported or estimated (D195)                                               |

**A stream is complete when its protocol says so.** Chat Completions ends at `data: [DONE]`,
Messages at `message_stop`, Responses at `response.completed` (or `response.incomplete`). Stock
clients close as soon as they have it: openai-python breaks out at `[DONE]`, Codex closes at
`response.completed`. When that close reaches the gateway before the provider's own end of stream,
pingora ends the request with a downstream error, though the client has the whole answer. So on a
managed stream `response_body_filter` feeds the bytes the client is sent (after translation) to a
`terminal::TerminalTracker`, which reports whether they end with a whole terminal event (its first
line, and the blank line that dispatches it; reading only each chunk's last event, three bytes of
state). In `logging`, a downstream error after that is the request completing: `outcome` is `ok`,
the cache fill runs, the capture is `complete` (D120, D122). No timer is involved. Pingora awaits
each chunk's write to the client before it polls the client again, so a terminal event the tracker
saw was written, unless that write failed, and then the error is the write's
(`WriteError`/`WriteTimedout`), which stays `client_cancelled`.

On `no_candidate` the row has no `provider`: the request's provider is only the walk's seed then,
and naming it would bill a call that never happened. `RequestCtx::upstream_phase` (none → attempted
in `upstream_peer` → connected in `upstream_request_filter`) is what tells the cases apart.

**Priced variants and per-call fees** ride on the row next to the token counts:

| Row field                    | Source                                                                                                                                                                                                                                                                   |
| ---------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `cache_write_1h_tokens`      | Anthropic `usage.cache_creation.ephemeral_1h_input_tokens`, or OpenAI Responses `usage.input_tokens_details.cache_write_tokens_details.ttl_12h_tokens`, or every write when the Chat Completions body asked for `1h` only — a subset of `cache_write_tokens` (2× / 2.5×) |
| `gateway_cache_write_tokens` | Cache writes caused by breakpoints the gateway added: already in `input_tokens`, not in `cache_write_tokens` (priced as the 5-minute writes the vendor bills)                                                                                                            |
| `server_tool_calls`          | Billable web searches (Anthropic `usage.server_tool_use.web_search_requests`, cumulative on `message_delta`); every kind is in `server_tools`                                                                                                                            |
| `service_tier`               | `service_tier` as echoed: Chat Completions root, Responses `response`, Anthropic `usage`; absent if not echoed or not `[a-z0-9_-]{1,16}`                                                                                                                                 |

OpenAI reports no hosted-tool call count in `usage`; the gateway counts its hosted-tool items
instead (see "The `ai.usage` row"). A malformed `service_tier` never fails the usage parse: it reads
as absent.

A final event can itself be bigger than the tail: a Responses `response.completed` echoes the
request's instructions and tools ahead of `usage`, so a Codex-sized prompt puts it past 64 KiB and
the tail begins mid-way through it. When no whole line carries usage, the tail's first line — the
only one that can be front-truncated — is searched for its last `"usage"` and the object after it
is deserialized, the same recovery a front-truncated non-stream body gets. One `memrchr` over at
most the tail, and only on a miss.

**Dialect-mismatch guard:** a config-added provider whose `provider_dialects` value doesn't match its
actual wire (e.g. an Anthropic-wire vendor left at the default OpenAI dialect) would otherwise have
its `usage` block parsed by the wrong dialect's parser. Because both parsers' fields are
`#[serde(default)]`, that misparse used to succeed silently — every field defaults to zero, producing
`Some(Usage::default())`: a zero-token billing row indistinguishable from a real (and wrong)
zero-usage response. Each dialect's parser now checks a `usage` object's spelling before accepting
it, and returns `None` on the other dialect's — tripping `ai_usage_parse_errors_total` (see
Metrics) instead of a silent zero-billing row: Anthropic's `input_tokens`/`output_tokens` without
`total_tokens` on the OpenAI wire, OpenAI's `prompt_tokens`/`completion_tokens` on the Anthropic
one. A Responses `usage` uses Anthropic's key names too; its `total_tokens`, which Anthropic never
sends, is what tells it apart. Before that check, every non-stream `/v1/responses` call billed
zero. The Responses stream envelope (`response.usage`) is not guarded: Anthropic's wire never
carries it.

A `usage` object that names no count in the wire's own spelling is **no usage**, never a zero, and
never overrides an earlier real one (D287). On the OpenAI wire a count is `prompt_tokens`,
`completion_tokens`, or the Responses pair `input_tokens` + `output_tokens` together, top-level or
in the `response.usage` envelope. Chat has neither half of the pair and Responses always sends
both, so a lone one is foreign. `total_tokens` and the cache counts qualify a count but name
neither side, so alone they are no usage either. An Anthropic `message_delta`
(`{"output_tokens":42}`) relayed there once read as Chat, billed 0/0, and, being newest, hid the
real usage chunk before it from the newest-first stream scan. On the Anthropic wire, a
`message_start` that names no `input_tokens` (`{}`, Chat's `completion_tokens`, a lone output or
cache count) assigns no input or cache count, so it can't zero what a real one set; its server
tool counts still merge, as a `message_delta`'s do. The rule can let an earlier line win over a
lone later one: that under-counts, never over-bills. Every check is an `Option` test on the
already-deserialized struct.

### Streams cut short (`usage.rs` estimates)

A stream's usage block is its **last** event. A client that hangs up first — a cancelled agent
turn, routine for a coding agent — or an upstream that dies mid-stream leaves nothing to parse,
while the provider still bills us for what it generated before it noticed. Emitting zero there made
"stream a long answer, disconnect one event before the end" free.

A managed 2xx stream is **cut short** when its usage never arrived: no parseable usage on the
OpenAI wire, no parseable usage or no `message_delta` event on the Anthropic wire (`message_start`
alone parses, so a successful parse is not the same as a finished stream). The event is found
structurally — an `event: message_delta` line, or an event whose top-level `type` is
`message_delta`, read from the JSON so an escaped or spaced spelling of the key still counts. Generated
text can contain the bare words but cannot forge either: inside a JSON string its quotes are escaped.
The 2xx head is the provider's word that it took the request, and it bills the prompt from there, so
a stream that goes silent or dies before its first event is estimated too (D123: it used to need
`message_start`, a relayed delta or a clean finish, and a provider that answered 200 and stalled
billed a generation the row wrote as 0/0). The one exception is a 200 stream carrying only an error
event, an event whose top-level `error` member is an object (an `overloaded_error` before any output):
not work we were billed for. Read from each event's JSON, so spacing and escapes do not matter. A
nested error (`response.error` under a `response.failed` event) is not identified, and a stream whose
error is not identified is billed as cut short: the conservative reading. A stream that **finished**
cleanly without readable usage (a provider shape change, a final event past
recovery) is a billed turn too. Its row carries an estimate and `usage_estimated=true`;
`ai_usage_estimated_total` counts them.

**Drained, not estimated, where the provider keeps generating** (`drain.rs`). Bedrock, Groq and
OpenRouter keep generating, and billing, after the client disconnects (see "Cancelled streams on
providers that keep generating"), so on them the estimate counted what was relayed while the vendor
billed the whole completion: 1 output token against 603 on Bedrock. A managed 2xx stream from one
of them is armed at its head. When its client hangs up, the gateway keeps reading the upstream to its
natural end, sends the client nothing more, and feeds every chunk to the same usage taps (the 64 KiB
tail, Anthropic's head), so the row carries the vendor's own final usage (and OpenRouter's
`usage.cost`): `usage_settled=drained`, `usage_estimated=false`, `upstream_may_continue=false`,
`outcome=client_cancelled`, priced as any finished stream. Nothing is buffered beyond those taps;
the drain runs in the request's own task, as the relay did, and holds no worker beyond it. It is
bounded by the request's deadline (`request_max_secs`, "a total deadline per request") and the
upstream read timeout: a drain that hits either first writes the estimate exactly as before, flagged
(`usage_estimated`, `upstream_may_continue`). The tenant's concurrency slot is given back when the
drain starts: it bounds what a client has open. A drained answer is never stored in the response
cache, and a capture of it says `complete=false`. `ai_usage_drains_in_flight` and
`ai_usage_drains_total{result=settled|deadline|error}` count them.

The mechanism is pingora's own: its proxy loop ignores a downstream read error, and keeps reading
the upstream, while the response could still be written to a cache whose storage supports streaming
partial writes. Arming puts the session's pingora cache (not `cache.rs`) in its `Bypass` phase on a
storage that claims that support and stores nothing, so pingora continues the upstream and caches
nothing: in `Bypass` no body is written and nothing is looked up or served. Pingora reports the hang-up
through `suppress_proxy_warn_log(DownstreamCache)`. A cache miss on a real storage would also
continue, but would serve the client from that storage, holding the body; a vendored pingora patch
would be a fork to carry. Not drained: a hang-up pingora sees first as a write error (the loop polls
the client every turn, so the read side almost always sees it first), a `FullBody` attempt (its
client is the parent's pipe), BYO (no row), and every other provider, which stops generating when
the client leaves and bills what it relayed.

- **Input:** Anthropic's `message_start` is the first event and carries exact input and cache
  counts, so those are kept. Otherwise the prompt text's **pre-tokens** (`InputTally`, 12 bytes of
  state), counted only when a row needs the estimate, from the body `logging` still holds: pingora's
  retry buffer (every body within 64 KiB) or the `FullBody` parent's copy (a catalog walk's larger
  body). Only a managed `/{provider}` body that may outgrow the retry buffer (a declared length past
  it, or none) is tallied as it streams, since no copy of it is left; before, every managed body was,
  at the ~1.3 GB/s below, for an estimate almost no row uses. A BPE tokenizer splits text with a pre-tokenizer before
  merging and never merges across a split, so the split count is at most the token count whatever
  the vocabulary. The splits counted are the subset of the GPT tokenizers' stated regex
  (`cl100k_base`, `o200k_base`, Llama 3's) every measured tokenizer honors: words split at
  whitespace, one per letter run (an apostrophe between letters stays in it), one per three digits,
  one per punctuation run unless it is a single byte before letters (`(foo`); a byte past ASCII is
  left out, which can only join what it separated, and a word of only such bytes counts one. Only the
  string values of prompt keys count (`content`, `text`, `role`, `system`, `instructions`, `input`,
  `output`, `arguments`, `name`, `description`). Keys, structure, the model id and every other
  parameter do not: counted as bytes ÷ 5 they billed a 24-token prompt at 40 (D99). Binary payloads
  (a data URI under `url`, an Anthropic source's or `input_audio`'s `data`) are values of other
  keys, skipped with `memchr` at ~100 GB/s; text is classified four bytes per table lookup, ~1.3
  GB/s on source code and ~3 GB/s on prose (`benches/unit.rs` `input_tally`). Walking escapes
  inside the table loop instead of splitting the text at each one measured mixed (100 KiB of source
  1.38x faster, prose 13% and escape-dense source 7% slower) and was not kept: the walk now runs
  only for an estimate. Measured 2026-10-01
  on prose, code, Markdown, JSON, numbers, hex, base64-like text, French, Russian, CJK, emoji and
  punctuation runs: never above the count of `o200k_base`, `cl100k_base`, grok-4.3 (xAI's tokenize
  endpoint) or Claude Haiku 4.5 (`count_tokens`), about 0.8× of it on English and code for the GPT
  and grok tokenizers, 0.65× for Claude's denser one, and far less on non-Latin scripts. The
  provider's own template tokens (role markers, a system preamble) are not in the body at all.
- **Output:** only the 64 KiB tail is retained, so the tail is measured (delta events and text bytes
  per byte of stream) and scaled up to the bytes relayed over the whole stream — one add per managed
  stream chunk, no scan on the relay path (counting `data:` per chunk measured +9.5% on a 600 KiB
  Anthropic stream). The estimate is the larger of one token per delta
  event (exact on OpenAI) and text bytes ÷ 4.5 (the floor for providers that batch tokens).

The output divisor was measured against live providers and rounded to under-count: an estimate is a
bill the customer cannot check. On five real streams each cut at 50% and 99% of their bytes, the output
estimate ranged 0.94–1.05× on OpenAI Chat Completions and 0.86–1.05× on Responses (the one over-count:
a Responses stream cut halfway, where the preamble events skew the byte scaling), 0.84–0.85× on
Claude Haiku 4.5, 0.75–0.84× on Claude via OpenRouter, and 0.57–0.60× on
Claude Sonnet 5 (a denser tokenizer). Hidden reasoning — an OpenAI reasoning model, Claude with
thinking display omitted — is invisible to both.

Two more endings the provider bills and we used to write as zero get the same treatment:

- **Given up on before the response head**, after the provider had the whole request: a long
  reasoning turn or a huge prompt the client gave up on, or that outlasted the gateway's own
  `read_timeout_secs` (its 504) on a connection that was still up (D130). The provider cannot tell
  who hung up and bills the prompt either way; billing only the client's cancel made the SDK's retry
  of a 504 hide one (BIL-14). Input is estimated from the tally, output is 0 (`gave_up_waiting`).
  The gateway's own 504 never happens on a row whose vendor says its requests run "several
  minutes" with no published maximum (OpenAI's `-pro` models): those have no silence deadline
  (D252), so a non-stream pro call is answered and billed in full rather than cut at 600s and billed
  an estimate for nothing delivered.
  "Had the whole request" is `body_delivered`: the connection was up (`upstream_request_filter`
  ran), the client's body was read to its end, and nothing failed writing it upstream. A client that
  closes before its body's framing-defined end (bytes of a `Content-Length` still to come, a chunked
  body's last chunk missing) did not get it there, though pingora marks such a body done
  (`client_body_cut_short`, D259). A request that never reached a provider (every breaker open, a
  connect failure, a reset mid-upload, the client closing or stalling mid-upload) stays
  unbilled, and so does one the upstream **closed or reset** before any head (the gateway's 502): the
  peer declined to answer, and nothing says it processed the request. The real edges in front of
  Anthropic, OpenAI and OpenRouter answer a request they forwarded and then lost with an HTTP error
  (Cloudflare's 52x, Envoy's 503 local reply), not a bare close, so the close is read as a refusal,
  the side an estimate the customer cannot check errs on (BIL-20). A dead peer (TCP keepalive or
  `TCP_USER_TIMEOUT`) is the same: it may never have read the request.
- **A non-stream 2xx body cut off** before its `usage` (which is last): the provider generated the
  whole answer. Input from the tally; output from the bytes inside JSON string values in the tail
  (generated text, not keys or structure), scaled to the bytes relayed and divided by 4.5. Managed
  responses count relayed bytes whether or not they stream.
- **A non-stream 2xx that ended cleanly without usage** (D195): OpenRouter answers a generation
  that failed partway with a 200 whose `usage` is `null` beside an empty or partial message
  (live 2026-10-01 on `x-ai/grok-4.20-multi-agent`), and documents that the upstream may still bill
  the prompt. Such a body wrote a 0/0 row while the same turn streamed was estimated. It is
  estimated as a cut-off body is: input from the tally, output from the body's string values. A
  body that is only an error object (OpenRouter's non-stream error-in-200, `{"error":{…}}` with no
  answer; read whole when the body fits the tail) is the exception, as an error-only stream is: no
  generation, a 0/0 row, not an estimate. "Only an error" is a root object with a non-null `error`
  member and no `choices`, `output` or `content`, in any key order (`json_is_error_only`, D205: a
  provider that wrote `id` and `object` first used to be estimated). It is parsed only on this
  path (a managed non-stream 2xx without usage). A free sub-resource (a token count) is never
  estimated.

A stream or non-stream body that ends **cleanly** without usage still counts on
`ai_usage_parse_errors_total` (the wire-shape-change alarm) even though it is now billed an
estimate. An estimated response is never
stored in the response cache.

### The `ai.usage` row (the billing contract)

The gateway prices every row when it writes it: its price fields are authoritative, and beyond
only collects, batches and invoices them. The token facts stay on the row beside the price, for
audit and repricing, because a fact the row does not carry is lost when the request ends. This
section is the row's contract. Field names are stable: a field is only ever added, never
renamed, retyped or given a new meaning (D268).

One row per managed request that reached `logging` with a billable outcome (not BYO, not a free
sub-resource such as a token count, not an abandoned `FullBody` attempt, and not the gateway's own
refusal before any response head, such as a catalog miss on `/{provider}`, D267). It is a `tracing` event on
target `ai.usage`, written as one JSON line whose fields are under `fields`. A field that has no
value is **absent**, never `null`. Types below are JSON types. Token counts are integers.

The pricer reads the same facts as typed values at emission (`usage::Usage::pricer_row`, and the
locals `billing::emit` names), so a pricer called in the gateway gets the numbers, not their log text:
`server_tools` as counts (`ToolCounts` from `ServerTools`), the reported costs as exact
attodollars from their 1e-10 USD integers, and `service_tier`, `speed` and `inference_geo` read
once into `pricing::Tier`, `Speed` and `Geo`. The logged fields are written from the same values,
byte for byte as before, and pricing their text back gives the same result (held by
`usage::vendor_tests`).

**Identity and route**

| Field             | Type    | Meaning                                                                                                                                              |
| ----------------- | ------- | ---------------------------------------------------------------------------------------------------------------------------------------------------- |
| `request_id`      | string  | Gateway request id (`x-beyond-request-id`). Unique per request.                                                                                      |
| `tenant_id`       | integer | Tenant the managed key belongs to.                                                                                                                   |
| `vpc_id`          | integer | VPC from the key. Attribution only.                                                                                                                  |
| `key_id`          | integer | `bai_v2` credential id. Absent for v1 keys.                                                                                                          |
| `provider`        | string  | Gateway provider id that served (`anthropic`, `openai`, `openrouter`, `bedrock`, `xai`, …). Absent when no provider was called (`no_candidate`).     |
| `model`           | string  | The model id the provider echoed (the pinned snapshot it billed). Falls back to `requested_model` when the response named none.                      |
| `requested_model` | string  | What the client asked for: the catalog name on a catalog walk, the body's `model` on `/{provider}`.                                                  |
| `routed_model`    | string  | The catalog row a catalog walk routed on. Absent on `/{provider}`.                                                                                   |
| `price_model`     | string  | The catalog row whose card prices this row. Absent when unpriced, which a managed request cannot be (D267).                                          |
| `upstream_model`  | string  | The exact model id the gateway sent upstream: the serving candidate's spelling (`us.anthropic.claude-opus-4-8`), or the body's `model` when relayed. |
| `upstream_host`   | string  | The host the request went to (`api.anthropic.com`, `bedrock-runtime.us-east-1.amazonaws.com`, `openrouter.ai`).                                      |
| `upstream_path`   | string  | The upstream path, query removed (`/v1/messages`, `/api/v1/chat/completions`). It says which wire served.                                            |
| `price_variant`   | string  | Which of the provider's prices applies to that endpoint, where it has several (see below). Absent where the provider has one price.                  |
| `served_by`       | string  | The host OpenRouter routed to (its response's root `provider`, e.g. `Amazon Bedrock`), when the response says.                                       |
| `stream`          | bool    | Whether the response was an SSE stream.                                                                                                              |
| `cache_hit`       | bool    | Served from the gateway's response cache: no upstream call (see Cache hits).                                                                         |
| `upstream_status` | integer | The provider's HTTP status. Absent when no head arrived, and on a cache hit.                                                                         |
| `outcome`         | string  | `ok`, `upstream_error`, `client_cancelled`, `no_candidate`, `cut_short` (see "A zero-token row says why").                                           |
| `latency_ms`      | integer | Request start to the row.                                                                                                                            |
| `metadata`        | string  | The caller's `x-beyond-metadata` JSON object. Absent when none.                                                                                      |

`upstream_model`, `upstream_host`, `upstream_path` and `price_variant` are absent on a cache hit
and when no provider was called.

**Tokens**

| Field                        | Type    | Meaning                                                                                                                                                                                               |
| ---------------------------- | ------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `input_tokens`               | integer | Prompt tokens, in the convention `usage_wire` names. `0` when none was reported or estimated.                                                                                                         |
| `output_tokens`              | integer | Output tokens, reasoning included (xAI's reported-beside reasoning is added in, see "Reasoning tokens outside `completion_tokens`").                                                                  |
| `cache_read_tokens`          | integer | Prompt tokens read from the provider's cache.                                                                                                                                                         |
| `cache_write_tokens`         | integer | Prompt tokens written to the provider's cache, at the client's request (all TTLs).                                                                                                                    |
| `cache_write_1h_tokens`      | integer | The extended-TTL share of `cache_write_tokens`: 1 hour (Anthropic) or 12 hours (OpenAI Responses). A subset, not additional.                                                                          |
| `gateway_cache_write_tokens` | integer | Cache writes caused by breakpoints the gateway added. Already counted in `input_tokens`, not in `cache_write_tokens`; the vendor bills them as 5-minute writes, and so does the price (pass-through). |
| `reasoning_tokens`           | Debug   | `Some(n)` when the provider reported a reasoning count (a subset of `output_tokens`), `None` when it did not. Logged as Debug text so `Some(0)` stays distinct.                                       |
| `usage_wire`                 | string  | `openai` or `anthropic`: which convention `input_tokens` follows.                                                                                                                                     |

The whole prompt is `input_tokens` on `openai` (it includes `cache_read_tokens` and, on OpenRouter,
`cache_write_tokens`), and `input_tokens + cache_read_tokens + cache_write_tokens` on `anthropic`.
So the prompt tokens billed at the plain input rate are:

- `openai`: `input_tokens - cache_read_tokens - cache_write_tokens`
- `anthropic`: `input_tokens`

**Tier, speed and geography (requested and served)**

| Field                     | Type   | Meaning                                                                                                           |
| ------------------------- | ------ | ----------------------------------------------------------------------------------------------------------------- |
| `service_tier`            | string | The tier the provider says it served: Chat root, Responses `response`, Anthropic `usage`. Absent when not echoed. |
| `requested_service_tier`  | string | The request body's root `service_tier`, as sent.                                                                  |
| `speed`                   | string | The speed the provider says it served (Anthropic and OpenRouter Messages `usage.speed`: `fast` or `standard`).    |
| `requested_speed`         | string | The request body's root `speed`.                                                                                  |
| `inference_geo`           | string | Where the provider says inference ran (Anthropic `usage.inference_geo`: `global` or `us`).                        |
| `requested_inference_geo` | string | The request body's root `inference_geo`.                                                                          |

Every string here is `[a-z0-9_-]{1,16}` or absent: a value outside that is dropped, never logged.
The `requested_*` fields are the client's body before any gateway rewrite. A pricer **prices the
served value**, and uses the requested one only to tell "not reported" apart:

- `speed` absent means standard. Anthropic omits `usage.speed` unless fast mode was requested,
  and on a stream reports it on `message_start` only (measured live 2026-10-10). The row reads it
  from the retained head, so a fast stream's row says `fast`. Anthropic rejects `speed` without
  the fast-mode beta (400), and fails rather than downgrading when fast capacity runs out (429 /
  529), so a 2xx whose request asked for `fast` reports `usage.speed`.
- `service_tier` absent means the default tier. OpenAI and xAI always echo it; OpenAI echoes a
  requested `fast` as `priority`, xAI maps `fast` to `priority` and serves an unsupported `flex` at
  `default`. OpenRouter echoes the tier that served (its fast tier as `priority`; base `default`,
  or `standard` on Messages) and falls back to standard endpoints when priority ones fail.
- `inference_geo` absent means `global`.

A Chat Completions or Responses client's `service_tier: "priority"` on a Claude row is served as
Anthropic fast mode when the attempt reaches direct Anthropic on a fast-mode model (D266). That row
reads `requested_service_tier=priority`, `speed=fast` and Anthropic's own `service_tier`
(`standard`): the multiplier to apply is fast mode's, from `speed`. Elsewhere the same request is
served at standard speed and the row says so.

**Endpoint price variants**

| `price_variant` | When                                                                                            | Multiplier                                                 |
| --------------- | ----------------------------------------------------------------------------------------------- | ---------------------------------------------------------- |
| `global`        | Bedrock, a `global.` inference profile                                                          | 1× (Bedrock's base)                                        |
| `regional`      | Bedrock, a geographic profile (`us.`, `eu.`, `jp.`, `au.`, `apac.`) or a single-region model id | 1.1× on Claude Sonnet / Haiku / Opus 4.5 and later         |
| `regional`      | OpenRouter's in-region hosts (`us.openrouter.ai`, `eu.openrouter.ai`)                           | The provider's regional surcharge; use `upstream_cost_usd` |

Sources: Anthropic's pricing page ("Regional and multi-region endpoints include a 10% premium over
global endpoints", Claude 4.5 and later), the Bedrock Messages endpoint docs, OpenRouter's
in-region routing guide.

**Server-side tools**

| Field               | Type    | Meaning                                                                                                                       |
| ------------------- | ------- | ----------------------------------------------------------------------------------------------------------------------------- |
| `server_tools`      | string  | Every server-side tool count, `kind=count` joined with `,`, nonzero kinds only, in the order below. Absent when all are zero. |
| `server_tool_calls` | integer | Kept for existing consumers: billable web searches, equal to `server_tools`' `web_search` (`0` when none).                    |
| `container_id`      | string  | The code-execution container the turn used (Anthropic `container.id`, OpenAI `code_interpreter_call.container_id`).           |

| Kind                 | Counted from                                                                                                                                                                                                                                                    |
| -------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `web_search`         | Anthropic `usage.server_tool_use.web_search_requests`; OpenAI/xAI Responses `web_search_call` items with action `search` (or no action seen); xAI `server_side_tool_usage_details.web_search_calls`; OpenRouter `server_tool_use(_details).web_search_requests` |
| `web_search_preview` | OpenAI `web_search_call` items (search actions) when the request offered the `web_search_preview` tool, priced apart from `web_search`; the items look the same, so the request decides                                                                         |
| `web_search_page`    | OpenAI `web_search_call` items with action `open_page` / `find_in_page` (no per-call fee)                                                                                                                                                                       |
| `web_fetch`          | Anthropic `server_tool_use.web_fetch_requests` (no per-call fee)                                                                                                                                                                                                |
| `code_execution`     | Anthropic `server_tool_use.code_execution_requests`; OpenAI `code_interpreter_call` items; xAI `code_interpreter_calls`. Calls, not container sessions                                                                                                          |
| `file_search`        | OpenAI `file_search_call` items; xAI `file_search_calls`                                                                                                                                                                                                        |
| `image_generation`   | OpenAI `image_generation_call` items; xAI `image_generation_calls`                                                                                                                                                                                              |
| `computer_use`       | OpenAI `computer_call` items (billed as tokens)                                                                                                                                                                                                                 |
| `mcp`                | OpenAI `mcp_call` items; xAI `mcp_calls` (token-billed)                                                                                                                                                                                                         |
| `shell`              | OpenAI `shell_call` / `local_shell_call` items                                                                                                                                                                                                                  |
| `tool_search`        | OpenAI `tool_search_call` items                                                                                                                                                                                                                                 |
| `x_search`           | xAI `x_search_calls`                                                                                                                                                                                                                                            |
| `x_posts`            | xAI `x_posts_fetched` (X search bills per post)                                                                                                                                                                                                                 |
| `x_users`            | xAI `x_users_fetched` (X search bills per profile)                                                                                                                                                                                                              |
| `document_search`    | xAI `document_search_calls`                                                                                                                                                                                                                                     |
| `sources`            | xAI `num_sources_used`                                                                                                                                                                                                                                          |
| `tool_calls`         | OpenRouter `server_tool_use(_details).tool_calls_executed`: its server tools of every kind (do not add to the others; use `upstream_tool_cost_usd`)                                                                                                             |

OpenAI's Responses `usage` has no tool counts, so the gateway counts the hosted-tool items itself.
They come first in the output and a long answer pushes them out of the retained tail, so a managed
Responses response is fed to `usage::ToolTally` chunk by chunk: one SIMD search per chunk for
`_call"` (only an unescaped quote can match, so generated text cannot), each hit checked as the
value of a `"type"` member and, on a stream, inside a `response.output_item.done` event (so the
item's `.added` event and its copy in `response.completed` are not counted again). Bounded memory
(a 518-byte carry), and nothing on any other route.

**What the request asked for that changes the price**

| Field                        | Type   | Meaning                                                                                          |
| ---------------------------- | ------ | ------------------------------------------------------------------------------------------------ |
| `requested_provider_routing` | string | OpenRouter's root `provider` routing object (`order`, `only`, `sort`, `max_price`, …), raw JSON. |
| `requested_plugins`          | string | OpenRouter's root `plugins` array (web search, file parsing), raw JSON.                          |
| `requested_container`        | string | Anthropic's root `container`: an id to reuse (the string) or an object (raw JSON).               |

Raw JSON is cut at 512 bytes, at a character boundary (then it is not valid JSON). These are read
from the client's body by the same structural scanner as `model` (`peek::Kept`), over the body copy
`logging` already holds, or as the body streams when no copy will be left.

Price modifiers the row does not need to record, because they never reach a provider on a managed
key: `anthropic-beta` tokens outside the allowlist (`context-1m-*` long context, `code-execution-*`,
`mcp-client-*`, `files-api-*`) are dropped; the fast-mode beta is forwarded to direct Anthropic only
(D266) and its effect is reported as `speed`; batch, background and file endpoints are refused.
OpenRouter's model variant suffixes (`:nitro`, `:floor`, `:free`) are part of `requested_model` and
`model`; they admit endpoints of another class, which `service_tier` reports.

**Refused on a managed key, because no row could price them** (`unpriced::inspect`, D268). Each
is a 400 (`ai_rejections_total{reason="unpriced_feature"}`) before the provider has the body, and
writes no row; a BYO key is not checked. Read structurally from the client's body: root members,
and each `tools` element's own `type`, so a prompt that names a tool cannot trip it.

| Asked for                                                                                                                                               | Why the row cannot price it                                   |
| ------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------- |
| OpenAI `code_interpreter` or hosted `shell` tool                                                                                                        | containers bill per session minute by memory, unreported      |
| `image_generation` tool (OpenAI, xAI)                                                                                                                   | image tokens are outside `usage`                              |
| a `web_search*` tool on gpt-4o-mini or gpt-4.1-mini                                                                                                     | each call bills a fixed 8,000-token content block, unmeasured |
| Anthropic `code_execution_*` tool, or a root `container`                                                                                                | container-hours, unreported                                   |
| Anthropic `advisor_*` tool                                                                                                                              | the advisor's tokens are outside top-level `usage`            |
| Groq `browser_search` tool                                                                                                                              | no published fee                                              |
| OpenRouter `plugins` other than `context-compression` and `response-healing`, a `:online` model, `web_search_options`, the `openrouter:web_search` tool | the search engine and result count are unreported             |
| Messages `service_tier: "priority"`                                                                                                                     | Anthropic Priority Tier is priced by contract                 |
| the `file_search` tool, a content part's `file_id`, a root `prompt` object                                                                              | not about price: names a stored object (see below)            |

The last row is a trust boundary, not a pricing one (D300). A managed key can only POST generation
endpoints, so it can never have created a file, vector store or stored prompt in the shared
provider account; a body that names one by id is reaching for another organization's object, and is
refused with the same 400 and metric reason. The `file_id` is read on any `messages` or `input`
content part (on the part for Responses `input_file` / `input_image`; in its `file` object for Chat
Completions; in its `source` object for Messages), and inside a tool result's `content` / `output`
parts; a tool call's own arguments are never read. A `prompt` is refused only as an object (a string
is a legacy completion prompt). Inline content (text, an image by URL, a data URI) is untouched.

So on a managed row `requested_container` is always absent and `requested_plugins` names only free
plugins; both are kept for the day either is priced.

**The upstream's own ids and price**

| Field                         | Type   | Meaning                                                                                                                                                                      |
| ----------------------------- | ------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `upstream_generation_id`      | string | The vendor's id for this generation: OpenRouter's `X-Generation-Id` header (else its body `id`), Anthropic `msg_…`, OpenAI `chatcmpl-…` / `resp_…`, xAI's id.                |
| `upstream_request_id`         | string | The vendor's request id header (`request-id`, `x-request-id`, `x-amzn-requestid`), what its support and logs key on.                                                         |
| `upstream_cost_usd`           | string | The vendor's own reported cost, a decimal USD string: OpenRouter `usage.cost` (credits; sent on every response, no opt-in needed), xAI `usage.cost_in_usd_ticks` ÷ 10^10.    |
| `upstream_inference_cost_usd` | string | OpenRouter `usage.cost_details.upstream_inference_cost` (what the upstream charged on BYOK). Absent when `null`.                                                             |
| `upstream_tool_cost_usd`      | string | OpenRouter `usage.cost_details.server_tool_cost` (its metered server tools and plugins).                                                                                     |
| `upstream_byok`               | bool   | OpenRouter `usage.is_byok`.                                                                                                                                                  |
| `upstream_may_continue`       | bool   | The stream ended early (`client_cancelled` or `cut_short`) on a provider that keeps generating, and billing, after a disconnect, and was not drained to its end (see below). |

Ids are `[A-Za-z0-9_.:-]{1,128}` and hosts `[A-Za-z0-9 ._()/-]{1,64}`; anything else is dropped.
The body id is read by the response model scanner from the head (every wire writes `id` before
`model`), and from the usage event as a fallback. Costs are kept internally in units of 10^-10 USD
(`usage::Upstream::cost_e10`), the finest any vendor reports, and logged as exact decimals.

The gateway does not ask OpenRouter for anything extra: usage accounting is always on
(`usage: {include: true}` is deprecated and ignored), and its router metadata
(`X-OpenRouter-Metadata`) would change what the client receives. `served_by` is its undocumented
root `provider`, when present; the generation API is authoritative for the host.

**Estimates**

| Field                     | Type   | Meaning                                                                                                                                                                                                                        |
| ------------------------- | ------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `usage_estimated`         | bool   | Some count on the row is the gateway's estimate, not the provider's report (see "Streams cut short").                                                                                                                          |
| `usage_estimated_parts`   | string | `input`, `output` or `input,output`: which counts were estimated. Absent when none.                                                                                                                                            |
| `usage_estimate_excludes` | string | What the estimate cannot see: `cache` (estimated input is the whole prompt as plain input), `reasoning` (estimated output, and the provider reported no reasoning count). Absent when nothing is excluded.                     |
| `usage_settled`           | string | `drained`: the client cancelled the stream and the gateway read the upstream to its end after it left, so the counts are the provider's own final usage, not an estimate (see "Streams cut short"). Absent on every other row. |

Error bounds, measured (see "Streams cut short"):

- Estimated input is a pre-token count, never above the provider's count: about 0.8× on English
  prose and code for the GPT and grok tokenizers, 0.65× for Claude's, far less on non-Latin
  scripts. It cannot see cache hits or writes, so all of it is plain input (`cache` excluded):
  against a mostly cached agent turn the input rate over-prices it, and against a cache write the
  rate under-prices it. Anthropic's input is estimated only when `message_start` never arrived;
  its exact counts are otherwise kept.
- Estimated output: 0.94–1.05× on OpenAI Chat Completions, 0.86–1.05× on Responses, 0.84–0.85× on
  Claude Haiku 4.5, 0.75–0.84× on Claude via OpenRouter, 0.57–0.60× on Claude Sonnet 5. Hidden
  reasoning (an OpenAI reasoning model, Claude with thinking display omitted) is not in it at all
  (`reasoning` excluded): up to `max_tokens` more output was billed.
- An estimate never sees the long-context tier: a pricer should not apply a tier from an estimated
  `input_tokens` without reconciling.

**Cancelled streams on providers that keep generating**

OpenRouter documents that for upstreams without cancellation support (among them AWS Bedrock,
Google, Groq, Mistral and several open-model hosts) "the model will continue processing and you
will be billed for the complete response" (https://openrouter.ai/docs/api/reference/streaming).
Neither Bedrock nor Groq documents its own behavior. So a managed stream on `openrouter`,
`bedrock` or `groq` that the client cancels is **drained** (see "Streams cut short"): the gateway
reads it to its end and the row carries the vendor's final usage, `usage_settled=drained`, with
`usage_estimated` and `upstream_may_continue` false. `upstream_may_continue` stays `true` on a
streamed `client_cancelled` or `cut_short` row from one of them that was not drained to its end
(the request deadline or an upstream failure came first, a stream cut upstream, a hang-up seen as a
write error): its tokens are what was relayed, and the bill may be up to the full completion. How
to settle one:

- OpenRouter: `GET /api/v1/generation?id=<upstream_generation_id>` returns `total_cost`, native
  token counts and `cancelled`.
- Bedrock (`bedrock-runtime`): model invocation logging (CloudWatch Logs / S3, off by default) records
  `requestId` and input/output token counts per request; `upstream_request_id` is the key. Not
  available on `bedrock-mantle`.
- Groq: no per-request lookup exists. Price the row as relayed and accept the gap, or bound it by
  the request's `max_tokens`.

The gap, measured 2026-10-10 (`crates/verify/tests/pricing_live.rs`, `bedrock::cancel_gap` and
`openrouter::cancelled`; the cancel-gap cases append to `target/verify-cancel-gap.jsonl`), before
and after the drain:

| Host                      | Full completion             | Row after a cut at 1-2 s, estimated (before)             | Row after the same cut, drained (now)                        | Billed                                                                   |
| ------------------------- | --------------------------- | -------------------------------------------------------- | ------------------------------------------------------------ | ------------------------------------------------------------------------ |
| Bedrock, Claude Haiku 4.5 | 603 output tokens, 3,343 µ$ | 1 output token, 32 µ$ (0.2%)                             | 603 output tokens, 3,343 µ$, `priced` (exact)                | The full completion: Bedrock kept generating                             |
| OpenRouter, gpt-oss-20b   | —                           | 84 output tokens estimated, 28 µ$ (the dearest endpoint) | 1,707 output tokens, 182 µ$ from `usage.cost` (host AkashML) | 182 µ$, `cancelled=false` (the generation API): equal to the drained row |
| Groq                      | not measured                | —                                                        | not measured                                                 | No Groq pool key in the verify environment                               |

Before the drain, a cut Bedrock stream's row understated the bill by the whole remaining
completion, up to `max_tokens`, and only invocation logging could settle it; on OpenRouter the
dearest-endpoint bound could overstate it. A drained row equals the full run on Bedrock and the
generation API's `total_cost` (× 1.055) on OpenRouter. The settling routes above remain for a row
still flagged `upstream_may_continue`.

**The price (authoritative)**

`logging` calls `providers::pricing::price` with the row's own facts, typed (`Usage::pricer_row`).
A repricer working from the row parses the logged text back to the same inputs
(`ToolCounts::parse`, `parse_usd_atto`, `Tier::parse`, `Speed::parse`, `Geo::parse`), and
`usage::vendor_tests` holds the two paths to the same price on every catalog row. The pricing contract (the model, every dimension, rounding, the rate table and the
golden vectors) is `crates/providers/ARCHITECTURE.md`, "Pricing contract". The rate table is
generated from snapshots of every vendor's primary pricing source. A daily workflow
(`rates-drift.yml`) re-fetches them and, when a rate moved, opens a `rates/sync-*` PR with the new
table and `rate_version`, labeled `rates-routine` (rate values only, each within 2×) or
`rates-review`; a routine PR merges itself once CI is green, a review PR waits for a human; a source it can no longer read opens a `rates-broken` issue
instead. Each run also rebases a `rates/sync-*` PR that fell behind main (or regenerates it on
main), since main merges only up-to-date branches. By hand it is `mise run rates:sync` and a
review of the diff, or `gh workflow run rates-drift.yml` (providers ARCHITECTURE, "Rate data
and versions").

| Field             | Type    | Meaning                                                                                                                                                        |
| ----------------- | ------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `price_status`    | string  | `priced`, `estimated` (estimated counts, `upstream_may_continue`, or an OpenRouter row with no reported cost, priced at its dearest endpoint), or `unpriced`   |
| `price_reason`    | string  | Why a row is `unpriced` (`no_rate`, `no_tool_fee`, `unknown_class`, …). Absent otherwise.                                                                      |
| `price_micros`    | integer | What the customer is charged, micro-dollars: pass-through, always equal to `cost_micros`. Absent when unpriced: **never 0 for unpriced**                       |
| `cost_micros`     | integer | What we owe the vendor, micro-dollars. Absent when unpriced.                                                                                                   |
| `cost_basis`      | string  | `tokens` (the candidate's card), `reported` (`upstream_cost_usd`, × 1.055 on OpenRouter), `dearest_endpoint`, `cache_hit`                                      |
| `price_detail`    | string  | The price's breakdown: `class=…,long=…,mult=…,input=…,cache_read=…,cache_write_5m=…,cache_write_1h=…,output=…,tools=…` (micro-dollars; `mult` in basis points) |
| `cost_detail`     | string  | The cost's, the same shape (all parts 0 on a reported cost)                                                                                                    |
| `rate_version`    | string  | The rate table compiled into this build (`{date}.{hash}`): which rates produced the two amounts                                                                |
| `start_unix_secs` | integer | The request's start, whole seconds UTC: the time a time-of-day tier (DeepSeek's off-peak) was decided on                                                       |

**Pricing is pass-through** (owner decision, 2026-10-10). The customer pays exactly what we pay
for the request, on the card of the host that actually served it, fees included. That covers
OpenRouter's 5.5% credit fee, Bedrock's `us.` profile at list + 10%, and each open-model host at
its own rates. So `price_micros == cost_micros` on every row, an estimated row included, and
`price_detail` equals `cost_detail`. Both are logged so a later pricing policy can diverge
without a schema change.

Each amount is rounded once, half-up, to the micro-dollar, from an exact integer sum. An unpriced
row also increments `ai_usage_unpriced_total`, and every one is a request served that cannot be
billed until a human prices it. Pricing costs about 165 ns per row, off the relay path, with no
allocation.

**Repricing stays possible.** The row keeps every fact the price was computed from (tokens by
bucket, served tier, speed and geography, tools by kind, the serving endpoint and its variant,
the vendor's own cost, the estimate flags, the start second), and `rate_version` names the table
that priced it. A corrected rate, a vendor's retroactive invoice change, or a product decision is
applied by running the same facts through `providers::pricing` at another table version. The
golden vectors (`verify/pricing_vectors.json`) are what any such implementation must reproduce.

**Cache hits**

A `cache_hit` row replays the fill's usage (the tokens, tier, speed, geography and tool counts the
client is billed for) but no upstream facts: no `upstream_*`, `served_by`, `container_id`,
`price_variant` or `upstream_status`. It made no upstream call, so it cost nothing, and the
customer is charged what it cost: `cost_micros` and `price_micros` are both 0, `cost_basis` is
`cache_hit` (owner decision, 2026-10-10; a rule, not a setting).

### Deny-Set (`deny.rs`)

Two `IdMap`s (`id_map.rs`: `u64` to a one-byte reason) — tenants (`blackhole.{tenant}`) and
credentials (`blackhole.key.{id}`). Only denied ids are stored: `O(denied)` memory, not `O(tenants)`. A
request is denied if the tenant is in the set **or** (v2) its `key_id` is. Tenant deny wins when
both match and kills every key for that tenant. v1 tokens have no `key_id`, so only the tenant
map can deny them. Both key shapes live under the `blackhole.` prefix; one `WatchedSet` watcher
applies both. Published through a `store_watch::Watched` (an `ArcSwap` only `store_watch` can
write; the deny, allowance and capture sets each sit behind one), so reads on the hot path are
lock-free and nothing but the watcher can change a set.

`IdMap` is a fixed-size open-addressing table of three flat atomic arrays (a one-byte control tag,
the id, the reason: 10 bytes a slot, at most three-quarters full). A miss — nearly every request —
reads only the control bytes, so a lookup costs what the `HashMap` it replaced did; a lookup returns
a state the id really had even while the watcher writes. Measured on the 16-core dev host, random
ids, 99% misses: 10M entries 52 vs 49 ns p50 (`IdMap` vs `HashMap`), 16.8 vs 29.4 bytes per entry
(1M: 21.2 vs 44.9). A concurrent-map crate was measured first and lost: `dashmap`/`scc` +30-100% per
lookup at 10M (a lock or epoch pin per read), `flurry`/`papaya` 40-180 bytes per entry.

Reasons: `Spend` (→ 402), `Fraud` (→ 403), `Unknown` (→ 403, fail-safe for unrecognized values).
Restore = explicit delete from NATS KV or TTL expiry — no gateway-side timer.

### Allowance-Set (`allowance.rs`)

Same WatchedSet / ArcSwap shape as deny, inverted fail direction. Membership = exhausted
(`allowance.{tenant}`, `allowance.key.{id}`). After a successful scan or snapshot — **including
an empty one** — absence is remaining-ok. Until that read, every managed request gets a `503`
with `Retry-After: 5` (`allowance_unavailable`) and does not call `upstream_peer`. A `503`, not a
`402`: the set not being read yet is transient, and stock SDKs treat a `402` as final, while
"quota exhausted" (an exhausted tenant or key) stays the final `402`. v1 tokens have no `key_id`, so only
the tenant grain applies. The control plane writes the bit; this is not a price table and the
gateway does not decrement a remaining counter. Restore = delete the KV entry.

The exhaust bit is written only after usage has shipped and been summed downstream, so a tenant
keeps being served for that lag. The overshoot is `lag × requests in flight × cost per request`;
`tenant_max_in_flight` (`concurrency.rs`) bounds the middle term per process — a sharded, sparse,
exact counter per tenant, claimed after the cache and before the breaker, released in `logging`.
Off by default: the right ceiling depends on how many agents a tenant legitimately runs in parallel.

Checked after deny, before the exact-match cache, so an exhausted key cannot be served from a
cached 2xx.

### Revocation: how fast a change lands, and streams in flight

The contract for a written or deleted `blackhole.{tenant}`, `blackhole.key.{id}`,
`blackhole.kid.{kid}`, `allowance.{tenant}` or `allowance.key.{id}` entry (SEC-17, TEN-1), and, with
the same timing, a `signing_key.{kid}` entry (a new key is trusted, a deleted one retired):

- **A connected gateway applies it within 2s.** The path has no gateway-side timer: the NATS KV
  watch pushes the delta (a JetStream push consumer, `watch_prefix_from`), `recv_many` takes it as
  soon as one is queued, and the batch is applied to the set in place (one `rcu`-and-swap for the small capture and
  signing-key sets). Every `request_filter` loads the set afresh, so the first request admitted after
  the apply sees it. The real cost is one NATS
  delivery: 17–50 ms live (`tenancy_live.rs`). The 2s is the stated bound with that headroom, and
  `a_deny_lands_within_the_bound_and_in_flight_streams_finish` holds it. A delete restores service
  the same way.
- **A disconnected gateway applies it after reconnecting.** While the watch is down the last-known
  set keeps serving (fail-open for deny; allowance after its seed), so a change written during the
  outage is not in force. The watcher reconnects on a backoff of 1s doubling to 30s
  (`RECONNECT_BACKOFF_MAX`), then resumes strictly after its saved revision and replays what it
  missed (or rescans if the history was compacted). Once NATS is reachable again, the change lands
  within one backoff step, at most 30s plus the connect. A connection that dies silently is
  detected by the NATS client's own ping (async-nats 0.53 pings every 60s and drops the connection
  at the third tick with two pings unanswered, so within about three minutes), and until then the
  set is stale. `/readyz` reports `degraded` while the deny watcher is disconnected.
- **A stream already in flight runs to completion and is billed exactly.** Deny and allowance are
  checked once, at admission in `request_filter`, before the cache and `upstream_peer`. Nothing
  later consults them: not a pingora retry, a catalog failover or a key walk inside the admitted
  request, the response relay, or `logging`, which writes the normal row with the provider's own
  usage. The control plane revokes the next request, not a generation already paid for. The one
  re-check is a large-body request's next attempt (`relay_full_body`, after a 5xx, 429 or reset),
  which is a subrequest of its own and goes through `request_filter` again, so it is refused if the
  change landed in between. The attempt it replaces was never relayed to the client, so no stream
  is cut. A `bai_v3` key's expiry follows the same rule: `exp` is judged at admission, so a stream
  admitted a second before it runs to completion.

### Control surface (`control.rs`) and payload capture (`capture.rs`)

The `x-beyond-*` headers are the per-request control surface, parsed once in `request_filter` after
identity is verified. Every `x-beyond-*` request header — these, `x-beyond-model`, and any name the
gateway does not define — is stripped in `upstream_request_filter` before the request leaves, on
every route, BYO included.
**Managed only** — a BYO request carries no verified `tenant_id`, so a tag on it would be an
unattributable row, the same reason `ai.usage` is managed-only.

| Header              | Value                                                           | Effect                                          |
| ------------------- | --------------------------------------------------------------- | ----------------------------------------------- |
| `x-beyond-metadata` | flat JSON object of scalars, ≤1KB, ≤16 keys                     | tags `ai.usage` + `ai.payload`                  |
| `x-beyond-capture`  | `on` / `off`                                                    | enables or suppresses capture for this request  |
| `x-beyond-cache`    | `on` / `off`                                                    | `off` skips exact-match cache lookup and store  |
| `x-beyond-order`    | comma-separated `ProviderSpec::name`s                           | those providers first, then the rest of the row |
| `x-beyond-only`     | comma-separated `ProviderSpec::name`s                           | drop anyone on the row not named                |
| `x-beyond-split`    | `name=weight` pairs, each weight <= `u32::MAX / MAX_CANDIDATES` | weighted primary; leftover stay failover        |

**Nothing here can fail a request with a 4xx.** Malformed, oversize, or unrecognized values are
dropped and counted on `ai_control_header_errors_total`, and a name that names no catalog provider is counted
on `ai_control_unknown_provider_total`; the request proceeds as if that value were absent. An observability header that can 400 a customer's inference call is a worse bug than the
missing observability — and on a proxy, the header we would be rejecting was written by _their_
SDK. An `only` filter that leaves no pool-keyed candidate is a routing 503, the same as a row with
no keyed provider — not a parse rejection.

**Metadata is re-serialized, never passed through.** The client's JSON is parsed, validated, and
re-emitted from the parsed values with keys sorted. Log injection is therefore structurally
impossible rather than filtered-for, and identical tags always render identically.

Capture has **two enablers and one suppressor**, because they serve different people:

| Source                       | Enable | Suppress | Serves                                                            |
| ---------------------------- | :----: | :------: | ----------------------------------------------------------------- |
| Control plane (`aicapture.`) |   ✓    |    —     | operator; retroactive; needs no cooperation from the client       |
| `x-beyond-capture`           |   ✓    |    ✓     | caller; per-request precision — "log this trace" / "not this one" |

The header wins in both directions. The control-plane path is the one the founding use case needs:
when a user reports that the agent did something stupid, the request has already happened and the
client cannot be changed. A header-only design would require the customer to ship code before we
could help them, and would make debugging a _misbehaving_ client impossible.

An explicitly requested capture is **never sampled away** — a caller who asks to log one trace and
silently gets nothing is the single outcome that makes the feature useless. Sampling (`sample_n`)
bounds only control-plane-enabled capture.

**Enablement expiry costs zero gateway code**: the control plane writes the `aicapture.{tenant}`
entry with a slipstream TTL, and its expiry arrives as an ordinary `Delete` delta.

### Served-by response headers

Every response says what served it, so a client sees a failover or a cache replay without a log
search:

| Header                    | When                                        | Value                                                                       |
| ------------------------- | ------------------------------------------- | --------------------------------------------------------------------------- |
| `x-beyond-request-id`     | every response                              | the `request_id` on `ai.usage` / `ai.payload`                               |
| `x-beyond-provider`       | every upstream response, and a cache replay | the provider that answered (on a replay, the one that originally served it) |
| `x-beyond-upstream-model` | catalog walks (`/auto`, managed `/v1`)      | the model id as the gateway sent it to that provider                        |
| `x-beyond-cache-status`   | cache replays only                          | `hit`                                                                       |

The namespace is the gateway's. Any `x-beyond-*` header on the upstream response is removed before
the gateway adds its own, so a provider (or anything between us and it) cannot tell the client who
served a request or that it was a cache replay.

On a managed response the provider's rate-limit headers (`x-ratelimit-*`, `anthropic-ratelimit-*`) are removed too: they describe Beyond's shared pool key, not the
tenant's limits. `retry-after*` and `x-should-retry` stay. A BYO response relays all of them.

Cost is deliberately **not** returned. The gateway prices the row in `logging` (see "The price
(authoritative)"), after the response head has gone and, on a stream, once the final usage is in,
so no response header could carry it. A per-request cost lookup belongs to the control plane,
keyed by `x-beyond-request-id`. The provider header value is
precomputed per provider at boot (`Provider::name_header`), so it is a refcount bump per response.

### Capture is a tap, not a buffer

Capture copies each chunk as it passes and **never withholds a byte** — the same passive-tap
contract as the usage tail beside it. Nothing is rewritten, so there is no added client latency,
only bounded memcpy and memory. `tests/capture.rs` asserts byte-identical relay in both directions
with capture on; that is the invariant that would make the feature unshippable if it broke.

Two details that follow from where the taps sit:

- **Head, not tail** — deliberately the inverse of `UsageTail`. Usage lives at the _end_ of a
  response; meaning lives at the _start_ of a request. Truncating from the front would discard the
  system prompt, which is the part that explains what the agent was told to do. Truncation is
  flagged, because a capture that reads as complete when it isn't produces confident wrong
  conclusions mid-incident.
- **Pre-rewrite bytes** — the request tap runs on the chunk as it arrives, before both end-of-stream
  rewrites (`stream_options` injection and the model-routed `model` re-spelling). Capturing a
  `stream_options` the client's SDK never sent, or a `model` re-spelled for whichever failover
  candidate served, sends an engineer hunting through their own code for something the gateway put
  there.

Bodies only, never headers — so no pool key or `Authorization` value can reach a capture. Partial
captures are kept and marked (`complete: false`): `logging` runs on upstream errors and client
disconnects too, and "the stream died at token 400" is frequently the answer.

### Usage file sink (`usage_file.rs`, `AI_USAGE_DIR`)

By default `ai.usage` rows go to stdout. With `AI_USAGE_DIR=/var/log/ai` (config key `usage_dir`) they
go **only** to hourly files in that directory, where a logfwd sidecar tails `*.jsonl`; stdout then
carries diagnostics and nothing else. The usage layer is unchanged, so a row is the same fmt-layer
JSON line byte for byte: only the `MakeWriter` differs (`UsageOut` in `main.rs`). The directory is
created and the current file opened at boot; failing to is a boot failure (a gateway that cannot
record billing does not serve). Rows are billing metadata only, as on stdout: never a prompt or a
response.

- **Layout:** `<dir>/ai-usage-YYYYMMDDTHH.jsonl`, the hour in UTC, one JSON object per line.
- **Restart:** the file is opened `O_APPEND`, never truncated. If the previous process died mid-row,
  the unterminated line is ended with `\n` first so the next row does not fuse onto it.
- **Rotation:** the hour is read from the clock under the same mutex that writes the row, one
  `write(2)` per row, so the boundary falls between two rows: none lost, none split, none duplicated.
  The finished file is `fdatasync`ed on rotation.
- **Blocking, lossless:** the row is written to the OS synchronously on the thread that finished the
  request, before its accounting is done, like the stdout writer. A failed write (disk full, directory
  gone) is counted once on `ai_usage_write_errors_total`, reported on stderr, truncated back to the
  last whole row, and **retried every 100 ms until it lands**: the request waits, never drops.
  Alert on that counter; a stuck disk stalls billing writers by design.
- **fsync policy:** not per row. Measured on this host's NVMe: a row is ~1.8 us (one `write(2)`); with
  `fdatasync` after each it is ~5 ms. A ticker thread `fdatasync`s a dirty file every second instead
  (off the request path). A gateway crash or SIGKILL loses nothing (the kernel has the row); power loss
  or a kernel panic can lose up to about the last second of rows.
- **Retention:** logfwd never rotates, so at boot and on each rotation files whose hour (read from
  the name, not mtime) is more than 48 h old are deleted. The current and previous hours are never
  candidates. Only `ai-usage-*.jsonl` names are considered.
- **One writer per file:** the active file is `flock`ed. If another process holds the hour's file
  (an overlapping old and new gateway on one host), this one writes
  `ai-usage-YYYYMMDDTHH.<pid>.jsonl` instead; the glob still matches. ECS runs one gateway per task,
  so this is a safety net.

### Log egress (`capture_sink.rs`)

`ai.usage` keeps a blocking writer (stdout, or hourly files with `AI_USAGE_DIR`: see above) and is **lossless** — a dropped billing row is money we
can't account for. `ai.payload` and the diagnostics (every other target) each get a **bounded,
lossy** queue drained by its own OS thread, and overflow drops the line rather than waiting.
`init_tracing` installs three layers whose target filters are exact complements: `ai.usage`,
`ai.payload`, and every other target.

Each queue is bounded twice, in lines and in the bytes those lines hold (D262). A line count alone
was not a memory bound for payloads: one `ai.payload` line holds up to two `capture_max_bytes`
bodies, up to six times larger again after JSON escaping, so a full 1 024-line queue behind a
stalled pipeline could pin 0.5–3 GiB that no budget (`max_buffered_body_bytes` included) counted.
A line is charged against `capture_queue_bytes` (64 MiB) when it is enqueued and released once the
drain thread has written it; one that would cross the bound is dropped and counted like a
full-queue drop. Two atomics on the enqueue, none on a request that captures nothing.

Diagnostics moved off the worker threads for the same reason payloads did (D263). They were written
with a blocking `write(2)` on the Tokio worker that emitted them: when the log forwarder stopped
draining the pipe, the first `warn!` parked its worker, then the next, until every worker was
parked with its requests' tenant slots and body budget held. And a `warn!` per rejected request
made stdout the bottleneck of a flood the rejection exists to shed. Now a diagnostic line goes into
its own queue (8 192 lines, 16 MiB), drained by the `ai-log-sink` thread; when it is full the line is
dropped and counted on `ai_log_dropped_total`. `request rejected` lines are also capped at 100 a
second process-wide (`proxy::LogRate`, three relaxed atomics on the rejection path only); the rest
are counted and the next line logged carries how many were left out (`suppressed`), while
`ai_rejections_total` still counts every rejection.

**Why billing rows stay on the worker.** A dedicated billing writer fed by a queue that blocks when
full was considered and rejected. It cannot make a stalled pipe cheaper: once its queue fills, the
worker blocks on the queue exactly as it blocks on the pipe today, so it only delays the stall by
the queue's depth. And it would weaken the guarantee: a row in a queue is not yet in the pipe, so a
crash, a panic abort or the end of the grace period would lose rows that today are already written
when the request's `logging` returns, and every exit path would need a flush. A stalled pipe
stalling billing traffic is the price of never dropping a row; the diagnostics and payloads no
longer add to it. The three writers share stdout's lock, so a sink thread blocked in `write(2)`
holds it, and a billing row behind it waits as it would on the pipe.

`AI_LOG` filters the diagnostic and payload layers only. The `ai.usage` layer has no level filter:
billing rows are not diagnostics, and when one global filter covered every layer, `AI_LOG=warn`
silently dropped every row. It does give `tracing` a max level hint of INFO (the rows' level,
`usage::usage_log_filter`): a filter with no hint made the whole subscriber's max level TRACE, so
`LogTracer` dispatched every pingora `debug!`/`trace!` record only for each layer to drop it. A row
whose stdout write fails (a closed or broken pipe) is counted on
`ai_usage_write_errors_total` and reported on stderr, the only record left of it.

The hazard this removes is real: a synchronous multi-KB write means that if the log shipper stops
draining the stdout pipe, `write(2)` blocks and a _log sink_ is applying backpressure to the proxy.
Observability that can stall the data plane is a worse bug than the missing observability.

Drops are counted on `ai_capture_dropped_total`. That counter is what makes a missing payload
diagnosable ("capture was on and we lost it") rather than ambiguous ("was capture even on?") —
which is exactly the question asked during the incident capture exists to serve. It counts every
lost line: one dropped on a full queue, one the destination refused (a closed stdout pipe), and one
enqueued after shutdown began (D208), or over the byte bound (D262). On SIGTERM, the drain that
exits once nothing is in flight first writes out what is queued, payloads then diagnostics
(`CaptureDrain::finish`: an empty line, which no event produces, tells the sink's thread to flush
and stop, since the `tracing` subscriber holds a sender for the life of the process), waiting at
most 5 s in all or the rest of the grace period; lines still queued after that are lost with a
warn line. Before, `exit(0)` dropped them silently. Pingora's own exit path, at the end of the grace
period, flushes them the same way.

**Downstream schema.** Payload rows ship on the same logfwd/OTLP path as `ai.usage` and correlate by
`request_id`, which is also returned to the client in `x-beyond-request-id` — so a user quoting that
id resolves straight to their conversation with no join table. Retention and deletion are the
store's concern, not the gateway's: a `TTL captured_at + INTERVAL <n> DAY` clause on the table, and
`ALTER TABLE ai_payload DELETE WHERE tenant_id = ?` for a tenant erasure request. The gateway emits
and forgets. `metadata` arrives as a JSON object string; materialize it as `Map(String, String)` so
`GROUP BY metadata['feature']` answers "which feature is burning money" against the same row that
carries the tokens.

### Response cache (`cache.rs`)

An **in-process** exact-match store — this pod, not the fleet. Identical managed catalog-walk
requests replay a stored 2xx and skip the provider **on the replica that filled it**. Another
replica starts empty. Off unless `cache_ttl_secs > 0`. There is no Redis (or other shared store) on
the miss path: a miss is always the unbuffered upstream relay. `ai_cache_scope{kind="process"}=1`
is the honesty metric; do not alert as if a shared cache were in front of the providers.

**The key is the client request plus the walk, not the upstream attempt.** Hash of the pre-rewrite
body + method + inbound path + `tenant_id` + the resolved catalog row + the `anthropic-version` and
`anthropic-beta` values (`cache::VARY_HEADERS`) + the effective candidate order (`ProviderId`
indices). The row matters because `x-beyond-model` names it, not the body: the body's `model` is
overwritten per candidate, so without the row a `gpt-4o-mini` request whose body matched an earlier
`gpt-4o` one replayed the `gpt-4o` answer whenever the two rows shared a provider set. The two
Anthropic headers change what the provider generates for the same body; the other forwarded headers
do not. Two ahash
passes with a process-secret key — not `DefaultHasher`, which is SipHash-1-3 with zero keys, run
over the whole body on the lookup in front of `upstream_peer`. Not the pool key, not the serving
candidate, not the raw virtual key: a 429 that walks to a second key and then 200s is still one
client request and is stored under that request's body hash. Split/order permute the walk, so each
arm is its own cache entry rather than pinning A/B traffic to whichever provider filled first.
Tenants cannot read each other's entries.

**Lookup only where the body is already in hand** before `upstream_peer` — the headerless managed
catalog walk on `/v1` and `/auto`, the same peek that resolves `model`. BYO and `/{provider}`
passthrough are not cached this round: those paths do not have the client body before connect.
A `Content-Length` at or past the 64 KiB peek cap, or a missing one, skips lookup rather than
draining into pingora's truncated-complete hang.

**A hit short-circuits in `request_filter`.** The stored status, Content-Type, and body are written
to the client; there is no upstream, no breaker permit, no key-walk. `logging` still runs: `ai.usage`
carries `cache_hit` and the tokens stored on the fill, and `ai_cache_hits_total` counts it.

**A miss is still an unbuffered relay.** The fill is a tap — copy, never withhold, the same contract
as payload capture. Insert only on a complete 2xx (a stream whose terminal event reached the
client is complete even if the client then closed first; see "A stream is complete when its
protocol says so"). Client abort, 4xx/5xx, and truncation (the tap
hit `cache_max_bytes`) are all skips: serving a cut or error body as a cached 2xx would be a silent
wrong answer. Cache errors never fail the request: a poisoned lock is recovered, a full store
evicts the oldest insertion, an oversized body is dropped. One TTL means insertion order is expiry
order, so a fill drops only the expired prefix and does not scan the live entries to learn that a
new key is absent. Refreshing a key moves it to the back.

`x-beyond-cache: off` or `Cache-Control: no-store` skips lookup **and** store. `x-beyond-cache: on`
cannot turn a disabled cache on; `cache_ttl_secs = 0` is the operator's off switch.

### Rate Guardrails (`ratelimit.rs`)

Two fixed-memory tiers, checked before Ed25519 verify and before any upstream connection:

| Tier                 | Key             | State           | Default ceiling | Managed exempt? |
| -------------------- | --------------- | --------------- | --------------- | --------------- |
| Per-credential       | Hash of raw key | 5.24 MB sketch  | 100 req/s       | No              |
| Global BYO aggregate | Single bucket   | one 64 B atomic | 1000 req/s      | **Yes**         |

Only the per-credential tier needs a sketch: its key cardinality is unbounded, so it uses a pair of
count-min estimators (5 × 65536 counters each) rotated at the window boundary, giving fixed memory
with no per-key entry and no GC. The `SLOTS` derivation — peak N, the false-throttle budget against
`rate_limit_rps`, and the cache/rotation cost on the other side — is written out in full at the
constant in `ratelimit.rs`. The global BYO tier is _one_ bucket, so it is one cacheline-isolated
`AtomicU64` packing `(window_index, count)`: exact, contention-minimal, and reset-free (opening a
window is the same CAS as counting a request).

Neither tier uses `pingora_limits::rate::Rate`. `Rate::maybe_reset` subtracts an atomically-loaded
reset timestamp from an independently-taken clock reading, which underflows whenever the two are
inverted by a stall — a panicking worker under the workspace's `overflow-checks`, reproduced in
seconds under oversubscribed threads. The local `WindowedRate` keeps the same red/blue rotation but
compares monotonic window _indices_ instead, so there is nothing to underflow. Both tiers take the
window index from one clock reading per request (`RateLimit::check_at`). `request_filter` passes
the `Instant` it already took at admission, so the limiter does not read the clock again.

The per-credential tier is keyed on the **raw presented credential** (not the verified tenant),
which has two consequences: (1) the guard sits ahead of verify, so forged tokens are rejected
before any crypto work; (2) virtual keys are deterministic per `(tenant, app)`, so this is
effectively per-(tenant, app) granularity without a registry lookup.

The global BYO aggregate exists because BYO traffic exits from the gateway's own egress IPs
carrying the caller's raw token. A flood of distinct junk BYO tokens each get their own
per-credential bucket and slip through that tier — the aggregate caps total BYO egress rate to
protect the gateway's IP reputation with providers. Managed traffic is exempt because it's verified
before any upstream connection and cannot be forged.

Both tiers are generous circuit breakers, not quotas. `rate_limit_rps = 0` / `byo_rate_limit_rps =
0` disable them independently.

### Circuit Breaker (`circuit_breaker.rs`)

A per-provider, lock-free circuit breaker (single packed `AtomicU64`; windowed failure policy) sits
on the upstream path. It protects against a **broken provider**, which is a different failure than
the rate guardrails (which protect against abusive _inbound_ load):

- **Failure = the provider is broken** — a `5xx` response or a connect failure. The breaker
  **opens** on a failure _rate_: at least `circuit_breaker_threshold` failures within
  `circuit_breaker_window_secs`, **and** at least as many failures as successes since the window's
  first failure. A success no longer wipes the count, so a partial brownout (every other request a
  `5xx`) opens it, which a success-resets rule never did; a busy healthy provider's background
  errors do not, because its successes outnumber them. The window is **fixed**, not rolling: it
  starts at its first failure, and the first failure after it ends starts a new one with both
  counts at zero. Both counts saturate at the same cap (16383), so a failure majority can always
  trip it (the success count once ran to 65535 while failures stopped at 16383, and a busy window
  past that could never open). While open, requests to that provider
  fast-fail with `503` and `Retry-After` set to the seconds left until it half-opens
  (`ai_rejections_total{reason="circuit_open"}`) instead of piling up against the read timeout and
  exhausting connection / in-flight slots for _every_ provider (head-of-line blocking by one sick
  dependency). After `circuit_breaker_reset_secs` it half-opens and admits a probe; success closes
  it, failure reopens it.
- **The probe resolves at its response header**, not at the end of its stream: a `2xx`–`4xx` head
  closes the breaker, a `5xx` reopens it. A probe resolved only at end of stream let one long or
  stalled stream (up to the read timeout) 503 that provider for everyone. A probe permit that is
  still unresolved a whole `circuit_breaker_reset_secs` after it was handed out (a header that
  never came) is reclaimed and a fresh probe admitted.
- **A permit belongs to a probe generation.** `allow()` returns a `Permit` carrying the half-open
  _generation_, held in the packed word's 14-bit failure field while OPEN or HALF_OPEN. Each OPEN →
  HALF_OPEN and each stalled-probe reclaim bumps it (an opening breaker seeds it from the clock), so
  the same single CAS that reclaims also disowns every permit out. A permit from another generation
  (reclaimed, from an earlier half-open, or claimed while CLOSED) is then a no-op in HALF_OPEN:
  `release` returns nothing and `record_success_for` / `record_failure_for` decide nothing. Before
  (D256), a reclaimed probe that later ended with no outcome released a permit it no longer held,
  so `half_open_permits = 1` ran two probes and the count could drift upward; its late answer also
  closed or reopened the breaker under the live probe. `release` still saturates at
  `half_open_permits`. Outside HALF_OPEN a permit's outcome counts as any other. There is no outcome
  without a permit: a `Permit` is `#[must_use]`, neither `Copy` nor `Clone`, made only by `allow()`,
  and consumed by `record_success_for`, `record_failure_for` or `release`, so the compiler rules out
  an attempt resolved twice or never claimed.
- **A `429` is NOT a failure.** It means the provider is healthy and throttling _that credential_ — a
  velocity/spend signal the rate limiter, the same-provider key walk, and the client's `Retry-After`
  backoff own. Tripping on it would convert a self-healing throttle into a self-inflicted outage. The
  breaker records any response that _arrived_ (2xx/3xx/4xx incl. 429) as a **success**; only 5xx and
  transport failures count against it. A key-walk retry does not record a breaker failure and does
  not claim a second permit.
- **A client giving up is NOT a failure.** Pingora tags a client-side abort `ErrorSource::Downstream`,
  and only non-`Downstream` errors count. Cancellation is routine for a coding agent (a user hits ESC
  on a slow turn); counting those opened breakers on perfectly healthy providers, and because
  `half_open_permits` is 1, a cancel-prone request drawn as the recovery probe reopened the breaker
  every time — so it could not recover while users were cancelling.
- **A client's bad upload is NOT a failure.** A chunked body that crosses the 100 MiB cap is aborted
  with an error tagged `Downstream` (pingora answers 413). An upstream error that ends a request whose
  body was still arriving (the attempt had fed body bytes and the client had not finished) means the
  provider was waiting on the client: a stalled or abandoned upload. Neither counts. Before this, any
  caller, BYO included, could open a provider's breaker for every tenant with a few oversized or
  stalled uploads. A connect failure feeds no body byte, so it still counts. The cost: a provider
  that resets the connection mid-upload is not blamed for it either; one that answers 5xx is. A
  stall's read timeout is retagged as the client's in `error_while_proxy` (D260, below), so a
  catalog walk does not fail over either, which would have charged the candidate it left from
  `upstream_peer`.
- **Nor is either of those a success.** An attempt that ends with no provider outcome (no response
  head, and the error is the client's: an abort, a stalled or abandoned upload) gives its permit back
  without one (`CircuitBreaker::release`). Recording a success there closed a half-open breaker on a
  probe that never heard from the provider, and every caller then flooded a provider that may still
  be broken. Released, the probe permit goes to the next request, and the stalled-probe reclaim
  above counts from that new handout, so it stays one probe at a time.
- **Applies to all traffic** (managed + BYO) — a down provider is down regardless of whose key is
  used. One breaker per provider, built at boot, shared lock-free across callers.
- `circuit_breaker_threshold = 0` disables it.

**The permit ledger.** A request's `Leg` (`proxy.rs`) is one candidate's share of it: the provider,
the pool key it sends, its address cursor and refused-stream resend, and the `Permit` it owes, held
**iff** exactly one `allow()` is outstanding against that provider. `response_filter` (a response
head arrived) and `logging` (no head ever did) resolve it through the leg, which takes the permit —
so one `allow()` yields exactly one outcome or release, and a scarce half-open probe permit can
neither leak nor be resolved twice. A candidate switch builds a new leg, so no key index or permit
of provider A's reaches provider B; a leg dropped with its permit still out (a panic unwinding the
request) releases it.

For a provider-routed request that is the old behaviour restated: `allow()` is the last thing in
`request_filter` (after every other rejection, so a permit corresponds to a real upstream attempt),
and the leg owes the permit it returned (none when the provider has no breaker).

For a **model-routed** request the ledger is owned by `upstream_peer`, which gates each candidate as
it is chosen and records the outgoing candidate's failure when it moves on. Three reasons it lives
there and not in `fail_to_connect`:

- `upstream_peer` is the only hook that changes `rc.leg`, which is what makes recording the
  wrong candidate structurally impossible.
- It is the only hook that runs on _every_ attempt. Pingora's default `error_while_proxy` marks a
  reused-connection failure retryable on its own, without consulting `fail_to_connect` at all.
- `fail_to_connect` would double-record whenever the candidate list ran out: `retry` stays false, and
  `logging` then also resolves the still-pending permit — tripping the breaker at half its configured
  threshold on the last candidate, precisely where traffic lands once the primaries are sick.

Candidate selection gates with `allow()`, deliberately **not** `state()`: the OPEN → HALF_OPEN
transition happens _inside_ `allow()`, so a `state()` pre-check would report `Open` past the reset
timeout, skip a candidate `allow()` would have admitted as a probe, and leave the breaker with no way
to ever close.

### Refusals (`refusal.rs`)

Every request the gateway itself refuses is one `Refusal` variant, and the variant answers all of
it: `status()`, `kind()` (the error `type`), `message()`, `body()`, `metric()` (the
`ai_rejections_total` label) and `retry_after()`. Each `match` is exhaustive, so a new refusal does
not compile until it has a status, a body and a label: none can be answered with one message and
counted under another, or go uncounted. Every label but `response_too_large` (a translated response
cut mid-relay, which ends a stream rather than refusing a request) belongs to some refusal.

A refusal is answered from one of two places, with the same bytes either way:

- **Before any upstream** (`request_filter`, and a large body before its `FullBody` re-run),
  `AiProxy::refuse` counts it and writes it: the `request rejected` log line (D263's cap), the
  status, the body, `Retry-After` and `x-beyond-request-id`. It is not an `async fn`: the refusal
  moves into a boxed write, so `request_filter`'s future holds one pointer at that await rather than
  room for the write's state machine on every admitted request.
- **From a later hook** (`request_body_filter`, the deadline), `refusal_error` counts it and raises
  it as pingora's error. The type is a `CustomCode(label, status)`, so every check that treats a
  `CustomCode` or `HTTPStatus` as the gateway's own decision (`error_while_proxy` passes it through,
  `gateway_refusal` bills nothing) still does, and the refusal rides as the cause. `fail_to_proxy`
  reads it back (`Refusal::of`, a downcast of the root cause, while the error keeps the refusal's
  type) and answers with its body; `is_deadline` is the same downcast. Nothing reads an error's
  message text. Pingora's own `Fail to proxy:` line now prints the label and the message as cause
  (`Downstream duplicate_model cause: bad request`).

A refusal whose message is fixed has its body spelled out at compile time (`fixed!`, in the key order
`serde_json` writes), so a flood of bad keys or rate-limited requests is answered with
`Bytes::from_static`: no JSON DOM, no `String`. One that names something from the request (a model,
a path, a field) builds its body with `serde_json`, so caller text cannot break out of the JSON. The
failures `fail_to_proxy` answers that are not refusals (a connect failure, a provider that failed
after it had the request) have their own static bodies (`proxy::FAILURES`), found by `(type,
message)`.

Two refusals have a second variant because what the client is told depends on whether the request
headers already went upstream: a duplicate root `model` is named before connecting
(`DuplicateModel`) and the generic `bad request` after (`DuplicateModelLate`), and a foreign id names
its field before connecting (`ForeignId`) and not after (`ForeignIdLate`). `IdSigningUnset` is a 503
without `Retry-After`, unlike every other gateway 503: no retry fixes a deployment with no signing key.

### Body rules (`body_rules.rs`)

The refusals a request body earns are one ordered list of rules, `Rule::ORDER`, which is refusal
precedence: a body that breaks two is told the first. A body is checked at three points, and each
rule says where it applies:

| Rule             | Refusal                                    | `Connect` | `Relay` | `Buffered` |
| ---------------- | ------------------------------------------ | --------- | ------- | ---------- |
| `DuplicateModel` | `DuplicateModel` (`…Late` once `Buffered`) | ✓         |         | ✓          |
| `OutputLimit`    | `OutputLimit`                              | ✓         |         | ✓          |
| `RefusedInput`   | `RefusedInput` (image input, tools)        | ✓         | ✓       |            |
| `Unpriced`       | `Unpriced` (`unpriced::inspect`)           |           |         | ✓          |
| `CatalogMiss`    | `CatalogMiss` (managed `/{provider}`)      |           |         | ✓          |
| `Background`     | `Background`                               | ✓         | ✓       | ✓          |

`Connect` is `request_filter` with a small catalog body in hand, before connecting; `Relay` a large
catalog body before its `FullBody` re-run; `Buffered` the end of a body `request_body_filter`
buffered whole (a managed `/{provider}` relay, or that re-run). So a small body with two `model`
keys and an image is told about the `model`, and a large one about the image: the re-run sees the
duplicate only once buffered.

A rule reads `Facts`, never the bytes: each point fills in what applies there, from the scan it
already made, for the requests a rule is for (a catalog walk, a managed key, a Responses path). At
`Connect` the facts about the body's shape are checked as soon as it is scanned, and the row's
(input, `background`) once the walk is shaped, after the control surface is parsed and counted;
the second check runs the whole list again on all the facts. The body rewrites (the
output-limit clamp, translation, the strips, the model re-spelling, `stream_options`) stay a
separate step after the rules pass, on a buffered body only. Signed ids are checked apart:
verifying them also rewrites the body, and a store relay checks them where it holds the signer
(first on `Relay` and `Buffered`, after the walk on `Connect`). `tests/refusal_precedence.rs` pins
which refusal answers each pair at each point, end to end, a foreign id's place included.

### Body rewrites (`rewrite.rs`)

A buffered body is edited in place by splices at offsets the one `peek::scan_buffered` walk found:
the `model` value, each output limit's digits and key, the `stream_options` value or the point just
inside the root where one goes. A splice moves every byte after it, so an offset taken before an
edit and used after it points into the wrong bytes, and the body goes upstream corrupted but still
JSON-shaped. `rewrite::ScannedBody` owns the bytes and their scan as one value, and its offsets are
private:

- An edit the scan can follow is a method that consumes the body and returns it with every offset
  moved by that edit (`Splice`: a byte before it stays, one past it moves by the length change, the
  edited range becomes the replacement). The clamp, the `stream_options` rewrite and the model
  splice re-derive nothing: no second walk.
- An edit it cannot follow (translation, the strips, the null and `developer` rewrites) goes through
  `ScannedBody::edit`: the scan is sealed in the `Edit` while the bytes may change, and
  `Edit::finish(changed)` re-scans when they did. `changed` is the edits' own report, so debug
  builds check a `finish(false)` against a fresh scan and panic when they differ (an unreported
  edit, same length or not). The `max_tokens` rename and the ambiguous `stream_options` removal
  re-scan too; both are rare.
- A range an edit cuts into would mean the scan and the edit read the bytes differently (only
  `force_include_usage`'s `serde_json` parse against the scan's `model` span could). Debug builds
  stop there; a release build moves it as the hand-adjusted code did, so the bytes sent are
  unchanged. The properties never reach it.
- What reads the bytes outside borrows them (`ScannedBody::bytes`), so no offset or slice can be
  held across an edit. `peek::BufferedScan` still reports raw offsets, for tests and the
  connect-time body rules, but nothing that ships edits with them. `rewrite` is crate-private;
  benches and property tests reach `ScannedBody` through a `#[doc(hidden)]` root re-export.

Order. `request_body_filter` runs the clamp, then the opaque edits, then (native OpenAI Chat) the
rename, then `ScannedBody::into_upstream`: drop an ambiguous `stream_options`, force
`include_usage` into a client-sent one, re-spell `model`, inject `stream_options` into a stream that
sent none. Because every offset moves with every edit, that order is the behaviour's (what was
always sent), not a constraint the offsets impose; debug builds assert each offset stays inside the
body and that a body never both sent `stream_options` and is given one.
`prop_scanned_body_edits_*` (`props_lex.rs`, `props_peek.rs`) check the sequence writes the bytes
the old hand-adjusted free functions wrote (`props_support/old_rewrite.rs`), and valid JSON with
the expected `model`, limits and `include_usage`.

### Retries (`retry.rs`)

Whether a failed attempt is retried, and how, is one function, `retry::decide`. The hooks that can
ask pingora for another attempt (`upstream_response_filter`, `fail_to_connect`,
`error_while_proxy`) report what they saw as a `retry::Failed`: the failure (a connect, an error
status at the head, a connection lost once it was up), the walk (the failing slot's catalog index,
whether another candidate or address remains), and the body (replayable by pingora, past its
buffer, or held by a `FullBody` parent). They act on the `Decision` it returns: move the key, the
address or the walk, count it, log it. None decides inline.

| `Decision`              | Next attempt                                                                                    |
| ----------------------- | ----------------------------------------------------------------------------------------------- |
| `Resend(SameLeg)`       | pingora resends on this leg: the next pool key, the next address, a fresh connection, a refusal |
| `Resend(NextCandidate)` | pingora resends to the walk's next candidate                                                    |
| `Rerun(RelayRetry)`     | the `FullBody` parent drops this attempt and re-runs: a candidate, a key, or a reset            |
| `Stand(Stand)`          | none; `Stand` names a key walk or failover the body could not take, which the hook counts       |

It keeps one rule for all of them: **a body the provider may already have is never sent again,
unless the provider proved it unprocessed** (`Lost::may_resend`: an HTTP/2 refusal, or a pooled
HTTP/1.1 connection it reset with the request unread). An error status is the provider's answer, so
it may walk to another key or candidate whenever pingora still holds the whole body. A connect
failure moved no body byte. `retry_tests.rs` holds the function to the rules the hooks ran inline
before it, over every combination of facts the hooks report (a lost connection's after
`proxy::read_lost` skips the ones `decide` can't read), and names each outcome.

### What is process-wide

Mutable state belongs to the gateway (`GatewayState`), so two gateways in one process (as the unit
tests build them) never share it: the count of live requests the shutdown drain waits on
(`GatewayState::live_requests`) is one. What stays a `static` is process-wide by nature:

| Static                                    | Why                                                                      |
| ----------------------------------------- | ------------------------------------------------------------------------ |
| `deadline::{BASE, NOW_MS, TICKER}`        | one coarse clock and its one ticker thread; a per-chunk read is one load |
| `circuit_breaker::MONOTONIC_BASE`         | every breaker's packed timestamps count from one origin                  |
| `proxy::REJECT_LOG`, `log_second`         | the rejection-line cap guards the process's one stdout                   |
| `admin::LAST_SCRAPE`                      | sizes the scrape of the default Prometheus registry, itself process-wide |
| `cache::KEY_HASHER`                       | a per-process secret, immutable once made                                |
| `control::*_NAME`, `signed_id::ID_KEY`, … | immutable lookups built once (the header names at compile time)          |
| `translate::fresh_id`'s counter           | ids unique across the process                                            |

---

## Why It Behaves This Way

### Why rate guardrails sit before Ed25519 verify

Ed25519 verify is ~26µs — roughly 300–1000× more expensive than every other **always-on**
per-request operation (deny, allowance, the pin, the rate-limit check). A flood of forged `bai_v1`
tokens could drive unbounded crypto work if the rate limit came after verify. By checking the
per-credential bucket first (keyed on the raw token, no crypto), a forged-key flood is rejected in
tens of nanoseconds per request. Legit traffic is unaffected: the rate guard passes through, then
verify runs as normal. The unit bench (`benches/unit.rs`) asserts this: `key/verify` ≈ 26µs;
`ratelimit::check` ≈ 70ns single-threaded, ≈ 130–190ns at 16 threads under a flood of distinct
credentials; 0 allocations for either. Two paths are not in that "always-on" set and can sit next
to verify: a cross-wire `translate` of a 64 KiB body (~34µs, once) and, only when the response
cache is enabled, fingerprinting a 256 KiB body (~35µs). See the benchmarking table.

### Why the body injection exception exists (`managed + OpenAI + streaming`)

OpenAI streams no usage chunk unless `stream_options.include_usage: true` is set. Without it, a
streaming managed request is unmeterable: no usage block in the response means no billing fact. The
gateway injects this field server-side so callers using stock SDKs get metered without any
cooperation. The request is buffered (`MAX_REQUEST_BODY` cap), the field injected, and the body
re-framed as chunked upstream. Scoped to managed + OpenAI-dialect + streaming only: a BYO or
non-streaming body is relayed as sent, without the field.

A client that sends `stream_options` itself does not get to turn metering off: `include_usage:
false` is rewritten to `true`, an object without it gains it, and a non-object value is replaced
by `{"include_usage":true}` (step 2 of `rewrite::ScannedBody::into_upstream`, which parses only that value, and only on
the requests that send one). Without the usage chunk the row would be an estimate that cannot see
hidden reasoning. The visible cost: such a client receives one chunk it did not ask for, OpenAI's
usage chunk with `choices: []`, which every OpenAI SDK already accepts.

Nor does a second key. OpenAI's parser keeps the **last** of duplicate keys and decodes escaped key
names, while the scan reads the first raw `stream_options`. So when the root carries more than one
`stream_options`, or any spelled with escapes (`"stream\u005foptions"`), every such member is cut
out by span (`peek::remove_root_members`) and the usual injection adds the one that reaches OpenAI.
`stream` itself is read the same way: a key that decodes to `stream` (`"str\u0065am"`) counts, and
the last one decides, so a client cannot hide `stream: true` from the scan (D88).

### Why the deny-set watch resumes from a saved revision

A plain `watch_prefix` (NATS `DeliverPolicy::New`) would miss any entry written in the window
between the initial seed scan and the live watch attaching. `store_watch.rs` records the stream
revision at which the seed was complete and calls `watch_prefix_from` to resume from that revision
— so a deny written during the gap is delivered, not silently dropped. This revision is also
persisted across reconnects, so a NATS blip resumes from the last-seen point instead of re-scanning
the entire keyspace.

**Revision 0 is not a resume point.** A seed scan that finds no `blackhole.*` entries yields
revision 0, and slipstream treats a cursor as resumable only when `rev > 0` — at 0 it falls back to
exactly the `watch_prefix`/`DeliverPolicy::New` this design exists to avoid. So an empty deny-set is
deliberately treated as _unseeded_ (`is_resumable`), and the next connect rescans rather than
marking itself seeded and never looking again. Without that, a gateway that booted against an empty
bucket would attach with `New` for the life of the process and silently never pick up the first
deny written while it was starting.

### Why BYO token validity is never checked

Checking a BYO token requires a round-trip to the provider. The provider does that check anyway and
returns 401 if the token is invalid — the client sees the same rejection it would get going direct,
just routed through the gateway. Adding a gateway-side preflight check would double the latency for
every BYO request on the error path with no security benefit at the gateway layer.

### Why AWS SigV4 (Bedrock's IAM credential chain) is not supported — and what is

`AuthScheme` has four variants — `Bearer`, `XApiKey`, `ApiKey` (Azure OpenAI's bare-key `api-key`
header), and `CustomHeader` (a `Bearer`-prefixed value in a differently-named header — Cloudflare AI
Gateway's `cf-aig-authorization` shape; added for the header format's sake but not yet wired to any
built-in or config-added provider, since Cloudflare's own base URL is templated per account+gateway
id, a routing shape this gateway's one-fixed-authority-per-provider-name model doesn't express) —
because every supported provider authenticates with a **static credential string** that the gateway
can swap verbatim into a header. Bedrock's default AWS credential chain (access keys, `AWS_PROFILE`,
the ECS task role, a web identity token) doesn't work that way: each request is signed with
**SigV4**, a signature computed over the method, path, headers, timestamp, and a hash of the body,
using credentials the _signer_ holds. There is no static string to swap in — the signature is
derived fresh, per request, from the exact bytes being sent.

That's structurally incompatible with a byte-relay-plus-key-swap gateway. Supporting it for real
would mean the gateway holds AWS credentials itself and **re-signs every relayed request** — a
SigV4 implementation covering canonical request construction, credential-scope derivation, and
clock-skew handling, running per-request server-side. That's a materially different feature (an AWS
signing proxy), not a config knob or a small patch to `AuthScheme`, and it doesn't fit this gateway's
"provider is a data row" model, where adding a vendor is a struct literal, not a signing engine. We
deliberately do not bolt on a partial implementation (e.g. accepting only unsigned requests, or
signing with a fixed clock skew) — a SigV4 gateway that's subtly wrong fails silently at the provider
with a cryptic signature-mismatch 403, which is worse than not supporting the mode at all.

**The built-in `bedrock` row is Bedrock's Anthropic Messages API, keyed with an Amazon Bedrock API
key.** AWS now serves Claude on the same `/anthropic/v1/messages` wire Anthropic does, at
`https://bedrock-runtime.{region}.amazonaws.com/anthropic/v1/messages`, authenticated with
`x-api-key: $AWS_BEARER_TOKEN_BEDROCK` (see the Messages API and API-keys docs). That is exactly a
data row: static host (default `us-east-1`, overridable), Anthropic dialect, `XApiKey` scheme, pool
key from `AI_POOL_KEY_BEDROCK` (an `AWS_BEARER_TOKEN_BEDROCK` value; the gateway does not read
that variable itself). The catalog puts it second on the
Claude rows whose Bedrock inference-profile ids were live-verified (`claude-haiku-4-5`,
`claude-haiku-5-5`, `claude-opus-4-8`), so a 5xx from `api.anthropic.com` on those models fails over to a genuinely
independent supply. Other Claude rows stay Anthropic → OpenRouter until those ids are checked.
The client still sends `anthropic-version: 2023-06-01`; that header is required on Bedrock's
Messages path the same way it is on Anthropic's.

**What this row is not.** It is not Converse, Converse-Stream, or InvokeModel — those use AWS's own
body shape and `application/vnd.amazon.eventstream` framing, which this gateway's usage extractor
and every agent-core dialect decoder assume never arrives. It is not SigV4. It is not the
OpenAI-compat surface at `/openai/v1/chat/completions`, which wants `Authorization: Bearer` and the
OpenAI wire: one `ProviderSpec` has one auth scheme and one `wire`, so that path is a config-added
alias (`provider_authorities.bedrock-openai` + Bearer + OpenAI dialect) rather than a second
built-in. See `config.example.toml`.

### Why OpenAI Codex traffic only ever goes over HTTP+SSE, never WebSocket

pi's own Codex client (`openai-codex-responses.ts`) defaults `transport` to `"auto"`, which _prefers_ a
persistent WebSocket connection and only falls back to HTTP+SSE on a connection-limit error or a
transport failure — pi treats WebSocket as its primary, tested path, not a fallback. Beyond's agent-core
client now does the same (`agent-core/src/codex_websocket.rs`, on by default via
`GatewayClient::with_codex_websocket`), but through this gateway the attempt ends at the gateway: a
managed `Upgrade` request is a 400, and the client falls back to HTTP+SSE (`send_with_retry`).

Relaying it was evaluated and deliberately deferred, not overlooked. Two independent reasons, either
one sufficient on its own (the first was since paid on the client):

- **Client-side**: pi's WebSocket path is a substantial subsystem (~1000+ lines in
  `openai-codex-responses.ts` alone) — per-session connection caching and reuse, reconnect/continuation
  state across turns, a connection-limit-reached retry loop, its own header construction and binary/text
  frame parsing for the Responses event stream, and a proxy-aware `WebSocket` constructor shim. It would
  also be a new runtime dependency (a WebSocket client crate) agent-core doesn't currently have, and a
  materially different request/response lifecycle than the current one-shot-per-turn `send_with_retry`
  path (a long-lived, session-scoped connection instead of a fresh request per turn). Disproportionate
  next to the HTTP+SSE path already working and covered by tests.
- **Gateway-side**: Codex traffic that goes through this gateway at all uses `RouteOverride::Prefixed`
  (the `/openai-codex` `known_providers()` row) — still relayed through Pingora, not bypassed like
  Copilot's `RouteOverride::Direct`. This gateway has no WebSocket-upgrade proxying (a managed `Upgrade` request is a 400;
  see "Managed endpoint allowlist"); it is an HTTP request/response (and SSE-response) relay only. A client-side WebSocket transport for Codex could not be relayed through this
  gateway as-is — it would have to bypass the gateway entirely (a Copilot-style `Direct` route straight
  to `chatgpt.com`'s WebSocket endpoint), sidestepping this gateway's pooling, metering, and rate-limiting
  for that traffic, which is a real behavior change beyond just "add a transport option."

Net: HTTP+SSE is a real, working, tested path (pi's own fallback, not a hack), and relaying the
WebSocket path properly requires a gateway-side proxying capability that doesn't exist. Revisit if Codex's HTTP+SSE path is ever observed to hit the
connection-limit ceiling pi's WebSocket path exists to avoid.

### Status-based failover, and where it stops

A provider that answers badly — a `500`, or Anthropic's `529 overloaded` — is the common outage, and
`upstream_response_filter` handles it: it runs strictly before anything is written downstream (both
`h1_response_filter` and `h2_response_filter` call it ahead of `write_response_tasks`), so returning
a retryable error there re-enters pingora's retry loop and `upstream_peer` picks the next candidate.

Erroring at that hook rather than in `response_filter` keeps the per-attempt state clean for free:
`response_filter` never runs for the abandoned attempt, so nothing increments `active_streams`,
observes TTFT, or sets `upstream_status`, and `response_body_filter` never feeds the tail, head, or
response model scanner. The next attempt starts from the slate the first one did.

Two deliberate non-cases, plus one same-provider retry:

- **A `429` is not a vendor failover.** It is a healthy provider throttling _that credential_ — the
  same judgement the circuit breaker makes. Re-asking a different vendor converts a self-healing
  throttle into spend somewhere else. If another unused pool key remains for this provider and the
  body is replayable (`is_body_done && !retry_buffer_truncated`), `upstream_response_filter` returns
  a retryable error and the next attempt stays on the same provider with the next key. Works for
  `/{provider}` and `/auto`. BYO does not walk. The last 429 is relayed, with `Retry-After` if the
  upstream sent one. Counted on `ai_key_walks_total`, never on `ai_candidate_failovers_total`.
- **A managed `401` walks keys first, like a `429`.** It is that pool key revoked, never the
  caller's fault, and the provider refused it before processing anything, so resending the body
  under the next key is safe. It walks the next key on the same provider (never
  a vendor switch at this step) on `/{provider}` and `/auto` alike, counted on
  `ai_key_walks_total`. The key is also cooled off for `KEY_COOLDOWN` (60s,
  `Provider::mark_key_bad`, counted on `ai_key_auth_failures_total`): a new request, or a walk
  entering the provider, starts on its first key not cooling off (`Provider::first_key`), or key 0
  when all are. So rotating by appending the new key and revoking the old one costs one extra round
  trip per pod per minute, not one per request. On the last key, a provider route relays the 401,
  and a catalog walk goes on to the rule below.
- **A managed `403` neither walks nor cools a key.** A 403 is usually about the request: a
  moderation block, a model the key's project may not use, Anthropic's `permission_error`. Walking
  and cooling on it let one tenant move the whole pool off a healthy key for a minute, and resent
  each such request once per key (D84). A provider route relays it; a catalog walk treats it as a
  candidate refusal (below). Only a relayed 403 whose body names the key itself (OpenAI's
  `invalid_api_key` code, Anthropic's `authentication_error` type) cools that key, from the body in
  `logging`; the walk decides on the response head, so that request does not walk.
- **A `5xx` does not walk keys.** Vendor walk already owns that on `/auto`. Keys stay with their
  provider.
- **A managed walk's `401` on its last key, `402` or `403` is a candidate failure.** It is that
  candidate refusing (a revoked or unfunded key, a 403 its vendor may not share), and the next
  candidate holds a different key at a different vendor, so the walk fails over exactly as on a `5xx` (replayable
  body, or the `FullBody` re-run). The walk moves on in-gateway, so one revoked key cannot
  black-hole a row. It is **not** a breaker failure: the provider
  answered, so its permit resolves as a success. When every candidate fails this way, the last
  candidate's own status is relayed.
- **A key that is out of credit is cooled, and the walk leaves its provider out (D180).** A
  provider can say "unfunded" under a status the head cannot tell from the request's fault or a
  rate limit: Anthropic's credit-balance `400`, OpenAI's `insufficient_quota` `429`. The walk decides
  on the response head, which reaches the client before the first body byte is read, so that
  request is relayed (its message rewritten, above). `Redact` reads the body
  (`remedy::Neutralized::unfunded`, from the status, `code`, `type` or a provider's whole sentence,
  never a phrase a tenant could get echoed: D200), and `logging` cools that key as a `401` is cooled
  (`ai_key_auth_failures_total`). A catalog walk then leaves out every candidate whose provider has
  all its keys cooling (`Provider::cooling`) while another candidate can take the request, so the
  next request goes to the row's next candidate for `KEY_COOLDOWN` instead of failing on the same
  account; when nothing else can, the cooled provider is tried and its answer relayed. The same
  holds for a provider whose keys all drew a `401`. A provider with several keys that are all out
  of credit is cooled one key per relayed answer (a key walk abandons the earlier keys' bodies
  unread).
- **A `402` the walk fails over on cools its key at the head, except on OpenRouter (D258).** A
  failover abandons the response at its head (pingora's in-place retry and a `FullBody` re-run
  alike), so `Redact` never reads that body and the rule above never ran: every later request paid
  a round trip to the unfunded provider before failing over. Pingora's hooks give no way to read the
  abandoned body, so the status decides: a `402` is out of credit by its status alone on every
  provider but OpenRouter (`remedy::unfunded_402`), and the walk cools that key as `logging` would
  (same metric, same warn line) before moving on. OpenRouter's `402` may be one request larger than
  the balance ("This request requires more credits"), which must not cool a shared key (D180, D200),
  so one OpenRouter `402` the walk fails over on cools nothing by itself; one it relays (OpenRouter
  last in the row, as it is unless the row leads with it or `x-beyond-order` puts it first) is read
  and cooled as above. An abandoned `FullBody` attempt never cools from its body in `logging`, so a body that
  raced the parent's drop is not counted twice. No work on any other status.
- **A run of unread OpenRouter `402`s cools the key (D261).** Each OpenRouter `402` the walk fails
  over on (either abandoning path) is a strike against that pool key
  (`Provider::strike_unread_402`, a relaxed `AtomicU32` beside the key's cooldown); the
  `OPENROUTER_402_STRIKES`th (3) in a row cools it through the same path as D258 (same metric
  reason `unfunded`, same warn line). Any 2xx from the key resets its count
  (`Provider::key_served`: one relaxed load on the 2xx path, and a store only when the count is
  non-zero), and any cooling spends it. A key already cooling does not count the `402`s of requests
  sent before it cooled, so a burst cools it once. A too-costly `402` is that request's, so a funded
  account's next ordinary request resets the count; a near-empty account sent only large requests
  may cool for `KEY_COOLDOWN`, which is the accepted cost. A relayed OpenRouter `402` is read
  instead: out of credit cools (and so resets), too costly neither counts nor resets. Checking the
  balance out of band was rejected: `GET /api/v1/key` reports only a per-key limit (null for a key
  drawing on account credit) and `GET /api/v1/credits` needs a management key. Per replica, in
  memory, nothing stored.
- **When every candidate 5xxes, the client gets the last provider's own status**, not a synthetic
  error. Better diagnostics than an exhausted retry loop produces.

**Bodies pingora cannot replay.** Pingora's retry replays its request buffer, which is
`BODY_BUF_LIMIT` = 64 KiB, a private constant with no knob (checked against pingora 0.9.1,
2026-11-30, and main, 2026-09-30; upstream PR cloudflare/pingora#816 would lift it). Past it pingora sends no body on a
retry and never calls `request_body_filter`, so its own retry would hand the next upstream headers
for a body it never writes.

**On a managed catalog walk this no longer limits failover.** Every body past the buffer is read in
full before the walk (see the peek above) and run as a `FullBody` subrequest. Inside it the body is
still unreplayable to pingora, so where an ordinary walk would retry (a 5xx with another candidate
left, a 429 with another pool key) the subrequest records the decision in its context (`RelayRetry`)
and relays its response. The parent's pipe sees the decision before the response header reaches the
client, abandons that attempt, and runs a new subrequest that skips the failed candidate or resumes
the key walk. Same rules as above: one attempt per subrequest, the last candidate's own status when
every one fails, `ai_candidate_failovers_total` / `ai_key_walks_total` as usual. The breaker sees
each failed attempt, since each is a real request. The cost is holding the body in
memory (the model splice already buffered it) and connecting only after it has fully arrived.

**Where it still stops: `/{provider}/…` and BYO.** Those are not catalog walks, so a body past the
buffer takes pingora's path. A 429 there is relayed rather than key-walked, counted on
`ai_failover_unreplayable_total`. That also counts a small body whose 5xx or 429 arrived while it was
still uploading: the gate is `is_body_done() && !retry_buffer_truncated()`, and truncation only
reports on what has been buffered so far, so retrying before the upload finished would make the
same request fail over or not depending on how fast the upstream rejected it. On a path that decides
which vendor gets billed, a deterministic rule is worth more than the extra retries.

**The client's own retry is a second line only through the breaker.** The stock OpenAI and
Anthropic SDKs retry 5xx and 529. A retry is a fresh request with the same computed walk, so it
starts from the same preferred host; it lands on a fallback once that host's breaker is open (or the
walk fails over in-gateway, as above). Nothing a relayed failure leaves behind demotes the host.

**Pingora 0.9's default refuses to retry a non-idempotent method** — every LLM call is a `POST` —
which silently disabled both walks above. `error_while_proxy` is overridden to keep 0.8's policy:
our walks are marked retryable only after `body_replayable` has proven the body can be resent, and a
reused-connection failure retries only when the replay buffer holds the whole body — and the body
was not yet delivered.

**A delivered body is never sent twice.** A failure with no response — a read timeout, a reset, a
reused connection closed — after the upstream had the whole request means the provider may already
be generating, and billing, the answer. Resending it, to the same candidate or the next, duplicates
that spend (a 200 KiB body with a silent upstream used to reach each of two candidates twice, with
waits up to 2 × `read_timeout_secs`). So a lost connection (`retry::decide`) resends — pingora's reused-connection
retry, or a `FullBody` reset retry — only when `body_delivered` is false: the connection never came
up, the client's body was not read to its end, or writing it upstream failed (a reset mid-upload
surfaces as a write error). Otherwise the walk ends, and `fail_to_proxy` answers with the gateway's
JSON error and request id: 504 (`upstream timed out after receiving the request`) for a read
timeout, 502 (`upstream failed after receiving the request`) for anything else, with `connection:
close` since pingora drops the client connection after a proxy error. Small and large bodies follow
the one rule, and a small body is read straight through to the upstream (nothing reads it ahead of
connecting), so "the client's body was read" tracks what went out. A timeout is never resent: it is
a liveness verdict on a peer that may have the request.

**A client that stalls mid-upload times out its own request.** A client that stops sending its
body with the connection still open leaves a provider waiting for bytes that never come, until the
upstream read timeout fires. That is the client's stall, not a provider failure, so it must not
fail over (the next candidate would wait on the same missing bytes), charge a breaker, or bill an
estimate. Pingora's upstream half waits on the response and the next body chunk at once and
re-arms the read timeout on each chunk, and a body write blocked on an upstream that stopped
reading is a `WriteTimedout` instead, so a `ReadTimedout` while the client still owes body bytes
(`client_stalled_upload`: some fed, `is_body_done` false) means nothing moved either way for
`read_timeout_secs` with the provider waiting on the client. `error_while_proxy` retags it as a
downstream error (D260): the walk ends with no failover, `logging` gives the breaker permit back,
`body_delivered` is false so nothing is billed (`outcome: client_cancelled`), and `fail_to_proxy`
answers 408 (`request body timed out`), the same answer as pingora's own HTTP/1.1 body read
timeout (60s, which wins over the default 600s `read_timeout_secs` on HTTP/1.1). Pingora's HTTP/2
server has no body read timeout, so for an h2c client streaming its body through, the upstream read
timeout is the only clock. An HTTP/2 upstream connection is still marked for shutdown on that
timeout (pingora does so before the hook runs).

**A client that stalls while the gateway reads its body up front times out on its own clock.** A
body `peek_body_model` reads whole before connecting (a headerless catalog walk, a large or chunked
body, a Responses walk) has no provider waiting on it, so nothing upstream can time it out: the
stalled client held its tenant slot (taken before the read) with no bound at all over HTTP/2, since
pingora's HTTP/2 server sets no body read timeout. Each read is bounded by
`client_read_timeout_secs` (60s, pingora's own HTTP/1.1 default): `request_filter` sets it as the
session's read timeout, which pingora enforces on HTTP/1.1, and `peek_body_model` wraps each read
itself where the session has none (HTTP/2), one timer per read and none on HTTP/1.1. Every error of
that read is tagged downstream, so the answer is the 408 above (`request body timed out`) and a
client that went away gets nothing; an untagged HTTP/1.1 timeout used to be answered 504 `upstream
timed out`, blaming a provider no byte had reached (D265). No provider is contacted, no breaker
hears of it, nothing is billed, and the slot comes back as the request ends.

**Every request ends: `request_max_secs`.** Every other bound is per read or per write: a stream
that keeps moving (an SSE keepalive comment is a byte), or a silent one an HTTP/2 PING keeps alive
(a `-pro` row has no silence bound at all, D252), lived for as long as the client did not hang up,
and held its tenant slot, the in-flight gauge and any body budget for that long; over weeks a tenant
could be capped by its own zombie requests (D264). `request_max_secs` (4h) caps a request's whole
life: the largest `max_output_tokens` in the catalog (384,000) at ~27 tokens/s, slower than any
production decode, so no legitimate generation reaches it. It costs no timer of its own
(`deadline.rs`). The deadline is fixed in `request_filter` (`RequestCtx::deadline`; a `FullBody`
attempt carries its parent's) and enforced in three places:

- **Where the read timeout is armed.** `upstream_peer` caps each attempt's upstream read timeout at
  the time left, when that is the shorter bound (`read_capped`). Pingora re-arms it on every read
  and every read starts after the attempt did, so a capped timeout can only fire at or past the
  deadline; `error_while_proxy` turns it into the deadline's error. That ends a silent request:
  before its head, a JSON 504 (`request exceeded the gateway's maximum duration`); after, a cut
  stream. An attempt with no time left (a walk that reached its next candidate after the deadline)
  ends there, before a connection the provider would bill.
- **Per chunk, both ways.** `response_body_filter` and `request_body_filter` compare against a
  coarse clock a ticker thread advances once a second: one relaxed atomic load per chunk, no
  syscall. That ends a moving stream within a second of its deadline, the way any mid-stream
  failure ends (the client sees an error, never a clean end), and an upload still trickling in.
- **The up-front read.** `peek_body_model` checks the deadline per chunk too, so a body that
  trickles in just under `client_read_timeout_secs` per byte is still a 408 at the deadline.

The deadline is a policy limit, never a provider outcome: `is_upstream_failure` is false for it (no
breaker failure, the permit given back), `error_while_proxy` neither resends nor fails over, and no
key is cooled. Billing follows the existing rules for a request the gateway gave up on: a 2xx stream
or body cut is `cut_short`, billed an estimate (see "Streams cut short"), and a wait before the head
after the provider had the whole request is billed the prompt, as D130's read timeout is
(`gave_up_waiting`). Counted on `ai_rejections_total{reason="request_deadline"}`. `0` disables it.

**A pooled connection reset with the request unread is not delivered.** A **reused** HTTP/1.1
connection reset before any response byte means the provider's kernel answered with RST because the
socket was closed with our request unread in it: the idle-close race on a pooled connection, which
reached no server. `reset_before_reading` resends it on a fresh connection to the same candidate,
like pingora's own reused-connection retry (D80). A clean end-of-file after the body is not
resent: a server that read the request and hung up looks the same as one that closed first. That
is the remaining stale keep-alive cost; pingora's pool watches idle connections for a close, which
keeps it rare, and a client SDK's own retry covers it; a duplicated generation is not recoverable.
The rule trusts the RST: a kernel resets on `close()` only when unread data is left in the socket,
or on an abortive close (`SO_LINGER` 0). A server that read the request and then gave up would have
to abort that way before any response byte to be resent wrongly, and the edges in front of the
managed providers do not: Anthropic, OpenAI, OpenRouter, xAI and Together all sit behind Cloudflare,
which answers a request it forwarded and lost with a 52x status (an origin reset is its 520), and all
of them, Bedrock too, negotiate `h2` (checked 2026-10-01), where this HTTP/1.1 rule never applies
and only an RFC 9113 refusal is resent. Narrower signals were weighed and rejected: "reset before the
request was fully written" loses D80 itself (a small request is fully written into the socket buffer
before the RST arrives), and the peer's TCP ACKs cannot tell the idle-close race (the kernel ACKs a
request the application then closes on unread) from a request that was read. Each resend takes another
connection, and is resent again only if that one fails the same way, within pingora's retry limit.

**Upstream H2 is multiplexed.** A provider that negotiates `h2` carries up to 100 concurrent
streams on one connection (`UPSTREAM_H2_MAX_STREAMS`, lowered by the provider's
`SETTINGS_MAX_CONCURRENT_STREAMS`), and a full connection makes the next request open another.
Pingora's default is one stream per connection, which opened a TLS connection per concurrent
request (D160). Requests that arrive together, before the open connection is back in pingora's pool
as one with room, can each still open their own (a burst of 32 opened 0-10, measured). A connection
that dies takes every stream on it: a refused one is resent (below), the rest fail like any
delivered request whose connection died.

**A stream the provider refused is not delivered.** An upstream HTTP/2 stream refused with
`RST_STREAM(REFUSED_STREAM)` (RFC 9113 §8.7), or left above a GOAWAY's `last_stream_id` (§6.8), is
the provider's guarantee that it processed none of the request, so `error_while_proxy` resends it
however much of the body went out: on a fresh connection to the same candidate (a walk keeps its
breaker permit; a large body gets its `FullBody` reset retry), logged as `upstream refused the
stream unprocessed`. `upstream_refused_stream` reads the `h2` error under pingora's: a remote
GOAWAY error is only ever given to a stream above `last_stream_id` (one at or below it that dies
later fails with an I/O error, which stays under the rule above). Without it, a provider's routine
connection recycling surfaced as client 502s whenever a request was in flight at the GOAWAY (D72).
What stays a 502 is the narrower race the `h2` client allows: a stream opened on a connection
whose GOAWAY has already arrived, which the server ignores and which then fails as a broken pipe,
indistinguishable from a processed stream whose connection died.

**A refused stream is resent once per candidate.** Refused again on the same candidate, the
provider is failing to take work (sitting at its concurrent-stream limit, a drain that never ends),
which is a provider failure: a walk fails over to the next candidate (whose breaker records the
failure as it moves on), and with nowhere to go the request ends and `logging` records the failure
against the breaker. A large body's `FullBody` reset retry already allowed one per candidate; its
abandoned attempt now gives its breaker permit back (`release`) instead of recording a failure, the
same as a small body keeping its permit for the resend. The client gets a JSON 502 that says what
happened, `the provider refused the stream; it was not processed`, so it knows its own retry is
safe. Before (D91) every refusal was resent at once, up to pingora's retry limit (16 sends), the
breaker never heard of it, and the client read `upstream failed after receiving the request`.

**A drained connection's refusals do not spend that resend.** One GOAWAY refuses every multiplexed
stream above its `last_stream_id` at once, and their resends race onto other connections, which can
be drained in turn. A GOAWAY refusal on a connection the request found already open (pingora's
`client_reused`) is that routine drain, not the provider refusing work, so it is resent without
counting against the one per candidate; it retires the connection, so each resend lands on another,
and pingora's retry limit bounds them. A GOAWAY on a connection the request opened itself refused
that connection's first stream, and every `RST_STREAM(REFUSED_STREAM)`, still get the one resend.
Before (D248) a request two drains refused in turn got a 502 that no connection had processed (3
of 16 concurrent requests in CI). A resend can also meet the GOAWAY while its body is still going
out: pingora's body write then fails as `H2Error` "cannot reserve capacity" (the stream closed with
bytes unsent, no `h2` reason attached), not as a `WriteError`. `h2_body_unsent` reads that as a
write failure, so `body_delivered` is false (END_STREAM never went out) and the request is retried
as any undelivered failure on a reused connection is; before, it was a 502 `upstream failed after
receiving the request`.

**An undelivered body fails over, whatever its size.** When the failure came before the upstream
had the whole request (a reset mid-upload, a failed write), a catalog walk moves to the next
candidate: a small body replays from pingora's buffer, a large one is re-run by its `FullBody`
parent. A reused connection that fails that early is tried once more on the same candidate first
(its breaker permit kept: the connection failed, not the provider). Before this the two paths
disagreed: a small body made one attempt and got an empty 502, a large one re-sent its body to
each candidate twice and ended on a misleading 503 "no provider key available". A `FullBody` retry
is recorded only when another candidate remains, so the walk ends on an accurate error; a 429 key
walk on a large body resumes on its candidate first (`FullBody::resume` moves it to the front of
the re-run's walk), so a re-ranked row cannot turn it into a vendor switch, while the other
candidates stay behind it, so the 5xx (or last key's auth failure) that ends the key walk still
fails over exactly as a small body does (D81: pinning the walk to that one candidate relayed the
5xx); a re-run with no key walk on a candidate starts past its cooling keys
(`Provider::first_key`), as any request does (D83: re-runs always started on key 0, so every large
body paid a revoked key's 401 and a second upload); and the last attempt the parent allows records
no retry, so its answer is relayed rather than lost.

### Why the gateway prices the row

The gateway computes and logs each row's price, and beyond only collects the rows, batches them
and sends them to Stripe. There were three reasons to move pricing out of a downstream consumer:

- **Only the gateway sees every fact.** Fast mode, data residency, the long-context tier, 1-hour
  writes, per-kind tool calls, the serving candidate and the vendor's reported cost are all
  request-time facts. A downstream pricer can only reprice what the row carried, and each
  dimension it missed was a silent underbill (the 1-hour write at the 5-minute rate, fast mode at
  standard, OpenRouter's fee ignored).
- **One implementation, held to its sources.** `providers::pricing` is the reference pricer.
  Every rate in `providers::rates` carries its primary source and check date in
  `verify/catalog_truth.toml`, and the golden vectors pin the arithmetic. A second pricer in
  another repo would drift from all three.
- **Refusing is safer at the source.** A dimension the tables cannot price (a tool fee the vendor
  does not publish, fast mode where it is not sold) becomes `price_status=unpriced` on the row,
  counted and alertable, instead of a zero that bills silently downstream.

`GET /v1/models` still publishes the list price (`providers::catalog::ListPrice`): the primary
vendor's standard card, which `list_card_standard_is_the_list_price` holds to the rate table. It
is what a request costs when the primary serves it. Under pass-through, a request a failover host
serves is invoiced at that host's rates instead. A public card that omits a cache rate is stored
as the input rate (no discount, no write premium), never zero.

Vendor pricing still changes, is sometimes corrected on invoices, and sometimes depends on a
contract. That is why the row keeps its facts and its `rate_version` (see "The price
(authoritative)"): a later table reprices history exactly, and the live reconciliation suite
compares the logged cost against what each vendor actually billed.

### Why routing uses the first path segment, not a header

Path-based routing makes the target provider explicit in every request URL — visible in logs,
traces, and curl output without inspecting headers. It also survives transparent proxies and load
balancers that strip custom headers. A `/{provider}/` prefix was preferred over a separate header
because SDKs already let callers set the base URL; swapping in the gateway's URL with a provider
prefix requires no SDK modification.

The managed `/v1` catalog walk is the other half of that: a stock SDK that can only set a host and
put `model` in the JSON body does not have to learn `x-beyond-model` or `/auto`. `/{provider}/…`
remains the escape hatch when the catalog walk should not apply: a fixed provider, its own path and
wire, no translation. On a managed key the model must still be a catalog one (D267); a BYO key may
send any.

### Why the response cache is a tap, and why the key is the client body

Buffering the miss to fill a cache would add latency to the path the cache is supposed to make
faster next time — and would break the gateway's unbuffered-relay contract on every first request.
A tap copies as the bytes pass; a truncated or aborted response is simply not stored. Redis,
embeddings, and semantic match are a different product: this is "the same bytes in, the same 2xx
out" for a managed catalog walk whose body we already had to peek.

The key cannot be the pool key or the candidate. Those change across a 429 walk and a vendor
failover, but the client sent one body. Hashing the pre-rewrite body (and the method, inbound path,
catalog row, Anthropic version and beta headers, and the tenant) keeps "identical request" meaning
what the caller sent, not which credential happened
to serve.

---

## Trust Boundaries

**What the gateway verifies (rejects if invalid):**

- The public dev signing key is no trust anchor in a release build. `examples/mint_dev_key.rs`
  derives its keypair from the public seed `[7u8; 32]`, so anyone can mint any tenant under it. A
  release build (`cfg(not(debug_assertions))`) refuses to boot with that public key in
  `signing_keys` or `AI_SIGNING_KEY_*`, and ignores it (with a warning) in a KV `signing_key.{kid}`
  entry. Debug builds, which every test and `cargo run` use, keep it.
- A v3 key is refused as expired when the clock cannot be read. `unix_now` returns `None` for a
  pre-epoch wall clock (it used to read 0, which passes every `exp`), and `verify_with` treats
  `None` as past any `exp`, `u64::MAX` included. v1 and v2 never read the clock.
- Credentials in `nats_url` (`nats://user:pass@host`) are not printed: `doctor` and any message it
  builds from the URL pass it through `config::redact_userinfo`, which replaces userinfo with `***`.
  Put credentials in `nats_creds` / `nats_creds_file` where you can; `AiConfig`'s derived `Debug`
  still shows the raw `nats_url`, so the config is never logged whole.
- The NATS channel is encrypted or local: `nats_url` that is plaintext (`nats://`, or no scheme) to
  a non-loopback host is a boot failure, because that channel delivers signing keys and deny
  entries and async-nats upgrades to TLS only when the server requires it. `tls://` is accepted
  anywhere.

- Virtual key signature (Ed25519 `verify_strict`, stateless — no DB lookup) under a public key from
  config or from KV (`signing_key.{kid}`); a `kid` in the deny-set (`blackhole.kid.{kid}`) is
  distrusted whichever source holds it. Whoever can write `signing_key.*` or `blackhole.kid.*` to the
  KV bucket can add or cut off signing keys, and so mint for any tenant: the bucket's write
  permission is as sensitive as the signing key itself.
- Virtual key format (`bai_v1` 16-byte payload, `bai_v2` 24-byte payload with `key_id`, `bai_v3` 32-byte
  payload with `key_id` and `exp`) and, for v3, that it has not expired (30 s leeway, admission only)
- Tenant / key not in deny-set (managed traffic only; O(1) `IdMap` lookup; tenant deny kills every key)
- Tenant / key remaining-ok on the allowance-set (managed only; fail-closed with a 503 until the set has been read; 402 before `upstream_peer` when exhausted)
- Pool key configured for the requested provider (managed traffic only — else 503). On a catalog
  walk this is per candidate: none keyed → 503, not a request-wide missing openai key.
- Catalog model on managed `/v1` and `/auto` (unknown or missing → 404 naming the miss). Candidate
  spellings are aliases. Chat Completions ↔ Messages ↔ Responses is translated when the inbound
  path names a different one of those three; any other inbound-path vs row mismatch is a 400.
  `/{provider}/…` never translates. A managed `GET /v1/models` lists the keyed catalog; a BYO one
  relays to its provider.
- Catalog model on a managed `/{provider}/…` billable call (D267): the body's root `model` must
  resolve the way `price_model` resolves a requested model (a catalog name or a candidate's
  provider spelling, with or without a dated snapshot suffix), so no managed row is unpriced.
  Unknown or missing → the same 404, before the provider has the body; two root `model` keys → 400.
  The free token counts are not checked. BYO keys are not checked.
- Priced features only on a managed billable call, catalog walk or `/{provider}` (D268): a tool,
  plugin or tier a provider bills outside the usage a row can meter (a container, the image
  generation tool, an OpenRouter plugin or `:online` model, Anthropic Priority Tier; the list is in
  "The `ai.usage` row") → 400 before the provider has the body. BYO keys are not checked. The tool
  list is an allowlist (`unpriced::allowed_tool`). A family matches its exact name, or its name and a
  `_` suffix (`web_search_20250305`, `web_search_preview`, `computer_use_preview`,
  `text_editor_20250728`); `bashful_x` is not `bash`. Client-run families: `function`, `custom`,
  `namespace`, `apply_patch`, `local_shell`, `bash`, `text_editor`, `computer`, `memory`. Metered
  server families (the usage meter counts them): `web_search`, `web_fetch`, `mcp`, `tool_search`,
  `x_search`; the last three take no suffix. `file_search` is not listed: it is refused by name
  (D300). Anthropic's hosted
  `tool_search_tool_*` is refused: the gateway neither meters it nor carries its result blocks. A
  tool with no `type` (Anthropic's `{name, input_schema}` client tool) passes; a non-string `type`,
  or any other type, is refused with a 400 (`UNLISTED_TOOL`), so a new billed tool fails closed until
  it is listed. Every copy of a duplicated root key is read (the provider's parser may keep any
  one), a tool type that does not decode is refused like an unknown one, and a `service_tier` that
  is not a string asks for no tier. Breaking change (PR 0): an unlisted type that was passed before is now refused, for
  example other `openrouter:*` types and dated `tool_search_tool_*`.
- Request body size ≤ `MAX_REQUEST_BODY` (declared `Content-Length` + streaming running total)
- One root `model` key on a catalog walk. The walk routes on one and rewrites one, while most JSON
  parsers take the _last_, so `{"model":"cheap",…,"model":"gpt-5.5-pro"}` would route as the cheap
  row and be served as gpt-5.5-pro. `peek::scan_buffered` counts root `model` keys on the client body, before
  any translation, and decodes a key spelled with escapes (`"mod\u0065l"`), since the provider
  would. A second one is refused (`ai_rejections_total{reason="duplicate_model"}`). Where the
  whole body is in hand before connecting (a headerless walk, which reads it to choose the row,
  and a header-won Responses or large-body walk), the refusal is the gateway's JSON 400
  (`invalid_request_error`, with `x-beyond-request-id`) and the upstream gets nothing. A body that
  streams through (a header-won small body on Chat Completions or Messages) is checked in
  `request_body_filter` once it is all in: the request aborts before a body byte goes upstream,
  but its headers have already left, so the 400 is pingora's bare status.
- Per-credential request rate within ceiling; aggregate BYO rate within ceiling
- Every id sent back on a managed Responses relay to a store (`previous_response_id`,
  `conversation`, each `input` item's `id`) reaches the provider only if the gateway issued it to
  the same tenant: otherwise a reference is a 400 before any upstream and a full item's id is cut
  (see [Tenant-bound Responses ids](#tenant-bound-responses-ids-signed_idrs))

**What passes through unchecked:**

- Request body content and schema — no validation at the gateway layer
- Model name on BYO `/{provider}/…` — not read (BYO writes no billing row) and never validated.
  That path, with the caller's own key, is the escape hatch for an id the catalog does not carry. A
  managed key's model is checked (above).
- **The request body's `model` on a catalog walk when `x-beyond-model` is set.** It is an input the
  gateway _overwrites_ with the serving candidate's id, so it determines nothing — the header does.
  A body that names a different model is counted on `ai_model_header_body_mismatch_total` (a client
  bug worth finding) and otherwise ignored; `requested_model` in `ai.usage` reports the catalog
  name, which is what was actually asked for. Header still wins.
- **Which pool key a model-routed request draws on.** The header or body selects the catalog row,
  and there is no per-tenant entitlement check on rows — any managed tenant can route to any row. Not
  price-gameable (the row is priced pass-through, on the serving host's card for the row it routed
  on), but worth knowing before rows are
  added whose pool keys differ in cost or contract.
- Provider response content — relayed byte-for-byte on a same-endpoint walk (a managed error:
  verbatim except provider-account remedies, below); Chat Completions ↔
  Messages ↔ Responses is translated so the client sees the inbound dialect. Usage taps stay on
  the upstream body.
- BYO token validity — forwarded as-is; the provider rejects it if invalid

**Which client headers ride on the pool key.** A managed request is sent with Beyond's credentials,
so it forwards only the client headers the gateway can vouch for, and drops the rest before adding
its own (pool key, `Host`, `accept-encoding`, OpenRouter attribution, a translated walk's
`anthropic-version` and `anthropic-beta`):

| Forwarded           | Why                                                                                        |
| ------------------- | ------------------------------------------------------------------------------------------ |
| `content-type`      | the body's media type                                                                      |
| `content-length`    | framing (re-framed by the gateway when it rewrites the body)                               |
| `transfer-encoding` | framing                                                                                    |
| `expect`            | a client waiting on `100 Continue` is answered by the provider, not by its own timeout     |
| `accept`            | SSE vs JSON negotiation                                                                    |
| `user-agent`        | provider-side diagnostics                                                                  |
| `anthropic-version` | Anthropic's required API version                                                           |
| `anthropic-beta`    | only the tokens below; a header left with none is removed, and repeated header lines merge |

`anthropic-beta` is an allowlist of tokens that change how a request is parsed or streamed and
nothing about price or server-side execution: `claude-code-20250219`, `prompt-caching-2024-07-31`,
`interleaved-thinking-2025-05-14`, `fine-grained-tool-streaming-2025-05-14`,
`context-management-2025-06-27`, `token-efficient-tools-2025-02-19`, `output-128k-2025-02-19`, and
the gateway's own `thinking-binding-controls-2026-08-01`. One more, `fast-mode-2026-02-01`, is
kept only on a request to direct Anthropic, the one provider with fast mode: it doubles the
per-token price, and fast mode is a product Beyond sells and bills at the speed served (D266, see
**Fast mode** under model routing). Everything else is dropped: `context-1m-*` turns on premium
long-context pricing, `mcp-client-*`, `code-execution-*` and `files-api-*` reach servers, sandboxes
and storage on Beyond's account, and `oauth-*` means nothing beside a pool API key. The gateway's
own beta for a translated walk (block binding, or fast mode for a priority request) is merged in
after the filter, so it is never dropped. Adding a token is a one-line change to
`MANAGED_ANTHROPIC_BETAS` in `proxy/headers.rs`.

Dropped, among others: `openai-organization` and `openai-project` (they switch the org or project the
pool key bills to, and an SDK user with `OPENAI_ORG_ID` set got a 401), `cookie`,
`x-goog-user-project`, SDK telemetry (`x-stainless-*`). `proxy-authorization` is hop-by-hop and never
crosses the proxy for anyone. BYO requests forward the client's headers, credentials included,
less every `x-beyond-*` header (the gateway's own control headers, swept by prefix on every route,
managed or BYO) and the hop-by-hop ones.

**Where a credential may travel:**

- A managed key reaches no provider in any location. Every static-key header and `Authorization`
  are stripped (every repeat), and every `key` query param is removed from the forwarded path. When
  the credential locations disagree (`x-api-key: junk` beside `Bearer bai_v1…`, or an empty
  `x-api-key`), a managed value in **any** location makes the request managed. First-location-wins
  classified that as BYO, and BYO credential headers are forwarded, so the virtual key reached the
  provider. "Any location" means every spelling a provider would read: each line of a repeated
  header, each repeated `?key=`, a percent-encoded name (`k%65y`, which Google decodes as `key`) or
  value, and `Bearer` followed by any run of whitespace. A value managed only once decoded is
  verified as written, so it 401s rather than being forwarded.
- A pool key reaches no client. A provider, or a proxy in between, that echoes the credential it
  was sent would otherwise hand Beyond's key to a tenant. On a managed response, any header whose
  value carries the key this attempt sent is dropped, and an error body (status >= 400) has every
  occurrence overwritten with a same-length `[redacted]***` marker as it streams, before
  translation (so a translated error envelope, or OpenRouter quoting an upstream error in
  `metadata.raw`, is scrubbed too) and before capture and the cache. A 2xx body is an answer and is
  **not** scanned: a streamed answer would pay the scan on every chunk, and an echo of a credential
  belongs in an error. Real providers already mask all but the last 4 characters; this does not
  depend on it. A key holding `/` or `+` (Bedrock's base64 `ABSK…` keys) is also searched in the
  spellings a JSON encoder writes them in (`\/`, `+`, `+`; `route::key_finders`, built at
  boot), on every path, and a held JSON error is masked again after the remedy rewrite
  re-serializes it, or re-serialized and masked when it carries any other `\u` escape of the key,
  since a JSON client decodes each of those to the key (D203).
- Pingora's own error line prints `ProxyHttp::request_summary`, overridden to log the path without
  its query, so a `?key=` credential (managed, or a BYO Google key) never reaches the log.
- A BYO key reaches only the provider it belongs to: on bare `/v1` the forwarded credential picks the provider (`x-api-key` or an `sk-ant-…` key → Anthropic, any other `sk-…` → OpenAI), and keys for two providers on one request are a 400.
- `vpc_id` in the virtual key — decoded and emitted in billing facts, not used for access control

**Provider-side state shared through Beyond's pool keys.** Every managed tenant's request to a
provider goes out on the same pool key, so whatever that provider keeps per organization or project
is kept once for all of them:

1. **Prompt cache.** Providers cache prompt prefixes per organization. A response's exact
   cached-token count (`cached_tokens`, `cache_read_input_tokens`) tells the caller whether that
   exact prefix was sent recently by someone on Beyond. It only confirms a prefix the caller
   already knows or guesses, and reveals no content. Accepted and documented: a customer who needs
   isolation from other Beyond tenants uses its own key (BYO), whose cache is its own
   organization's.
2. **Responses stored state.** OpenAI stores responses by default, and resolves any stored
   response, conversation or item id for whoever holds the key. Tenant-bound by signed ids: every
   such id the gateway returns is signed for the tenant, and an id that does not verify for the
   caller is a 400 before any upstream (see [Tenant-bound Responses ids](#tenant-bound-responses-ids-signed_idrs)). Other organization resources (files,
   vector stores, stored prompts, batches) are out of reach: a managed key reaches only POST
   generation endpoints, so no tenant can create or list them, and a generation body that names
   one by id (the `file_search` tool, a content part's `file_id`, a `prompt` object) is a 400 before
   any upstream (`unpriced::inspect`, D300).

**What the catalog allowlists (managed `/v1` and `/auto` only):**

- The model name. A catalog miss is a 404. This is not a per-key grant list and not a parallel set
  beside the catalog — the catalog row _is_ the allowlist.

**Why these boundaries are where they are:**

- Body schema validation belongs to the provider — duplicate validation adds latency without a
  security benefit at the gateway layer
- A per-provider model allowlist coupled to release cadence is what the catalog already is, for the
  drop-in `/v1` and `/auto` paths. On a managed key `/{provider}/…` reads the same catalog, since
  a managed row must be priceable (D267); with a BYO key it stays unlisted, so a caller can still
  send an id the catalog does not carry
- BYO token validation requires a provider round-trip — the provider does it anyway

---

## Configuration

Every field is set in the TOML config file (`config.example.toml` is the reference; an unknown key
there is a boot failure). Scalar fields are also overridable by `AI_`-prefixed env vars (`AI_NATS_URL`,
…), pool, signing and id signing keys by `AI_POOL_KEY_<NAME>` / `AI_SIGNING_KEY_<KID>` /
`AI_ID_SIGNING_KEY_<KID>`; the provider map fields
(`provider_authorities.*`, `provider_dialects.*`, `provider_auth_schemes.*`) are file-only.
Secret-bearing fields (`pool_keys`, `id_signing_keys`, `nats_creds`) are held as `Secret<T>` — stray `Debug` or
`Serialize` output redacts to `"***"` and the value is zeroized on drop (`secret.rs`). The
pool key's precomputed `HeaderValue` is marked sensitive, so HPACK never indexes it and its `Debug`
prints `Sensitive`. Booting with pool keys and `upstream_tls = false` logs a loud warning: every
managed request would carry Beyond's provider key in cleartext, which is valid only against the
local plaintext mock.

The file and env merge into `AiConfig` (`AiConfig::load_with_path`), which `AiConfig::validate`
checks and parses into a `ValidConfig`, the only input `GatewayState::new` takes (`AiConfig::load`
does both). `ValidConfig` is read-only, every field behind a getter. The settings code branches on
become types there: `worker_threads` a `Workers` (`Auto` or `Fixed(NonZeroUsize)`), the two TLS
bools an `UpstreamTls` (`Verified`, `UnverifiedTest`, `PlaintextTest`; the last two still warn and
boot), the breaker an `Option<BreakerConfig>` with a non-zero threshold, the TLS listener's three
settings one `Option<TlsListener>` (all set, and the files proven to load together, or none),
`usage_dir` a `Path`, and every per-provider table a map keyed by `ProviderName`. The loader
holds the file's provider names to `[a-z0-9_-]` once, lowercased, before the env fold; a name
`AI_POOL_KEY_<NAME>` adds is lowercased and nothing more.

| Field                               | Default                           | Runtime Effect                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| ----------------------------------- | --------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `signing_keys`                      | _(required for managed)_          | Map of kid → base64 Ed25519 public key. Multiple kids enable rotation. Missing → every `bai_v1` token 401s (fail-closed); BYO still works. The public dev key (`examples/mint_dev_key.rs`, seed `[7u8; 32]`) is a boot failure in a release build, from config or `AI_SIGNING_KEY_*`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| `require_signing_keys`              | `false`                           | When `true`, an empty `signing_keys` is a hard boot failure. Set on managed deployments so a typo'd/absent SSM param fails at boot rather than 401-ing every managed client.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| `id_signing_keys.<kid>`             | _(env `AI_ID_SIGNING_KEY_<KID>`)_ | Secrets that bind Responses ids to a tenant ([Tenant-bound Responses ids](#tenant-bound-responses-ids-signed_idrs)): kid (one character `[0-9A-Za-z]`) → base64 of ≥ 32 random bytes; more than one rotates. Malformed → boot failure. Missing with `signing_keys` set (managed traffic) → boot failure; a BYO-only deployment needs none.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| `id_signing_kid`                    | _(the only key)_                  | The kid in `id_signing_keys` that signs new ids; required with more than one key. Ids carry the kid that signed them, so a previous key's ids verify while it stays listed (keep it 30 days, OpenAI's default retention).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| `pool_keys.<name>`                  | _(from `AI_POOL_KEY_<NAME>` env)_ | Real provider API key(s). TOML array (a string is a list of one); env stays one key = list of one. Provider names in `pool_keys`, `provider_authorities`, `provider_dialects` and `provider_auth_schemes` are lowercased at load (a name outside `[a-z0-9_-]`, or two names that match once lowercased, fails the boot). A config-added provider written with capitals (`MiniMax`) is served at `/MiniMax/…` and at `/minimax/…`; a built-in name is exact (`/OpenAI/…` is no route). The lowercase retry runs only on a miss, and only for a name no built-in provider has. `<NAME>` is lowercased, and when it names no provider its `_` → `-` spelling is tried, so `AI_POOL_KEY_OPENAI_CODEX` reaches `openai-codex` (an exact match wins). Missing or empty → managed requests to that provider return 503 before any upstream connection. `openai-codex` takes none: a key configured for it is ignored, so its route is BYO-only. A managed 429 walks the next unused key on the same provider. |
| `provider_authorities.<name>`       | _(none)_                          | Override or add a provider's `authority` (host:port). Enables config-added providers beyond `known_providers()` with zero code change.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| `provider_dialects.<name>`          | `"openai"`                        | Wire dialect for a **config-added** provider (`"openai"` or `"anthropic"`, case-insensitive). No effect on a known provider (dialect fixed in code). Unrecognized value → hard boot failure.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| `provider_auth_schemes.<name>`      | `"bearer"`                        | Managed auth scheme for a **config-added** provider (`"bearer"`, `"x-api-key"`, or `"api-key"` — the last is Azure OpenAI's shape). No effect on a known provider. Unrecognized value → hard boot failure.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| `snapshot_path`                     | _(unset)_                         | Path for the on-disk deny-set cache. Allowance uses `{path}.allowance`. Unset → re-scan NATS on every cold boot. Set → load from disk and enforce before NATS reconnects (edge/tunnel deployments).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| `rate_limit_rps`                    | `100`                             | Per-credential request ceiling (count-min, keyed on raw key hash). `0` disables. Exceeded → 429 with `Retry-After: 1`. Checked before Ed25519 verify.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| `byo_rate_limit_rps`                | `1000`                            | Aggregate ceiling for all BYO traffic (single shared bucket). `0` disables. Managed traffic exempt. Exceeded → 429 with `Retry-After: 1`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| `circuit_breaker_threshold`         | `20`                              | Per-provider upstream failures (5xx / connect; **not** 429) within the window before the breaker opens, provided failures are also at least half the window's outcomes (a failure rate, not a count a success resets). While open, requests to that provider fast-fail with 503. `0` disables. Max 16383 (the packed count); above → hard boot failure.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| `circuit_breaker_window_secs`       | `10`                              | Fixed window over which failures are counted, starting at its first failure (trips on a burst, not a slow trickle). `0` with the breaker on → hard boot failure (it could never open).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| `circuit_breaker_reset_secs`        | `30`                              | How long the breaker stays open before admitting a half-open probe. Probe success closes it; failure reopens it. `0` with the breaker on → hard boot failure.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          |
| `connect_timeout_secs`              | `10`                              | TCP connect timeout to the upstream provider. Exceeded → retry up to 2×, then 502.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| `read_timeout_secs`                 | `600`                             | The longest the provider may stay silent: before the response head, or between body reads (pingora has one per-read upstream timeout). 600s is the OpenAI and Anthropic SDKs' default request timeout, so the gateway never gives up on a slow-but-alive provider before the client would. Silence is not a failure signal (a model thinking without emitting looks exactly like a stuck provider); a dead connection is caught by `h2_ping_interval_secs` / `tcp_keepalive_*` instead. Not applied on OpenAI's `-pro` rows (`catalog::long_running`, D252), whose model pages say requests "may take several minutes" with no published maximum: a non-stream call there outlasted 600s before its head and was a 504 the provider still billed.                                                                                                                                                                                                                                                      |
| `write_timeout_secs`                | `60`                              | Upstream request-write timeout (sending the request to the provider).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| `idle_timeout_secs`                 | `90`                              | Idle timeout on a pooled upstream connection before it's closed.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| `client_write_timeout_secs`         | `60`                              | Downstream write timeout: a write to the client that makes no progress for this long ends the request (tagged downstream, so no breaker failure), releasing its in-flight and tenant slots, upstream connection and any probe permit. Per write, so a slow steady reader never trips it. Not a guess at model behavior: it bounds a client that stopped consuming bytes the gateway already holds, which transport liveness cannot see (see "Transport liveness"). `0` disables.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| `client_read_timeout_secs`          | `60`                              | Downstream body read timeout: a client that sends no body byte for this long while the gateway reads its body ends its own request with a 408 (no provider contacted, no breaker, nothing billed). Per read, so a slow steady upload never trips it. Pingora's own HTTP/1.1 read timeout (same 60s default); HTTP/2, where pingora sets none, is bounded by the gateway on the bodies it reads up front. `0` disables it on both.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| `request_max_secs`                  | `14400` (4h)                      | The longest one request may live, start to end. Before the response head it is a JSON 504; after, the stream is cut (billed as cut short). A policy limit: no breaker outcome, no key cooled. 4h is the catalog's largest `max_output_tokens` (384,000) at ~27 tokens/s, slower than any production decode. Ends what every per-read bound lets live: a stream that keeps sending, or a silent one kept alive by HTTP/2 PINGs. `0` disables.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| `h2_ping_interval_secs`             | `15`                              | HTTP/2 PING interval on upstream connections; `0` disables. A peer that stops acknowledging fails the connection, and every stream on it, within the interval plus pingora's fixed 5s ACK deadline (≤ 20s). See "Transport liveness".                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| `tcp_keepalive_idle_secs`           | `15`                              | TCP keepalive on upstream and client sockets: first probe after this many idle seconds; `0` disables.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| `tcp_keepalive_interval_secs`       | `5`                               | Seconds between keepalive probes.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| `tcp_keepalive_count`               | `3`                               | Unanswered probes before the kernel drops the peer: a vanished host fails within idle + interval × count (30s). Upstream sockets also get `TCP_USER_TIMEOUT` of the same bound.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| `max_buffered_body_bytes`           | `536870912` (512 MiB)             | Most request-body bytes the process holds at once. A catalog walk's body past the 64 KiB replay buffer reserves twice its size (its read, and the `FullBody` re-run's copy), a `/{provider}` usage-splice body its size; a declared length reserves before a byte is read, a chunked body as it grows. Over it → 503 with `Retry-After` (`ai_rejections_total{reason="body_memory"}`). Translating such a body also holds its measured heap (`translate::translation_heap`) for the step; more than the whole budget → 413 (`reason="translate_too_large"`). Bodies within the replay buffer are not counted. `0` disables.                                                                                                                                                                                                                                                                                                                                                                            |
| `shutdown_grace_period_secs`        | `600`                             | SIGTERM drain window for in-flight requests (= `read_timeout_secs` so a deploy never truncates a stream). An upper bound, not a wait: the process exits as soon as the last request context drops (its billing row written), so an idle gateway stops in well under a second. Capped by the orchestrator's stop timeout (ECS Fargate: 120s).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| `shutdown_runtime_timeout_secs`     | `10`                              | Final runtime-teardown backstop after the drain window.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| `capture_max_bytes`                 | `262144`                          | Per-direction cap on a captured payload; the default a per-tenant entry overrides. Bounded by the log pipeline's per-record limit. This and per-tenant values clamp to 4 MiB (`MAX_CAPTURE_BYTES`).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| `capture_default_sample_n`          | `1`                               | Default sampling for control-plane-enabled capture (keep 1 request in N). `1` captures every request. A capture requested via `x-beyond-capture: on` is never sampled away.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| `capture_queue_depth`               | `1024`                            | Depth of the bounded `ai.payload` sink queue. When full, captures are **dropped** (`ai_capture_dropped_total`) rather than blocking — a stalled log sink must never backpressure the data plane.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| `capture_queue_bytes`               | `67108864` (64 MiB)               | Bound on the bytes the queued `ai.payload` lines hold. One line carries up to two `capture_max_bytes` bodies (more after JSON escaping), so the line count alone is no memory bound. A line that would cross it is **dropped** (`ai_capture_dropped_total`), never waited for (D262). `0` disables.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| `usage_dir`                         | unset                             | `AI_USAGE_DIR`. Directory for `ai.usage` rows as hourly `ai-usage-YYYYMMDDTHH.jsonl` files (see Usage file sink). Set: rows go only there, never also to stdout. Unset: rows go to stdout. Unopenable at boot is a boot failure.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| `cache_ttl_secs`                    | `0`                               | Per-pod exact-match response cache TTL. `0` disables. Only managed catalog walks whose body is already in hand before `upstream_peer`. A hit on **this process** replays the stored 2xx; a miss stays an unbuffered relay (no Redis).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| `cache_max_entries`                 | `1024`                            | Cap on stored cache entries. Oldest insertion is dropped when a new one would exceed it.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| `cache_max_bytes`                   | `65536`                           | Cap on a single stored response body. Oversize complete 2xxs are relayed but not stored.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| `session_pins`                      | `true`                            | Order managed default walks by the caller's computed session pin. `false` restores static catalog order. `x-beyond-order` / `split` fix the walk either way. The name predates the removal of latency ranking.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| `tenant_max_in_flight`              | `0`                               | Most requests one tenant may hold open **on this process**. `0` disables. Over it → 429 with `Retry-After: 1` (`ai_rejections_total{reason="tenant_concurrency"}`), before the breaker. Bounds overspend while the allowance-set lags. Managed only.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| `nats_url`                          | `nats://localhost:4222`           | NATS server for the control-plane watchers. Plaintext (`nats://`, or no scheme) is refused at boot unless the host is loopback (`localhost`, `127.0.0.0/8`, `::1`); use `tls://` for anything remote. Userinfo is redacted (`***`) wherever the gateway prints the URL. Unreachable → deny-set stale (fail-open), capture off, allowance fail-closed until a scan or `{snapshot_path}.allowance` lands.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| `nats_creds`                        | _(unset)_                         | Base64 NATS `.creds` contents (ECS via SOPS). Held as `Secret`. Takes priority over `nats_creds_file`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| `nats_creds_file`                   | _(unset)_                         | Path to a NATS `.creds` file, used when `nats_creds` is unset. One of the two is required for authenticated clusters.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| `config_bucket`                     | `ai-gateway`                      | slipstream bucket holding the `blackhole.*` (deny), `allowance.*` and `aicapture.*` sets.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| `listen`                            | `0.0.0.0:8080`                    | Proxy listener address (client traffic). Plain HTTP, unchanged by the TLS listener; production keeps it internal.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| `tls_listen`, `tls_cert`, `tls_key` | unset                             | Optional TLS listener on the same proxy service as `listen` (`AI_TLS_LISTEN`, `AI_TLS_CERT`, `AI_TLS_KEY`), for a public endpoint that terminates TLS in the process. All three or none. TLS 1.2 and 1.3; ALPN `h2` and `http/1.1` (`http/1.1` only when `downstream_h2c = false`). `tls_cert` is a PEM chain, leaf first; `tls_key` is PKCS#8, PKCS#1 or SEC1 PEM. Checked at boot (files load, key matches the leaf); any failure exits with the path in the message. Read once: rotating the certificate takes a restart (ECS replaces tasks).                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| `downstream_h2c`                    | `true`                            | Also accept HTTP/2 cleartext on `listen` (Pingora peeks the preface; HTTP/1.1 clients are unaffected). `false` forces HTTP/1.1.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| `worker_threads`                    | `0`                               | Tokio worker threads for the proxy service. `0` = one per available core (Pingora alone would default to one). Set it explicitly under a CPU quota: the core count is the host's, not the cgroup's.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| `upstream_tls`                      | `true`                            | TLS to the provider. `false` only for the plaintext test mock; with pool keys set it logs a loud warning.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| `upstream_http2`                    | `true`                            | Offer ALPN `h2` (HTTP/1.1 fallback) to TLS upstreams. `false` forces HTTP/1.1 without recompiling.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| `upstream_verify_cert`              | `true`                            | Verify the upstream certificate and SNI. `false` only for the bench's self-signed TLS mock; never against a real provider.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| `provider_authorities.auto`         | _(rejected)_                      | Reserved: `auto` is the model-routed segment, and a provider of that name would shadow it. Hard boot failure.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          |
| `metrics_listen`                    | `0.0.0.0:9090`                    | Admin/observability listener: `/metrics` (Prometheus scrape), `/livez`, `/readyz` (503 until the allowance-set and live signing keys are read on a managed deployment, and until the proxy listener accepts). Separate from the client listener and unauthenticated. The default binds every interface, so anything that can reach the host on that port can read it; keep it off public ingress (or bind it to a private address).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |

---

### Transport liveness

The gateway cannot tell a model thinking silently from a stuck provider, so it does not cut silence
below the client's own timeout: `read_timeout_secs` is 600s, the OpenAI and Anthropic SDKs' default.
What it can tell is a dead peer, and that is caught by transport liveness, which the peer's HTTP/2
stack and kernel answer, not the model:

- **HTTP/2 PING** (`h2_ping_interval_secs`, 15s) on every upstream connection, via pingora's
  `PeerOptions::h2_ping_interval`. An unanswered PING fails the connection after pingora's fixed
  5s ACK deadline, so a dead H2 provider is detected within 20s. 5s is over ten worst-case
  intercontinental round trips (~300ms) and fits several TCP retransmissions, so a live peer never
  misses it; one 17-byte frame and its ACK per connection per 15s is negligible next to a stream.
- **TCP keepalive** (`tcp_keepalive_*`: 15s idle, 5s × 3 probes) on upstream sockets
  (`PeerOptions::tcp_keepalive`) and accepted client sockets (`TcpSocketOptions`). It covers
  HTTP/1.1 providers, which have no PING, within 30s. Upstream sockets also get `TCP_USER_TIMEOUT`
  of 30s, because keepalive does not probe a connection with unacknowledged data (a partition
  mid-request). Toward clients it frees a vanished client's slots during a silent model turn, when
  the gateway has nothing to write. The probe interval is ~15 round trips and well past Linux's
  200ms minimum retransmission timeout; three probes ride out two lost ones. The kernel's own
  default (2h idle, 9 × 75s) is far too slow to matter.

A client that stops **reading** is a different question, and `client_write_timeout_secs` (60s)
answers it. A live process that stops reading still ACKs at the kernel and advertises a zero
window, so keepalive (which probes only an idle connection) reports it healthy forever, and its own
timeout cannot fire because it is not waiting on anything. The bound is per write: any progress
resets it, and a client that is reading at all drains a full socket buffer within a few round trips,
so 60s of zero progress is hundreds of them. Client sockets get no `TCP_USER_TIMEOUT`, so that
judgement stays with this one setting.

## Running several replicas

Production runs several gateway processes behind one load balancer, sharing one NATS. A caller's
requests land on any of them. `tests/replicas.rs` runs two processes against one `nats-server` and
alternates a client between them; it backs every line below except the cache,
which `cache.rs` tests and the `ai_cache_scope{kind="process"}` metric cover.

**Shared** (the same on every replica):

- **Deny and allowance sets.** Every replica watches the same NATS KV bucket, so one write to
  `blackhole.*` or `allowance.*` refuses the tenant on every replica within the 2s bound, and one
  delete restores it everywhere ([Revocation](#revocation-how-fast-a-change-lands-and-streams-in-flight)).
- **Id signing keys**, by configuration rather than through NATS: every replica must list the same
  `id_signing_keys`. An id one replica signs verifies on any other that holds its kid. Rotate in
  two phases: add the new key to every replica (still signing with the old kid), then switch
  `id_signing_kid`. Switching first breaks conversations: a replica without the new key answers an
  id signed under it with `400 previous_response_id does not belong to this tenant`
  (`ai_rejections_total{reason="foreign_id"}`), before any upstream call.
- **Session pins**, by computation rather than through NATS: no replica keeps pin state. Every
  turn's provider is a function of the caller, the row and which candidates this pod can use
  ("Session pins" under [Model routing](#model-routing-auto-managed-v1-providerscatalog)), and the
  usable set is the same on every replica that shares the deployment's pool keys. A conversation
  the load balancer alternates between replicas therefore reaches one provider on all of them, its
  first turn included, and a failure one replica meets fails over for that request only (D253, where
  each pod remembered its own pin for up to 1h and alternating turns hopped providers, is fixed
  this way).

  **Residual divergence, and the only one:** the circuit breaker is per pod. During a real outage
  one replica's breaker for the preferred host can be open while another's is still closed (or
  already half-open and recovered). While that lasts, a session alternating between them is served
  by the next candidate on the open-breaker replica and by the preferred host on the other, paying a
  cache write on each move. It ends when the breakers agree: the open one's half-open probe
  succeeds after `circuit_breaker_reset_secs`, or the other trips too. Key cooling (every pool key
  of a provider refused within `KEY_COOLDOWN`) is per pod as well and diverges the same way while
  it lasts. Nothing else a pod observes moves a pin.

**Per pod** (each replica has its own, and nothing reconciles them):

- **Response cache.** A hit happens only on the replica that filled the entry.
- **Circuit breakers and key cooling**, the residual divergence above.
- **Limits.** `tenant_max_in_flight` and `rate_limit_rps` count on each replica. A tenant at its
  in-flight cap on one replica is admitted on another, and a credential refused for rate on one is
  admitted on another. N replicas admit N × each limit, so the overspend bound
  (`lag × requests in flight × cost per request`) grows with the replica count.

## Failure Modes

Every error the gateway makes itself, whether a refusal (`refusal::Refusal`, see "Refusals") or a
failure that ends the proxy loop (`fail_to_proxy`), is JSON: `content-type: application/json`,
`{"error":{"message","type"}}`, and `x-beyond-request-id`. The status follows the cause: a connect
failure on every candidate is `502`, every candidate's breaker open is `503` with `Retry-After`, an
upstream timeout is `504`, and a chunked body that crosses the cap is `413`. A client that is
already gone gets nothing, and a response that has started cannot be replaced.

| Failure                                                                                    | What Actually Happens                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              | Recovery                                                                                                                                                                                                                                                                                                                 |
| ------------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| NATS unreachable at boot                                                                   | Deny-set starts empty (fail-open), or from its snapshot when `snapshot_path` is set (cursor or not). Allowance is unread unless `{snapshot_path}.allowance` carries a cursor → managed traffic gets a retryable 503 (`Retry-After: 5`), fail-closed. Auth still works — keys from config.                                                                                                                                                                                                                                                                                                                                                                                                                          | Watcher reconnects; seeds from NATS or disk snapshot on connect. Allowance flips remaining-ok once `from_entries` runs (empty scan included). Until then `/readyz` is 503 so the pod receives no traffic; the same holds for the live signing keys (`ai_signing_keys_ready`).                                                                                                                |
| NATS disconnects mid-run                                                                   | Last-known deny-set and allowance-set stay active. New entries not applied until reconnect. Unready allowance (never seeded) keeps refusing managed traffic with a retryable 503.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  | Watcher reconnects (1s→30s exponential backoff, reset only after a watch that ran ≥30s — _connecting_ is not success, or a reachable NATS with a broken watch loops at 1 Hz forever) and resumes from the saved revision. Rescans instead when the seed found no entries, since revision 0 is not resumable — see above. |
| NATS history compacted past snapshot cursor                                                | `CursorExpired` → full re-scan from current NATS state.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            | After re-scan, new cursor set; delta watch resumes normally.                                                                                                                                                                                                                                                             |
| Virtual key tampered or forged                                                             | Prefix matches (`bai_v1`/`v2`/`v3`) and Ed25519 verify fails, or the kid is distrusted → **401**, never BYO. No billing event. The error does not name which part of the token failed. The one exception is an authentic `bai_v3` past its `exp` plus leeway: 401 `key expired` (`reason="key_expired"`), which a forger cannot reach.                                                                                                                                                                                                                                                                                                                                                                             | Client retries with a valid key. A public listener that forwarded a failed verify as BYO would open junk-auth egress while the rate guard had already exempted the token from the BYO aggregate.                                                                                                                         |
| `signing_keys` absent (typo'd/missing SSM)                                                 | Default: warn; every `bai_v1` token 401s (fail-closed); BYO still works. With `require_signing_keys=true`: hard boot failure.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      | Set `require_signing_keys=true` on managed deployments so the mis-deploy fails at boot rather than 401-ing every tenant.                                                                                                                                                                                                 |
| `id_signing_keys` absent with `signing_keys` set                                           | Hard boot failure naming `AI_ID_SIGNING_KEY_1` (managed Responses ids would otherwise be resolvable by every tenant).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              | Set `AI_ID_SIGNING_KEY_1` (base64 of 32 random bytes) alongside the pool keys; `gateway doctor` checks it.                                                                                                                                                                                                               |
| Pool key missing for provider                                                              | Managed request returns 503 before any upstream connection.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        | Add `AI_POOL_KEY_<NAME>` env and redeploy.                                                                                                                                                                                                                                                                               |
| `provider_dialects`/`provider_auth_schemes` value unrecognized                             | Hard boot failure (`GatewayError::Config`) naming the provider and the bad value.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  | Fix the typo — `"openai"`/`"anthropic"` and `"bearer"`/`"x-api-key"`/`"api-key"` are the only accepted values.                                                                                                                                                                                                           |
| Config-added provider's dialect misconfigured (wire doesn't match)                         | `usage::body`/`usage::stream` check a `usage` object's spelling and return `None` on the other dialect's instead of a zeroed `Usage`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              | `usage_parse_errors_total` fires + a `warn!` log; fix `provider_dialects.<name>` to match the vendor's actual wire.                                                                                                                                                                                                      |
| Provider DNS fails                                                                         | A lookup is bounded at 5s. With no earlier answer: provider-routed → JSON 502; a catalog walk records the candidate's failure and moves on. When re-resolution fails or times out, the last good answer is served for up to 10 min after it resolved (re-tried every 5s, `warn` logged). Lookups are single-flight per authority: a due refresh runs once in the background while every caller keeps the cached answer (none waits on it), concurrent cold callers share one lookup, and a lookup hung past its 5s stays the one in flight until it returns, so a resolver hang never piles `getaddrinfo` calls onto the blocking pool (D89).                                                                      | Fix the resolver or the authority; serve-stale covers a resolver outage for providers whose addresses did not change.                                                                                                                                                                                                    |
| A name resolves to several addresses and the first is dead                                 | Every address is kept in the lookup's order. A refused connect tries the next one: provider-routed via the connect retries, a catalog candidate before the walk moves to the next candidate (same breaker permit: one address refusing is not the provider failing).                                                                                                                                                                                                                                                                                                                                                                                                                                               | None. `tests/reliability_lifecycle.rs` pins both (`localhost` → `::1` first).                                                                                                                                                                                                                                            |
| Provider TCP connect fails                                                                 | `fail_to_connect` retries up to 2×, then returns a JSON 502. Counts as a circuit-breaker failure.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  | Client SDK retries with backoff. No HTTP-status retries (Pingora-idiomatic).                                                                                                                                                                                                                                             |
| Provider connection dies (host gone, partition, wedged edge)                               | Upstream HTTP/2 PING goes unacknowledged → the connection and its streams fail within `h2_ping_interval_secs` + 5s (≤ 20s); on HTTP/1.1, TCP keepalive drops the peer within 30s (and `TCP_USER_TIMEOUT` fails unacknowledged request bytes as fast). Before the head: a JSON 502; mid-stream: the client gets an error, never a clean end, and the row is `cut_short`.                                                                                                                                                                                                                                                                                                                                            | Client retry.                                                                                                                                                                                                                                                                                                            |
| Provider alive but silent (no head yet, or a quiet gap: a model thinking without emitting) | Never cut before `read_timeout_secs` (600s), the clients' own default timeout: the gateway cannot tell thinking from stuck, so it does not guess. Then a JSON 504 (`upstream timed out after receiving the request`), not resent. Nor past `request_max_secs` (4h), the whole-life ceiling, which also ends a stream that keeps sending (D264). A row whose vendor documents requests taking "several minutes" and publishes no maximum (OpenAI's `-pro` models, `catalog::long_running`) has no silence deadline at all (D252): it ends at the client's timeout (a cancel, billed per D130), a dead transport, or `request_max_secs`.                                                                             | Client timeout or retry.                                                                                                                                                                                                                                                                                                 |
| Request outlives `request_max_secs` (an endless stream, a silent one kept alive)           | Before the head: a JSON 504 (`request exceeded the gateway's maximum duration`), the prompt billed as an estimate once the provider had the request. After it: the stream is cut like any mid-stream failure (an error, never a clean end; `cut_short`, billed an estimate). A policy limit: no failover, no breaker failure, no key cooled; the tenant slot and in-flight gauge come back (D264).                                                                                                                                                                                                                                                                                                                 | Client retry, which is a fresh request. `tests/request_deadlines.rs`.                                                                                                                                                                                                                                                    |
| Client stalls mid-upload (stops sending, connection open)                                  | Ends at the first body read timeout: pingora's HTTP/1.1 one (60s), or `read_timeout_secs` on the upstream (the only clock for h2c). Either way a JSON 408 (`request body timed out`), the client's own timeout: no failover, no breaker failure, no key cooled, nothing billed (D260).                                                                                                                                                                                                                                                                                                                                                                                                                             | Client retry, which is a fresh request. `tests/cancellation.rs` pins it over HTTP/1.1, h2c and chunked.                                                                                                                                                                                                                  |
| Client stalls while its body is read up front (headerless walk, large or chunked body)     | Ends at `client_read_timeout_secs` (60s) per read, HTTP/1.1 and h2c alike: a JSON 408 (`request body timed out`), no provider contacted, nothing billed, the tenant slot given back (D265).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        | Client retry, which is a fresh request. `tests/request_deadlines.rs` pins h2c and HTTP/1.1.                                                                                                                                                                                                                              |
| Provider brownout (sustained 5xx)                                                          | After `circuit_breaker_threshold` 5xx/connect failures in the window that are also at least half its outcomes (so a 50% brownout counts), the breaker opens; requests fast-fail 503 (`circuit_open`) instead of stalling against the read timeout.                                                                                                                                                                                                                                                                                                                                                                                                                                                                 | Auto: after `circuit_breaker_reset_secs` a half-open probe is admitted — success closes the breaker, failure reopens it. Per-provider, so other providers are unaffected.                                                                                                                                                |
| Provider throttles (429 storm)                                                             | Walk the next unused pool key on the same provider when the body is replayable; the last 429 is relayed with `Retry-After` if the upstream sent one. Does **not** trip the breaker (provider is healthy). Does **not** fail over to another vendor.                                                                                                                                                                                                                                                                                                                                                                                                                                                                | Client `Retry-After` backoff after keys are exhausted; no gateway-side circuit action.                                                                                                                                                                                                                                   |
| Pool key out of credit (a credit-balance 400, `insufficient_quota`)                        | Relayed with a neutral message (the head is relayed before the body says why), the key cooled off for 60s (`ai_key_auth_failures_total{reason="unfunded"}`); a catalog walk leaves the provider out while all its keys cool, so later requests go to the row's next candidate (D180). A `402` a catalog walk fails over on is served by the next candidate and cools the key at the head (D258); OpenRouter's cools it on the third in a row with no 2xx between (D261). Not a breaker failure.                                                                                                                                                                                                                    | Fund the account or replace the key; the warn line `pool key is out of credit` names provider and key index.                                                                                                                                                                                                             |
| Pool key revoked (401)                                                                     | Walk the next pool key on the same provider when the body is replayable, and cool the refused key off for 60s so later requests start on a good one (`ai_key_auth_failures_total{reason="revoked"}`; a 403 naming the key counts as `key_named_403`). The last key's 401 is relayed on a provider route, a candidate failure on a catalog walk. A 403 never walks or cools (a catalog walk fails over on it), except that one whose body names the key cools it. Not a breaker failure.                                                                                                                                                                                                                            | Replace the key in config; the metric says which provider (log line names the key index).                                                                                                                                                                                                                                |
| Response body > 64 KiB before usage chunk                                                  | The usage tail (`UsageTail`) becomes a 64 KiB ring (`USAGE_TAIL_CAP`): older bytes are overwritten, each byte copied once. Usage extracted from the retained tail.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 | No action — SSE usage is always in the final `data:` line, which always lands in the tail.                                                                                                                                                                                                                               |
| Client cancels mid-request (ESC on a slow turn)                                            | Relayed as a downstream abort. **Not** counted against the provider's breaker — pingora tags it `ErrorSource::Downstream`. A streaming 2xx cut short this way is billed an estimate (`usage_estimated=true`), not zero. The tenant slot is released.                                                                                                                                                                                                                                                                                                                                                                                                                                                               | None. `tests/cancellation.rs` pins the breaker halves; `tests/cut_short.rs` the billing.                                                                                                                                                                                                                                 |
| Retry replays a partially-read request body                                                | `upstream_peer` resets the body-phase state each attempt, so the replayed prefix replaces rather than appends. Previously it was appended, producing a duplicated JSON fragment the provider rejected with a `400` that `logging` recorded as a breaker _success_.                                                                                                                                                                                                                                                                                                                                                                                                                                                 | None — the reset is unconditional and O(1) on the first attempt.                                                                                                                                                                                                                                                         |
| Provider drops the connection without answering                                            | Before the whole body went out (a reset mid-upload, a failed write): a catalog walk fails over to the next candidate, any body size (a reused connection first gets one more try on the same candidate). After it went out: not resent anywhere, reused connection or not (it may be generating and billing); a JSON 502, or 504 on a timeout. Except an H2 stream the provider refused (REFUSED_STREAM, or above a GOAWAY's last stream id), or a reused H1 connection reset before any response byte: resent once on a fresh connection, since it was not processed (a GOAWAY on a connection it found open does not count); refused again, a provider failure (failover, or a 502 saying it was not processed). | Client retry, which is a fresh request. `tests/reliability_large_body.rs` pins both halves for small and large bodies.                                                                                                                                                                                                   |
| Model-routed candidate refuses the connection                                              | `fail_to_connect` advances to the next candidate and pingora re-invokes `upstream_peer`; the abandoned candidate's breaker records the failure. Client sees nothing.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               | Automatic. `ai_candidate_failovers_total` counts it; the per-provider `ai_connect_retries_total` names the candidate left behind.                                                                                                                                                                                        |
| Model-routed request with every candidate down                                             | Each is attempted once, then the request fails with a JSON `502` (`no provider could be reached`), or a `503` with `Retry-After` when every candidate was skipped because its breaker is open. Each candidate's breaker records its own failure.                                                                                                                                                                                                                                                                                                                                                                                                                                                                   | Fix whichever providers are down; `doctor`'s `model_catalog` check catches the _configuration_ case (a row with no pool-keyed candidate) at boot.                                                                                                                                                                        |
| Many large uploads at once                                                                 | Each body past the replay buffer reserves its buffered bytes against `max_buffered_body_bytes` (512 MiB) before it is read. One that would cross it gets a JSON 503 with `Retry-After: 1` and costs nothing more; the others proceed. Before, eight concurrent 90 MiB uploads grew the process by ~1.4 GiB.                                                                                                                                                                                                                                                                                                                                                                                                        | Client retry after the in-flight bodies finish. `tenant_max_in_flight` bounds one tenant's share.                                                                                                                                                                                                                        |
| Log forwarder stops draining stdout                                                        | Diagnostics and captured payloads queue on their own threads up to their bounds (diagnostics 8 192 lines / 16 MiB; payloads `capture_queue_depth` lines / `capture_queue_bytes`), then are dropped and counted (`ai_log_dropped_total`, `ai_capture_dropped_total`); no worker waits on them (D262, D263). `ai.usage` rows are never dropped, so a request that writes one blocks in its `logging` until the pipe drains, by design. Rejections write no row and keep being answered.                                                                                                                                                                                                                              | Restore the forwarder. A non-zero `ai_log_dropped_total` rate is the alert.                                                                                                                                                                                                                                              |
| Gateway crash mid-request                                                                  | In-flight request drops; client receives TCP close. No partial state written.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      | Client SDK retries. No DB writes in the request path — no cleanup needed.                                                                                                                                                                                                                                                |
| Panic inside a proxy phase (a gateway bug)                                                 | Tokio catches it on the request task; the connection drops. The request context's drop (`proxy::Ctx`) gives back what `logging` would have: the in-flight and SSE gauges, the tenant concurrency slot, and an unresolved breaker permit (returned without an outcome, so a half-open probe permit is not stranded). No billing row is written for that request.                                                                                                                                                                                                                                                                                                                                                    | Fix the bug from the panic in the log. Debug builds take `AI_FAULT_PANIC=<phase>` to panic the first request reaching that phase; `tests/reliability_lifecycle.rs` proves the release.                                                                                                                                   |

---

## Metrics

Prometheus on the default registry, exposed at `/metrics` on `metrics_listen`.

| Metric                                | Type      | Labels               | What It Measures                                                                                                                                                                                                                                                                                                                                                                   |
| ------------------------------------- | --------- | -------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `ai_requests_total`                   | Counter   | —                    | Every client request received, rejected ones included (a `FullBody` re-run is not counted again)                                                                                                                                                                                                                                                                                   |
| `ai_rejections_total`                 | Counter   | `reason`             | Rejected requests by cause, one label per `Refusal` (`Refusal::metric`) plus `response_too_large` (auth, key_expired, deny_spend, quota, allowance_unavailable, deny_fraud, rate_limit, tenant_concurrency, managed_endpoint, duplicate_model, modality, request_deadline, unpriced_feature, output_limit, unknown_provider, missing_key, ambiguous_credential, no_pool_key, etc.) |
| `ai_upstream_responses_total`         | Counter   | `provider`, `status` | Upstream responses by provider and status class                                                                                                                                                                                                                                                                                                                                    |
| `ai_connect_retries_total`            | Counter   | `provider`           | Upstream connect retries by provider (on a catalog walk, labelled with the candidate left behind)                                                                                                                                                                                                                                                                                  |
| `ai_tokens_total`                     | Counter   | `kind`               | input / output / cache_read / cache_write token counts                                                                                                                                                                                                                                                                                                                             |
| `ai_ttft_seconds`                     | Histogram | `provider`           | Time to first byte from upstream (50ms–30s buckets)                                                                                                                                                                                                                                                                                                                                |
| `ai_upstream_latency_seconds`         | Histogram | `provider`           | Full request latency (100ms–600s buckets)                                                                                                                                                                                                                                                                                                                                          |
| `ai_active_streams`                   | Gauge     | —                    | Open SSE streams                                                                                                                                                                                                                                                                                                                                                                   |
| `ai_requests_in_flight`               | Gauge     | —                    | All in-flight requests (streaming + non-streaming)                                                                                                                                                                                                                                                                                                                                 |
| `ai_deny_set_size`                    | Gauge     | —                    | Current number of denied tenants                                                                                                                                                                                                                                                                                                                                                   |
| `ai_nats_connected`                   | Gauge     | —                    | 1 if the **deny-set** watcher is connected, 0 otherwise                                                                                                                                                                                                                                                                                                                            |
| `ai_snapshot_backlog_bytes`           | Gauge     | `set`                | Bytes of deltas held for replay while the snapshot writer is down; 0 when healthy                                                                                                                                                                                                                                                                                                  |
| `ai_snapshot_writer_healthy`          | Gauge     | `set`                | 1 while the set's on-disk snapshot is current; 0 from a failed write/rebuild until a rebuild lands                                                                                                                                                                                                                                                                                 |
| `ai_snapshot_write_failures_total`    | Counter   | `set`                | Failed snapshot appends, checkpoints and compactions                                                                                                                                                                                                                                                                                                                               |
| `ai_snapshot_rebuilds_total`          | Counter   | `set`, `result`      | Snapshot rebuild attempts (`ok`\|`failed`)                                                                                                                                                                                                                                                                                                                                         |
| `ai_allowance_set_size`               | Gauge     | —                    | Exhausted tenants + keys in the allowance-set                                                                                                                                                                                                                                                                                                                                      |
| `ai_allowance_ready`                  | Gauge     | —                    | 1 after a successful allowance scan/snapshot (empty = remaining-ok); 0 = fail-closed                                                                                                                                                                                                                                                                                               |
| `ai_allowance_nats_connected`         | Gauge     | —                    | 1 if the **allowance-set** watcher is connected                                                                                                                                                                                                                                                                                                                                    |
| `ai_signing_keys_live`                | Gauge     | —                    | Signing public keys held from KV (`signing_key.{kid}`), at most 64; a value pinned at the cap means retired kids are not being deleted                                                                                                                                                                                                                                             |
| `ai_signing_keys_nats_connected`      | Gauge     | —                    | 1 if the **signing-key** watcher is connected                                                                                                                                                                                                                                                                                                                                      |
| `ai_capture_set_size`                 | Gauge     | —                    | Tenants with payload capture enabled (climbing and never falling ⇒ missing TTLs)                                                                                                                                                                                                                                                                                                   |
| `ai_capture_nats_connected`           | Gauge     | —                    | 1 if the **capture-set** watcher is connected — separate watcher, separate connection                                                                                                                                                                                                                                                                                              |
| `ai_captures_total`                   | Counter   | —                    | Requests whose payloads were captured (post-sampling)                                                                                                                                                                                                                                                                                                                              |
| `ai_capture_bytes_total`              | Counter   | —                    | Payload bytes handed to the sink — the cost signal, ahead of the storage bill                                                                                                                                                                                                                                                                                                      |
| `ai_capture_dropped_total`            | Counter   | —                    | Captures lost: dropped on a full sink queue (lines or bytes), refused by stdout, or enqueued after shutdown — distinguishes "lost it" from "capture was off"                                                                                                                                                                                                                       |
| `ai_control_header_errors_total`      | Counter   | —                    | `x-beyond-*` headers present but unusable (dropped; request still served)                                                                                                                                                                                                                                                                                                          |
| `ai_control_unknown_provider_total`   | Counter   | —                    | `x-beyond-order` / `only` / `split` naming no catalog provider (dropped; request still served)                                                                                                                                                                                                                                                                                     |
| `ai_usage_parse_errors_total`         | Counter   | —                    | Managed 2xx responses that ended cleanly without parseable usage (billed an estimate or zero; free token counts excluded)                                                                                                                                                                                                                                                          |
| `ai_cache_hits_total`                 | Counter   | —                    | Exact-match cache hits that replayed a stored 2xx and skipped the provider                                                                                                                                                                                                                                                                                                         |
| `ai_cache_scope`                      | Gauge     | `kind`               | Constant `1` with `kind="process"`: this pod's cache table, not a fleet store                                                                                                                                                                                                                                                                                                      |
| `ai_candidate_failovers_total`        | Counter   | —                    | Model-routed requests that abandoned a candidate for the next one                                                                                                                                                                                                                                                                                                                  |
| `ai_key_walks_total`                  | Counter   | —                    | Managed 429s and 401s that retried the same provider with the next unused pool key                                                                                                                                                                                                                                                                                                 |
| `ai_key_auth_failures_total`          | Counter   | `reason`             | A pool key was cooled off for 60s: `revoked` (a 401), `key_named_403` (a 403 whose body names the key) or `unfunded` (an out-of-credit answer, D180). The first two mean replace the key, the last fund its account (D204)                                                                                                                                                         |
| `ai_session_pinned_total`             | Counter   | —                    | Managed default walks ordered by the caller's computed session pin                                                                                                                                                                                                                                                                                                                 |
| `ai_full_body_relays_total`           | Counter   | —                    | Managed requests re-run as a subrequest because routing needed the whole body past 64 KiB                                                                                                                                                                                                                                                                                          |
| `ai_model_header_body_mismatch_total` | Counter   | —                    | Catalog-walk requests whose `x-beyond-model` and body `model` disagreed (header wins; client bug)                                                                                                                                                                                                                                                                                  |
| `ai_failover_unreplayable_total`      | Counter   | —                    | 5xx/429 retries declined on `/{provider}` or a still-uploading body: not provably replayable (catalog walks re-run instead)                                                                                                                                                                                                                                                        |
| `ai_usage_estimated_total`            | Counter   | —                    | Managed requests billed estimated tokens: a stream or body cut short, or a cancel before the response head                                                                                                                                                                                                                                                                         |
| `ai_usage_drains_in_flight`           | Gauge     | —                    | Cancelled managed streams still being read from the upstream, after the client left, for their final usage ("Streams cut short")                                                                                                                                                                                                                                                   |
| `ai_usage_drains_total`               | Counter   | `result`             | Drains by how they ended: `settled` (the row has the vendor's final usage), `deadline` or `error` (the row is estimated, as before)                                                                                                                                                                                                                                                |
| `ai_usage_unpriced_total`             | Counter   | —                    | `ai.usage` rows the pricer refused (`price_status=unpriced`, reason on the row): served and not yet billable                                                                                                                                                                                                                                                                       |
| `ai_usage_write_errors_total`         | Counter   | —                    | `ai.usage` billing rows whose write failed: on stdout the row is lost; to `AI_USAGE_DIR` files it is retried until it lands (counted once per row; also reported on stderr)                                                                                                                                                                                                        |
| `ai_log_dropped_total`                | Counter   | —                    | Diagnostic log lines dropped: the log sink queue was full (a stalled stdout) or the write failed (D263)                                                                                                                                                                                                                                                                            |

---

## Modules

| Module                             | Role                                                                                                                                                                                                                                                                                  | Tested         |
| ---------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------- |
| `proxy`                            | Module root: the request context (`RequestCtx`, `Ctx`/`Held`, `Leg`, `Attempt`, `ModelRouting`) the path helpers every phase reads, and `admitted`: a hook past admission errors, never no-ops, without its context                                                                   | e2e ✓          |
| `proxy/hooks`                      | `ProxyHttp` impl: the pipeline from `request_filter` through `logging`, in pingora's call order                                                                                                                                                                                       | e2e ✓          |
| `proxy/phases`                     | `request_filter` as named phases in precedence order (`route` → `authenticate` → `admit` → `managed_endpoint` → `read_body` → `dispatch`), each returning its decision (`Route`, `Admission`, `Plan`/`Walk`, `Admitted`) or a `Refusal` that one site writes                          | unit ✓ + e2e ✓ |
| `proxy/billing`                    | Who pays (`Billing`), the facts a row is built from (`EndFacts` → `Ending`), its model names (`Models`), and `emit`: prices and writes the `ai.usage` row `logging` hands it                                                                                                          | unit ✓ + e2e ✓ |
| `proxy/full_body`                  | The up-front body read (`peek_body_model`) and the `FullBody` subrequest that re-runs a body past pingora's retry buffer                                                                                                                                                              | unit ✓ + e2e ✓ |
| `proxy/headers`                    | Credential extraction (`extract_virtual_key`, `?key=`), BYO credential dialect, and the managed header allowlists                                                                                                                                                                     | unit ✓ + e2e ✓ |
| `proxy/relay`                      | Response relay helpers: the pool-key scrub (`Redact`) and drain-on-cancel bookkeeping                                                                                                                                                                                                 | unit ✓ + e2e ✓ |
| `proxy/replies`                    | Bodies the gateway writes itself: refusals (`refuse`, rate-capped log line), failures (`FAILURES`), the models list, a cache hit                                                                                                                                                      | unit ✓ + e2e ✓ |
| `proxy/serving`                    | What a catalog walk's serving candidate changes: dialect, `stream_options` eligibility, translation and relay predicates                                                                                                                                                              | unit ✓ + e2e ✓ |
| `proxy/upstream`                   | The upstream attempt: peer build, deadline cap, how an attempt failed, a pool key's health and cooling                                                                                                                                                                                | unit ✓ + e2e ✓ |
| `key`                              | `bai_v1` / `bai_v2` (explicit `key_id`) / `bai_v3` (`key_id` + `exp`, leeway edges, relabels) parse + Ed25519 `verify_strict`; multi-kid keyring plus the live KV keyring (`live_keys`), kid distrust; built whole; reference `mint` only under the `mint` feature (dev targets only) | unit ✓         |
| `route`                            | Data-driven provider table (name / authority / auth) + dialect default + model-route re-exports                                                                                                                                                                                       | unit ✓         |
| `peek`                             | `ModelScanner` — streaming structural scan for the root-level `model`; O(1) memory                                                                                                                                                                                                    | unit ✓         |
| `rewrite`                          | `ScannedBody`: a buffered body and its scan as one value; every edit moves the scan's offsets, so none outlives the edit it predates                                                                                                                                                  | unit ✓ + e2e ✓ |
| `lex`                              | The one JSON lexer behind every walker that reads JSON unparsed: resumable string / escape / depth state (`memchr2` in strings), strict string decoding                                                                                                                               | unit ✓         |
| `usage`                            | Token extraction (OpenAI / Anthropic, body + SSE)                                                                                                                                                                                                                                     | unit ✓         |
| `usage/vendor`                     | Billing facts beyond tokens: `ServerTools` (server-side tool use by kind), served speed and geography, `Upstream` (the vendor's own ids and price); lenient per value                                                                                                                 | unit ✓ + e2e ✓ |
| `usage/tools`                      | `ToolTally`: hosted-tool calls in an OpenAI Responses answer, counted chunk by chunk (`memmem` for `_call"` + structural check, bounded carry), since `usage` has none                                                                                                                | unit ✓ + e2e ✓ |
| `body_rules`                       | The body refusal rules in one precedence order (`Rule::ORDER`), each declaring the points it applies at; read extracted `Facts`, never bytes                                                                                                                                          | unit ✓ + e2e ✓ |
| `refusal`                          | `Refusal`: every gateway-made refusal as one closed type (status, type, message, compile-time body, metric label, `Retry-After`), carried through pingora as an error's cause                                                                                                         | unit ✓ + e2e ✓ |
| `unpriced`                         | Managed-request refusal (400, before the body goes upstream) of features a provider bills outside metered usage (`code_interpreter`, `image_generation`, …) and stored-object references (`file_search`, `file_id`, `prompt`); BYO never checked                                      | unit ✓ + e2e ✓ |
| `terminal`                         | Whether the bytes sent to a client end with the stream's terminal event (`[DONE]`, `message_stop`, `response.completed`)                                                                                                                                                              | unit ✓ + e2e ✓ |
| `id_map`                           | Fixed open-addressing id → u8 table the deny and allowance sets update in place (O(batch), no copy); grows by republishing a copy on `Full`                                                                                                                                           | unit ✓         |
| `deny`                             | Sparse deny-set, default-allow, reason → HTTP status                                                                                                                                                                                                                                  | unit ✓         |
| `allowance`                        | Sparse remaining-ok / exhausted set; fail-closed until seeded (503); 402 when exhausted                                                                                                                                                                                               | unit ✓ + e2e ✓ |
| `capture`                          | Sparse capture-set (default-off) + head-bounded `CaptureBufs` and 1-in-N sampling                                                                                                                                                                                                     | unit ✓ + e2e ✓ |
| `retry`                            | `retry::decide`: whether a failed attempt is retried and how (`Retry`, `RelayRetry`); never resends a body the provider may have unless it proved it unprocessed                                                                                                                      | unit ✓ + e2e ✓ |
| `remedy`                           | Provider-account remedies in a managed error: the neutral rewrite (D174, D196) and the structured out-of-credit verdict that cools a key (D180, D200)                                                                                                                                 | unit ✓ + e2e ✓ |
| `capture_sink`                     | Bounded (lines and bytes), lossy writer for `ai.payload` and diagnostics — drops on a full queue so a stalled log sink can't backpressure                                                                                                                                             | unit ✓, e2e ✓  |
| `usage_file`                       | Blocking, lossless `ai.usage` writer to hourly `.jsonl` files (`AI_USAGE_DIR`): rotation, 48 h retention, 1 s fdatasync, one writer per file                                                                                                                                          | unit ✓, e2e ✓  |
| `control`                          | `x-beyond-*` header parse/validate; metadata canonicalized and re-serialized; catalog walk permute (`order` / `only` / `split`)                                                                                                                                                       | unit ✓ + e2e ✓ |
| `translate`                        | Chat Completions ↔ Messages ↔ Responses mapping for a catalog endpoint mismatch; SSE event-by-event                                                                                                                                                                                   | unit ✓ + e2e ✓ |
| `translate/wire`                   | Exact-text tool arguments (`RAW_JSON_KEY`, `Exact`, `parse_body`), `parse_arguments`, and the small value helpers every mapping shares                                                                                                                                                | unit ✓         |
| `translate/errors`                 | The error envelope: an upstream's error body reshaped into the client's wire                                                                                                                                                                                                          | unit ✓ + e2e ✓ |
| `translate/request`                | Request mappings, one file per direction                                                                                                                                                                                                                                              | unit ✓ + e2e ✓ |
| `translate/request/to_messages`    | Chat Completions → Messages request                                                                                                                                                                                                                                                   | unit ✓ + e2e ✓ |
| `translate/request/from_messages`  | Messages → Chat Completions request                                                                                                                                                                                                                                                   | unit ✓ + e2e ✓ |
| `translate/request/to_responses`   | Chat Completions → Responses request                                                                                                                                                                                                                                                  | unit ✓ + e2e ✓ |
| `translate/request/from_responses` | Responses → Chat Completions request                                                                                                                                                                                                                                                  | unit ✓ + e2e ✓ |
| `translate/response`               | Response JSON mappings                                                                                                                                                                                                                                                                | unit ✓ + e2e ✓ |
| `translate/response/chat_messages` | Chat Completions ↔ Messages response JSON                                                                                                                                                                                                                                             | unit ✓ + e2e ✓ |
| `translate/response/responses`     | Responses ↔ Chat Completions response JSON                                                                                                                                                                                                                                            | unit ✓ + e2e ✓ |
| `translate/same_wire`              | Byte-span edits on a same-wire body: `responses_session_field`, `store_false`, `strip_item_references`, `force_stream`, `developer_as_system`, `fit_tools_to_thinking`, `strip_gateway_reasoning`                                                                                     | unit ✓ + e2e ✓ |
| `translate/tools`                  | `ToolNames` and the tool and tool-choice mappers                                                                                                                                                                                                                                      | unit ✓ + e2e ✓ |
| `translate/parts`                  | Image, file and content-part converters; `is_forwardable_url`                                                                                                                                                                                                                         | unit ✓ + e2e ✓ |
| `translate/model`                  | `ClaudeModel` and `OpenAiModel`: what an upstream model id accepts                                                                                                                                                                                                                    | unit ✓         |
| `translate/thinking`               | Effort and budget mappings and the thinking blocks that cross the wires                                                                                                                                                                                                               | unit ✓ + e2e ✓ |
| `translate/stop`                   | Stop reasons and finish states between the wires                                                                                                                                                                                                                                      | unit ✓         |
| `translate/usage_map`              | Usage counts as each wire reports them                                                                                                                                                                                                                                                | unit ✓         |
| `translate/stream`                 | `SseBridge`, `ChatIdentity` and the SSE framing                                                                                                                                                                                                                                       | unit ✓ + e2e ✓ |
| `translate/stream/ant_to_oai`      | Messages events → Chat Completions chunks                                                                                                                                                                                                                                             | unit ✓ + e2e ✓ |
| `translate/stream/resp_to_oai`     | Responses events → Chat Completions chunks                                                                                                                                                                                                                                            | unit ✓ + e2e ✓ |
| `translate/stream/tool_calls`      | Chat Completions tool-call chunks gathered by call                                                                                                                                                                                                                                    | unit ✓ + e2e ✓ |
| `translate/stream/oai_to_ant`      | Chat Completions chunks → Messages events                                                                                                                                                                                                                                             | unit ✓ + e2e ✓ |
| `translate/stream/oai_to_resp`     | Chat Completions chunks → Responses events                                                                                                                                                                                                                                            | unit ✓ + e2e ✓ |
| `translate/mutation_gaps`          | Behaviors a mutation-testing pass found no test constraining                                                                                                                                                                                                                          | unit ✓         |
| `pin`                              | Computed session pin: the order of a managed default walk; a pure function of the caller and the row                                                                                                                                                                                  | unit ✓ + e2e ✓ |
| `cache`                            | Per-pod exact-match response store (TTL + max entries + max bytes/entry); tap, never a buffer; miss does not consult Redis                                                                                                                                                            | unit ✓ + e2e ✓ |
| `concurrency`                      | Per-tenant in-flight cap (`tenant_max_in_flight`): sharded, sparse, exact counters; the overspend bound                                                                                                                                                                               | unit ✓ + e2e ✓ |
| `deadline`                         | Request deadline clock (`request_max_secs`): a coarse clock a ticker thread advances each second; a per-chunk check is one atomic load                                                                                                                                                | unit ✓ + e2e ✓ |
| `drain`                            | Drain-on-cancel: arms pingora's keep-reading-after-a-downstream-error path (cache `Bypass` on a no-op storage) so a cancelled stream settles to the vendor's usage                                                                                                                    | unit ✓ + e2e ✓ |
| `ratelimit`                        | Two-tier guardrail: per-credential (count-min sketch, fixed memory, no GC) + global BYO (one atomic)                                                                                                                                                                                  | unit ✓         |
| `circuit_breaker`                  | Per-provider lock-free breaker (packed `AtomicU64`, windowed policy) — trips on 5xx/connect, not 429                                                                                                                                                                                  | unit ✓ + e2e ✓ |
| `state`                            | Keyring + provider registry + watched deny-/allowance-/capture-sets (ArcSwap) + TTL DNS cache (all addresses, serve-stale)                                                                                                                                                            | unit ✓         |
| `store_watch`                      | Generic `WatchedSet` driver — gap-free seeding + delta watch, instantiated per set                                                                                                                                                                                                    | unit ✓ + e2e ✓ |
| `live_keys`                        | Live signing keyring: Ed25519 public keys from KV `signing_key.{kid}`, unioned with config keys; bounded at `MAX_SIGNING_KEYS`                                                                                                                                                        | unit ✓         |
| `config`                           | Figment config; build keyring; pool keys / authorities by provider name                                                                                                                                                                                                               | unit ✓         |
| `secret`                           | Redacting, zeroize-on-drop `Secret<T>` newtype for pool keys and NATS creds                                                                                                                                                                                                           | unit ✓         |
| `signed_id`                        | Tenant-bound Responses ids: provider ids HMAC-signed for the tenant out, verified and stripped in; no state; `SignerError` for bad id signing keys                                                                                                                                    | unit ✓ + e2e ✓ |
| `admin`                            | `ServeHttp` on the metrics listener: `/livez`, `/readyz`, `/metrics`                                                                                                                                                                                                                  | unit ✓ + e2e ✓ |
| `metrics`                          | Prometheus counter/histogram/gauge registration and update helpers                                                                                                                                                                                                                    | unit ✓         |
| `doctor`                           | Boot-time diagnostics (`gateway doctor`)                                                                                                                                                                                                                                              | unit ✓         |
| `error`                            | `GatewayError` (`Config` / `Store` / `Dns` with its `io::Error` source) and `ConfigError`, one variant per boot check; each message is operator-facing text, kept verbatim                                                                                                            | unit ✓         |
| `lib`                              | Library root: modules crate-private; re-exports what `main` wires, hidden `__test` / `__bench` facades for dev targets; test-only clippy allowances                                                                                                                                   | compile ✓      |
| `main`                             | CLI (`run` / `doctor`), rustls init, config load, Pingora server + proxy/watchers/admin bootstrap                                                                                                                                                                                     | compile ✓      |

---

## Verification

- **Unit (`cargo test --lib`):** key, route, peek, usage, deny, allowance, secret, config, cache, control,
  pin, translate. `clippy --all-targets -D warnings` clean. The response side of translate
  (`src/translate/response_tests.rs`) feeds every stream whole, byte by byte and in 7-byte chunks
  and requires the same events from each, and rebuilds client state the way the OpenAI and
  Anthropic SDKs accumulate it (tool calls by `index`, blocks by `content[index]`, the Responses
  item lifecycle, and openai-python's `accumulate_delta` for the message a Chat client echoes on
  its next turn).
- **Loom models (`mise run test:loom`, weekly in `deep.yml`):** `circuit_breaker.rs` and
  `concurrency.rs` take their atomics and mutex from `crate::sync`, which is loom's under
  `--cfg beyond_loom` and std's otherwise. The `loom_models` modules explore every interleaving
  (preemptions bounded at 3) of 2-3 threads: concurrent failures are never lost and trip the breaker;
  half-open admits exactly its configured probes; a probe's success racing a failure leaves the
  breaker closed or open; released probe permits all come back; a tenant never holds more than its
  ceiling and a release loses no slot; the body budget never over-reserves and a release returns
  exactly what was reserved. The cfg is `beyond_loom`, not `loom`, because a global `--cfg loom`
  also switches on `event-listener`'s loom path and breaks the build. The existing unit tests are
  gated `not(beyond_loom)` (their static-atomic clocks are not loom-compatible). Not a PR check: the
  models run in seconds, but the cfg forces a cold rebuild of the dependency tree (about 3 minutes).
- **Property tests (`tests/props_*.rs`):** generated, adversarial inputs instead of examples —
  arbitrary unicode and escapes, nested tool arguments with boundary numbers, every content kind,
  SSE framed with CRLF, comments, multi-line data and cut at any byte, errors and truncation at
  any event. They check that `SseBridge` never panics and always hands each client a well-formed
  stream of its own dialect (block nesting, the Responses item lifecycle and `sequence_number`,
  Chat `[DONE]`), whatever the upstream sent; that chunking never changes the client's bytes; that
  text, tool calls and signed thinking survive every pairing, request and response, and back;
  that the usage a translated client is shown equals what `usage.rs` bills for the same upstream
  bytes, stream and not; that `peek`'s scans agree with serde_json (the provider's reading, last
  duplicate wins) on `model`, `stream`, `stream_options` and the output limits, and that every
  `peek` walker (the streaming and buffered scans, the span reads and edits) answers exactly as
  the copy of it kept from before it shared one lexer, on valid, broken and truncated bodies fed
  whole, byte by byte and cut at random (`tests/props_lex.rs`, oracle in
  `tests/props_support/old_peek.rs`; `ArgsEnd` the same way in `translate/response_tests.rs`);
  that no field that changes the answer is silently dropped; that the route tables classify any path as
  documented; and that a signed Responses id round-trips for its tenant, never verifies for another
  or after any one-byte change, and is rewritten exactly where it appears in a request body or a
  stream cut anywhere (`tests/props_signed_id.rs`). Each property runs `PROPTEST_CASES` cases (default 2000), stopped after
  `PROPS_SECS` (default 60); the weekly deep job (`.github/workflows/deep.yml`, nextest profile
  `deep`) runs 100,000 each with the box raised so all of them run. A failure prints the
  `PROPS_SEED` that replays it. Every
  counterexample that was a real defect is a named regression in `tests/props_regressions.rs`
  (and `tests/billing_streams.rs` for the metering bypass); the generators skip that exact shape,
  naming the defect, until it is fixed.
- **Fuzzing (`crates/gateway/fuzz/`, cargo-fuzz / libFuzzer):** the property tests generate
  structured inputs; the fuzz targets feed raw bytes, steered by coverage, to the parsers that read
  request and response bytes. Release builds check overflow and a panic aborts a worker, so a panic
  reachable from bytes is a denial of service. Targets (each asserts no panic, plus an invariant
  already proven by a property where one is cheap): `lex` (`unescape` agrees with serde_json),
  `peek` (every span and injection point is inside the body; scanners fed in fuzzer-chosen
  chunks), `usage` (the billing parsers, body and SSE stream, whole and split), `translate`
  (`response_json_status`, `SseBridge` chunked at fuzzer-chosen boundaries, and `request`, over
  every dialect pairing), `key` (`Keyring::verify_at` on arbitrary token strings against the
  contract-vector ring) and `signed_id` (`Signer::verify`, `unsign_request`, and `Relay::feed`
  chunked). They reach the code through the `__test` seam the integration tests already use, so
  nothing is added to the release binary. Seeds are committed under `fuzz/corpus/<target>/`. Run one
  with `mise run fuzz -- <target> [secs]` (a pinned nightly is installed on first use); a crash is
  written to `fuzz/artifacts/<target>/`, replay it with `cargo +nightly-2026-04-01 fuzz run <target>
  <file>` in `crates/gateway/fuzz`, minimize it with `cargo fuzz tmin`, and add it as a regression
  test. The weekly deep job runs every target for 10 minutes and uploads the artifacts of a crash.
- **Tenant-bound Responses ids end to end (`tests/signed_ids.rs`):** tenant A's response, item and
  conversation ids, used by tenant B in each position (signed, or stripped to OpenAI's id), are a
  400 naming the field with zero upstream hits, and a full item carrying A's id reaches OpenAI
  without it (D230, D231);
  A's own ids round-trip and the upstream gets OpenAI's; JSON bodies and every SSE event are signed
  consistently; BYO is relayed byte for byte; an id from before a rotation verifies and one from a
  removed key does not; a tampered id is refused; no key is a 503 before any upstream; the
  `/{provider}` route, a large body and `/v1/responses/compact` are bound the same way; and rows
  with no store (Claude, grok) are untouched, D145 and D175 included.
- **Translated responses end to end (`tests/translate_response.rs`):** through the real proxy with
  provider-shaped fixtures — the full Responses stream for a Claude and a GPT row, a custom tool
  call reaching a Responses client, an OpenRouter thinking signature reaching a Messages client on
  failover, cache-inclusive `prompt_tokens`, truncation as `incomplete`, a Bedrock-shaped 400, an
  OpenRouter provider error and mid-stream failure keeping their message, a stream cut before its
  end reaching the client as an error, and `accept-encoding: identity` on every managed upstream
  request. `tests/translate_request.rs` reads what the upstream received, including a Chat
  client's next turn built from what the gateway streamed it and signed thinking bound for
  OpenRouter as `reasoning_details`.
- **End-to-end (`tests/e2e.rs`, `mise run test:integration:rs`):** real `gateway` binary + real
  nats-server + mock upstream. Covers managed key-swap + passthrough fidelity + usage metering
  (OpenAI JSON + SSE, **Anthropic `/v1/messages`** with `x-api-key` swap + metering), **BYO
  passthrough** (raw token unchanged), the **virtual key in either inbound header** (`Bearer` or
  `x-api-key`), and deny-set propagation: spend (write `blackhole.{tenant}` → 402, delete → 200),
  **fraud** (→ 403), and **per-credential** (write `blackhole.key.{id}` → 402 for that `bai_v2`
  key only; a sibling key for the same tenant still serves; tenant deny then 402s both).
  **Allowance:** exhaust one `bai_v2` key (`allowance.key.{id}`) → 402 for that credential only
  (sibling still serves; no pool connect on 402); tenant exhaust 402s both; keyed deny still works;
  unready (NATS never seeded) 503s with `allowance_unavailable` and `mock.hits()==0`.
  Error/edge paths: **missing key → 401**, **oversized `Content-Length` →
  413**, **managed key for an unconfigured provider → 503**, **managed 429 key-walk** (two keys,
  first throttled, second serves; one key and an unreplayable body still relay 429 with
  `Retry-After`; BYO does not walk), **streaming tail wrap** (130 KiB, past
  the 64 KiB usage ring, before the usage chunk still meters), **deny-set fail-open** (kill NATS → stale set retained,
  auth still works), and **on-disk snapshot survival** (blackhole a tenant, restart with NATS down
  → the hold is still enforced from disk).
- **Model routing (`tests/model_routing.rs`):** the `/auto` route and managed `/v1` catalog walk
  end-to-end against two mocks with different mounts, pool keys, and model ids. Covers primary
  routing, **failover on a refused connection** (asserting the fallback's mount, its pool key, and
  its spelling of the model — the key assertion, since forwarding the primary's key would be a
  credential leak rather than a failed request), the breaker ledger (the abandoned candidate's
  breaker opens while the fallback keeps serving), missing/unknown model → 404 (named), Chat
  Completions ↔ Messages **translate** (OpenAI body + `claude-opus-4-8` on `/v1/chat/completions`
  reaches Anthropic `/v1/messages` with the pool key; client SSE is `chat.completion.chunk`;
  `ai.usage` has non-zero Anthropic tokens including cache/reasoning from the upstream parser;
  `cache_control` / `reasoning_effort` reach Anthropic fields and thinking blocks reappear on the
  client stream; the reverse with a GPT id on `/v1/messages`; same-wire walks still byte-relay;
  `/{provider}` still 400s a Claude body to OpenAI; `/v1/embeddings` with a Claude or GPT row, and a
  chat body against an embeddings row, are wire-mismatch 400s; `/v1/embeddings` on an embeddings
  row reaches `/v1/embeddings`, fails over to OpenRouter's path and id, and bills input tokens). **Mixed-wire rows:** Anthropic 5xx fails onto OpenRouter Chat Completions with
  a Chat Completions body spliced from the original client; billing dialect is the serving
  candidate. **Card-held walks** (`tests/catalog_capabilities.rs`, `tests/catalog_responses_arms.rs`):
  a JSON-schema output skips Bedrock, a PDF skips OpenRouter's grok-build-0.1, a grok one-shot
  reaches xAI's `/v1/responses` as `store: false`, and a Messages client with more than 128 tools
  on a GPT row walks its Responses arm. **Responses** (`tests/translate.rs`): a stock `/v1/responses` body with `store: false`
  and a GPT catalog id is translated onto Chat Completions; the same body with `claude-*` lands on
  Messages. Managed `/v1/responses` + `gpt-4o` + `previous_response_id` hits OpenAI `/v1/responses`
  with the field intact; Claude + `previous_response_id` is 400 naming the field, no upstream
  (`responses_session_field` classes a `conversation` the same way);
  `/{provider}/v1/responses` stays a relay. `ai.usage` still comes from the upstream parser. a managed `GET /v1/models` lists the keyed catalog (a BYO one relays to its provider), a candidate
  spelling is an alias, BYO on
  `/auto` → 400, BYO on `/v1` still forwarded, `/openai/…` ignoring the catalog, a stock SDK shape
  against `/v1` with only `model` in the body, the routing header never reaching an upstream,
  `ai.usage` naming the candidate that served, all-candidates-down, a
  **256 KiB body surviving a failover byte-for-byte**, a **429 walking keys not vendors**,
  provider-routed traffic being unaffected, **`x-beyond-order` hitting Bedrock's mount/key/id on
  an Anthropic-first row**, **`only` of an unkeyed provider → 503**, a junk walk header keeping
  catalog order and incrementing `ai_control_header_errors_total`, a **split over N requests
  hitting both primaries**.
- **Response cache (`tests/cache.rs`):** two identical managed `/v1` requests hit once upstream,
  the replayed body and status are byte-identical, a different tenant misses, `x-beyond-cache: off`
  always goes upstream and never fills, a 429-then-200 is still one cacheable client-body hash, and
  two candidate orders (default vs `x-beyond-order`) do not cross-hit. `ai_cache_scope{kind="process"}`
  is `1` — the cache is per-pod, not fleet-wide.
- **Cut short (`tests/cut_short.rs`):** a real stream cancelled mid-flight through the binary —
  OpenAI bills estimated input (the prompt text's pre-tokens) and one token per relayed delta; Anthropic keeps
  `message_start`'s exact input and estimates output; a base64 image does not inflate the input
  estimate; a stream that finishes is billed exactly, `usage_estimated=false`.
- **Tenant concurrency (`tests/tenant_concurrency.rs`):** at the ceiling a tenant gets a 429 without
  the provider being hit, another tenant is unaffected, the slot comes back on completion, and
  cancelled requests do not strand slots.
- **Cancellation (`tests/cancellation.rs`):** a client that gives up must not open the provider's
  breaker, and a genuinely broken provider still must. Verified non-vacuous — reverting the fix makes
  the first test fail.
- **Live smoke (`tests/smoke.rs`, `mise run test:smoke`):** the real `gateway` binary against the
  **real** provider hosts over TLS, one per pool-keyed provider (every one in `known_providers()`
  except `openai-codex`, whose subscription token is not an API key), plus Responses usage
  metering, every catalog row and candidate (`catalog_rows_are_servable`) and a real catalog
  failover. Each runs the **managed** path: the real key is the gateway's pool key and the client
  presents a minted `bai_…` key, so it proves verify → deny-check → pool-key swap, real TLS/SNI,
  and the base-path rewrite landing on a live mount (200, not 404). Every test is `#[ignore]` and
  skips unless its provider's API key env var is set — CI stays hermetic; you only hit providers
  you have keys for.

---

## Benchmarking

Two harnesses, mirroring the unit/e2e split of the tests. The framing is **Theory of Constraints**:
a proxy's steady-state constraint is upstream I/O, not gateway CPU. The benches **prove the
gateway's added cost is negligible and bounded** — i.e. it never becomes the constraint.

- **Unit micro (`benches/unit.rs`, `mise run bench:unit`) — `divan`.** Times IO-free hot paths and
  measures allocations natively (divan's `AllocProfiler` reports alloc/dealloc/grow count + bytes
  beside ns/iter, no `unsafe` needed). Coverage: `key` verify/mint; `peek::ModelScanner` over
  0/4KB/256KB bodies with `model` placed last (worst case); `usage` parsers; `route`; `deny`
  (`parse_key`/`parse_reason` off-path + `reason()` on-path); `allowance::reason_for` (v1 and v2,
  miss and hit, empty and 1M entries); `ratelimit::check` (managed tier only vs. BYO which runs
  both tiers) — single-threaded/hot-cache _and_ `check_flood_*`, which charges 65536 distinct
  credentials from 1 and 16 threads over ≥ 2 window rotations, plus `rotate_window`, which prices
  the window rotation on its own; `pin::order` (a pinned default walk);
  `cache::key` over 0/4KB/64KB/256KB plus `ResponseCache::get` miss, hit, and a 16-thread shared
  hit; `translate` request and response (chat ↔ messages, including a 64KB body) and one SSE
  `text_delta`; `signed_id` sign / verify, one SSE event of each shape a Responses stream sends, and
  a request body's check-and-strip.

  Left unbenched on purpose. The open and half-open breaker are the failure path; the closed
  `allow` is what every request pays, and it is already measured. A hung failover waits out
  `connect_timeout_secs` — that number is configuration, not gateway CPU, and the instant-refuse
  case below already isolates the walk. The H2-vs-H1 and worker-thread sweeps stay on a small body
  so they measure protocol and cores; body-sized work is the unit benches plus
  `managed_large_anthropic_sse_throughput`.

  What the alloc numbers assert:
  | Operation                          | Cost                                | Allocations                   | Claim verified                   |
  | ---------------------------------- | ----------------------------------- | ----------------------------- | -------------------------------- |
  | `key/verify`                       | ~26µs                               | 0                             | Stack-only Ed25519 decode        |
  | `peek/ModelScanner`                | ~0.2µs at 4 KiB, ~3.6µs at 256 KiB  | 1 (independent of body size)  | O(1) memory                      |
  | `route`                            | ~ns                                 | 0                             | —                                |
  | `deny::reason`                     | ~0.3–2ns                            | 0, flat 0→1M entries          | O(1) lookup, O(denied) memory    |
  | `allowance::reason_for`            | ~1.3–3.3ns                          | 0, flat 0→1M entries          | Same claim; v2 probes two maps   |
  | `pin::order`                       | ~130–140ns                          | 0                             | No state, no lock                |
  | `ratelimit::check`                 | ~70ns; ~130–190ns at 16 threads     | 0                             | Fixed-memory, no per-key state   |
  | `ratelimit` rotation               | ~81µs                               | 0                             | Once per window, not per request |
  | `cache::key` (cache on)            | ~9µs at 64 KiB, ~35µs at 256 KiB    | 0                             | Two ahash passes, ~7 GB/s        |
  | `ResponseCache::get` hit           | ~130ns; ~450ns median at 16 threads | 4 × 55 B, flat at 64 KiB body | `Bytes` clone, not a body copy   |
  | `translate` request, chat→messages | ~2µs small, ~34µs at 64 KiB         | ~46 allocs (serde DOM, freed) | Once per cross-wire request      |
  | `translate` SSE `text_delta`       | ~1.4µs                              | ~38 allocs / ~6 KiB           | Per event, not per request       |
  | `signed_id` sign / verify          | ~250ns                              | 1 (the output string)         | One HMAC-SHA256 (ring)           |
  | `signed_id` SSE delta event        | ~265ns (~40ns with no id in it)     | 1 (the relayed chunk)         | Memo hit: no HMAC per delta      |
  | `signed_id` `response.completed`   | ~810ns at 1.7 KiB                   | 1                             | One root walk, span edits        |
  | `signed_id` request check + strip  | ~5.3µs, 20 items / 11 ids           | 25 / ~4.6 KiB                 | Once per Responses request       |

  Fastest sample from one full `divan` run. Ratios against `key/verify` on that run are the claim;
  absolute µs move with the host.

  **Headline: on the always-on path, `key/verify` ≈ 26µs is still ~100–1000× deny, allowance, the pin,
  and the rate-limit check.** That is why the rate guardrail sits before verify in
  `proxy::request_filter`. Cross-wire translate and an enabled response-cache fingerprint are the
  exceptions, and both are off the path a same-wire request with the default config pays. The SSE
  bridge is the one that adds up: ~1.4µs and ~38 allocations **per event**. A long translated
  stream pays that once a token, which is still small next to provider time-to-first-byte, and it
  is the first hot path in this suite that allocates per event rather than per request. The
  tenant binding on a GPT row's Responses stream (`signed_id`) is a fifth of that: one allocation
  and ~265ns per event that names an id, ~40ns for one that does not.

- **End-to-end (`benches/e2e.rs`, `mise run bench:e2e`) — `criterion`.** Real `gateway` binary
  - real nats-server + mock upstream (reuses `tests/common`). Latency group:
    `reject_missing_key_latency` (401, short-circuit before any upstream connection — transport floor),
    `byo_json_latency` (BYO relay: no verify, no key swap), `managed_json_latency` (verify + deny + key swap),
    `managed_sse_latency` (a 3-line stream), `managed_large_sse_latency` and
    `managed_large_anthropic_sse_latency` (streams big enough to wrap the response tail, the
    Anthropic one splitting usage across head and tail), `managed_large_body_latency` /
    `byo_large_body_latency` (60 KiB, `model` last, under the 64 KiB replay cap), and the model route
    (`auto_json_latency`, `auto_large_body_latency`, `auto_failover_latency`). Throughput at 32
    in-flight for both a tiny JSON body and the large Anthropic stream. Then
    `e2e_concurrency` (HTTP/2 vs HTTP/1.1 to the upstream at 1/8/32/128/512) and
    `e2e_worker_threads` (1 worker vs one per core, same sweep).

  On one host the four small cases landed in ~110–120µs. A later run of the same harness did not:
  BYO ~73µs, reject ~103µs, managed and `/auto` ~113µs, a 60 KiB body ~149µs managed / ~105µs BYO.
  The managed−BYO gap is on the order of `key/verify`, which a noisy loopback floor can hide. This
  harness still cannot resolve anything at nanosecond scale (that's the unit bench). Its value:
  catching gross regressions (a buffering mistake, a dropped connection pool, an O(n) path added
  would move the band by far more than the run-to-run jitter) and saved-baseline RPS trend via
  `--save-baseline`. At 32 in flight the same later run did ~25k req/s of tiny JSON and ~6k req/s
  of the large Anthropic stream. Four workers against one roughly doubled throughput by concurrency
  128 (~31k vs ~15k req/s) and did not differ at concurrency 1. HTTP/2 to the upstream did not beat
  HTTP/1.1 at any point in the sweep on that loopback mock.

  **The model route (`/auto`) costs nothing measurable.** Paired runs against the provider-routed
  path: `managed_json` 107.85 / 108.84 / 108.68 µs vs `auto_json` 107.19 / 108.65 / 108.67 µs — a
  mean delta of −0.3 µs, i.e. `/auto` measured marginally _faster_, which is noise. At 64 KiB the
  two are likewise level (`managed_large_body` 155.23 µs vs `auto_large_body` 155.75 µs) **despite**
  `/auto` buffering the whole body where the path-routed request streams it: a 64 KiB memcpy into a
  pre-sized `Vec` disappears into the network cost, and the `model` splice is a no-op whenever the
  candidate spells the model the way the catalog names it, which the primary candidate usually does.
  A single first run showed `auto_json` +2.26 µs and it did not survive repetition — see the
  paragraph below, which exists because of exactly that.

  **`auto_failover_latency` (~110.6 µs, +2.5 µs) measures the mechanism, not an outage.** Its dead
  primary is an unbound port, so the connect is refused instantly. In production a provider that has
  gone away usually does not refuse — it hangs, and the client pays up to `connect_timeout_secs`
  before the next candidate is tried. The candidate walk itself is microseconds; the wait is
  whatever the failed connect costs, and that is the number to quote to anyone asking what failover
  feels like.

  **Read criterion's verdict on this harness with care below ~3%.** Its p-value models within-run
  sampling noise, not run-to-run drift, and there is plenty of the latter here. Measured directly:
  three consecutive runs of _identical_ code against one saved baseline reported +2.18% ("regressed",
  p=0.00), +0.53% ("no change", p=0.40), and +1.90% ("regressed", p=0.00) — and the run with the
  _highest_ absolute time was the one that reported the smallest delta. So a single flagged run is a
  prompt to re-measure, not a finding. Treat a change as real only if it reproduces across runs, and
  ideally only with a mechanism to point at: the `ModelRouting` boxing was accepted on a +2.31% and
  +2.80% pair _plus_ a 368→432-byte struct measurement that explained why streaming was hit and
  non-streaming was not. For anything at ns scale, use the unit bench — that is what it is for.

`mise run bench` runs both.

### TLS listener

When `tls_listen` is set, the proxy service gets a second endpoint through Pingora's rustls listener (`add_tls_with_settings`), beside the plaintext one. Both feed the same `AiProxy`, so request handling, rate limits, metrics and `ai.usage` billing rows are identical whichever listener a request arrived on. The gateway reads no `X-Forwarded-*` header and sets none, so termination changes nothing there. The certificate is validated in `AiConfig::validate` (so `doctor` and `run` both reject a bad setup before any listener binds), because Pingora's own build panics on a bad file.
