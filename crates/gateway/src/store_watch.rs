//! slipstream control-plane watchers — the gateway's **only** use of NATS.
//!
//! Seeds a sparse per-tenant set at boot, then streams deltas. Deny and capture **fail-open**: a
//! NATS blip keeps the last-known set (we never clear), so an outage degrades to a stale set, not
//! "reject everything". **Allowance is fail-closed until the first successful scan or snapshot**
//! (an empty scan is remaining-ok): a managed request 402s while that set is unread. After seed,
//! a NATS blip keeps the last-known allowance the same way deny does. Auth and pool/signing keys
//! come from config, so they're unaffected by NATS being down.
//!
//! Four sets are watched, all sparse, differing in prefix, payload, and fail direction: the
//! **deny-set** (`blackhole.`, enforcement — `blackhole.{tenant}` and `blackhole.key.{id}` share
//! this one watcher), the **allowance-set** (`allowance.`, quota bit — `allowance.{tenant}` and
//! `allowance.key.{id}`), the **capture-set** (`aicapture.`, payload logging), and the **signing
//! keys** (`signing_key.{kid}`, the live half of the keyring; see `live_keys`). `blackhole.kid.{kid}`
//! rides the deny-set's watcher: it distrusts a signing key id.
//! The seed → watch → batch-apply → reconnect loop below is written **once**, over the [`WatchedSet`]
//! trait, and instantiated per set. That loop carries several non-obvious correctness properties —
//! `is_resumable`'s revision-0 trap, the scan→subscribe race, batched `rcu`, backoff crediting — and
//! a copied second version would be a standing invitation for the sets to drift apart. Each set gets
//! its own [`WatcherService`] (hence its own NATS connection, cursor, and reconnect loop), so a
//! capture-set problem cannot disturb deny or allowance enforcement.
//!
//! Seeding has two modes, chosen by `config.snapshot_path`:
//!
//! - **Unset (ephemeral, e.g. Fargate):** scan `blackhole.*` from NATS on first connect. The resume
//!   revision is kept *in memory* across reconnects, so a NATS blip resumes the watch from where it
//!   left off (gap-free) rather than re-scanning.
//! - **Set (edge/tunnel, durable disk):** load slipstream's on-disk snapshot (entries + a saved
//!   watch cursor), seed from it, and resume the watch from that cursor — a restart skips the scan
//!   and enforces immediately, even before NATS reconnects. Every applied delta is appended back to
//!   the snapshot so the file tracks the live set.
//!
//! Either way the watch *tries* to resume from a **revision** (`watch_prefix_from`) rather than a
//! bare `watch_prefix`: the latter uses NATS `DeliverPolicy::New` (no replay), so a deny entry
//! written in the window between seeding and the subscription attaching would be silently lost.
//! Resuming from the seeded revision closes that window with no gap and no double-apply (it starts
//! strictly after the seeded revision).
//!
//! The one seed that yields *no* resume point is an empty scan: its baseline is revision 0, and
//! slipstream honours a cursor only when `rev > 0` — at 0 `watch_prefix_from` quietly degrades to
//! `watch_prefix`, i.e. `DeliverPolicy::New`. We can't stop that degradation, so we refuse to treat
//! it as seeded (see `is_resumable`): the watch runs replay-less for this connection, and the *next*
//! connect rescans instead of latching a replay-less watch for the life of the process. Same for
//! `CursorExpired` (the backend compacted past the cursor) or `ForeignCursor` (the bucket was recreated) — we drop back to a fresh scan, which
//! re-establishes a valid baseline.
//!
//! Runs as a Pingora `BackgroundService` so the NATS client is created on the serving runtime
//! (async-nats ties its tasks to the runtime it's built on; connecting earlier would break it).

use crate::allowance::{self, AllowanceSet};
use crate::capture::{self, CaptureSet};
use crate::deny::{self, DenyReason, DenySet, DenyTarget};
use crate::id_map::Full;
use crate::live_keys::{self, LiveKeys};
use crate::state::GatewayState;
use arc_swap::ArcSwap;
use async_trait::async_trait;
use pingora_core::server::ShutdownWatch;
use pingora_core::services::background::BackgroundService;
use prometheus::{IntCounter, IntGauge};
use std::collections::HashMap;
use std::marker::PhantomData;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use store::snapshot::{SnapshotError, SnapshotWriter};
use store::{
    Connection, KvEntry, KvError, KvStore, KvUpdate, NatsConnection, NatsConnectionConfig,
    StoreConfig, WatchCursor,
};
use tokio::time::Instant;
use tracing::{error, info, warn};

/// A set watched from the store (deny, allowance, capture): read lock-free by the request path,
/// and changed only by its watcher in this module, the one writer the set has. The `ArcSwap` is
/// private to this module, so no other code can publish a set. A seed or rescan replaces the whole
/// set atomically through it; the large sets then take batches in place (see [`apply_batch`]).
pub struct Watched<T>(ArcSwap<T>);

impl<T> Watched<T> {
    /// A set no watcher has published to yet.
    pub fn new(set: T) -> Self {
        Self(ArcSwap::from_pointee(set))
    }

    /// The set as last published.
    pub fn load(&self) -> arc_swap::Guard<Arc<T>> {
        self.0.load()
    }

    /// Apply a batch to the published set **in place**, returning its new length. If the set has no
    /// room for it ([`Full`]), publish `grow(current)` with the batch applied instead: one O(set)
    /// copy, taken only when the set has outgrown its table. Re-applying the batch to the copy is
    /// safe because a batch is idempotent (last delta per id), and readers on the old set never see a
    /// state with a deny missing (inserts land before removals).
    fn apply_growing(
        &self,
        apply: impl Fn(&T) -> Result<(), Full>,
        grow: impl Fn(&T) -> T,
        len: impl Fn(&T) -> usize,
    ) -> usize {
        let cur = self.0.load();
        if apply(&cur).is_ok() {
            return len(&cur);
        }
        let mut next = grow(&cur);
        while apply(&next).is_err() {
            next = grow(&next);
        }
        let n = len(&next);
        self.0.store(Arc::new(next));
        n
    }

    /// Publish `f(current)` atomically (clone-on-write), returning the new set's length. O(set):
    /// only for sets that stay small.
    fn replace_with(&self, f: impl Fn(&T) -> T, len: impl Fn(&T) -> usize) -> usize {
        // `rcu` re-runs on contention and the run that wins is the last, so the length is the one
        // actually published. (`rcu` returns the *previous* value.)
        let mut count = 0usize;
        self.0.rcu(|cur| {
            let set = f(cur);
            count = len(&set);
            Arc::new(set)
        });
        count
    }
}

/// Depth of the channel the watch task feeds, and therefore the most deltas one `recv_many` can
/// drain into a batch — the queue is the batch, so there's nothing to gain from a second bound.
const WATCH_CHANNEL_CAPACITY: usize = 256;

/// Compact the on-disk snapshot once it grows past this many bytes of appended deltas. The deny-set
/// is low-churn, so this is rarely hit; it just bounds the log if a tenant flaps.
const SNAPSHOT_COMPACT_THRESHOLD: u64 = 1024 * 1024;

/// Reconnect backoff bounds: start at 1s, double to a 30s ceiling. Generous enough to stop log spam
/// during a long NATS outage, tight enough that recovery is near-immediate once it returns. The cap
/// doubles as the "was that connection productive?" threshold — see `ReconnectBackoff`.
const RECONNECT_BACKOFF_BASE: Duration = Duration::from_secs(1);
const RECONNECT_BACKOFF_MAX: Duration = Duration::from_secs(30);

/// Snapshot rebuild backoff after a failed write or rebuild: 1s doubling to a 60s ceiling. A rebuild
/// rewrites the whole (small, low-churn) file and fsyncs it, so on a disk that is still full or
/// erroring we don't want to repeat it every second; and 60s is the longest a recovered disk waits
/// before the file is current again. Same shape as [`RECONNECT_BACKOFF_BASE`], a longer ceiling
/// because a full volume clears on an operator's timescale, not a network blip's.
const SNAPSHOT_RETRY_BASE: Duration = Duration::from_secs(1);
const SNAPSHOT_RETRY_MAX: Duration = Duration::from_secs(60);

/// The most raw deltas (bytes of key + value, plus a fixed per-record overhead) a down snapshot
/// writer holds for replay. Memory is proportional to churn during the outage, never to set size:
/// the deny-set can be hundreds of MB, so no second copy of it is ever kept. Deny churn is a few
/// hundred bytes per update, so 64 MiB is days of outage at a heavy rate; past it replaying the
/// backlog is no cheaper than a fresh scan, so the backlog is dropped and the file is rebuilt from
/// NATS instead.
const SNAPSHOT_BACKLOG_MAX_BYTES: u64 = 64 * 1024 * 1024;

/// One watched control-plane set: which prefix it lives under, how to build it, and where to publish
/// it. Implemented once per set ([`Deny`], and the capture-set), then driven by [`watch_set`].
///
/// This exists so the seed → watch → batch-apply → reconnect loop is written **once**. Every method
/// here is a place the two sets genuinely differ; everything else about the loop — and in particular
/// every one of its subtle correctness properties — is shared by construction rather than by two
/// copies staying in sync.
///
/// Not object-safe (generic method, associated const), and deliberately so: each set is instantiated
/// statically at boot, so there's nothing to gain from dynamic dispatch on a path this cold.
pub trait WatchedSet: Send + Sync + 'static {
    /// The in-memory set this watcher publishes.
    type Set: Send + Sync + 'static;

    /// KV key prefix this set is scanned and watched under.
    const PREFIX: &'static str;

    /// Noun for this watcher's log lines ("deny-set", "allowance-set", "capture-set") — so an oncall
    /// reading a `"…watch exited; reconnecting"` line can tell which watcher it came from.
    const NOUN: &'static str;

    /// Build the set from scanned or snapshot-loaded entries, dropping any malformed key/value.
    ///
    /// `state` is threaded through because a set's *values* can depend on boot config — the
    /// capture-set resolves its per-tenant defaults from `AiConfig` — even though its keys never do.
    /// The deny-set ignores it.
    fn from_entries<'a>(
        state: &GatewayState,
        entries: impl Iterator<Item = &'a KvEntry>,
    ) -> Self::Set;

    /// Fold a batch of watched deltas into the published set and return its new cardinality. Per
    /// batch rather than per delta: see [`apply_batch`]. A set that can grow large (deny, allowance)
    /// is updated **in place**, O(batch); a small one (capture, signing keys) is cloned, changed and
    /// swapped with [`Watched::replace_with`], which is O(set) and fine at its size.
    fn apply_batch(state: &GatewayState, slot: &Watched<Self::Set>, updates: &[KvUpdate]) -> usize;

    /// Cardinality, for the size gauge and the seed log line.
    fn len(set: &Self::Set) -> usize;

    /// Where the live set is published for the request path to read.
    fn slot(state: &GatewayState) -> &Watched<Self::Set>;

    /// Publish the current cardinality to this set's own gauge.
    fn record_size(state: &GatewayState, len: usize);

    /// Publish this watcher's NATS connectivity to its **own** gauge.
    ///
    /// Per-set rather than shared: two independent watchers writing one `nats_connected` gauge would
    /// race, and the reading would mean "whichever reconnected most recently", which is exactly the
    /// wrong answer during the partial outage you'd be looking at it for.
    fn record_connected(state: &GatewayState, connected: bool);

    /// Path to this set's on-disk snapshot, or `None` to run snapshot-less.
    ///
    /// The snapshot exists so *enforcement* survives a cold start before NATS reconnects. A set that
    /// isn't enforcement (the capture-set) fails open — capture simply stays off until the first
    /// scan lands — so it has nothing to gain from durable seeding and returns `None`, which makes
    /// every snapshot path below inert without needing to special-case it.
    fn snapshot_path(state: &GatewayState) -> Option<String>;

    /// May a snapshot with **no cursor record** still seed this set at boot?
    ///
    /// Every writer puts the cursor *after* the data it covers (a rebuild after it has written every
    /// entry, a batch after its deltas), so a snapshot that carries a cursor — even the revision 0
    /// of an empty scan — reflects a complete read. One without a cursor does not: an in-place
    /// rebuild crashed midway would leave some `Put`s and no cursor. Which way that cuts depends on the
    /// set's fail direction:
    ///
    /// - **Fail-open** (deny): any surviving entry is strictly better than the empty set it would
    ///   otherwise boot with, so `true`.
    /// - **Fail-closed** (allowance): installing it would flip the set *ready* holding only part of
    ///   the exhausted tenants, serving the rest and turning `/readyz` 200. So `false`: the
    ///   set stays unseeded (503) until a snapshot with a cursor or a NATS scan.
    ///
    /// This is about *seeding*, not resuming: only an [`is_resumable`] cursor (revision > 0) skips
    /// the scan on connect, for every set.
    const SEED_FROM_CURSORLESS_SNAPSHOT: bool;
}

/// The deny-set: spend/fraud holds under `blackhole.{tenant}` and `blackhole.key.{id}`.
pub struct Deny;

impl WatchedSet for Deny {
    type Set = DenySet;

    const PREFIX: &'static str = "blackhole.";
    const NOUN: &'static str = "deny-set";
    const SEED_FROM_CURSORLESS_SNAPSHOT: bool = true;

    fn from_entries<'a>(
        _state: &GatewayState,
        entries: impl Iterator<Item = &'a KvEntry>,
    ) -> DenySet {
        denyset_from_entries(entries)
    }

    fn apply_batch(_state: &GatewayState, slot: &Watched<DenySet>, updates: &[KvUpdate]) -> usize {
        slot.apply_growing(
            |set| apply_batch(set, updates),
            |set| set.grown(updates.len()),
            DenySet::len,
        )
    }

    fn len(set: &DenySet) -> usize {
        set.len()
    }

    fn slot(state: &GatewayState) -> &Watched<DenySet> {
        &state.deny
    }

    fn record_size(state: &GatewayState, len: usize) {
        state.metrics.deny_set_size.set(len as i64);
    }

    fn record_connected(state: &GatewayState, connected: bool) {
        state.metrics.nats_connected.set(i64::from(connected));
    }

    fn snapshot_path(state: &GatewayState) -> Option<String> {
        state.config.snapshot_path().clone()
    }
}

/// The capture-set: payload-logging opt-ins written by the control plane under `aicapture.{tenant}`.
pub struct Capture;

impl WatchedSet for Capture {
    type Set = CaptureSet;

    const PREFIX: &'static str = "aicapture.";
    const NOUN: &'static str = "capture-set";
    // Inert (no snapshot), and fail-open like deny if it ever gets one.
    const SEED_FROM_CURSORLESS_SNAPSHOT: bool = true;

    fn from_entries<'a>(
        state: &GatewayState,
        entries: impl Iterator<Item = &'a KvEntry>,
    ) -> CaptureSet {
        let defaults = state.capture_defaults;
        entries
            .filter_map(|e| {
                Some((
                    capture::parse_key(&e.key)?,
                    capture::parse_rule(&e.value, defaults),
                ))
            })
            .collect()
    }

    fn apply_batch(
        state: &GatewayState,
        slot: &Watched<CaptureSet>,
        updates: &[KvUpdate],
    ) -> usize {
        slot.replace_with(
            |cur| apply_capture_batch(state, cur, updates),
            CaptureSet::len,
        )
    }

    fn len(set: &CaptureSet) -> usize {
        set.len()
    }

    fn slot(state: &GatewayState) -> &Watched<CaptureSet> {
        &state.capture
    }

    fn record_size(state: &GatewayState, len: usize) {
        state.metrics.capture_set_size.set(len as i64);
    }

    fn record_connected(state: &GatewayState, connected: bool) {
        state
            .metrics
            .capture_nats_connected
            .set(i64::from(connected));
    }

    /// No snapshot. The deny-set keeps one so *enforcement* survives a cold start before NATS
    /// reconnects; capture is not enforcement, and "captured nothing for the first few seconds after
    /// a restart" is a non-event. Returning `None` makes every snapshot path in this module inert
    /// for this set without a single `if` anywhere else.
    fn snapshot_path(_state: &GatewayState) -> Option<String> {
        None
    }
}

/// Apply a batch of watched deltas to the capture-set (clone-on-write: the set is small).
fn apply_capture_batch(state: &GatewayState, cur: &CaptureSet, updates: &[KvUpdate]) -> CaptureSet {
    let defaults = state.capture_defaults;
    let mut set = cur.clone();
    for update in updates {
        match update {
            KvUpdate::Put(e) => {
                if let Some(t) = capture::parse_key(&e.key) {
                    set.insert(t, capture::parse_rule(&e.value, defaults));
                }
            }
            // Delete/Purge = capture off (explicit delete, or the TTL on a time-boxed
            // "capture tenant 42 for an hour" entry expiring).
            KvUpdate::Delete { key, .. } | KvUpdate::Purge { key, .. } => {
                if let Some(t) = capture::parse_key(key) {
                    set.remove(t);
                }
            }
        }
    }
    set
}

/// The allowance-set: exhausted tenants/keys under `allowance.{tenant}` and `allowance.key.{id}`.
///
/// Fail-closed until [`AllowanceSet::from_ready`] via a scan or snapshot. An empty scan is still a
/// successful read — remaining-ok for everyone — and is what flips `ai_allowance_ready`.
pub struct Allowance;

impl WatchedSet for Allowance {
    type Set = AllowanceSet;

    const PREFIX: &'static str = "allowance.";
    const NOUN: &'static str = "allowance-set";
    const SEED_FROM_CURSORLESS_SNAPSHOT: bool = false;

    fn from_entries<'a>(
        _state: &GatewayState,
        entries: impl Iterator<Item = &'a KvEntry>,
    ) -> AllowanceSet {
        allowanceset_from_entries(entries)
    }

    fn apply_batch(
        _state: &GatewayState,
        slot: &Watched<AllowanceSet>,
        updates: &[KvUpdate],
    ) -> usize {
        slot.apply_growing(
            |set| apply_allowance_batch(set, updates),
            |set| set.grown(updates.len()),
            AllowanceSet::len,
        )
    }

    fn len(set: &AllowanceSet) -> usize {
        set.len()
    }

    fn slot(state: &GatewayState) -> &Watched<AllowanceSet> {
        &state.allowance
    }

    fn record_size(state: &GatewayState, len: usize) {
        state.metrics.allowance_set_size.set(len as i64);
        // from_entries / apply_batch only run after a store read, so this is the ready flip.
        state.metrics.allowance_ready.set(1);
    }

    fn record_connected(state: &GatewayState, connected: bool) {
        state
            .metrics
            .allowance_nats_connected
            .set(i64::from(connected));
    }

    fn snapshot_path(state: &GatewayState) -> Option<String> {
        // Own file so a deny-set snapshot cannot be loaded as allowance (or vice versa).
        state
            .config
            .snapshot_path()
            .as_ref()
            .map(|p| format!("{p}.allowance"))
    }
}

/// The live signing keys: public keys under `signing_key.{kid}`, trusted alongside the config ring.
///
/// Not enforcement on its own (a missing key refuses, never admits), so a cursorless snapshot may
/// seed it. Its own snapshot file, like allowance, so one set's file is never read as another's.
pub struct SigningKeys;

impl WatchedSet for SigningKeys {
    type Set = LiveKeys;

    const PREFIX: &'static str = live_keys::PREFIX;
    const NOUN: &'static str = "signing-keys";
    const SEED_FROM_CURSORLESS_SNAPSHOT: bool = true;

    fn from_entries<'a>(
        _state: &GatewayState,
        entries: impl Iterator<Item = &'a KvEntry>,
    ) -> LiveKeys {
        livekeys_from_entries(entries)
    }

    fn apply_batch(_state: &GatewayState, slot: &Watched<LiveKeys>, updates: &[KvUpdate]) -> usize {
        slot.replace_with(|cur| apply_signing_keys_batch(cur, updates), LiveKeys::len)
    }

    fn len(set: &LiveKeys) -> usize {
        set.len()
    }

    fn slot(state: &GatewayState) -> &Watched<LiveKeys> {
        &state.live_keys
    }

    fn record_size(state: &GatewayState, len: usize) {
        state.metrics.signing_keys_live.set(len as i64);
        // Only runs after a store read (scan, snapshot or delta): the ready flip, like allowance.
        state.metrics.signing_keys_ready.set(1);
    }

    fn record_connected(state: &GatewayState, connected: bool) {
        state
            .metrics
            .signing_keys_nats_connected
            .set(i64::from(connected));
    }

    fn snapshot_path(state: &GatewayState) -> Option<String> {
        state
            .config
            .snapshot_path()
            .as_ref()
            .map(|p| format!("{p}.signing_keys"))
    }
}

/// Reconnect backoff for the watch loop: 1s doubling to a 30s cap. A fixed 2s retry hammered the log
/// at a constant rate through a long outage (minutes to hours), burying other signals during the very
/// incident an oncall is reading these logs for. The gateway serves correctly on the stale set
/// throughout — this is purely about log volume and not pointlessly spinning on a down NATS.
///
/// The rule that matters is *when* the delay resets. It resets only after a connection that proved
/// **productive** — one whose watch survived at least [`RECONNECT_BACKOFF_MAX`]. Resetting on a
/// successful `connect()` instead is a trap: NATS happily accepts
/// connections while the *watch* fails every single time — bucket missing, scan permission denied,
/// store hands back no watcher, consumer-create refused. Each iteration would reset the delay to
/// the base before `watch_deny` failed, undoing the doubling that follows, and the "backoff" would
/// pin itself at 1s: ~86k connects (TLS handshake + JetStream KV lookup + scan) and ~86k `warn!` lines a
/// day — exactly the log flood the backoff exists to prevent.
///
/// Kept as a tiny state machine so that rule is testable without a NATS server.
struct ReconnectBackoff(Duration);

impl ReconnectBackoff {
    fn new() -> Self {
        Self(RECONNECT_BACKOFF_BASE)
    }

    /// How long to wait before the next connect attempt.
    fn delay(&self) -> Duration {
        self.0
    }

    /// Double the delay, capped. Called after every attempt that didn't earn a reset.
    fn grow(&mut self) {
        self.0 = (self.0 * 2).min(RECONNECT_BACKOFF_MAX);
    }

    /// Credit a finished watch: a connection whose watch outlived the cap was doing real work
    /// (streaming deltas, or idling on a healthy subscription), so its successor starts fresh.
    /// Anything shorter is flapping, and flapping keeps backing off.
    fn credit(&mut self, watch_ran_for: Duration) {
        if watch_ran_for >= RECONNECT_BACKOFF_MAX {
            self.0 = RECONNECT_BACKOFF_BASE;
        }
    }
}

/// Drives one [`WatchedSet`] for the life of the process: seed, watch, reconnect.
///
/// One service per set, each with its own NATS connection and reconnect loop. The extra connection
/// is cheap next to the isolation it buys: a capture-set scan that keeps failing backs off on its
/// own schedule and cannot slow, stall, or reseed deny enforcement.
pub struct WatcherService<W: WatchedSet> {
    state: Arc<GatewayState>,
    _set: PhantomData<W>,
}

impl<W: WatchedSet> WatcherService<W> {
    pub fn new(state: Arc<GatewayState>) -> Self {
        Self {
            state,
            _set: PhantomData,
        }
    }
}

#[async_trait]
impl<W: WatchedSet> BackgroundService for WatcherService<W> {
    async fn start(&self, mut shutdown: ShutdownWatch) {
        // Resume position + on-disk snapshot writer persist across reconnects: a NATS blip resumes
        // the watch from `cursor` instead of re-scanning, and `seeded` stays true so we don't reseed.
        let mut cursor = WatchCursor::none();
        let mut sink: Option<SnapshotSink> = None;
        let mut seeded = false;

        if let Some(path) = W::snapshot_path(&self.state) {
            let path = PathBuf::from(path);
            // Snapshot I/O is synchronous (whole-file read/rewrite) — offload it so we never stall
            // the serving runtime this BackgroundService shares with the proxy.
            let load_path = path.clone();
            match tokio::task::spawn_blocking(move || store::snapshot::load(&load_path)).await {
                Ok(Ok(Some(snap))) => {
                    // A snapshot without a *resumable* cursor can't safely resume (a bare watch
                    // would race), so only treat it as seeded when it carries a real resume point;
                    // otherwise fall through to a NATS scan on connect. Note this must test
                    // `is_resumable`, not `!is_none()`: a snapshot checkpointed after an empty scan
                    // carries revision 0, which is a *present* cursor that slipstream still can't
                    // resume from.
                    //
                    // Separately, a fail-closed set must not go live from a snapshot that isn't
                    // proof of a complete read, i.e. one with no cursor record at all (see
                    // `SEED_FROM_CURSORLESS_SNAPSHOT`). Decide before installing anything:
                    // `record_size` is the allowance ready flip, so it is skipped too.
                    let resumable = is_resumable(&snap.cursor);
                    let complete = !snap.cursor.is_none();
                    if complete || W::SEED_FROM_CURSORLESS_SNAPSHOT {
                        let set = W::from_entries(&self.state, snap.entries.values());
                        let count = W::len(&set);
                        info!(
                            set = W::NOUN,
                            count, complete, resumable, "seeded from on-disk snapshot"
                        );
                        // Publish the set before the size: record_size flips readiness.
                        W::slot(&self.state).0.store(Arc::new(set));
                        W::record_size(&self.state, count);
                    } else {
                        warn!(
                            set = W::NOUN,
                            entries = snap.entries.len(),
                            "on-disk snapshot has no cursor (not a complete read); a \
                             fail-closed set stays unseeded until a NATS scan"
                        );
                    }
                    if resumable {
                        cursor = snap.cursor;
                        seeded = true;
                    }
                }
                Ok(Ok(None)) => info!("no on-disk snapshot yet; will seed from a NATS scan"),
                Ok(Err(e)) => warn!(error = %e, "snapshot load failed; will seed from a NATS scan"),
                Err(e) => warn!(error = %e, "snapshot load task panicked; seeding from NATS"),
            }
            sink = Some(SnapshotSink::open(&self.state, path, W::NOUN).await);
        }

        let mut backoff = ReconnectBackoff::new();
        loop {
            // Connect, but bail immediately if Pingora signals shutdown mid-connect (e.g. NATS is
            // down and `connect` is retrying its own backoff) rather than blocking teardown.
            let store = tokio::select! {
                _ = shutdown.changed() => {
                    info!(
                        set = W::NOUN,
                        in_flight = self.state.metrics.requests_in_flight.get(),
                        "shutdown signaled; watcher exiting"
                    );
                    return;
                }
                outcome = connect(&self.state) => match outcome {
                    Ok(store) => store,
                    Err(e) => {
                        W::record_connected(&self.state, false);
                        error!(error = %e, backoff_secs = backoff.delay().as_secs(), "slipstream connect failed; retrying");
                        // Reconnect backoff, also interruptible by shutdown.
                        tokio::select! {
                            _ = shutdown.changed() => return,
                            _ = tokio::time::sleep(backoff.delay()) => {
                                backoff.grow();
                                continue;
                            }
                        }
                    }
                },
            };

            W::record_connected(&self.state, true);
            info!(set = W::NOUN, "slipstream connected; watching");
            // Time the watch, not the connect: only a watch that ran long enough to be doing real
            // work earns a backoff reset (see `ReconnectBackoff::credit`).
            let started = Instant::now();
            // `watch_set` returns `true` when it exited because shutdown was signaled — stop the
            // reconnect loop cleanly instead of trying to reconnect a shutting-down process.
            if watch_set::<W>(
                &self.state,
                store,
                &mut cursor,
                &mut sink,
                &mut seeded,
                &mut shutdown,
            )
            .await
            {
                info!(set = W::NOUN, "shutdown signaled; watcher exiting");
                return;
            }
            let watched_for = started.elapsed();
            backoff.credit(watched_for);
            W::record_connected(&self.state, false);
            warn!(
                set = W::NOUN,
                watched_secs = watched_for.as_secs(),
                backoff_secs = backoff.delay().as_secs(),
                "watch exited; reconnecting"
            );
            tokio::select! {
                _ = shutdown.changed() => return,
                _ = tokio::time::sleep(backoff.delay()) => backoff.grow(),
            }
        }
    }
}

/// Is this cursor a real resume point?
///
/// Only if it carries a revision **greater than zero**. slipstream's `watch_prefix_from` honours a
/// cursor exactly when `as_u64()` yields `Some(rev)` with `rev > 0`; anything else — an unknown
/// token, or the revision 0 an empty scan produces — silently falls back to `watch_prefix`, i.e.
/// NATS `DeliverPolicy::New`, a watch with no replay. That fallback is invisible from here (no
/// error, no log), so we have to make the same judgement ourselves: a cursor that isn't resumable
/// must never latch `seeded`, because then every later reconnect re-attaches a replay-less watch and
/// an entry written while NATS was down is never picked up again.
fn is_resumable(cursor: &WatchCursor) -> bool {
    cursor.as_u64().is_some_and(|rev| rev > 0)
}

/// The baseline a scan establishes: the highest KV revision among the scanned entries, which the
/// watch then resumes strictly after. Zero when the scan found nothing — see `is_resumable`.
fn baseline_revision(entries: &[KvEntry]) -> u64 {
    entries
        .iter()
        .filter_map(|e| e.version.as_u64())
        .max()
        .unwrap_or(0)
}

/// Apply a batch of watched deltas to the published deny-set **in place**.
///
/// The set is mutated through `&self` by the one watch loop while the request path reads it
/// lock-free (see [`crate::id_map::IdMap`]), so a batch costs O(batch) and allocates nothing: no
/// copy of the set, no transient second one. (It used to clone the whole map into a new `Arc` and
/// `rcu` it in, so one revocation in a 500M-entry set was an O(N) copy at 2x memory.)
/// Only the seed/rescan replaces the whole set, atomically, through [`Watched`].
///
/// What a reader can see. Each id is one atomic slot, so a lookup returns a state that id really had.
/// A reader may land mid-batch, so a batch is not atomic as a whole; that cannot turn a deny into an
/// allow, for two reasons:
/// - The batch is first reduced to its **last** delta per target (so a Put then Delete of one id
///   applies as the Delete alone, exactly what in-order application ends with), then every insert is
///   applied **before** every removal. No intermediate state is missing a deny that both the
///   before- and after-state have.
/// - `reason_for` reads the tenant map, then the key map. The one interleaving that could allow a
///   request every whole-batch state denies is a single batch that both removes a deny from one map
///   and adds the replacing deny in the other (e.g. lifts a key hold while holding the tenant), and
///   the reader straddling both writes. Inserts first narrows that to a reader preempted between
///   its two lookups across the whole batch; a request concurrent with the delta that lifts a hold
///   was never ordered against it.
///
/// `pub` because `benches/unit.rs` measures this seam.
pub fn apply_batch(set: &DenySet, updates: &[KvUpdate]) -> Result<(), Full> {
    let mut last: HashMap<DenyTarget, Option<DenyReason>> = HashMap::new();
    for update in updates {
        match update {
            KvUpdate::Put(e) => {
                if let Some(t) = deny::parse_key(&e.key) {
                    last.insert(t, Some(deny::parse_reason(&e.value)));
                }
            }
            // Delete/Purge = restore (explicit delete or TTL expiry).
            KvUpdate::Delete { key, .. } | KvUpdate::Purge { key, .. } => {
                if let Some(t) = deny::parse_key(key) {
                    last.insert(t, None);
                }
            }
        }
    }
    for (t, r) in &last {
        if let Some(r) = r {
            set.insert_target(*t, *r)?;
        }
    }
    for (t, r) in &last {
        if r.is_none() {
            set.remove_target(*t);
        }
    }
    Ok(())
}

/// Build a `DenySet` from KV entries, dropping any whose key isn't a `blackhole.{tenant}`
/// or `blackhole.key.{id}`. Both shapes share the `blackhole.` watch prefix — one watcher.
fn denyset_from_entries<'a>(entries: impl Iterator<Item = &'a KvEntry>) -> DenySet {
    let targets: Vec<_> = entries
        .filter_map(|e| Some((deny::parse_key(&e.key)?, deny::parse_reason(&e.value))))
        .collect();
    DenySet::from_targets(&targets)
}

/// Apply a batch of watched deltas to the published allowance-set in place (see [`apply_batch`]).
/// Presence = exhausted; the value is ignored. Inserts then removals, last delta per target.
fn apply_allowance_batch(set: &AllowanceSet, updates: &[KvUpdate]) -> Result<(), Full> {
    set.mark_ready();
    let mut last: HashMap<allowance::AllowanceTarget, bool> = HashMap::new();
    for update in updates {
        match update {
            KvUpdate::Put(e) => {
                if let Some(t) = allowance::parse_key(&e.key) {
                    last.insert(t, true);
                }
            }
            KvUpdate::Delete { key, .. } | KvUpdate::Purge { key, .. } => {
                if let Some(t) = allowance::parse_key(key) {
                    last.insert(t, false);
                }
            }
        }
    }
    for (t, present) in &last {
        if *present {
            set.insert_target(*t)?;
        }
    }
    for (t, present) in &last {
        if !*present {
            set.remove_target(*t);
        }
    }
    Ok(())
}

/// Build an [`AllowanceSet`] from KV entries, dropping any whose key isn't `allowance.{tenant}`
/// or `allowance.key.{id}`. A successful call — including zero entries — is remaining-ok.
fn allowanceset_from_entries<'a>(entries: impl Iterator<Item = &'a KvEntry>) -> AllowanceSet {
    let targets: Vec<_> = entries
        .filter_map(|e| allowance::parse_key(&e.key))
        .collect();
    AllowanceSet::from_targets(&targets)
}

/// Apply a batch of watched deltas to the live signing keys. A `Put` trusts the key (a bad value or a
/// full set is logged and ignored, see `LiveKeys::put`); a `Delete`/`Purge` retires it, the only
/// thing that frees an entry.
fn apply_signing_keys_batch(cur: &LiveKeys, updates: &[KvUpdate]) -> LiveKeys {
    let mut set = cur.clone();
    for update in updates {
        match update {
            KvUpdate::Put(e) => {
                if let Some(kid) = live_keys::parse_key(&e.key) {
                    set.put(kid, &e.value);
                }
            }
            KvUpdate::Delete { key, .. } | KvUpdate::Purge { key, .. } => {
                if let Some(kid) = live_keys::parse_key(key) {
                    set.remove(kid);
                }
            }
        }
    }
    set
}

/// Build the live keys from KV entries, dropping any whose key isn't `signing_key.{kid}`.
fn livekeys_from_entries<'a>(entries: impl Iterator<Item = &'a KvEntry>) -> LiveKeys {
    let mut set = LiveKeys::new();
    for e in entries {
        if let Some(kid) = live_keys::parse_key(&e.key) {
            set.put(kid, &e.value);
        }
    }
    set
}

/// Rewrite the on-disk snapshot from a fresh scan, atomically: write every live entry plus the
/// cursor to `{path}.tmp`, fsync it, rename it over `path`, fsync the directory, and reopen `path`
/// for appends. A crash at any point leaves either the old complete file or the new complete one.
/// Returns the reopened writer, or `None` if the rewrite failed; [`SnapshotSink`] then retries with
/// backoff until it lands, and the in-memory set is unaffected meanwhile. `entries` and `cursor`
/// must describe the same instant: the cursor never ahead of the data. Synchronous file I/O, so it
/// runs on a blocking thread off the serving runtime.
async fn rebuild_snapshot(
    path: PathBuf,
    entries: Vec<KvEntry>,
    cursor: WatchCursor,
) -> Option<SnapshotWriter> {
    let res = tokio::task::spawn_blocking(move || {
        let tmp = write_snapshot_tmp(&path, entries, &cursor)?;
        commit_snapshot(&tmp, &path)
    })
    .await;
    match res {
        Ok(Ok(w)) => Some(w),
        Ok(Err(e)) => {
            warn!(error = %e, "snapshot rebuild failed");
            None
        }
        Err(e) => {
            warn!(error = %e, "snapshot rebuild task panicked");
            None
        }
    }
}

/// `{path}.tmp`: where a rebuild is staged before it replaces `path`.
fn snapshot_tmp_path(path: &Path) -> PathBuf {
    let mut tmp = path.as_os_str().to_owned();
    tmp.push(".tmp");
    PathBuf::from(tmp)
}

/// First half of a rebuild: write the complete new snapshot (every entry, then the cursor) to
/// `{path}.tmp` and fsync it. `path` itself is untouched, so a crash anywhere in here leaves the
/// previous complete snapshot in place. (An in-place rebuild would remove `path` first, so a
/// crash would leave some `Put`s and no cursor.)
fn write_snapshot_tmp(
    path: &Path,
    entries: Vec<KvEntry>,
    cursor: &WatchCursor,
) -> Result<PathBuf, SnapshotError> {
    let tmp = snapshot_tmp_path(path);
    // `SnapshotWriter::open` appends, so a temp file left by an earlier crash must go first, or its
    // records would be replayed under ours. `NotFound` is the normal case; any other failure aborts.
    match std::fs::remove_file(&tmp) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(e.into()),
    }
    let mut w = SnapshotWriter::open(&tmp, SNAPSHOT_COMPACT_THRESHOLD)?;
    // Consume `entries` — it was moved in and `write_update` only borrows, so wrapping each entry
    // in a `Put` by value costs nothing, where cloning it copied a key and a value per entry.
    for e in entries {
        w.write_update(&KvUpdate::Put(e))?;
    }
    // `checkpoint` flushes to the OS (its compaction hint is moot for a fresh file); the fsync
    // below makes the file durable before the rename can expose it.
    let _needs_compact = w.checkpoint(cursor)?;
    drop(w);
    std::fs::File::open(&tmp)?.sync_all()?;
    Ok(tmp)
}

/// Second half of a rebuild: rename the staged `tmp` over `path`, fsync the directory so the rename
/// itself is durable, and reopen `path` for appends.
///
/// A failed rename is *not* ignorable: carrying on would append to the surviving old file, where a
/// `Put` whose `Delete` was compacted away can no longer be undone, and a later `load()` would
/// resurrect a tenant we no longer deny — the exact corruption the rebuild exists to prevent. So
/// any error here aborts and the gateway runs snapshot-less rather than on poisoned state. The
/// writer is opened on `path` *after* the rename, so it appends to the new inode, never to the one
/// renamed away.
fn commit_snapshot(tmp: &Path, path: &Path) -> Result<SnapshotWriter, SnapshotError> {
    std::fs::rename(tmp, path)?;
    let dir = match path.parent() {
        Some(d) if !d.as_os_str().is_empty() => d,
        _ => Path::new("."),
    };
    std::fs::File::open(dir)?.sync_all()?;
    SnapshotWriter::open(path, SNAPSHOT_COMPACT_THRESHOLD)
}

async fn connect(state: &GatewayState) -> crate::error::Result<Arc<dyn KvStore>> {
    let cfg = &state.config;
    // `expose().to_string()` lifts the creds out of our `Secret` into the plain `String` the store's
    // config requires. This doesn't widen the leak surface: `NatsConnectionConfig` has a hand-written
    // redacting `Debug` (prints `creds: [redacted]`), so a stray `{:?}` on it — in a span, an error
    // context, a reconnect log — can't print the credential. The plaintext copy is necessarily
    // un-zeroized for the connection's life (we hand ownership to the store); same trade-off the pool
    // keys make once they reach Pingora's headers (see `secret`). Redaction, not zeroization, is the
    // control here.
    let conn = NatsConnection::new(NatsConnectionConfig {
        url: cfg.nats_url().clone(),
        creds: cfg.nats_creds().as_ref().map(|s| s.expose().to_string()),
        creds_file: cfg.nats_creds_file().clone(),
    });
    conn.connect().await?;
    let store = conn
        .store_with_config(StoreConfig {
            name: cfg.config_bucket().clone(),
            ..Default::default()
        })
        .await?;
    Ok(store)
}

/// Seed (if needed) and stream one set's deltas until the watch ends or shutdown is signaled.
/// Returns `true` iff it exited because `shutdown` fired — the caller then stops reconnecting.
async fn watch_set<W: WatchedSet>(
    state: &Arc<GatewayState>,
    store: Arc<dyn KvStore>,
    cursor: &mut WatchCursor,
    sink: &mut Option<SnapshotSink>,
    seeded: &mut bool,
    shutdown: &mut ShutdownWatch,
) -> bool {
    // Seed once, on the first connect that lacks a usable resume point (cold boot with no snapshot,
    // or after a `CursorExpired` reset). A NATS scan is a point-in-time read of the live set; the
    // highest revision among its entries is the baseline the watch resumes strictly after. An empty
    // set ⇒ revision 0, which is *not* a resume point (see `is_resumable`) — we still watch, but we
    // don't claim to be seeded, so the next connect scans again.
    if !*seeded {
        match store.reader().scan(W::PREFIX).await {
            Ok(entries) => {
                let baseline_rev = baseline_revision(&entries);
                let set = W::from_entries(state, entries.iter());
                let count = W::len(&set);
                info!(
                    set = W::NOUN,
                    count,
                    revision = baseline_rev,
                    // Revision 0 means the watch below runs without replay and we'll rescan on the
                    // next connect — worth saying out loud for whoever is reading these lines.
                    resumable = baseline_rev > 0,
                    "seeded from scan"
                );
                // Publish the set before the size: record_size flips readiness.
                W::slot(state).0.store(Arc::new(set));
                W::record_size(state, count);
                *cursor = WatchCursor::from_u64(baseline_rev);
                // Persist the freshly-scanned baseline so a later restart can skip the scan. We
                // *rebuild* the file (not append): this path runs on a cold boot or after a
                // `CursorExpired` reset, and a stale prior log could otherwise contain a `Put` for a
                // tenant deleted while we were offline — whose `Delete` was compacted away — which a
                // later `load()` would replay and resurrect (wrongly re-denying a tenant). A clean
                // rewrite from the live scan makes the on-disk state exactly match NATS.
                if let Some(sink) = sink.as_mut() {
                    sink.reseed(entries, cursor, Instant::now()).await;
                }
                // Latch `seeded` only when the scan produced a cursor we can actually resume from.
                // An empty bucket scans to revision 0, and `watch_prefix_from` degrades that to
                // `DeliverPolicy::New` — no replay. Latching there was the bug: it left the
                // *permanent* state "seeded, resume from 0", so every reconnect for the rest of the
                // process attached a replay-less watch and an entry written while NATS was down was
                // never seen. Leaving it false costs one cheap rescan per reconnect (the bucket is
                // empty, by definition) and closes that hole; the residual gap is the narrow
                // scan→subscribe window of *this* connection, which the next scan re-reads.
                *seeded = is_resumable(cursor);
            }
            Err(e) => {
                // No baseline yet — serve whatever's already in memory (fail-open) and let the
                // reconnect loop retry the scan.
                warn!(set = W::NOUN, error = %e, "scan failed; serving current set, will retry");
                return false;
            }
        }
    }

    // Stream deltas, resuming from the seeded revision so nothing written in the seed→subscribe
    // window is dropped. When the cursor isn't resumable (empty bucket ⇒ revision 0) slipstream
    // degrades this to a bare `watch_prefix` / `DeliverPolicy::New`; `seeded` is false in that case,
    // so the next connect rescans rather than living with a replay-less watch forever.
    let Some(watcher) = store.watcher() else {
        warn!(set = W::NOUN, "store has no watcher; set will not update");
        return false;
    };
    let (tx, mut rx) = tokio::sync::mpsc::channel::<KvUpdate>(WATCH_CHANNEL_CAPACITY);
    let start_cursor = cursor.clone();
    // `watcher` is an owned `Arc` from `store.watcher()` and unused after this, so move it in.
    let watch = tokio::spawn(async move {
        watcher
            .watch_prefix_from(W::PREFIX, &start_cursor, tx)
            .await
    });

    // Deltas are applied in **batches**: bursts are the realistic shape here (a control-plane sweep
    // blackholes a batch of tenants at once, and a reconnect replays everything published while we
    // were away). `recv_many` takes whatever is already queued — bounded by the channel's own
    // capacity, so it can't be starved by a fast producer — and the batch lands as one apply, one
    // metric write, and one snapshot checkpoint (the small sets are cloned once per batch, not per
    // delta). The steady state is unchanged: `recv_many` returns as soon as a single update is
    // available, so one delta is still one apply with no added latency.
    //
    // We `select!` on shutdown so a quiet stream (no deltas arriving) doesn't pin the task open
    // through teardown; `select!` can only switch at an await point — between batches — so we never
    // abort mid-`persist_batch`, leaving the snapshot intact.
    let mut batch: Vec<KvUpdate> = Vec::new();
    loop {
        batch.clear();
        // A failed snapshot writer wakes the loop when its retry is due, so a quiet stream still
        // recovers it. Copied out so the future borrows nothing the arm below mutates.
        let retry_due = sink.as_ref().and_then(SnapshotSink::retry_due);
        let received = tokio::select! {
            _ = shutdown.changed() => {
                watch.abort();
                return true;
            }
            _ = async {
                match retry_due {
                    Some(due) => tokio::time::sleep_until(due).await,
                    None => std::future::pending().await,
                }
            } => {
                if let Some(sink) = sink.as_mut() {
                    sink.recover(cursor, Instant::now(), &store.reader(), W::PREFIX).await;
                }
                continue;
            }
            n = rx.recv_many(&mut batch, WATCH_CHANNEL_CAPACITY) => n,
        };
        // Zero means every sender is gone: the watch task has ended.
        if received == 0 {
            break;
        }
        let count = W::apply_batch(state, W::slot(state), &batch);
        W::record_size(state, count);
        // The batch's resume point is its newest delta — that's what the checkpoint below records,
        // and what a reconnect resumes strictly after.
        if let Some(last) = batch.last() {
            *cursor = WatchCursor::from_version(last.version().clone());
        }
        if let Some(sink) = sink.as_mut() {
            let now = Instant::now();
            sink.persist(&batch, cursor, now).await;
            sink.recover(cursor, now, &store.reader(), W::PREFIX).await;
        }
    }

    // The watch ended (NATS dropped, or the cursor was compacted away). Inspect why so a compacted
    // cursor forces a fresh scan on the next connect instead of resuming from a dead revision.
    match watch.await {
        Ok(Ok(())) => {}
        Ok(Err(e @ (KvError::CursorExpired | KvError::ForeignCursor))) => {
            // `ForeignCursor`: the bucket was deleted and recreated, so the cursor (and the
            // snapshot it came from) belongs to another stream. Same recovery as an expiry: the
            // rescan rebuilds the snapshot from the live set, never resumes from the old one.
            warn!(
                set = W::NOUN,
                error = %e,
                "resume cursor unusable (history compacted past it, or the bucket was recreated); will rescan"
            );
            *seeded = false;
            *cursor = WatchCursor::none();
        }
        Ok(Err(e)) => warn!(set = W::NOUN, error = %e, "watch ended"),
        Err(e) => warn!(set = W::NOUN, error = %e, "watch task panicked"),
    }
    false
}

/// Test-only fault seam: while set, every snapshot append and replay fails as a bad disk would.
#[cfg(test)]
type Fault = Arc<std::sync::atomic::AtomicBool>;
#[cfg(not(test))]
#[derive(Clone, Default)]
struct Fault;

fn fault_check(_fault: &Fault) -> Result<(), SnapshotError> {
    #[cfg(test)]
    if _fault.load(std::sync::atomic::Ordering::SeqCst) {
        return Err(std::io::Error::other("injected snapshot fault").into());
    }
    Ok(())
}

/// Bytes one delta costs the backlog: its key and value plus a fixed record overhead.
fn update_bytes(u: &KvUpdate) -> u64 {
    const OVERHEAD: u64 = 64;
    match u {
        KvUpdate::Put(e) => (e.key.len() + e.value.len()) as u64 + OVERHEAD,
        KvUpdate::Delete { key, .. } | KvUpdate::Purge { key, .. } => key.len() as u64 + OVERHEAD,
    }
}

/// Heal by replay: reopen the file (`SnapshotWriter::open` truncates a torn tail), append the
/// backlog in order, then checkpoint `cursor`. The cursor goes last, so it is never ahead of the
/// data. Records of the failed batch that half-landed are appended again, which is idempotent: a
/// `Put` or `Delete` of the same key lands the same set. A failure part-way leaves the cursor at its
/// last good value and the next attempt replays the whole backlog again.
fn replay_backlog(
    path: &Path,
    backlog: &[KvUpdate],
    cursor: &WatchCursor,
    fault: &Fault,
) -> Result<SnapshotWriter, SnapshotError> {
    let mut w = SnapshotWriter::open(path, SNAPSHOT_COMPACT_THRESHOLD)?;
    fault_check(fault)?;
    for u in backlog {
        w.write_update(u)?;
    }
    // Its compaction hint is ignored: the next batch's checkpoint raises it again.
    let _needs_compact = w.checkpoint(cursor)?;
    Ok(w)
}

/// One set's on-disk snapshot: the writer, and while it is down the raw backlog that heals it.
///
/// **The file's cursor is never ahead of its data**, so a restart replays and never skips. A batch
/// appends its deltas and checkpoints the cursor last, so a crash between them leaves a cursor older
/// than the data (idempotent replay). If an append, the checkpoint or a compaction fails, the
/// batch's cursor is not recorded and the writer is dropped: appending past the gap would let a
/// later checkpoint cover a lost delta. The file keeps its last good cursor.
///
/// **A failed writer heals itself, without a restart, and without a second copy of the set.** From
/// the failure on, the sink keeps a backlog of the raw deltas applied since the file's last good
/// checkpoint (starting with the failed batch), bounded by [`SNAPSHOT_BACKLOG_MAX_BYTES`]: memory
/// is proportional to churn during the outage, never to set size. On a 1s-doubling, 60s-capped
/// backoff ([`SNAPSHOT_RETRY_BASE`], [`SNAPSHOT_RETRY_MAX`]), woken by a timer even when no delta
/// arrives, [`Self::recover`] replays the backlog into the reopened file and checkpoints the
/// current cursor ([`replay_backlog`]). Past the cap the backlog is dropped and the file is rebuilt
/// from a fresh NATS scan through [`rebuild_snapshot`] (tmp + fsync + rename + dir fsync) instead.
/// The in-memory set (fed by NATS) is unaffected throughout. `ai_snapshot_writer_healthy` is 0 for
/// the outage, with an `error!` on the way down and an `info!` on the way up.
struct SnapshotSink {
    path: PathBuf,
    noun: &'static str,
    writer: Option<SnapshotWriter>,
    /// Deltas applied since the file's last good checkpoint, in order; empty while healthy.
    backlog: Vec<KvUpdate>,
    backlog_bytes: u64,
    backlog_max: u64,
    /// The backlog outgrew its cap and was dropped (or a reseed failed): the file is stale beyond
    /// replay, so the heal is a fresh scan.
    needs_rescan: bool,
    /// `Some` while the writer is down.
    retry: Option<Retry>,
    healthy: IntGauge,
    backlog_gauge: IntGauge,
    write_failures: IntCounter,
    rebuild_ok: IntCounter,
    rebuild_failed: IntCounter,
    fault: Fault,
}

#[derive(Clone, Copy)]
struct Retry {
    delay: Duration,
    due: Instant,
}

impl SnapshotSink {
    /// Open the writer on `path`. A failed open starts in the unhealthy state, so it heals by the
    /// same path as any later failure (the deltas since boot are the backlog).
    async fn open(state: &GatewayState, path: PathBuf, noun: &'static str) -> Self {
        let m = &state.metrics;
        let mut sink = Self {
            path: path.clone(),
            noun,
            writer: None,
            backlog: Vec::new(),
            backlog_bytes: 0,
            backlog_max: SNAPSHOT_BACKLOG_MAX_BYTES,
            needs_rescan: false,
            retry: None,
            healthy: m.snapshot_writer_healthy.with_label_values(&[noun]),
            backlog_gauge: m.snapshot_backlog_bytes.with_label_values(&[noun]),
            write_failures: m.snapshot_write_failures_total.with_label_values(&[noun]),
            rebuild_ok: m.snapshot_rebuilds_total.with_label_values(&[noun, "ok"]),
            rebuild_failed: m
                .snapshot_rebuilds_total
                .with_label_values(&[noun, "failed"]),
            fault: Default::default(),
        };
        let opened = tokio::task::spawn_blocking(move || {
            SnapshotWriter::open(&path, SNAPSHOT_COMPACT_THRESHOLD)
        })
        .await;
        match opened {
            Ok(Ok(w)) => {
                sink.writer = Some(w);
                sink.healthy.set(1);
            }
            Ok(Err(e)) => sink.fail(&format!("open failed: {e}"), Instant::now()),
            Err(e) => sink.fail(&format!("open task panicked: {e}"), Instant::now()),
        }
        sink
    }

    /// When the next recovery attempt is due, if the writer is down.
    fn retry_due(&self) -> Option<Instant> {
        self.retry.map(|r| r.due)
    }

    /// Mark the writer down and schedule (or back off) the next attempt.
    fn fail(&mut self, what: &str, now: Instant) {
        let delay = match self.retry {
            Some(r) => (r.delay * 2).min(SNAPSHOT_RETRY_MAX),
            None => {
                error!(
                    set = self.noun,
                    error = what,
                    "snapshot writer unhealthy; the file stops advancing until it heals (retrying with backoff)"
                );
                self.healthy.set(0);
                SNAPSHOT_RETRY_BASE
            }
        };
        self.retry = Some(Retry {
            delay,
            due: now + delay,
        });
    }

    /// Hold `updates` for replay, or past the cap drop the backlog and fall back to a rescan.
    fn push_backlog(&mut self, updates: &[KvUpdate]) {
        if self.needs_rescan {
            return;
        }
        self.backlog_bytes += updates.iter().map(update_bytes).sum::<u64>();
        if self.backlog_bytes > self.backlog_max {
            warn!(
                set = self.noun,
                bytes = self.backlog_bytes,
                "snapshot backlog over its cap; dropping it, the file will be rebuilt from a NATS scan"
            );
            self.drop_backlog();
            self.needs_rescan = true;
        } else {
            self.backlog.extend_from_slice(updates);
        }
        self.backlog_gauge.set(self.backlog_bytes as i64);
    }

    fn drop_backlog(&mut self) {
        self.backlog = Vec::new();
        self.backlog_bytes = 0;
        self.backlog_gauge.set(0);
    }

    /// Append an applied batch to the file and checkpoint the cursor once, or, with the writer down,
    /// to the backlog.
    ///
    /// `write_update` is a buffered write and cheap; `checkpoint` is the call that flushes (a
    /// `write(2)` into the page cache), so checkpointing per batch rather than per delta turns a
    /// K-delta burst into one syscall, and one cursor record is all the batch needs. `compact` reads
    /// and rewrites the whole file, so it runs on a blocking thread once the log crosses its
    /// threshold.
    async fn persist(&mut self, updates: &[KvUpdate], cursor: &WatchCursor, now: Instant) {
        let mut needs_compact = false;
        if let Some(w) = self.writer.as_mut() {
            let result = fault_check(&self.fault)
                .and_then(|()| updates.iter().try_for_each(|u| w.write_update(u)));
            match result.and_then(|()| w.checkpoint(cursor)) {
                Ok(b) => needs_compact = b,
                Err(e) => {
                    self.write_failures.inc();
                    self.writer = None;
                    self.push_backlog(updates);
                    self.fail(&format!("write failed: {e}"), now);
                }
            }
        } else {
            self.push_backlog(updates);
        }
        // The batch above is checkpointed, so a failed compaction leaves a consistent file at
        // `cursor` and an empty backlog: the heal is just a reopen.
        if needs_compact && let Some(mut w) = self.writer.take() {
            match tokio::task::spawn_blocking(move || w.compact().map(|()| w)).await {
                Ok(Ok(w)) => self.writer = Some(w),
                Ok(Err(e)) => {
                    self.write_failures.inc();
                    self.fail(&format!("compaction failed: {e}"), now);
                }
                Err(e) => {
                    self.write_failures.inc();
                    self.fail(&format!("compaction task panicked: {e}"), now);
                }
            }
        }
    }

    /// If the writer is down and its retry is due, heal it: replay the backlog and checkpoint
    /// `cursor`, or, past the cap, rebuild the file from a fresh scan of `prefix`.
    async fn recover(
        &mut self,
        cursor: &WatchCursor,
        now: Instant,
        reader: &Arc<dyn store::KvReader>,
        prefix: &str,
    ) {
        if self.retry.is_none_or(|r| now < r.due) {
            return;
        }
        if self.needs_rescan {
            match reader.scan(prefix).await {
                Ok(entries) => {
                    // The scan is a new baseline, exactly as at seed: the file resumes strictly
                    // after the newest revision it holds.
                    let baseline = WatchCursor::from_u64(baseline_revision(&entries));
                    self.rebuild(entries, &baseline, now).await;
                }
                Err(e) => {
                    self.rebuild_failed.inc();
                    self.fail(&format!("rescan failed: {e}"), now);
                }
            }
            return;
        }
        let (path, backlog, cursor, fault) = (
            self.path.clone(),
            std::mem::take(&mut self.backlog),
            cursor.clone(),
            self.fault.clone(),
        );
        let res = tokio::task::spawn_blocking(move || {
            let r = replay_backlog(&path, &backlog, &cursor, &fault);
            (r, backlog)
        })
        .await;
        match res {
            Ok((Ok(w), _)) => {
                self.rebuild_ok.inc();
                self.writer = Some(w);
                self.mark_healthy();
            }
            Ok((Err(e), backlog)) => {
                self.backlog = backlog;
                self.rebuild_failed.inc();
                self.fail(&format!("backlog replay failed: {e}"), now);
            }
            Err(e) => {
                // The backlog went with the panicked task: only a scan can heal now.
                self.drop_backlog();
                self.needs_rescan = true;
                self.rebuild_failed.inc();
                self.fail(&format!("backlog replay panicked: {e}"), now);
            }
        }
    }

    /// A fresh scan is a new baseline: the file is rewritten from it at the scan's cursor (not
    /// appended to: a stale log could resurrect a deleted key), and any backlog is moot.
    async fn reseed(&mut self, entries: Vec<KvEntry>, cursor: &WatchCursor, now: Instant) {
        self.rebuild(entries, cursor, now).await;
    }

    async fn rebuild(&mut self, entries: Vec<KvEntry>, cursor: &WatchCursor, now: Instant) {
        match rebuild_snapshot(self.path.clone(), entries, cursor.clone()).await {
            Some(w) => {
                self.rebuild_ok.inc();
                self.writer = Some(w);
                self.mark_healthy();
            }
            None => {
                self.rebuild_failed.inc();
                self.writer = None;
                // The old file is stale relative to this baseline and no backlog covers the gap.
                self.drop_backlog();
                self.needs_rescan = true;
                self.fail("rebuild failed", now);
            }
        }
    }

    fn mark_healthy(&mut self) {
        self.drop_backlog();
        self.needs_rescan = false;
        self.healthy.set(1);
        if self.retry.take().is_some() {
            info!(
                set = self.noun,
                "snapshot writer recovered; the file is current"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::deny::DenyReason;
    use store::VersionToken;

    fn entry(key: &str, value: &[u8]) -> KvEntry {
        KvEntry {
            key: key.to_string(),
            value: value.to_vec(),
            version: VersionToken::from_u64(1),
        }
    }

    /// The deny-set's prefix is what the control plane writes to; it lives in a trait impl, one of
    /// several `WatchedSet` implementations. A typo
    /// there fails **silently and completely**: the gateway boots, scans a prefix nothing is written
    /// to, seeds an empty set, and cheerfully serves every denied tenant forever. Nothing else in
    /// this file would notice. Pin the literal.
    #[test]
    fn deny_watches_the_blackhole_prefix() {
        assert_eq!(Deny::PREFIX, "blackhole.");
        // And the keys `deny::parse_key` accepts must actually live under it — the prefix and the
        // parser are two halves of one contract, and agreeing with each other is the whole job.
        assert_eq!(
            deny::parse_key(&format!("{}42", Deny::PREFIX)),
            Some(deny::DenyTarget::Tenant(42))
        );
        assert_eq!(
            deny::parse_key(&format!("{}key.7", Deny::PREFIX)),
            Some(deny::DenyTarget::Key(7))
        );
    }

    #[test]
    fn signing_keys_watch_the_signing_key_prefix() {
        assert_eq!(SigningKeys::PREFIX, "signing_key.");
        assert_eq!(
            live_keys::parse_key(&format!("{}7", SigningKeys::PREFIX)),
            Some(7)
        );
        // The distrust entry rides the deny watcher's prefix, not this one.
        assert_eq!(
            deny::parse_key(&format!("{}kid.7", Deny::PREFIX)),
            Some(deny::DenyTarget::Kid(7))
        );
    }

    fn pubkey_b64(seed: u8) -> Vec<u8> {
        use base64::Engine;
        let sk = ed25519_dalek::SigningKey::from_bytes(&[seed; 32]);
        base64::engine::general_purpose::STANDARD
            .encode(sk.verifying_key().to_bytes())
            .into_bytes()
    }

    fn del(key: &str) -> KvUpdate {
        KvUpdate::Delete {
            key: key.to_string(),
            version: VersionToken::from_u64(2),
        }
    }

    /// A KV add makes a token verify; the delete takes it away again unless config also holds the kid.
    /// claim: A7
    #[test]
    fn kv_signing_keys_add_and_delete_change_what_verifies() {
        use crate::key::{Keyring, VirtualKey, mint_v2};
        let sk = ed25519_dalek::SigningKey::from_bytes(&[11; 32]);
        let id = VirtualKey {
            tenant_id: 1,
            vpc_id: 2,
            key_id: None,
        };
        let token = mint_v2(&id, 3, 9, &sk);
        let cfg_only: Keyring = [(9, sk.verifying_key())].into_iter().collect();
        let empty = Keyring::new();
        let deny = DenySet::new();
        let verifies = |ring: &Keyring, live: &LiveKeys| {
            ring.verify_with(&token, live, &deny, || Some(0)).is_ok()
        };

        let mut live = LiveKeys::new();
        assert!(!verifies(&empty, &live), "unknown before the KV entry");

        live = apply_signing_keys_batch(
            &live,
            &[KvUpdate::Put(entry("signing_key.9", &pubkey_b64(11)))],
        );
        assert!(verifies(&empty, &live), "trusted once the KV entry lands");

        // Rotation: a second kid arrives while the first is still trusted.
        live = apply_signing_keys_batch(
            &live,
            &[KvUpdate::Put(entry("signing_key.10", &pubkey_b64(12)))],
        );
        assert!(verifies(&empty, &live));
        assert_eq!(live.len(), 2);

        live = apply_signing_keys_batch(&live, &[del("signing_key.9")]);
        assert!(!verifies(&empty, &live), "retired by the KV delete");
        assert!(verifies(&cfg_only, &live), "config still trusts it");
        assert_eq!(live.len(), 1);
    }

    /// A bad value or a foreign key changes nothing; the seed path skips them too.
    #[test]
    fn invalid_signing_key_entries_are_ignored() {
        let live = apply_signing_keys_batch(
            &LiveKeys::new(),
            &[
                KvUpdate::Put(entry("signing_key.1", b"not a key")),
                KvUpdate::Put(entry("signing_key.01", &pubkey_b64(1))),
                KvUpdate::Put(entry("signing_key.x", &pubkey_b64(1))),
                KvUpdate::Put(entry("blackhole.1", &pubkey_b64(1))),
                KvUpdate::Put(entry("signing_key.2", &pubkey_b64(1))),
            ],
        );
        assert_eq!(live.len(), 1);
        assert!(live.get(2).is_some());

        let entries = [
            entry("signing_key.3", &pubkey_b64(3)),
            entry("signing_key.4", b"junk"),
            entry("allowance.5", b""),
        ];
        let seeded = livekeys_from_entries(entries.iter());
        assert_eq!(seeded.len(), 1);
        assert!(seeded.get(3).is_some());
    }

    /// The live ring stops at `MAX_SIGNING_KEYS` however it was fed, and a delete frees a slot.
    #[test]
    fn the_live_keyring_is_capped_and_a_delete_frees_a_slot() {
        let max = live_keys::MAX_SIGNING_KEYS;
        let puts: Vec<KvUpdate> = (0..max as u32 + 5)
            .map(|k| KvUpdate::Put(entry(&format!("signing_key.{k}"), &pubkey_b64(1))))
            .collect();
        let live = apply_signing_keys_batch(&LiveKeys::new(), &puts);
        assert_eq!(live.len(), max);
        assert!(live.get(max as u32).is_none());

        let entries: Vec<KvEntry> = (0..max as u32 + 5)
            .map(|k| entry(&format!("signing_key.{k}"), &pubkey_b64(1)))
            .collect();
        assert_eq!(livekeys_from_entries(entries.iter()).len(), max);

        let live = apply_signing_keys_batch(
            &live,
            &[
                del("signing_key.0"),
                KvUpdate::Put(entry(&format!("signing_key.{max}"), &pubkey_b64(1))),
            ],
        );
        assert_eq!(live.len(), max);
        assert!(live.get(max as u32).is_some());
    }

    /// `blackhole.kid.{kid}` distrusts the kid whichever source holds its key, and the delete restores it.
    /// claim: A6
    #[test]
    fn a_kid_deny_entry_refuses_config_and_live_keys_and_a_delete_restores_them() {
        use crate::key::{KeyError, Keyring, VirtualKey, mint_v2};
        let sk = ed25519_dalek::SigningKey::from_bytes(&[11; 32]);
        let id = VirtualKey {
            tenant_id: 1,
            vpc_id: 2,
            key_id: None,
        };
        let cfg_token = mint_v2(&id, 3, 9, &sk);
        let live_token = mint_v2(&id, 3, 10, &sk);
        let cfg: Keyring = [(9, sk.verifying_key())].into_iter().collect();
        let live = apply_signing_keys_batch(
            &LiveKeys::new(),
            &[KvUpdate::Put(entry("signing_key.10", &pubkey_b64(11)))],
        );

        let deny = DenySet::new();
        apply_batch(
            &deny,
            &[
                KvUpdate::Put(entry("blackhole.kid.9", b"fraud")),
                KvUpdate::Put(entry("blackhole.kid.10", b"fraud")),
            ],
        )
        .unwrap();
        assert_eq!(
            cfg.verify_with(&cfg_token, &live, &deny, || Some(0)),
            Err(KeyError::Distrusted(9))
        );
        assert_eq!(
            cfg.verify_with(&live_token, &live, &deny, || Some(0)),
            Err(KeyError::Distrusted(10))
        );

        apply_batch(&deny, &[del("blackhole.kid.9"), del("blackhole.kid.10")]).unwrap();
        assert!(
            cfg.verify_with(&cfg_token, &live, &deny, || Some(0))
                .is_ok()
        );
        assert!(
            cfg.verify_with(&live_token, &live, &deny, || Some(0))
                .is_ok()
        );
    }

    #[test]
    fn allowance_watches_the_allowance_prefix() {
        assert_eq!(Allowance::PREFIX, "allowance.");
        assert_eq!(
            allowance::parse_key(&format!("{}42", Allowance::PREFIX)),
            Some(allowance::AllowanceTarget::Tenant(42))
        );
        assert_eq!(
            allowance::parse_key(&format!("{}key.7", Allowance::PREFIX)),
            Some(allowance::AllowanceTarget::Key(7))
        );
    }

    #[test]
    fn allowanceset_from_entries_seeds_ready_and_skips_malformed() {
        let entries = [
            entry("allowance.42", b"1"),
            entry("allowance.key.1001", b"0"),
            entry("blackhole.42", b"spend"),
            entry("allowance.notanumber", b"1"),
            entry("allowance.key.notanumber", b"1"),
        ];
        let set = allowanceset_from_entries(entries.iter());
        assert!(set.is_ready());
        assert_eq!(set.len(), 2);
        assert_eq!(
            set.reason_for(42, None),
            Some(crate::allowance::AllowanceReject::Exhausted)
        );
        assert_eq!(
            set.reason_for(1, Some(1001)),
            Some(crate::allowance::AllowanceReject::Exhausted)
        );
        assert_eq!(set.reason_for(1, Some(0)), None);
        assert_eq!(set.reason_for(99, None), None);
    }

    #[test]
    fn allowanceset_from_entries_empty_is_remaining_ok() {
        let set = allowanceset_from_entries([].iter());
        assert!(set.is_ready());
        assert!(set.is_empty());
        assert_eq!(set.reason_for(42, None), None);
    }

    #[test]
    fn apply_allowance_batch_put_and_delete() {
        let cur = AllowanceSet::from_ready();
        let updates = vec![
            KvUpdate::Put(entry("allowance.1", b"1")),
            KvUpdate::Put(entry("allowance.key.500", b"1")),
            KvUpdate::Delete {
                key: "allowance.1".to_string(),
                version: VersionToken::from_u64(3),
            },
        ];
        apply_allowance_batch(&cur, &updates).unwrap();
        let batched = cur;
        assert!(batched.is_ready());
        assert_eq!(batched.reason_for(1, None), None);
        assert_eq!(
            batched.reason_for(9, Some(500)),
            Some(crate::allowance::AllowanceReject::Exhausted)
        );
    }

    #[test]
    fn denyset_from_entries_seeds_and_skips_malformed() {
        // This is the seeding core: every boot turns raw KV entries into the live deny-set. A bug
        // here (or a foreign key bleeding through the `filter_map`) means the deny-set is silently
        // wrong at boot — denied tenants served, or unrelated keys denying real tenants.
        let entries = [
            entry("blackhole.42", b"spend"),
            entry("blackhole.99", b"fraud"),
            entry("blackhole.key.1001", b"fraud"),
            // Not a `blackhole.{tenant}` / `blackhole.key.{id}` key — dropped.
            entry("signkey.1", b"spend"),
            // `blackhole.` with a non-numeric tail — `parse_key` rejects it, so it's dropped too.
            entry("blackhole.notanumber", b"spend"),
            entry("blackhole.key.notanumber", b"spend"),
            // Unrecognized reason value still denies (fail-safe) under `DenyReason::Unknown`.
            entry("blackhole.7", b"mystery"),
        ];

        let set = denyset_from_entries(entries.iter());

        assert_eq!(
            set.len(),
            4,
            "three tenant entries plus one key entry are seeded"
        );
        assert_eq!(set.reason(42), Some(DenyReason::Spend));
        assert_eq!(set.reason(99), Some(DenyReason::Fraud));
        assert_eq!(set.reason(7), Some(DenyReason::Unknown));
        assert_eq!(set.reason_for(1, Some(1001)), Some(DenyReason::Fraud));
        // The malformed keys produced no entries (and crucially no spurious tenant 0).
        assert!(!set.is_denied(0));
        assert!(!set.is_denied(1));
        assert_eq!(set.reason_for(1, Some(0)), None);
    }

    #[test]
    fn denyset_from_entries_empty_is_allow_all() {
        let set = denyset_from_entries([].iter());
        assert!(set.is_empty());
        assert!(!set.is_denied(42)); // default-allow on a cold/empty scan
    }

    #[test]
    fn apply_batch_matches_one_at_a_time() {
        // Batching is a performance change only: a batch must land exactly the set that applying
        // its deltas one at a time would have. Ordering inside the batch is what makes this
        // non-trivial — a Put followed by a Delete of the same tenant must end deleted, and the
        // reverse must end denied.
        let updates = vec![
            KvUpdate::Put(entry("blackhole.1", b"spend")),
            KvUpdate::Put(entry("blackhole.2", b"fraud")),
            // Re-Put of a live tenant: the newer reason wins.
            KvUpdate::Put(entry("blackhole.1", b"fraud")),
            // Delete after Put (TTL expiry on a spend hold) → restored.
            KvUpdate::Delete {
                key: "blackhole.2".to_string(),
                version: VersionToken::from_u64(4),
            },
            // Purge of a tenant that was never denied → no-op, not an insert.
            KvUpdate::Purge {
                key: "blackhole.9".to_string(),
                version: VersionToken::from_u64(5),
            },
            // Foreign key in the stream must not corrupt the set.
            KvUpdate::Put(entry("signkey.1", b"spend")),
            // Per-credential deny lives under the same prefix; must apply, not look like tenant 0.
            KvUpdate::Put(entry("blackhole.key.500", b"spend")),
        ];

        let batched = DenySet::new();
        apply_batch(&batched, &updates).unwrap();
        let sequential = DenySet::new();
        for u in &updates {
            apply_batch(&sequential, std::slice::from_ref(u)).unwrap();
        }

        assert_eq!(batched.len(), sequential.len());
        assert_eq!(batched.len(), 2, "tenant 1 and key 500 survive the batch");
        assert_eq!(batched.reason(1), Some(DenyReason::Fraud)); // last Put wins
        assert_eq!(sequential.reason(1), Some(DenyReason::Fraud));
        assert_eq!(batched.reason_for(9, Some(500)), Some(DenyReason::Spend));
        assert!(!batched.is_denied(2)); // deleted
        assert!(!batched.is_denied(9)); // purge of an absent tenant
        assert!(!batched.is_denied(0)); // `signkey.1` never became tenant 0
    }

    fn test_state() -> Arc<GatewayState> {
        GatewayState::new(
            crate::config::AiConfig::default().validate().unwrap(),
            crate::state::test_metrics(),
        )
        .unwrap()
    }

    /// A batch must not copy the set: it changes the one allocation readers already hold. A guard
    /// taken **before** the batch sees it (clone-and-swap would leave that guard on the old set), and
    /// the published `Arc` is the same one after. Holds for both sets that can grow large.
    #[test]
    fn a_batch_updates_the_published_set_in_place_without_copying_it() {
        let state = test_state();

        let before = state.deny.load();
        let published = Arc::as_ptr(&before);
        assert_eq!(
            Deny::apply_batch(
                &state,
                &state.deny,
                &[KvUpdate::Put(entry("blackhole.7", b"fraud"))]
            ),
            1
        );
        assert_eq!(
            before.reason(7),
            Some(DenyReason::Fraud),
            "old guard sees it"
        );
        assert_eq!(Arc::as_ptr(&state.deny.load()), published, "no new set");

        let before = state.allowance.load();
        let published = Arc::as_ptr(&before);
        Allowance::apply_batch(
            &state,
            &state.allowance,
            &[KvUpdate::Put(entry("allowance.7", b"1"))],
        );
        assert!(before.reason_for(7, None).is_some(), "old guard sees it");
        assert_eq!(Arc::as_ptr(&state.allowance.load()), published);
        assert!(before.is_ready());
    }

    /// The one case that does copy: a batch the table has no room for publishes a bigger copy of the
    /// whole set with every entry (and the batch) in it, and the next batch is in place again.
    #[test]
    fn a_set_that_outgrows_its_table_is_republished_once_with_everything_in_it() {
        let state = test_state();
        let puts = |lo: u64, hi: u64| -> Vec<KvUpdate> {
            (lo..hi)
                .map(|t| KvUpdate::Put(entry(&format!("blackhole.{t}"), b"spend")))
                .collect()
        };
        Deny::apply_batch(&state, &state.deny, &puts(1, 4));
        let small = state.deny.load();
        let n = Deny::apply_batch(&state, &state.deny, &puts(4, 250));
        assert_eq!(n, 249);
        let big = state.deny.load();
        assert!(!Arc::ptr_eq(&small, &big), "the full table was replaced");
        assert!(
            (1..250).all(|t| big.is_denied(t)),
            "nothing lost in the copy"
        );
        assert!(!big.is_denied(250));

        Deny::apply_batch(&state, &state.deny, &puts(250, 251));
        assert!(Arc::ptr_eq(&big, &state.deny.load()), "room left: in place");
        assert!(big.is_denied(250));
    }

    /// Applied in place, a batch is visible to readers part-way. The decision a reader gets must
    /// still be one the whole batch allows: a Put then Delete of one id lands as the Delete, a
    /// Delete then Put as the Put, and a batch that moves a hold from the key to the tenant never
    /// shows a state with neither.
    #[test]
    fn batch_order_inside_a_batch_is_last_delta_wins_and_never_opens_a_gap() {
        let set = DenySet::new();
        apply_batch(
            &set,
            &[
                KvUpdate::Put(entry("blackhole.key.5", b"spend")),
                KvUpdate::Put(entry("blackhole.1", b"spend")),
                KvUpdate::Delete {
                    key: "blackhole.1".to_string(),
                    version: VersionToken::from_u64(2),
                },
                KvUpdate::Delete {
                    key: "blackhole.2".to_string(),
                    version: VersionToken::from_u64(3),
                },
                KvUpdate::Put(entry("blackhole.2", b"fraud")),
            ],
        )
        .unwrap();
        assert!(!set.is_denied(1), "put then delete ends deleted");
        assert_eq!(
            set.reason(2),
            Some(DenyReason::Fraud),
            "delete then put ends denied"
        );

        // Move the hold from key 5 to tenant 9: the tenant is denied before the key is released.
        apply_batch(
            &set,
            &[
                KvUpdate::Delete {
                    key: "blackhole.key.5".to_string(),
                    version: VersionToken::from_u64(4),
                },
                KvUpdate::Put(entry("blackhole.9", b"fraud")),
            ],
        )
        .unwrap();
        assert_eq!(set.reason_for(9, Some(5)), Some(DenyReason::Fraud));
        assert_eq!(set.reason_for(3, Some(5)), None);
    }

    #[test]
    fn revision_zero_is_not_a_resume_point() {
        // slipstream resumes a watch only when the cursor's revision is > 0 (see
        // `NatsKvWatcher::watch_prefix_from`: `Some(rev) if rev > 0`, else it delegates to
        // `watch_prefix` = `DeliverPolicy::New`). A revision-0 cursor is therefore *present but
        // useless*, which is why `!cursor.is_none()` is the wrong test everywhere in this file.
        assert!(!is_resumable(&WatchCursor::none()));
        assert!(!is_resumable(&WatchCursor::from_u64(0)));
        assert!(!WatchCursor::from_u64(0).is_none()); // ...and it does *not* look absent
        assert!(is_resumable(&WatchCursor::from_u64(1)));
        assert!(is_resumable(&WatchCursor::from_u64(u64::MAX)));
    }

    #[test]
    fn empty_scan_yields_no_resume_point_so_we_rescan() {
        // The seed decision in `watch_deny`: baseline = highest revision in the scan, and `seeded`
        // is latched only if that baseline is resumable. An empty bucket ⇒ 0 ⇒ not seeded ⇒ the
        // next connect scans again. Latching here was the bug: it pinned every future reconnect to
        // a replay-less watch, so a `blackhole.X` written while NATS was down was never applied for
        // the life of the process.
        let empty = baseline_revision(&[]);
        assert_eq!(empty, 0);
        assert!(!is_resumable(&WatchCursor::from_u64(empty)));

        // A non-empty scan does establish one — the highest revision seen, not the first or last.
        let mut lo = entry("blackhole.1", b"spend");
        lo.version = VersionToken::from_u64(7);
        let mut hi = entry("blackhole.2", b"fraud");
        hi.version = VersionToken::from_u64(9);
        let scanned = baseline_revision(&[hi, lo]);
        assert_eq!(scanned, 9);
        assert!(is_resumable(&WatchCursor::from_u64(scanned)));
    }

    #[test]
    fn backoff_doubles_to_the_cap() {
        let mut b = ReconnectBackoff::new();
        assert_eq!(b.delay(), RECONNECT_BACKOFF_BASE);
        for expected in [2, 4, 8, 16, 30, 30] {
            b.grow();
            assert_eq!(b.delay(), Duration::from_secs(expected));
        }
    }

    #[test]
    fn backoff_grows_when_only_the_watch_keeps_failing() {
        // The regression: NATS accepts the connection every time but the watch dies immediately
        // (bucket missing, scan permission denied, no watcher, consumer-create refused). The old
        // code reset the backoff on connect, so the doubling below was undone every iteration and
        // the loop reconnected at the 1s base forever — ~86k connects and 86k warn lines a day.
        let mut b = ReconnectBackoff::new();
        for _ in 0..10 {
            b.credit(Duration::from_millis(20)); // watch died right after connecting
            b.grow();
        }
        assert_eq!(
            b.delay(),
            RECONNECT_BACKOFF_MAX,
            "a connect that never yields a working watch must still back off"
        );
    }

    #[test]
    fn backoff_resets_only_after_a_productive_watch() {
        let mut b = ReconnectBackoff::new();
        for _ in 0..10 {
            b.grow();
        }
        assert_eq!(b.delay(), RECONNECT_BACKOFF_MAX);

        // Just short of the cap is still flapping — keep backing off.
        b.credit(RECONNECT_BACKOFF_MAX - Duration::from_millis(1));
        assert_eq!(b.delay(), RECONNECT_BACKOFF_MAX);

        // A watch that outlived the cap was doing real work: recovery is immediate again.
        b.credit(RECONNECT_BACKOFF_MAX);
        assert_eq!(b.delay(), RECONNECT_BACKOFF_BASE);
    }

    /// A scratch directory for one snapshot test, removed on drop.
    struct ScratchDir(PathBuf);

    impl ScratchDir {
        fn new(tag: &str) -> Self {
            let d = std::env::temp_dir().join(format!(
                "beyond-ai-snapunit-{tag}-{}-{:?}",
                std::process::id(),
                std::thread::current().id()
            ));
            let _ = std::fs::remove_dir_all(&d);
            std::fs::create_dir_all(&d).unwrap();
            Self(d)
        }
    }

    impl Drop for ScratchDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn put(key: &str, rev: u64) -> KvEntry {
        KvEntry {
            key: key.to_string(),
            value: b"1".to_vec(),
            version: VersionToken::from_u64(rev),
        }
    }

    fn keys(snap: &store::snapshot::Snapshot) -> Vec<&str> {
        let mut k: Vec<&str> = snap.entries.keys().map(String::as_str).collect();
        k.sort_unstable();
        k
    }

    fn full_rebuild(path: &Path, entries: Vec<KvEntry>, rev: u64) -> SnapshotWriter {
        let tmp = write_snapshot_tmp(path, entries, &WatchCursor::from_u64(rev)).unwrap();
        commit_snapshot(&tmp, path).unwrap()
    }

    /// A crash after the new snapshot is staged but before the rename must leave the previous
    /// complete snapshot, cursor included, not a partial one (an in-place rebuild would remove the
    /// file first, so a crash would leave some `Put`s and no cursor).
    /// claim: REL-13
    /// defect: D257
    #[test]
    fn a_crash_before_the_rename_leaves_the_previous_complete_snapshot() {
        let dir = ScratchDir::new("crash");
        let path = dir.0.join("snap.log");
        drop(full_rebuild(
            &path,
            vec![put("allowance.1", 1), put("allowance.2", 2)],
            2,
        ));

        // "Crash" between the steps: stage the next rebuild and never commit it.
        let tmp = write_snapshot_tmp(
            &path,
            vec![put("allowance.3", 9)],
            &WatchCursor::from_u64(9),
        )
        .unwrap();
        assert!(tmp.exists());

        let snap = store::snapshot::load(&path).unwrap().unwrap();
        assert_eq!(keys(&snap), ["allowance.1", "allowance.2"]);
        assert_eq!(snap.cursor.as_u64(), Some(2));
        assert!(is_resumable(&snap.cursor));
    }

    /// A staged file left by a crash is discarded, not appended to, by the next rebuild; and the
    /// writer the rebuild returns appends to the renamed file, so later deltas survive a reload.
    /// claim: REL-13
    /// defect: D257
    #[test]
    fn a_rebuild_discards_a_stale_staged_file_and_reopens_the_new_one() {
        let dir = ScratchDir::new("reopen");
        let path = dir.0.join("snap.log");
        // A crashed earlier rebuild left a staged file holding a key the next scan no longer has.
        drop(write_snapshot_tmp(
            &path,
            vec![put("allowance.9", 1)],
            &WatchCursor::from_u64(1),
        ));

        let mut w = full_rebuild(&path, vec![put("allowance.1", 3)], 3);
        assert!(!snapshot_tmp_path(&path).exists());
        w.write_update(&KvUpdate::Put(put("allowance.2", 4)))
            .unwrap();
        let _ = w.checkpoint(&WatchCursor::from_u64(4)).unwrap();
        drop(w);

        let snap = store::snapshot::load(&path).unwrap().unwrap();
        assert_eq!(keys(&snap), ["allowance.1", "allowance.2"]);
        assert_eq!(snap.cursor.as_u64(), Some(4));
    }

    fn fault(sink: &SnapshotSink, on: bool) {
        sink.fault.store(on, std::sync::atomic::Ordering::SeqCst);
    }

    fn fake_reader() -> (Arc<FakeStore>, Arc<dyn store::KvReader>) {
        let fake = Arc::new(FakeStore {
            scans: Default::default(),
            watch: None,
        });
        (fake.clone(), fake)
    }

    async fn sink_at(path: &Path, noun: &'static str) -> SnapshotSink {
        drop(full_rebuild(path, vec![put("blackhole.1", 1)], 1));
        SnapshotSink::open(&test_state(), path.to_path_buf(), noun).await
    }

    fn batch(rev: u64) -> [KvUpdate; 1] {
        [KvUpdate::Put(put(&format!("blackhole.{rev}"), rev))]
    }

    /// A batch whose delta did not reach the file must not be checkpointed: the cursor would then
    /// sit past a lost `Put` (a deny or blackhole key), and the next boot would resume after it and
    /// never apply it. The writer is dropped too, so nothing later is appended to the gapped file.
    #[tokio::test]
    async fn a_failed_snapshot_write_leaves_no_cursor_past_the_lost_delta() {
        let dir = ScratchDir::new("lostdelta");
        let path = dir.0.join("snap.log");
        let mut sink = sink_at(&path, "t-lostdelta").await;
        fault(&sink, true);

        sink.persist(&batch(2), &WatchCursor::from_u64(2), Instant::now())
            .await;
        assert!(
            sink.writer.is_none(),
            "a gapped file takes no further appends"
        );
        assert_eq!(sink.healthy.get(), 0);
        drop(sink);

        let snap = store::snapshot::load(&path).unwrap().unwrap();
        assert_eq!(
            snap.cursor.as_u64(),
            Some(1),
            "the cursor must stay before the lost delta so the next boot replays it"
        );
    }

    /// After a write failure the file catches up to the in-memory cursor by itself once the fault
    /// clears: no restart, no scan. The backlog (the failed batch and every batch since) is replayed
    /// into the reopened file and the current cursor checkpointed after it. Without the retry the
    /// writer stays dead and the file stays at its old cursor.
    #[tokio::test]
    async fn a_failed_writer_replays_its_backlog_once_the_fault_clears() {
        let dir = ScratchDir::new("heals");
        let path = dir.0.join("snap.log");
        let mut sink = sink_at(&path, "t-heals").await;
        let (fake, reader) = fake_reader();
        let t0 = Instant::now();
        fault(&sink, true);

        sink.persist(&batch(2), &WatchCursor::from_u64(2), t0).await;
        sink.persist(&batch(3), &WatchCursor::from_u64(3), t0).await;
        assert_eq!(sink.healthy.get(), 0);
        assert!(sink.backlog_gauge.get() > 0);

        // Still bad: the replay fails, the backlog is kept, the file has not moved.
        let due = sink.retry_due().unwrap();
        sink.recover(&WatchCursor::from_u64(3), due, &reader, "blackhole.")
            .await;
        assert_eq!(sink.healthy.get(), 0);
        assert_eq!(sink.backlog.len(), 2);
        assert_eq!(
            store::snapshot::load(&path)
                .unwrap()
                .unwrap()
                .cursor
                .as_u64(),
            Some(1)
        );

        // The fault clears; once the retry is due the file catches up, and appends again after.
        fault(&sink, false);
        let due = sink.retry_due().unwrap();
        sink.recover(&WatchCursor::from_u64(3), due, &reader, "blackhole.")
            .await;
        assert_eq!(sink.healthy.get(), 1);
        assert_eq!(sink.backlog_gauge.get(), 0);
        assert!(sink.retry_due().is_none());
        sink.persist(&batch(4), &WatchCursor::from_u64(4), due)
            .await;
        drop(sink);

        let snap = store::snapshot::load(&path).unwrap().unwrap();
        assert_eq!(snap.cursor.as_u64(), Some(4));
        assert_eq!(
            keys(&snap),
            ["blackhole.1", "blackhole.2", "blackhole.3", "blackhole.4"]
        );
        assert_eq!(fake.scans.load(std::sync::atomic::Ordering::SeqCst), 0);
    }

    /// On a disk that stays bad the retries back off (1s doubling to the 60s cap) and are never a
    /// hot loop: calling `recover` every 100ms for ten minutes attempts a replay only when due.
    #[tokio::test]
    async fn a_dead_disk_is_retried_on_a_capped_backoff() {
        let dir = ScratchDir::new("backoff");
        let path = dir.0.join("snap.log");
        let mut sink = sink_at(&path, "t-backoff").await;
        let (_fake, reader) = fake_reader();
        let t0 = Instant::now();
        fault(&sink, true);
        sink.persist(&batch(2), &WatchCursor::from_u64(2), t0).await;

        let mut attempts = Vec::new();
        let mut last_failed = sink.rebuild_failed.get();
        for tick in 1..=6000u32 {
            let now = t0 + Duration::from_millis(100) * tick;
            sink.recover(&WatchCursor::from_u64(2), now, &reader, "blackhole.")
                .await;
            if sink.rebuild_failed.get() != last_failed {
                last_failed = sink.rebuild_failed.get();
                attempts.push(now - t0);
            }
        }
        // 1,3,7,15,31,63s, then every 60s: 14 attempts in 600s, against 6000 calls.
        assert_eq!(attempts.len(), 14, "attempts over 10 minutes: {attempts:?}");
        let gaps: Vec<_> = attempts.windows(2).map(|w| w[1] - w[0]).collect();
        assert!(
            gaps.windows(2).all(|g| g[1] >= g[0]),
            "gaps never shrink: {gaps:?}"
        );
        assert_eq!(*gaps.last().unwrap(), SNAPSHOT_RETRY_MAX);
        assert_eq!(sink.healthy.get(), 0);
        assert_eq!(
            sink.backlog.len(),
            1,
            "the backlog is kept across failed attempts"
        );
    }

    /// Past the backlog cap the backlog is dropped (memory stays bounded) and the heal is a fresh
    /// scan rebuilt through `rebuild_snapshot`.
    #[tokio::test]
    async fn a_backlog_over_its_cap_heals_by_rescan() {
        let dir = ScratchDir::new("cap");
        let path = dir.0.join("snap.log");
        let mut sink = sink_at(&path, "t-cap").await;
        let (fake, reader) = fake_reader();
        sink.backlog_max = 200;
        let t0 = Instant::now();
        fault(&sink, true);

        for rev in 2..10 {
            sink.persist(&batch(rev), &WatchCursor::from_u64(rev), t0)
                .await;
        }
        assert!(sink.needs_rescan);
        assert!(sink.backlog.is_empty() && sink.backlog_bytes == 0);

        fault(&sink, false);
        let due = sink.retry_due().unwrap();
        sink.recover(&WatchCursor::from_u64(9), due, &reader, "blackhole.")
            .await;
        assert_eq!(fake.scans.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(sink.healthy.get(), 1);
        assert!(!sink.needs_rescan);
        drop(sink);

        // The file is the scan (FakeStore's one entry, revision 1), not the dropped backlog.
        let snap = store::snapshot::load(&path).unwrap().unwrap();
        assert_eq!(keys(&snap), ["blackhole.7"]);
        assert_eq!(snap.cursor.as_u64(), Some(1));
    }

    /// The trait's policy, pinned: only the fail-closed set refuses a cursorless snapshot.
    /// defect: D257
    #[test]
    fn only_allowance_refuses_a_cursorless_snapshot() {
        const {
            assert!(Deny::SEED_FROM_CURSORLESS_SNAPSHOT);
            assert!(!Allowance::SEED_FROM_CURSORLESS_SNAPSHOT);
        }
    }

    /// A store whose `scan` returns one live deny entry and whose resume watch fails with `watch`.
    struct FakeStore {
        scans: std::sync::atomic::AtomicUsize,
        watch: Option<KvError>,
    }

    #[async_trait]
    impl store::KvReader for FakeStore {
        async fn get(&self, _: &str) -> Result<Option<KvEntry>, KvError> {
            Ok(None)
        }
        async fn keys(&self, _: &str) -> Result<Vec<String>, KvError> {
            Ok(Vec::new())
        }
        async fn scan(&self, _: &str) -> Result<Vec<KvEntry>, KvError> {
            self.scans.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(vec![entry("blackhole.7", b"1")])
        }
        async fn entry(&self, _: &str) -> Result<Option<KvEntry>, KvError> {
            Ok(None)
        }
    }

    #[async_trait]
    impl store::KvWatcher for FakeStore {
        async fn watch_all(&self, _: tokio::sync::mpsc::Sender<KvUpdate>) -> Result<(), KvError> {
            Ok(())
        }
        async fn watch_prefix(
            &self,
            _: &str,
            _: tokio::sync::mpsc::Sender<KvUpdate>,
        ) -> Result<(), KvError> {
            Ok(())
        }
        async fn watch_prefixes(
            &self,
            _: &[&str],
            _: tokio::sync::mpsc::Sender<KvUpdate>,
        ) -> Result<(), KvError> {
            Ok(())
        }
        async fn watch_prefix_from(
            &self,
            _: &str,
            _: &WatchCursor,
            _: tokio::sync::mpsc::Sender<KvUpdate>,
        ) -> Result<(), KvError> {
            match &self.watch {
                Some(KvError::ForeignCursor) => Err(KvError::ForeignCursor),
                Some(KvError::CursorExpired) => Err(KvError::CursorExpired),
                _ => Ok(()),
            }
        }
    }

    struct FakeHandle(Arc<FakeStore>);

    impl KvStore for FakeHandle {
        fn name(&self) -> &str {
            "fake"
        }
        fn reader(&self) -> Arc<dyn store::KvReader> {
            self.0.clone()
        }
        fn watcher(&self) -> Option<Arc<dyn store::KvWatcher>> {
            Some(self.0.clone())
        }
    }

    /// A resume cursor that slipstream refuses as another incarnation's (the bucket was deleted and
    /// recreated) must drop the watcher back to a fresh scan, exactly as an expired cursor does, and
    /// not leave it resuming from the dead cursor on every reconnect.
    #[tokio::test]
    async fn a_foreign_or_expired_cursor_forces_a_rescan() {
        for err in [KvError::ForeignCursor, KvError::CursorExpired] {
            let state = Arc::new(
                GatewayState::new(
                    crate::config::AiConfig::default().validate().unwrap(),
                    crate::state::test_metrics(),
                )
                .unwrap(),
            );
            let fake = Arc::new(FakeStore {
                scans: Default::default(),
                watch: Some(err),
            });
            let (_tx, mut shutdown) = tokio::sync::watch::channel(false);
            let mut cursor = WatchCursor::from_u64(5);
            let mut sink = None;
            let mut seeded = true;

            let exited = watch_set::<Deny>(
                &state,
                Arc::new(FakeHandle(fake.clone())),
                &mut cursor,
                &mut sink,
                &mut seeded,
                &mut shutdown,
            )
            .await;
            assert!(!exited);
            assert!(!seeded, "the next connect must rescan, not resume");
            assert!(cursor.is_none(), "the dead cursor must be discarded");

            // The reconnect: the scan runs and its live set replaces whatever was held.
            let ok = Arc::new(FakeStore {
                scans: Default::default(),
                watch: None,
            });
            watch_set::<Deny>(
                &state,
                Arc::new(FakeHandle(ok.clone())),
                &mut cursor,
                &mut sink,
                &mut seeded,
                &mut shutdown,
            )
            .await;
            assert_eq!(ok.scans.load(std::sync::atomic::Ordering::SeqCst), 1);
            assert!(seeded && is_resumable(&cursor));
        }
    }
}
