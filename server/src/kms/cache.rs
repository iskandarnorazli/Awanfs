//! Bounded monotonic-TTL, revocation-epoch DEK lease cache driven exclusively by
//! [`crate::fsm::kms_lease_step`] (#899).
//!
//! Security properties:
//! - Cache key is a SHA-256 commitment over the full 7-tuple
//!   `(provider_kind, key_id, key_version, wrap_iv, wrapped_dek, aad_digest, context_json)`.
//! - Every expiry check uses `clock.monotonic_ns()` (immune to wall-clock / NTP jumps).
//! - Per-`key_id` monotonic `revocation_epoch`: any `KeyRevoked` / `KeyDisabled` response bumps
//!   the epoch, immediately evicting and zeroizing all cached DEKs for that `key_id` AND refusing
//!   insertion of any in-flight `unwrap_dek` that started under an older epoch.
//! - Plaintext DEKs live in [`SseDek`] and are zeroized on eviction, revocation, sweep, `SIGHUP`
//!   clear, and drop.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use parking_lot::Mutex;
use ring::digest::{self, SHA256};

use crate::clock::Clock;
use crate::fsm::{kms_lease_step, KmsLeaseAction, KmsLeaseEvent, KmsLeaseState};
use crate::kms::{
    BoxFuture, KmsMetrics, KmsProviderError, SseKmsProvider, WrappedDekEnvelope,
    KMS_CACHE_ENTRY_BYTES,
};
use crate::sse::{SseDek, SSE_S3_WRAPPED_LEN};

const DEK_CACHE_KEY_DOMAIN: &[u8] = b"awanfs-kms-dek-cache-v1\0";

/// Configuration for [`DekLeaseCache`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DekLeaseCacheConfig {
    pub ttl: Duration,
    pub max_entries: usize,
}

impl Default for DekLeaseCacheConfig {
    fn default() -> Self {
        Self {
            ttl: Duration::from_secs(60),
            max_entries: 4096,
        }
    }
}

impl DekLeaseCacheConfig {
    /// Clamps `max_entries` so cached DEKs never exceed `budget_bytes`.
    pub fn clamped_max_entries(&self, budget_bytes: usize) -> usize {
        let by_budget = budget_bytes / (KMS_CACHE_ENTRY_BYTES as usize).max(1);
        self.max_entries.min(by_budget)
    }

    pub fn is_enabled(&self) -> bool {
        !self.ttl.is_zero() && self.max_entries > 0
    }
}

/// Computes the collision-resistant 32-byte cache key binding all 8 unwrap inputs:
/// `(provider_kind, wrap_alg, key_id, key_version, wrap_iv, wrapped_dek, aad_digest, context_json)`.
#[allow(clippy::too_many_arguments)]
pub fn compute_dek_cache_key(
    provider_kind: u8,
    wrap_alg: u8,
    key_id: &str,
    key_version: &str,
    wrap_iv: &[u8],
    wrapped_dek: &[u8],
    aad_digest: &[u8; 32],
    context_json: &str,
) -> [u8; 32] {
    let mut ctx = digest::Context::new(&SHA256);
    ctx.update(DEK_CACHE_KEY_DOMAIN);
    ctx.update(&[provider_kind, wrap_alg]);
    ctx.update(&(key_id.len() as u32).to_be_bytes());
    ctx.update(key_id.as_bytes());
    ctx.update(&(key_version.len() as u32).to_be_bytes());
    ctx.update(key_version.as_bytes());
    ctx.update(&(wrap_iv.len() as u32).to_be_bytes());
    ctx.update(wrap_iv);
    ctx.update(&(wrapped_dek.len() as u32).to_be_bytes());
    ctx.update(wrapped_dek);
    ctx.update(aad_digest);
    ctx.update(&(context_json.len() as u32).to_be_bytes());
    ctx.update(context_json.as_bytes());
    let d = ctx.finish();
    let mut out = [0u8; 32];
    out.copy_from_slice(d.as_ref());
    out
}

struct CachedEntry {
    key_id: String,
    dek: SseDek,
    state: KmsLeaseState,
    access_seq: u64,
}

#[derive(Default)]
struct CacheInner {
    entries: HashMap<[u8; 32], CachedEntry>,
    /// LRU order queue (`(cache_key, access_seq)`); stale sequence entries are skipped lazily.
    lru: VecDeque<([u8; 32], u64)>,
    next_seq: u64,
    /// Per-`key_id` monotonic revocation epoch.
    epochs: HashMap<String, u64>,
}

impl CacheInner {
    fn epoch_for(&self, key_id: &str) -> u64 {
        self.epochs.get(key_id).copied().unwrap_or(0)
    }

    fn bump_epoch(&mut self, key_id: &str) -> u64 {
        let entry = self.epochs.entry(key_id.to_string()).or_insert(0);
        *entry = entry.saturating_add(1);
        *entry
    }

    fn bump_all_epochs(&mut self) {
        for v in self.epochs.values_mut() {
            *v = v.saturating_add(1);
        }
    }

    fn touch_lru(&mut self, cache_key: [u8; 32]) -> u64 {
        self.next_seq = self.next_seq.saturating_add(1);
        let seq = self.next_seq;
        self.lru.push_back((cache_key, seq));
        // Compact stale queue items if queue grew > 4x entries.
        let cap = (self.entries.len().max(16)) * 4;
        if self.lru.len() > cap {
            let entries = &self.entries;
            self.lru.retain(|(k, s)| {
                entries
                    .get(k)
                    .is_some_and(|e| e.access_seq == *s)
            });
        }
        seq
    }

    fn evict_one_lru(&mut self, metrics: &KmsMetrics) -> bool {
        while let Some((k, seq)) = self.lru.pop_front() {
            let matches = self
                .entries
                .get(&k)
                .is_some_and(|e| e.access_seq == seq);
            if matches {
                if let Some(removed) = self.entries.remove(&k) {
                    // Explicit FSM clear transition so every eviction is FSM-governed.
                    let (next_state, action) = kms_lease_step(removed.state, KmsLeaseEvent::Clear);
                    debug_assert_eq!(next_state, KmsLeaseState::Absent);
                    if action == KmsLeaseAction::EvictAndZeroize {
                        metrics.record_cache_eviction();
                    }
                    drop(removed);
                    return true;
                }
            }
        }
        if let Some(k) = self.entries.keys().next().copied() {
            if let Some(removed) = self.entries.remove(&k) {
                let (next_state, action) = kms_lease_step(removed.state, KmsLeaseEvent::Clear);
                debug_assert_eq!(next_state, KmsLeaseState::Absent);
                if action == KmsLeaseAction::EvictAndZeroize {
                    metrics.record_cache_eviction();
                }
                drop(removed);
                return true;
            }
        }
        false
    }
}

/// Bounded in-memory DEK lease cache driven by [`kms_lease_step`] (#899).
pub struct DekLeaseCache {
    cfg: DekLeaseCacheConfig,
    clock: Arc<dyn Clock>,
    metrics: Arc<KmsMetrics>,
    inner: Mutex<CacheInner>,
}

impl DekLeaseCache {
    pub fn new(
        cfg: DekLeaseCacheConfig,
        clock: Arc<dyn Clock>,
        metrics: Arc<KmsMetrics>,
    ) -> Arc<Self> {
        Arc::new(Self {
            cfg,
            clock,
            metrics,
            inner: Mutex::new(CacheInner::default()),
        })
    }

    pub fn config(&self) -> DekLeaseCacheConfig {
        self.cfg
    }

    pub fn len(&self) -> usize {
        self.inner.lock().entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Captures the current revocation epoch for `key_id` BEFORE initiating an outbound `unwrap_dek`.
    pub fn capture_epoch(&self, key_id: &str) -> u64 {
        let mut g = self.inner.lock();
        *g.epochs.entry(key_id.to_string()).or_insert(0)
    }

    /// Looks up a cached DEK lease for `(key_id, cache_key)`, running `fsm::kms_lease_step`.
    pub fn get(&self, key_id: &str, cache_key: [u8; 32]) -> Option<SseDek> {
        if !self.cfg.is_enabled() {
            return None;
        }
        let now_mono_ns = self.clock.monotonic_ns();
        let mut g = self.inner.lock();
        let current_epoch = g.epoch_for(key_id);
        let cur_state = g
            .entries
            .get(&cache_key)
            .map_or(KmsLeaseState::Absent, |e| e.state);
        let (next_state, action) = kms_lease_step(
            cur_state,
            KmsLeaseEvent::Lookup {
                now_mono_ns,
                current_epoch,
            },
        );
        match action {
            KmsLeaseAction::Hit => {
                let seq = g.touch_lru(cache_key);
                let dek = if let Some(entry) = g.entries.get_mut(&cache_key) {
                    entry.state = next_state;
                    entry.access_seq = seq;
                    Some(entry.dek.clone())
                } else {
                    None
                };
                if dek.is_some() {
                    self.metrics.record_cache_hit();
                } else {
                    self.metrics.record_cache_miss();
                }
                dek
            }
            KmsLeaseAction::EvictAndZeroize => {
                if let Some(removed) = g.entries.remove(&cache_key) {
                    drop(removed);
                    self.metrics.record_cache_eviction();
                }
                self.metrics.set_cache_entries(g.entries.len() as u64);
                self.metrics.record_cache_miss();
                None
            }
            KmsLeaseAction::Miss | KmsLeaseAction::Store { .. } => {
                self.metrics.record_cache_miss();
                None
            }
        }
    }

    /// Inserts a freshly unwrapped DEK into the cache if `ttl > 0` and `captured_epoch == current_epoch`.
    pub fn insert(
        &self,
        key_id: &str,
        cache_key: [u8; 32],
        dek: &SseDek,
        provider_ttl_secs: u64,
        captured_epoch: u64,
    ) {
        if !self.cfg.is_enabled() || provider_ttl_secs == 0 {
            return;
        }
        let effective_ttl = self
            .cfg
            .ttl
            .min(Duration::from_secs(provider_ttl_secs));
        let ttl_ns = effective_ttl.as_nanos().min(u64::MAX as u128) as u64;
        let now_mono_ns = self.clock.monotonic_ns();
        let mut g = self.inner.lock();
        let current_epoch = g.epoch_for(key_id);
        let cur_state = g
            .entries
            .get(&cache_key)
            .map_or(KmsLeaseState::Absent, |e| e.state);
        let (next_state, action) = kms_lease_step(
            cur_state,
            KmsLeaseEvent::Insert {
                now_mono_ns,
                ttl_ns,
                captured_epoch,
                current_epoch,
            },
        );
        match action {
            KmsLeaseAction::Store { .. } => {
                if !g.entries.contains_key(&cache_key) {
                    while g.entries.len() >= self.cfg.max_entries {
                        if !g.evict_one_lru(&self.metrics) {
                            break;
                        }
                    }
                }
                let seq = g.touch_lru(cache_key);
                g.entries.insert(
                    cache_key,
                    CachedEntry {
                        key_id: key_id.to_string(),
                        dek: dek.clone(),
                        state: next_state,
                        access_seq: seq,
                    },
                );
                self.metrics.set_cache_entries(g.entries.len() as u64);
            }
            KmsLeaseAction::EvictAndZeroize => {
                if let Some(removed) = g.entries.remove(&cache_key) {
                    drop(removed);
                    self.metrics.record_cache_eviction();
                }
                self.metrics.set_cache_entries(g.entries.len() as u64);
            }
            KmsLeaseAction::Miss | KmsLeaseAction::Hit => {}
        }
    }

    /// Bumps the revocation epoch for `key_id` and immediately evicts + zeroizes every cached DEK
    /// associated with `key_id` via `fsm::kms_lease_step(..., RevokeKey)`.
    pub fn revoke_key(&self, key_id: &str) -> usize {
        let mut g = self.inner.lock();
        g.bump_epoch(key_id);
        let victims: Vec<[u8; 32]> = g
            .entries
            .iter()
            .filter_map(|(k, e)| (e.key_id == key_id).then_some(*k))
            .collect();
        let mut evicted = 0usize;
        for k in victims {
            if let Some(entry) = g.entries.remove(&k) {
                let (next_state, action) = kms_lease_step(entry.state, KmsLeaseEvent::RevokeKey);
                debug_assert_eq!(next_state, KmsLeaseState::Absent);
                if action == KmsLeaseAction::EvictAndZeroize {
                    evicted += 1;
                    self.metrics.record_cache_eviction();
                }
                drop(entry);
            }
        }
        self.metrics.set_cache_entries(g.entries.len() as u64);
        evicted
    }

    /// Evicts and zeroizes one exact `cache_key` (used on `AccessDenied`).
    pub fn evict_entry(&self, cache_key: [u8; 32]) {
        let mut g = self.inner.lock();
        if let Some(entry) = g.entries.remove(&cache_key) {
            let (next_state, action) = kms_lease_step(entry.state, KmsLeaseEvent::Clear);
            debug_assert_eq!(next_state, KmsLeaseState::Absent);
            if action == KmsLeaseAction::EvictAndZeroize {
                self.metrics.record_cache_eviction();
            }
            drop(entry);
            self.metrics.set_cache_entries(g.entries.len() as u64);
        }
    }

    /// Sweeps expired or stale-epoch entries via `fsm::kms_lease_step(..., Sweep)`.
    pub fn sweep(&self) -> usize {
        let now_mono_ns = self.clock.monotonic_ns();
        let mut g = self.inner.lock();
        let mut to_remove = Vec::new();
        for (&k, entry) in &g.entries {
            let current_epoch = g.epoch_for(&entry.key_id);
            let (next_state, action) = kms_lease_step(
                entry.state,
                KmsLeaseEvent::Sweep {
                    now_mono_ns,
                    current_epoch,
                },
            );
            if action == KmsLeaseAction::EvictAndZeroize {
                debug_assert_eq!(next_state, KmsLeaseState::Absent);
                to_remove.push(k);
            }
        }
        let mut removed = 0usize;
        for k in to_remove {
            if let Some(entry) = g.entries.remove(&k) {
                drop(entry);
                removed += 1;
                self.metrics.record_cache_eviction();
            }
        }
        self.metrics.set_cache_entries(g.entries.len() as u64);
        removed
    }

    /// Clears and zeroizes every cached DEK immediately (e.g. on Unix `SIGHUP`), bumping all
    /// tracked revocation epochs so concurrent in-flight unwraps cannot re-populate stale keys.
    pub fn clear(&self) -> usize {
        let mut g = self.inner.lock();
        g.bump_all_epochs();
        let keys: Vec<[u8; 32]> = g.entries.keys().copied().collect();
        let mut cleared = 0usize;
        for k in keys {
            if let Some(entry) = g.entries.remove(&k) {
                let (next_state, action) = kms_lease_step(entry.state, KmsLeaseEvent::Clear);
                debug_assert_eq!(next_state, KmsLeaseState::Absent);
                if action == KmsLeaseAction::EvictAndZeroize {
                    cleared += 1;
                    self.metrics.record_cache_eviction();
                }
                drop(entry);
            }
        }
        g.lru.clear();
        self.metrics.set_cache_entries(0);
        cleared
    }

    /// Spawns a periodic background sweeper task (`min(ttl/2, 30s).max(1s)`) and on Unix also
    /// flushes the cache on `SIGHUP`.
    pub fn spawn_background_tasks(self: &Arc<Self>) {
        if !self.cfg.is_enabled() {
            return;
        }
        let interval = (self.cfg.ttl / 2)
            .min(Duration::from_secs(30))
            .max(Duration::from_secs(1));
        let cache = Arc::clone(self);
        tokio::spawn(async move {
            #[cfg(unix)]
            let mut hup = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup()).ok();
            loop {
                #[cfg(unix)]
                {
                    let flushed = match hup.as_mut() {
                        Some(h) => tokio::select! {
                            _ = tokio::time::sleep(interval) => false,
                            _ = h.recv() => true,
                        },
                        None => {
                            tokio::time::sleep(interval).await;
                            false
                        }
                    };
                    if flushed {
                        let n = cache.clear();
                        eprintln!("KMS DEK lease cache cleared on SIGHUP ({} entries zeroized)", n);
                    } else {
                        cache.sweep();
                    }
                }
                #[cfg(not(unix))]
                {
                    tokio::time::sleep(interval).await;
                    cache.sweep();
                }
            }
        });
    }
}

/// [`SseKmsProvider`] decorator wrapping an external provider with [`DekLeaseCache`] (#899).
pub struct CachedKmsProvider {
    inner: Arc<dyn SseKmsProvider>,
    cache: Arc<DekLeaseCache>,
}

impl CachedKmsProvider {
    pub fn new(inner: Arc<dyn SseKmsProvider>, cache: Arc<DekLeaseCache>) -> Self {
        Self { inner, cache }
    }

    pub fn cache(&self) -> &Arc<DekLeaseCache> {
        &self.cache
    }
}

impl SseKmsProvider for CachedKmsProvider {
    fn provider_kind(&self) -> u8 {
        self.inner.provider_kind()
    }

    fn provider_name(&self) -> &'static str {
        self.inner.provider_name()
    }

    fn key_exists<'a>(&'a self, key_id: &'a str) -> BoxFuture<'a, Result<bool, KmsProviderError>> {
        Box::pin(async move {
            let res = self.inner.key_exists(key_id).await;
            if let Err(KmsProviderError::KeyRevoked { .. } | KmsProviderError::KeyDisabled { .. }) =
                &res
            {
                self.cache.revoke_key(key_id);
            }
            res
        })
    }

    fn wrap_dek<'a>(
        &'a self,
        key_id: &'a str,
        dek: &'a SseDek,
        aad_digest: &'a [u8; 32],
        context_json: &'a str,
    ) -> BoxFuture<'a, Result<WrappedDekEnvelope, KmsProviderError>> {
        Box::pin(async move {
            let res = self
                .inner
                .wrap_dek(key_id, dek, aad_digest, context_json)
                .await;
            if let Err(KmsProviderError::KeyRevoked { .. } | KmsProviderError::KeyDisabled { .. }) =
                &res
            {
                self.cache.revoke_key(key_id);
            }
            res
        })
    }

    fn unwrap_dek<'a>(
        &'a self,
        key_id: &'a str,
        key_version: &'a str,
        wrap_alg: u8,
        wrap_iv: &'a [u8],
        wrapped_dek: &'a [u8],
        aad_digest: &'a [u8; 32],
        context_json: &'a str,
    ) -> BoxFuture<'a, Result<(SseDek, u64), KmsProviderError>> {
        Box::pin(async move {
            let cache_key = compute_dek_cache_key(
                self.inner.provider_kind(),
                wrap_alg,
                key_id,
                key_version,
                wrap_iv,
                wrapped_dek,
                aad_digest,
                context_json,
            );
            if let Some(dek) = self.cache.get(key_id, cache_key) {
                return Ok((dek, self.cache.config().ttl.as_secs()));
            }
            let captured_epoch = self.cache.capture_epoch(key_id);
            match self
                .inner
                .unwrap_dek(
                    key_id,
                    key_version,
                    wrap_alg,
                    wrap_iv,
                    wrapped_dek,
                    aad_digest,
                    context_json,
                )
                .await
            {
                Ok((dek, provider_ttl_secs)) => {
                    self.cache.insert(
                        key_id,
                        cache_key,
                        &dek,
                        provider_ttl_secs,
                        captured_epoch,
                    );
                    Ok((dek, provider_ttl_secs))
                }
                Err(err) => {
                    match &err {
                        KmsProviderError::KeyRevoked { .. }
                        | KmsProviderError::KeyDisabled { .. }
                        | KmsProviderError::KeyNotFound => {
                            self.cache.revoke_key(key_id);
                        }
                        KmsProviderError::AccessDenied { .. } => {
                            self.cache.evict_entry(cache_key);
                        }
                        _ => {}
                    }
                    Err(err)
                }
            }
        })
    }

    fn unwrap_dek_legacy_v1<'a>(
        &'a self,
        key_id: &'a str,
        wrap_nonce: [u8; 12],
        wrapped_dek: &'a [u8; SSE_S3_WRAPPED_LEN],
        context_json: &'a str,
    ) -> BoxFuture<'a, Result<SseDek, KmsProviderError>> {
        self.inner
            .unwrap_dek_legacy_v1(key_id, wrap_nonce, wrapped_dek, context_json)
    }

    fn health_check<'a>(&'a self) -> BoxFuture<'a, Result<(), KmsProviderError>> {
        self.inner.health_check()
    }

    fn clear_cache(&self) {
        self.cache.clear();
    }
}
