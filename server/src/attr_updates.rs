//! Side map for `0x200` attribute-update needles (`Decision 56`, `#203`).
//!
//! Lives in the `index_and_volumes` layer (`layers.json`) so both `http_s3_router`
//! (`server/src/s3_api.rs`) and `cluster_control` (`server/src/cluster/partition_store.rs`)
//! share the exact same attribute-update store without crossing layer fences.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use parking_lot::RwLock;

use crate::cache::PayloadCache;

#[inline]
pub fn key_hash_of(key: &str) -> u64 {
    xxhash_rust::xxh3::xxh3_64(key.as_bytes())
}

#[derive(Default)]
struct AttrUpdateMapState {
    map: HashMap<(u32, u64, u64), Vec<crate::fsm::KeyAttrUpdate>>,
    total_updates: usize,
}

/// Side map from `(bucket_id, key_hash, target_version_id)` to the latest live `0x200`
/// attribute-update needle location per `AttrGroup`. Only updated objects hold entries.
#[derive(Default)]
pub struct AttrUpdateStore {
    inner: RwLock<AttrUpdateMapState>,
    entry_count: AtomicU64,
    estimated: AtomicUsize,
}

impl AttrUpdateStore {
    /// Approximate heap bytes per updated object entry with one group update.
    pub const fn side_map_entry_bytes() -> usize {
        std::mem::size_of::<(u32, u64, u64)>()
            + std::mem::size_of::<Vec<crate::fsm::KeyAttrUpdate>>()
            + 8
            + std::mem::size_of::<crate::fsm::KeyAttrUpdate>()
    }

    fn recompute_locked(state: &AttrUpdateMapState) -> usize {
        if state.map.is_empty() {
            return 0;
        }
        let slot_bytes = std::mem::size_of::<(u32, u64, u64)>()
            + std::mem::size_of::<Vec<crate::fsm::KeyAttrUpdate>>()
            + 8;
        state.map.capacity() * slot_bytes
            + state.total_updates * std::mem::size_of::<crate::fsm::KeyAttrUpdate>()
    }

    fn finish_write(&self, state: &AttrUpdateMapState, cache: Option<&PayloadCache>) {
        let len = state.map.len() as u64;
        let bytes = Self::recompute_locked(state);
        self.entry_count.store(len, Ordering::Release);
        self.estimated.store(bytes, Ordering::Release);
        if let Some(c) = cache {
            c.set_reserved_bytes(bytes);
        }
    }

    pub fn has_updates(&self) -> bool {
        self.entry_count.load(Ordering::Acquire) > 0
    }

    pub fn entry_count(&self) -> usize {
        self.entry_count.load(Ordering::Acquire) as usize
    }

    pub fn estimated_bytes(&self) -> usize {
        self.estimated.load(Ordering::Acquire)
    }

    pub fn get(&self, b_id: u32, key: &str, target_version_id: u64) -> Vec<crate::fsm::KeyAttrUpdate> {
        if !self.has_updates() {
            return Vec::new();
        }
        let h = key_hash_of(key);
        self.inner
            .read()
            .map
            .get(&(b_id, h, target_version_id))
            .cloned()
            .unwrap_or_default()
    }

    pub fn max_ts(&self, b_id: u32, key: &str, target_version_id: u64) -> Option<u64> {
        if !self.has_updates() {
            return None;
        }
        let h = key_hash_of(key);
        self.inner
            .read()
            .map
            .get(&(b_id, h, target_version_id))
            .and_then(|v| v.iter().map(|u| u.created_at_ns).max())
    }

    pub fn set_for_target(
        &self,
        b_id: u32,
        key: &str,
        target_version_id: u64,
        updates: Vec<crate::fsm::KeyAttrUpdate>,
        cache: Option<&PayloadCache>,
    ) {
        let h = key_hash_of(key);
        let mut guard = self.inner.write();
        if let Some(old) = guard.map.remove(&(b_id, h, target_version_id)) {
            guard.total_updates = guard.total_updates.saturating_sub(old.len());
        }
        if !updates.is_empty() {
            guard.total_updates += updates.len();
            guard.map.insert((b_id, h, target_version_id), updates);
        }
        self.finish_write(&guard, cache);
    }

    pub fn remove_target(
        &self,
        b_id: u32,
        key: &str,
        target_version_id: u64,
        cache: Option<&PayloadCache>,
    ) -> Vec<crate::fsm::KeyAttrUpdate> {
        if !self.has_updates() {
            return Vec::new();
        }
        let h = key_hash_of(key);
        let mut guard = self.inner.write();
        let removed = guard.map.remove(&(b_id, h, target_version_id)).unwrap_or_default();
        if !removed.is_empty() {
            guard.total_updates = guard.total_updates.saturating_sub(removed.len());
            self.finish_write(&guard, cache);
        }
        removed
    }

    pub fn live_groups_at(
        &self,
        b_id: u32,
        key: &str,
        target_version_id: u64,
        vol_offset: u64,
    ) -> Vec<crate::attrs::AttrGroup> {
        if !self.has_updates() {
            return Vec::new();
        }
        let h = key_hash_of(key);
        self.inner
            .read()
            .map
            .get(&(b_id, h, target_version_id))
            .map(|list| {
                list.iter()
                    .filter(|u| u.vol_offset == vol_offset)
                    .map(|u| u.group)
                    .collect()
            })
            .unwrap_or_default()
    }

    pub fn move_offset(
        &self,
        b_id: u32,
        key: &str,
        target_version_id: u64,
        g_old: u64,
        g_new: u64,
        new_total_len: u64,
    ) -> usize {
        if !self.has_updates() {
            return 0;
        }
        let h = key_hash_of(key);
        let mut guard = self.inner.write();
        let Some(list) = guard.map.get_mut(&(b_id, h, target_version_id)) else {
            return 0;
        };
        let mut moved = 0usize;
        for u in list.iter_mut() {
            if u.vol_offset == g_old {
                u.vol_offset = g_new;
                u.total_len = new_total_len;
                moved += 1;
            }
        }
        moved
    }
}
