//! awan-storage/server/src/meta_index.rs
//! High-Performance Columnar Struct-of-Arrays (SoA) Object Metadata Index
//! Zero-allocation in-memory metadata substrate with 64-byte packed records,
//! arena-backed key indexing, and O(1) hash table lookup.

use std::collections::{BTreeMap, HashMap};
#[cfg(any(test, debug_assertions, feature = "fault-injection"))]
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use parking_lot::RwLock;
use xxhash_rust::xxh3::xxh3_64_with_seed;
use crate::spill::SpillIndex;

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub struct ObjectMeta {
    pub key_hash: u64,
    pub bucket_flags: u64,
    pub vol_offset: u64,
    pub size: u64,
    pub etag_hi: u64,
    pub etag_lo: u64,
    pub created_at: u64,
    pub key_slice: u64,
}

const _: () = assert!(std::mem::size_of::<ObjectMeta>() == 64);

// Backward-compatibility alias
pub type AwanObjectMeta = ObjectMeta;

pub const FLAG_ACTIVE: u16 = 0x0001;
pub const FLAG_TOMBSTONE: u16 = 0x0002;
pub const FLAG_MULTIPART: u16 = 0x0004;
pub const FLAG_SHARED_REF: u16 = 0x0008;
pub const FLAG_ZERO_BYTE: u16 = 0x0010;
/// The payload is compressed (`compress.rs`, #51); only in format 2 volumes.
pub const FLAG_COMPRESSED: u16 = 0x0020;
/// A version of a key in a versioned bucket (`versions.rs`, #31): its creation time is its id.
pub const FLAG_VERSIONED: u16 = 0x0040;
/// With `FLAG_VERSIONED`: the null version (Suspended buckets).
pub const FLAG_NULL_ID: u16 = 0x0080;
/// A tombstone removing one version; its 8-byte payload is the id (0 for null).
pub const FLAG_VERSION_DELETE: u16 = 0x0100;
/// Attribute-update delta needle (decision 43 & 56, #150 stage 2, #203). Payload holds
/// `target_version_id: u64 LE || encoded Attrs block`; `0` targets an unversioned object or null version.
pub const FLAG_ATTR_UPDATE: u16 = 0x0200;
/// The needle carries an attributes block (format 3, `crate::attrs`, #150): HEAD and GET read
/// it; rows without the flag read nothing more than they did before.
pub const FLAG_ATTRS: u16 = 0x0400;

pub const AWAN_FLAG_ACTIVE: u16 = FLAG_ACTIVE;
pub const AWAN_FLAG_TOMBSTONE: u16 = FLAG_TOMBSTONE;
pub const AWAN_FLAG_MULTIPART: u16 = FLAG_MULTIPART;
pub const AWAN_FLAG_SHARED_REF: u16 = FLAG_SHARED_REF;
pub const AWAN_FLAG_ZERO_BYTE: u16 = FLAG_ZERO_BYTE;

pub const OK: i32 = 0;
pub const ERR_NOT_FOUND: i32 = -1;
pub const ERR_BUCKET_NOT_FOUND: i32 = -2;
pub const ERR_BUCKET_NOT_EMPTY: i32 = -3;
pub const ERR_PRECONDITION: i32 = -4;
pub const ERR_CAPACITY: i32 = -5;
pub const ERR_INVALID_ARG: i32 = -6;
pub const ERR_SPILL: i32 = -7;

/// Maximum bucket id representable in `NeedleHeader.bucket_id` (`u16`).
pub const MAX_BUCKET_ID: u32 = u16::MAX as u32;
pub const ERR_PANIC: i32 = -999;

pub const AWAN_OK: i32 = OK;
pub const AWAN_ERR_NOT_FOUND: i32 = ERR_NOT_FOUND;
pub const AWAN_ERR_BUCKET_NOT_FOUND: i32 = ERR_BUCKET_NOT_FOUND;
pub const AWAN_ERR_BUCKET_NOT_EMPTY: i32 = ERR_BUCKET_NOT_EMPTY;
pub const AWAN_ERR_PRECONDITION: i32 = ERR_PRECONDITION;
pub const AWAN_ERR_CAPACITY: i32 = ERR_CAPACITY;
pub const AWAN_ERR_INVALID_ARG: i32 = ERR_INVALID_ARG;
pub const AWAN_ERR_SPILL: i32 = ERR_SPILL;
pub const AWAN_ERR_PANIC: i32 = ERR_PANIC;

#[inline]
pub fn pack_bucket_flags(bucket_id: u32, part_count: u16, flags: u16) -> u64 {
    ((bucket_id as u64) << 32) | ((part_count as u64) << 16) | (flags as u64)
}

#[inline]
pub fn unpack_bucket_id(bucket_flags: u64) -> u32 {
    (bucket_flags >> 32) as u32
}

#[inline]
pub fn unpack_part_count(bucket_flags: u64) -> u16 {
    ((bucket_flags >> 16) & 0xFFFF) as u16
}

#[inline]
pub fn unpack_flags(bucket_flags: u64) -> u16 {
    (bucket_flags & 0xFFFF) as u16
}

#[inline]
pub fn pack_key_slice(arena_offset: usize, key_len: u16) -> u64 {
    ((arena_offset as u64) << 16) | (key_len as u64)
}

#[inline]
pub fn unpack_key_slice(key_slice: u64) -> (usize, usize) {
    let offset = (key_slice >> 16) as usize;
    let len = (key_slice & 0xFFFF) as usize;
    (offset, len)
}

// Global negative-control fault injection flag for Gate testing (#860: excluded from release builds)
#[cfg(any(test, debug_assertions, feature = "fault-injection"))]
static FAULT_DISABLE_KEY_VERIFICATION: AtomicBool = AtomicBool::new(false);

#[cfg(any(test, debug_assertions, feature = "fault-injection"))]
pub fn set_fault_disable_key_verification(disable: bool) {
    FAULT_DISABLE_KEY_VERIFICATION.store(disable, Ordering::SeqCst);
}

/// Columnar Struct-of-Arrays (SoA) Index Tables
pub struct ColumnarObjectTable {
    pub key_hashes: Vec<u64>,
    pub bucket_flags: Vec<u64>,
    pub vol_offsets: Vec<u64>,
    pub sizes: Vec<u64>,
    pub etags_hi: Vec<u64>,
    pub etags_lo: Vec<u64>,
    pub created_ats: Vec<u64>,
    pub key_slices: Vec<u64>,
}

impl ColumnarObjectTable {
    pub fn with_capacity(cap: usize) -> Self {
        Self {
            key_hashes: Vec::with_capacity(cap),
            bucket_flags: Vec::with_capacity(cap),
            vol_offsets: Vec::with_capacity(cap),
            sizes: Vec::with_capacity(cap),
            etags_hi: Vec::with_capacity(cap),
            etags_lo: Vec::with_capacity(cap),
            created_ats: Vec::with_capacity(cap),
            key_slices: Vec::with_capacity(cap),
        }
    }

    pub fn push(&mut self, meta: &ObjectMeta) -> usize {
        let idx = self.key_hashes.len();
        self.key_hashes.push(meta.key_hash);
        self.bucket_flags.push(meta.bucket_flags);
        self.vol_offsets.push(meta.vol_offset);
        self.sizes.push(meta.size);
        self.etags_hi.push(meta.etag_hi);
        self.etags_lo.push(meta.etag_lo);
        self.created_ats.push(meta.created_at);
        self.key_slices.push(meta.key_slice);
        idx
    }

    pub fn update(&mut self, idx: usize, meta: &ObjectMeta) {
        self.key_hashes[idx] = meta.key_hash;
        self.bucket_flags[idx] = meta.bucket_flags;
        self.vol_offsets[idx] = meta.vol_offset;
        self.sizes[idx] = meta.size;
        self.etags_hi[idx] = meta.etag_hi;
        self.etags_lo[idx] = meta.etag_lo;
        self.created_ats[idx] = meta.created_at;
        self.key_slices[idx] = meta.key_slice;
    }

    pub fn get(&self, idx: usize) -> ObjectMeta {
        ObjectMeta {
            key_hash: self.key_hashes[idx],
            bucket_flags: self.bucket_flags[idx],
            vol_offset: self.vol_offsets[idx],
            size: self.sizes[idx],
            etag_hi: self.etags_hi[idx],
            etag_lo: self.etags_lo[idx],
            created_at: self.created_ats[idx],
            key_slice: self.key_slices[idx],
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct BucketUsage {
    pub objects: u64,
    pub bytes: u64,
}

pub struct BucketEntry {
    pub id: u32,
    pub namespace: String,
    pub name: String,
    /// Lexicographical map from UTF-8 key bytes -> SoA row index
    pub key_index: BTreeMap<Vec<u8>, usize>,
    pub current_objects: u64,
    pub current_bytes: u64,
}

pub struct StorageEngine {
    pub max_objects: usize,
    pub key_arena: Vec<u8>,
    pub table: ColumnarObjectTable,
    pub buckets: HashMap<u32, BucketEntry>,
    pub bucket_names: HashMap<String, HashMap<String, u32>>,
    pub next_bucket_id: u32,
    /// Open addressing / hash table: (bucket_id, key_hash) -> Vec of SoA row indices
    pub hash_slots: HashMap<(u32, u64), Vec<usize>>,
    pub slab_bytes: usize,
    pub spill_index: Option<SpillIndex>,
    /// Active upfront slot reservations for unindexed keys (`spill_index.is_none()`), keyed by
    /// `(bucket_id, key) -> (generation, refcount)`.
    reserved_keys: HashMap<(u32, Vec<u8>), (u64, usize)>,
    /// Monotonic generation counter for `reserved_keys` entries (`0` is reserved for unreserved
    /// guards) so a stale `CapacityReservation` invalidated by a concurrent commit can never
    /// drop or share a newer writer's reservation (#849).
    next_reservation_gen: u64,
    /// Tombstoned SoA row indices available for reuse without growing `table` (#849).
    free_rows: Vec<usize>,
    /// Live UTF-8 key bytes currently referenced by active rows in `key_arena` (#849).
    live_key_bytes: usize,
    /// Dead UTF-8 key bytes left in `key_arena` by deleted rows awaiting compaction (#849).
    dead_key_bytes: usize,
}

/// RAII capacity guard holding a slot in `StorageEngine::reserved_keys` until committed or dropped.
pub struct CapacityReservation {
    engine: Option<Arc<RwLock<StorageEngine>>>,
    bucket_id: u32,
    key: Vec<u8>,
    reserved: bool,
    generation: u64,
}

impl std::fmt::Debug for CapacityReservation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CapacityReservation")
            .field("bucket_id", &self.bucket_id)
            .field("key_len", &self.key.len())
            .field("reserved", &self.reserved)
            .field("generation", &self.generation)
            .finish()
    }
}

impl CapacityReservation {
    /// Reserves capacity for `(bucket_id, key)` when the engine is bounded (`spill_index.is_none()`)
    /// and the key is not already indexed in memory.
    pub fn acquire(
        engine: &Arc<RwLock<StorageEngine>>,
        bucket_id: u32,
        key: &[u8],
    ) -> Result<Self, i32> {
        {
            let guard = engine.read();
            if key.is_empty() || key.len() > 1024 {
                return Err(ERR_INVALID_ARG);
            }
            let bucket = guard.buckets.get(&bucket_id).ok_or(ERR_BUCKET_NOT_FOUND)?;
            if guard.spill_index.is_some() || bucket.key_index.contains_key(key) {
                return Ok(Self {
                    engine: None,
                    bucket_id,
                    key: Vec::new(),
                    reserved: false,
                    generation: 0,
                });
            }
        }
        let gen_opt = engine.write().try_reserve_slot_gen(bucket_id, key)?;
        let reserved = gen_opt.is_some();
        Ok(Self {
            engine: reserved.then(|| Arc::clone(engine)),
            bucket_id,
            key: if reserved { key.to_vec() } else { Vec::new() },
            reserved,
            generation: gen_opt.unwrap_or(0),
        })
    }

    /// Re-verifies capacity (or acquires a reservation if an existing key was deleted while
    /// streaming without `lock_key`) before committing a streamed needle.
    pub fn ensure_room(
        &mut self,
        engine: &Arc<RwLock<StorageEngine>>,
        bucket_id: u32,
        key: &[u8],
    ) -> Result<(), i32> {
        {
            let guard = engine.read();
            if let Some(bucket) = guard.buckets.get(&bucket_id) {
                if guard.spill_index.is_some() || bucket.key_index.contains_key(key) {
                    return Ok(());
                }
                if self.reserved
                    && self.bucket_id == bucket_id
                    && self.key.as_slice() == key
                    && guard.has_active_reservation_gen(bucket_id, key, self.generation)
                    && guard.has_room_with_reserved(bucket_id, key).is_ok()
                {
                    return Ok(());
                }
            } else if !self.reserved {
                return Err(ERR_BUCKET_NOT_FOUND);
            }
        }
        let mut guard = engine.write();
        if self.reserved {
            let same_key = self.bucket_id == bucket_id && self.key.as_slice() == key;
            if same_key && guard.has_active_reservation_gen(bucket_id, key, self.generation) {
                match guard.has_room_with_reserved(bucket_id, key) {
                    Ok(()) => return Ok(()),
                    Err(e) => {
                        guard.release_slot_gen(self.bucket_id, &self.key, self.generation);
                        self.engine = None;
                        self.reserved = false;
                        self.generation = 0;
                        return Err(e);
                    }
                }
            }
            guard.release_slot_gen(self.bucket_id, &self.key, self.generation);
            self.engine = None;
            self.reserved = false;
            self.generation = 0;
        }
        match guard.try_reserve_slot_gen(bucket_id, key) {
            Ok(Some(generation)) => {
                self.engine = Some(Arc::clone(engine));
                self.bucket_id = bucket_id;
                self.key = key.to_vec();
                self.reserved = true;
                self.generation = generation;
                Ok(())
            }
            Ok(None) => Ok(()),
            Err(e) => Err(e),
        }
    }

    pub(crate) fn is_reserved_for(&self, bucket_id: u32, key: &[u8]) -> bool {
        self.reserved && self.bucket_id == bucket_id && self.key.as_slice() == key
    }

    /// Releases this reservation while the caller already holds `&mut StorageEngine`.
    pub(crate) fn release_in(&mut self, engine: &mut StorageEngine) {
        if self.reserved {
            engine.release_slot_gen(self.bucket_id, &self.key, self.generation);
            self.engine = None;
            self.reserved = false;
            self.generation = 0;
        }
    }

    /// Consumes this reservation and inserts the object atomically under one `engine.write()`.
    #[allow(clippy::too_many_arguments)]
    pub fn commit_put_at(
        mut self,
        engine: &Arc<RwLock<StorageEngine>>,
        bucket_id: u32,
        key: &[u8],
        vol_offset: u64,
        size: u64,
        etag_hi: u64,
        etag_lo: u64,
        part_count: u16,
        flags: u16,
        created_at_ms: u64,
    ) -> Result<(), i32> {
        let mut guard = engine.write();
        self.release_in(&mut guard);
        guard.put_object_at(
            bucket_id,
            key,
            vol_offset,
            size,
            etag_hi,
            etag_lo,
            part_count,
            flags,
            created_at_ms,
        )
    }
}

impl Drop for CapacityReservation {
    fn drop(&mut self) {
        if self.reserved {
            if let Some(engine) = self.engine.take() {
                engine
                    .write()
                    .release_slot_gen(self.bucket_id, &self.key, self.generation);
            }
            self.reserved = false;
            self.generation = 0;
        }
    }
}

pub type AwanStorageEngine = StorageEngine;

/// Milliseconds since the epoch, for the callers of `put_object` that pass no time (the FFI
/// path). Before #158 every insert read it here; the server's own paths pass their clock's.
fn wall_clock_ms() -> u64 {
    use crate::clock::Clock;
    crate::clock::SystemClock.now_ns() / 1_000_000
}

impl StorageEngine {
    pub fn new(max_objects: usize, key_arena_bytes: usize, slab_bytes: usize) -> Self {
        let _heap_guard = crate::memory::BootHeapGuard::enter(crate::memory::BootHeapPart::HotTable);
        Self {
            max_objects,
            key_arena: Vec::with_capacity(key_arena_bytes),
            table: ColumnarObjectTable::with_capacity(max_objects.min(1_000_000)),
            buckets: HashMap::new(),
            bucket_names: HashMap::new(),
            next_bucket_id: 1,
            hash_slots: HashMap::with_capacity(max_objects.min(1_000_000)),
            slab_bytes,
            spill_index: None,
            reserved_keys: HashMap::new(),
            next_reservation_gen: 1,
            free_rows: Vec::new(),
            live_key_bytes: 0,
            dead_key_bytes: 0,
        }
    }

    pub fn attach_spill_index(&mut self, spill: SpillIndex) {
        self.spill_index = Some(spill);
    }

    pub fn create_bucket(&mut self, name: &str) -> Result<u32, i32> {
        self.create_bucket_in("", name)
    }

    pub fn create_bucket_in(&mut self, namespace: &str, name: &str) -> Result<u32, i32> {
        if name.len() < 3 || name.len() > 63 {
            return Err(ERR_INVALID_ARG);
        }
        if let Some(&id) = self.bucket_names.get(namespace).and_then(|m| m.get(name)) {
            return Ok(id);
        }
        if self.next_bucket_id > MAX_BUCKET_ID {
            return Err(ERR_CAPACITY);
        }
        let id = self.next_bucket_id;
        self.next_bucket_id = id.saturating_add(1);
        self.bucket_names
            .entry(namespace.to_string())
            .or_default()
            .insert(name.to_string(), id);
        self.buckets.insert(
            id,
            BucketEntry {
                id,
                namespace: namespace.to_string(),
                name: name.to_string(),
                key_index: BTreeMap::new(),
                current_objects: 0,
                current_bytes: 0,
            },
        );
        Ok(id)
    }

    pub fn restore_bucket(&mut self, id: u32, name: &str) {
        self.restore_bucket_in(id, "", name);
    }

    pub fn restore_bucket_in(&mut self, id: u32, namespace: &str, name: &str) {
        let _heap_guard = crate::memory::BootHeapGuard::enter(crate::memory::BootHeapPart::HotTable);
        if id >= self.next_bucket_id {
            self.next_bucket_id = id.saturating_add(1);
        }
        self.bucket_names
            .entry(namespace.to_string())
            .or_default()
            .insert(name.to_string(), id);
        self.buckets.entry(id).or_insert_with(|| BucketEntry {
            id,
            namespace: namespace.to_string(),
            name: name.to_string(),
            key_index: BTreeMap::new(),
            current_objects: 0,
            current_bytes: 0,
        });
    }

    pub fn lookup_bucket(&self, name: &str) -> Result<u32, i32> {
        self.lookup_bucket_in("", name)
    }

    pub fn lookup_bucket_in(&self, namespace: &str, name: &str) -> Result<u32, i32> {
        self.bucket_names
            .get(namespace)
            .and_then(|m| m.get(name))
            .copied()
            .ok_or(ERR_BUCKET_NOT_FOUND)
    }

    pub fn bucket_usage(&self, bucket_id: u32) -> Option<BucketUsage> {
        self.buckets.get(&bucket_id).map(|b| BucketUsage {
            objects: b.current_objects,
            bytes: b.current_bytes,
        })
    }

    pub fn delete_bucket(&mut self, bucket_id: u32) -> Result<(), i32> {
        let bucket = self.buckets.get(&bucket_id).ok_or(ERR_BUCKET_NOT_FOUND)?;
        if !bucket.key_index.is_empty() || bucket.current_objects > 0 {
            return Err(ERR_BUCKET_NOT_EMPTY);
        }
        let ns = bucket.namespace.clone();
        let name = bucket.name.clone();
        self.buckets.remove(&bucket_id);
        if let Some(map) = self.bucket_names.get_mut(&ns) {
            map.remove(&name);
            if map.is_empty() {
                self.bucket_names.remove(&ns);
            }
        }
        Ok(())
    }

    pub fn update_object_offset(&mut self, bucket_id: u32, key: &[u8], new_offset: u64) -> Result<(), i32> {
        let bucket = self.buckets.get_mut(&bucket_id).ok_or(ERR_BUCKET_NOT_FOUND)?;
        if let Some(&row_idx) = bucket.key_index.get(key) {
            self.table.vol_offsets[row_idx] = new_offset;
            return Ok(());
        }
        if let Some(ref spill) = self.spill_index {
            match spill.get(bucket_id, key) {
                Ok(Some(mut meta)) => {
                    meta.vol_offset = new_offset;
                    spill.put(bucket_id, key, &meta).map_err(|_| ERR_SPILL)?;
                    return Ok(());
                }
                Ok(None) => {}
                Err(_) => return Err(ERR_SPILL),
            }
        }
        Err(ERR_NOT_FOUND)
    }

    #[inline]
    fn live_rows(&self) -> usize {
        self.table.key_hashes.len().saturating_sub(self.free_rows.len())
    }

    fn remove_hash_slot(&mut self, bucket_id: u32, key_hash: u64, row_idx: usize) {
        if let std::collections::hash_map::Entry::Occupied(mut entry) =
            self.hash_slots.entry((bucket_id, key_hash))
        {
            let slots = entry.get_mut();
            if let Some(pos) = slots.iter().position(|&idx| idx == row_idx) {
                slots.swap_remove(pos);
            }
            if slots.is_empty() {
                entry.remove();
            }
        }
    }

    fn compact_key_arena(&mut self) {
        if self.live_key_bytes == 0 {
            if self.key_arena.capacity() > 64 * 1024 {
                self.key_arena = Vec::new();
            } else {
                self.key_arena.clear();
            }
            self.dead_key_bytes = 0;
            return;
        }
        let mut new_arena = Vec::with_capacity(self.live_key_bytes);
        for bucket in self.buckets.values() {
            if bucket.key_index.is_empty() {
                continue;
            }
            for (key, &row_idx) in &bucket.key_index {
                let new_offset = new_arena.len();
                new_arena.extend_from_slice(key);
                self.table.key_slices[row_idx] = pack_key_slice(new_offset, key.len() as u16);
            }
        }
        debug_assert_eq!(new_arena.len(), self.live_key_bytes);
        self.key_arena = new_arena;
        self.dead_key_bytes = 0;
    }

    fn reserved_slots_in_use(&self) -> usize {
        self.reserved_keys
            .keys()
            .filter(|(b_id, key)| {
                self.buckets
                    .get(b_id)
                    .is_some_and(|b| !b.key_index.contains_key(key.as_slice()))
            })
            .count()
    }

    fn has_active_reservation_gen(&self, bucket_id: u32, key: &[u8], generation: u64) -> bool {
        generation != 0
            && !self.reserved_keys.is_empty()
            && self
                .reserved_keys
                .iter()
                .any(|((b, k), &(g, _))| *b == bucket_id && k.as_slice() == key && g == generation)
    }

    fn try_reserve_slot_gen(&mut self, bucket_id: u32, key: &[u8]) -> Result<Option<u64>, i32> {
        if key.is_empty() || key.len() > 1024 {
            return Err(ERR_INVALID_ARG);
        }
        let bucket = self.buckets.get(&bucket_id).ok_or(ERR_BUCKET_NOT_FOUND)?;
        if self.spill_index.is_some() || bucket.key_index.contains_key(key) {
            return Ok(None);
        }
        let map_key = (bucket_id, key.to_vec());
        if let Some((generation, count)) = self.reserved_keys.get_mut(&map_key) {
            *count += 1;
            return Ok(Some(*generation));
        }
        if self.live_rows().saturating_add(self.reserved_slots_in_use()) >= self.max_objects {
            return Err(ERR_CAPACITY);
        }
        let generation = self.next_reservation_gen;
        self.next_reservation_gen = self.next_reservation_gen.wrapping_add(1).max(1);
        self.reserved_keys.insert(map_key, (generation, 1));
        Ok(Some(generation))
    }

    fn release_slot_gen(&mut self, bucket_id: u32, key: &[u8], generation: u64) {
        if self.reserved_keys.is_empty() || generation == 0 {
            return;
        }
        let map_key = (bucket_id, key.to_vec());
        if let std::collections::hash_map::Entry::Occupied(mut entry) =
            self.reserved_keys.entry(map_key)
        {
            let (active_gen, count) = entry.get_mut();
            if *active_gen != generation {
                return;
            }
            if *count > 1 {
                *count -= 1;
            } else {
                entry.remove();
            }
        }
    }

    pub fn try_reserve_slot(&mut self, bucket_id: u32, key: &[u8]) -> Result<bool, i32> {
        self.try_reserve_slot_gen(bucket_id, key).map(|g| g.is_some())
    }

    pub fn release_slot(&mut self, bucket_id: u32, key: &[u8]) {
        if self.reserved_keys.is_empty() {
            return;
        }
        let map_key = (bucket_id, key.to_vec());
        if let std::collections::hash_map::Entry::Occupied(mut entry) =
            self.reserved_keys.entry(map_key)
        {
            let (_, count) = entry.get_mut();
            if *count > 1 {
                *count -= 1;
            } else {
                entry.remove();
            }
        }
    }

    pub(crate) fn has_room_with_reserved(&self, bucket_id: u32, key: &[u8]) -> Result<(), i32> {
        let bucket = self.buckets.get(&bucket_id).ok_or(ERR_BUCKET_NOT_FOUND)?;
        if bucket.key_index.contains_key(key) || self.spill_index.is_some() {
            return Ok(());
        }
        let live = self.live_rows();
        let key_reserved = !self.reserved_keys.is_empty()
            && self
                .reserved_keys
                .keys()
                .any(|(b, k)| *b == bucket_id && k.as_slice() == key);
        if live < self.max_objects
            && live
                .saturating_add(self.reserved_slots_in_use())
                .saturating_add(usize::from(!key_reserved))
                <= self.max_objects
        {
            Ok(())
        } else {
            Err(ERR_CAPACITY)
        }
    }

    /// Would `put_object` find room for this key? An existing key or a spill index always
    /// has room. Accounts for upfront `reserved_keys` slots so concurrent writers cannot steal
    /// the last row (#40, #356).
    pub fn has_room_for(&self, bucket_id: u32, key: &[u8]) -> Result<(), i32> {
        self.has_room_with_reserved(bucket_id, key)
    }

    #[allow(clippy::too_many_arguments)] // Preserves existing API/handler parameter list without behavior change
    pub fn put_object(
        &mut self,
        bucket_id: u32,
        key: &[u8],
        vol_offset: u64,
        size: u64,
        etag_hi: u64,
        etag_lo: u64,
        part_count: u16,
        flags: u16,
    ) -> Result<(), i32> {
        let key_hash = xxh3_64_with_seed(key, bucket_id as u64);
        self.put_object_with_hash_at(bucket_id, key, key_hash, vol_offset, size, etag_hi, etag_lo, part_count, flags, wall_clock_ms())
    }

    #[allow(clippy::too_many_arguments)] // Preserves existing API/handler parameter list without behavior change
    pub fn put_object_at(
        &mut self,
        bucket_id: u32,
        key: &[u8],
        vol_offset: u64,
        size: u64,
        etag_hi: u64,
        etag_lo: u64,
        part_count: u16,
        flags: u16,
        created_at_ms: u64,
    ) -> Result<(), i32> {
        let key_hash = xxh3_64_with_seed(key, bucket_id as u64);
        self.put_object_with_hash_at(bucket_id, key, key_hash, vol_offset, size, etag_hi, etag_lo, part_count, flags, created_at_ms)
    }

    #[allow(clippy::too_many_arguments)] // Preserves existing API/handler parameter list without behavior change
    pub fn put_object_with_hash(
        &mut self,
        bucket_id: u32,
        key: &[u8],
        key_hash: u64,
        vol_offset: u64,
        size: u64,
        etag_hi: u64,
        etag_lo: u64,
        part_count: u16,
        flags: u16,
    ) -> Result<(), i32> {
        self.put_object_with_hash_at(bucket_id, key, key_hash, vol_offset, size, etag_hi, etag_lo, part_count, flags, wall_clock_ms())
    }

    #[allow(clippy::too_many_arguments)] // Preserves existing API/handler parameter list without behavior change
    pub fn put_object_with_hash_at(
        &mut self,
        bucket_id: u32,
        key: &[u8],
        key_hash: u64,
        vol_offset: u64,
        size: u64,
        etag_hi: u64,
        etag_lo: u64,
        part_count: u16,
        flags: u16,
        now_ms: u64,
    ) -> Result<(), i32> {
        let _heap_guard = crate::memory::BootHeapGuard::enter(crate::memory::BootHeapPart::HotTable);
        if key.is_empty() || key.len() > 1024 {
            return Err(ERR_INVALID_ARG);
        }
        let existing_row = {
            let bucket = self.buckets.get(&bucket_id).ok_or(ERR_BUCKET_NOT_FOUND)?;
            bucket.key_index.get(key).copied()
        };

        let active_flags = flags | FLAG_ACTIVE;
        let bucket_flags = pack_bucket_flags(bucket_id, part_count, active_flags);

        if let Some(row_idx) = existing_row {
            let old_meta = self.table.get(row_idx);
            let old_flags = unpack_flags(old_meta.bucket_flags);
            let was_live = old_flags & FLAG_ACTIVE != 0 && old_flags & FLAG_TOMBSTONE == 0;
            let meta = ObjectMeta {
                key_hash,
                bucket_flags,
                vol_offset,
                size,
                etag_hi,
                etag_lo,
                created_at: now_ms,
                key_slice: old_meta.key_slice,
            };
            self.table.update(row_idx, &meta);
            if old_meta.key_hash != key_hash {
                self.remove_hash_slot(bucket_id, old_meta.key_hash, row_idx);
                self.hash_slots.entry((bucket_id, key_hash)).or_default().push(row_idx);
            }
            let bucket = self.buckets.get_mut(&bucket_id).expect("bucket checked");
            if was_live {
                bucket.current_bytes = bucket.current_bytes.saturating_sub(old_meta.size) + size;
            } else {
                bucket.current_objects += 1;
                bucket.current_bytes += size;
            }
            return Ok(());
        }

        // Past the live in-memory rows (`max_objects`), keys go to the spill index. When
        // tombstoned hot slots are later reclaimed via `free_rows`, any spilled key overwritten
        // into a hot slot is removed from `spill_index` first so hot and spill stay strictly
        // disjoint without maintaining an in-memory set of spilled keys (#208, #849).
        let live_rows = self.live_rows();
        if let Some(ref spill) = self.spill_index {
            if live_rows >= self.max_objects {
                let meta = ObjectMeta {
                    key_hash,
                    bucket_flags,
                    vol_offset,
                    size,
                    etag_hi,
                    etag_lo,
                    created_at: now_ms,
                    key_slice: 0,
                };
                // A failed spill write must not be acknowledged: the object would be on the
                // volume but missing from the index until a restart.
                let prev = spill.put_replacing(bucket_id, key, &meta).map_err(|_| ERR_SPILL)?;
                let prev_live_size = prev.and_then(|p| {
                    let f = unpack_flags(p.bucket_flags);
                    (f & FLAG_ACTIVE != 0 && f & FLAG_TOMBSTONE == 0).then_some(p.size)
                });
                let bucket = self.buckets.get_mut(&bucket_id).expect("bucket checked");
                match prev_live_size {
                    Some(old_sz) => {
                        bucket.current_bytes = bucket.current_bytes.saturating_sub(old_sz) + size;
                    }
                    None => {
                        bucket.current_objects += 1;
                        bucket.current_bytes += size;
                    }
                }
                return Ok(());
            }
        }

        if self.spill_index.is_none() {
            if live_rows >= self.max_objects {
                return Err(ERR_CAPACITY);
            }
            if !self.reserved_keys.is_empty() {
                let reserved = self.reserved_slots_in_use();
                let key_reserved = self
                    .reserved_keys
                    .keys()
                    .any(|(b, k)| *b == bucket_id && k.as_slice() == key);
                if live_rows
                    .saturating_add(reserved)
                    .saturating_add(usize::from(!key_reserved))
                    > self.max_objects
                {
                    return Err(ERR_CAPACITY);
                }
            }
        }

        // Preserve strict disjointness between the hot table and `spill_index`: if `key`
        // previously spilled while the hot table was full, tombstone it in `spill_index`
        // before promoting it into a hot row slot (#849).
        let mut promoted_prev_live_size: Option<u64> = None;
        if let Some(ref spill) = self.spill_index {
            if spill.get(bucket_id, key).map_err(|_| ERR_SPILL)?.is_some() {
                if let Some(prev) = spill.delete_returning(bucket_id, key).map_err(|_| ERR_SPILL)? {
                    let f = unpack_flags(prev.bucket_flags);
                    if f & FLAG_ACTIVE != 0 && f & FLAG_TOMBSTONE == 0 {
                        promoted_prev_live_size = Some(prev.size);
                    }
                }
            }
        }

        let arena_offset = self.key_arena.len();
        self.key_arena.extend_from_slice(key);
        let key_slice = pack_key_slice(arena_offset, key.len() as u16);
        self.live_key_bytes += key.len();

        let meta = ObjectMeta {
            key_hash,
            bucket_flags,
            vol_offset,
            size,
            etag_hi,
            etag_lo,
            created_at: now_ms,
            key_slice,
        };

        let row_idx = if let Some(reclaimed) = self.free_rows.pop() {
            self.table.update(reclaimed, &meta);
            reclaimed
        } else {
            self.table.push(&meta)
        };
        let bucket = self.buckets.get_mut(&bucket_id).expect("bucket checked");
        bucket.key_index.insert(key.to_vec(), row_idx);
        match promoted_prev_live_size {
            Some(old_sz) => {
                bucket.current_bytes = bucket.current_bytes.saturating_sub(old_sz) + size;
            }
            None => {
                bucket.current_objects += 1;
                bucket.current_bytes += size;
            }
        }
        self.hash_slots.entry((bucket_id, key_hash)).or_default().push(row_idx);
        if !self.reserved_keys.is_empty() {
            self.reserved_keys.remove(&(bucket_id, key.to_vec()));
        }
        Ok(())
    }

    pub fn get_object(&self, bucket_id: u32, key: &[u8]) -> Result<ObjectMeta, i32> {
        let key_hash = xxh3_64_with_seed(key, bucket_id as u64);
        self.get_object_with_hash(bucket_id, key, key_hash)
    }

    pub fn get_object_with_hash(&self, bucket_id: u32, key: &[u8], key_hash: u64) -> Result<ObjectMeta, i32> {
        let _ = self.buckets.get(&bucket_id).ok_or(ERR_BUCKET_NOT_FOUND)?;

        #[cfg(any(test, debug_assertions, feature = "fault-injection"))]
        let disable_verify = FAULT_DISABLE_KEY_VERIFICATION.load(Ordering::Relaxed);
        #[cfg(not(any(test, debug_assertions, feature = "fault-injection")))]
        let disable_verify = false;

        if let Some(slots) = self.hash_slots.get(&(bucket_id, key_hash)) {
            for &row_idx in slots.iter().rev() {
                let meta = self.table.get(row_idx);
                let flags = unpack_flags(meta.bucket_flags);
                if flags & FLAG_TOMBSTONE != 0 || flags & FLAG_ACTIVE == 0 {
                    continue;
                }

                if disable_verify {
                    return Ok(meta);
                }

                let (offset, len) = unpack_key_slice(meta.key_slice);
                if offset + len <= self.key_arena.len() && &self.key_arena[offset..offset + len] == key {
                    return Ok(meta);
                }
            }
        }

        if let Some(ref spill) = self.spill_index {
            match spill.get(bucket_id, key) {
                Ok(Some(meta)) => {
                    let flags = unpack_flags(meta.bucket_flags);
                    if flags & FLAG_ACTIVE != 0 && flags & FLAG_TOMBSTONE == 0 {
                        return Ok(meta);
                    }
                }
                Ok(None) => {}
                Err(_) => return Err(ERR_SPILL),
            }
        }

        Err(ERR_NOT_FOUND)
    }

    pub fn delete_object(&mut self, bucket_id: u32, key: &[u8]) -> Result<(), i32> {
        let _heap_guard = crate::memory::BootHeapGuard::enter(crate::memory::BootHeapPart::HotTable);
        let bucket = self.buckets.get_mut(&bucket_id).ok_or(ERR_BUCKET_NOT_FOUND)?;
        let row_idx_opt = bucket.key_index.remove(key);

        let mut in_memory_deleted_size: Option<u64> = None;
        if let Some(row_idx) = row_idx_opt {
            let mut meta = self.table.get(row_idx);
            let old_flags = unpack_flags(meta.bucket_flags);
            let old_sz = if old_flags & FLAG_ACTIVE != 0 && old_flags & FLAG_TOMBSTONE == 0 {
                meta.size
            } else {
                0
            };
            let old_hash = meta.key_hash;
            let (_, old_key_len) = unpack_key_slice(meta.key_slice);
            let part_count = unpack_part_count(meta.bucket_flags);
            meta.bucket_flags = pack_bucket_flags(bucket_id, part_count, FLAG_TOMBSTONE);
            meta.key_slice = 0;
            self.table.update(row_idx, &meta);
            self.remove_hash_slot(bucket_id, old_hash, row_idx);
            self.free_rows.push(row_idx);
            self.live_key_bytes = self.live_key_bytes.saturating_sub(old_key_len);
            self.dead_key_bytes += old_key_len;
            if self.dead_key_bytes > self.live_key_bytes.saturating_mul(2) {
                self.compact_key_arena();
            }
            in_memory_deleted_size = Some(old_sz);
        }

        let mut spilled_deleted_size: Option<u64> = None;
        if let Some(ref spill) = self.spill_index {
            if in_memory_deleted_size.is_none() {
                spilled_deleted_size = spill
                    .delete_returning(bucket_id, key)
                    .map_err(|_| ERR_SPILL)?
                    .and_then(|p| {
                        let f = unpack_flags(p.bucket_flags);
                        (f & FLAG_ACTIVE != 0 && f & FLAG_TOMBSTONE == 0).then_some(p.size)
                    });
            }
        }

        if let Some(old_sz) = in_memory_deleted_size.or(spilled_deleted_size) {
            let bucket = self.buckets.get_mut(&bucket_id).expect("bucket checked");
            bucket.current_objects = bucket.current_objects.saturating_sub(1);
            bucket.current_bytes = bucket.current_bytes.saturating_sub(old_sz);
            Ok(())
        } else {
            Err(ERR_NOT_FOUND)
        }
    }

    /// Fallible variant of `list_keys` that propagates spill-segment corruption or I/O errors
    /// as `Err(ERR_SPILL)` instead of silently omitting spilled keys.
    pub fn try_list_keys(
        &self,
        bucket_id: u32,
        prefix: &[u8],
        after: &[u8],
        limit: usize,
    ) -> Result<Vec<(Vec<u8>, ObjectMeta)>, i32> {
        use std::ops::Bound;
        let Some(bucket) = self.buckets.get(&bucket_id) else {
            return Ok(Vec::new());
        };
        let mut merged: BTreeMap<Vec<u8>, ObjectMeta> = BTreeMap::new();
        let lower = if after >= prefix { Bound::Excluded(after.to_vec()) } else { Bound::Included(prefix.to_vec()) };
        for (k, &row_idx) in bucket.key_index.range::<Vec<u8>, _>((lower, Bound::Unbounded)) {
            if !k.starts_with(prefix) {
                break;
            }
            let flags = unpack_flags(self.table.bucket_flags[row_idx]);
            if flags & FLAG_ACTIVE != 0 && flags & FLAG_TOMBSTONE == 0 {
                merged.insert(k.clone(), self.table.get(row_idx));
                if merged.len() >= limit {
                    break;
                }
            }
        }
        if let Some(ref spill) = self.spill_index {
            let sa = if after.is_empty() { None } else { Some(after) };
            let items = spill.scan_prefix(bucket_id, prefix, sa, limit).map_err(|_| ERR_SPILL)?;
            for (k, meta) in items {
                let flags = unpack_flags(meta.bucket_flags);
                if flags & FLAG_ACTIVE != 0 && flags & FLAG_TOMBSTONE == 0 && k.as_slice() > after {
                    merged.entry(k).or_insert(meta);
                }
            }
        }
        Ok(merged.into_iter().take(limit).collect())
    }

    /// Up to `limit` live objects of a bucket whose keys start with `prefix` and sort after
    /// `after` (exclusive), in key order, with their keys. In-memory rows and the spill index
    /// are merged; spilled rows have no key in the arena, which is why this returns keys.
    pub fn list_keys(&self, bucket_id: u32, prefix: &[u8], after: &[u8], limit: usize) -> Vec<(Vec<u8>, ObjectMeta)> {
        self.try_list_keys(bucket_id, prefix, after, limit).unwrap_or_default()
    }

    /// Fallible variant of `scan_objects` that returns `Err(ERR_SPILL)` if scanning the spill
    /// index hits a corrupt metadata segment or I/O failure.
    pub fn try_scan_objects(
        &self,
        bucket_id: u32,
        prefix: &[u8],
        start_after: &[u8],
        max_keys: usize,
        out_records: &mut [ObjectMeta],
    ) -> Result<usize, i32> {
        let bucket = match self.buckets.get(&bucket_id) {
            Some(b) => b,
            None => return Ok(0),
        };

        if self.spill_index.is_none() {
            let mut count = 0;
            let range: Box<dyn Iterator<Item = (&Vec<u8>, &usize)> + '_> = if !start_after.is_empty() {
                use std::ops::Bound;
                Box::new(bucket.key_index.range::<Vec<u8>, _>((Bound::Excluded(start_after.to_vec()), Bound::Unbounded)))
            } else if !prefix.is_empty() {
                use std::ops::Bound;
                Box::new(bucket.key_index.range::<Vec<u8>, _>((Bound::Included(prefix.to_vec()), Bound::Unbounded)))
            } else {
                Box::new(bucket.key_index.iter())
            };

            for (k, &row_idx) in range {
                if count >= max_keys || count >= out_records.len() {
                    break;
                }
                if !prefix.is_empty() && !k.starts_with(prefix) {
                    if k.as_slice() > prefix {
                        break;
                    }
                    continue;
                }

                let flags = unpack_flags(self.table.bucket_flags[row_idx]);
                if flags & FLAG_ACTIVE != 0 && flags & FLAG_TOMBSTONE == 0 {
                    out_records[count] = self.table.get(row_idx);
                    count += 1;
                }
            }
            return Ok(count);
        }

        // When spill index is attached, merge sorted in-memory keys and spilled keys
        let mut merged: BTreeMap<Vec<u8>, ObjectMeta> = BTreeMap::new();

        for (k, &row_idx) in &bucket.key_index {
            if !start_after.is_empty() && k.as_slice() <= start_after {
                continue;
            }
            if !prefix.is_empty() && !k.starts_with(prefix) {
                continue;
            }
            let flags = unpack_flags(self.table.bucket_flags[row_idx]);
            if flags & FLAG_ACTIVE != 0 && flags & FLAG_TOMBSTONE == 0 {
                merged.insert(k.clone(), self.table.get(row_idx));
            }
        }

        if let Some(ref spill) = self.spill_index {
            let sa_opt = if start_after.is_empty() { None } else { Some(start_after) };
            let spilled_items = spill
                .scan_prefix(bucket_id, prefix, sa_opt, max_keys)
                .map_err(|_| ERR_SPILL)?;
            for (k, meta) in spilled_items {
                let flags = unpack_flags(meta.bucket_flags);
                if flags & FLAG_ACTIVE != 0 && flags & FLAG_TOMBSTONE == 0 {
                    merged.entry(k).or_insert(meta);
                }
            }
        }

        let mut count = 0;
        for (_k, meta) in merged {
            if count >= max_keys || count >= out_records.len() {
                break;
            }
            out_records[count] = meta;
            count += 1;
        }

        Ok(count)
    }

    pub fn scan_objects(
        &self,
        bucket_id: u32,
        prefix: &[u8],
        start_after: &[u8],
        max_keys: usize,
        out_records: &mut [ObjectMeta],
    ) -> usize {
        self.try_scan_objects(bucket_id, prefix, start_after, max_keys, out_records)
            .unwrap_or(0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn capacity_reservation_blocks_other_keys_shares_same_key_and_releases_on_drop() {
        let engine = Arc::new(RwLock::new(StorageEngine::new(2, 4096, 4096)));
        let b_id = engine.write().create_bucket("bkt").unwrap();
        engine.write().put_object_at(b_id, b"k0", 4096, 1, 0, 0, 0, 0, 1).unwrap();

        let r1 = CapacityReservation::acquire(&engine, b_id, b"k1").unwrap();
        assert_eq!(CapacityReservation::acquire(&engine, b_id, b"k2").unwrap_err(), ERR_CAPACITY);
        assert_eq!(engine.read().has_room_for(b_id, b"k2").unwrap_err(), ERR_CAPACITY);
        assert_eq!(engine.write().put_object_at(b_id, b"k2", 8192, 1, 0, 0, 0, 0, 1).unwrap_err(), ERR_CAPACITY);

        // Concurrent writer on the same key shares the reserved slot, then drops without leaking.
        let r1_dup = CapacityReservation::acquire(&engine, b_id, b"k1").unwrap();
        r1_dup.commit_put_at(&engine, b_id, b"k1", 8192, 2, 0, 0, 0, 0, 2).unwrap();
        assert_eq!(engine.read().reserved_slots_in_use(), 0);

        // Existing key still fits for r1, and dropping r1 clears reserved_keys.
        let mut r1 = r1;
        r1.ensure_room(&engine, b_id, b"k1").unwrap();
        drop(r1);
        assert!(engine.read().reserved_keys.is_empty());
    }

    #[test]
    fn capacity_reservation_ensure_room_detects_midstream_commit_and_delete() {
        let engine = Arc::new(RwLock::new(StorageEngine::new(2, 4096, 4096)));
        let b_id = engine.write().create_bucket("bkt").unwrap();
        engine.write().put_object_at(b_id, b"k0", 4096, 1, 0, 0, 0, 0, 1).unwrap();

        let mut r_stream = CapacityReservation::acquire(&engine, b_id, b"k1").unwrap();
        let r_buf = CapacityReservation::acquire(&engine, b_id, b"k1").unwrap();
        r_buf.commit_put_at(&engine, b_id, b"k1", 8192, 2, 0, 0, 0, 0, 2).unwrap();
        engine.write().delete_object(b_id, b"k1").unwrap();
        // #849 (owner decision Option A:
        // https://github.com/iskandarnorazli/Awanfs/issues/849#issuecomment-8069455504):
        // deleting k1 reclaims its slot, so fill the freed slot before asserting ERR_CAPACITY.
        engine.write().put_object_at(b_id, b"filler", 12288, 1, 0, 0, 0, 0, 3).unwrap();

        assert_eq!(r_stream.ensure_room(&engine, b_id, b"k1").unwrap_err(), ERR_CAPACITY);
        assert!(engine.read().reserved_keys.is_empty());
    }

    #[test]
    fn stale_capacity_reservation_cannot_steal_newer_writers_slot() {
        // Case 1: stale drop(r_a) after r_b commits k1 and k1 is deleted must NOT delete
        // newer writer r_c's active reservation on k1.
        {
            let engine = Arc::new(RwLock::new(StorageEngine::new(2, 4096, 4096)));
            let b_id = engine.write().create_bucket("gen-drop-bkt").unwrap();
            engine.write().put_object_at(b_id, b"k0", 4096, 1, 0, 0, 0, 0, 1).unwrap();

            let r_a = CapacityReservation::acquire(&engine, b_id, b"k1").unwrap();
            let r_b = CapacityReservation::acquire(&engine, b_id, b"k1").unwrap();
            r_b.commit_put_at(&engine, b_id, b"k1", 8192, 2, 0, 0, 0, 0, 2).unwrap();
            engine.write().delete_object(b_id, b"k1").unwrap();

            let r_c = CapacityReservation::acquire(&engine, b_id, b"k1").unwrap();
            assert_eq!(
                engine.write().put_object_at(b_id, b"k2", 12288, 1, 0, 0, 0, 0, 3).unwrap_err(),
                ERR_CAPACITY
            );

            // Dropping stale r_a must leave r_c's reservation intact.
            drop(r_a);
            assert_eq!(
                engine.write().put_object_at(b_id, b"k2", 12288, 1, 0, 0, 0, 0, 4).unwrap_err(),
                ERR_CAPACITY,
                "stale drop(r_a) must not clear r_c's active reservation"
            );
            assert_eq!(
                CapacityReservation::acquire(&engine, b_id, b"k2").unwrap_err(),
                ERR_CAPACITY
            );
            r_c.commit_put_at(&engine, b_id, b"k1", 16384, 3, 0, 0, 0, 0, 5)
                .expect("r_c must still commit into its reserved slot");
            assert!(engine.read().reserved_keys.is_empty());
        }

        // Case 2: stale r_a.ensure_room while r_c holds k1 must join r_c's generation
        // (incrementing refcount) so dropping r_a still leaves r_c protected.
        {
            let engine = Arc::new(RwLock::new(StorageEngine::new(2, 4096, 4096)));
            let b_id = engine.write().create_bucket("gen-ensure-bkt").unwrap();
            engine.write().put_object_at(b_id, b"k0", 4096, 1, 0, 0, 0, 0, 1).unwrap();

            let mut r_a = CapacityReservation::acquire(&engine, b_id, b"k1").unwrap();
            let r_b = CapacityReservation::acquire(&engine, b_id, b"k1").unwrap();
            r_b.commit_put_at(&engine, b_id, b"k1", 8192, 2, 0, 0, 0, 0, 2).unwrap();
            engine.write().delete_object(b_id, b"k1").unwrap();

            let r_c = CapacityReservation::acquire(&engine, b_id, b"k1").unwrap();
            r_a.ensure_room(&engine, b_id, b"k1")
                .expect("r_a joining r_c's live reservation for k1 should succeed");

            drop(r_a);
            assert_eq!(
                engine.write().put_object_at(b_id, b"k2", 12288, 1, 0, 0, 0, 0, 4).unwrap_err(),
                ERR_CAPACITY,
                "dropping r_a after ensure_room must not wipe out r_c's reservation"
            );
            r_c.commit_put_at(&engine, b_id, b"k1", 16384, 3, 0, 0, 0, 0, 5)
                .expect("r_c must commit cleanly after r_a drops");
            assert!(engine.read().reserved_keys.is_empty());
        }

        // Case 3: stale r_a.ensure_room failing because r_c reserved a different key k2
        // must return ERR_CAPACITY without touching r_c's reservation.
        {
            let engine = Arc::new(RwLock::new(StorageEngine::new(2, 4096, 4096)));
            let b_id = engine.write().create_bucket("gen-other-bkt").unwrap();
            engine.write().put_object_at(b_id, b"k0", 4096, 1, 0, 0, 0, 0, 1).unwrap();

            let mut r_a = CapacityReservation::acquire(&engine, b_id, b"k1").unwrap();
            let r_b = CapacityReservation::acquire(&engine, b_id, b"k1").unwrap();
            r_b.commit_put_at(&engine, b_id, b"k1", 8192, 2, 0, 0, 0, 0, 2).unwrap();
            engine.write().delete_object(b_id, b"k1").unwrap();

            let r_c = CapacityReservation::acquire(&engine, b_id, b"k2").unwrap();
            assert_eq!(r_a.ensure_room(&engine, b_id, b"k1").unwrap_err(), ERR_CAPACITY);
            drop(r_a);
            assert_eq!(
                engine.write().put_object_at(b_id, b"k3", 12288, 1, 0, 0, 0, 0, 3).unwrap_err(),
                ERR_CAPACITY
            );
            r_c.commit_put_at(&engine, b_id, b"k2", 16384, 4, 0, 0, 0, 0, 4)
                .expect("r_c on k2 must remain protected");
            assert!(engine.read().reserved_keys.is_empty());
        }
    }

    #[test]
    fn delete_reclaims_row_slots_and_allows_churn_past_max_objects() {
        let engine = Arc::new(RwLock::new(StorageEngine::new(4, 4096, 4096)));
        let b_id = engine.write().create_bucket("reclaim-bkt").unwrap();

        for i in 0..4u64 {
            let key = format!("init-{}", i);
            engine
                .write()
                .put_object_at(b_id, key.as_bytes(), (i + 1) * 4096, 100 + i, 1, i, 0, 0, i + 1)
                .unwrap();
        }
        assert_eq!(
            engine
                .write()
                .put_object_at(b_id, b"overflow", 99 * 4096, 10, 1, 99, 0, 0, 10)
                .unwrap_err(),
            ERR_CAPACITY
        );
        assert_eq!(
            CapacityReservation::acquire(&engine, b_id, b"overflow").unwrap_err(),
            ERR_CAPACITY
        );

        let mut live_keys: Vec<(String, u64, u64)> = (0..4u64)
            .map(|i| (format!("init-{}", i), (i + 1) * 4096, 100 + i))
            .collect();

        for round in 0..500u64 {
            let victim = live_keys.remove(0);
            engine.write().delete_object(b_id, victim.0.as_bytes()).unwrap();
            assert_eq!(
                engine.read().get_object(b_id, victim.0.as_bytes()).unwrap_err(),
                ERR_NOT_FOUND
            );

            let new_key = format!("churn-{:04}", round);
            let new_off = (round + 100) * 4096;
            let new_sz = 200 + (round % 50);
            if round % 5 == 0 {
                let res = CapacityReservation::acquire(&engine, b_id, new_key.as_bytes())
                    .expect("freed slot must be reservable");
                res.commit_put_at(&engine, b_id, new_key.as_bytes(), new_off, new_sz, 2, round, 0, 0, round + 10)
                    .expect("committing into reclaimed slot must succeed");
            } else {
                engine
                    .write()
                    .put_object_at(b_id, new_key.as_bytes(), new_off, new_sz, 2, round, 0, 0, round + 10)
                    .expect("putting into reclaimed slot must succeed past max_objects");
            }
            live_keys.push((new_key, new_off, new_sz));

            let guard = engine.read();
            assert!(
                guard.table.key_hashes.len() <= 4,
                "table grew past max_objects: {}",
                guard.table.key_hashes.len()
            );
            let expected_bytes: u64 = live_keys.iter().map(|(_, _, s)| *s).sum();
            assert_eq!(
                guard.bucket_usage(b_id),
                Some(BucketUsage {
                    objects: 4,
                    bytes: expected_bytes,
                })
            );
        }

        // Every surviving key reads back cleanly and deleting all allows bucket deletion.
        for (k, off, sz) in &live_keys {
            let meta = engine.read().get_object(b_id, k.as_bytes()).unwrap();
            assert_eq!((meta.vol_offset, meta.size), (*off, *sz));
        }
        for (k, _, _) in &live_keys {
            engine.write().delete_object(b_id, k.as_bytes()).unwrap();
        }
        assert_eq!(
            engine.read().bucket_usage(b_id),
            Some(BucketUsage { objects: 0, bytes: 0 })
        );
        engine.write().delete_bucket(b_id).unwrap();
        assert!(engine.read().table.key_hashes.len() <= 4);
    }

    #[test]
    fn delete_cleans_hash_slots_and_prevents_probe_chain_degradation() {
        // Large max_objects isolates hash_slots cleanliness from slot capacity limits.
        let mut engine = StorageEngine::new(1024, 65536, 4096);
        let b_id = engine.create_bucket("hash-clean-bkt").unwrap();

        // Part 1: unique hashes across put/delete churn must leave zero stale entries.
        for i in 0..4u64 {
            let k = format!("keep-{}", i);
            engine.put_object_at(b_id, k.as_bytes(), (i + 1) * 4096, 10, 0, i, 0, 0, 1).unwrap();
        }
        for i in 0..200u64 {
            let k = format!("ephemeral-{:04}", i);
            engine.put_object_at(b_id, k.as_bytes(), (i + 10) * 4096, 10, 0, i, 0, 0, 2).unwrap();
            engine.delete_object(b_id, k.as_bytes()).unwrap();
        }
        let total_slot_refs: usize = engine.hash_slots.values().map(Vec::len).sum();
        assert_eq!(total_slot_refs, 4, "hash_slots retained tombstoned row indices");
        assert!(
            engine.hash_slots.len() <= 4,
            "hash_slots leaked empty buckets: {}",
            engine.hash_slots.len()
        );

        // Part 2: forced hash collisions must remove deleted rows from the collision chain.
        let forced_hash = 0xCAFE_BABE_1234_5678u64;
        for i in 0..6u64 {
            let k = format!("collide-{}", i);
            engine
                .put_object_with_hash_at(b_id, k.as_bytes(), forced_hash, (i + 1) * 4096, 50 + i, 0, i, 0, 0, 3)
                .unwrap();
        }
        assert_eq!(engine.hash_slots.get(&(b_id, forced_hash)).map(Vec::len), Some(6));

        for i in [0u64, 2, 3, 5] {
            let k = format!("collide-{}", i);
            engine.delete_object(b_id, k.as_bytes()).unwrap();
        }
        assert_eq!(
            engine.hash_slots.get(&(b_id, forced_hash)).map(Vec::len),
            Some(2),
            "collision chain retained tombstones after delete_object"
        );

        for round in 0..100u64 {
            let k = format!("collide-churn-{}", round);
            engine
                .put_object_with_hash_at(b_id, k.as_bytes(), forced_hash, (round + 100) * 4096, 77, 0, round, 0, 0, 4)
                .unwrap();
            assert_eq!(engine.hash_slots.get(&(b_id, forced_hash)).map(Vec::len), Some(3));
            engine.delete_object(b_id, k.as_bytes()).unwrap();
            assert_eq!(engine.hash_slots.get(&(b_id, forced_hash)).map(Vec::len), Some(2));
        }

        // Surviving colliding keys still resolve accurately.
        for i in [1u64, 4] {
            let k = format!("collide-{}", i);
            let m = engine.get_object_with_hash(b_id, k.as_bytes(), forced_hash).unwrap();
            assert_eq!(m.size, 50 + i);
            assert_eq!(m.etag_lo, i);
        }

        // Removing the last colliding keys removes the hash_slots map entry completely.
        engine.delete_object(b_id, b"collide-1").unwrap();
        engine.delete_object(b_id, b"collide-4").unwrap();
        assert!(
            !engine.hash_slots.contains_key(&(b_id, forced_hash)),
            "empty collision bucket was not removed from hash_slots"
        );

        // Part 3: reusing a reclaimed row with a different hash must never leave a stale
        // reference under the old hash.
        let mut small = StorageEngine::new(2, 4096, 4096);
        let sb = small.create_bucket("reuse-hash-bkt").unwrap();
        small
            .put_object_with_hash_at(sb, b"old-key", forced_hash, 4096, 10, 0, 1, 0, 0, 1)
            .unwrap();
        small.delete_object(sb, b"old-key").unwrap();
        let other_hash = 0x1111_2222_3333_4444u64;
        small
            .put_object_with_hash_at(sb, b"new-key", other_hash, 8192, 20, 0, 2, 0, 0, 2)
            .unwrap();
        assert!(!small.hash_slots.contains_key(&(sb, forced_hash)));
        assert_eq!(small.hash_slots.get(&(sb, other_hash)).map(Vec::len), Some(1));
        assert_eq!(small.get_object_with_hash(sb, b"old-key", forced_hash).unwrap_err(), ERR_NOT_FOUND);
        assert_eq!(small.get_object_with_hash(sb, b"new-key", other_hash).unwrap().size, 20);
    }

    #[test]
    fn key_arena_compacts_past_2x_dead_bytes_and_bounds_memory_under_churn() {
        // Part 1: exact > 2x threshold check (independent of max_objects).
        let mut engine = StorageEngine::new(1024, 256, 4096);
        let b_id = engine.create_bucket("arena-threshold-bkt").unwrap();

        let anchor = vec![b'a'; 100];
        engine.put_object_at(b_id, &anchor, 4096, 111, 1, 1, 0, 0, 1).unwrap();
        assert_eq!(engine.key_arena.len(), 100);

        // 100 dead <= 2 * 100 live -> no compaction yet.
        let d1 = vec![b'b'; 100];
        engine.put_object_at(b_id, &d1, 8192, 222, 1, 2, 0, 0, 2).unwrap();
        engine.delete_object(b_id, &d1).unwrap();
        assert_eq!(engine.key_arena.len(), 200);

        // 200 dead <= 2 * 100 live -> still no compaction (threshold is strictly > 2x).
        let d2 = vec![b'c'; 100];
        engine.put_object_at(b_id, &d2, 12288, 333, 1, 3, 0, 0, 3).unwrap();
        engine.delete_object(b_id, &d2).unwrap();
        assert_eq!(engine.key_arena.len(), 300);

        // 201 dead > 2 * 100 live -> compaction triggers and shrinks arena to exact live bytes.
        engine.put_object_at(b_id, b"x", 16384, 444, 1, 4, 0, 0, 4).unwrap();
        engine.delete_object(b_id, b"x").unwrap();
        assert_eq!(
            engine.key_arena.len(),
            100,
            "key_arena did not compact when dead bytes (201) exceeded 2x live bytes (200)"
        );
        let anchor_meta = engine.get_object(b_id, &anchor).unwrap();
        assert_eq!((anchor_meta.vol_offset, anchor_meta.size), (4096, 111));

        // Part 2: sustained churn across two buckets keeps key_arena length & capacity bounded.
        let mut churn = StorageEngine::new(16, 256, 4096);
        let b1 = churn.create_bucket("arena-churn-1").unwrap();
        let b2 = churn.create_bucket("arena-churn-2").unwrap();

        let mut live: Vec<(u32, Vec<u8>, u64)> = Vec::new();
        for i in 0..10u64 {
            let b = if i % 2 == 0 { b1 } else { b2 };
            let mut k = format!("live-{:02}-", i).into_bytes();
            k.resize(100, b'L');
            churn.put_object_at(b, &k, (i + 1) * 4096, 500 + i, 0, i, 0, 0, 1).unwrap();
            live.push((b, k, 500 + i));
        }

        // Generate 100,000 bytes of dead keys while keeping 1,000 live key bytes.
        let mut peak_arena_len = churn.key_arena.len();
        for round in 0..500u64 {
            let b = if round % 2 == 0 { b1 } else { b2 };
            let mut k = format!("dead-{:04}-", round).into_bytes();
            k.resize(200, b'D');
            churn.put_object_at(b, &k, (round + 100) * 4096, 99, 0, round, 0, 0, 2).unwrap();
            peak_arena_len = peak_arena_len.max(churn.key_arena.len());
            churn.delete_object(b, &k).unwrap();
            assert!(
                churn.key_arena.len() <= 3_000,
                "after delete round {}, key_arena.len() = {} exceeded 3x live bytes (3000)",
                round,
                churn.key_arena.len()
            );
        }
        assert!(
            peak_arena_len <= 3_200,
            "peak key_arena.len() = {} grew unbounded under 100KB churn",
            peak_arena_len
        );
        assert!(
            churn.key_arena.capacity() <= 8_192,
            "key_arena.capacity() = {} stayed unbounded after compaction",
            churn.key_arena.capacity()
        );
        assert!(churn.table.key_hashes.len() <= 16);

        for (b, k, sz) in &live {
            let m = churn.get_object(*b, k).unwrap();
            assert_eq!(m.size, *sz);
        }

        // Deleting all live keys compacts arena down to 0 bytes.
        for (b, k, _) in &live {
            churn.delete_object(*b, k).unwrap();
        }
        assert_eq!(churn.key_arena.len(), 0);
        churn.put_object_at(b1, b"after-empty", 4096, 42, 0, 7, 0, 0, 3).unwrap();
        assert_eq!(churn.get_object(b1, b"after-empty").unwrap().size, 42);
    }

    #[test]
    fn spill_index_strict_disjointness_across_delete_reclaim_compact_and_overwrite() {
        static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "awanfs_meta_disjoint_{}_{}",
            std::process::id(),
            SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let spill = SpillIndex::open_with_cache_size(&dir, 256 << 10).unwrap();

        let mut engine = StorageEngine::new(8, 256, 4096);
        engine.attach_spill_index(spill.clone());
        let b1 = engine.create_bucket("disjoint-b1").unwrap();
        let b2 = engine.create_bucket("disjoint-b2").unwrap();

        let mut oracle: BTreeMap<(u32, Vec<u8>), (u64, u64)> = BTreeMap::new();
        let assert_invariants = |eng: &StorageEngine,
                                 sp: &SpillIndex,
                                 ora: &BTreeMap<(u32, Vec<u8>), (u64, u64)>,
                                 step: &str| {
            assert!(
                eng.table.key_hashes.len() <= eng.max_objects,
                "{}: table len {} > max_objects {}",
                step,
                eng.table.key_hashes.len(),
                eng.max_objects
            );
            let hot_count: usize = eng.buckets.values().map(|b| b.key_index.len()).sum();
            let slot_refs: usize = eng.hash_slots.values().map(Vec::len).sum();
            assert_eq!(slot_refs, hot_count, "{}: hash_slots refs != hot count", step);

            // Strict disjointness: no key in hot table may also be live in spill_index.
            for (&bid, bucket) in &eng.buckets {
                for key in bucket.key_index.keys() {
                    let in_spill = sp.get(bid, key).unwrap();
                    assert_eq!(
                        in_spill,
                        None,
                        "{}: key {:?} in bucket {} exists in BOTH hot table and spill_index",
                        step,
                        String::from_utf8_lossy(key),
                        bid
                    );
                }
            }

            // Oracle parity across get_object, paginated try_list_keys, try_scan_objects, and usage.
            for bid in [b1, b2] {
                let want: Vec<(Vec<u8>, (u64, u64))> = ora
                    .iter()
                    .filter(|((b, _), _)| *b == bid)
                    .map(|((_, k), v)| (k.clone(), *v))
                    .collect();

                let mut listed: Vec<(Vec<u8>, (u64, u64))> = Vec::new();
                let mut cursor: Vec<u8> = Vec::new();
                loop {
                    let page = eng.try_list_keys(bid, b"", &cursor, 3).unwrap();
                    if page.is_empty() {
                        break;
                    }
                    for (k, m) in &page {
                        listed.push((k.clone(), (m.vol_offset, m.size)));
                    }
                    cursor = page.last().unwrap().0.clone();
                }
                assert_eq!(listed, want, "{}: try_list_keys mismatch in bucket {}", step, bid);

                let mut out = vec![ObjectMeta::default(); want.len() + 4];
                let scanned = eng.try_scan_objects(bid, b"", b"", out.len(), &mut out).unwrap();
                assert_eq!(scanned, want.len(), "{}: try_scan_objects count mismatch", step);
                for (idx, (_, (off, sz))) in want.iter().enumerate() {
                    assert_eq!(
                        (out[idx].vol_offset, out[idx].size),
                        (*off, *sz),
                        "{}: try_scan_objects row {} mismatch",
                        step,
                        idx
                    );
                }

                let want_bytes: u64 = want.iter().map(|(_, (_, sz))| *sz).sum();
                assert_eq!(
                    eng.bucket_usage(bid),
                    Some(BucketUsage {
                        objects: want.len() as u64,
                        bytes: want_bytes,
                    }),
                    "{}: bucket_usage mismatch in bucket {}",
                    step,
                    bid
                );
            }
        };

        // Phase 1: fill hot table (8 keys), spill 8 keys, flush segments, delete hot keys,
        // overwrite spilled key (promotes to reclaimed hot slot and tombstones in spill),
        // delete promoted key (must NOT resurrect old spilled row), and compact key_arena.
        for i in 0..8u64 {
            let k = format!("hot-{:02}", i).into_bytes();
            engine.put_object_at(b1, &k, (i + 1) * 4096, 100 + i, 1, i, 0, 0, 1).unwrap();
            oracle.insert((b1, k), ((i + 1) * 4096, 100 + i));
        }
        for i in 0..8u64 {
            let k = format!("spilled-{:02}", i).into_bytes();
            engine.put_object_at(b1, &k, (i + 20) * 4096, 200 + i, 2, i, 0, 0, 2).unwrap();
            oracle.insert((b1, k), ((i + 20) * 4096, 200 + i));
        }
        spill.flush().unwrap();
        assert_invariants(&engine, &spill, &oracle, "initial-spill");

        // Delete 4 hot keys -> frees 4 hot slots.
        for i in 0..4u64 {
            let k = format!("hot-{:02}", i).into_bytes();
            engine.delete_object(b1, &k).unwrap();
            oracle.remove(&(b1, k));
        }
        assert_invariants(&engine, &spill, &oracle, "after-hot-delete");

        // Overwrite spilled-00 while hot slots are free -> promoted to hot & removed from spill.
        engine.put_object_at(b1, b"spilled-00", 999 * 4096, 777, 3, 99, 0, 0, 3).unwrap();
        oracle.insert((b1, b"spilled-00".to_vec()), (999 * 4096, 777));
        assert!(
            engine.buckets[&b1].key_index.contains_key(b"spilled-00".as_ref()),
            "overwriting spilled-00 with reclaimed hot slots available must populate hot table"
        );
        assert_eq!(
            spill.get(b1, b"spilled-00").unwrap(),
            None,
            "promoted spilled-00 must be removed from spill_index to preserve disjointness"
        );
        assert_invariants(&engine, &spill, &oracle, "after-spill-promotion");

        // Deleting promoted spilled-00 must NOT resurrect the older flushed spill entry.
        engine.delete_object(b1, b"spilled-00").unwrap();
        oracle.remove(&(b1, b"spilled-00".to_vec()));
        assert_eq!(engine.get_object(b1, b"spilled-00").unwrap_err(), ERR_NOT_FOUND);
        assert_invariants(&engine, &spill, &oracle, "after-promoted-delete");

        // Trigger key_arena compaction while spilled keys remain live.
        for round in 0..30u64 {
            let mut k = format!("arena-churn-{:03}-", round).into_bytes();
            k.resize(120, b'C');
            engine.put_object_at(b2, &k, (round + 500) * 4096, 55, 4, round, 0, 0, 4).unwrap();
            engine.delete_object(b2, &k).unwrap();
        }
        assert!(
            engine.key_arena.len() <= 512,
            "key_arena did not compact under spill+churn: len={}",
            engine.key_arena.len()
        );
        assert_invariants(&engine, &spill, &oracle, "after-arena-compaction");

        // Update offset on both a hot key and a spilled key.
        engine.update_object_offset(b1, b"hot-05", 8888 * 4096).unwrap();
        oracle.get_mut(&(b1, b"hot-05".to_vec())).unwrap().0 = 8888 * 4096;
        engine.update_object_offset(b1, b"spilled-05", 7777 * 4096).unwrap();
        oracle.get_mut(&(b1, b"spilled-05".to_vec())).unwrap().0 = 7777 * 4096;
        assert_invariants(&engine, &spill, &oracle, "after-offset-updates");

        // Phase 2: deterministic randomized churn across hot + spill + compaction.
        let mut seed: u64 = 0x8490_DEAD_BEEF_CAFE;
        let mut next_u64 = || {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            seed
        };
        let key_pool: Vec<Vec<u8>> = (0..24usize)
            .map(|i| {
                let mut k = format!("k{:02}-", i).into_bytes();
                k.resize(12 + (i % 5) * 16, b'x');
                k
            })
            .collect();

        for step in 0..800u64 {
            let bid = if next_u64() & 1 == 0 { b1 } else { b2 };
            let k = &key_pool[(next_u64() as usize) % key_pool.len()];
            match next_u64() % 10 {
                0..=5 => {
                    let off = (step + 10_000) * 4096;
                    let sz = (next_u64() % 1000) + 1;
                    engine.put_object_at(bid, k, off, sz, 5, step, 0, 0, step + 10).unwrap();
                    oracle.insert((bid, k.clone()), (off, sz));
                }
                6..=8 => {
                    let res = engine.delete_object(bid, k);
                    let existed = oracle.remove(&(bid, k.clone())).is_some();
                    if existed {
                        assert_eq!(res, Ok(()));
                    } else {
                        assert_eq!(res, Err(ERR_NOT_FOUND));
                    }
                }
                _ => {
                    let got = engine.get_object(bid, k);
                    match oracle.get(&(bid, k.clone())) {
                        Some(&(off, sz)) => {
                            let m = got.unwrap();
                            assert_eq!((m.vol_offset, m.size), (off, sz));
                        }
                        None => assert_eq!(got, Err(ERR_NOT_FOUND)),
                    }
                }
            }
            if step % 80 == 79 {
                spill.flush().unwrap();
                assert_invariants(&engine, &spill, &oracle, &format!("rand-step-{}", step));
            }
        }
        assert_invariants(&engine, &spill, &oracle, "rand-final");

        drop(engine);
        drop(spill);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
