//! awan-storage/server/src/multipart.rs
//! S3 Multipart Upload State Machine, Extent Table & Validation Engine
//! Reference: awan-storage/ARCHITECTURE.md Section 2.C and awan-storage/API_SPECIFICATION.md Section 2.C

use md5::{Digest, Md5};
use parking_lot::RwLock;
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use crate::clock::{Clock, SystemClock};
use memmap2::Mmap;
use crate::xml::xml_escape;

pub const MIN_PART_SIZE: u64 = 5 * 1024 * 1024; // 5 MiB
/// Maximum cached mmap handles kept in `MultipartManager::staged_mmaps` (#843).
pub const MAX_STAGED_MMAPS: usize = 512;
/// Maximum completed/aborted upload IDs retained for idempotent retry checks (#843).
pub const MAX_FINISHED_UPLOADS: usize = 4096;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PartExtent {
    pub vol_offset: u64,
    pub part_size: u64,
    pub cumulative_end: u64,
    pub ref_count: u32,
    pub raw_md5: [u8; 16],
    pub staged_path: Option<PathBuf>,
    pub checksum: Option<(crate::checksum::ChecksumAlgorithm, String)>,
}

impl crate::pool::PartExtentRef for PartExtent {
    fn part_size(&self) -> u64 {
        self.part_size
    }
}

#[derive(Clone, Debug)]
pub struct StagedPart {
    pub part_number: u32,
    pub size: u64,
    pub vol_offset: u64,
    pub etag_hi: u64,
    pub etag_lo: u64,
    pub etag_hex: String,
    pub raw_md5: [u8; 16],
    pub uploaded_at: u64,
    pub staged_path: Option<PathBuf>,
    pub checksum: Option<(crate::checksum::ChecksumAlgorithm, String)>,
}

#[derive(Clone, Debug)]
pub struct MultipartUpload {
    pub upload_id: String,
    pub bucket: String,
    pub bucket_id: u32,
    pub key: String,
    pub initiated_at: u64,
    pub parts: BTreeMap<u32, StagedPart>,
    pub checksum_alg: Option<crate::checksum::ChecksumAlgorithm>,
    pub checksum_type: Option<String>,
    pub attrs: crate::attrs::Attrs,
    pub tags: Option<crate::tagging::TagSet>,
    pub initiator_account: String,
    pub owner_account: String,
    pub sse: Option<crate::sse::SseAttr>,
}

#[derive(Clone, Debug)]
pub struct CompletedUploadResult {
    pub bucket: String,
    pub key: String,
    pub composite_etag: String,
    pub location: String,
    pub version_id: Option<String>,
    pub checksum: Option<(crate::checksum::ChecksumAlgorithm, String, String)>,
    pub sse_headers: Vec<(&'static str, String)>,
    /// Additive `x-awanfs-notary-*` headers persisted with this completed upload (#900).
    pub notary_headers: Vec<(&'static str, String)>,
}

/// Post-commit multipart upload metadata retained when detached WORM notary receipt persistence
/// failed (e.g. `ENOSPC`) after the `AWNMPU1` manifest committed, enabling an idempotent
/// `CompleteMultipartUpload` retry to lazily issue the receipt and promote to `completed_results` (#900).
#[derive(Clone, Debug)]
pub struct PendingNotaryComplete {
    pub b_id: u32,
    pub bucket: String,
    pub key: String,
    pub composite_etag: String,
    pub location: String,
    pub version_id: Option<String>,
    pub committed_vid_u64: u64,
    pub plain_sha256: String,
    pub total_size: u64,
    pub attrs: crate::attrs::Attrs,
    pub manifest_vol_id: u32,
    pub manifest_local_off: u64,
    pub manifest_crc32c: u32,
    pub checksum: Option<(crate::checksum::ChecksumAlgorithm, String, String)>,
    pub sse_headers: Vec<(&'static str, String)>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UploadSseOp {
    UploadPart,
    Complete,
}

/// Outcome of [`MultipartManager::check_upload_sse_fsm`]: either immediately ready (plaintext,
/// SSE-C, SSE-S3) or requiring an async SSE-KMS unwrap outside all multipart locks (#899).
pub enum UploadSseCheck {
    Ready(Option<(crate::sse::SseAttr, crate::sse::SseDek)>),
    NeedsKmsUnwrap {
        bucket_id: u32,
        key: String,
        attr: crate::sse::SseAttr,
    },
}

pub struct MultipartManager {
    pub uploads: RwLock<BTreeMap<String, MultipartUpload>>,
    /// Explicit upload state tracked via `crate::fsm::upload_step` (#111).
    pub upload_states: RwLock<HashMap<String, crate::fsm::UploadState>>,
    /// Cached result for idempotent CompleteMultipartUpload (#111).
    pub completed_results: RwLock<HashMap<String, CompletedUploadResult>>,
    /// Post-commit uploads awaiting lazy WORM notary receipt retry after persistence failure (#900).
    pub pending_notary_completes: RwLock<HashMap<String, PendingNotaryComplete>>,
    /// Completed multipart extents: (bucket_id, key) -> Vec<PartExtent>
    pub completed_extents: RwLock<BTreeMap<(u32, String), Vec<PartExtent>>>,
    pub next_upload_id: RwLock<u64>,
    pub enforce_min_part_size: AtomicBool,
    pub staging_dir: PathBuf,
    pub staged_mmaps: RwLock<HashMap<PathBuf, Arc<Mmap>>>,
    staged_mmaps_order: RwLock<VecDeque<PathBuf>>,
    finished_uploads_order: RwLock<VecDeque<String>>,
    /// Uploads currently writing their durable `AWNMPU1` manifest needle; mutually exclusive with
    /// `abort_upload` and duplicate `CompleteMultipartUpload` (#851).
    completing_uploads: parking_lot::Mutex<std::collections::HashSet<String>>,
    pub work: Arc<crate::work::WorkCounters>,
    pub clock: Arc<dyn Clock>,
}

/// RAII claim preventing concurrent `AbortMultipartUpload` or duplicate `CompleteMultipartUpload`
/// while the `AWNMPU1` manifest needle is being written to disk (#851).
pub struct CompleteClaim<'a> {
    manager: &'a MultipartManager,
    upload_id: String,
    committed: bool,
}

impl<'a> CompleteClaim<'a> {
    /// Transitions the upload to `Completed`, registers its extents, and releases the claim.
    pub fn commit(mut self, extents: Vec<PartExtent>) -> Result<(), &'static str> {
        let res = self.manager.commit_complete(&self.upload_id, extents);
        self.manager.completing_uploads.lock().remove(&self.upload_id);
        self.committed = true;
        res
    }
}

impl Drop for CompleteClaim<'_> {
    fn drop(&mut self) {
        if !self.committed {
            self.manager.completing_uploads.lock().remove(&self.upload_id);
        }
    }
}

impl MultipartManager {
    pub fn new() -> Self {
        Self::with_staging_dir(std::env::temp_dir().join(format!("awan_staging_{}", std::process::id())))
    }

    pub fn with_staging_dir(staging_dir: PathBuf) -> Self {
        let _ = std::fs::create_dir_all(&staging_dir);
        // Completed multipart objects keep their bytes in their upload's directory, so ids
        // continue after the highest one on disk instead of starting at 1 again.
        let next_id = std::fs::read_dir(&staging_dir)
            .map(|rd| {
                rd.filter_map(|e| e.ok())
                    .filter_map(|e| e.file_name().into_string().ok())
                    .filter_map(|n| n.strip_prefix("upload-").and_then(|h| u64::from_str_radix(h, 16).ok()))
                    .max()
                    .map_or(1, |m| m + 1)
            })
            .unwrap_or(1);
        Self {
            uploads: RwLock::new(BTreeMap::new()),
            upload_states: RwLock::new(HashMap::new()),
            completed_results: RwLock::new(HashMap::new()),
            pending_notary_completes: RwLock::new(HashMap::new()),
            completed_extents: RwLock::new(BTreeMap::new()),
            next_upload_id: RwLock::new(next_id),
            enforce_min_part_size: AtomicBool::new(false),
            staging_dir,
            staged_mmaps: RwLock::new(HashMap::new()),
            staged_mmaps_order: RwLock::new(VecDeque::new()),
            finished_uploads_order: RwLock::new(VecDeque::new()),
            completing_uploads: parking_lot::Mutex::new(std::collections::HashSet::new()),
            work: Arc::new(crate::work::WorkCounters::default()),
            clock: Arc::new(SystemClock),
        }
    }

    /// Counts staged part writes and syncs into `work`.
    pub fn with_work_counters(mut self, work: Arc<crate::work::WorkCounters>) -> Self {
        self.work = work;
        self
    }

    pub fn with_clock(mut self, clock: Arc<dyn Clock>) -> Self {
        self.clock = clock;
        self
    }

    /// Removes up to `budget` incomplete uploads older than `max_age_ms`, returning
    /// `(removed_count, more_waiting)`.
    pub fn cleanup_expired(&self, now_ms: u64, max_age_ms: u64, budget: usize) -> (usize, bool) {
        if budget == 0 {
            return (0, false);
        }
        let mut expired = Vec::new();
        let mut more = false;
        {
            let uploads = self.uploads.read();
            for (id, u) in uploads.iter() {
                if now_ms.saturating_sub(u.initiated_at) >= max_age_ms {
                    if expired.len() < budget {
                        expired.push(id.clone());
                    } else {
                        more = true;
                        break;
                    }
                }
            }
        }
        let mut removed = 0;
        for id in expired {
            if self.abort_upload(&id).is_ok() {
                removed += 1;
            }
        }
        (removed, more)
    }

    pub fn get_or_mmap_part(&self, path: &Path) -> std::io::Result<Arc<Mmap>> {
        {
            let guard = self.staged_mmaps.read();
            if let Some(m) = guard.get(path) {
                return Ok(Arc::clone(m));
            }
        }
        let mut guard = self.staged_mmaps.write();
        if let Some(m) = guard.get(path) {
            return Ok(Arc::clone(m));
        }
        let file = std::fs::File::open(path)?;
        // SAFETY: completed multipart part files under `.staging/` are written atomically via
        // temporary-file rename and are never mutated or truncated in place once published.
        let mmap = Arc::new(unsafe { Mmap::map(&file)? });
        let key = path.to_path_buf();
        guard.insert(key.clone(), Arc::clone(&mmap));
        let mut order = self.staged_mmaps_order.write();
        order.push_back(key);
        while guard.len() > MAX_STAGED_MMAPS {
            if let Some(oldest) = order.pop_front() {
                if oldest.as_path() != path {
                    guard.remove(&oldest);
                }
            } else {
                break;
            }
        }
        Ok(mmap)
    }

    /// Starts an upload. Its staging directory is created here, and only if it does not exist
    /// yet, so an id (and the parts of a completed object stored under it) is never reused.
    pub fn create_upload(&self, bucket: &str, bucket_id: u32, key: &str) -> std::io::Result<String> {
        self.create_upload_with_sse(bucket, bucket_id, key, None)
    }

    pub fn create_upload_with_sse(
        &self,
        bucket: &str,
        bucket_id: u32,
        key: &str,
        sse: Option<crate::sse::SseAttr>,
    ) -> std::io::Result<String> {
        const MAX_ACTIVE_UPLOADS: usize = 10_000;
        if self.uploads.read().len() >= MAX_ACTIVE_UPLOADS {
            return Err(std::io::Error::other(
                "too many active multipart uploads",
            ));
        }
        let rng = ring::rand::SystemRandom::new();
        let upload_id = loop {
            let mut rnd = [0u8; 16];
            ring::rand::SecureRandom::fill(&rng, &mut rnd)
                .map_err(|_| std::io::Error::other("CSPRNG failed"))?;
            let id = format!("upload-{:032x}", u128::from_be_bytes(rnd));
            match std::fs::create_dir(self.staging_dir.join(&id)) {
                Ok(()) => {
                    crate::vfile::sync_dir_path(&self.staging_dir)?;
                    break id;
                }
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(e) => return Err(e),
            }
        };

        let now_ms = self.clock.now_ns() / 1_000_000;

        let upload_dir = self.staging_dir.join(&upload_id);
        let _ = std::fs::create_dir_all(&upload_dir);

        let fsm_enc = match &sse {
            Some(crate::sse::SseAttr::SseC { .. }) => crate::fsm::UploadEncryption::SseC,
            Some(crate::sse::SseAttr::SseS3 { .. }) => crate::fsm::UploadEncryption::SseS3,
            Some(crate::sse::SseAttr::SseKms { .. }) => crate::fsm::UploadEncryption::SseKms,
            None => crate::fsm::UploadEncryption::None,
        };
        let upload = MultipartUpload {
            upload_id: upload_id.clone(),
            bucket: bucket.to_string(),
            bucket_id,
            key: key.to_string(),
            initiated_at: now_ms,
            parts: BTreeMap::new(),
            checksum_alg: None,
            checksum_type: None,
            attrs: crate::attrs::Attrs::new(),
            tags: None,
            initiator_account: crate::iam::ROOT_ACCOUNT.to_string(),
            owner_account: crate::iam::ROOT_ACCOUNT.to_string(),
            sse,
        };

        self.upload_states
            .write()
            .insert(upload_id.clone(), crate::fsm::UploadState::Open(fsm_enc));
        self.uploads.write().insert(upload_id.clone(), upload);
        Ok(upload_id)
    }

    pub fn set_upload_owners(&self, upload_id: &str, initiator_account: &str, owner_account: &str) {
        if let Some(u) = self.uploads.write().get_mut(upload_id) {
            u.initiator_account = initiator_account.to_string();
            u.owner_account = owner_account.to_string();
        }
    }

    pub fn upload_owner_account(&self, upload_id: &str) -> Option<String> {
        self.uploads.read().get(upload_id).map(|u| u.owner_account.clone())
    }

    pub fn upload_owners(&self, upload_id: &str) -> Option<(String, String)> {
        self.uploads
            .read()
            .get(upload_id)
            .map(|u| (u.initiator_account.clone(), u.owner_account.clone()))
    }

    pub fn upload_bucket_id(&self, upload_id: &str) -> Option<u32> {
        self.uploads.read().get(upload_id).map(|u| u.bucket_id)
    }

    /// Checks multipart upload SSE parameters via `fsm::upload_step` (#121, #881).
    pub fn check_upload_sse(
        &self,
        upload_id: &str,
        op: UploadSseOp,
        provided: &crate::sse::WriteSseRequest,
        master_key: Option<&crate::sse::SseMasterKey>,
        kms_store: Option<&crate::sse::SseKmsStore>,
    ) -> Result<Option<(crate::sse::SseAttr, crate::sse::SseDek)>, crate::fsm::Refusal> {
        let st = self
            .upload_states
            .read()
            .get(upload_id)
            .copied()
            .ok_or(crate::fsm::NO_SUCH_UPLOAD)?;
        let (upload_b_id, upload_key, sse_attr) = {
            let guard = self.uploads.read();
            match guard.get(upload_id) {
                Some(u) => (u.bucket_id, u.key.clone(), u.sse.clone()),
                None => (0, String::new(), None),
            }
        };
        let init_ctx = crate::sse::SseObjectContext::new(upload_b_id, &upload_key, 0);
        let part_sse = match (&sse_attr, provided) {
            (Some(attr @ crate::sse::SseAttr::SseC { .. }), crate::sse::WriteSseRequest::SseC(k)) => {
                if attr.verify_ssec_key_with_context(k, &init_ctx) {
                    crate::fsm::PartSseC::Matched
                } else {
                    crate::fsm::PartSseC::Mismatched
                }
            }
            (Some(crate::sse::SseAttr::SseC { .. }), crate::sse::WriteSseRequest::None) => {
                crate::fsm::PartSseC::Absent
            }
            (Some(crate::sse::SseAttr::SseC { .. }), _) => crate::fsm::PartSseC::Mismatched,
            (
                Some(crate::sse::SseAttr::SseS3 { .. }),
                crate::sse::WriteSseRequest::None | crate::sse::WriteSseRequest::SseS3,
            ) => crate::fsm::PartSseC::Absent,
            (Some(crate::sse::SseAttr::SseS3 { .. }), _) => crate::fsm::PartSseC::Mismatched,
            (
                Some(crate::sse::SseAttr::SseKms { .. }),
                crate::sse::WriteSseRequest::None | crate::sse::WriteSseRequest::SseKms { .. },
            ) => crate::fsm::PartSseC::Absent,
            (Some(crate::sse::SseAttr::SseKms { .. }), _) => crate::fsm::PartSseC::Mismatched,
            (None, crate::sse::WriteSseRequest::None) => crate::fsm::PartSseC::Absent,
            (None, _) => crate::fsm::PartSseC::Mismatched,
        };
        let event = match op {
            UploadSseOp::UploadPart => crate::fsm::UploadEvent::UploadPart { sse_c: part_sse },
            UploadSseOp::Complete => crate::fsm::UploadEvent::Complete { sse_c: part_sse },
        };
        let _next = crate::fsm::upload_step(st, event)?;
        match (&sse_attr, provided) {
            (Some(attr @ crate::sse::SseAttr::SseC { .. }), crate::sse::WriteSseRequest::SseC(k)) => {
                let dek = attr
                    .derive_dek_with_context(k, &init_ctx)
                    .map_err(|_| crate::fsm::SSE_C_MISMATCH)?;
                Ok(Some((attr.clone(), dek)))
            }
            (Some(crate::sse::SseAttr::SseC { .. }), _) => Err(crate::fsm::SSE_C_REQUIRED),
            (
                Some(
                    attr @ crate::sse::SseAttr::SseS3 {
                        format,
                        wrap_nonce,
                        wrapped_dek,
                        key_fp,
                        nonce_prefix,
                        ..
                    },
                ),
                _,
            ) => {
                let mk = master_key.ok_or(crate::fsm::Refusal {
                    status: 500,
                    code: "InternalError",
                    why: "SSE-S3 master key is not loaded for encrypted multipart upload",
                })?;
                let dek = match format {
                    crate::sse::SseFormat::LegacyAwe1 => {
                        mk.unwrap_dek_for(*key_fp, *wrap_nonce, wrapped_dek)
                    }
                    crate::sse::SseFormat::V3Awe2 => {
                        let fp = key_fp.ok_or(crate::fsm::Refusal {
                            status: 500,
                            code: "InternalError",
                            why: "SSE-S3 v3 upload metadata missing key fingerprint",
                        })?;
                        mk.unwrap_dek_v3(
                            &fp,
                            *wrap_nonce,
                            wrapped_dek,
                            &init_ctx,
                            attr.flags_byte(),
                            nonce_prefix,
                        )
                    }
                }
                .map_err(|_| crate::fsm::Refusal {
                    status: 500,
                    code: "InternalError",
                    why: "SSE-S3 DEK unwrap failed (master key mismatch or corrupt metadata)",
                })?;
                Ok(Some((attr.clone(), dek)))
            }
            (
                Some(
                    attr @ crate::sse::SseAttr::SseKms {
                        format,
                        provider_kind,
                        key_version,
                        wrap_nonce,
                        wrapped_dek,
                        key_id,
                        context_json,
                        nonce_prefix,
                        ..
                    },
                ),
                _,
            ) => {
                if *provider_kind != crate::sse::SSE_KMS_PROVIDER_LOCAL_FILE {
                    return Err(crate::fsm::Refusal {
                        status: 500,
                        code: "InternalError",
                        why: "SSE-KMS upload requires an unsupported external KMS provider",
                    });
                }
                let store = kms_store.ok_or(crate::fsm::Refusal {
                    status: 500,
                    code: "InternalError",
                    why: "SSE-KMS keys file is not loaded for encrypted multipart upload",
                })?;
                let dek = match format {
                    crate::sse::SseFormat::LegacyAwe1 => {
                        let wn: [u8; 12] = wrap_nonce.as_slice().try_into().map_err(|_| {
                            crate::fsm::Refusal {
                                status: 500,
                                code: "InternalError",
                                why: "SSE-KMS wrap nonce corrupt",
                            }
                        })?;
                        let wd: &[u8; crate::sse::SSE_S3_WRAPPED_LEN] =
                            wrapped_dek.as_slice().try_into().map_err(|_| {
                                crate::fsm::Refusal {
                                    status: 500,
                                    code: "InternalError",
                                    why: "SSE-KMS wrapped DEK corrupt",
                                }
                            })?;
                        store.unwrap_dek(key_id, wn, wd, context_json)
                    }
                    crate::sse::SseFormat::V3Awe2 => store.unwrap_dek_v3(
                        key_id,
                        key_version,
                        wrap_nonce,
                        wrapped_dek,
                        context_json,
                        &init_ctx,
                        attr.flags_byte(),
                        nonce_prefix,
                    ),
                }
                .map_err(|_| crate::fsm::Refusal {
                    status: 500,
                    code: "InternalError",
                    why: "SSE-KMS DEK unwrap failed (key missing, mismatch, or corrupt metadata)",
                })?;
                Ok(Some((attr.clone(), dek)))
            }
            (None, _) => Ok(None),
        }
    }

    /// Runs `fsm::upload_step` under the multipart lock and returns either a locally derived DEK
    /// (plaintext/SSE-C/SSE-S3) or `NeedsKmsUnwrap` so callers can unwrap SSE-KMS asynchronously
    /// outside all multipart locks (#899).
    pub fn check_upload_sse_fsm(
        &self,
        upload_id: &str,
        op: UploadSseOp,
        provided: &crate::sse::WriteSseRequest,
        master_key: Option<&crate::sse::SseMasterKey>,
    ) -> Result<UploadSseCheck, crate::fsm::Refusal> {
        let st = self
            .upload_states
            .read()
            .get(upload_id)
            .copied()
            .ok_or(crate::fsm::NO_SUCH_UPLOAD)?;
        let (upload_b_id, upload_key, sse_attr) = {
            let guard = self.uploads.read();
            match guard.get(upload_id) {
                Some(u) => (u.bucket_id, u.key.clone(), u.sse.clone()),
                None => (0, String::new(), None),
            }
        };
        let init_ctx = crate::sse::SseObjectContext::new(upload_b_id, &upload_key, 0);
        let part_sse = match (&sse_attr, provided) {
            (Some(attr @ crate::sse::SseAttr::SseC { .. }), crate::sse::WriteSseRequest::SseC(k)) => {
                if attr.verify_ssec_key_with_context(k, &init_ctx) {
                    crate::fsm::PartSseC::Matched
                } else {
                    crate::fsm::PartSseC::Mismatched
                }
            }
            (Some(crate::sse::SseAttr::SseC { .. }), crate::sse::WriteSseRequest::None) => {
                crate::fsm::PartSseC::Absent
            }
            (Some(crate::sse::SseAttr::SseC { .. }), _) => crate::fsm::PartSseC::Mismatched,
            (
                Some(crate::sse::SseAttr::SseS3 { .. }),
                crate::sse::WriteSseRequest::None | crate::sse::WriteSseRequest::SseS3,
            ) => crate::fsm::PartSseC::Absent,
            (Some(crate::sse::SseAttr::SseS3 { .. }), _) => crate::fsm::PartSseC::Mismatched,
            (
                Some(crate::sse::SseAttr::SseKms { .. }),
                crate::sse::WriteSseRequest::None | crate::sse::WriteSseRequest::SseKms { .. },
            ) => crate::fsm::PartSseC::Absent,
            (Some(crate::sse::SseAttr::SseKms { .. }), _) => crate::fsm::PartSseC::Mismatched,
            (None, crate::sse::WriteSseRequest::None) => crate::fsm::PartSseC::Absent,
            (None, _) => crate::fsm::PartSseC::Mismatched,
        };
        let event = match op {
            UploadSseOp::UploadPart => crate::fsm::UploadEvent::UploadPart { sse_c: part_sse },
            UploadSseOp::Complete => crate::fsm::UploadEvent::Complete { sse_c: part_sse },
        };
        let _next = crate::fsm::upload_step(st, event)?;
        match (&sse_attr, provided) {
            (Some(attr @ crate::sse::SseAttr::SseKms { .. }), _) => {
                Ok(UploadSseCheck::NeedsKmsUnwrap {
                    bucket_id: upload_b_id,
                    key: upload_key,
                    attr: attr.clone(),
                })
            }
            _ => self
                .check_upload_sse(upload_id, op, provided, master_key, None)
                .map(UploadSseCheck::Ready),
        }
    }

    /// Writes a part to a temporary file, syncs it and renames it into place, so a failed
    /// re-upload of a part number leaves the earlier, acknowledged part intact.
    pub fn write_staged_part(
        &self,
        upload_id: &str,
        part_number: u32,
        data: &[u8],
    ) -> std::io::Result<PathBuf> {
        let mut w = self.begin_part(upload_id, part_number)?;
        w.write_unbuffered(data)?;
        w.finish()
    }

    /// Starts a part whose body arrives in pieces (#36): see `PartWriter`.
    pub fn begin_part(&self, upload_id: &str, part_number: u32) -> std::io::Result<PartWriter> {
        if !upload_id_is_path_safe(upload_id) {
            return Err(std::io::Error::new(std::io::ErrorKind::InvalidInput, "upload id is not a single path component"));
        }
        let upload_dir = self.staging_dir.join(upload_id);
        let path = upload_dir.join(format!("part_{:05}.dat", part_number));
        static PART_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        let nanos = self.clock.now_ns();
        let seq = PART_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let tmp = upload_dir.join(format!("part_{:05}.dat.partial-{}-{}", part_number, nanos, seq));
        let mut opts = std::fs::OpenOptions::new();
        opts.write(true).create_new(true);
        let file = match opts.open(&tmp) {
            Ok(f) => f,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                std::fs::create_dir_all(&upload_dir)?;
                opts.open(&tmp)?
            }
            Err(e) => return Err(e),
        };
        Ok(PartWriter { file, tmp, path, buf: Vec::new(), written: 0, work: Arc::clone(&self.work), done: false, coalesced: false, inflight: None })
    }

    pub fn get_upload(&self, upload_id: &str) -> Option<MultipartUpload> {
        self.uploads.read().get(upload_id).cloned()
    }

    /// Verifies that `upload_id` exists and belongs to `(bucket, key)` (#122).
    pub fn validate_upload_target(&self, upload_id: &str, bucket: &str, key: &str) -> Result<(), &'static str> {
        if !upload_id_is_path_safe(upload_id) {
            return Err("NoSuchUpload");
        }
        if let Some(u) = self.uploads.read().get(upload_id) {
            return if u.bucket == bucket && u.key == key {
                Ok(())
            } else {
                Err("NoSuchUpload")
            };
        }
        if let Some(c) = self.completed_results.read().get(upload_id) {
            return if c.bucket == bucket && c.key == key {
                Ok(())
            } else {
                Err("NoSuchUpload")
            };
        }
        if let Some(p) = self.pending_notary_completes.read().get(upload_id) {
            return if p.bucket == bucket && p.key == key {
                Ok(())
            } else {
                Err("NoSuchUpload")
            };
        }
        Err("NoSuchUpload")
    }

    /// Returns `(checksum_alg, checksum_type)` if `upload_id` exists, without cloning the part map.
    pub fn upload_checksum_info(&self, upload_id: &str) -> Option<(Option<crate::checksum::ChecksumAlgorithm>, Option<String>)> {
        self.uploads.read().get(upload_id).map(|u| (u.checksum_alg, u.checksum_type.clone()))
    }

    /// What CompleteMultipartUpload needs from an upload, without cloning its part map (#57):
    /// `(checksum_alg, checksum_type, tags, attrs)`, the attributes given at create (#111).
    #[allow(clippy::type_complexity)]
    pub fn upload_complete_info(
        &self,
        upload_id: &str,
    ) -> Option<(Option<crate::checksum::ChecksumAlgorithm>, Option<String>, Option<crate::tagging::TagSet>, crate::attrs::Attrs)> {
        self.uploads
            .read()
            .get(upload_id)
            .map(|u| (u.checksum_alg, u.checksum_type.clone(), u.tags.clone(), u.attrs.clone()))
    }

    pub fn set_upload_checksum(&self, upload_id: &str, alg: crate::checksum::ChecksumAlgorithm, checksum_type: String) {
        if let Some(u) = self.uploads.write().get_mut(upload_id) {
            u.checksum_alg = Some(alg);
            u.checksum_type = Some(checksum_type);
        }
    }

    pub fn set_upload_attrs(&self, upload_id: &str, attrs: crate::attrs::Attrs) {
        if let Some(u) = self.uploads.write().get_mut(upload_id) {
            u.attrs = attrs;
        }
    }

    pub fn set_upload_tags(&self, upload_id: &str, tags: crate::tagging::TagSet) {
        if let Some(u) = self.uploads.write().get_mut(upload_id) {
            u.tags = Some(tags);
        }
    }

    pub fn set_part_checksum(&self, upload_id: &str, part_number: u32, alg: crate::checksum::ChecksumAlgorithm, value: String) {
        if let Some(u) = self.uploads.write().get_mut(upload_id) {
            if let Some(p) = u.parts.get_mut(&part_number) {
                p.checksum = Some((alg, value));
            }
        }
    }

    #[allow(clippy::too_many_arguments)] // Preserves existing API/handler parameter list without behavior change
    pub fn upload_part(
        &self,
        upload_id: &str,
        part_number: u32,
        vol_offset: u64,
        size: u64,
        raw_md5: [u8; 16],
        etag_hi: u64,
        etag_lo: u64,
        etag_hex: String,
        staged_path: Option<PathBuf>,
    ) -> Result<String, &'static str> {
        if !(1..=10_000).contains(&part_number) {
            return Err("InvalidArgument");
        }

        {
            let states = self.upload_states.read();
            let st = states.get(upload_id).copied().ok_or("NoSuchUpload")?;
            let sse_c = match st {
                crate::fsm::UploadState::Open(crate::fsm::UploadEncryption::SseC) => crate::fsm::PartSseC::Matched,
                _ => crate::fsm::PartSseC::Absent,
            };
            crate::fsm::upload_step(st, crate::fsm::UploadEvent::UploadPart { sse_c }).map_err(|r| r.code)?;
        }
        let mut uploads = self.uploads.write();
        let upload = uploads.get_mut(upload_id).ok_or("NoSuchUpload")?;

        let now_ms = self.clock.now_ns() / 1_000_000;

        let part = StagedPart {
            part_number,
            size,
            vol_offset,
            etag_hi,
            etag_lo,
            etag_hex: etag_hex.clone(),
            raw_md5,
            uploaded_at: now_ms,
            staged_path,
            checksum: None,
        };

        // Atomically replace prior upload of same partNumber
        upload.parts.insert(part_number, part);
        Ok(etag_hex)
    }

    pub fn abort_upload(&self, upload_id: &str) -> Result<(), &'static str> {
        {
            let mut states = self.upload_states.write();
            let completing = self.completing_uploads.lock();
            if completing.contains(upload_id) {
                return Err("NoSuchUpload");
            }
            let st = states.get(upload_id).copied().ok_or("NoSuchUpload")?;
            let next = crate::fsm::upload_step(st, crate::fsm::UploadEvent::Abort).map_err(|r| r.code)?;
            states.insert(upload_id.to_string(), next);
        }
        let mut uploads = self.uploads.write();
        let upload = uploads.remove(upload_id).ok_or("NoSuchUpload")?;
        drop(uploads);
        let upload_dir = self.staging_dir.join(&upload.upload_id);
        let _ = std::fs::remove_dir_all(&upload_dir);
        self.record_finished_upload(upload_id);
        Ok(())
    }

    /// Exclusively claims an open upload before writing its durable `AWNMPU1` manifest needle,
    /// preventing concurrent `abort_upload` or duplicate completion from creating an orphan needle (#851).
    pub fn try_claim_complete(&self, upload_id: &str) -> Result<CompleteClaim<'_>, &'static str> {
        let states = self.upload_states.read();
        let mut completing = self.completing_uploads.lock();
        let st = states.get(upload_id).copied().ok_or("NoSuchUpload")?;
        if !matches!(st, crate::fsm::UploadState::Open(_)) || completing.contains(upload_id) {
            return Err("NoSuchUpload");
        }
        completing.insert(upload_id.to_string());
        Ok(CompleteClaim {
            manager: self,
            upload_id: upload_id.to_string(),
            committed: false,
        })
    }

    /// Validates and completes in one step (prepare, then commit).
    pub fn complete_upload(
        &self,
        upload_id: &str,
        declared_parts: &[(u32, String)], // (part_number, etag)
    ) -> Result<(String, u64, Vec<PartExtent>), &'static str> {
        let (etag, total, extents) = self.prepare_complete(upload_id, declared_parts)?;
        self.commit_complete(upload_id, extents.clone())?;
        Ok((etag, total, extents))
    }

    /// Checks the part list and computes the object's extents and ETag without changing
    /// anything, so a failure after this (the manifest write) leaves the upload in place.
    pub fn prepare_complete(
        &self,
        upload_id: &str,
        declared_parts: &[(u32, String)], // (part_number, etag)
    ) -> Result<(String, u64, Vec<PartExtent>), &'static str> {
        if declared_parts.is_empty() {
            return Err("MalformedXML");
        }

        let uploads = self.uploads.read();
        let upload = uploads.get(upload_id).ok_or("NoSuchUpload")?;

        // 1. Verify non-decreasing part order (InvalidPartOrder); consecutive duplicates
        // keep the last entry so a resent part finishing last succeeds (#111).
        for i in 1..declared_parts.len() {
            if declared_parts[i].0 < declared_parts[i - 1].0 {
                return Err("InvalidPartOrder");
            }
        }
        let mut deduped: Vec<(u32, &str)> = Vec::with_capacity(declared_parts.len());
        for (p_num, etag) in declared_parts {
            if let Some(last) = deduped.last_mut().filter(|(n, _)| *n == *p_num) {
                last.1 = etag.as_str();
            } else {
                deduped.push((*p_num, etag.as_str()));
            }
        }

        // 2. Verify all declared parts exist and match recorded ETag (InvalidPart)
        let mut staged_selected = Vec::with_capacity(deduped.len());
        for (p_num, declared_etag) in &deduped {
            let staged = upload.parts.get(p_num).ok_or("InvalidPart")?;
            let clean_declared = declared_etag.trim_matches('"');
            if staged.etag_hex != clean_declared {
                return Err("InvalidPart");
            }
            staged_selected.push(staged.clone());
        }

        // 3. Verify min part size >= 5 MiB for all except last part (EntityTooSmall)
        let enforce_min = self.enforce_min_part_size.load(Ordering::Relaxed);
        if enforce_min {
            for staged in staged_selected.iter().take(staged_selected.len().saturating_sub(1)) {
                if staged.size < MIN_PART_SIZE {
                    return Err("EntityTooSmall");
                }
            }
        }

        // 4. Compute composite ETag: "<md5(concat(raw_md5_1..k))>-<k>"
        let mut composite_hasher = Md5::new();
        let mut extents = Vec::with_capacity(staged_selected.len());
        let mut cumulative_end = 0u64;

        for staged in &staged_selected {
            composite_hasher.update(staged.raw_md5);
            cumulative_end += staged.size;
            extents.push(PartExtent {
                vol_offset: staged.vol_offset,
                part_size: staged.size,
                cumulative_end,
                ref_count: 1,
                raw_md5: staged.raw_md5,
                staged_path: staged.staged_path.clone(),
                checksum: staged.checksum.clone(),
            });
        }

        let composite_digest: [u8; 16] = composite_hasher.finalize().into();
        let mut composite_hex = String::with_capacity(32);
        for b in composite_digest {
            composite_hex.push_str(&format!("{:02x}", b));
        }
        let composite_etag = format!("{}-{}", composite_hex, staged_selected.len());

        Ok((composite_etag, cumulative_end, extents))
    }

    /// Ends the upload and registers the object's extents. Call it after the manifest needle
    /// is written. `NoSuchUpload` if the upload was aborted or completed meanwhile.
    pub fn commit_complete(&self, upload_id: &str, extents: Vec<PartExtent>) -> Result<(), &'static str> {
        {
            let mut states = self.upload_states.write();
            let st = states.get(upload_id).copied().ok_or("NoSuchUpload")?;
            let sse_c = match st {
                crate::fsm::UploadState::Open(crate::fsm::UploadEncryption::SseC) => crate::fsm::PartSseC::Matched,
                _ => crate::fsm::PartSseC::Absent,
            };
            let next = crate::fsm::upload_step(st, crate::fsm::UploadEvent::Complete { sse_c }).map_err(|r| r.code)?;
            states.insert(upload_id.to_string(), next);
        }
        let upload = self.uploads.write().remove(upload_id).ok_or("NoSuchUpload")?;
        self.completed_extents.write().insert((upload.bucket_id, upload.key.clone()), extents);
        self.record_finished_upload(upload_id);
        Ok(())
    }

    pub fn record_completed_result(&self, upload_id: &str, result: CompletedUploadResult) {
        self.completed_results.write().insert(upload_id.to_string(), result);
    }

    pub fn get_completed_result(&self, upload_id: &str) -> Option<CompletedUploadResult> {
        let st = self.upload_states.read().get(upload_id).copied()?;
        if st != crate::fsm::UploadState::Completed {
            return None;
        }
        if crate::fsm::upload_step(
            st,
            crate::fsm::UploadEvent::Complete {
                sse_c: crate::fsm::PartSseC::Absent,
            },
        )
        .is_ok()
        {
            self.completed_results.read().get(upload_id).cloned()
        } else {
            None
        }
    }

    pub fn record_pending_notary_complete(&self, upload_id: &str, pending: PendingNotaryComplete) {
        self.pending_notary_completes
            .write()
            .insert(upload_id.to_string(), pending);
    }

    pub fn get_pending_notary_complete(&self, upload_id: &str) -> Option<PendingNotaryComplete> {
        let st = self.upload_states.read().get(upload_id).copied()?;
        if st != crate::fsm::UploadState::Completed {
            return None;
        }
        self.pending_notary_completes.read().get(upload_id).cloned()
    }

    pub fn promote_pending_notary_complete(&self, upload_id: &str, result: CompletedUploadResult) {
        self.completed_results
            .write()
            .insert(upload_id.to_string(), result);
        self.pending_notary_completes.write().remove(upload_id);
    }

    pub fn get_completed_extents(&self, bucket_id: u32, key: &str) -> Option<Vec<PartExtent>> {
        self.completed_extents.read().get(&(bucket_id, key.to_string())).cloned()
    }

    /// Re-registers a completed object's extents (used when recovery replays its manifest needle).
    pub fn restore_completed(&self, bucket_id: u32, key: &str, extents: Vec<PartExtent>) {
        self.completed_extents.write().insert((bucket_id, key.to_string()), extents);
    }

    /// Removes cached live extents for `(bucket_id, key)` when the key is deleted or overwritten
    /// by a non-multipart object (#843).
    pub fn remove_completed_extents(&self, bucket_id: u32, key: &str) {
        self.completed_extents.write().remove(&(bucket_id, key.to_string()));
    }

    /// Records a finished (completed or aborted) upload ID and evicts oldest finished entries
    /// beyond `MAX_FINISHED_UPLOADS` so `upload_states` and `completed_results` stay bounded (#843).
    fn record_finished_upload(&self, upload_id: &str) {
        let mut evicted = Vec::new();
        {
            let mut order = self.finished_uploads_order.write();
            order.push_back(upload_id.to_string());
            while order.len() > MAX_FINISHED_UPLOADS {
                if let Some(old) = order.pop_front() {
                    evicted.push(old);
                }
            }
        }
        if evicted.is_empty() {
            return;
        }
        let active = self.uploads.read();
        let to_drop: Vec<String> = evicted.into_iter().filter(|id| !active.contains_key(id)).collect();
        drop(active);
        if to_drop.is_empty() {
            return;
        }
        {
            let mut results = self.completed_results.write();
            for id in &to_drop {
                results.remove(id);
            }
        }
        {
            let mut states = self.upload_states.write();
            for id in &to_drop {
                states.remove(id);
            }
        }
    }

    /// Evicts cached `staged_mmaps` for `extents` and removes their `.staging/<upload_id>`
    /// directories under `self.staging_dir` (#843). Only direct children whose directory name
    /// satisfies `is_valid_upload_id` (#501) are ever removed. Returns bytes reclaimed on disk.
    pub fn reclaim_extents(&self, extents: &[PartExtent]) -> u64 {
        let mut upload_dirs: HashSet<PathBuf> = HashSet::new();
        let mut exact_paths: Vec<PathBuf> = Vec::new();
        for ext in extents {
            if let Some(ref p) = ext.staged_path {
                exact_paths.push(p.clone());
                if let Some(parent) = p.parent() {
                    let valid_child = parent.parent() == Some(self.staging_dir.as_path())
                        && parent
                            .file_name()
                            .and_then(|n| n.to_str())
                            .is_some_and(upload_id_is_path_safe);
                    if valid_child {
                        upload_dirs.insert(parent.to_path_buf());
                    }
                }
            }
        }
        if !exact_paths.is_empty() || !upload_dirs.is_empty() {
            let mut mmaps = self.staged_mmaps.write();
            for p in &exact_paths {
                mmaps.remove(p);
            }
            if !upload_dirs.is_empty() {
                mmaps.retain(|k, _| k.parent().is_none_or(|parent| !upload_dirs.contains(parent)));
            }
            let mut order = self.staged_mmaps_order.write();
            order.retain(|p| mmaps.contains_key(p));
        }

        let mut reclaimed = 0u64;
        for dir in upload_dirs {
            if let Ok(rd) = std::fs::read_dir(&dir) {
                for entry in rd.flatten() {
                    if let Ok(meta) = entry.metadata() {
                        reclaimed = reclaimed.saturating_add(meta.len());
                    }
                }
            }
            if let Err(err) = std::fs::remove_dir_all(&dir) {
                // On Windows, an in-flight reader holding an Arc<Mmap> briefly locks the file.
                // Retry once after yielding before warning so reclamation failures are visible.
                std::thread::yield_now();
                if let Err(retry_err) = std::fs::remove_dir_all(&dir) {
                    tracing::warn!(
                        path = %dir.display(),
                        first_error = %err,
                        retry_error = %retry_err,
                        "reclaim_extents: could not remove staging directory"
                    );
                }
            }
        }
        reclaimed
    }
}

/// Size of the pieces a streamed part is written in.
pub const PART_CHUNK: usize = 1 << 20;

/// A part file being written: a temporary file renamed into place by `finish`, removed if the
/// writer is dropped before.
pub struct PartWriter {
    file: std::fs::File,
    tmp: PathBuf,
    path: PathBuf,
    buf: Vec<u8>,
    written: u64,
    work: Arc<crate::work::WorkCounters>,
    done: bool,
    coalesced: bool,
    inflight: Option<crate::work::InflightGuard>,
}

impl PartWriter {
    pub fn written(&self) -> u64 {
        self.written
    }

    /// Adds arriving bytes; they go to the file in `PART_CHUNK` pieces.
    pub fn write(&mut self, mut data: &[u8]) -> std::io::Result<()> {
        if self.buf.capacity() == 0 {
            self.buf.reserve_exact(PART_CHUNK);
            self.inflight = Some(self.work.hold_inflight(PART_CHUNK as u64));
        }
        self.written += data.len() as u64;
        while !data.is_empty() {
            let n = (PART_CHUNK - self.buf.len()).min(data.len());
            self.buf.extend_from_slice(&data[..n]);
            data = &data[n..];
            if self.buf.len() == PART_CHUNK {
                self.flush()?;
            }
        }
        Ok(())
    }

    /// Writes a chunk already coalesced into a `PART_CHUNK` buffer on the async pipeline.
    pub fn write_coalesced(&mut self, data: &[u8]) -> std::io::Result<()> {
        use std::io::Write;
        self.coalesced = true;
        if self.inflight.is_none() {
            // The pipeline's buffer is held while this part is written, as `write`'s own is (#133).
            self.inflight = Some(self.work.hold_inflight(PART_CHUNK as u64));
        }
        self.file.write_all(data)?;
        self.work.disk_write(data.len() as u64);
        self.written += data.len() as u64;
        Ok(())
    }

    /// One write of a whole part held in memory: no buffer, no copy.
    fn write_unbuffered(&mut self, data: &[u8]) -> std::io::Result<()> {
        use std::io::Write;
        self.file.write_all(data)?;
        self.work.disk_write(data.len() as u64);
        self.written += data.len() as u64;
        Ok(())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        use std::io::Write;
        if !self.buf.is_empty() {
            self.file.write_all(&self.buf)?;
            self.work.disk_write(self.buf.len() as u64);
            self.buf.clear();
        }
        Ok(())
    }

    /// Writes what is left, syncs, and renames the file into place.
    pub fn finish(mut self) -> std::io::Result<PathBuf> {
        let buffered = self.buf.capacity() > 0 || self.coalesced;
        self.flush()?;
        if buffered {
            self.work.payload_copy(self.written);
        }
        self.file.sync_data()?;
        self.work.disk_sync();
        std::fs::rename(&self.tmp, &self.path)?;
        if let Some(parent) = self.path.parent() {
            crate::vfile::sync_dir_path(parent)?;
        }
        self.done = true;
        Ok(self.path.clone())
    }
}

impl Drop for PartWriter {
    fn drop(&mut self) {
        if !self.done {
            let _ = std::fs::remove_file(&self.tmp);
        }
    }
}

impl Default for MultipartManager {
    fn default() -> Self {
        Self::new()
    }
}

/// True when `id` names one directory inside the staging directory and nothing else (#501): not
/// empty, no `..`, and no `/`, `\\`, `:` (a Windows drive prefix) or NUL.
pub fn upload_id_is_path_safe(id: &str) -> bool {
    !id.is_empty()
        && id != "."
        && !id.contains("..")
        && !id.chars().any(|c| matches!(c, '/' | '\\' | ':' | '\0'))
}

pub fn initiate_multipart_upload_result_xml(bucket: &str, key: &str, upload_id: &str) -> String {
    format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
        <InitiateMultipartUploadResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\n  \
          <Bucket>{}</Bucket>\n  \
          <Key>{}</Key>\n  \
          <UploadId>{}</UploadId>\n\
        </InitiateMultipartUploadResult>",
        xml_escape(bucket),
        xml_escape(key),
        xml_escape(upload_id)
    )
}

pub fn complete_multipart_upload_result_xml(
    bucket: &str,
    key: &str,
    etag: &str,
    location: &str,
) -> String {
    complete_multipart_upload_result_xml_with_checksum(bucket, key, etag, location, None)
}

pub fn complete_multipart_upload_result_xml_with_checksum(
    bucket: &str,
    key: &str,
    etag: &str,
    location: &str,
    checksum: Option<(crate::checksum::ChecksumAlgorithm, &str, &str)>,
) -> String {
    let mut cksum_xml = String::new();
    if let Some((alg, ct, val)) = checksum {
        cksum_xml.push_str(&format!(
            "\n  <{}>{}</{}>\n  <ChecksumType>{}</ChecksumType>",
            alg.xml_name(),
            xml_escape(val),
            alg.xml_name(),
            xml_escape(ct)
        ));
    }
    format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
        <CompleteMultipartUploadResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\n  \
          <Location>{}</Location>\n  \
          <Bucket>{}</Bucket>\n  \
          <Key>{}</Key>\n  \
          <ETag>\"{}\"</ETag>{}\n\
        </CompleteMultipartUploadResult>",
        xml_escape(location),
        xml_escape(bucket),
        xml_escape(key),
        etag,
        cksum_xml
    )
}

pub fn copy_part_result_xml(etag: &str, last_modified: &str) -> String {
    format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
        <CopyPartResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\n  \
          <LastModified>{}</LastModified>\n  \
          <ETag>\"{}\"</ETag>\n\
        </CopyPartResult>",
        xml_escape(last_modified),
        xml_escape(etag)
    )
}

pub struct ListPartsPage<'a> {
    pub bucket: &'a str,
    pub key: &'a str,
    pub upload_id: &'a str,
    pub initiator_id: &'a str,
    pub initiator_display_name: &'a str,
    pub owner_id: &'a str,
    pub owner_display_name: &'a str,
    pub part_number_marker: u32,
    pub next_part_number_marker: u32,
    pub max_parts: usize,
    pub is_truncated: bool,
    pub encoding_url: bool,
    pub parts: &'a [StagedPart],
}

pub fn list_parts_result_xml(p: &ListPartsPage<'_>) -> String {
    let mut out = format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
        <ListPartsResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\n  \
          <Bucket>{}</Bucket>\n  \
          <Key>{}</Key>\n  \
          <UploadId>{}</UploadId>\n  \
          <Initiator><ID>{}</ID><DisplayName>{}</DisplayName></Initiator>\n  \
          <Owner><ID>{}</ID><DisplayName>{}</DisplayName></Owner>\n  \
          <StorageClass>STANDARD</StorageClass>\n  \
          <PartNumberMarker>{}</PartNumberMarker>\n  \
          <NextPartNumberMarker>{}</NextPartNumberMarker>\n  \
          <MaxParts>{}</MaxParts>\n  \
          <IsTruncated>{}</IsTruncated>\n",
        xml_escape(p.bucket),
        xml_escape(p.key),
        xml_escape(p.upload_id),
        xml_escape(p.initiator_id),
        xml_escape(p.initiator_display_name),
        xml_escape(p.owner_id),
        xml_escape(p.owner_display_name),
        p.part_number_marker,
        p.next_part_number_marker,
        p.max_parts,
        p.is_truncated
    );
    if p.encoding_url {
        out.push_str("  <EncodingType>url</EncodingType>\n");
    }

    for part in p.parts {
        out.push_str("  <Part>\n");
        out.push_str(&format!("    <PartNumber>{}</PartNumber>\n", part.part_number));
        out.push_str(&format!("    <LastModified>{}</LastModified>\n", crate::versions::iso8601(part.uploaded_at.saturating_mul(1_000_000))));
        out.push_str(&format!("    <ETag>\"{}\"</ETag>\n", part.etag_hex));
        out.push_str(&format!("    <Size>{}</Size>\n", part.size));
        out.push_str("  </Part>\n");
    }

    out.push_str("</ListPartsResult>");
    out
}

pub struct ListUploadsPage<'a> {
    pub bucket: &'a str,
    pub prefix: &'a str,
    pub delimiter: &'a str,
    pub key_marker: &'a str,
    pub upload_id_marker: &'a str,
    pub next_key_marker: &'a str,
    pub next_upload_id_marker: &'a str,
    pub max_uploads: usize,
    pub is_truncated: bool,
    pub encoding_url: bool,
    pub uploads: &'a [(String, String, u64, String, String, String, String)],
    pub common_prefixes: &'a [String],
}

pub fn list_multipart_uploads_result_xml(p: &ListUploadsPage<'_>) -> String {
    let mut out = format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
        <ListMultipartUploadsResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\n  \
          <Bucket>{}</Bucket>\n  \
          <KeyMarker>{}</KeyMarker>\n  \
          <UploadIdMarker>{}</UploadIdMarker>\n  \
          <NextKeyMarker>{}</NextKeyMarker>\n  \
          <NextUploadIdMarker>{}</NextUploadIdMarker>\n  \
          <MaxUploads>{}</MaxUploads>\n  \
          <IsTruncated>{}</IsTruncated>\n",
        xml_escape(p.bucket),
        xml_escape(p.key_marker),
        xml_escape(p.upload_id_marker),
        xml_escape(p.next_key_marker),
        xml_escape(p.next_upload_id_marker),
        p.max_uploads,
        p.is_truncated
    );
    if !p.prefix.is_empty() {
        out.push_str(&format!("  <Prefix>{}</Prefix>\n", xml_escape(p.prefix)));
    }
    if !p.delimiter.is_empty() {
        out.push_str(&format!("  <Delimiter>{}</Delimiter>\n", xml_escape(p.delimiter)));
    }
    if p.encoding_url {
        out.push_str("  <EncodingType>url</EncodingType>\n");
    }

    for (key, upload_id, initiated_at, init_id, init_name, own_id, own_name) in p.uploads {
        out.push_str("  <Upload>\n");
        out.push_str(&format!("    <Key>{}</Key>\n", xml_escape(key)));
        out.push_str(&format!("    <UploadId>{}</UploadId>\n", xml_escape(upload_id)));
        out.push_str(&format!(
            "    <Initiator><ID>{}</ID><DisplayName>{}</DisplayName></Initiator>\n",
            xml_escape(init_id),
            xml_escape(init_name)
        ));
        out.push_str(&format!(
            "    <Owner><ID>{}</ID><DisplayName>{}</DisplayName></Owner>\n",
            xml_escape(own_id),
            xml_escape(own_name)
        ));
        out.push_str("    <StorageClass>STANDARD</StorageClass>\n");
        out.push_str(&format!("    <Initiated>{}</Initiated>\n", crate::versions::iso8601(initiated_at.saturating_mul(1_000_000))));
        out.push_str("  </Upload>\n");
    }

    for cp in p.common_prefixes {
        out.push_str(&format!("  <CommonPrefixes><Prefix>{}</Prefix></CommonPrefixes>\n", xml_escape(cp)));
    }

    out.push_str("</ListMultipartUploadsResult>");
    out
}

/// `AWNMPU<version>` on the first line; this build writes and reads version 1 (#50).
const EXTENTS_MANIFEST_PREFIX: &str = "AWNMPU";
const EXTENTS_MANIFEST_VERSION: u32 = 1;

/// Why a manifest could not be read.
#[derive(Debug, PartialEq, Eq)]
pub enum ManifestError {
    /// Written by a newer AwanFS.
    NewerVersion { found: u32, supported: u32 },
    Malformed,
}

/// Serialises a completed multipart object's extents. The manifest is written to the volume as
/// a needle flagged multipart, so boot recovery rebuilds the object in log order. Staged part
/// paths are stored relative to `staging_dir`, with `/` separators.
pub fn encode_extents_manifest(staging_dir: &Path, total_size: u64, extents: &[PartExtent]) -> Vec<u8> {
    let mut out = format!("{}{}\n{}\n", EXTENTS_MANIFEST_PREFIX, EXTENTS_MANIFEST_VERSION, total_size);
    for e in extents {
        let rel = e
            .staged_path
            .as_ref()
            .and_then(|p| p.strip_prefix(staging_dir).ok())
            .map(|r| {
                r.components()
                    .map(|c| c.as_os_str().to_string_lossy().into_owned())
                    .collect::<Vec<_>>()
                    .join("/")
            })
            .unwrap_or_default();
        let md5: String = e.raw_md5.iter().map(|b| format!("{:02x}", b)).collect();
        out.push_str(&format!(
            "{}\t{}\t{}\t{}\t{}\n",
            e.part_size, e.cumulative_end, e.vol_offset, md5, rel
        ));
    }
    out.into_bytes()
}

/// Parses a manifest written by `encode_extents_manifest`: (total size, extents).
pub fn decode_extents_manifest(staging_dir: &Path, bytes: &[u8]) -> Result<(u64, Vec<PartExtent>), ManifestError> {
    let first = std::str::from_utf8(bytes).ok().and_then(|t| t.lines().next()).ok_or(ManifestError::Malformed)?;
    let version: u32 = first.strip_prefix(EXTENTS_MANIFEST_PREFIX).and_then(|v| v.parse().ok()).ok_or(ManifestError::Malformed)?;
    if version > EXTENTS_MANIFEST_VERSION {
        return Err(ManifestError::NewerVersion { found: version, supported: EXTENTS_MANIFEST_VERSION });
    }
    decode_manifest_v1(staging_dir, bytes).ok_or(ManifestError::Malformed)
}

fn decode_manifest_v1(staging_dir: &Path, bytes: &[u8]) -> Option<(u64, Vec<PartExtent>)> {
    let text = std::str::from_utf8(bytes).ok()?;
    let mut lines = text.lines();
    lines.next()?;
    let total: u64 = lines.next()?.parse().ok()?;
    let mut extents = Vec::new();
    for line in lines {
        let f: Vec<&str> = line.split('\t').collect();
        if f.len() != 5 || f[3].len() != 32 {
            return None;
        }
        let mut raw_md5 = [0u8; 16];
        for (i, byte) in raw_md5.iter_mut().enumerate() {
            *byte = u8::from_str_radix(&f[3][2 * i..2 * i + 2], 16).ok()?;
        }
        let staged_path = if f[4].is_empty() {
            None
        } else {
            let mut p = staging_dir.to_path_buf();
            for c in f[4].split('/') {
                if !upload_id_is_path_safe(c) {
                    return None;
                }
                p.push(c);
            }
            Some(p)
        };
        extents.push(PartExtent {
            vol_offset: f[2].parse().ok()?,
            part_size: f[0].parse().ok()?,
            cumulative_end: f[1].parse().ok()?,
            ref_count: 1,
            raw_md5,
            staged_path,
            checksum: None,
        });
    }
    Some((total, extents))
}
