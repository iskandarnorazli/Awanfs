//! THROWAWAY PROTOTYPE for #322, step 2: P independent stores in one process. Never merged.
//!
//! Each partition is a whole `S3ServiceState` (its own volumes, journal, group commit, index,
//! versions and key locks) on its own data directory; every tokio thread serves every
//! partition. An object request goes to the partition `hash(bucket, key) % P`; a request
//! without a key (create bucket, the service) goes to the partition named by the
//! `x-proto-partition` header, else partition 0, so a client creates a bucket once per
//! partition. Listing, bucket-wide operations and metrics see one partition only: the
//! prototype measures PUT and GET throughput, nothing else.

use crate::s3_api::{parse_s3_target, ParsedTarget, S3ServiceState};
use std::hash::{Hash, Hasher};
use std::sync::{Arc, OnceLock};

static PARTITIONS: OnceLock<Vec<Arc<S3ServiceState>>> = OnceLock::new();

/// Installs the partitions; partition 0 is the state the reactor was started with.
pub fn install(partitions: Vec<Arc<S3ServiceState>>) {
    let _ = PARTITIONS.set(partitions);
}

pub fn count() -> usize {
    PARTITIONS.get().map(|p| p.len()).unwrap_or(1)
}

fn index_for<B>(req: &hyper::Request<B>, n: usize) -> usize {
    let host = req.headers().get(hyper::header::HOST).and_then(|v| v.to_str().ok());
    match parse_s3_target(req.uri().path(), host) {
        ParsedTarget::Object { bucket, key } => {
            let mut h = std::collections::hash_map::DefaultHasher::new();
            (bucket.as_str(), key.as_str()).hash(&mut h);
            (h.finish() % n as u64) as usize
        }
        _ => req
            .headers()
            .get("x-proto-partition")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.parse::<usize>().ok())
            .filter(|i| *i < n)
            .unwrap_or(0),
    }
}

/// The state that serves `req`: `default` when no partitions are installed.
pub fn pick<B>(default: &Arc<S3ServiceState>, req: &hyper::Request<B>) -> Arc<S3ServiceState> {
    match PARTITIONS.get() {
        Some(p) if p.len() > 1 => Arc::clone(&p[index_for(req, p.len())]),
        _ => Arc::clone(default),
    }
}
