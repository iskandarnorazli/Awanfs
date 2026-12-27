//! awan-storage/server/src/lib.rs
//! High-Performance S3 Storage Server — Columnar SoA Index & Needle Storage Substrate

pub mod acl;
pub mod aws_chunked;
pub mod body_timeout;
pub mod bucket_config;
pub mod bucket_logging;
pub mod cache;
pub mod clock;
pub mod checksum;
#[cfg(feature = "cluster")]
pub mod cluster;
pub mod coalesce;
pub mod build_info;
pub mod compaction;
pub mod compress;
pub mod cors;
pub mod versions;
pub mod digest;
pub mod direct_io;
pub mod erasure;
pub mod error;
pub mod events;
pub mod form_upload;
pub mod hostcheck;
pub mod post_object;
pub mod fsm;
pub mod lifecycle;
pub mod lifecycle_config;
pub mod manifest;
pub mod memory;
pub mod meta_compaction;
pub mod meta_index;
pub mod metrics;
pub mod multipart;
pub mod ops;
pub mod policy;
pub mod pool;
pub mod precondition;
pub mod profile;
pub mod names;
#[cfg(feature = "worm-notary")]
pub mod notary;
pub mod object_lock;
pub mod reactor;
pub mod iam;
pub mod kms;
pub mod request_log;
pub mod request_xml;
pub mod sandbox;
pub mod tls;
#[cfg(feature = "pq-tls")]
pub mod tls_pq;
pub mod throttle;
pub mod trace;
pub mod update;
pub mod s3_api;
pub mod scheduler;
pub mod scrub;
pub mod security_audit;
pub mod segment;
pub mod segment_set;
pub mod sigv4;
pub mod simd_md5;
pub mod sink;
pub mod spill;
pub mod auth;
pub mod authz;
#[cfg(any(test, feature = "sim"))]
pub mod sim;
#[cfg(any(test, feature = "sim"))]
pub mod sim_gen;
#[cfg(any(test, feature = "sim"))]
pub mod sim_harness;
#[cfg(any(test, feature = "sim"))]
pub mod sim_joint;
#[cfg(any(test, feature = "sim"))]
pub mod sim_model;
pub mod startup;
pub mod sse;
pub mod vfile;
pub mod volume;
#[cfg(windows)]
pub mod win_reg_acl;
pub mod stream_read;
pub mod tagging;
pub mod attrs;
pub mod website;
pub mod work;
pub mod workers;
pub mod xml;

pub use aws_chunked::*;
pub use body_timeout::*;
pub use cache::*;
#[cfg(feature = "cluster")]
pub use cluster::*;
pub use coalesce::*;
pub use compaction::*;
pub use digest::*;
pub use direct_io::*;
pub use erasure::*;
pub use error::*;
pub use lifecycle::*;
pub use memory::{current_boot_heap_part, BootHeapGuard, BootHeapPart, BOOT_HEAP_PARTS};
pub use meta_index::*;
pub use multipart::*;
pub use pool::*;
pub use reactor::*;
pub use s3_api::*;
pub use sigv4::*;
pub use spill::*;
pub use auth::*;
pub use volume::*;
pub use work::*;
pub use xml::*;
