#![no_main]
//! Differential fuzz target pinning multi-buffer SIMD MD5 (`server/src/simd_md5.rs`)
//! against `md-5` (`StreamingDigest::new_md5_only`) across arbitrary lengths, lane counts,
//! and mixed-length batches (#490).
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    awanfs_fuzz::fuzz_simd_md5(data);
});
