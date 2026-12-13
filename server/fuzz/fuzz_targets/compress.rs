#![no_main]
//! `compress::decode` and `decode_range` on any stored payload (#501, #804): they return an error
//! or bytes, never panic, and a range equals that slice of the whole object. `encode` then
//! `decode` gives the input back.
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    awanfs_fuzz::fuzz_compress(data);
});
