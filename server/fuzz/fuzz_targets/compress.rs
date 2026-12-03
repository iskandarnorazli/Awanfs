#![no_main]
//! `compress::decode` and `decode_range` on any stored payload (#501): they return an error or
//! bytes, never panic, and a range equals that slice of the whole object. `encode` then
//! `decode` gives the input back. The first 16 bytes choose the range.
use libfuzzer_sys::fuzz_target;
use s3_server::compress;

fuzz_target!(|data: &[u8]| {
    if data.len() < 16 {
        return;
    }
    let (head, payload) = data.split_at(16);
    let start = u64::from_le_bytes(head[0..8].try_into().unwrap()) % (1 << 20);
    let end = u64::from_le_bytes(head[8..16].try_into().unwrap()) % (1 << 20);

    let range = compress::decode_range(payload, start, end);
    if let Ok(whole) = compress::decode(payload) {
        let (part, _) = range.expect("a payload that decodes whole decodes by range");
        let lo = (start as usize).min(whole.len());
        let hi = (end as usize).min(whole.len()).max(lo);
        assert_eq!(part, whole[lo..hi], "range {}..{} differs from the whole object", start, end);
    }

    if let Some(enc) = compress::encode(payload) {
        assert_eq!(compress::decode(&enc).expect("encode output decodes"), payload);
    }
});
