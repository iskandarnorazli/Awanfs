//! #501: secrets stay out of `Debug`, upload ids cannot leave the staging directory, and a
//! compressed payload whose header claims gigabytes does not reserve them.

use s3_server::iam::Iam;
use s3_server::{compress, upload_id_is_path_safe, AuthConfig, MultipartManager, SigV4KeyCache};
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::time::{SystemTime, UNIX_EPOCH};

struct LargestAllocation;

thread_local! {
    static WATCHING: Cell<bool> = const { Cell::new(false) };
    static LARGEST: Cell<usize> = const { Cell::new(0) };
    /// #642: while set, every freed block is scanned for these bytes before it goes back to
    /// the system allocator; `SECRET_FREED` counts the blocks that still held them.
    static SECRET_SCAN: Cell<Option<&'static [u8]>> = const { Cell::new(None) };
    static SECRET_FREED: Cell<usize> = const { Cell::new(0) };
}

/// Refuses (null) any allocation above this while watching, so a regression fails the test
/// instead of asking the machine for gigabytes.
const REFUSE_ABOVE: usize = 256 << 20;

unsafe impl GlobalAlloc for LargestAllocation {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        if WATCHING.with(|w| w.get()) {
            LARGEST.with(|l| l.set(l.get().max(layout.size())));
            if layout.size() > REFUSE_ABOVE {
                return std::ptr::null_mut();
            }
        }
        System.alloc(layout)
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        if let Ok(Some(secret)) = SECRET_SCAN.try_with(|s| s.get()) {
            // SAFETY: the block is still allocated and `layout.size()` bytes long; it is read
            // before it is handed back.
            let block = unsafe { std::slice::from_raw_parts(ptr, layout.size()) };
            if block.windows(secret.len()).any(|w| w == secret) {
                let _ = SECRET_FREED.try_with(|c| c.set(c.get() + 1));
            }
        }
        System.dealloc(ptr, layout)
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        if WATCHING.with(|w| w.get()) {
            LARGEST.with(|l| l.set(l.get().max(new_size)));
            if new_size > REFUSE_ABOVE {
                return std::ptr::null_mut();
            }
        }
        System.realloc(ptr, layout, new_size)
    }
}

#[global_allocator]
static GLOBAL: LargestAllocation = LargestAllocation;

fn largest_allocation<R>(f: impl FnOnce() -> R) -> (usize, R) {
    LARGEST.with(|l| l.set(0));
    WATCHING.with(|w| w.set(true));
    let r = f();
    WATCHING.with(|w| w.set(false));
    (LARGEST.with(|l| l.get()), r)
}

/// How many heap blocks freed while `f` runs still held `secret`.
fn freed_blocks_holding<R>(secret: &'static [u8], f: impl FnOnce() -> R) -> usize {
    SECRET_FREED.with(|c| c.set(0));
    SECRET_SCAN.with(|s| s.set(Some(secret)));
    let r = f();
    SECRET_SCAN.with(|s| s.set(None));
    drop(r);
    SECRET_FREED.with(|c| c.get())
}

/// #642: an IAM user's secret key is wiped when the user (and so the IAM table) is dropped,
/// as `AuthConfig`'s is (#501).
#[test]
fn iam_user_secret_is_wiped_on_drop() {
    const SECRET: &[u8] = b"iam-user-secret-642-WIPE-ME-000000";
    let text = format!(
        "[[users]]\nname = \"alice\"\naccess_key = \"AKALICE642\"\nsecret_key = \"{}\"\n\
         policy = '{{\"Statement\": {{\"Effect\": \"Allow\", \"Action\": \"s3:*\", \"Resource\": \"*\"}}}}'\n",
        std::str::from_utf8(SECRET).unwrap()
    );
    let iam = Iam::parse(&text).unwrap();
    assert_eq!(iam.users().next().unwrap().secret.as_bytes(), SECRET);
    let freed = freed_blocks_holding(SECRET, move || drop(iam));
    drop(text);
    assert_eq!(freed, 0, "a freed block still held the IAM user's secret");
}

/// #642: the SigV4 signing-key cache wipes the secret it keys on when the cache is dropped, and
/// the heap copy made for a secret too long for the stack buffer is wiped before it is freed.
#[test]
fn sigv4_key_cache_secret_is_wiped_on_drop() {
    const SHORT: &[u8] = b"sigv4-cache-secret-642-WIPE-ME-0000";
    let freed = freed_blocks_holding(SHORT, || {
        let cache = SigV4KeyCache::new();
        cache.get_or_derive(std::str::from_utf8(SHORT).unwrap(), "20261205", "us-east-1", "s3");
        drop(cache);
    });
    assert_eq!(freed, 0, "a freed block still held the cached secret");

    // 200 bytes: longer than the 124 the stack buffer takes, so the "AWS4"-prefixed key is built
    // on the heap.
    const LONG: &[u8] = b"sigv4-long-secret-642-WIPE-ME-0000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000";
    assert!(LONG.len() > 124);
    let freed = freed_blocks_holding(LONG, || {
        let cache = SigV4KeyCache::new();
        cache.get_or_derive(std::str::from_utf8(LONG).unwrap(), "20261205", "us-east-1", "s3");
        drop(cache);
    });
    assert_eq!(freed, 0, "a freed block still held the long secret");
}

#[test]
fn auth_config_debug_shows_the_access_key_but_never_the_secret() {
    let cfg = AuthConfig { credentials: Some(("AKIDVISIBLE".into(), "s3cr3t-NEVER-PRINT".into())), allow_anonymous: false };
    let text = format!("{:?} {:#?}", cfg, cfg);
    assert!(text.contains("AKIDVISIBLE"), "{}", text);
    assert!(!text.contains("s3cr3t-NEVER-PRINT"), "{}", text);
    assert!(text.contains("<redacted>"), "{}", text);
    let open = format!("{:?}", AuthConfig::open());
    assert!(!open.contains("<redacted>"), "no key, nothing to redact: {}", open);
}

#[test]
fn iam_user_debug_never_shows_the_secret() {
    let iam = Iam::parse(
        "[[users]]\nname = \"alice\"\naccess_key = \"AKALICE\"\nsecret_key = \"alice-s3cr3t-NEVER-PRINT\"\n\
         policy = '{\"Statement\": {\"Effect\": \"Allow\", \"Action\": \"s3:*\", \"Resource\": \"*\"}}'\n",
    )
    .unwrap();
    let user = iam.users().next().unwrap();
    let text = format!("{:?} {:#?}", user, user);
    assert!(text.contains("alice"), "{}", text);
    assert!(!text.contains("alice-s3cr3t-NEVER-PRINT"), "{}", text);
}

#[test]
fn upload_ids_that_leave_the_staging_directory_are_refused() {
    for good in ["upload-000000000000002a", "upload-ffffffffffffffff", "a"] {
        assert!(upload_id_is_path_safe(good), "{:?}", good);
    }
    for bad in ["", ".", "..", "../x", "x/../y", "a/b", "a\\b", "..\\x", "C:x", "/etc", "a\0b"] {
        assert!(!upload_id_is_path_safe(bad), "{:?}", bad);
    }

    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    let root = std::env::temp_dir().join(format!("awanfs_501_{}_{}", std::process::id(), nanos));
    let staging = root.join("staging");
    std::fs::create_dir_all(&staging).unwrap();
    let mp = MultipartManager::with_staging_dir(staging.clone());

    let err = mp.begin_part("../escaped", 1).err().expect("a path-traversal upload id must be refused");
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
    assert!(!root.join("escaped").exists(), "nothing may be created outside the staging directory");
    assert_eq!(
        mp.write_staged_part("..", 1, b"x").expect_err("traversal upload id must fail").kind(),
        std::io::ErrorKind::InvalidInput
    );
    assert_eq!(mp.validate_upload_target("../escaped", "b", "k"), Err("NoSuchUpload"));
    let _ = std::fs::remove_dir_all(&root);
}

/// An `AWZ1` payload of about 5 KiB whose header claims 1,000 blocks of 16 MiB (15.6 GiB), with
/// one garbage byte per block: the layout checks pass and the first block fails to decode.
fn payload_claiming_gigabytes() -> (Vec<u8>, u64) {
    const BLOCKS: u32 = 1000;
    const BLOCK: u32 = 16 << 20;
    let logical = BLOCKS as u64 * BLOCK as u64;
    let mut p = Vec::new();
    p.extend_from_slice(b"AWZ1");
    p.extend_from_slice(&BLOCK.to_le_bytes());
    p.extend_from_slice(&logical.to_le_bytes());
    p.extend_from_slice(&BLOCKS.to_le_bytes());
    for _ in 0..BLOCKS {
        p.extend_from_slice(&1u32.to_le_bytes());
    }
    p.extend(std::iter::repeat_n(0xA5u8, BLOCKS as usize));
    (p, logical)
}

#[test]
fn a_header_claiming_gigabytes_does_not_reserve_them() {
    let (payload, logical) = payload_claiming_gigabytes();
    assert_eq!(compress::logical_size(&payload), Some(logical));
    let (largest, res) = largest_allocation(|| compress::decode_range(&payload, 0, logical));
    let err_range = res.expect_err("garbage blocks must not decode");
    assert!(!format!("{:?}", err_range).is_empty());
    assert!(
        largest <= 64 << 20,
        "decode_range reserved {} bytes for a {}-byte payload",
        largest,
        payload.len()
    );
    let (largest, res) = largest_allocation(|| compress::decode(&payload));
    let err_full = res.expect_err("garbage blocks must not decode");
    assert!(!format!("{:?}", err_full).is_empty());
    assert!(largest <= 64 << 20, "decode reserved {} bytes", largest);
}

#[test]
fn a_real_payload_still_round_trips_by_range() {
    let data: Vec<u8> = (0..300_000u32).map(|i| b"the quick brown fox "[(i % 20) as usize]).collect();
    let enc = compress::encode(&data).expect("text compresses");
    assert_eq!(compress::decode(&enc).unwrap(), data);
    let (part, blocks) = compress::decode_range(&enc, 70_000, 140_000).unwrap();
    assert_eq!(part, &data[70_000..140_000]);
    assert_eq!(blocks, 2);
}
