//! Issue #879: eliminate per-request HMAC-SHA256 `secret_tag` in `SigV4KeyCache::get_or_derive`
//! while preserving every `#858` security invariant (no plaintext secrets in cache or Debug,
//! bounded capacity, zeroize-on-drop, and full invalidation on `ReloadingIam::reload()` or
//! secret rotation for the same `access_key_id`) across all twin surfaces:
//! header SigV4, presigned URLs, `aws-chunked` (+ trailer) streaming, static root `AuthConfig`,
//! and `ReloadingIam` users.

use hyper::header::{HeaderMap, HeaderValue};
use s3_server::iam::{Iam, Principal, ReloadingIam};
use s3_server::{
    authenticate_with, compute_sigv4_signature, parse_iso8601_epoch, sha256_hex, AuthConfig,
    ChunkVerifier, SigV4KeyCache,
};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

const AMZ_DATE: &str = "20261225T120000Z";
const DATE8: &str = "20261225";
const REGION: &str = "us-east-1";
const SERVICE: &str = "s3";
const HOST: &str = "127.0.0.1:9000";
const EMPTY_SHA256: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

fn now_sec() -> u64 {
    parse_iso8601_epoch(AMZ_DATE).expect("valid fixed AMZ_DATE")
}

fn temp_dir(tag: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock")
        .as_nanos();
    let dir = std::env::temp_dir().join(format!(
        "awanfs_879_{}_{}_{}",
        tag,
        std::process::id(),
        nanos
    ));
    std::fs::create_dir_all(&dir).expect("create temp dir");
    dir
}

fn write_iam_toml(path: &std::path::Path, ak: &str, sk: &str) {
    let policy = r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:*","Resource":"*"}]}"#;
    let body = format!(
        "[[users]]\nname = \"alice\"\naccess_key = \"{}\"\nsecret_key = \"{}\"\npolicy = '{}'\n",
        ak, sk, policy
    );
    std::fs::write(path, body).expect("write iam toml");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))
            .expect("chmod 600 iam toml");
    }
}

fn header_signed_request(
    ak: &str,
    sk: &str,
    method: &str,
    path: &str,
    payload_hash: &str,
) -> HeaderMap {
    let canonical = format!(
        "{method}\n{path}\n\nhost:{HOST}\nx-amz-content-sha256:{payload_hash}\nx-amz-date:{AMZ_DATE}\n\nhost;x-amz-content-sha256;x-amz-date\n{payload_hash}"
    );
    let scope = format!("{DATE8}/{REGION}/{SERVICE}/aws4_request");
    let sts = format!(
        "AWS4-HMAC-SHA256\n{AMZ_DATE}\n{scope}\n{}",
        sha256_hex(canonical.as_bytes())
    );
    let signer_cache = SigV4KeyCache::new();
    let sig = compute_sigv4_signature(&signer_cache, sk, DATE8, REGION, SERVICE, &sts);
    let mut h = HeaderMap::new();
    h.insert("host", HeaderValue::from_static(HOST));
    h.insert(
        "x-amz-content-sha256",
        HeaderValue::from_str(payload_hash).unwrap(),
    );
    h.insert("x-amz-date", HeaderValue::from_static(AMZ_DATE));
    h.insert(
        "authorization",
        HeaderValue::from_str(&format!(
            "AWS4-HMAC-SHA256 Credential={ak}/{scope}, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature={sig}"
        ))
        .unwrap(),
    );
    h
}

fn presigned_query(ak: &str, sk: &str, method: &str, path: &str) -> (HeaderMap, String) {
    let cred_encoded = format!("{ak}%2F{DATE8}%2F{REGION}%2F{SERVICE}%2Faws4_request");
    let canonical_query = format!(
        "X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential={cred_encoded}&X-Amz-Date={AMZ_DATE}&X-Amz-Expires=300&X-Amz-SignedHeaders=host"
    );
    let canonical = format!(
        "{method}\n{path}\n{canonical_query}\nhost:{HOST}\n\nhost\nUNSIGNED-PAYLOAD"
    );
    let scope = format!("{DATE8}/{REGION}/{SERVICE}/aws4_request");
    let sts = format!(
        "AWS4-HMAC-SHA256\n{AMZ_DATE}\n{scope}\n{}",
        sha256_hex(canonical.as_bytes())
    );
    let signer_cache = SigV4KeyCache::new();
    let sig = compute_sigv4_signature(&signer_cache, sk, DATE8, REGION, SERVICE, &sts);
    let mut h = HeaderMap::new();
    h.insert("host", HeaderValue::from_static(HOST));
    (h, format!("{canonical_query}&X-Amz-Signature={sig}"))
}

fn extract_seed_signature(headers: &HeaderMap) -> String {
    headers
        .get("authorization")
        .unwrap()
        .to_str()
        .unwrap()
        .split("Signature=")
        .nth(1)
        .unwrap()
        .to_string()
}

fn sign_chunk_and_trailer(
    sk: &str,
    seed_sig: &str,
    chunks: &[&[u8]],
    trailer_kv: (&str, &str),
) -> (Vec<String>, String) {
    let signer_cache = SigV4KeyCache::new();
    let scope = format!("{DATE8}/{REGION}/{SERVICE}/aws4_request");
    let mut prev = seed_sig.to_string();
    let mut sigs = Vec::with_capacity(chunks.len() + 1);
    for chunk in chunks.iter().copied().chain(std::iter::once(&[][..])) {
        let data_sha = sha256_hex(chunk);
        let sts = format!(
            "AWS4-HMAC-SHA256-PAYLOAD\n{AMZ_DATE}\n{scope}\n{prev}\n{EMPTY_SHA256}\n{data_sha}"
        );
        let sig = compute_sigv4_signature(&signer_cache, sk, DATE8, REGION, SERVICE, &sts);
        prev = sig.clone();
        sigs.push(sig);
    }
    let canonical_trailer = format!("{}:{}\n", trailer_kv.0.to_ascii_lowercase(), trailer_kv.1.trim());
    let trailer_sts = format!(
        "AWS4-HMAC-SHA256-TRAILER\n{AMZ_DATE}\n{scope}\n{prev}\n{}",
        sha256_hex(canonical_trailer.as_bytes())
    );
    let trailer_sig =
        compute_sigv4_signature(&signer_cache, sk, DATE8, REGION, SERVICE, &trailer_sts);
    (sigs, trailer_sig)
}

#[test]
fn sigv4_cache_hit_performs_zero_secret_tag_hmacs_across_all_surfaces() {
    // 1. Direct SigV4KeyCache::get_or_derive
    let direct_cache = SigV4KeyCache::new();
    let k0 = direct_cache.get_or_derive("root-secret-direct-879", DATE8, REGION, SERVICE);
    for _ in 0..50 {
        let k = direct_cache.get_or_derive("root-secret-direct-879", DATE8, REGION, SERVICE);
        assert_eq!(k, k0);
    }
    assert_eq!(direct_cache.key_derivations(), 1);
    assert_eq!(
        direct_cache.secret_tag_hmac_count(),
        0,
        "direct get_or_derive cache hits must perform 0 secret_tag HMAC-SHA256 calls"
    );

    // 2. Static root AuthConfig: header SigV4 + presigned URL + aws-chunked streaming (+ trailer)
    let root_ak = "AKIAROOT879000000001";
    let root_sk = "root-secret-key-879-0123456789abcdef";
    let root_cfg = AuthConfig {
        credentials: Some((root_ak.to_string(), root_sk.to_string())),
        allow_anonymous: false,
    };
    let root_cache = SigV4KeyCache::new();
    let hdr_req = header_signed_request(root_ak, root_sk, "GET", "/bucket/obj", EMPTY_SHA256);
    let (pre_hdrs, pre_query) = presigned_query(root_ak, root_sk, "GET", "/bucket/obj");
    for _ in 0..25 {
        assert_eq!(
            authenticate_with(&root_cfg, None, &root_cache, "GET", "/bucket/obj", "", &hdr_req, now_sec()),
            Ok(Principal::Root)
        );
        assert_eq!(
            authenticate_with(&root_cfg, None, &root_cache, "GET", "/bucket/obj", &pre_query, &pre_hdrs, now_sec()),
            Ok(Principal::Root)
        );
    }
    assert_eq!(root_cache.key_derivations(), 1);
    assert_eq!(
        root_cache.secret_tag_hmac_count(),
        0,
        "static root AuthConfig header & presigned requests must perform 0 secret_tag HMAC-SHA256 calls"
    );

    let chunk_hdrs = header_signed_request(
        root_ak,
        root_sk,
        "PUT",
        "/bucket/stream",
        "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER",
    );
    let seed = extract_seed_signature(&chunk_hdrs);
    let chunks: [&[u8]; 3] = [b"chunk-one", b"chunk-two", b"chunk-three"];
    let (chunk_sigs, trailer_sig) =
        sign_chunk_and_trailer(root_sk, &seed, &chunks, ("x-amz-checksum-crc32", "AAAAAA=="));
    let mut verifier = ChunkVerifier::for_request(&root_cfg, &chunk_hdrs).expect("root chunk verifier");
    #[cfg(debug_assertions)]
    let inline_before_chunks = root_cache.inline_tag_count();
    for (i, chunk) in chunks.iter().enumerate() {
        assert!(verifier.check(&root_cache, chunk, Some(&chunk_sigs[i])));
    }
    assert!(verifier.check(&root_cache, b"", Some(&chunk_sigs[chunks.len()])));
    assert_eq!(
        verifier.check_trailer(
            &root_cache,
            &[
                ("x-amz-checksum-crc32".to_string(), "AAAAAA==".to_string()),
                ("x-amz-trailer-signature".to_string(), trailer_sig),
            ],
        ),
        Ok(())
    );
    assert_eq!(root_cache.key_derivations(), 1);
    assert_eq!(
        root_cache.secret_tag_hmac_count(),
        0,
        "aws-chunked root stream + trailer must perform 0 secret_tag HMAC-SHA256 calls"
    );
    #[cfg(debug_assertions)]
    assert_eq!(
        root_cache.inline_tag_count(),
        inline_before_chunks,
        "ChunkVerifier per-chunk and trailer checks must reuse precomputed secret_tag with 0 inline tag ops"
    );

    // 3. ReloadingIam user: header SigV4 + presigned URL + aws-chunked streaming (+ trailer)
    let dir = temp_dir("iam_zero_hmac");
    let cfg_path = dir.join("users.toml");
    let iam_ak = "AKIAALICE87900000001";
    let iam_sk = "alice-secret-key-879-0123456789abcdef";
    write_iam_toml(&cfg_path, iam_ak, iam_sk);
    let reloading = ReloadingIam::open(&cfg_path).expect("open iam");
    let iam = reloading.current();
    let empty_root = AuthConfig {
        credentials: None,
        allow_anonymous: false,
    };
    let iam_cache = SigV4KeyCache::new();
    let iam_hdr_req = header_signed_request(iam_ak, iam_sk, "GET", "/bucket/obj", EMPTY_SHA256);
    let (iam_pre_hdrs, iam_pre_query) = presigned_query(iam_ak, iam_sk, "GET", "/bucket/obj");
    for _ in 0..25 {
        let p1 = authenticate_with(
            &empty_root,
            Some(iam.as_ref()),
            &iam_cache,
            "GET",
            "/bucket/obj",
            "",
            &iam_hdr_req,
            now_sec(),
        );
        assert!(matches!(p1, Ok(Principal::User { ref name, .. }) if name == "alice"));
        let p2 = authenticate_with(
            &empty_root,
            Some(iam.as_ref()),
            &iam_cache,
            "GET",
            "/bucket/obj",
            &iam_pre_query,
            &iam_pre_hdrs,
            now_sec(),
        );
        assert!(matches!(p2, Ok(Principal::User { ref name, .. }) if name == "alice"));
    }

    let iam_chunk_hdrs = header_signed_request(
        iam_ak,
        iam_sk,
        "PUT",
        "/bucket/stream",
        "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER",
    );
    let iam_seed = extract_seed_signature(&iam_chunk_hdrs);
    let (iam_chunk_sigs, iam_trailer_sig) = sign_chunk_and_trailer(
        iam_sk,
        &iam_seed,
        &chunks,
        ("x-amz-checksum-crc32", "AAAAAA=="),
    );
    let mut iam_verifier =
        ChunkVerifier::for_request_with(&empty_root, Some(iam.as_ref()), &iam_chunk_hdrs)
            .expect("iam chunk verifier");
    for (i, chunk) in chunks.iter().enumerate() {
        assert!(iam_verifier.check(&iam_cache, chunk, Some(&iam_chunk_sigs[i])));
    }
    assert!(iam_verifier.check(&iam_cache, b"", Some(&iam_chunk_sigs[chunks.len()])));
    assert_eq!(
        iam_verifier.check_trailer(
            &iam_cache,
            &[
                ("x-amz-checksum-crc32".to_string(), "AAAAAA==".to_string()),
                ("x-amz-trailer-signature".to_string(), iam_trailer_sig),
            ],
        ),
        Ok(())
    );
    assert_eq!(iam_cache.key_derivations(), 1);
    assert_eq!(
        iam_cache.secret_tag_hmac_count(),
        0,
        "IAM user header, presigned, and aws-chunked requests must perform 0 secret_tag HMAC-SHA256 calls"
    );
    #[cfg(debug_assertions)]
    assert_eq!(
        iam_cache.inline_tag_count(),
        0,
        "IAM user requests must use User::secret_tag precomputed at load with 0 inline tag ops"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn reloading_iam_secret_rotation_for_same_access_key_invalidates_cached_signing_key() {
    let dir = temp_dir("iam_rotate_same_ak");
    let cfg_path = dir.join("users.toml");
    let ak = "AKIAROTATE8790000001";
    let sk_v1 = "secret-version-1-879-0000000000000001";
    let sk_v2 = "secret-version-2-879-0000000000000002";
    write_iam_toml(&cfg_path, ak, sk_v1);

    let reloading = ReloadingIam::open(&cfg_path).expect("open iam");
    let cache = Arc::new(SigV4KeyCache::new());
    let hook_cache = Arc::clone(&cache);
    reloading.on_reload(move || hook_cache.clear());

    let empty_root = AuthConfig {
        credentials: None,
        allow_anonymous: false,
    };

    let hdr_v1 = header_signed_request(ak, sk_v1, "GET", "/bucket/doc", EMPTY_SHA256);
    let (pre_hdr_v1, pre_q_v1) = presigned_query(ak, sk_v1, "GET", "/bucket/doc");

    let iam1 = reloading.current();
    let user_dbg = format!("{:?} {:#?}", iam1.user(ak).expect("alice user"), iam1.user(ak).expect("alice user"));
    assert!(!user_dbg.contains(sk_v1), "User Debug leaked secret: {user_dbg}");
    assert!(!user_dbg.contains("secret_tag"), "User Debug leaked secret_tag field: {user_dbg}");
    cache.sync_iam_generation(reloading.generation());
    assert!(matches!(
        authenticate_with(&empty_root, Some(iam1.as_ref()), &cache, "GET", "/bucket/doc", "", &hdr_v1, now_sec()),
        Ok(Principal::User { ref name, .. }) if name == "alice"
    ));
    assert!(matches!(
        authenticate_with(&empty_root, Some(iam1.as_ref()), &cache, "GET", "/bucket/doc", &pre_q_v1, &pre_hdr_v1, now_sec()),
        Ok(Principal::User { ref name, .. }) if name == "alice"
    ));
    assert_eq!(cache.len(), 1);
    assert_eq!(cache.key_derivations(), 1);

    // Rotate Alice's secret while keeping the EXACT SAME access_key_id.
    write_iam_toml(&cfg_path, ak, sk_v2);
    reloading.reload().expect("reload rotated secret");
    assert_eq!(
        cache.len(),
        0,
        "ReloadingIam::reload() must immediately clear and zeroize SigV4KeyCache"
    );

    let iam2 = reloading.current();
    cache.sync_iam_generation(reloading.generation());

    // Old requests signed with sk_v1 MUST now fail with SignatureDoesNotMatch.
    assert_eq!(
        authenticate_with(&empty_root, Some(iam2.as_ref()), &cache, "GET", "/bucket/doc", "", &hdr_v1, now_sec()),
        Err("SignatureDoesNotMatch")
    );
    assert_eq!(
        authenticate_with(&empty_root, Some(iam2.as_ref()), &cache, "GET", "/bucket/doc", &pre_q_v1, &pre_hdr_v1, now_sec()),
        Err("SignatureDoesNotMatch")
    );

    // New requests signed with sk_v2 MUST succeed.
    let hdr_v2 = header_signed_request(ak, sk_v2, "GET", "/bucket/doc", EMPTY_SHA256);
    let (pre_hdr_v2, pre_q_v2) = presigned_query(ak, sk_v2, "GET", "/bucket/doc");
    assert!(matches!(
        authenticate_with(&empty_root, Some(iam2.as_ref()), &cache, "GET", "/bucket/doc", "", &hdr_v2, now_sec()),
        Ok(Principal::User { ref name, .. }) if name == "alice"
    ));
    assert!(matches!(
        authenticate_with(&empty_root, Some(iam2.as_ref()), &cache, "GET", "/bucket/doc", &pre_q_v2, &pre_hdr_v2, now_sec()),
        Ok(Principal::User { ref name, .. }) if name == "alice"
    ));
    assert_eq!(cache.secret_tag_hmac_count(), 0);

    // Even WITHOUT on_reload/cache.clear(), two Iam snapshots with the same access_key_id
    // and different secrets sharing one SigV4KeyCache must NEVER hit each other's cached key.
    let policy = r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:*","Resource":"*"}]}"#;
    let direct_iam_v1 = Iam::parse(&format!(
        "[[users]]\nname = \"alice\"\naccess_key = \"{}\"\nsecret_key = \"{}\"\npolicy = '{}'\n",
        ak, sk_v1, policy
    ))
    .unwrap();
    let direct_iam_v2 = Iam::parse(&format!(
        "[[users]]\nname = \"alice\"\naccess_key = \"{}\"\nsecret_key = \"{}\"\npolicy = '{}'\n",
        ak, sk_v2, policy
    ))
    .unwrap();
    let shared_cache = SigV4KeyCache::new();
    assert!(matches!(
        authenticate_with(&empty_root, Some(&direct_iam_v1), &shared_cache, "GET", "/bucket/doc", "", &hdr_v1, now_sec()),
        Ok(Principal::User { ref name, .. }) if name == "alice"
    ));
    // Now pass direct_iam_v2 on the SAME warm cache without calling clear():
    assert_eq!(
        authenticate_with(&empty_root, Some(&direct_iam_v2), &shared_cache, "GET", "/bucket/doc", "", &hdr_v1, now_sec()),
        Err("SignatureDoesNotMatch")
    );
    assert!(matches!(
        authenticate_with(&empty_root, Some(&direct_iam_v2), &shared_cache, "GET", "/bucket/doc", "", &hdr_v2, now_sec()),
        Ok(Principal::User { ref name, .. }) if name == "alice"
    ));
    assert_eq!(shared_cache.len(), 2);
    assert_eq!(shared_cache.secret_tag_hmac_count(), 0);

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn static_root_secret_change_for_same_access_key_never_hits_stale_cache_entry() {
    let ak = "AKIAROOTSWAP87900001";
    let sk_v1 = "root-secret-v1-879-0000000000000001";
    let sk_v2 = "root-secret-v2-879-0000000000000002";
    let cfg_v1 = AuthConfig {
        credentials: Some((ak.to_string(), sk_v1.to_string())),
        allow_anonymous: false,
    };
    let cfg_v2 = AuthConfig {
        credentials: Some((ak.to_string(), sk_v2.to_string())),
        allow_anonymous: false,
    };
    let cache = SigV4KeyCache::new();

    let hdr_v1 = header_signed_request(ak, sk_v1, "GET", "/bucket/obj", EMPTY_SHA256);
    let hdr_v2 = header_signed_request(ak, sk_v2, "GET", "/bucket/obj", EMPTY_SHA256);
    let (pre_hdr_v1, pre_q_v1) = presigned_query(ak, sk_v1, "GET", "/bucket/obj");
    let (pre_hdr_v2, pre_q_v2) = presigned_query(ak, sk_v2, "GET", "/bucket/obj");

    assert_eq!(
        authenticate_with(&cfg_v1, None, &cache, "GET", "/bucket/obj", "", &hdr_v1, now_sec()),
        Ok(Principal::Root)
    );
    assert_eq!(
        authenticate_with(&cfg_v1, None, &cache, "GET", "/bucket/obj", &pre_q_v1, &pre_hdr_v1, now_sec()),
        Ok(Principal::Root)
    );

    // Switch to cfg_v2 (same access_key_id, rotated secret, NO cache.clear()):
    assert_eq!(
        authenticate_with(&cfg_v2, None, &cache, "GET", "/bucket/obj", "", &hdr_v1, now_sec()),
        Err("SignatureDoesNotMatch")
    );
    assert_eq!(
        authenticate_with(&cfg_v2, None, &cache, "GET", "/bucket/obj", &pre_q_v1, &pre_hdr_v1, now_sec()),
        Err("SignatureDoesNotMatch")
    );
    assert_eq!(
        authenticate_with(&cfg_v2, None, &cache, "GET", "/bucket/obj", "", &hdr_v2, now_sec()),
        Ok(Principal::Root)
    );
    assert_eq!(
        authenticate_with(&cfg_v2, None, &cache, "GET", "/bucket/obj", &pre_q_v2, &pre_hdr_v2, now_sec()),
        Ok(Principal::Root)
    );
    assert_eq!(cache.len(), 2);
    assert_eq!(cache.secret_tag_hmac_count(), 0);
}

#[test]
fn sigv4_cache_concurrent_auth_and_clear_is_race_free_and_bounded() {
    let cache = Arc::new(SigV4KeyCache::with_max_entries(8));
    let ak = "AKIACONC879000000001";
    let sk = "concurrent-secret-879-00000000000001";
    let cfg = Arc::new(AuthConfig {
        credentials: Some((ak.to_string(), sk.to_string())),
        allow_anonymous: false,
    });
    let hdr = Arc::new(header_signed_request(ak, sk, "GET", "/bucket/obj", EMPTY_SHA256));

    let mut handles = Vec::new();
    for t in 0..4 {
        let c = Arc::clone(&cache);
        let cfg = Arc::clone(&cfg);
        let h = Arc::clone(&hdr);
        handles.push(std::thread::spawn(move || {
            for i in 0..200 {
                assert_eq!(
                    authenticate_with(&cfg, None, &c, "GET", "/bucket/obj", "", &h, now_sec()),
                    Ok(Principal::Root)
                );
                let other = format!("distinct-secret-{t}-{i:04}");
                let _ = c.get_or_derive(&other, DATE8, REGION, SERVICE);
                assert!(c.len() <= c.max_entries());
            }
        }));
    }
    let clear_cache = Arc::clone(&cache);
    handles.push(std::thread::spawn(move || {
        for _ in 0..50 {
            clear_cache.clear();
            std::thread::yield_now();
        }
    }));

    for h in handles {
        h.join().expect("worker thread panicked");
    }
    assert!(cache.len() <= cache.max_entries());
    assert_eq!(cache.secret_tag_hmac_count(), 0);
}
