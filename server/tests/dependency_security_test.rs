//! Regression checks ensuring `server/Cargo.lock` resolves known RustSec advisories.

const CARGO_LOCK: &str = include_str!("../Cargo.lock");

fn parse_semver_triple(version: &str) -> (u64, u64, u64) {
    let core = version.split(['-', '+']).next().unwrap_or(version);
    let mut parts = core.split('.');
    let major = parts.next().and_then(|p| p.parse().ok()).unwrap_or(0);
    let minor = parts.next().and_then(|p| p.parse().ok()).unwrap_or(0);
    let patch = parts.next().and_then(|p| p.parse().ok()).unwrap_or(0);
    (major, minor, patch)
}

fn lockfile_versions(crate_name: &str) -> Vec<String> {
    let mut versions = Vec::new();
    let mut cur_name: Option<&str> = None;
    let mut cur_version: Option<&str> = None;
    for line in CARGO_LOCK.lines() {
        let trimmed = line.trim();
        if trimmed == "[[package]]" {
            if cur_name == Some(crate_name) {
                if let Some(v) = cur_version {
                    versions.push(v.to_string());
                }
            }
            cur_name = None;
            cur_version = None;
        } else if let Some(rest) = trimmed.strip_prefix("name = \"") {
            cur_name = rest.strip_suffix('"');
        } else if let Some(rest) = trimmed.strip_prefix("version = \"") {
            cur_version = rest.strip_suffix('"');
        }
    }
    if cur_name == Some(crate_name) {
        if let Some(v) = cur_version {
            versions.push(v.to_string());
        }
    }
    versions
}

fn assert_crate_at_least(crate_name: &str, min_version: (u64, u64, u64), advisory: &str) {
    let versions = lockfile_versions(crate_name);
    assert!(
        !versions.is_empty(),
        "expected at least one `{crate_name}` entry in server/Cargo.lock ({advisory})"
    );
    for ver in versions {
        let parsed = parse_semver_triple(&ver);
        assert!(
            parsed >= min_version,
            "{advisory}: `{crate_name}` {ver} is older than required {}.{}.{}",
            min_version.0,
            min_version.1,
            min_version.2
        );
    }
}

#[test]
fn cargo_lock_url_patched_for_rustsec_2026_0592() {
    assert_crate_at_least("url", (2, 5, 9), "RUSTSEC-2026-0592");
}

#[test]
fn cargo_lock_lru_patched_for_rustsec_2026_0002_and_0253() {
    let versions = lockfile_versions("lru");
    assert!(
        versions.iter().any(|v| parse_semver_triple(v) >= (0, 18, 2)),
        "RUSTSEC-2026-0002 / RUSTSEC-2026-0253: expected direct `lru` >= 0.18.2 in server/Cargo.lock, found {versions:?}"
    );
    for ver in &versions {
        let parsed = parse_semver_triple(ver);
        if parsed >= (0, 8, 0) {
            assert!(
                parsed >= (0, 18, 2),
                "RUSTSEC-2026-0002 / RUSTSEC-2026-0253: `lru` {ver} is older than required 0.18.2"
            );
        }
    }
}

#[test]
fn lru_pop_and_payload_cache_eviction_are_panic_safe() {
    use bytes::Bytes;
    use lru::LruCache;
    use std::num::NonZeroUsize;
    use std::panic::{catch_unwind, AssertUnwindSafe};

    use std::hash::{Hash, Hasher};

    struct PanicDropKey(u64, bool);
    impl PartialEq for PanicDropKey {
        fn eq(&self, other: &Self) -> bool {
            self.0 == other.0
        }
    }
    impl Eq for PanicDropKey {}
    impl Hash for PanicDropKey {
        fn hash<H: Hasher>(&self, state: &mut H) {
            self.0.hash(state);
        }
    }
    impl Drop for PanicDropKey {
        fn drop(&mut self) {
            if self.1 {
                panic!("simulated key drop panic during LruCache::pop");
            }
        }
    }

    let mut map = LruCache::new(NonZeroUsize::new(4).unwrap());
    map.put(PanicDropKey(1, false), 10);
    map.put(PanicDropKey(2, true), 20);
    let probe = PanicDropKey(2, false);
    let res = catch_unwind(AssertUnwindSafe(|| {
        let _ = map.pop(&probe);
    }));
    let panic_payload = res.expect_err("dropping PanicDropKey(2, true) must panic");
    let panic_msg = panic_payload
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| panic_payload.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("");
    assert!(!panic_msg.is_empty(), "expected panic message from PanicDropKey");
    assert_eq!(map.get(&PanicDropKey(1, false)), Some(&10));
    assert_eq!(map.len(), 1);
    map.clear();

    // Exercise PayloadCache insert, LRU eviction, entry-cap eviction, and remove.
    let cache = s3_server::cache::PayloadCache::with_entry_cap(16, 2);
    cache.insert(1, 10, Bytes::from_static(b"aaaaaaaa"));
    cache.insert(1, 20, Bytes::from_static(b"bbbbbbbb"));
    assert_eq!(cache.len(), 2);
    assert_eq!(cache.current_bytes(), 16);
    cache.insert(1, 30, Bytes::from_static(b"cccccccc"));
    assert_eq!(cache.len(), 2);
    assert_eq!(cache.current_bytes(), 16);
    assert!(cache.get(1, 10).is_none());
    assert_eq!(cache.get(1, 20).as_deref(), Some(&b"bbbbbbbb"[..]));
    cache.remove(1, 20);
    assert_eq!(cache.current_bytes(), 8);
}

#[test]
fn cargo_lock_quick_xml_patched_for_rustsec_2026_0194_and_0195() {
    assert_crate_at_least("quick-xml", (0, 41, 0), "RUSTSEC-2026-0194 / RUSTSEC-2026-0195");
}

#[test]
fn xml_entities_and_general_refs_round_trip_across_all_parsers() {
    // 1. request_xml::parse_delete_objects (entities, char refs, spaces around refs, bad entity rejected)
    let del_xml = "<Delete><Object><Key>foo &amp; &lt;tag&gt; &quot;q&quot; &apos;s&apos; &#10; &#x26; bar</Key></Object></Delete>";
    let del = s3_server::request_xml::parse_delete_objects(del_xml).expect("valid XML entities");
    assert_eq!(del.objects[0].key, "foo & <tag> \"q\" 's' \n & bar");
    let del_err = s3_server::request_xml::parse_delete_objects("<Delete><Object><Key>a &bogus; b</Key></Object></Delete>")
        .expect_err("unknown XML entity must be rejected");
    assert_eq!(del_err.code, "MalformedXML", "unexpected refusal: {:?}", del_err);

    // 2. acl::parse_acl_xml_structural (entities + spaces + invalid entity rejected)
    let acl_xml = r#"<AccessControlPolicy><Owner><ID>owner-1</ID><DisplayName>Alice &amp; Bob &#x21;</DisplayName></Owner><AccessControlList><Grant><Grantee xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xsi:type="CanonicalUser"><ID>user-1</ID></Grantee><Permission>READ</Permission></Grant></AccessControlList></AccessControlPolicy>"#;
    let acl = s3_server::acl::parse_acl_xml_structural(acl_xml).expect("valid ACL entities");
    assert_eq!(acl.owner.display_name, "Alice & Bob !");
    assert_eq!(acl.grants.len(), 1);
    let acl_err = s3_server::acl::parse_acl_xml_structural("<AccessControlPolicy><Owner><ID>x</ID><DisplayName>a &unknown; b</DisplayName></Owner></AccessControlPolicy>")
        .expect_err("unknown ACL XML entity must be rejected");
    assert!(!format!("{:?}", acl_err).is_empty());

    // 3. cors::parse_cors_xml (entities + spaces + invalid entity rejected)
    let cors_xml = "<CORSConfiguration><CORSRule><ID>rule &amp; 1 &#x32;</ID><AllowedOrigin>https://example.com</AllowedOrigin><AllowedMethod>GET</AllowedMethod></CORSRule></CORSConfiguration>";
    let rules = s3_server::cors::parse_cors_xml(cors_xml).expect("valid CORS entities");
    assert_eq!(rules[0].id.as_deref(), Some("rule & 1 2"));
    let cors_err = s3_server::cors::parse_cors_xml("<CORSConfiguration><CORSRule><ID>&bad;</ID><AllowedOrigin>*</AllowedOrigin><AllowedMethod>GET</AllowedMethod></CORSRule></CORSConfiguration>")
        .expect_err("unknown CORS XML entity must be rejected");
    assert!(!format!("{:?}", cors_err).is_empty());

    // 4. tagging::parse_tagging_xml (entities + spaces + invalid entity rejected)
    let tag_xml = "<Tagging><TagSet><Tag><Key>a &amp; b</Key><Value>1 &lt; 2 &amp; 3 &gt; 0 &#x26;</Value></Tag></TagSet></Tagging>";
    let tags = s3_server::tagging::parse_tagging_xml(tag_xml, s3_server::tagging::Scope::Object).expect("valid tag entities");
    assert_eq!(tags.tags[0].key, "a & b");
    assert_eq!(tags.tags[0].value, "1 < 2 & 3 > 0 &");
    let tag_err = s3_server::tagging::parse_tagging_xml("<Tagging><TagSet><Tag><Key>k</Key><Value>&nope;</Value></Tag></TagSet></Tagging>", s3_server::tagging::Scope::Object)
        .expect_err("unknown tagging XML entity must be rejected");
    assert!(!format!("{:?}", tag_err).is_empty());

    // 5. lifecycle & lifecycle_config
    let lc_xml = "<LifecycleConfiguration><Rule><ID>id &amp; 1</ID><Filter><Prefix>logs &amp; tmp &#x2f;</Prefix></Filter><Status>Enabled</Status><Expiration><Days>30</Days></Expiration></Rule></LifecycleConfiguration>";
    let lc = s3_server::lifecycle::parse_lifecycle_xml(lc_xml).expect("valid lifecycle entities");
    assert_eq!(lc[0].id, "id & 1");
    assert_eq!(lc[0].prefix, "logs & tmp /");
    let lcc = s3_server::lifecycle_config::parse_lifecycle_config_xml(lc_xml).expect("valid lifecycle_config entities");
    assert_eq!(lcc.rules[0].id, "id & 1");
    let lcc_err = s3_server::lifecycle_config::parse_lifecycle_config_xml("<LifecycleConfiguration><Rule><ID>&nope;</ID><Filter><Prefix>p</Prefix></Filter><Status>Enabled</Status><Expiration><Days>1</Days></Expiration></Rule></LifecycleConfiguration>")
        .expect_err("unknown lifecycle XML entity must be rejected");
    assert!(!format!("{:?}", lcc_err).is_empty());

    // 6. object_lock
    let lh_xml = "<LegalHold><Status>&#x4F;&#78;</Status></LegalHold>";
    assert!(s3_server::object_lock::parse_legal_hold(lh_xml).expect("char refs ON"));
    let lh_err = s3_server::object_lock::parse_legal_hold("<LegalHold><Status>&nope;</Status></LegalHold>")
        .expect_err("unknown legal hold XML entity must be rejected");
    assert!(!format!("{:?}", lh_err).is_empty());

    // 7. sse
    let sse_xml = "<ServerSideEncryptionConfiguration><Rule><ApplyServerSideEncryptionByDefault><SSEAlgorithm>AE&#x53;256</SSEAlgorithm></ApplyServerSideEncryptionByDefault></Rule></ServerSideEncryptionConfiguration>";
    let sse = s3_server::sse::parse_bucket_encryption_xml(sse_xml).expect("valid SSE entities");
    assert_eq!(sse.default_sse, s3_server::sse::BucketDefaultSse::Aes256);
    let sse_err = s3_server::sse::parse_bucket_encryption_xml("<ServerSideEncryptionConfiguration><Rule><ApplyServerSideEncryptionByDefault><SSEAlgorithm>&nope;</SSEAlgorithm></ApplyServerSideEncryptionByDefault></Rule></ServerSideEncryptionConfiguration>")
        .expect_err("unknown SSE XML entity must be rejected");
    assert!(!format!("{:?}", sse_err).is_empty());
}

#[test]
fn xml_many_attributes_start_tag_has_no_quadratic_blowup() {
    use std::fmt::Write;
    use std::time::{Duration, Instant};

    let mut xml = String::from("<Delete");
    for i in 0..5000 {
        let _ = write!(xml, " attr{i}=\"v\"");
    }
    xml.push_str("><Object><Key>k</Key></Object></Delete>");

    let t0 = Instant::now();
    let parsed = s3_server::request_xml::parse_delete_objects(&xml).expect("5000 attrs parse ok");
    assert_eq!(parsed.objects.len(), 1);

    let mut reader = quick_xml::Reader::from_str(&xml);
    if let Ok(quick_xml::events::Event::Start(e)) = reader.read_event() {
        let attrs: Vec<_> = e.attributes().collect::<Result<Vec<_>, _>>().expect("5000 unique attrs");
        assert_eq!(attrs.len(), 5000);
    } else {
        panic!("expected start element");
    }
    assert!(
        t0.elapsed() < Duration::from_secs(2),
        "5000-attribute XML tag took {:?}",
        t0.elapsed()
    );
}
