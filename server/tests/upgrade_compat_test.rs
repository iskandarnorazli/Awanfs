//! #653, decision 20: a data directory written by an older format loads and serves every object
//! as it was written, takes new writes, survives a restart, and keeps its old bytes; a newer
//! format is refused and nothing is written. The fixtures are committed in
//! `tests/fixtures/data-dirs/` (made by `upgrade_fixtures.rs`; their `README.md` says how).
//!
//! A pull request that raises `FORMAT_VERSION` commits the previous format's fixture in the same
//! pull request (AGENTS.md).

use s3_server::reactor::{start_s3_reactor_with_config, ReactorConfig, ServerHandle};
use s3_server::sse::SseMasterKey;
use s3_server::{sha256_hex, S3ServiceState, FORMAT_VERSION};
use serde_json::Value;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

fn fixtures() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../tests/fixtures/data-dirs")
}

fn temp_dir(name: &str) -> PathBuf {
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    std::env::temp_dir().join(format!("awanfs_upgrade_{}_{}_{}", name, std::process::id(), nanos))
}

fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for e in std::fs::read_dir(from).unwrap() {
        let e = e.unwrap();
        let target = to.join(e.file_name());
        if e.file_type().unwrap().is_dir() {
            copy_dir(&e.path(), &target);
        } else {
            std::fs::copy(e.path(), target).unwrap();
        }
    }
}

/// Every file under `dir`, relative path to bytes.
fn snapshot(dir: &Path) -> BTreeMap<String, Vec<u8>> {
    fn walk(root: &Path, dir: &Path, out: &mut BTreeMap<String, Vec<u8>>) {
        for e in std::fs::read_dir(dir).unwrap() {
            let p = e.unwrap().path();
            if p.is_dir() {
                walk(root, &p, out);
            } else {
                let rel = p.strip_prefix(root).unwrap().to_string_lossy().replace('\\', "/");
                out.insert(rel, std::fs::read(&p).unwrap());
            }
        }
    }
    let mut out = BTreeMap::new();
    walk(dir, dir, &mut out);
    out
}

fn master_key(fixture: &Path) -> Option<SseMasterKey> {
    let hex = std::fs::read_to_string(fixture.join("master.key")).ok()?;
    let hex = hex.trim();
    let mut k = [0u8; 32];
    for (i, b) in k.iter_mut().enumerate() {
        *b = u8::from_str_radix(&hex[2 * i..2 * i + 2], 16).unwrap();
    }
    Some(SseMasterKey::from_raw(k))
}

async fn start(data: &Path, fixture: &Path) -> (String, ServerHandle, Arc<S3ServiceState>) {
    let mut st = S3ServiceState::try_with_data_dir(data).unwrap_or_else(|e| panic!("{}: {}", fixture.display(), e));
    st.sse_master_key = master_key(fixture).map(Arc::new);
    let state = Arc::new(st);
    let h =
        start_s3_reactor_with_config("127.0.0.1:0".parse().unwrap(), Arc::clone(&state), ReactorConfig::default()).await.unwrap();
    (format!("http://{}", h.local_addr), h, state)
}

async fn stop(h: ServerHandle, state: Arc<S3ServiceState>) {
    assert!(h.shutdown_gracefully(Duration::from_secs(30)).await);
    state.sync_all_volumes().unwrap();
}

/// Every object in `expected.json` reads back as recorded.
async fn check_objects(c: &reqwest::Client, url: &str, expected: &Value, name: &str) {
    for o in expected["objects"].as_array().unwrap() {
        let (bucket, key) = (o["bucket"].as_str().unwrap(), o["key"].as_str().unwrap());
        if o["deleted"] == Value::Bool(true) {
            let r = c.get(format!("{}/{}/{}", url, bucket, key)).send().await.unwrap();
            assert_eq!(r.status(), 404, "{}: {}/{} is behind a delete marker", name, bucket, key);
            continue;
        }
        let q = o["version_id"].as_str().map(|v| format!("?versionId={}", v)).unwrap_or_default();
        let r = c.get(format!("{}/{}/{}{}", url, bucket, key, q)).send().await.unwrap();
        assert_eq!(r.status(), 200, "{}: GET {}/{}{}", name, bucket, key, q);
        let h = |n: &str| r.headers().get(n).and_then(|v| v.to_str().ok()).map(str::to_string);
        if let Some(etag) = o["etag"].as_str() {
            assert_eq!(h("etag").as_deref(), Some(etag), "{}: ETag of {}/{}{}", name, bucket, key, q);
        }
        if let Some(sse) = o["sse"].as_str() {
            assert_eq!(h("x-amz-server-side-encryption").as_deref(), Some(sse), "{}: {}/{}", name, bucket, key);
        }
        if let Some(owner) = o["meta_owner"].as_str() {
            assert_eq!(h("x-amz-meta-owner").as_deref(), Some(owner), "{}: {}/{}", name, bucket, key);
        }
        if let Some(ct) = o["content_type"].as_str() {
            assert_eq!(h("content-type").as_deref(), Some(ct), "{}: {}/{}", name, bucket, key);
        }
        let b = r.bytes().await.unwrap();
        assert_eq!(b.len() as u64, o["size"].as_u64().unwrap(), "{}: size of {}/{}{}", name, bucket, key, q);
        assert_eq!(sha256_hex(&b), o["sha256"].as_str().unwrap(), "{}: bytes of {}/{}{}", name, bucket, key, q);
    }
    if let Some(tags) = expected["bucket_tagging"].as_object() {
        for (bucket, kv) in tags {
            let t = c.get(format!("{}/{}?tagging", url, bucket)).send().await.unwrap().text().await.unwrap();
            for (k, v) in kv.as_object().unwrap() {
                assert!(
                    t.contains(&format!("<Key>{}</Key>", k)) && t.contains(&format!("<Value>{}</Value>", v.as_str().unwrap())),
                    "{}: tagging of {}: {}",
                    name,
                    bucket,
                    t
                );
            }
        }
    }
    if let Some(vs) = expected["versioning"].as_object() {
        for (bucket, status) in vs {
            let t = c.get(format!("{}/{}?versioning", url, bucket)).send().await.unwrap().text().await.unwrap();
            assert!(
                t.contains(&format!("<Status>{}</Status>", status.as_str().unwrap())),
                "{}: versioning of {}: {}",
                name,
                bucket,
                t
            );
        }
    }
}

/// Loads one fixture, checks it, writes, restarts, checks again, and checks the old volumes
/// kept their bytes and their format.
async fn upgrade(name: &str) {
    let fixture = fixtures().join(name);
    let expected: Value = serde_json::from_str(&std::fs::read_to_string(fixture.join("expected.json")).unwrap()).unwrap();
    assert!(expected["format"].as_u64().unwrap() <= FORMAT_VERSION as u64, "{}: a fixture newer than this build", name);
    let data = temp_dir(name);
    copy_dir(&fixture.join("data"), &data);
    let before = snapshot(&data);
    assert!(before.keys().any(|k| k.ends_with(".dat")), "{}: the fixture has no volume", name);
    let has_sse = expected["objects"].as_array().unwrap().iter().any(|o| o.get("sse").is_some());
    assert!(
        !has_sse || fixture.join("master.key").is_file(),
        "{}: SSE objects and no master.key (is it committed? `git add -f`)",
        name
    );

    let c = reqwest::Client::new();
    let (url, h, st) = start(&data, &fixture).await;
    check_objects(&c, &url, &expected, name).await;
    let bucket = expected["objects"][0]["bucket"].as_str().unwrap().to_string();
    let new_body = format!("written after loading {}", name).into_bytes();
    let r = c.put(format!("{}/{}/after-upgrade", url, bucket)).body(new_body.clone()).send().await.unwrap();
    assert_eq!(r.status(), 200, "{}: a new write", name);
    stop(h, st).await;

    let (url, h, st) = start(&data, &fixture).await;
    check_objects(&c, &url, &expected, name).await;
    let b = c.get(format!("{}/{}/after-upgrade", url, bucket)).send().await.unwrap().bytes().await.unwrap();
    assert_eq!(&b[..], &new_body[..], "{}: the new write after a restart", name);
    stop(h, st).await;

    // No in-place upgrade: every old volume file still starts with the bytes it had, and its
    // superblock still names the format it was written in.
    let after = snapshot(&data);
    for (path, old) in before.iter().filter(|(p, _)| p.ends_with(".dat")) {
        let now = after.get(path).unwrap_or_else(|| panic!("{}: {} is gone", name, path));
        assert!(now.len() >= old.len() && now[..old.len()] == old[..], "{}: {} was rewritten in place", name, path);
        assert_eq!(now[20..24], old[20..24], "{}: {}'s format field changed", name, path);
    }
    let _ = std::fs::remove_dir_all(&data);
}

#[tokio::test]
async fn format_1_data_dir_loads_and_upgrades_nothing_in_place() {
    upgrade("format-1").await;
}

#[tokio::test]
async fn format_2_data_dir_loads_and_upgrades_nothing_in_place() {
    upgrade("format-2").await;
}

#[tokio::test]
async fn format_3_data_dir_loads_and_upgrades_nothing_in_place() {
    upgrade("format-3").await;
}

#[tokio::test]
async fn format_4_data_dir_loads_and_upgrades_nothing_in_place() {
    upgrade("format-4").await;
}

#[test]
fn every_format_up_to_the_current_one_has_a_fixture() {
    for v in 1..=FORMAT_VERSION {
        let dir = fixtures().join(format!("format-{}", v));
        assert!(
            dir.join("expected.json").is_file() && dir.join("data").is_dir(),
            "no fixture for format {} in {}",
            v,
            dir.display()
        );
    }
}

#[test]
fn a_newer_format_is_refused_and_nothing_is_written() {
    let data = temp_dir("newer");
    copy_dir(&fixtures().join(format!("format-{}", FORMAT_VERSION)).join("data"), &data);
    let mut patched = 0;
    for e in std::fs::read_dir(&data).unwrap() {
        let p = e.unwrap().path();
        if p.extension().is_some_and(|x| x == "dat") {
            let mut b = std::fs::read(&p).unwrap();
            b[20..24].copy_from_slice(&(FORMAT_VERSION + 1).to_le_bytes());
            std::fs::write(&p, b).unwrap();
            patched += 1;
        }
    }
    assert!(patched > 0);
    let before = snapshot(&data);
    let err = S3ServiceState::try_with_data_dir(&data).err().expect("a newer format is refused");
    assert!(err.contains("newer"), "{}", err);
    assert!(
        err.contains(&(FORMAT_VERSION + 1).to_string()) && err.contains(&FORMAT_VERSION.to_string()),
        "the error names both versions: {}",
        err
    );
    assert_eq!(snapshot(&data), before, "the refused data directory was changed");
    let _ = std::fs::remove_dir_all(&data);
}
