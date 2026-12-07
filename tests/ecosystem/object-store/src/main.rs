use std::sync::Arc;
use std::time::Instant;

use futures::TryStreamExt;
use object_store::aws::AmazonS3Builder;
use object_store::path::Path as ObjPath;
use object_store::{ObjectStore, PutPayload, WriteMultipart};
use serde_json::json;

const PAYLOAD: &[u8] = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ-awanfs-object-store";
const MULTIPART_BYTES: usize = 6 * 1024 * 1024;

fn object_store_version() -> String {
    let lock = include_str!("../Cargo.lock");
    let mut in_pkg = false;
    for line in lock.lines() {
        let trimmed = line.trim();
        if trimmed == "name = \"object_store\"" {
            in_pkg = true;
        } else if in_pkg && trimmed.starts_with("version = \"") {
            let ver = trimmed
                .trim_start_matches("version = \"")
                .trim_end_matches('"');
            return format!("object_store/{ver}");
        } else if trimmed == "[[package]]" {
            in_pkg = false;
        }
    }
    "object_store/unknown".to_string()
}

async fn run_suite(
    endpoint: &str,
    access_key: &str,
    secret_key: &str,
    region: &str,
    bucket: &str,
) -> Result<(), String> {
    let s3 = AmazonS3Builder::new()
        .with_endpoint(endpoint)
        .with_bucket_name(bucket)
        .with_region(region)
        .with_access_key_id(access_key)
        .with_secret_access_key(secret_key)
        .with_allow_http(true)
        .with_virtual_hosted_style_request(false)
        .build()
        .map_err(|e| format!("builder: {e}"))?;
    let store: Arc<dyn ObjectStore> = Arc::new(s3);

    let key = ObjPath::from("object-store/hello.bin");
    store
        .put(&key, PutPayload::from_static(PAYLOAD))
        .await
        .map_err(|e| format!("put: {e}"))?;

    let got = store
        .get(&key)
        .await
        .map_err(|e| format!("get: {e}"))?
        .bytes()
        .await
        .map_err(|e| format!("get bytes: {e}"))?;
    if got.as_ref() != PAYLOAD {
        return Err(format!("get payload mismatch: {} bytes", got.len()));
    }

    let meta = store.head(&key).await.map_err(|e| format!("head: {e}"))?;
    if meta.size != PAYLOAD.len() {
        return Err(format!("head size mismatch: {}", meta.size));
    }

    let range = store
        .get_range(&key, 10..20)
        .await
        .map_err(|e| format!("get_range: {e}"))?;
    if range.as_ref() != b"ABCDEFGHIJ" {
        return Err(format!("get_range mismatch: {:?}", range.as_ref()));
    }

    let mp_key = ObjPath::from("object-store/multipart.bin");
    let upload = store
        .put_multipart(&mp_key)
        .await
        .map_err(|e| format!("put_multipart: {e}"))?;
    let mut writer = WriteMultipart::new(upload);
    writer.write(&vec![b'O'; MULTIPART_BYTES]);
    writer
        .finish()
        .await
        .map_err(|e| format!("put_multipart finish: {e}"))?;

    let mp_meta = store
        .head(&mp_key)
        .await
        .map_err(|e| format!("multipart head: {e}"))?;
    if mp_meta.size != MULTIPART_BYTES {
        return Err(format!("multipart size mismatch: {}", mp_meta.size));
    }

    let prefix = ObjPath::from("object-store");
    let listed: Vec<_> = store
        .list(Some(&prefix))
        .try_collect()
        .await
        .map_err(|e| format!("list: {e}"))?;
    let locs: Vec<String> = listed.iter().map(|m| m.location.to_string()).collect();
    if !locs.iter().any(|p| p == "object-store/hello.bin")
        || !locs.iter().any(|p| p == "object-store/multipart.bin")
    {
        return Err(format!("list missing keys: {locs:?}"));
    }

    store
        .delete(&key)
        .await
        .map_err(|e| format!("delete key: {e}"))?;
    store
        .delete(&mp_key)
        .await
        .map_err(|e| format!("delete mp_key: {e}"))?;

    if store.head(&key).await.is_ok() {
        return Err("head unexpectedly succeeded after delete".to_string());
    }
    Ok(())
}

#[tokio::main]
async fn main() {
    let endpoint = std::env::var("AWANFS_ENDPOINT").expect("AWANFS_ENDPOINT");
    let access_key = std::env::var("AWANFS_ACCESS_KEY").expect("AWANFS_ACCESS_KEY");
    let secret_key = std::env::var("AWANFS_SECRET_KEY").expect("AWANFS_SECRET_KEY");
    let region = std::env::var("AWANFS_REGION").unwrap_or_else(|_| "us-east-1".to_string());
    let bucket = std::env::var("AWANFS_BUCKET").expect("AWANFS_BUCKET");

    let version = object_store_version();
    let flags = [
        "with_endpoint(...)",
        "with_allow_http(true)",
        "with_virtual_hosted_style_request(false)",
    ];

    let start = Instant::now();
    let res = run_suite(&endpoint, &access_key, &secret_key, &region, &bucket).await;
    let elapsed = (start.elapsed().as_secs_f64() * 1000.0).round() / 1000.0;

    let (ok, err) = match res {
        Ok(()) => (true, serde_json::Value::Null),
        Err(e) => (false, json!(e)),
    };
    let rec = json!({
        "connector": "object-store",
        "version": version,
        "ok": ok,
        "elapsed_s": elapsed,
        "non_default_flags": flags,
        "error": err,
    });
    println!("{rec}");
    if !ok {
        std::process::exit(1);
    }
}
