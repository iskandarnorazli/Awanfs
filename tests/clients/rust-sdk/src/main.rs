use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use aws_config::BehaviorVersion;
use aws_sdk_s3::config::{Credentials, Region};
use aws_sdk_s3::error::ProvideErrorMetadata;
use aws_sdk_s3::presigning::PresigningConfig;
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::{
    BucketVersioningStatus, CompletedMultipartUpload, CompletedPart, Tag, Tagging,
    VersioningConfiguration,
};
use aws_sdk_s3::Client;
use serde_json::json;

const SINGLE_PAYLOAD: &[u8] = b"hello-awanfs-compat";
const RANGE_PAYLOAD: &[u8] = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ";
const RANGE_EXPECTED: &[u8] = b"ABCDEFGHIJ";
const MULTIPART_SIZE: i64 = 20 * 1024 * 1024;

fn emit(version: &str, task: &str, ok: bool, err: Option<&str>) {
    let rec = json!({
        "client": "rust-sdk",
        "version": version,
        "task": task,
        "ok": ok,
        "error": if ok { serde_json::Value::Null } else { json!(err.unwrap_or("unknown error")) }
    });
    println!("{rec}");
}

#[tokio::main]
async fn main() {
    let endpoint = std::env::var("AWANFS_ENDPOINT").expect("AWANFS_ENDPOINT");
    let access_key = std::env::var("AWANFS_ACCESS_KEY").expect("AWANFS_ACCESS_KEY");
    let secret_key = std::env::var("AWANFS_SECRET_KEY").expect("AWANFS_SECRET_KEY");
    let region = std::env::var("AWANFS_REGION").unwrap_or_else(|_| "us-east-1".to_string());
    let bucket = std::env::var("AWANFS_BUCKET").expect("AWANFS_BUCKET");

    let shared = aws_config::defaults(BehaviorVersion::latest()).load().await;
    let s3_conf = aws_sdk_s3::config::Builder::from(&shared)
        .endpoint_url(&endpoint)
        .force_path_style(true)
        .region(Region::new(region))
        .credentials_provider(Credentials::new(access_key, secret_key, None, None, "compat"))
        .build();
    let client = Client::from_conf(s3_conf);

    let version = format!("aws-sdk-s3/{}", aws_sdk_s3::meta::PKG_VERSION);

    type TaskFuture<'a> = Pin<Box<dyn Future<Output = Result<(), String>> + 'a>>;
    let tasks: Vec<(&str, TaskFuture<'_>)> = vec![
        ("create_bucket", Box::pin(async {
            client.create_bucket().bucket(&bucket).send().await.map_err(|e| format!("{e:?}"))?;
            Ok(())
        })),
        ("put_single", Box::pin(async {
            client.put_object().bucket(&bucket).key("single.txt")
                .body(ByteStream::from_static(SINGLE_PAYLOAD))
                .send().await.map_err(|e| format!("{e:?}"))?;
            let got = client.get_object().bucket(&bucket).key("single.txt")
                .send().await.map_err(|e| format!("{e:?}"))?
                .body.collect().await.map_err(|e| format!("{e:?}"))?.into_bytes();
            if got.as_ref() != SINGLE_PAYLOAD {
                return Err("single.txt mismatch".into());
            }
            Ok(())
        })),
        ("put_multipart_20mib", Box::pin(async {
            let create = client.create_multipart_upload().bucket(&bucket).key("multipart.bin")
                .send().await.map_err(|e| format!("{e:?}"))?;
            let upload_id = create.upload_id().ok_or("missing upload_id")?.to_string();
            let part_bytes = vec![b'R'; 5 * 1024 * 1024];
            let mut parts = Vec::new();
            for i in 1..=4 {
                let up = client.upload_part().bucket(&bucket).key("multipart.bin")
                    .upload_id(&upload_id).part_number(i)
                    .body(ByteStream::from(part_bytes.clone()))
                    .send().await.map_err(|e| format!("{e:?}"))?;
                parts.push(
                    CompletedPart::builder()
                        .part_number(i)
                        .set_e_tag(up.e_tag().map(|s| s.to_string()))
                        .build(),
                );
            }
            client.complete_multipart_upload().bucket(&bucket).key("multipart.bin")
                .upload_id(&upload_id)
                .multipart_upload(CompletedMultipartUpload::builder().set_parts(Some(parts)).build())
                .send().await.map_err(|e| format!("{e:?}"))?;
            let head = client.head_object().bucket(&bucket).key("multipart.bin")
                .send().await.map_err(|e| format!("{e:?}"))?;
            if head.content_length() != Some(MULTIPART_SIZE) {
                return Err(format!("unexpected content_length: {:?}", head.content_length()));
            }
            Ok(())
        })),
        ("get_range", Box::pin(async {
            let put = client.put_object().bucket(&bucket).key("range.txt")
                .body(ByteStream::from_static(RANGE_PAYLOAD))
                .send().await.map_err(|e| format!("{e:?}"))?;
            let etag = put.e_tag().ok_or("missing etag on range.txt")?.to_string();
            let got = client.get_object().bucket(&bucket).key("range.txt")
                .range("bytes=10-19").if_match(&etag)
                .send().await.map_err(|e| format!("{e:?}"))?
                .body.collect().await.map_err(|e| format!("{e:?}"))?.into_bytes();
            if got.as_ref() != RANGE_EXPECTED {
                return Err(format!("range+if-match mismatch: {:?}", got));
            }
            match client.get_object().bucket(&bucket).key("range.txt")
                .range("bytes=10-19").if_match("\"00000000000000000000000000000000\"")
                .send().await
            {
                Ok(_) => return Err("stale if-match unexpectedly succeeded".into()),
                Err(err) => {
                    let is_precond = err
                        .as_service_error()
                        .is_some_and(|se| se.code() == Some("PreconditionFailed"));
                    if !is_precond {
                        return Err(format!("expected PreconditionFailed on stale if-match, got: {err:?}"));
                    }
                }
            }
            let presign = PresigningConfig::expires_in(Duration::from_secs(300))
                .map_err(|e| format!("{e:?}"))?;
            let pre_req = client.get_object().bucket(&bucket).key("range.txt")
                .presigned(presign).await.map_err(|e| format!("{e:?}"))?;
            let http = reqwest::Client::new();
            let match_resp = http.get(pre_req.uri())
                .header("range", "bytes=10-19")
                .header("if-range", &etag)
                .send().await.map_err(|e| format!("{e:?}"))?;
            let match_status = match_resp.status();
            let match_body = match_resp.bytes().await.map_err(|e| format!("{e:?}"))?;
            if match_status != reqwest::StatusCode::PARTIAL_CONTENT || match_body.as_ref() != RANGE_EXPECTED {
                return Err(format!("matching if-range expected 206 + range slice, got {match_status} {:?}", match_body));
            }
            let stale_resp = http.get(pre_req.uri())
                .header("range", "bytes=10-19")
                .header("if-range", "\"00000000000000000000000000000000\"")
                .send().await.map_err(|e| format!("{e:?}"))?;
            let stale_status = stale_resp.status();
            let stale_body = stale_resp.bytes().await.map_err(|e| format!("{e:?}"))?;
            if stale_status != reqwest::StatusCode::OK || stale_body.as_ref() != RANGE_PAYLOAD {
                return Err(format!("stale if-range expected 200 + full payload, got {stale_status} len={}", stale_body.len()));
            }
            Ok(())
        })),
        ("head", Box::pin(async {
            let head = client.head_object().bucket(&bucket).key("range.txt")
                .send().await.map_err(|e| format!("{e:?}"))?;
            if head.content_length() != Some(RANGE_PAYLOAD.len() as i64) {
                return Err(format!("head content_length mismatch: {:?}", head.content_length()));
            }
            Ok(())
        })),
        ("list_v2_prefix_delim", Box::pin(async {
            for k in ["dir/a/1.txt", "dir/a/2.txt", "dir/b/1.txt", "dir/top.txt"] {
                client.put_object().bucket(&bucket).key(k)
                    .body(ByteStream::from_static(SINGLE_PAYLOAD))
                    .send().await.map_err(|e| format!("{e:?}"))?;
            }
            let out = client.list_objects_v2().bucket(&bucket).prefix("dir/").delimiter("/")
                .send().await.map_err(|e| format!("{e:?}"))?;
            let mut prefixes: Vec<String> = out.common_prefixes().iter()
                .filter_map(|p| p.prefix().map(|s| s.to_string())).collect();
            prefixes.sort();
            let keys: Vec<String> = out.contents().iter()
                .filter_map(|o| o.key().map(|s| s.to_string())).collect();
            if prefixes != vec!["dir/a/", "dir/b/"] || keys != vec!["dir/top.txt"] {
                return Err(format!("unexpected list v2: prefixes={prefixes:?} keys={keys:?}"));
            }
            Ok(())
        })),
        ("copy", Box::pin(async {
            client.copy_object().bucket(&bucket).key("copied.txt")
                .copy_source(format!("{bucket}/single.txt"))
                .send().await.map_err(|e| format!("{e:?}"))?;
            let got = client.get_object().bucket(&bucket).key("copied.txt")
                .send().await.map_err(|e| format!("{e:?}"))?
                .body.collect().await.map_err(|e| format!("{e:?}"))?.into_bytes();
            if got.as_ref() != SINGLE_PAYLOAD {
                return Err("copied mismatch".into());
            }
            Ok(())
        })),
        ("tagging", Box::pin(async {
            let t1 = Tag::builder().key("a").value("1").build().map_err(|e| format!("{e:?}"))?;
            let t2 = Tag::builder().key("b").value("2").build().map_err(|e| format!("{e:?}"))?;
            let tagging = Tagging::builder().set_tag_set(Some(vec![t1, t2])).build().map_err(|e| format!("{e:?}"))?;
            client.put_object_tagging().bucket(&bucket).key("single.txt").tagging(tagging)
                .send().await.map_err(|e| format!("{e:?}"))?;
            let got = client.get_object_tagging().bucket(&bucket).key("single.txt")
                .send().await.map_err(|e| format!("{e:?}"))?;
            let mut pairs: Vec<(String, String)> = got.tag_set().iter()
                .map(|t| (t.key().to_string(), t.value().to_string())).collect();
            pairs.sort();
            if pairs != vec![("a".into(), "1".into()), ("b".into(), "2".into())] {
                return Err(format!("unexpected tags: {pairs:?}"));
            }
            client.delete_object_tagging().bucket(&bucket).key("single.txt")
                .send().await.map_err(|e| format!("{e:?}"))?;
            Ok(())
        })),
        ("presigned_get", Box::pin(async {
            let presign = PresigningConfig::expires_in(Duration::from_secs(300))
                .map_err(|e| format!("{e:?}"))?;
            let req = client.get_object().bucket(&bucket).key("single.txt")
                .presigned(presign).await.map_err(|e| format!("{e:?}"))?;
            let resp = reqwest::get(req.uri()).await.map_err(|e| format!("{e:?}"))?;
            let status = resp.status();
            let body = resp.bytes().await.map_err(|e| format!("{e:?}"))?;
            if status != reqwest::StatusCode::OK {
                return Err(format!("presigned GET HTTP {status}"));
            }
            if body.as_ref() != SINGLE_PAYLOAD {
                return Err("presigned payload mismatch".into());
            }
            Ok(())
        })),
        ("versioned_delete", Box::pin(async {
            client.put_bucket_versioning().bucket(&bucket)
                .versioning_configuration(
                    VersioningConfiguration::builder().status(BucketVersioningStatus::Enabled).build()
                ).send().await.map_err(|e| format!("{e:?}"))?;
            let p1 = client.put_object().bucket(&bucket).key("ver.txt")
                .body(ByteStream::from_static(b"v1"))
                .send().await.map_err(|e| format!("{e:?}"))?;
            let v1 = p1.version_id().ok_or("missing v1")?.to_string();
            let p2 = client.put_object().bucket(&bucket).key("ver.txt")
                .body(ByteStream::from_static(b"v2"))
                .send().await.map_err(|e| format!("{e:?}"))?;
            let v2 = p2.version_id().ok_or("missing v2")?.to_string();
            let del = client.delete_object().bucket(&bucket).key("ver.txt")
                .send().await.map_err(|e| format!("{e:?}"))?;
            if del.delete_marker() != Some(true) {
                return Err(format!("expected delete_marker=true, got {:?}", del.delete_marker()));
            }
            match client.get_object().bucket(&bucket).key("ver.txt").send().await {
                Ok(_) => return Err("plain GET after delete marker unexpectedly succeeded".into()),
                Err(err) => {
                    let is_no_such_key = err
                        .as_service_error()
                        .is_some_and(|se| se.is_no_such_key() || se.code() == Some("NoSuchKey"));
                    if !is_no_such_key {
                        return Err(format!("expected NoSuchKey after delete marker, got: {err:?}"));
                    }
                }
            }
            let g2 = client.get_object().bucket(&bucket).key("ver.txt").version_id(&v2)
                .send().await.map_err(|e| format!("{e:?}"))?
                .body.collect().await.map_err(|e| format!("{e:?}"))?.into_bytes();
            if g2.as_ref() != b"v2" {
                return Err("v2 mismatch".into());
            }
            client.delete_object().bucket(&bucket).key("ver.txt").version_id(&v1)
                .send().await.map_err(|e| format!("{e:?}"))?;
            Ok(())
        })),
        ("delete_bucket", Box::pin(async {
            let vers = client.list_object_versions().bucket(&bucket)
                .send().await.map_err(|e| format!("{e:?}"))?;
            for v in vers.versions() {
                if let (Some(k), Some(vid)) = (v.key(), v.version_id()) {
                    client.delete_object().bucket(&bucket).key(k).version_id(vid)
                        .send().await.map_err(|e| format!("{e:?}"))?;
                }
            }
            for dm in vers.delete_markers() {
                if let (Some(k), Some(vid)) = (dm.key(), dm.version_id()) {
                    client.delete_object().bucket(&bucket).key(k).version_id(vid)
                        .send().await.map_err(|e| format!("{e:?}"))?;
                }
            }
            client.delete_bucket().bucket(&bucket).send().await.map_err(|e| format!("{e:?}"))?;
            Ok(())
        })),
    ];

    let mut failed = 0;
    for (name, fut) in tasks {
        match fut.await {
            Ok(()) => emit(&version, name, true, None),
            Err(err) => {
                failed += 1;
                emit(&version, name, false, Some(&err));
            }
        }
    }
    if failed > 0 {
        std::process::exit(1);
    }
}
