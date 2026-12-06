//! #661: `docs/admin-openapi.yaml` describes every `/_awanfs/` endpoint. The spec's paths
//! equal the router's table (`ADMIN_ROUTES`), and each live answer matches its documented
//! status, content type and (for JSON) schema. A field added to a JSON answer, or a route
//! added or removed, fails here until the spec says so.

use s3_server::scrub::{BadNeedle, ScrubReport};
use s3_server::{start_s3_reactor, S3ServiceState, ADMIN_ROUTES};
use serde_json::Value;
use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;

fn spec() -> Value {
    let p = Path::new(env!("CARGO_MANIFEST_DIR")).join("../docs/admin-openapi.yaml");
    // The file is JSON, which is valid YAML (see its info.description).
    serde_json::from_str(&std::fs::read_to_string(&p).unwrap()).unwrap_or_else(|e| panic!("{}: {}", p.display(), e))
}

fn resolve<'a>(spec: &'a Value, schema: &'a Value) -> &'a Value {
    match schema.get("$ref").and_then(Value::as_str) {
        Some(r) => {
            let name = r.strip_prefix("#/components/schemas/").unwrap_or_else(|| panic!("unsupported $ref {}", r));
            &spec["components"]["schemas"][name]
        }
        None => schema,
    }
}

/// The JSON Schema subset the spec uses: type, required, properties, additionalProperties
/// false, items, minimum, $ref. Returns the first mismatch.
fn validate(spec: &Value, schema: &Value, v: &Value, at: &str) -> Result<(), String> {
    let schema = resolve(spec, schema);
    let ty = schema.get("type").and_then(Value::as_str).unwrap_or("any");
    let ok = match ty {
        "object" => v.is_object(),
        "array" => v.is_array(),
        "string" => v.is_string(),
        "integer" => v.is_u64() || v.is_i64(),
        "number" => v.is_number(),
        "any" => true,
        other => return Err(format!("{}: unsupported type {}", at, other)),
    };
    if !ok {
        return Err(format!("{}: expected {}, got {}", at, ty, v));
    }
    if let Some(min) = schema.get("minimum").and_then(Value::as_f64) {
        if v.as_f64().is_some_and(|x| x < min) {
            return Err(format!("{}: {} is below {}", at, v, min));
        }
    }
    if let Some(obj) = v.as_object() {
        let props = schema.get("properties").and_then(Value::as_object);
        for req in schema.get("required").and_then(Value::as_array).into_iter().flatten() {
            let k = req.as_str().unwrap();
            if !obj.contains_key(k) {
                return Err(format!("{}: missing {}", at, k));
            }
        }
        for (k, val) in obj {
            match props.and_then(|p| p.get(k)) {
                Some(s) => validate(spec, s, val, &format!("{}.{}", at, k))?,
                None if schema.get("additionalProperties") == Some(&Value::Bool(false)) => {
                    return Err(format!("{}: {} is not in the spec", at, k));
                }
                None => {}
            }
        }
    }
    if let (Some(items), Some(arr)) = (schema.get("items"), v.as_array()) {
        for (i, el) in arr.iter().enumerate() {
            validate(spec, items, el, &format!("{}[{}]", at, i))?;
        }
    }
    Ok(())
}

#[test]
fn the_spec_lists_exactly_the_routes_the_router_serves() {
    let s = spec();
    let spec_paths: BTreeSet<String> = s["paths"].as_object().unwrap().keys().cloned().collect();
    let routes: BTreeSet<String> = ADMIN_ROUTES.iter().map(|(p, _)| p.to_string()).collect();
    assert_eq!(spec_paths, routes, "docs/admin-openapi.yaml paths and the router's ADMIN_ROUTES differ");
    for p in &spec_paths {
        let get = &s["paths"][p]["get"];
        assert!(get.is_object(), "{}: no get", p);
        assert_eq!(get["security"], serde_json::json!([]), "{}: the admin endpoints need no authentication", p);
        assert!(get["responses"]["200"].is_object(), "{}: no 200 response", p);
    }
}

#[tokio::test]
async fn every_answer_matches_its_documented_status_type_and_schema() {
    let s = spec();
    let state = Arc::new(S3ServiceState::new());
    let h = start_s3_reactor("127.0.0.1:0".parse().unwrap(), state).await.unwrap();
    let c = reqwest::Client::new();
    for (path, _) in ADMIN_ROUTES {
        let res = c.get(format!("http://{}{}", h.local_addr, path)).send().await.unwrap();
        let status = res.status().as_u16().to_string();
        let ctype = res.headers().get("content-type").and_then(|v| v.to_str().ok()).unwrap_or("").to_string();
        let body = res.text().await.unwrap();
        let resp = &s["paths"][path]["get"]["responses"][&status];
        assert!(resp.is_object(), "{}: status {} is not documented", path, status);
        let content = resp["content"].as_object().unwrap_or_else(|| panic!("{}: no content", path));
        let (media, m) = content.iter().next().unwrap();
        let base = |t: &str| t.split(';').next().unwrap().trim().to_string();
        assert_eq!(base(&ctype), base(media), "{}: content type", path);
        if media == "application/json" {
            let v: Value = serde_json::from_str(&body).unwrap();
            validate(&s, &m["schema"], &v, path).unwrap();
        } else if let Some(c) = m["schema"].get("const").and_then(Value::as_str) {
            assert_eq!(body, c, "{}", path);
        }
    }
    let res = c.get(format!("http://{}/_awanfs/nothing", h.local_addr)).send().await.unwrap();
    assert_eq!(res.status(), 404, "an unknown admin path");
    let res = c.post(format!("http://{}/_awanfs/scrub", h.local_addr)).send().await.unwrap();
    assert_eq!(res.status(), 405, "admin endpoints answer GET and HEAD only");
}

#[test]
fn a_scrub_report_with_a_bad_needle_matches_the_schema() {
    let s = spec();
    let report = ScrubReport {
        pass: 3,
        checked: 10,
        good: 9,
        bad: 1,
        duration_seconds: 0.25,
        bad_needles: vec![BadNeedle { key: "k".into(), volume_id: 1, offset: 4096, error: "crc mismatch".into() }],
    };
    let v = serde_json::to_value(&report).unwrap();
    validate(&s, &serde_json::json!({"$ref": "#/components/schemas/ScrubReport"}), &v, "scrub").unwrap();
}

#[test]
fn the_validator_refuses_an_undocumented_field() {
    let s = spec();
    let mut v = serde_json::to_value(ScrubReport::default()).unwrap();
    v["new_field"] = serde_json::json!(1);
    let e = validate(&s, &serde_json::json!({"$ref": "#/components/schemas/ScrubReport"}), &v, "scrub").unwrap_err();
    assert!(e.contains("new_field is not in the spec"), "{}", e);
}
