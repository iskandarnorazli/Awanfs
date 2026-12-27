//! Dedicated opt-in public HTTP static website request handler (`--website-listen`, #904).
//!
//! Serves read-only `GET`/`HEAD` requests backed by a bucket's persisted `?website` configuration
//! (#801), delegating all access decisions to the central `ops/mod.rs` pipeline (enforcing Public
//! Access Block `restrict_public_buckets`/`ignore_public_acls` and anonymous `s3:GetObject`
//! visibility without `--allow-anonymous` bypasses).

use bytes::Bytes;
use hyper::header::{
    ALLOW, CACHE_CONTROL, CONTENT_LENGTH, CONTENT_TYPE, ETAG, HOST, LOCATION,
};
use hyper::{HeaderMap, Method, Request, Response, StatusCode};
use std::collections::HashMap;
use std::sync::Arc;

use crate::bucket_config::BucketConfig;
use crate::meta_index::unpack_flags;
use crate::ops::{
    check_website_key_access, check_website_pre_route_access, object, OrInternalError,
    WebsiteKeyAccess, WebsitePolicyMeta,
};
use crate::s3_api::{empty_body, full_body, RemoteAddr, ResponseBody, S3ServiceState};
use crate::website::{
    build_redirect_all_location, build_routing_rule_redirect, build_trailing_slash_redirect,
    match_error_routing_rule, match_pre_routing_rule, parse_website_target,
    validate_redirect_location, ErrorDocument, RoutingRule, WebsiteConfig, WebsiteTarget,
};
use crate::xml::xml_escape_exact;

/// Result of handling a request on the dedicated `--website-listen` listener.
pub struct WebsiteOutcome {
    pub response: Response<ResponseBody>,
    pub bucket: String,
    pub key: String,
    pub error_code: Option<&'static str>,
}

fn html_error_response(
    status: StatusCode,
    code: &'static str,
    message: &str,
    is_head: bool,
) -> Response<ResponseBody> {
    let html = format!(
        "<!DOCTYPE html><html><head><title>{} {}</title></head><body><h1>{} {}</h1><ul><li>Code: {}</li><li>Message: {}</li></ul></body></html>",
        status.as_u16(),
        xml_escape_exact(status.canonical_reason().unwrap_or("Error")),
        status.as_u16(),
        xml_escape_exact(status.canonical_reason().unwrap_or("Error")),
        xml_escape_exact(code),
        xml_escape_exact(message),
    );
    let len = html.len();
    let body = if is_head {
        empty_body()
    } else {
        full_body(Bytes::from(html))
    };
    Response::builder()
        .status(status)
        .header(CONTENT_TYPE, "text/html; charset=utf-8")
        .header(CONTENT_LENGTH, len.to_string())
        .body(body)
        .or_500()
}

fn method_not_allowed_response() -> Response<ResponseBody> {
    let html = "<!DOCTYPE html><html><head><title>405 Method Not Allowed</title></head><body><h1>405 Method Not Allowed</h1><ul><li>Code: MethodNotAllowed</li><li>Message: Only GET and HEAD methods are allowed on the static website endpoint.</li></ul></body></html>";
    Response::builder()
        .status(StatusCode::METHOD_NOT_ALLOWED)
        .header(ALLOW, "GET, HEAD")
        .header(CONTENT_TYPE, "text/html; charset=utf-8")
        .header(CONTENT_LENGTH, html.len().to_string())
        .body(full_body(Bytes::from_static(html.as_bytes())))
        .or_500()
}

fn redirect_response(
    status: StatusCode,
    location: &str,
    extra_website_redirect: Option<&str>,
    etag: Option<&str>,
    cache_control: Option<&str>,
    is_head: bool,
) -> Response<ResponseBody> {
    if validate_redirect_location(location).is_err() {
        return html_error_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            "InternalError",
            "Configured website redirect target is invalid.",
            is_head,
        );
    }
    let mut b = Response::builder()
        .status(status)
        .header(LOCATION, location)
        .header(CONTENT_LENGTH, "0");
    if let Some(wr) = extra_website_redirect {
        b = b.header("x-amz-website-redirect-location", wr);
    }
    if let Some(e) = etag {
        b = b.header(ETAG, e);
    }
    if let Some(cc) = cache_control {
        b = b.header(CACHE_CONTROL, cc);
    }
    b.body(empty_body()).or_500()
}

struct ObjectRedirectMeta {
    location: String,
    etag: String,
    cache_control: Option<String>,
}

/// Checks if the current live object at `(b_id, key)` carries an `x-amz-website-redirect-location`
/// metadata attribute without reading the object payload.
fn lookup_object_website_redirect(
    state: &S3ServiceState,
    b_id: u32,
    key: &str,
) -> Result<Option<ObjectRedirectMeta>, crate::volume::VolumeError> {
    let (vid, vol_offset, flags, etag) = if state.versions.read().has(b_id, key) {
        let Some(v) = object::find_version(state, b_id, key, None) else {
            return Ok(None);
        };
        if v.marker {
            return Ok(None);
        }
        (v.id(), v.vol_offset, v.flags, object::version_etag(&v))
    } else {
        let Ok(m) = state.engine.read().get_object(b_id, key.as_bytes()) else {
            return Ok(None);
        };
        let flags = unpack_flags(m.bucket_flags);
        let is_mp = flags & crate::meta_index::AWAN_FLAG_MULTIPART != 0;
        let part_count = crate::meta_index::unpack_part_count(m.bucket_flags);
        let etag = object::format_object_etag(m.etag_hi, m.etag_lo, is_mp, part_count);
        (0, m.vol_offset, flags, etag)
    };
    if flags & crate::meta_index::FLAG_ATTRS == 0 && !state.attr_updates.has_updates() {
        return Ok(None);
    }
    let view = state.object_view_for(b_id, key, vid, vol_offset, flags)?;
    let Some(loc) = view.attrs.website_redirect() else {
        return Ok(None);
    };
    Ok(Some(ObjectRedirectMeta {
        location: loc.to_string(),
        etag,
        cache_control: view.attrs.cache_control().map(str::to_string),
    }))
}

/// Filters incoming HTTP headers down to safe standard HTTP read headers (Range and HTTP
/// conditionals) so S3 API headers (SSE-C, auth, override headers) never smuggle through
/// `--website-listen`.
fn sanitize_website_read_headers(incoming: &HeaderMap) -> HeaderMap {
    let mut out = HeaderMap::new();
    for name in [
        "range",
        "if-range",
        "if-match",
        "if-none-match",
        "if-modified-since",
        "if-unmodified-since",
    ] {
        if let Some(val) = incoming.get(name) {
            if let Ok(hn) = hyper::header::HeaderName::from_bytes(name.as_bytes()) {
                out.insert(hn, val.clone());
            }
        }
    }
    out
}

#[allow(clippy::too_many_arguments)]
async fn render_website_error(
    state: Arc<S3ServiceState>,
    b_id: u32,
    bucket_cfg: &BucketConfig,
    target: &WebsiteTarget,
    req_scheme: &str,
    pmeta: &WebsitePolicyMeta<'_>,
    routing_rules: &[RoutingRule],
    error_document: Option<&ErrorDocument>,
    err_status: StatusCode,
    err_code: &'static str,
    err_msg: &'static str,
    is_head: bool,
) -> Result<WebsiteOutcome, hyper::Error> {
    if let Some(rule) = match_error_routing_rule(routing_rules, &target.key, err_status.as_u16()) {
        match build_routing_rule_redirect(rule, target, req_scheme) {
            Ok((code, loc)) => {
                let st = StatusCode::from_u16(code).unwrap_or(StatusCode::MOVED_PERMANENTLY);
                return Ok(WebsiteOutcome {
                    response: redirect_response(st, &loc, None, None, None, is_head),
                    bucket: target.bucket.clone(),
                    key: target.key.clone(),
                    error_code: None,
                });
            }
            Err(_) => {
                return Ok(WebsiteOutcome {
                    response: html_error_response(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "InternalError",
                        "Configured website routing rule redirect target is invalid.",
                        is_head,
                    ),
                    bucket: target.bucket.clone(),
                    key: target.key.clone(),
                    error_code: Some("InternalError"),
                });
            }
        }
    }

    if let Some(err_doc) = error_document {
        if crate::names::validate_object_key(&err_doc.key).is_ok() {
            if let Ok(WebsiteKeyAccess::AllowedExists) =
                check_website_key_access(&state, b_id, bucket_cfg, &target.bucket, &err_doc.key, pmeta)
            {
                let empty_query = HashMap::new();
                let empty_headers = HeaderMap::new();
                let mut err_resp = object::get_or_head_object(
                    Arc::clone(&state),
                    b_id,
                    &target.bucket,
                    &err_doc.key,
                    &empty_query,
                    &empty_headers,
                    is_head,
                    false,
                    false,
                )
                .await?;
                if err_resp.status() == StatusCode::OK {
                    *err_resp.status_mut() = err_status;
                    return Ok(WebsiteOutcome {
                        response: err_resp,
                        bucket: target.bucket.clone(),
                        key: err_doc.key.clone(),
                        error_code: Some(err_code),
                    });
                }
            }
        }
    }

    Ok(WebsiteOutcome {
        response: html_error_response(err_status, err_code, err_msg, is_head),
        bucket: target.bucket.clone(),
        key: target.key.clone(),
        error_code: Some(err_code),
    })
}

/// Handles one HTTP request on the dedicated opt-in `--website-listen` listener (#904).
pub async fn handle_website_request(
    state: Arc<S3ServiceState>,
    req: Request<hyper::body::Incoming>,
) -> Result<WebsiteOutcome, hyper::Error> {
    let method = req.method().clone();
    if method != Method::GET && method != Method::HEAD {
        return Ok(WebsiteOutcome {
            response: method_not_allowed_response(),
            bucket: String::new(),
            key: String::new(),
            error_code: Some("MethodNotAllowed"),
        });
    }
    let is_head = method == Method::HEAD;

    let mut host_iter = req.headers().get_all(HOST).iter();
    let host_hdr = match (host_iter.next(), host_iter.next()) {
        (Some(_), Some(_)) => {
            return Ok(WebsiteOutcome {
                response: html_error_response(
                    StatusCode::BAD_REQUEST,
                    "InvalidRequest",
                    "Multiple Host headers are not permitted.",
                    is_head,
                ),
                bucket: String::new(),
                key: String::new(),
                error_code: Some("InvalidRequest"),
            });
        }
        (Some(v), None) => match v.to_str() {
            Ok(s) => Some(s),
            Err(_) => {
                return Ok(WebsiteOutcome {
                    response: html_error_response(
                        StatusCode::BAD_REQUEST,
                        "InvalidRequest",
                        "Malformed Host header.",
                        is_head,
                    ),
                    bucket: String::new(),
                    key: String::new(),
                    error_code: Some("InvalidRequest"),
                });
            }
        },
        (None, _) => None,
    };
    let authority = req.uri().authority().map(|a| a.as_str());
    if let (Some(h), Some(a)) = (host_hdr, authority) {
        if !h.eq_ignore_ascii_case(a) {
            return Ok(WebsiteOutcome {
                response: html_error_response(
                    StatusCode::BAD_REQUEST,
                    "InvalidRequest",
                    "Host header does not match request URI authority.",
                    is_head,
                ),
                bucket: String::new(),
                key: String::new(),
                error_code: Some("InvalidRequest"),
            });
        }
    }
    let effective_host = host_hdr.or(authority);

    let target = match parse_website_target(req.uri().path(), req.uri().query(), effective_host) {
        Ok(t) => t,
        Err(err) => {
            let st = StatusCode::from_u16(err.status).unwrap_or(StatusCode::BAD_REQUEST);
            return Ok(WebsiteOutcome {
                response: html_error_response(st, err.code, err.message, is_head),
                bucket: String::new(),
                key: String::new(),
                error_code: Some(err.code),
            });
        }
    };

    let b_id = match state.engine.read().lookup_bucket(&target.bucket) {
        Ok(id) => id,
        Err(_) => {
            return Ok(WebsiteOutcome {
                response: html_error_response(
                    StatusCode::NOT_FOUND,
                    "NoSuchBucket",
                    "The specified bucket does not exist.",
                    is_head,
                ),
                bucket: target.bucket,
                key: target.key,
                error_code: Some("NoSuchBucket"),
            });
        }
    };

    let Some(bucket_cfg) = state.bucket_config_reader.load_bucket(b_id) else {
        return Ok(WebsiteOutcome {
            response: html_error_response(
                StatusCode::NOT_FOUND,
                "NoSuchWebsiteConfiguration",
                "The specified bucket does not have a website configuration.",
                is_head,
            ),
            bucket: target.bucket,
            key: target.key,
            error_code: Some("NoSuchWebsiteConfiguration"),
        });
    };

    let Some(website_cfg) = bucket_cfg.website().cloned() else {
        return Ok(WebsiteOutcome {
            response: html_error_response(
                StatusCode::NOT_FOUND,
                "NoSuchWebsiteConfiguration",
                "The specified bucket does not have a website configuration.",
                is_head,
            ),
            bucket: target.bucket,
            key: target.key,
            error_code: Some("NoSuchWebsiteConfiguration"),
        });
    };

    // Owner Decision Option A (#904): enforce bucket Public Access Block (`restrict_public_buckets`).
    if bucket_cfg.public_access_block().restrict_public_buckets {
        return Ok(WebsiteOutcome {
            response: html_error_response(
                StatusCode::FORBIDDEN,
                "AccessDenied",
                "Access Denied",
                is_head,
            ),
            bucket: target.bucket,
            key: target.key,
            error_code: Some("AccessDenied"),
        });
    }

    let secure_transport = req
        .extensions()
        .get::<crate::reactor::ConnectionInfo>()
        .is_some_and(|ci| ci.tls);
    let req_scheme = if secure_transport { "https" } else { "http" };

    match website_cfg {
        WebsiteConfig::RedirectAll(ref ra) => {
            match build_redirect_all_location(
                ra,
                req_scheme,
                &target.raw_website_path,
                target.query.as_deref(),
            ) {
                Ok(loc) => Ok(WebsiteOutcome {
                    response: redirect_response(
                        StatusCode::MOVED_PERMANENTLY,
                        &loc,
                        None,
                        None,
                        None,
                        is_head,
                    ),
                    bucket: target.bucket,
                    key: target.key,
                    error_code: None,
                }),
                Err(_) => Ok(WebsiteOutcome {
                    response: html_error_response(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "InternalError",
                        "Configured website redirect target is invalid.",
                        is_head,
                    ),
                    bucket: target.bucket,
                    key: target.key,
                    error_code: Some("InternalError"),
                }),
            }
        }
        WebsiteConfig::Hosting {
            ref index_document,
            ref error_document,
            ref routing_rules,
        } => {
            let src_ip_owned = req
                .extensions()
                .get::<RemoteAddr>()
                .map(|ra| ra.0.ip().to_string());
            let referer_owned = req
                .headers()
                .get("referer")
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned);
            let pmeta = WebsitePolicyMeta {
                secure_transport,
                source_ip: src_ip_owned.as_deref(),
                referer: referer_owned.as_deref(),
                now_epoch_secs: state.sample_clock().0 / 1_000_000_000,
            };

            // Phase 1: unconditional prefix RoutingRules (require public bucket policy or
            // public-read visibility and respect explicit bucket policy Deny).
            if let Some(rule) = match_pre_routing_rule(routing_rules, &target.key) {
                if !check_website_pre_route_access(
                    &state,
                    b_id,
                    &bucket_cfg,
                    &target.bucket,
                    &target.key,
                    &pmeta,
                ) {
                    return render_website_error(
                        state,
                        b_id,
                        &bucket_cfg,
                        &target,
                        req_scheme,
                        &pmeta,
                        routing_rules,
                        error_document.as_ref(),
                        StatusCode::FORBIDDEN,
                        "AccessDenied",
                        "Access Denied",
                        is_head,
                    )
                    .await;
                }
                match build_routing_rule_redirect(rule, &target, req_scheme) {
                    Ok((code, loc)) => {
                        let st = StatusCode::from_u16(code).unwrap_or(StatusCode::MOVED_PERMANENTLY);
                        return Ok(WebsiteOutcome {
                            response: redirect_response(st, &loc, None, None, None, is_head),
                            bucket: target.bucket,
                            key: target.key,
                            error_code: None,
                        });
                    }
                    Err(_) => {
                        return Ok(WebsiteOutcome {
                            response: html_error_response(
                                StatusCode::INTERNAL_SERVER_ERROR,
                                "InternalError",
                                "Configured website routing rule redirect target is invalid.",
                                is_head,
                            ),
                            bucket: target.bucket,
                            key: target.key,
                            error_code: Some("InternalError"),
                        });
                    }
                }
            }

            // Phase 2: IndexDocument & directory-slash resolution with strict fail-closed access checks.
            let resolved_key: String = if target.key.is_empty() && !target.had_trailing_slash {
                // Path-style `/<bucket>` (no trailing slash): redirect to `/<bucket>/` only if
                // `<index_suffix>` exists AND is publicly readable (no private existence oracle).
                match check_website_key_access(
                    &state,
                    b_id,
                    &bucket_cfg,
                    &target.bucket,
                    &index_document.suffix,
                    &pmeta,
                ) {
                    Ok(WebsiteKeyAccess::AllowedExists) => {
                        match build_trailing_slash_redirect(&target) {
                            Ok(loc) => {
                                return Ok(WebsiteOutcome {
                                    response: redirect_response(
                                        StatusCode::FOUND,
                                        &loc,
                                        None,
                                        None,
                                        None,
                                        is_head,
                                    ),
                                    bucket: target.bucket,
                                    key: target.key,
                                    error_code: None,
                                });
                            }
                            Err(_) => {
                                return Ok(WebsiteOutcome {
                                    response: html_error_response(
                                        StatusCode::BAD_REQUEST,
                                        "InvalidURI",
                                        "Malformed request path.",
                                        is_head,
                                    ),
                                    bucket: target.bucket,
                                    key: target.key,
                                    error_code: Some("InvalidURI"),
                                });
                            }
                        }
                    }
                    Ok(WebsiteKeyAccess::AllowedMissing) => {
                        return render_website_error(
                            state,
                            b_id,
                            &bucket_cfg,
                            &target,
                            req_scheme,
                            &pmeta,
                            routing_rules,
                            error_document.as_ref(),
                            StatusCode::NOT_FOUND,
                            "NoSuchKey",
                            "The specified key does not exist.",
                            is_head,
                        )
                        .await;
                    }
                    Ok(WebsiteKeyAccess::Denied { .. }) => {
                        return render_website_error(
                            state,
                            b_id,
                            &bucket_cfg,
                            &target,
                            req_scheme,
                            &pmeta,
                            routing_rules,
                            error_document.as_ref(),
                            StatusCode::FORBIDDEN,
                            "AccessDenied",
                            "Access Denied",
                            is_head,
                        )
                        .await;
                    }
                    Err(_) => {
                        return Ok(WebsiteOutcome {
                            response: html_error_response(
                                StatusCode::INTERNAL_SERVER_ERROR,
                                "InternalError",
                                "Failed to read object metadata.",
                                is_head,
                            ),
                            bucket: target.bucket,
                            key: target.key,
                            error_code: Some("InternalError"),
                        });
                    }
                }
            } else if target.had_trailing_slash {
                let candidate = if target.key.is_empty() {
                    index_document.suffix.clone()
                } else {
                    format!("{}{}", target.key, index_document.suffix)
                };
                if crate::names::validate_object_key(&candidate).is_err() {
                    return Ok(WebsiteOutcome {
                        response: html_error_response(
                            StatusCode::BAD_REQUEST,
                            "KeyTooLongError",
                            "Your key is too long.",
                            is_head,
                        ),
                        bucket: target.bucket,
                        key: target.key,
                        error_code: Some("KeyTooLongError"),
                    });
                }
                match check_website_key_access(
                    &state,
                    b_id,
                    &bucket_cfg,
                    &target.bucket,
                    &candidate,
                    &pmeta,
                ) {
                    Ok(WebsiteKeyAccess::AllowedExists) => candidate,
                    Ok(WebsiteKeyAccess::AllowedMissing) => {
                        return render_website_error(
                            state,
                            b_id,
                            &bucket_cfg,
                            &target,
                            req_scheme,
                            &pmeta,
                            routing_rules,
                            error_document.as_ref(),
                            StatusCode::NOT_FOUND,
                            "NoSuchKey",
                            "The specified key does not exist.",
                            is_head,
                        )
                        .await;
                    }
                    Ok(WebsiteKeyAccess::Denied { .. }) => {
                        return render_website_error(
                            state,
                            b_id,
                            &bucket_cfg,
                            &target,
                            req_scheme,
                            &pmeta,
                            routing_rules,
                            error_document.as_ref(),
                            StatusCode::FORBIDDEN,
                            "AccessDenied",
                            "Access Denied",
                            is_head,
                        )
                        .await;
                    }
                    Err(_) => {
                        return Ok(WebsiteOutcome {
                            response: html_error_response(
                                StatusCode::INTERNAL_SERVER_ERROR,
                                "InternalError",
                                "Failed to read object metadata.",
                                is_head,
                            ),
                            bucket: target.bucket,
                            key: target.key,
                            error_code: Some("InternalError"),
                        });
                    }
                }
            } else {
                // Non-empty key without trailing slash (`/dir` or `/file.js`):
                // 1. Check direct object first; if it exists, allow or deny directly.
                // 2. If direct object is absent, check `<key>/<index_suffix>`; if that exists
                //    AND is publicly readable, redirect 302 to `<path>/`; if it exists and is denied, 403.
                // 3. Otherwise use direct key access outcome: AllowedMissing -> 404, Denied -> 403.
                match check_website_key_access(
                    &state,
                    b_id,
                    &bucket_cfg,
                    &target.bucket,
                    &target.key,
                    &pmeta,
                ) {
                    Ok(WebsiteKeyAccess::AllowedExists) => target.key.clone(),
                    Ok(WebsiteKeyAccess::Denied { exists: true }) => {
                        return render_website_error(
                            state,
                            b_id,
                            &bucket_cfg,
                            &target,
                            req_scheme,
                            &pmeta,
                            routing_rules,
                            error_document.as_ref(),
                            StatusCode::FORBIDDEN,
                            "AccessDenied",
                            "Access Denied",
                            is_head,
                        )
                        .await;
                    }
                    Ok(direct_missing_outcome) => {
                        let dir_index = format!("{}/{}", target.key, index_document.suffix);
                        if crate::names::validate_object_key(&dir_index).is_ok() {
                            match check_website_key_access(
                                &state,
                                b_id,
                                &bucket_cfg,
                                &target.bucket,
                                &dir_index,
                                &pmeta,
                            ) {
                                Ok(WebsiteKeyAccess::AllowedExists) => {
                                    match build_trailing_slash_redirect(&target) {
                                        Ok(loc) => {
                                            return Ok(WebsiteOutcome {
                                                response: redirect_response(
                                                    StatusCode::FOUND,
                                                    &loc,
                                                    None,
                                                    None,
                                                    None,
                                                    is_head,
                                                ),
                                                bucket: target.bucket,
                                                key: target.key,
                                                error_code: None,
                                            });
                                        }
                                        Err(_) => {
                                            return Ok(WebsiteOutcome {
                                                response: html_error_response(
                                                    StatusCode::BAD_REQUEST,
                                                    "InvalidURI",
                                                    "Malformed request path.",
                                                    is_head,
                                                ),
                                                bucket: target.bucket,
                                                key: target.key,
                                                error_code: Some("InvalidURI"),
                                            });
                                        }
                                    }
                                }
                                Ok(WebsiteKeyAccess::Denied { .. }) => {
                                    return render_website_error(
                                        state,
                                        b_id,
                                        &bucket_cfg,
                                        &target,
                                        req_scheme,
                                        &pmeta,
                                        routing_rules,
                                        error_document.as_ref(),
                                        StatusCode::FORBIDDEN,
                                        "AccessDenied",
                                        "Access Denied",
                                        is_head,
                                    )
                                    .await;
                                }
                                Ok(_) => {}
                                Err(_) => {
                                    return Ok(WebsiteOutcome {
                                        response: html_error_response(
                                            StatusCode::INTERNAL_SERVER_ERROR,
                                            "InternalError",
                                            "Failed to read object metadata.",
                                            is_head,
                                        ),
                                        bucket: target.bucket,
                                        key: target.key,
                                        error_code: Some("InternalError"),
                                    });
                                }
                            }
                        }
                        let (st, code, msg) = match direct_missing_outcome {
                            WebsiteKeyAccess::AllowedMissing => (
                                StatusCode::NOT_FOUND,
                                "NoSuchKey",
                                "The specified key does not exist.",
                            ),
                            _ => (StatusCode::FORBIDDEN, "AccessDenied", "Access Denied"),
                        };
                        return render_website_error(
                            state,
                            b_id,
                            &bucket_cfg,
                            &target,
                            req_scheme,
                            &pmeta,
                            routing_rules,
                            error_document.as_ref(),
                            st,
                            code,
                            msg,
                            is_head,
                        )
                        .await;
                    }
                    Err(_) => {
                        return Ok(WebsiteOutcome {
                            response: html_error_response(
                                StatusCode::INTERNAL_SERVER_ERROR,
                                "InternalError",
                                "Failed to read object metadata.",
                                is_head,
                            ),
                            bucket: target.bucket,
                            key: target.key,
                            error_code: Some("InternalError"),
                        });
                    }
                }
            };

            // Phase 3: Object-level `x-amz-website-redirect-location` returns 301 + Location.
            match lookup_object_website_redirect(&state, b_id, &resolved_key) {
                Ok(Some(redir)) => {
                    return Ok(WebsiteOutcome {
                        response: redirect_response(
                            StatusCode::MOVED_PERMANENTLY,
                            &redir.location,
                            Some(&redir.location),
                            Some(&redir.etag),
                            redir.cache_control.as_deref(),
                            is_head,
                        ),
                        bucket: target.bucket,
                        key: resolved_key,
                        error_code: None,
                    });
                }
                Ok(None) => {}
                Err(_) => {
                    return Ok(WebsiteOutcome {
                        response: html_error_response(
                            StatusCode::INTERNAL_SERVER_ERROR,
                            "InternalError",
                            "Failed to read object attributes.",
                            is_head,
                        ),
                        bucket: target.bucket,
                        key: resolved_key,
                        error_code: Some("InternalError"),
                    });
                }
            }

            // Phase 4: Serve the object with sanitized read headers and empty query_map
            // (blocking `?versionId=`, `?partNumber=`, `?response-content-type=`, and SSE-C headers).
            let safe_headers = sanitize_website_read_headers(req.headers());
            let empty_query = HashMap::new();
            let allow_sendfile = !is_head
                && req.version() == hyper::Version::HTTP_11
                && req
                    .extensions()
                    .get::<crate::reactor::ConnectionInfo>()
                    .is_some_and(|ci| ci.sendfile_capable);
            let resp = object::get_or_head_object(
                Arc::clone(&state),
                b_id,
                &target.bucket,
                &resolved_key,
                &empty_query,
                &safe_headers,
                is_head,
                false,
                allow_sendfile,
            )
            .await?;

            if resp.status() == StatusCode::NOT_FOUND {
                return render_website_error(
                    state,
                    b_id,
                    &bucket_cfg,
                    &target,
                    req_scheme,
                    &pmeta,
                    routing_rules,
                    error_document.as_ref(),
                    StatusCode::NOT_FOUND,
                    "NoSuchKey",
                    "The specified key does not exist.",
                    is_head,
                )
                .await;
            }

            Ok(WebsiteOutcome {
                response: resp,
                bucket: target.bucket,
                key: resolved_key,
                error_code: None,
            })
        }
    }
}
