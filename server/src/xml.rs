//! awan-storage/server/src/xml.rs
//! S3 XML Serialization for Service, Bucket, Object, Batch and Error responses
//! Reference: awan-storage/API_SPECIFICATION.md Section 2 and awan-storage/EDGE_CASES_AND_CONTRACTS.md Section 3

/// `xml_escape` for text that must read back exactly from a parser that trims whitespace
/// around element text (ours does): tabs, newlines and carriage returns anywhere, and spaces
/// at either end, are written as character references, which are decoded after the trim.
/// Without this a lifecycle rule id ending in a newline came back without it (found by the
/// `lifecycle_xml` fuzz target, 2026-11-14).
pub fn xml_escape_exact(s: &str) -> String {
    let lead = s.len() - s.trim_start_matches(' ').len();
    let trail = if lead == s.len() { 0 } else { s.len() - s.trim_end_matches(' ').len() };
    let mut out = String::with_capacity(s.len() + 8);
    out.push_str(&"&#32;".repeat(lead));
    for c in s[lead..s.len() - trail].chars() {
        match c {
            '\t' => out.push_str("&#9;"),
            '\n' => out.push_str("&#10;"),
            '\r' => out.push_str("&#13;"),
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&apos;"),
            _ => out.push(c),
        }
    }
    out.push_str(&"&#32;".repeat(trail));
    out
}

pub fn xml_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&apos;"),
            _ => out.push(c),
        }
    }
    out
}

/// `request_id` is used only outside a request; inside one, the request's own ID is written.
pub fn s3_error_xml(code: &str, message: &str, resource: &str, request_id: &str) -> String {
    crate::request_log::note_error_code(code);
    let current = crate::request_log::current_request_id();
    let request_id = current.as_deref().unwrap_or(request_id);
    format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
        <Error>\n  \
          <Code>{}</Code>\n  \
          <Message>{}</Message>\n  \
          <Resource>{}</Resource>\n  \
          <RequestId>{}</RequestId>\n\
        </Error>",
        xml_escape(code),
        xml_escape(message),
        xml_escape(resource),
        xml_escape(request_id)
    )
}

pub fn list_buckets_xml(
    buckets: &[(&str, &str)],
    prefix: Option<&str>,
    continuation_token: Option<&str>,
    owner_id: &str,
    owner_display_name: &str,
    request_id: &str,
) -> String {
    let mut out = format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
        <ListAllMyBucketsResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\n  \
          <Owner>\n    \
            <ID>{}</ID>\n    \
            <DisplayName>{}</DisplayName>\n  \
          </Owner>\n  \
          <Buckets>\n",
        xml_escape(owner_id),
        xml_escape(owner_display_name)
    );
    for (name, created_at) in buckets {
        out.push_str("    <Bucket>\n");
        out.push_str(&format!("      <Name>{}</Name>\n", xml_escape(name)));
        out.push_str(&format!("      <CreationDate>{}</CreationDate>\n", created_at));
        out.push_str("    </Bucket>\n");
    }
    out.push_str("  </Buckets>\n");
    if let Some(token) = continuation_token {
        out.push_str(&format!("  <ContinuationToken>{}</ContinuationToken>\n", xml_escape(token)));
    }
    if let Some(pfx) = prefix {
        out.push_str(&format!("  <Prefix>{}</Prefix>\n", xml_escape(pfx)));
    }
    out.push_str("</ListAllMyBucketsResult>");
    let _ = request_id;
    out
}

pub fn location_constraint_xml(region: &str) -> String {
    format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
        <LocationConstraint xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">{}</LocationConstraint>",
        xml_escape(region)
    )
}

pub struct S3ObjectEntry<'a> {
    pub key: &'a str,
    pub last_modified: &'a str,
    pub etag: &'a str,
    pub size: u64,
    pub owner_id: &'a str,
    pub owner_display_name: &'a str,
}

/// ListObjectVersions for a bucket without versioning: each object is its only version, id
/// "null", as S3 answers for unversioned buckets (#31). Versioned buckets come with #31.
pub fn list_object_versions_xml(bucket: &str, prefix: &str, key_marker: &str, max_keys: u32, is_truncated: bool, contents: &[S3ObjectEntry]) -> String {
    let mut out = format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
        <ListVersionsResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\n  \
          <Name>{}</Name>\n  <Prefix>{}</Prefix>\n  <KeyMarker>{}</KeyMarker>\n  <VersionIdMarker></VersionIdMarker>\n  \
          <MaxKeys>{}</MaxKeys>\n  <IsTruncated>{}</IsTruncated>\n",
        xml_escape(bucket),
        xml_escape(prefix),
        xml_escape(key_marker),
        max_keys,
        is_truncated
    );
    for obj in contents {
        out.push_str("  <Version>\n");
        out.push_str(&format!("    <Key>{}</Key>\n", xml_escape(obj.key)));
        out.push_str("    <VersionId>null</VersionId>\n    <IsLatest>true</IsLatest>\n");
        out.push_str(&format!("    <LastModified>{}</LastModified>\n", obj.last_modified));
        out.push_str(&format!("    <ETag>\"{}\"</ETag>\n", obj.etag));
        out.push_str(&format!("    <Size>{}</Size>\n", obj.size));
        out.push_str("    <StorageClass>STANDARD</StorageClass>\n");
        out.push_str(&format!(
            "    <Owner><ID>{}</ID><DisplayName>{}</DisplayName></Owner>\n",
            xml_escape(obj.owner_id),
            xml_escape(obj.owner_display_name)
        ));
        out.push_str("  </Version>\n");
    }
    out.push_str("</ListVersionsResult>");
    out
}

/// One entry of a ListObjectVersions answer (#31).
pub struct VersionListing {
    pub key: String,
    pub version_id: String,
    pub latest: bool,
    pub marker: bool,
    pub last_modified: String,
    pub etag: String,
    pub size: u64,
    pub owner_id: String,
    pub owner_display_name: String,
}

/// Parameters for `list_versions_xml`.
pub struct ListVersionsParams<'a> {
    pub bucket: &'a str,
    pub prefix: &'a str,
    pub delimiter: &'a str,
    pub key_marker: &'a str,
    pub version_id_marker: &'a str,
    pub max_keys: u32,
    pub truncated: bool,
    pub next_key_marker: Option<&'a str>,
    pub next_version_id_marker: Option<&'a str>,
    pub url: bool,
    pub entries: &'a [VersionListing],
    pub common_prefixes: &'a [&'a str],
}

/// ListObjectVersions with real version ids, delete markers, and common prefixes (#31, #113).
/// Keys and prefixes are already url-encoded when the request asked for it.
pub fn list_versions_xml(p: &ListVersionsParams<'_>) -> String {
    let mut out = format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
        <ListVersionsResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\n  \
          <Name>{}</Name>\n  <Prefix>{}</Prefix>\n  <KeyMarker>{}</KeyMarker>\n  <VersionIdMarker>{}</VersionIdMarker>\n  \
          <MaxKeys>{}</MaxKeys>\n  <IsTruncated>{}</IsTruncated>\n",
        xml_escape(p.bucket),
        xml_escape(p.prefix),
        xml_escape(p.key_marker),
        xml_escape(p.version_id_marker),
        p.max_keys,
        p.truncated
    );
    if !p.delimiter.is_empty() {
        out.push_str(&format!("  <Delimiter>{}</Delimiter>\n", xml_escape(p.delimiter)));
    }
    if p.url {
        out.push_str("  <EncodingType>url</EncodingType>\n");
    }
    if let Some(n) = p.next_key_marker {
        out.push_str(&format!("  <NextKeyMarker>{}</NextKeyMarker>\n", xml_escape(n)));
    }
    if let Some(nv) = p.next_version_id_marker {
        out.push_str(&format!("  <NextVersionIdMarker>{}</NextVersionIdMarker>\n", xml_escape(nv)));
    }
    for e in p.entries {
        let tag = if e.marker { "DeleteMarker" } else { "Version" };
        out.push_str(&format!("  <{}>\n", tag));
        out.push_str(&format!("    <Key>{}</Key>\n", xml_escape(&e.key)));
        out.push_str(&format!("    <VersionId>{}</VersionId>\n", xml_escape(&e.version_id)));
        out.push_str(&format!("    <IsLatest>{}</IsLatest>\n", e.latest));
        out.push_str(&format!("    <LastModified>{}</LastModified>\n", e.last_modified));
        if !e.marker {
            out.push_str(&format!("    <ETag>\"{}\"</ETag>\n", e.etag));
            out.push_str(&format!("    <Size>{}</Size>\n", e.size));
            out.push_str("    <StorageClass>STANDARD</StorageClass>\n");
        }
        out.push_str(&format!(
            "    <Owner><ID>{}</ID><DisplayName>{}</DisplayName></Owner>\n",
            xml_escape(&e.owner_id),
            xml_escape(&e.owner_display_name)
        ));
        out.push_str(&format!("  </{}>\n", tag));
    }
    for cp in p.common_prefixes {
        out.push_str(&format!(
            "  <CommonPrefixes>\n    <Prefix>{}</Prefix>\n  </CommonPrefixes>\n",
            xml_escape(cp)
        ));
    }
    out.push_str("</ListVersionsResult>");
    out
}

/// Everything a ListObjectsV2 answer carries.
pub struct ListV2<'a> {
    pub bucket: &'a str,
    pub prefix: &'a str,
    pub delimiter: &'a str,
    pub start_after: &'a str,
    pub continuation_token: Option<&'a str>,
    pub max_keys: u32,
    pub truncated: bool,
    pub next_token: Option<&'a str>,
    pub encoding_url: bool,
    pub fetch_owner: bool,
    pub contents: &'a [S3ObjectEntry<'a>],
    pub prefixes: &'a [&'a str],
}

fn contents_and_prefixes(out: &mut String, contents: &[S3ObjectEntry], prefixes: &[&str], include_owner: bool) {
    for obj in contents {
        out.push_str("  <Contents>\n");
        out.push_str(&format!("    <Key>{}</Key>\n", xml_escape(obj.key)));
        out.push_str(&format!("    <LastModified>{}</LastModified>\n", obj.last_modified));
        out.push_str(&format!("    <ETag>\"{}\"</ETag>\n", obj.etag));
        out.push_str(&format!("    <Size>{}</Size>\n", obj.size));
        if include_owner {
            out.push_str(&format!(
            "    <Owner><ID>{}</ID><DisplayName>{}</DisplayName></Owner>\n",
            xml_escape(obj.owner_id),
            xml_escape(obj.owner_display_name)
        ));
        }
        out.push_str("    <StorageClass>STANDARD</StorageClass>\n");
        out.push_str("  </Contents>\n");
    }
    for cp in prefixes {
        out.push_str(&format!("  <CommonPrefixes>\n    <Prefix>{}</Prefix>\n  </CommonPrefixes>\n", xml_escape(cp)));
    }
}

pub fn list_objects_v2_xml_full(l: &ListV2) -> String {
    let mut out = format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\n  <Name>{}</Name>\n  <Prefix>{}</Prefix>\n",
        xml_escape(l.bucket),
        xml_escape(l.prefix)
    );
    if !l.delimiter.is_empty() {
        out.push_str(&format!("  <Delimiter>{}</Delimiter>\n", xml_escape(l.delimiter)));
    }
    if !l.start_after.is_empty() {
        out.push_str(&format!("  <StartAfter>{}</StartAfter>\n", xml_escape(l.start_after)));
    }
    if let Some(t) = l.continuation_token {
        out.push_str(&format!("  <ContinuationToken>{}</ContinuationToken>\n", xml_escape(t)));
    }
    if l.encoding_url {
        out.push_str("  <EncodingType>url</EncodingType>\n");
    }
    out.push_str(&format!(
        "  <MaxKeys>{}</MaxKeys>\n  <KeyCount>{}</KeyCount>\n  <IsTruncated>{}</IsTruncated>\n",
        l.max_keys,
        l.contents.len() + l.prefixes.len(),
        l.truncated
    ));
    if let Some(t) = l.next_token {
        out.push_str(&format!("  <NextContinuationToken>{}</NextContinuationToken>\n", xml_escape(t)));
    }
    contents_and_prefixes(&mut out, l.contents, l.prefixes, l.fetch_owner);
    out.push_str("</ListBucketResult>");
    out
}

/// ListObjects version 1 (no list-type=2): Marker and NextMarker instead of tokens.
#[allow(clippy::too_many_arguments)]
pub fn list_objects_v1_xml(
    bucket: &str,
    prefix: &str,
    delimiter: &str,
    marker: &str,
    max_keys: u32,
    truncated: bool,
    next_marker: Option<&str>,
    encoding_url: bool,
    contents: &[S3ObjectEntry],
    prefixes: &[&str],
) -> String {
    let mut out = format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\n  <Name>{}</Name>\n  <Prefix>{}</Prefix>\n  <Marker>{}</Marker>\n  <MaxKeys>{}</MaxKeys>\n",
        xml_escape(bucket),
        xml_escape(prefix),
        xml_escape(marker),
        max_keys
    );
    if !delimiter.is_empty() {
        out.push_str(&format!("  <Delimiter>{}</Delimiter>\n", xml_escape(delimiter)));
    }
    if encoding_url {
        out.push_str("  <EncodingType>url</EncodingType>\n");
    }
    out.push_str(&format!("  <IsTruncated>{}</IsTruncated>\n", truncated));
    if let Some(m) = next_marker {
        out.push_str(&format!("  <NextMarker>{}</NextMarker>\n", xml_escape(m)));
    }
    contents_and_prefixes(&mut out, contents, prefixes, true);
    out.push_str("</ListBucketResult>");
    out
}

#[allow(clippy::too_many_arguments)] // Preserves existing API/handler parameter list without behavior change
pub fn list_objects_v2_xml(
    bucket: &str,
    prefix: &str,
    start_after: &str,
    max_keys: u32,
    is_truncated: bool,
    next_continuation_token: Option<&str>,
    contents: &[S3ObjectEntry],
    common_prefixes: &[&str],
) -> String {
    let mut out = format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
        <ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\n  \
          <Name>{}</Name>\n  \
          <Prefix>{}</Prefix>\n  \
          <StartAfter>{}</StartAfter>\n  \
          <MaxKeys>{}</MaxKeys>\n  \
          <KeyCount>{}</KeyCount>\n  \
          <IsTruncated>{}</IsTruncated>\n",
        xml_escape(bucket),
        xml_escape(prefix),
        xml_escape(start_after),
        max_keys,
        contents.len() + common_prefixes.len(),
        is_truncated
    );

    if let Some(token) = next_continuation_token {
        out.push_str(&format!("  <NextContinuationToken>{}</NextContinuationToken>\n", xml_escape(token)));
    }

    for obj in contents {
        out.push_str("  <Contents>\n");
        out.push_str(&format!("    <Key>{}</Key>\n", xml_escape(obj.key)));
        out.push_str(&format!("    <LastModified>{}</LastModified>\n", obj.last_modified));
        out.push_str(&format!("    <ETag>\"{}\"</ETag>\n", obj.etag));
        out.push_str(&format!("    <Size>{}</Size>\n", obj.size));
        out.push_str("    <StorageClass>STANDARD</StorageClass>\n");
        out.push_str("  </Contents>\n");
    }

    for cp in common_prefixes {
        out.push_str("  <CommonPrefixes>\n");
        out.push_str(&format!("    <Prefix>{}</Prefix>\n", xml_escape(cp)));
        out.push_str("  </CommonPrefixes>\n");
    }

    out.push_str("</ListBucketResult>");
    out
}

pub struct DeleteItemResult<'a> {
    pub key: &'a str,
    pub version_id: Option<&'a str>,
    pub delete_marker: bool,
    pub delete_marker_version_id: Option<&'a str>,
}

pub struct DeleteErrorItem<'a> {
    pub key: &'a str,
    pub version_id: Option<&'a str>,
    pub code: &'a str,
    pub message: &'a str,
}

pub fn delete_objects_result_xml(
    deleted: &[DeleteItemResult],
    errors: &[DeleteErrorItem],
) -> String {
    let mut out = String::from(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
        <DeleteResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\n"
    );
    for item in deleted {
        out.push_str("  <Deleted>\n");
        out.push_str(&format!("    <Key>{}</Key>\n", xml_escape(item.key)));
        if let Some(v) = item.version_id {
            out.push_str(&format!("    <VersionId>{}</VersionId>\n", xml_escape(v)));
        }
        if item.delete_marker {
            out.push_str("    <DeleteMarker>true</DeleteMarker>\n");
        }
        if let Some(dm_vid) = item.delete_marker_version_id {
            out.push_str(&format!("    <DeleteMarkerVersionId>{}</DeleteMarkerVersionId>\n", xml_escape(dm_vid)));
        }
        out.push_str("  </Deleted>\n");
    }
    for err in errors {
        out.push_str("  <Error>\n");
        out.push_str(&format!("    <Key>{}</Key>\n", xml_escape(err.key)));
        if let Some(v) = err.version_id {
            out.push_str(&format!("    <VersionId>{}</VersionId>\n", xml_escape(v)));
        }
        out.push_str(&format!("    <Code>{}</Code>\n", xml_escape(err.code)));
        out.push_str(&format!("    <Message>{}</Message>\n", xml_escape(err.message)));
        out.push_str("  </Error>\n");
    }
    out.push_str("</DeleteResult>");
    out
}

pub fn copy_object_result_xml(etag: &str, last_modified: &str) -> String {
    format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
        <CopyObjectResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\n  \
          <LastModified>{}</LastModified>\n  \
          <ETag>\"{}\"</ETag>\n\
        </CopyObjectResult>",
        last_modified,
        etag
    )
}
