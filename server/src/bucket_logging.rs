//! #153: the plain S3 server access logging setting, `<BucketLoggingStatus>`. Stored as
//! canonical XML in the bucket's `logging` config record (`ConfigKind::Logging`, `FORMAT.md`);
//! no log objects are delivered yet (owner decision on #153, option A).

use crate::xml::xml_escape;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TargetGrant {
    /// `CanonicalUser` (by `ID`), `AmazonCustomerByEmail` (by `EmailAddress`) or `Group` (by `URI`).
    pub grantee_type: String,
    pub grantee: String,
    pub permission: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KeyFormat {
    Simple,
    /// `EventTime` or `DeliveryTime`.
    Partitioned(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoggingEnabled {
    pub target_bucket: String,
    pub target_prefix: String,
    pub target_grants: Vec<TargetGrant>,
    pub key_format: Option<KeyFormat>,
}

pub const S3_XMLNS: &str = "http://s3.amazonaws.com/doc/2006-03-01/";

/// Parses a `PutBucketLogging` body: `Ok(None)` disables logging (no `LoggingEnabled`);
/// `Err(why)` is answered `400 MalformedXML`. Elements S3 does not define (Ceph's `LoggingType`,
/// `ObjectRollTime`, `RecordsBatchSize`, `Filter`) are refused.
pub fn parse_bucket_logging_status(xml: &str) -> Result<Option<LoggingEnabled>, &'static str> {
    use quick_xml::events::Event;
    use quick_xml::reader::Reader;

    let mut reader = Reader::from_str(xml);
    let mut path: Vec<String> = Vec::new();
    let mut saw_root = false;
    let mut enabled = false;
    let mut target_bucket: Option<String> = None;
    let mut target_prefix: Option<String> = None;
    let mut grants: Vec<TargetGrant> = Vec::new();
    let mut grant: Option<(Option<String>, Option<String>, Option<String>)> = None;
    let mut key_format: Option<KeyFormat> = None;
    let mut text = String::new();

    loop {
        let (name, is_empty) = match reader.read_event() {
            Ok(Event::Start(e)) => (String::from_utf8_lossy(e.local_name().as_ref()).into_owned(), false),
            Ok(Event::Empty(e)) => (String::from_utf8_lossy(e.local_name().as_ref()).into_owned(), true),
            Ok(Event::Text(t)) => {
                text.push_str(&t.as_ref());
                continue;
            }
            Ok(Event::GeneralRef(e)) => {
                crate::request_xml::append_xml_general_ref(&mut text, &e).map_err(|()| "invalid entity")?;
                continue;
            }
            Ok(Event::CData(c)) => {
                text.push_str(std::str::from_utf8(&c).map_err(|_| "invalid text")?);
                continue;
            }
            Ok(Event::End(_)) => {
                let Some(name) = path.pop() else { return Err("unbalanced XML") };
                let parent: Vec<&str> = path.iter().map(String::as_str).collect();
                close(&name, &parent, &mut text, &mut target_bucket, &mut target_prefix, &mut grant, &mut grants, &mut key_format)?;
                continue;
            }
            Ok(Event::Eof) => break,
            Ok(Event::Decl(_)) | Ok(Event::Comment(_)) | Ok(Event::PI(_)) | Ok(Event::DocType(_)) => continue,
            Ok(_) => continue,
            Err(_) => return Err("not well-formed XML"),
        };
        text.clear();
        let parent: Vec<&str> = path.iter().map(String::as_str).collect();
        let known = match (parent.as_slice(), name.as_str()) {
            ([], "BucketLoggingStatus") => {
                if saw_root {
                    return Err("more than one root element");
                }
                saw_root = true;
                true
            }
            (["BucketLoggingStatus"], "LoggingEnabled") => {
                if enabled {
                    return Err("duplicate LoggingEnabled");
                }
                enabled = true;
                true
            }
            (["BucketLoggingStatus", "LoggingEnabled"], "TargetBucket" | "TargetPrefix" | "TargetGrants" | "TargetObjectKeyFormat") => true,
            (["BucketLoggingStatus", "LoggingEnabled", "TargetGrants"], "Grant") => {
                grant = Some((None, None, None));
                true
            }
            (["BucketLoggingStatus", "LoggingEnabled", "TargetGrants", "Grant"], "Grantee" | "Permission") => true,
            (["BucketLoggingStatus", "LoggingEnabled", "TargetGrants", "Grant", "Grantee"], "ID" | "EmailAddress" | "URI" | "DisplayName") => true,
            (["BucketLoggingStatus", "LoggingEnabled", "TargetObjectKeyFormat"], "SimplePrefix") => {
                if key_format.is_some() {
                    return Err("more than one key format");
                }
                key_format = Some(KeyFormat::Simple);
                true
            }
            (["BucketLoggingStatus", "LoggingEnabled", "TargetObjectKeyFormat"], "PartitionedPrefix") => {
                if key_format.is_some() {
                    return Err("more than one key format");
                }
                key_format = Some(KeyFormat::Partitioned(String::new()));
                true
            }
            (["BucketLoggingStatus", "LoggingEnabled", "TargetObjectKeyFormat", "PartitionedPrefix"], "PartitionDateSource") => true,
            _ => false,
        };
        if !known {
            return Err("unexpected element in BucketLoggingStatus");
        }
        if is_empty {
            let parent: Vec<&str> = path.iter().map(String::as_str).collect();
            close(&name, &parent, &mut text, &mut target_bucket, &mut target_prefix, &mut grant, &mut grants, &mut key_format)?;
        } else {
            path.push(name);
        }
    }
    if !saw_root {
        return Err("root element must be BucketLoggingStatus");
    }
    if !path.is_empty() {
        return Err("unbalanced XML");
    }
    if !enabled {
        return Ok(None);
    }
    let target_bucket = target_bucket.filter(|b| !b.is_empty()).ok_or("LoggingEnabled needs a TargetBucket")?;
    if let Some(KeyFormat::Partitioned(src)) = &key_format {
        if !src.is_empty() && src != "EventTime" && src != "DeliveryTime" {
            return Err("PartitionDateSource must be EventTime or DeliveryTime");
        }
    }
    Ok(Some(LoggingEnabled {
        target_bucket,
        target_prefix: target_prefix.unwrap_or_default(),
        target_grants: grants,
        key_format,
    }))
}

#[allow(clippy::too_many_arguments)]
fn close(
    name: &str,
    parent: &[&str],
    text: &mut String,
    target_bucket: &mut Option<String>,
    target_prefix: &mut Option<String>,
    grant: &mut Option<(Option<String>, Option<String>, Option<String>)>,
    grants: &mut Vec<TargetGrant>,
    key_format: &mut Option<KeyFormat>,
) -> Result<(), &'static str> {
    let value = std::mem::take(text).trim().to_string();
    match (parent, name) {
        (["BucketLoggingStatus", "LoggingEnabled"], "TargetBucket") => {
            if target_bucket.replace(value).is_some() {
                return Err("duplicate TargetBucket");
            }
        }
        (["BucketLoggingStatus", "LoggingEnabled"], "TargetPrefix") => {
            if target_prefix.replace(value).is_some() {
                return Err("duplicate TargetPrefix");
            }
        }
        (["BucketLoggingStatus", "LoggingEnabled", "TargetGrants", "Grant", "Grantee"], field @ ("ID" | "EmailAddress" | "URI")) => {
            let g = grant.as_mut().ok_or("Grantee outside Grant")?;
            let kind = match field {
                "ID" => "CanonicalUser",
                "EmailAddress" => "AmazonCustomerByEmail",
                _ => "Group",
            };
            if g.0.is_some() {
                return Err("a Grantee names one grantee");
            }
            g.0 = Some(kind.to_string());
            g.1 = Some(value);
        }
        (["BucketLoggingStatus", "LoggingEnabled", "TargetGrants", "Grant"], "Permission") => {
            let g = grant.as_mut().ok_or("Permission outside Grant")?;
            if !matches!(value.as_str(), "FULL_CONTROL" | "READ" | "WRITE") {
                return Err("Permission must be FULL_CONTROL, READ or WRITE");
            }
            g.2 = Some(value);
        }
        (["BucketLoggingStatus", "LoggingEnabled", "TargetGrants"], "Grant") => {
            let (Some(kind), Some(who), Some(perm)) = grant.take().ok_or("unbalanced Grant")? else {
                return Err("a Grant needs a Grantee and a Permission");
            };
            grants.push(TargetGrant { grantee_type: kind, grantee: who, permission: perm });
        }
        (["BucketLoggingStatus", "LoggingEnabled", "TargetObjectKeyFormat", "PartitionedPrefix"], "PartitionDateSource") => {
            if let Some(KeyFormat::Partitioned(src)) = key_format {
                *src = value;
            }
        }
        _ => {}
    }
    Ok(())
}

/// The canonical XML stored and returned by `GetBucketLogging`; `None` renders the empty
/// status S3 returns when logging is off.
pub fn bucket_logging_status_xml(cfg: Option<&LoggingEnabled>) -> String {
    let mut out = String::from("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n");
    let Some(cfg) = cfg else {
        out.push_str(&format!("<BucketLoggingStatus xmlns=\"{}\"/>", S3_XMLNS));
        return out;
    };
    out.push_str(&format!("<BucketLoggingStatus xmlns=\"{}\"><LoggingEnabled>", S3_XMLNS));
    out.push_str(&format!("<TargetBucket>{}</TargetBucket>", xml_escape(&cfg.target_bucket)));
    out.push_str(&format!("<TargetPrefix>{}</TargetPrefix>", xml_escape(&cfg.target_prefix)));
    if !cfg.target_grants.is_empty() {
        out.push_str("<TargetGrants>");
        for g in &cfg.target_grants {
            let field = match g.grantee_type.as_str() {
                "CanonicalUser" => "ID",
                "AmazonCustomerByEmail" => "EmailAddress",
                _ => "URI",
            };
            out.push_str(&format!(
                "<Grant><Grantee xmlns:xsi=\"http://www.w3.org/2001/XMLSchema-instance\" xsi:type=\"{}\"><{f}>{}</{f}></Grantee><Permission>{}</Permission></Grant>",
                g.grantee_type,
                xml_escape(&g.grantee),
                g.permission,
                f = field
            ));
        }
        out.push_str("</TargetGrants>");
    }
    match &cfg.key_format {
        None => {}
        Some(KeyFormat::Simple) => out.push_str("<TargetObjectKeyFormat><SimplePrefix/></TargetObjectKeyFormat>"),
        Some(KeyFormat::Partitioned(src)) if src.is_empty() => {
            out.push_str("<TargetObjectKeyFormat><PartitionedPrefix/></TargetObjectKeyFormat>")
        }
        Some(KeyFormat::Partitioned(src)) => out.push_str(&format!(
            "<TargetObjectKeyFormat><PartitionedPrefix><PartitionDateSource>{}</PartitionDateSource></PartitionedPrefix></TargetObjectKeyFormat>",
            src
        )),
    }
    out.push_str("</LoggingEnabled></BucketLoggingStatus>");
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    const NS: &str = "xmlns=\"http://doc.s3.amazonaws.com/2006-03-01\"";

    #[test]
    fn enabled_round_trips_through_the_canonical_form() {
        let body = format!(
            "<BucketLoggingStatus {}><LoggingEnabled><TargetBucket>logs-bkt</TargetBucket><TargetPrefix>log/</TargetPrefix>\
             <TargetGrants><Grant><Grantee xmlns:xsi=\"http://www.w3.org/2001/XMLSchema-instance\" xsi:type=\"Group\"><URI>http://acs.amazonaws.com/groups/global/AllUsers</URI></Grantee><Permission>READ</Permission></Grant></TargetGrants>\
             <TargetObjectKeyFormat><PartitionedPrefix><PartitionDateSource>EventTime</PartitionDateSource></PartitionedPrefix></TargetObjectKeyFormat>\
             </LoggingEnabled></BucketLoggingStatus>",
            NS
        );
        let cfg = parse_bucket_logging_status(&body).unwrap().unwrap();
        assert_eq!(cfg.target_bucket, "logs-bkt");
        assert_eq!(cfg.target_prefix, "log/");
        assert_eq!(cfg.target_grants.len(), 1);
        assert_eq!(cfg.key_format, Some(KeyFormat::Partitioned("EventTime".into())));
        let canonical = bucket_logging_status_xml(Some(&cfg));
        assert_eq!(parse_bucket_logging_status(&canonical).unwrap().unwrap(), cfg);
    }

    #[test]
    fn an_empty_status_disables_logging() {
        for body in [
            format!("<BucketLoggingStatus {}/>", NS),
            format!("<BucketLoggingStatus {}></BucketLoggingStatus>", NS),
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?><BucketLoggingStatus/>".to_string(),
        ] {
            assert_eq!(parse_bucket_logging_status(&body), Ok(None), "{}", body);
        }
        let empty = bucket_logging_status_xml(None);
        assert_eq!(parse_bucket_logging_status(&empty), Ok(None));
        assert!(!empty.contains("LoggingEnabled"));
    }

    #[test]
    fn ceph_extensions_and_bad_documents_are_refused() {
        for inner in [
            "<LoggingEnabled><TargetBucket>b</TargetBucket><TargetPrefix>p</TargetPrefix><LoggingType>Journal</LoggingType></LoggingEnabled>",
            "<LoggingEnabled><TargetBucket>b</TargetBucket><ObjectRollTime>5</ObjectRollTime></LoggingEnabled>",
            "<LoggingEnabled><TargetBucket>b</TargetBucket><RecordsBatchSize>5</RecordsBatchSize></LoggingEnabled>",
            "<LoggingEnabled><TargetBucket>b</TargetBucket><Filter/></LoggingEnabled>",
            "<LoggingEnabled><TargetPrefix>p</TargetPrefix></LoggingEnabled>",
            "<LoggingEnabled><TargetBucket></TargetBucket></LoggingEnabled>",
            "<LoggingEnabled><TargetBucket>b</TargetBucket><TargetBucket>c</TargetBucket></LoggingEnabled>",
            "<LoggingEnabled><TargetBucket>b</TargetBucket></LoggingEnabled><LoggingEnabled><TargetBucket>b</TargetBucket></LoggingEnabled>",
            "<LoggingEnabled><TargetBucket>b</TargetBucket><TargetGrants><Grant><Permission>READ</Permission></Grant></TargetGrants></LoggingEnabled>",
            "<LoggingEnabled><TargetBucket>b</TargetBucket><TargetGrants><Grant><Grantee><ID>x</ID></Grantee><Permission>OWN</Permission></Grant></TargetGrants></LoggingEnabled>",
            "<LoggingEnabled><TargetBucket>b</TargetBucket><TargetObjectKeyFormat><PartitionedPrefix><PartitionDateSource>Noon</PartitionDateSource></PartitionedPrefix></TargetObjectKeyFormat></LoggingEnabled>",
        ] {
            let body = format!("<BucketLoggingStatus {}>{}</BucketLoggingStatus>", NS, inner);
            assert!(parse_bucket_logging_status(&body).is_err(), "{}", inner);
        }
        for body in ["", "<LoggingStatus/>", "<BucketLoggingStatus>", "not xml", "<BucketLoggingStatus/><BucketLoggingStatus/>"] {
            assert!(parse_bucket_logging_status(body).is_err(), "{:?}", body);
        }
    }

    #[test]
    fn names_with_markup_are_escaped_in_the_canonical_form() {
        let cfg = LoggingEnabled {
            target_bucket: "b".into(),
            target_prefix: "a&b<c>/".into(),
            target_grants: vec![],
            key_format: Some(KeyFormat::Simple),
        };
        let xml = bucket_logging_status_xml(Some(&cfg));
        assert!(xml.contains("<TargetPrefix>a&amp;b&lt;c&gt;/</TargetPrefix>"), "{}", xml);
        assert_eq!(parse_bucket_logging_status(&xml).unwrap().unwrap(), cfg);
    }
}
