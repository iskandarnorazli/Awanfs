//! S3 bucket static website configuration (`?website`) parsing, validation, and XML rendering (#801).

use crate::fsm::Refusal;
use crate::xml::xml_escape_exact;

/// Maximum number of `<RoutingRule>` entries allowed by S3 in a `<WebsiteConfiguration>`.
pub const MAX_ROUTING_RULES: usize = 50;

/// Protocol allowed in `<RedirectAllRequestsTo>` and `<Redirect>`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WebsiteProtocol {
    Http,
    Https,
}

impl WebsiteProtocol {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Http => "http",
            Self::Https => "https",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "http" => Some(Self::Http),
            "https" => Some(Self::Https),
            _ => None,
        }
    }
}

/// `<RedirectAllRequestsTo>` configuration.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RedirectAllRequestsTo {
    pub host_name: String,
    pub protocol: Option<WebsiteProtocol>,
}

/// `<IndexDocument>` configuration.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IndexDocument {
    pub suffix: String,
}

/// `<ErrorDocument>` configuration.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ErrorDocument {
    pub key: String,
}

/// `<Condition>` inside a `<RoutingRule>`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RoutingCondition {
    pub http_error_code_returned_equals: Option<u16>,
    pub key_prefix_equals: Option<String>,
}

/// `<Redirect>` inside a `<RoutingRule>`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RoutingRedirect {
    pub host_name: Option<String>,
    pub http_redirect_code: Option<u16>,
    pub protocol: Option<WebsiteProtocol>,
    pub replace_key_prefix_with: Option<String>,
    pub replace_key_with: Option<String>,
}

/// A single `<RoutingRule>` entry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RoutingRule {
    pub condition: Option<RoutingCondition>,
    pub redirect: RoutingRedirect,
}

/// Validated S3 `<WebsiteConfiguration>`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WebsiteConfig {
    RedirectAll(RedirectAllRequestsTo),
    Hosting {
        index_document: IndexDocument,
        error_document: Option<ErrorDocument>,
        routing_rules: Vec<RoutingRule>,
    },
}

const fn malformed_xml(why: &'static str) -> Refusal {
    Refusal {
        code: "MalformedXML",
        status: 400,
        why,
    }
}

const fn invalid_argument(why: &'static str) -> Refusal {
    Refusal {
        code: "InvalidArgument",
        status: 400,
        why,
    }
}

#[derive(Default)]
struct ConditionDraft {
    http_error_code: Option<String>,
    key_prefix: Option<String>,
}

#[derive(Default)]
struct RedirectDraft {
    host_name: Option<String>,
    http_redirect_code: Option<String>,
    protocol: Option<String>,
    replace_key_prefix_with: Option<String>,
    replace_key_with: Option<String>,
}

#[derive(Default)]
struct RuleDraft {
    condition: Option<ConditionDraft>,
    redirect: Option<RedirectDraft>,
}

#[derive(Default)]
struct RedirectAllDraft {
    host_name: Option<String>,
    protocol: Option<String>,
}

#[derive(Default)]
struct IndexDraft {
    suffix: Option<String>,
}

#[derive(Default)]
struct ErrorDraft {
    key: Option<String>,
}

fn has_ascii_control(s: &str) -> bool {
    s.bytes().any(|b| b < 0x20 || b == 0x7f)
}

fn has_encoded_crlf_or_nul(s: &str) -> bool {
    let bytes = s.as_bytes();
    let mut i = 0;
    while i + 2 < bytes.len() {
        if bytes[i] == b'%' {
            if let (Some(h), Some(l)) = (crate::names::hex_digit(bytes[i + 1]), crate::names::hex_digit(bytes[i + 2])) {
                let decoded = (h << 4) | l;
                if decoded == b'\r' || decoded == b'\n' || decoded == 0 {
                    return true;
                }
            }
        }
        i += 1;
    }
    false
}

fn validate_port(port: &str) -> Option<u16> {
    if port.is_empty() || !port.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    port.parse::<u16>().ok().filter(|&p| p > 0)
}

/// Validates a bare `host` or `host:port` (including bracketed IPv6 `[::1]:8080`) for use in
/// website `Host` headers or `<HostName>` redirect targets. Rejects control chars, whitespace,
/// `/`, `\`, `@`, `?`, `#`, `,`, empty labels, and invalid ports.
pub fn validate_redirect_host(raw: &str) -> Result<(), &'static str> {
    if raw.is_empty() || !raw.is_ascii() {
        return Err("HostName must be non-empty ASCII");
    }
    if raw
        .bytes()
        .any(|b| b <= b' ' || b == 0x7f || matches!(b, b'/' | b'\\' | b'@' | b'?' | b'#' | b','))
    {
        return Err("HostName contains forbidden or control characters");
    }
    if let Some(after_open) = raw.strip_prefix('[') {
        let Some(close) = after_open.find(']') else {
            return Err("HostName has unclosed IPv6 bracket");
        };
        let ipv6 = &after_open[..close];
        let rest = &after_open[close + 1..];
        if !rest.is_empty() {
            let Some(port) = rest.strip_prefix(':') else {
                return Err("HostName has invalid suffix after IPv6 literal");
            };
            if validate_port(port).is_none() {
                return Err("HostName has invalid port");
            }
        }
        if ipv6.parse::<std::net::Ipv6Addr>().is_err() {
            return Err("HostName has invalid IPv6 address");
        }
        return Ok(());
    }
    if raw.contains('[') || raw.contains(']') {
        return Err("HostName has unexpected bracket");
    }
    let host_only = if let Some((h, port)) = raw.split_once(':') {
        if h.is_empty() || port.contains(':') || validate_port(port).is_none() {
            return Err("HostName has invalid host:port");
        }
        h
    } else {
        raw
    };
    if host_only.starts_with('.') || host_only.ends_with('.') || host_only.contains("..") {
        return Err("HostName has empty DNS label");
    }
    if !host_only
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b == b'.' || b == b'-')
    {
        return Err("HostName contains invalid hostname characters");
    }
    Ok(())
}

/// Validates a redirect `Location` header value (for `RedirectAllRequestsTo`, `RoutingRules`,
/// directory redirects, and `x-amz-website-redirect-location`), blocking CR/LF/control-char
/// header injection, protocol-relative open redirects (`//evil.com`), backslashes, and unsafe
/// schemes (`javascript:`, `data:`, etc.).
pub fn validate_redirect_location(location: &str) -> Result<(), &'static str> {
    if location.is_empty() {
        return Err("redirect location cannot be empty");
    }
    if location
        .bytes()
        .any(|b| b <= b' ' || b == 0x7f || b == b'\\')
    {
        return Err("redirect location contains forbidden control, whitespace, or backslash characters");
    }
    if has_encoded_crlf_or_nul(location) {
        return Err("redirect location contains encoded CR, LF, or NUL");
    }
    if let Some(rest) = location
        .strip_prefix("http://")
        .or_else(|| location.strip_prefix("https://"))
    {
        let authority_end = rest
            .find(['/', '?', '#'])
            .unwrap_or(rest.len());
        let authority = &rest[..authority_end];
        validate_redirect_host(authority)?;
    } else if location.starts_with('/') {
        if location.starts_with("//") || location.starts_with("/\\") {
            return Err("protocol-relative redirect location is forbidden");
        }
    } else {
        return Err("redirect location must use http://, https://, or a single-slash relative path scheme");
    }
    if hyper::header::HeaderValue::from_str(location).is_err() {
        return Err("redirect location is not a valid HTTP header value");
    }
    Ok(())
}

fn validate_redirect_key_part(part: &str) -> Result<(), Refusal> {
    if has_ascii_control(part) || has_encoded_crlf_or_nul(part) {
        return Err(invalid_argument(
            "Redirect key replacement must not contain control characters or CR/LF",
        ));
    }
    if part.contains('\\') {
        return Err(invalid_argument(
            "Redirect key replacement must not contain backslashes",
        ));
    }
    if part.starts_with("//") {
        return Err(invalid_argument(
            "Redirect key replacement must not start with //",
        ));
    }
    Ok(())
}

fn validate_redirect_all(d: RedirectAllDraft) -> Result<RedirectAllRequestsTo, Refusal> {
    let host_name = d
        .host_name
        .ok_or_else(|| malformed_xml("RedirectAllRequestsTo is missing HostName"))?;
    if host_name.trim().is_empty() {
        return Err(invalid_argument("RedirectAllRequestsTo HostName cannot be empty"));
    }
    if validate_redirect_host(&host_name).is_err() {
        return Err(invalid_argument("RedirectAllRequestsTo HostName is not a valid host"));
    }
    let protocol = match d.protocol {
        None => None,
        Some(p) => Some(
            WebsiteProtocol::parse(&p)
                .ok_or_else(|| invalid_argument("Invalid protocol in RedirectAllRequestsTo: expected http or https"))?,
        ),
    };
    Ok(RedirectAllRequestsTo { host_name, protocol })
}

fn validate_index(d: IndexDraft) -> Result<IndexDocument, Refusal> {
    let suffix = d
        .suffix
        .ok_or_else(|| malformed_xml("IndexDocument is missing Suffix"))?;
    if suffix.is_empty() || suffix.contains('/') || suffix.contains('\\') || has_ascii_control(&suffix) {
        return Err(invalid_argument("The IndexDocument Suffix is not well formed"));
    }
    Ok(IndexDocument { suffix })
}

fn validate_error(d: ErrorDraft) -> Result<ErrorDocument, Refusal> {
    let key = d
        .key
        .ok_or_else(|| malformed_xml("ErrorDocument is missing Key"))?;
    if key.is_empty() || has_ascii_control(&key) {
        return Err(invalid_argument("ErrorDocument Key cannot be empty or contain control characters"));
    }
    Ok(ErrorDocument { key })
}

fn validate_condition(d: ConditionDraft) -> Result<RoutingCondition, Refusal> {
    let http_error_code_returned_equals = match d.http_error_code {
        None => None,
        Some(s) => {
            let code = s
                .parse::<u16>()
                .map_err(|_| invalid_argument("HttpErrorCodeReturnedEquals must be a 4xx or 5xx HTTP error code"))?;
            if !(400..=599).contains(&code) {
                return Err(invalid_argument(
                    "HttpErrorCodeReturnedEquals must be a 4xx or 5xx HTTP error code",
                ));
            }
            Some(code)
        }
    };
    if http_error_code_returned_equals.is_none() && d.key_prefix.is_none() {
        return Err(invalid_argument(
            "RoutingRule Condition must specify HttpErrorCodeReturnedEquals or KeyPrefixEquals",
        ));
    }
    Ok(RoutingCondition {
        http_error_code_returned_equals,
        key_prefix_equals: d.key_prefix,
    })
}

fn validate_redirect(d: RedirectDraft) -> Result<RoutingRedirect, Refusal> {
    if let Some(ref host) = d.host_name {
        if host.trim().is_empty() {
            return Err(invalid_argument("Redirect HostName cannot be empty"));
        }
        if validate_redirect_host(host).is_err() {
            return Err(invalid_argument("Redirect HostName is not a valid host"));
        }
    }
    if let Some(ref p) = d.replace_key_prefix_with {
        validate_redirect_key_part(p)?;
    }
    if let Some(ref k) = d.replace_key_with {
        validate_redirect_key_part(k)?;
    }
    let http_redirect_code = match d.http_redirect_code {
        None => None,
        Some(s) => {
            let code = s
                .parse::<u16>()
                .map_err(|_| invalid_argument("HttpRedirectCode must be a 3xx HTTP redirect code"))?;
            if !(300..=399).contains(&code) {
                return Err(invalid_argument("HttpRedirectCode must be a 3xx HTTP redirect code"));
            }
            Some(code)
        }
    };
    let protocol = match d.protocol {
        None => None,
        Some(p) => Some(
            WebsiteProtocol::parse(&p)
                .ok_or_else(|| invalid_argument("Invalid protocol in Redirect: expected http or https"))?,
        ),
    };
    if d.replace_key_prefix_with.is_some() && d.replace_key_with.is_some() {
        return Err(invalid_argument(
            "ReplaceKeyPrefixWith and ReplaceKeyWith cannot be set at the same time",
        ));
    }
    if d.host_name.is_none()
        && http_redirect_code.is_none()
        && protocol.is_none()
        && d.replace_key_prefix_with.is_none()
        && d.replace_key_with.is_none()
    {
        return Err(invalid_argument("Redirect must specify at least one redirect property"));
    }
    Ok(RoutingRedirect {
        host_name: d.host_name,
        http_redirect_code,
        protocol,
        replace_key_prefix_with: d.replace_key_prefix_with,
        replace_key_with: d.replace_key_with,
    })
}

fn validate_rule(d: RuleDraft) -> Result<RoutingRule, Refusal> {
    let condition = match d.condition {
        Some(c) => Some(validate_condition(c)?),
        None => None,
    };
    let redirect_draft = d
        .redirect
        .ok_or_else(|| malformed_xml("RoutingRule is missing Redirect"))?;
    let redirect = validate_redirect(redirect_draft)?;
    Ok(RoutingRule { condition, redirect })
}

/// Parses and validates an S3 `<WebsiteConfiguration>` XML document.
pub fn parse_website_xml(xml_str: &str) -> Result<WebsiteConfig, Refusal> {
    use quick_xml::events::Event;
    use quick_xml::reader::Reader;

    if xml_str.trim().is_empty() {
        return Err(malformed_xml("WebsiteConfiguration XML body is empty"));
    }

    let mut reader = Reader::from_str(xml_str);
    let mut path: Vec<String> = Vec::new();
    let mut saw_root = false;

    let mut redirect_all: Option<RedirectAllDraft> = None;
    let mut index_doc: Option<IndexDraft> = None;
    let mut error_doc: Option<ErrorDraft> = None;
    let mut saw_routing_rules = false;
    let mut rules: Vec<RoutingRule> = Vec::new();
    let mut cur_rule: Option<RuleDraft> = None;
    let mut active_text: Option<String> = None;

    macro_rules! set_once {
        ($slot:expr, $val:expr) => {
            if $slot.is_some() {
                return Err(malformed_xml("duplicate element in WebsiteConfiguration"));
            }
            $slot = Some($val);
        };
    }

    let assign_leaf = |parent_path: &[String],
                           tag: &str,
                           val: String,
                           redirect_all: &mut Option<RedirectAllDraft>,
                           index_doc: &mut Option<IndexDraft>,
                           error_doc: &mut Option<ErrorDraft>,
                           cur_rule: &mut Option<RuleDraft>|
     -> Result<(), Refusal> {
        let parents: Vec<&str> = parent_path.iter().map(|s| s.as_str()).collect();
        match (parents.as_slice(), tag) {
            (["WebsiteConfiguration", "IndexDocument"], "Suffix") => {
                if let Some(d) = index_doc.as_mut() {
                    set_once!(d.suffix, val);
                }
            }
            (["WebsiteConfiguration", "ErrorDocument"], "Key") => {
                if let Some(d) = error_doc.as_mut() {
                    set_once!(d.key, val);
                }
            }
            (["WebsiteConfiguration", "RedirectAllRequestsTo"], "HostName") => {
                if let Some(d) = redirect_all.as_mut() {
                    set_once!(d.host_name, val);
                }
            }
            (["WebsiteConfiguration", "RedirectAllRequestsTo"], "Protocol") => {
                if let Some(d) = redirect_all.as_mut() {
                    set_once!(d.protocol, val);
                }
            }
            (["WebsiteConfiguration", "RoutingRules", "RoutingRule", "Condition"], "HttpErrorCodeReturnedEquals") => {
                if let Some(r) = cur_rule.as_mut() {
                    if let Some(c) = r.condition.as_mut() {
                        set_once!(c.http_error_code, val);
                    }
                }
            }
            (["WebsiteConfiguration", "RoutingRules", "RoutingRule", "Condition"], "KeyPrefixEquals") => {
                if let Some(r) = cur_rule.as_mut() {
                    if let Some(c) = r.condition.as_mut() {
                        set_once!(c.key_prefix, val);
                    }
                }
            }
            (["WebsiteConfiguration", "RoutingRules", "RoutingRule", "Redirect"], "HostName") => {
                if let Some(r) = cur_rule.as_mut() {
                    if let Some(rd) = r.redirect.as_mut() {
                        set_once!(rd.host_name, val);
                    }
                }
            }
            (["WebsiteConfiguration", "RoutingRules", "RoutingRule", "Redirect"], "HttpRedirectCode") => {
                if let Some(r) = cur_rule.as_mut() {
                    if let Some(rd) = r.redirect.as_mut() {
                        set_once!(rd.http_redirect_code, val);
                    }
                }
            }
            (["WebsiteConfiguration", "RoutingRules", "RoutingRule", "Redirect"], "Protocol") => {
                if let Some(r) = cur_rule.as_mut() {
                    if let Some(rd) = r.redirect.as_mut() {
                        set_once!(rd.protocol, val);
                    }
                }
            }
            (["WebsiteConfiguration", "RoutingRules", "RoutingRule", "Redirect"], "ReplaceKeyPrefixWith") => {
                if let Some(r) = cur_rule.as_mut() {
                    if let Some(rd) = r.redirect.as_mut() {
                        set_once!(rd.replace_key_prefix_with, val);
                    }
                }
            }
            (["WebsiteConfiguration", "RoutingRules", "RoutingRule", "Redirect"], "ReplaceKeyWith") => {
                if let Some(r) = cur_rule.as_mut() {
                    if let Some(rd) = r.redirect.as_mut() {
                        set_once!(rd.replace_key_with, val);
                    }
                }
            }
            _ => {
                return Err(malformed_xml("unexpected element in WebsiteConfiguration"));
            }
        }
        Ok(())
    };

    loop {
        match reader.read_event() {
            Ok(Event::Start(e)) => {
                let name = e.local_name().as_ref().to_string();
                let parents: Vec<&str> = path.iter().map(|s| s.as_str()).collect();
                match (parents.as_slice(), name.as_str()) {
                    ([], "WebsiteConfiguration") => {
                        if saw_root {
                            return Err(malformed_xml("multiple root elements"));
                        }
                        saw_root = true;
                    }
                    (["WebsiteConfiguration"], "RedirectAllRequestsTo") => {
                        set_once!(redirect_all, RedirectAllDraft::default());
                    }
                    (["WebsiteConfiguration"], "IndexDocument") => {
                        set_once!(index_doc, IndexDraft::default());
                    }
                    (["WebsiteConfiguration"], "ErrorDocument") => {
                        set_once!(error_doc, ErrorDraft::default());
                    }
                    (["WebsiteConfiguration"], "RoutingRules") => {
                        if saw_routing_rules {
                            return Err(malformed_xml("duplicate RoutingRules element"));
                        }
                        saw_routing_rules = true;
                    }
                    (["WebsiteConfiguration", "RoutingRules"], "RoutingRule") => {
                        cur_rule = Some(RuleDraft::default());
                    }
                    (["WebsiteConfiguration", "RoutingRules", "RoutingRule"], "Condition") => {
                        if let Some(r) = cur_rule.as_mut() {
                            set_once!(r.condition, ConditionDraft::default());
                        }
                    }
                    (["WebsiteConfiguration", "RoutingRules", "RoutingRule"], "Redirect") => {
                        if let Some(r) = cur_rule.as_mut() {
                            set_once!(r.redirect, RedirectDraft::default());
                        }
                    }
                    (
                        ["WebsiteConfiguration", "IndexDocument"],
                        "Suffix",
                    )
                    | (["WebsiteConfiguration", "ErrorDocument"], "Key")
                    | (["WebsiteConfiguration", "RedirectAllRequestsTo"], "HostName" | "Protocol")
                    | (
                        ["WebsiteConfiguration", "RoutingRules", "RoutingRule", "Condition"],
                        "HttpErrorCodeReturnedEquals" | "KeyPrefixEquals",
                    )
                    | (
                        ["WebsiteConfiguration", "RoutingRules", "RoutingRule", "Redirect"],
                        "HostName"
                        | "HttpRedirectCode"
                        | "Protocol"
                        | "ReplaceKeyPrefixWith"
                        | "ReplaceKeyWith",
                    ) => {
                        active_text = Some(String::new());
                    }
                    _ => {
                        return Err(malformed_xml("unexpected element in WebsiteConfiguration"));
                    }
                }
                path.push(name);
            }
            Ok(Event::Empty(e)) => {
                let name = e.local_name().as_ref().to_string();
                let parents: Vec<&str> = path.iter().map(|s| s.as_str()).collect();
                match (parents.as_slice(), name.as_str()) {
                    ([], "WebsiteConfiguration") => {
                        if saw_root {
                            return Err(malformed_xml("multiple root elements"));
                        }
                        saw_root = true;
                    }
                    (["WebsiteConfiguration"], "RedirectAllRequestsTo") => {
                        set_once!(redirect_all, RedirectAllDraft::default());
                    }
                    (["WebsiteConfiguration"], "IndexDocument") => {
                        set_once!(index_doc, IndexDraft::default());
                    }
                    (["WebsiteConfiguration"], "ErrorDocument") => {
                        set_once!(error_doc, ErrorDraft::default());
                    }
                    (["WebsiteConfiguration"], "RoutingRules") => {
                        if saw_routing_rules {
                            return Err(malformed_xml("duplicate RoutingRules element"));
                        }
                        saw_routing_rules = true;
                    }
                    (["WebsiteConfiguration", "RoutingRules"], "RoutingRule") => {
                        return Err(malformed_xml("RoutingRule is missing Redirect"));
                    }
                    (["WebsiteConfiguration", "RoutingRules", "RoutingRule"], "Condition") => {
                        if let Some(r) = cur_rule.as_mut() {
                            set_once!(r.condition, ConditionDraft::default());
                        }
                    }
                    (["WebsiteConfiguration", "RoutingRules", "RoutingRule"], "Redirect") => {
                        if let Some(r) = cur_rule.as_mut() {
                            set_once!(r.redirect, RedirectDraft::default());
                        }
                    }
                    _ => {
                        assign_leaf(
                            &path,
                            &name,
                            String::new(),
                            &mut redirect_all,
                            &mut index_doc,
                            &mut error_doc,
                            &mut cur_rule,
                        )?;
                    }
                }
            }
            Ok(Event::Text(t)) => {
                if let Some(buf) = active_text.as_mut() {
                    buf.push_str(t.as_ref());
                } else if !t.as_ref().trim().is_empty() {
                    return Err(malformed_xml("unexpected text in WebsiteConfiguration"));
                }
            }
            Ok(Event::GeneralRef(e)) => {
                let mut tmp = String::new();
                crate::request_xml::append_xml_general_ref(&mut tmp, &e)
                    .map_err(|()| malformed_xml("invalid XML entity"))?;
                if let Some(buf) = active_text.as_mut() {
                    buf.push_str(&tmp);
                } else if !tmp.trim().is_empty() {
                    return Err(malformed_xml("unexpected text in WebsiteConfiguration"));
                }
            }
            Ok(Event::CData(c)) => {
                if let Some(buf) = active_text.as_mut() {
                    buf.push_str(&c.into_inner());
                } else if !c.into_inner().trim().is_empty() {
                    return Err(malformed_xml("unexpected CDATA in WebsiteConfiguration"));
                }
            }
            Ok(Event::End(_)) => {
                let Some(closed) = path.pop() else {
                    return Err(malformed_xml("unmatched closing tag"));
                };
                if let Some(val) = active_text.take() {
                    assign_leaf(
                        &path,
                        &closed,
                        val,
                        &mut redirect_all,
                        &mut index_doc,
                        &mut error_doc,
                        &mut cur_rule,
                    )?;
                } else if path.len() == 2
                    && path[0] == "WebsiteConfiguration"
                    && path[1] == "RoutingRules"
                    && closed == "RoutingRule"
                {
                    if let Some(r) = cur_rule.take() {
                        if rules.len() >= MAX_ROUTING_RULES {
                            return Err(invalid_argument(
                                "RoutingRules cannot exceed 50 rules",
                            ));
                        }
                        rules.push(validate_rule(r)?);
                    }
                }
            }
            Ok(Event::Eof) => break,
            Err(_) => return Err(malformed_xml("malformed XML")),
            _ => {}
        }
    }

    if !saw_root || !path.is_empty() {
        return Err(malformed_xml("incomplete WebsiteConfiguration XML"));
    }

    if let Some(ra) = redirect_all {
        if index_doc.is_some() || error_doc.is_some() || saw_routing_rules {
            return Err(invalid_argument(
                "RedirectAllRequestsTo cannot be provided in conjunction with other website properties",
            ));
        }
        return Ok(WebsiteConfig::RedirectAll(validate_redirect_all(ra)?));
    }

    if index_doc.is_none() {
        if error_doc.is_some() || saw_routing_rules {
            return Err(invalid_argument(
                "A WebSite Configuration must contain either RedirectAllRequestsTo or IndexDocument",
            ));
        }
        return Err(malformed_xml(
            "WebsiteConfiguration must contain either IndexDocument or RedirectAllRequestsTo",
        ));
    }

    if saw_routing_rules && rules.is_empty() {
        return Err(malformed_xml("RoutingRules must contain at least one RoutingRule"));
    }

    let index_document = match index_doc {
        Some(idx) => validate_index(idx)?,
        None => unreachable!(),
    };
    let error_document = match error_doc {
        Some(err) => Some(validate_error(err)?),
        None => None,
    };

    Ok(WebsiteConfig::Hosting {
        index_document,
        error_document,
        routing_rules: rules,
    })
}

/// Renders a validated `WebsiteConfig` as canonical S3 `<WebsiteConfiguration>` XML.
pub fn website_xml(cfg: &WebsiteConfig) -> String {
    let mut out = String::from(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<WebsiteConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">",
    );
    match cfg {
        WebsiteConfig::RedirectAll(ra) => {
            out.push_str("<RedirectAllRequestsTo><HostName>");
            out.push_str(&xml_escape_exact(&ra.host_name));
            out.push_str("</HostName>");
            if let Some(proto) = ra.protocol {
                out.push_str("<Protocol>");
                out.push_str(proto.as_str());
                out.push_str("</Protocol>");
            }
            out.push_str("</RedirectAllRequestsTo>");
        }
        WebsiteConfig::Hosting {
            index_document,
            error_document,
            routing_rules,
        } => {
            out.push_str("<IndexDocument><Suffix>");
            out.push_str(&xml_escape_exact(&index_document.suffix));
            out.push_str("</Suffix></IndexDocument>");
            if let Some(err) = error_document {
                out.push_str("<ErrorDocument><Key>");
                out.push_str(&xml_escape_exact(&err.key));
                out.push_str("</Key></ErrorDocument>");
            }
            if !routing_rules.is_empty() {
                out.push_str("<RoutingRules>");
                for rule in routing_rules {
                    out.push_str("<RoutingRule>");
                    if let Some(ref cond) = rule.condition {
                        out.push_str("<Condition>");
                        if let Some(code) = cond.http_error_code_returned_equals {
                            out.push_str("<HttpErrorCodeReturnedEquals>");
                            out.push_str(&code.to_string());
                            out.push_str("</HttpErrorCodeReturnedEquals>");
                        }
                        if let Some(ref prefix) = cond.key_prefix_equals {
                            out.push_str("<KeyPrefixEquals>");
                            out.push_str(&xml_escape_exact(prefix));
                            out.push_str("</KeyPrefixEquals>");
                        }
                        out.push_str("</Condition>");
                    }
                    out.push_str("<Redirect>");
                    if let Some(ref host) = rule.redirect.host_name {
                        out.push_str("<HostName>");
                        out.push_str(&xml_escape_exact(host));
                        out.push_str("</HostName>");
                    }
                    if let Some(code) = rule.redirect.http_redirect_code {
                        out.push_str("<HttpRedirectCode>");
                        out.push_str(&code.to_string());
                        out.push_str("</HttpRedirectCode>");
                    }
                    if let Some(proto) = rule.redirect.protocol {
                        out.push_str("<Protocol>");
                        out.push_str(proto.as_str());
                        out.push_str("</Protocol>");
                    }
                    if let Some(ref prefix) = rule.redirect.replace_key_prefix_with {
                        out.push_str("<ReplaceKeyPrefixWith>");
                        out.push_str(&xml_escape_exact(prefix));
                        out.push_str("</ReplaceKeyPrefixWith>");
                    }
                    if let Some(ref key) = rule.redirect.replace_key_with {
                        out.push_str("<ReplaceKeyWith>");
                        out.push_str(&xml_escape_exact(key));
                        out.push_str("</ReplaceKeyWith>");
                    }
                    out.push_str("</Redirect>");
                    out.push_str("</RoutingRule>");
                }
                out.push_str("</RoutingRules>");
            }
        }
    }
    out.push_str("</WebsiteConfiguration>");
    out
}

/// How the website bucket was resolved from an incoming HTTP request (#904).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WebsiteRoutingMode {
    /// `<bucket>.s3-website.<host>`, `<bucket>.s3-website-<region>.<host>`, or `<bucket>.localhost`.
    VirtualHost,
    /// `/<bucket>` or `/<bucket>/<key>` on an IP literal, bare `localhost`, or non-website host.
    PathStyle,
}

/// Parsed and sanitized target for a `--website-listen` HTTP request (#904).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WebsiteTarget {
    pub bucket: String,
    /// Percent-decoded object key without leading slash (`""` for bucket root).
    pub key: String,
    /// Validated raw website path relative to the bucket root (`""` for path-style `/<bucket>`
    /// without trailing slash; `"/"` for root with trailing slash; `"/dir/file"` otherwise).
    pub raw_website_path: String,
    pub had_trailing_slash: bool,
    pub routing_mode: WebsiteRoutingMode,
    /// Validated `Host` header value as received (may include `:port`), when present.
    pub host: Option<String>,
    /// Validated raw query string (without leading `?`), when non-empty.
    pub query: Option<String>,
}

/// Error returned when a website request's Host, bucket, path, or query is malformed or missing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WebsiteRouteError {
    pub status: u16,
    pub code: &'static str,
    pub message: &'static str,
}

fn route_err(status: u16, code: &'static str, message: &'static str) -> WebsiteRouteError {
    WebsiteRouteError { status, code, message }
}

/// Extracts the lowercased bare host (without `:port` or IPv6 brackets) from a validated `Host` header.
fn parse_validated_host(raw_host: &str) -> Result<(String, String), WebsiteRouteError> {
    validate_redirect_host(raw_host)
        .map_err(|_| route_err(400, "InvalidRequest", "Malformed Host header."))?;
    let bare = if let Some(after_open) = raw_host.strip_prefix('[') {
        let close = after_open
            .find(']')
            .ok_or_else(|| route_err(400, "InvalidRequest", "Malformed Host header."))?;
        &after_open[..close]
    } else if let Some((h, _port)) = raw_host.split_once(':') {
        h
    } else {
        raw_host
    };
    Ok((bare.to_ascii_lowercase(), raw_host.to_string()))
}

fn is_valid_host_suffix(rest: &str) -> bool {
    !rest.is_empty()
        && !rest.starts_with('.')
        && !rest.ends_with('.')
        && !rest.contains("..")
        && rest
            .split('.')
            .all(|lbl| !lbl.is_empty() && !lbl.starts_with('-') && !lbl.ends_with('-'))
}

/// Extracts a virtual-hosted website bucket using strict precedence (#904):
/// 1. `<bucket>.s3-website.<suffix>` or `<bucket>.s3-website-<region>.<suffix>`
/// 2. `<bucket>.localhost`
///
/// Returns `Ok(None)` when the host is not a website virtual host (falls back to path-style).
fn extract_website_vhost_bucket(bare_host_lower: &str) -> Result<Option<String>, WebsiteRouteError> {
    if let Some(idx) = bare_host_lower.find(".s3-website.") {
        let bucket = &bare_host_lower[..idx];
        let rest = &bare_host_lower[idx + ".s3-website.".len()..];
        if !is_valid_host_suffix(rest) {
            return Err(route_err(400, "InvalidRequest", "Malformed website Host header."));
        }
        crate::names::validate_bucket_name(bucket)
            .map_err(|_| route_err(400, "InvalidBucketName", "The specified bucket is not valid."))?;
        return Ok(Some(bucket.to_string()));
    }
    if let Some(idx) = bare_host_lower.find(".s3-website-") {
        let bucket = &bare_host_lower[..idx];
        let rest = &bare_host_lower[idx + ".s3-website-".len()..];
        if !rest.contains('.') || !is_valid_host_suffix(rest) {
            return Err(route_err(400, "InvalidRequest", "Malformed website Host header."));
        }
        crate::names::validate_bucket_name(bucket)
            .map_err(|_| route_err(400, "InvalidBucketName", "The specified bucket is not valid."))?;
        return Ok(Some(bucket.to_string()));
    }
    if let Some(bucket) = bare_host_lower.strip_suffix(".localhost") {
        crate::names::validate_bucket_name(bucket)
            .map_err(|_| route_err(400, "InvalidBucketName", "The specified bucket is not valid."))?;
        return Ok(Some(bucket.to_string()));
    }
    Ok(None)
}

/// Strictly validates and percent-decodes a website path (relative to bucket root).
/// Rejects control chars, backslashes, colons (`::$DATA`), `//`, malformed `%`, encoded slashes
/// (`%2f`), encoded backslashes (`%5c`), encoded colons (`%3a`), encoded control chars, invalid
/// UTF-8, `.` and `..` segments (raw or decoded), and keys > 1024 bytes.
fn sanitize_and_decode_website_path(raw_website_path: &str) -> Result<(String, bool), WebsiteRouteError> {
    if raw_website_path.is_empty() {
        return Ok((String::new(), false));
    }
    if !raw_website_path.starts_with('/') || raw_website_path.contains("//") {
        return Err(route_err(400, "InvalidURI", "Malformed request path."));
    }
    let bytes = raw_website_path.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if b < 0x20 || b == 0x7f || b == b'\\' || b == b':' {
            return Err(route_err(400, "InvalidURI", "Request path contains forbidden characters."));
        }
        if b == b'%' {
            if i + 2 >= bytes.len() {
                return Err(route_err(400, "InvalidURI", "Malformed percent-encoding in request path."));
            }
            let (Some(h), Some(l)) = (
                crate::names::hex_digit(bytes[i + 1]),
                crate::names::hex_digit(bytes[i + 2]),
            ) else {
                return Err(route_err(400, "InvalidURI", "Malformed percent-encoding in request path."));
            };
            let val = (h << 4) | l;
            if val < 0x20 || val == 0x7f || val == b'/' || val == b'\\' || val == b':' {
                return Err(route_err(400, "InvalidURI", "Request path contains forbidden encoded characters."));
            }
            decoded.push(val);
            i += 3;
            continue;
        }
        decoded.push(b);
        i += 1;
    }
    // Check raw slash segments before decoding as well as after decoding.
    for seg in raw_website_path.split('/') {
        if seg == "." || seg == ".." {
            return Err(route_err(400, "InvalidURI", "Path traversal segments are forbidden."));
        }
    }
    let decoded_str = String::from_utf8(decoded)
        .map_err(|_| route_err(400, "InvalidURI", "Request path is not valid UTF-8."))?;
    for seg in decoded_str.split('/') {
        if seg == "." || seg == ".." {
            return Err(route_err(400, "InvalidURI", "Path traversal segments are forbidden."));
        }
    }
    let had_trailing_slash = decoded_str.ends_with('/');
    let key = decoded_str.trim_start_matches('/').to_string();
    crate::names::validate_object_key(&key)
        .map_err(|_| route_err(400, "KeyTooLongError", "Your key is too long."))?;
    Ok((key, had_trailing_slash))
}

fn validate_website_query(query: Option<&str>) -> Result<Option<String>, WebsiteRouteError> {
    let Some(q) = query.filter(|s| !s.is_empty()) else {
        return Ok(None);
    };
    if q.bytes().any(|b| b <= b' ' || b == 0x7f || b == b'\\') || has_encoded_crlf_or_nul(q) {
        return Err(route_err(400, "InvalidURI", "Request query string contains forbidden characters."));
    }
    Ok(Some(q.to_string()))
}

/// Parses and sanitizes an incoming `--website-listen` HTTP request into a [`WebsiteTarget`] (#904).
///
/// Exact resolution precedence:
/// 1. `<bucket>.s3-website.<host>` or `<bucket>.s3-website-<region>.<host>` virtual host;
/// 2. `<bucket>.localhost` virtual host;
/// 3. Path-style `/<bucket>` or `/<bucket>/<key>` fallback for bare IP literals, bare `localhost`,
///    or any non-website host.
pub fn parse_website_target(
    uri_path: &str,
    uri_query: Option<&str>,
    host_header: Option<&str>,
) -> Result<WebsiteTarget, WebsiteRouteError> {
    let raw_path = uri_path.split('?').next().unwrap_or(uri_path);
    if !raw_path.starts_with('/') || raw_path.starts_with("//") {
        return Err(route_err(400, "InvalidURI", "Malformed request path."));
    }
    let query = validate_website_query(uri_query)?;
    let (bare_host_lower, validated_host) = match host_header {
        Some(h) => {
            let (bare, orig) = parse_validated_host(h)?;
            (Some(bare), Some(orig))
        }
        None => (None, None),
    };

    if let Some(ref bare) = bare_host_lower {
        if let Some(bucket) = extract_website_vhost_bucket(bare)? {
            let (key, had_trailing_slash) = sanitize_and_decode_website_path(raw_path)?;
            return Ok(WebsiteTarget {
                bucket,
                key,
                raw_website_path: raw_path.to_string(),
                had_trailing_slash,
                routing_mode: WebsiteRoutingMode::VirtualHost,
                host: validated_host,
                query,
            });
        }
    }

    // Path-style fallback: `/<bucket>` or `/<bucket>/<key>`.
    let trimmed = &raw_path[1..];
    if trimmed.is_empty() {
        return Err(route_err(404, "NoSuchBucket", "The specified bucket does not exist."));
    }
    let (bucket_seg, raw_website_path) = match trimmed.split_once('/') {
        Some((b, rest)) => (b, format!("/{}", rest)),
        None => (trimmed, String::new()),
    };
    if bucket_seg.contains('%') || bucket_seg.contains('\\') || bucket_seg.contains(':') {
        return Err(route_err(400, "InvalidBucketName", "The specified bucket is not valid."));
    }
    crate::names::validate_bucket_name(bucket_seg)
        .map_err(|_| route_err(400, "InvalidBucketName", "The specified bucket is not valid."))?;

    let (key, had_trailing_slash) = sanitize_and_decode_website_path(&raw_website_path)?;
    Ok(WebsiteTarget {
        bucket: bucket_seg.to_string(),
        key,
        raw_website_path,
        had_trailing_slash,
        routing_mode: WebsiteRoutingMode::PathStyle,
        host: validated_host,
        query,
    })
}

/// Percent-encodes spaces and non-ASCII bytes in a redirect path/key while preserving safe URI
/// characters and already-valid `%XX` escapes (rejecting control chars, backslashes, and encoded
/// CR/LF/NUL).
fn encode_redirect_uri_part(raw: &str) -> Result<String, &'static str> {
    if has_ascii_control(raw) || raw.contains('\\') || has_encoded_crlf_or_nul(raw) {
        return Err("redirect path contains forbidden control characters or backslashes");
    }
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let bytes = raw.as_bytes();
    let mut out = String::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'%' && i + 2 < bytes.len()
            && crate::names::hex_digit(bytes[i + 1]).is_some()
            && crate::names::hex_digit(bytes[i + 2]).is_some()
        {
            out.push('%');
            out.push(bytes[i + 1] as char);
            out.push(bytes[i + 2] as char);
            i += 3;
            continue;
        }
        let safe_ascii = b.is_ascii_alphanumeric()
            || matches!(
                b,
                b'-' | b'_' | b'.' | b'~' | b'/' | b'!' | b'$' | b'&' | b'\'' | b'(' | b')'
                    | b'*' | b'+' | b',' | b';' | b'=' | b':' | b'@' | b'?' | b'#'
            );
        if safe_ascii {
            out.push(b as char);
        } else {
            out.push('%');
            out.push(HEX[(b >> 4) as usize] as char);
            out.push(HEX[(b & 0x0f) as usize] as char);
        }
        i += 1;
    }
    Ok(out)
}

/// Builds and validates the `Location` URL for `<RedirectAllRequestsTo>` (#904).
pub fn build_redirect_all_location(
    ra: &RedirectAllRequestsTo,
    req_scheme: &str,
    raw_website_path: &str,
    query: Option<&str>,
) -> Result<String, &'static str> {
    validate_redirect_host(&ra.host_name)?;
    let proto = ra.protocol.map(WebsiteProtocol::as_str).unwrap_or(req_scheme);
    if proto != "http" && proto != "https" {
        return Err("unsupported redirect protocol");
    }
    let path_part = if raw_website_path.is_empty() {
        "/"
    } else {
        raw_website_path
    };
    let encoded_path = encode_redirect_uri_part(path_part)?;
    let mut loc = format!("{}://{}{}", proto, ra.host_name, encoded_path);
    if let Some(q) = query.filter(|s| !s.is_empty()) {
        if has_ascii_control(q) || q.contains('\\') || has_encoded_crlf_or_nul(q) {
            return Err("redirect query contains forbidden characters");
        }
        loc.push('?');
        loc.push_str(q);
    }
    validate_redirect_location(&loc)?;
    Ok(loc)
}

/// Matches the first unconditional `<RoutingRule>` (no `HttpErrorCodeReturnedEquals` condition).
pub fn match_pre_routing_rule<'a>(rules: &'a [RoutingRule], key: &str) -> Option<&'a RoutingRule> {
    rules.iter().find(|rule| match &rule.condition {
        None => true,
        Some(cond) => {
            cond.http_error_code_returned_equals.is_none()
                && cond
                    .key_prefix_equals
                    .as_deref()
                    .is_none_or(|prefix| key.starts_with(prefix))
        }
    })
}

/// Matches the first error-triggered `<RoutingRule>` (`HttpErrorCodeReturnedEquals == Some(status)`).
pub fn match_error_routing_rule<'a>(
    rules: &'a [RoutingRule],
    key: &str,
    status_code: u16,
) -> Option<&'a RoutingRule> {
    rules.iter().find(|rule| match &rule.condition {
        Some(cond) => {
            cond.http_error_code_returned_equals == Some(status_code)
                && cond
                    .key_prefix_equals
                    .as_deref()
                    .is_none_or(|prefix| key.starts_with(prefix))
        }
        None => false,
    })
}

/// Computes and validates `(http_status, Location)` for a matched [`RoutingRule`] (#904).
pub fn build_routing_rule_redirect(
    rule: &RoutingRule,
    target: &WebsiteTarget,
    req_scheme: &str,
) -> Result<(u16, String), &'static str> {
    let status = rule.redirect.http_redirect_code.unwrap_or(301);
    if !(300..=399).contains(&status) {
        return Err("invalid HTTP redirect status code");
    }
    let new_key_raw = if let Some(ref replacement) = rule.redirect.replace_key_with {
        replacement.clone()
    } else if let Some(ref replacement) = rule.redirect.replace_key_prefix_with {
        let prefix = rule
            .condition
            .as_ref()
            .and_then(|c| c.key_prefix_equals.as_deref())
            .unwrap_or("");
        let rest = target.key.strip_prefix(prefix).unwrap_or(&target.key);
        format!("{}{}", replacement, rest)
    } else {
        target.key.clone()
    };
    if new_key_raw.starts_with("//") {
        return Err("protocol-relative redirect key is forbidden");
    }
    let trimmed_key = new_key_raw.trim_start_matches('/');
    let encoded_key = encode_redirect_uri_part(trimmed_key)?;
    let has_inline_query = encoded_key.contains('?');

    let mut loc = if let Some(ref target_host) = rule.redirect.host_name {
        validate_redirect_host(target_host)?;
        let proto = rule
            .redirect
            .protocol
            .map(WebsiteProtocol::as_str)
            .unwrap_or(req_scheme);
        format!("{}://{}/{}", proto, target_host, encoded_key)
    } else {
        let path_prefix = match target.routing_mode {
            WebsiteRoutingMode::VirtualHost => String::new(),
            WebsiteRoutingMode::PathStyle => format!("/{}", target.bucket),
        };
        if let Some(ref req_host) = target.host {
            validate_redirect_host(req_host)?;
            let proto = rule
                .redirect
                .protocol
                .map(WebsiteProtocol::as_str)
                .unwrap_or(req_scheme);
            format!("{}://{}{}/{}", proto, req_host, path_prefix, encoded_key)
        } else {
            format!("{}/{}", path_prefix, encoded_key)
        }
    };
    if !has_inline_query {
        if let Some(ref q) = target.query {
            if !q.is_empty() {
                loc.push('?');
                loc.push_str(q);
            }
        }
    }
    validate_redirect_location(&loc)?;
    Ok((status, loc))
}

/// Builds and validates a relative trailing-slash directory redirect (`/dir/` or `/<bucket>/dir/`).
pub fn build_trailing_slash_redirect(target: &WebsiteTarget) -> Result<String, &'static str> {
    let base = match target.routing_mode {
        WebsiteRoutingMode::VirtualHost => format!("{}/", target.raw_website_path),
        WebsiteRoutingMode::PathStyle => {
            if target.raw_website_path.is_empty() {
                format!("/{}/", target.bucket)
            } else {
                format!("/{}{}/", target.bucket, target.raw_website_path)
            }
        }
    };
    let mut loc = encode_redirect_uri_part(&base)?;
    if let Some(ref q) = target.query {
        if !q.is_empty() {
            loc.push('?');
            loc.push_str(q);
        }
    }
    validate_redirect_location(&loc)?;
    Ok(loc)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_hosting_and_redirect_all() {
        let hosting_xml = r#"<WebsiteConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
            <IndexDocument><Suffix>index.html</Suffix></IndexDocument>
            <ErrorDocument><Key>err &amp; 404.html</Key></ErrorDocument>
            <RoutingRules>
                <RoutingRule>
                    <Condition>
                        <HttpErrorCodeReturnedEquals>404</HttpErrorCodeReturnedEquals>
                        <KeyPrefixEquals>docs/</KeyPrefixEquals>
                    </Condition>
                    <Redirect>
                        <HostName>docs.example.com</HostName>
                        <HttpRedirectCode>301</HttpRedirectCode>
                        <Protocol>https</Protocol>
                        <ReplaceKeyPrefixWith>v2/</ReplaceKeyPrefixWith>
                    </Redirect>
                </RoutingRule>
            </RoutingRules>
        </WebsiteConfiguration>"#;
        let parsed = parse_website_xml(hosting_xml).unwrap();
        let rendered = website_xml(&parsed);
        let reparsed = parse_website_xml(&rendered).unwrap();
        assert_eq!(parsed, reparsed);

        let redirect_xml = r#"<WebsiteConfiguration><RedirectAllRequestsTo><HostName>example.org</HostName><Protocol>http</Protocol></RedirectAllRequestsTo></WebsiteConfiguration>"#;
        let parsed_r = parse_website_xml(redirect_xml).unwrap();
        let rendered_r = website_xml(&parsed_r);
        let reparsed_r = parse_website_xml(&rendered_r).unwrap();
        assert_eq!(parsed_r, reparsed_r);
    }

    #[test]
    fn rejects_invalid_website_configurations() {
        assert_eq!(parse_website_xml("").unwrap_err().code, "MalformedXML");
        assert_eq!(parse_website_xml("<WebsiteConfiguration/>").unwrap_err().code, "MalformedXML");
        assert_eq!(
            parse_website_xml("<WebsiteConfiguration><IndexDocument><Suffix>a/b.html</Suffix></IndexDocument></WebsiteConfiguration>")
                .unwrap_err()
                .code,
            "InvalidArgument"
        );
        assert_eq!(
            parse_website_xml("<WebsiteConfiguration><IndexDocument><Suffix>index.html</Suffix></IndexDocument><RoutingRules><RoutingRule><Condition></Condition><Redirect><HostName>h</HostName></Redirect></RoutingRule></RoutingRules></WebsiteConfiguration>")
                .unwrap_err()
                .code,
            "InvalidArgument"
        );
        assert_eq!(
            parse_website_xml("<WebsiteConfiguration><IndexDocument><Suffix>index.html</Suffix></IndexDocument><RoutingRules><RoutingRule><Condition><HttpErrorCodeReturnedEquals>200</HttpErrorCodeReturnedEquals></Condition><Redirect><HostName>h</HostName></Redirect></RoutingRule></RoutingRules></WebsiteConfiguration>")
                .unwrap_err()
                .code,
            "InvalidArgument"
        );
    }

    #[test]
    fn website_routing_precedence_and_sanitization() {
        // 1. `<bucket>.s3-website.<host>` and `<bucket>.s3-website-<region>.<host>`
        let t1 = parse_website_target("/dir/page.html", Some("a=1"), Some("my-site.s3-website.us-east-1.example.com:8080")).unwrap();
        assert_eq!(t1.bucket, "my-site");
        assert_eq!(t1.key, "dir/page.html");
        assert_eq!(t1.routing_mode, WebsiteRoutingMode::VirtualHost);
        assert!(!t1.had_trailing_slash);

        let t1b = parse_website_target("/", None, Some("my-site.s3-website-us-east-1.amazonaws.com")).unwrap();
        assert_eq!(t1b.bucket, "my-site");
        assert_eq!(t1b.key, "");
        assert!(t1b.had_trailing_slash);

        // 2. `<bucket>.localhost`
        let t2 = parse_website_target("/sub/", None, Some("my-site.localhost:8080")).unwrap();
        assert_eq!(t2.bucket, "my-site");
        assert_eq!(t2.key, "sub/");
        assert!(t2.had_trailing_slash);
        assert_eq!(t2.routing_mode, WebsiteRoutingMode::VirtualHost);

        // 3. Path-style fallback
        let t3 = parse_website_target("/my-site/sub/doc.html", None, Some("127.0.0.1:8080")).unwrap();
        assert_eq!(t3.bucket, "my-site");
        assert_eq!(t3.key, "sub/doc.html");
        assert_eq!(t3.routing_mode, WebsiteRoutingMode::PathStyle);

        let t3_noslash = parse_website_target("/my-site", None, Some("localhost:8080")).unwrap();
        assert_eq!(t3_noslash.bucket, "my-site");
        assert_eq!(t3_noslash.key, "");
        assert!(!t3_noslash.had_trailing_slash);
        assert_eq!(build_trailing_slash_redirect(&t3_noslash).unwrap(), "/my-site/");

        // Root `/` in path-style returns 404 NoSuchBucket
        assert_eq!(parse_website_target("/", None, Some("127.0.0.1:8080")).unwrap_err().status, 404);

        // Hostile inputs all rejected with 400
        for (path, q, host) in [
            ("/my-site/index.html::$DATA", None, Some("127.0.0.1:8080")),
            ("/my-site/index.html%3a%3a$DATA", None, Some("127.0.0.1:8080")),
            ("/my-site/\\index.html", None, Some("127.0.0.1:8080")),
            ("/my-site/%5cindex.html", None, Some("127.0.0.1:8080")),
            ("/my-site/../secret", None, Some("127.0.0.1:8080")),
            ("/my-site/%2e%2e/secret", None, Some("127.0.0.1:8080")),
            ("//evil.com/index.html", None, Some("127.0.0.1:8080")),
            ("/my-site/ok", Some("a=1%0d%0aX:y"), Some("127.0.0.1:8080")),
            ("/", None, Some("evil.com/bad")),
            ("/", None, Some("bad_bkt.localhost")),
        ] {
            let err = parse_website_target(path, q, host).unwrap_err();
            assert_eq!(err.status, 400, "expected 400 for {:?} {:?} {:?}", path, q, host);
        }
    }
}

