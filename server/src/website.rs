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

fn validate_redirect_all(d: RedirectAllDraft) -> Result<RedirectAllRequestsTo, Refusal> {
    let host_name = d
        .host_name
        .ok_or_else(|| malformed_xml("RedirectAllRequestsTo is missing HostName"))?;
    if host_name.trim().is_empty() {
        return Err(invalid_argument("RedirectAllRequestsTo HostName cannot be empty"));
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
    if suffix.is_empty() || suffix.contains('/') {
        return Err(invalid_argument("The IndexDocument Suffix is not well formed"));
    }
    Ok(IndexDocument { suffix })
}

fn validate_error(d: ErrorDraft) -> Result<ErrorDocument, Refusal> {
    let key = d
        .key
        .ok_or_else(|| malformed_xml("ErrorDocument is missing Key"))?;
    if key.is_empty() {
        return Err(invalid_argument("ErrorDocument Key cannot be empty"));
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
}
