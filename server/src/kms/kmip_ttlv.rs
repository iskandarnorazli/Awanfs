//! Pure-Rust OASIS KMIP 2.1 TTLV binary encoder and hardened zero-panic decoder (#899).
//!
//! Wire format (OASIS KMIP 2.1 §10.1):
//! Every item is `[tag: u24 BE][item_type: u8][length: u32 BE][value][zero-pad to 8 bytes]`.
//!
//! Hardening bounds enforced strictly on decode:
//! - Maximum frame size: `KMIP_MAX_FRAME_LEN = 256 KiB`
//! - Maximum structure nesting depth: `KMIP_MAX_DEPTH = 16`
//! - Maximum decoded items per frame: `KMIP_MAX_ITEMS = 1024`
//! - All alignment padding bytes MUST be `0x00`
//! - Decoded `ByteString` payloads are automatically zeroized on `Drop` so unwrapped plaintext
//!   DEKs never linger in freed heap memory.

use std::fmt;

/// Hard maximum KMIP TTLV frame size (256 KiB, including the outer 8-byte header).
pub const KMIP_MAX_FRAME_LEN: usize = 256 * 1024;
/// Hard maximum nesting depth for TTLV structures.
pub const KMIP_MAX_DEPTH: usize = 16;
/// Hard maximum total TTLV items decoded in a single frame.
pub const KMIP_MAX_ITEMS: usize = 1024;

// --- TTLV Item Types (OASIS KMIP 2.1 §11.1) ---
pub const TYPE_STRUCTURE: u8 = 0x01;
pub const TYPE_INTEGER: u8 = 0x02;
pub const TYPE_LONG_INTEGER: u8 = 0x03;
pub const TYPE_ENUMERATION: u8 = 0x05;
pub const TYPE_BOOLEAN: u8 = 0x06;
pub const TYPE_TEXT_STRING: u8 = 0x07;
pub const TYPE_BYTE_STRING: u8 = 0x08;
pub const TYPE_DATE_TIME: u8 = 0x09;
pub const TYPE_INTERVAL: u8 = 0x0A;

// --- Verified OASIS KMIP 2.1 Tags (§11.1 / Tag Enumeration) ---
pub const TAG_ACTIVATION_DATE: u32 = 0x420001;
pub const TAG_ATTRIBUTE: u32 = 0x420008;
pub const TAG_ATTRIBUTE_NAME: u32 = 0x42000A;
pub const TAG_ATTRIBUTE_VALUE: u32 = 0x42000B;
pub const TAG_BATCH_COUNT: u32 = 0x42000D;
pub const TAG_BATCH_ITEM: u32 = 0x42000F;
pub const TAG_BLOCK_CIPHER_MODE: u32 = 0x420011;
pub const TAG_CRYPTOGRAPHIC_ALGORITHM: u32 = 0x420028;
pub const TAG_CRYPTOGRAPHIC_PARAMETERS: u32 = 0x42002B;
pub const TAG_IV_COUNTER_NONCE: u32 = 0x42003D;
pub const TAG_NAME: u32 = 0x420053;
pub const TAG_NAME_TYPE: u32 = 0x420054;
pub const TAG_NAME_VALUE: u32 = 0x420055;
pub const TAG_OBJECT_TYPE: u32 = 0x420057;
pub const TAG_OPERATION: u32 = 0x42005C;
pub const TAG_PROTOCOL_VERSION: u32 = 0x420069;
pub const TAG_PROTOCOL_VERSION_MAJOR: u32 = 0x42006A;
pub const TAG_PROTOCOL_VERSION_MINOR: u32 = 0x42006B;
pub const TAG_REQUEST_HEADER: u32 = 0x420077;
pub const TAG_REQUEST_MESSAGE: u32 = 0x420078;
pub const TAG_REQUEST_PAYLOAD: u32 = 0x420079;
pub const TAG_RESPONSE_HEADER: u32 = 0x42007A;
pub const TAG_RESPONSE_MESSAGE: u32 = 0x42007B;
pub const TAG_RESPONSE_PAYLOAD: u32 = 0x42007C;
pub const TAG_RESULT_MESSAGE: u32 = 0x42007D;
pub const TAG_RESULT_REASON: u32 = 0x42007E;
pub const TAG_RESULT_STATUS: u32 = 0x42007F;
pub const TAG_STATE: u32 = 0x42008D;
pub const TAG_TIME_STAMP: u32 = 0x420092;
pub const TAG_UNIQUE_IDENTIFIER: u32 = 0x420094;
pub const TAG_DATA: u32 = 0x4200C2;
pub const TAG_RANDOM_IV: u32 = 0x4200C5;
pub const TAG_IV_LENGTH: u32 = 0x4200CD;
pub const TAG_TAG_LENGTH: u32 = 0x4200CE;
pub const TAG_AUTHENTICATED_ENCRYPTION_ADDITIONAL_DATA: u32 = 0x4200FE;
pub const TAG_AUTHENTICATED_ENCRYPTION_TAG: u32 = 0x4200FF;
pub const TAG_ATTRIBUTES: u32 = 0x420125;
pub const TAG_ATTRIBUTE_REFERENCE: u32 = 0x42013B;

// --- Verified OASIS KMIP 2.1 Enumerations ---
pub const OP_LOCATE: u32 = 0x0000_0008;
pub const OP_GET_ATTRIBUTES: u32 = 0x0000_000B;
pub const OP_DISCOVER_VERSIONS: u32 = 0x0000_001E;
pub const OP_ENCRYPT: u32 = 0x0000_001F;
pub const OP_DECRYPT: u32 = 0x0000_0020;

pub const RESULT_STATUS_SUCCESS: u32 = 0x0000_0000;
pub const RESULT_STATUS_OPERATION_FAILED: u32 = 0x0000_0001;

pub const RESULT_REASON_ITEM_NOT_FOUND: u32 = 0x0000_0001;
pub const RESULT_REASON_AUTHENTICATION_NOT_SUCCESSFUL: u32 = 0x0000_0003;
pub const RESULT_REASON_INVALID_MESSAGE: u32 = 0x0000_0004;
pub const RESULT_REASON_OPERATION_NOT_SUPPORTED: u32 = 0x0000_0005;
pub const RESULT_REASON_MISSING_DATA: u32 = 0x0000_0006;
pub const RESULT_REASON_INVALID_FIELD: u32 = 0x0000_0007;
pub const RESULT_REASON_FEATURE_NOT_SUPPORTED: u32 = 0x0000_0008;
pub const RESULT_REASON_CRYPTOGRAPHIC_FAILURE: u32 = 0x0000_000A;
pub const RESULT_REASON_ILLEGAL_OPERATION: u32 = 0x0000_000B;
pub const RESULT_REASON_PERMISSION_DENIED: u32 = 0x0000_000C;
pub const RESULT_REASON_OBJECT_ARCHIVED: u32 = 0x0000_000D;
pub const RESULT_REASON_INCOMPATIBLE_CRYPTOGRAPHIC_USAGE_MASK: u32 = 0x0000_0029;
pub const RESULT_REASON_OBJECT_DESTROYED: u32 = 0x0000_0036;
pub const RESULT_REASON_OBJECT_NOT_FOUND: u32 = 0x0000_0037;
pub const RESULT_REASON_NOT_AUTHORISED: u32 = 0x0000_0039;
pub const RESULT_REASON_WRONG_KEY_LIFECYCLE_STATE: u32 = 0x0000_0043;
pub const RESULT_REASON_GENERAL_FAILURE: u32 = 0x0000_0100;

pub const OBJECT_TYPE_SYMMETRIC_KEY: u32 = 0x0000_0002;
pub const NAME_TYPE_UNINTERPRETED_TEXT_STRING: u32 = 0x0000_0001;

pub const STATE_PRE_ACTIVE: u32 = 0x0000_0001;
pub const STATE_ACTIVE: u32 = 0x0000_0002;
pub const STATE_DEACTIVATED: u32 = 0x0000_0003;
pub const STATE_COMPROMISED: u32 = 0x0000_0004;
pub const STATE_DESTROYED: u32 = 0x0000_0005;
pub const STATE_DESTROYED_COMPROMISED: u32 = 0x0000_0006;

pub const CRYPTO_ALG_AES: u32 = 0x0000_0003;
pub const BLOCK_CIPHER_MODE_GCM: u32 = 0x0000_0009;
pub const BLOCK_CIPHER_MODE_AES_KEY_WRAP_PADDING: u32 = 0x0000_000C;

/// Error returned by [`decode_item`] or [`encode_item`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TtlvError {
    Truncated,
    FrameTooLarge(usize),
    MaxDepthExceeded,
    MaxItemsExceeded,
    UnknownType(u8),
    InvalidLength { item_type: u8, len: usize },
    NonZeroPadding,
    InvalidBoolean(u64),
    InvalidUtf8,
    TrailingBytes(usize),
    InvalidTag(u32),
}

impl fmt::Display for TtlvError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Truncated => write!(f, "truncated KMIP TTLV frame"),
            Self::FrameTooLarge(n) => {
                write!(f, "KMIP TTLV frame size {} exceeds max {}", n, KMIP_MAX_FRAME_LEN)
            }
            Self::MaxDepthExceeded => {
                write!(f, "KMIP TTLV structure nesting exceeds max depth {}", KMIP_MAX_DEPTH)
            }
            Self::MaxItemsExceeded => {
                write!(f, "KMIP TTLV item count exceeds max {}", KMIP_MAX_ITEMS)
            }
            Self::UnknownType(t) => write!(f, "unknown KMIP TTLV item type 0x{:02x}", t),
            Self::InvalidLength { item_type, len } => {
                write!(f, "invalid length {} for KMIP TTLV type 0x{:02x}", len, item_type)
            }
            Self::NonZeroPadding => write!(f, "non-zero padding byte in KMIP TTLV frame"),
            Self::InvalidBoolean(v) => write!(f, "invalid KMIP TTLV boolean value {}", v),
            Self::InvalidUtf8 => write!(f, "invalid UTF-8 in KMIP TTLV text string"),
            Self::TrailingBytes(n) => write!(f, "{} trailing bytes after KMIP TTLV item", n),
            Self::InvalidTag(t) => write!(f, "KMIP TTLV tag 0x{:x} does not fit in 24 bits", t),
        }
    }
}

impl std::error::Error for TtlvError {}

/// One decoded or constructed KMIP TTLV item.
/// Automatically zeroizes `ByteString` payloads on drop so plaintext keys are never left in heap.
#[derive(Clone, PartialEq, Eq)]
pub struct TtlvItem {
    pub tag: u32,
    pub value: TtlvValue,
}

impl fmt::Debug for TtlvItem {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TtlvItem")
            .field("tag", &format_args!("0x{:06x}", self.tag))
            .field("value", &self.value)
            .finish()
    }
}

impl Drop for TtlvItem {
    fn drop(&mut self) {
        if let TtlvValue::ByteString(ref mut b) = self.value {
            crate::sse::zeroize(b);
        }
    }
}

/// Typed value carried by a [`TtlvItem`].
#[derive(Clone, PartialEq, Eq)]
pub enum TtlvValue {
    Structure(Vec<TtlvItem>),
    Integer(i32),
    LongInteger(i64),
    Enumeration(u32),
    Boolean(bool),
    TextString(String),
    ByteString(Vec<u8>),
    DateTime(i64),
    Interval(u32),
}

impl fmt::Debug for TtlvValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Structure(children) => f.debug_tuple("Structure").field(children).finish(),
            Self::Integer(v) => f.debug_tuple("Integer").field(v).finish(),
            Self::LongInteger(v) => f.debug_tuple("LongInteger").field(v).finish(),
            Self::Enumeration(v) => f
                .debug_tuple("Enumeration")
                .field(&format_args!("0x{:08x}", v))
                .finish(),
            Self::Boolean(v) => f.debug_tuple("Boolean").field(v).finish(),
            Self::TextString(s) => f.debug_tuple("TextString").field(s).finish(),
            // Never print ByteString contents (may hold plaintext DEK!).
            Self::ByteString(b) => f
                .debug_tuple("ByteString")
                .field(&format_args!("<{} bytes>", b.len()))
                .finish(),
            Self::DateTime(v) => f.debug_tuple("DateTime").field(v).finish(),
            Self::Interval(v) => f.debug_tuple("Interval").field(v).finish(),
        }
    }
}

impl TtlvItem {
    pub fn structure(tag: u32, children: Vec<TtlvItem>) -> Self {
        Self {
            tag,
            value: TtlvValue::Structure(children),
        }
    }
    pub fn integer(tag: u32, v: i32) -> Self {
        Self {
            tag,
            value: TtlvValue::Integer(v),
        }
    }
    pub fn enumeration(tag: u32, v: u32) -> Self {
        Self {
            tag,
            value: TtlvValue::Enumeration(v),
        }
    }
    pub fn boolean(tag: u32, v: bool) -> Self {
        Self {
            tag,
            value: TtlvValue::Boolean(v),
        }
    }
    pub fn text(tag: u32, s: impl Into<String>) -> Self {
        Self {
            tag,
            value: TtlvValue::TextString(s.into()),
        }
    }
    pub fn bytes(tag: u32, b: impl Into<Vec<u8>>) -> Self {
        Self {
            tag,
            value: TtlvValue::ByteString(b.into()),
        }
    }
    pub fn datetime(tag: u32, secs: i64) -> Self {
        Self {
            tag,
            value: TtlvValue::DateTime(secs),
        }
    }

    pub fn children(&self) -> Option<&[TtlvItem]> {
        match &self.value {
            TtlvValue::Structure(c) => Some(c),
            _ => None,
        }
    }

    pub fn find(&self, tag: u32) -> Option<&TtlvItem> {
        self.children()?.iter().find(|c| c.tag == tag)
    }

    pub fn find_all(&self, tag: u32) -> impl Iterator<Item = &TtlvItem> {
        self.children()
            .unwrap_or(&[])
            .iter()
            .filter(move |c| c.tag == tag)
    }

    pub fn as_i32(&self) -> Option<i32> {
        match self.value {
            TtlvValue::Integer(v) => Some(v),
            _ => None,
        }
    }

    pub fn as_enum(&self) -> Option<u32> {
        match self.value {
            TtlvValue::Enumeration(v) => Some(v),
            _ => None,
        }
    }

    pub fn as_text(&self) -> Option<&str> {
        match &self.value {
            TtlvValue::TextString(s) => Some(s.as_str()),
            _ => None,
        }
    }

    pub fn as_bytes(&self) -> Option<&[u8]> {
        match &self.value {
            TtlvValue::ByteString(b) => Some(b.as_slice()),
            _ => None,
        }
    }

    pub fn as_datetime(&self) -> Option<i64> {
        match self.value {
            TtlvValue::DateTime(v) => Some(v),
            _ => None,
        }
    }
}

#[inline]
fn pad8(len: usize) -> usize {
    (8 - (len % 8)) % 8
}

/// Encodes one [`TtlvItem`] into `out`, enforcing the 1 MiB frame ceiling and 24-bit tag bound.
pub fn encode_item(item: &TtlvItem, out: &mut Vec<u8>) -> Result<(), TtlvError> {
    encode_item_inner(item, out, 0)
}

fn encode_item_inner(item: &TtlvItem, out: &mut Vec<u8>, depth: usize) -> Result<(), TtlvError> {
    if depth > KMIP_MAX_DEPTH {
        return Err(TtlvError::MaxDepthExceeded);
    }
    if item.tag > 0x00FF_FFFF {
        return Err(TtlvError::InvalidTag(item.tag));
    }
    let tag_bytes = item.tag.to_be_bytes();
    out.extend_from_slice(&tag_bytes[1..4]);

    match &item.value {
        TtlvValue::Structure(children) => {
            out.push(TYPE_STRUCTURE);
            let len_pos = out.len();
            out.extend_from_slice(&0u32.to_be_bytes());
            let body_start = out.len();
            for child in children {
                encode_item_inner(child, out, depth + 1)?;
            }
            let body_len = out.len() - body_start;
            if out.len() > KMIP_MAX_FRAME_LEN {
                return Err(TtlvError::FrameTooLarge(out.len()));
            }
            let len_u32 = u32::try_from(body_len).map_err(|_| TtlvError::FrameTooLarge(body_len))?;
            out[len_pos..len_pos + 4].copy_from_slice(&len_u32.to_be_bytes());
        }
        TtlvValue::Integer(v) => {
            out.push(TYPE_INTEGER);
            out.extend_from_slice(&4u32.to_be_bytes());
            out.extend_from_slice(&v.to_be_bytes());
            out.extend_from_slice(&[0u8; 4]);
        }
        TtlvValue::LongInteger(v) => {
            out.push(TYPE_LONG_INTEGER);
            out.extend_from_slice(&8u32.to_be_bytes());
            out.extend_from_slice(&v.to_be_bytes());
        }
        TtlvValue::Enumeration(v) => {
            out.push(TYPE_ENUMERATION);
            out.extend_from_slice(&4u32.to_be_bytes());
            out.extend_from_slice(&v.to_be_bytes());
            out.extend_from_slice(&[0u8; 4]);
        }
        TtlvValue::Boolean(v) => {
            out.push(TYPE_BOOLEAN);
            out.extend_from_slice(&8u32.to_be_bytes());
            out.extend_from_slice(&(u64::from(*v)).to_be_bytes());
        }
        TtlvValue::TextString(s) => {
            let b = s.as_bytes();
            let len_u32 = u32::try_from(b.len()).map_err(|_| TtlvError::FrameTooLarge(b.len()))?;
            out.push(TYPE_TEXT_STRING);
            out.extend_from_slice(&len_u32.to_be_bytes());
            out.extend_from_slice(b);
            let p = pad8(b.len());
            out.extend(std::iter::repeat_n(0u8, p));
        }
        TtlvValue::ByteString(b) => {
            let len_u32 = u32::try_from(b.len()).map_err(|_| TtlvError::FrameTooLarge(b.len()))?;
            out.push(TYPE_BYTE_STRING);
            out.extend_from_slice(&len_u32.to_be_bytes());
            out.extend_from_slice(b);
            let p = pad8(b.len());
            out.extend(std::iter::repeat_n(0u8, p));
        }
        TtlvValue::DateTime(v) => {
            out.push(TYPE_DATE_TIME);
            out.extend_from_slice(&8u32.to_be_bytes());
            out.extend_from_slice(&v.to_be_bytes());
        }
        TtlvValue::Interval(v) => {
            out.push(TYPE_INTERVAL);
            out.extend_from_slice(&4u32.to_be_bytes());
            out.extend_from_slice(&v.to_be_bytes());
            out.extend_from_slice(&[0u8; 4]);
        }
    }
    if out.len() > KMIP_MAX_FRAME_LEN {
        return Err(TtlvError::FrameTooLarge(out.len()));
    }
    Ok(())
}

/// Validates the 8-byte outer KMIP TTLV message header and returns the expected total frame
/// byte length (`8 + payload_len`) if within `KMIP_MAX_FRAME_LEN`.
pub fn parse_frame_header(hdr: &[u8; 8]) -> Result<(u32, u8, usize), TtlvError> {
    let tag = u32::from_be_bytes([0, hdr[0], hdr[1], hdr[2]]);
    let item_type = hdr[3];
    let len = u32::from_be_bytes([hdr[4], hdr[5], hdr[6], hdr[7]]) as usize;
    if item_type != TYPE_STRUCTURE {
        return Err(TtlvError::UnknownType(item_type));
    }
    if !len.is_multiple_of(8) {
        return Err(TtlvError::InvalidLength { item_type, len });
    }
    let total = 8usize
        .checked_add(len)
        .ok_or(TtlvError::FrameTooLarge(usize::MAX))?;
    if total > KMIP_MAX_FRAME_LEN {
        return Err(TtlvError::FrameTooLarge(total));
    }
    Ok((tag, item_type, total))
}

/// Decodes one complete KMIP TTLV frame, enforcing zero trailing bytes, depth <= 16,
/// items <= 1024, frame <= 1 MiB, and strict zero-padding.
pub fn decode_item(bytes: &[u8]) -> Result<TtlvItem, TtlvError> {
    if bytes.len() > KMIP_MAX_FRAME_LEN {
        return Err(TtlvError::FrameTooLarge(bytes.len()));
    }
    let mut pos = 0usize;
    let mut items = 0usize;
    let item = decode_at(bytes, &mut pos, 0, &mut items)?;
    if pos != bytes.len() {
        return Err(TtlvError::TrailingBytes(bytes.len() - pos));
    }
    Ok(item)
}

fn decode_at(
    bytes: &[u8],
    pos: &mut usize,
    depth: usize,
    items: &mut usize,
) -> Result<TtlvItem, TtlvError> {
    if depth > KMIP_MAX_DEPTH {
        return Err(TtlvError::MaxDepthExceeded);
    }
    *items += 1;
    if *items > KMIP_MAX_ITEMS {
        return Err(TtlvError::MaxItemsExceeded);
    }
    let hdr_end = pos.checked_add(8).ok_or(TtlvError::Truncated)?;
    if bytes.len() < hdr_end {
        return Err(TtlvError::Truncated);
    }
    let tag = u32::from_be_bytes([0, bytes[*pos], bytes[*pos + 1], bytes[*pos + 2]]);
    let item_type = bytes[*pos + 3];
    let len = u32::from_be_bytes([
        bytes[*pos + 4],
        bytes[*pos + 5],
        bytes[*pos + 6],
        bytes[*pos + 7],
    ]) as usize;
    *pos = hdr_end;

    let pad = match item_type {
        TYPE_STRUCTURE => {
            if !len.is_multiple_of(8) {
                return Err(TtlvError::InvalidLength { item_type, len });
            }
            0
        }
        TYPE_INTEGER | TYPE_ENUMERATION | TYPE_INTERVAL => {
            if len != 4 {
                return Err(TtlvError::InvalidLength { item_type, len });
            }
            4
        }
        TYPE_LONG_INTEGER | TYPE_BOOLEAN | TYPE_DATE_TIME => {
            if len != 8 {
                return Err(TtlvError::InvalidLength { item_type, len });
            }
            0
        }
        TYPE_TEXT_STRING | TYPE_BYTE_STRING => pad8(len),
        other => return Err(TtlvError::UnknownType(other)),
    };

    let val_end = pos.checked_add(len).ok_or(TtlvError::Truncated)?;
    let padded_end = val_end.checked_add(pad).ok_or(TtlvError::Truncated)?;
    if bytes.len() < padded_end {
        return Err(TtlvError::Truncated);
    }
    let val_slice = &bytes[*pos..val_end];
    let pad_slice = &bytes[val_end..padded_end];
    if pad_slice.iter().any(|&b| b != 0) {
        return Err(TtlvError::NonZeroPadding);
    }

    let value = match item_type {
        TYPE_STRUCTURE => {
            let mut inner_pos = *pos;
            let mut children = Vec::new();
            while inner_pos < val_end {
                let child = decode_at(&bytes[..val_end], &mut inner_pos, depth + 1, items)?;
                children.push(child);
            }
            TtlvValue::Structure(children)
        }
        TYPE_INTEGER => {
            TtlvValue::Integer(i32::from_be_bytes(val_slice.try_into().unwrap()))
        }
        TYPE_LONG_INTEGER => {
            TtlvValue::LongInteger(i64::from_be_bytes(val_slice.try_into().unwrap()))
        }
        TYPE_ENUMERATION => {
            TtlvValue::Enumeration(u32::from_be_bytes(val_slice.try_into().unwrap()))
        }
        TYPE_BOOLEAN => {
            let raw = u64::from_be_bytes(val_slice.try_into().unwrap());
            match raw {
                0 => TtlvValue::Boolean(false),
                1 => TtlvValue::Boolean(true),
                other => return Err(TtlvError::InvalidBoolean(other)),
            }
        }
        TYPE_TEXT_STRING => {
            let s = std::str::from_utf8(val_slice).map_err(|_| TtlvError::InvalidUtf8)?;
            TtlvValue::TextString(s.to_string())
        }
        TYPE_BYTE_STRING => TtlvValue::ByteString(val_slice.to_vec()),
        TYPE_DATE_TIME => {
            TtlvValue::DateTime(i64::from_be_bytes(val_slice.try_into().unwrap()))
        }
        TYPE_INTERVAL => {
            TtlvValue::Interval(u32::from_be_bytes(val_slice.try_into().unwrap()))
        }
        other => return Err(TtlvError::UnknownType(other)),
    };

    *pos = padded_end;
    Ok(TtlvItem { tag, value })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ttlv_roundtrip_all_types_and_alignment() {
        let msg = TtlvItem::structure(
            TAG_REQUEST_MESSAGE,
            vec![
                TtlvItem::structure(
                    TAG_REQUEST_HEADER,
                    vec![
                        TtlvItem::structure(
                            TAG_PROTOCOL_VERSION,
                            vec![
                                TtlvItem::integer(TAG_PROTOCOL_VERSION_MAJOR, 2),
                                TtlvItem::integer(TAG_PROTOCOL_VERSION_MINOR, 1),
                            ],
                        ),
                        TtlvItem::integer(TAG_BATCH_COUNT, 1),
                    ],
                ),
                TtlvItem::structure(
                    TAG_BATCH_ITEM,
                    vec![
                        TtlvItem::enumeration(TAG_OPERATION, OP_ENCRYPT),
                        TtlvItem::boolean(TAG_RANDOM_IV, true),
                        TtlvItem::text(TAG_UNIQUE_IDENTIFIER, "key-uuid-123"),
                        TtlvItem::bytes(TAG_DATA, vec![1, 2, 3, 4, 5]),
                        TtlvItem::datetime(TAG_ACTIVATION_DATE, 1_700_000_000),
                    ],
                ),
            ],
        );
        let mut buf = Vec::new();
        encode_item(&msg, &mut buf).unwrap();
        assert_eq!(buf.len() % 8, 0);
        let decoded = decode_item(&buf).unwrap();
        assert_eq!(decoded, msg);
    }

    #[test]
    fn ttlv_rejects_malformed_frames_and_bounds() {
        // Truncated
        assert_eq!(decode_item(&[0x42, 0x00, 0x78]).unwrap_err(), TtlvError::Truncated);
        // Non-zero padding on Integer
        let mut good = Vec::new();
        encode_item(&TtlvItem::integer(TAG_BATCH_COUNT, 1), &mut good).unwrap();
        good[15] = 0x01;
        assert_eq!(decode_item(&good).unwrap_err(), TtlvError::NonZeroPadding);
        // Invalid boolean value (2)
        let mut b = Vec::new();
        encode_item(&TtlvItem::boolean(TAG_RANDOM_IV, true), &mut b).unwrap();
        b[15] = 0x02;
        assert_eq!(decode_item(&b).unwrap_err(), TtlvError::InvalidBoolean(2));
        // Trailing garbage
        let mut t = Vec::new();
        encode_item(&TtlvItem::integer(TAG_BATCH_COUNT, 1), &mut t).unwrap();
        t.push(0x00);
        assert_eq!(decode_item(&t).unwrap_err(), TtlvError::TrailingBytes(1));
        // Max depth exceeded (17 nested structures)
        let mut deep = TtlvItem::structure(TAG_REQUEST_PAYLOAD, vec![]);
        for _ in 0..=KMIP_MAX_DEPTH {
            deep = TtlvItem::structure(TAG_REQUEST_MESSAGE, vec![deep]);
        }
        let mut deep_buf = Vec::new();
        assert_eq!(
            encode_item(&deep, &mut deep_buf).unwrap_err(),
            TtlvError::MaxDepthExceeded
        );
        // Craft raw depth > 16 frame and ensure decoder rejects without stack overflow
        let mut raw_deep = Vec::new();
        let levels = KMIP_MAX_DEPTH + 2;
        for i in 0..levels {
            let rem = ((levels - 1 - i) * 8) as u32;
            raw_deep.extend_from_slice(&[0x42, 0x00, 0x78, TYPE_STRUCTURE]);
            raw_deep.extend_from_slice(&rem.to_be_bytes());
        }
        assert_eq!(
            decode_item(&raw_deep).unwrap_err(),
            TtlvError::MaxDepthExceeded
        );
        // > KMIP_MAX_ITEMS items rejected
        let mut many = Vec::new();
        let count = KMIP_MAX_ITEMS + 2;
        let payload_len = (count * 16) as u32;
        many.extend_from_slice(&[0x42, 0x00, 0x78, TYPE_STRUCTURE]);
        many.extend_from_slice(&payload_len.to_be_bytes());
        for _ in 0..count {
            many.extend_from_slice(&[0x42, 0x00, 0x0D, TYPE_INTEGER, 0, 0, 0, 4, 0, 0, 0, 1, 0, 0, 0, 0]);
        }
        assert_eq!(decode_item(&many).unwrap_err(), TtlvError::MaxItemsExceeded);
        // > 1 MiB header rejected before allocating
        let big_hdr = [0x42, 0x00, 0x7B, TYPE_STRUCTURE, 0x00, 0x20, 0x00, 0x00];
        assert!(matches!(
            parse_frame_header(&big_hdr),
            Err(TtlvError::FrameTooLarge(_))
        ));
    }
}
