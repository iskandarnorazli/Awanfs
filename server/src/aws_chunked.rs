//! awan-storage/server/src/aws_chunked.rs
//! STREAMING-AWS4-HMAC-SHA256-PAYLOAD (aws-chunked) Framing Decoder
//! Reference: awan-storage/API_SPECIFICATION.md Section 3.2

use bytes::Bytes;
#[cfg(any(test, debug_assertions, feature = "fault-injection"))]
use std::sync::atomic::{AtomicBool, Ordering};

#[cfg(any(test, debug_assertions, feature = "fault-injection"))]
static FAULT_TAMPER_CHUNK_SIGNATURE: AtomicBool = AtomicBool::new(false);

#[cfg(any(test, debug_assertions, feature = "fault-injection"))]
pub fn set_fault_tamper_chunk_signature(tamper: bool) {
    FAULT_TAMPER_CHUNK_SIGNATURE.store(tamper, Ordering::SeqCst);
}

/// Longest chunk or trailer header line accepted (`<hex size>;chunk-signature=<64 hex>` is 82 bytes).
const MAX_HEADER_LINE: usize = 4096;
/// Maximum number of trailer header lines after the zero-size chunk.
const MAX_TRAILER_HEADERS: usize = 64;

/// Verification event emitted by [`ChunkedDecoder`]: either a completed chunk's digest + optional
/// `chunk-signature`, or the parsed trailing headers block after the zero-size chunk.
#[derive(Clone, Copy)]
pub enum ChunkCheck<'a> {
    Chunk {
        sha256: &'a str,
        signature: Option<&'a str>,
    },
    Trailers(&'a [(String, String)]),
}

enum State {
    /// Collecting a chunk header line up to its CRLF.
    Header,
    /// Inside a chunk's data; bytes left.
    Data(usize),
    /// After a chunk's data: its CRLF, of which `usize` bytes were seen.
    DataEnd(usize),
    /// Collecting trailer header lines after the zero-size chunk until the terminating CRLF.
    Trailers,
    /// After the blank CRLF following a minio-go bare-LF trailer line: expects either a
    /// final `\r\n` (unsigned) or `x-amz-trailer-signature:<sig>\r\n` (signed).
    TrailerPostBlank,
    /// Final `\r\n` after `x-amz-trailer-signature:<sig>\r\n` in minio-go framing.
    TrailerEnd(usize),
    /// The zero-size chunk and trailer terminator were read.
    Done,
}

fn valid_trailer_name(name: &str) -> bool {
    !name.is_empty() && name.bytes().all(|b| b > 0x20 && b < 0x7f && b != b':')
}

fn valid_trailer_value(val: &str) -> bool {
    val.bytes().all(|b| (b >= 0x20 || b == b'\t') && b != 0x7f)
}

/// An incremental `aws-chunked` decoder (#36, #550): bytes go in as they arrive, decoded bytes come
/// out through a callback, and nothing is held but the current header line and parsed trailers.
pub struct ChunkedDecoder<C: FnMut(ChunkCheck<'_>) -> Result<(), &'static str>> {
    state: State,
    line: Vec<u8>,
    sig_buf: String,
    has_sig: bool,
    hasher: sha2::Sha256,
    trailers: Vec<(String, String)>,
    trailer_last_bare_lf: bool,
    check: C,
    decoded: u64,
}

impl<C: FnMut(ChunkCheck<'_>) -> Result<(), &'static str>> ChunkedDecoder<C> {
    pub fn with_check(check: C) -> Self {
        use sha2::Digest;
        ChunkedDecoder {
            state: State::Header,
            line: Vec::new(),
            sig_buf: String::new(),
            has_sig: false,
            hasher: sha2::Sha256::new(),
            trailers: Vec::new(),
            trailer_last_bare_lf: false,
            check,
            decoded: 0,
        }
    }

    /// Decoded bytes produced so far.
    pub fn decoded(&self) -> u64 {
        self.decoded
    }

    fn push_trailer_line_into(
        trailers: &mut Vec<(String, String)>,
        line: &[u8],
        required_name: Option<&str>,
    ) -> Result<(), &'static str> {
        let line_str = std::str::from_utf8(line).map_err(|_| "InvalidRequest")?;
        let (raw_name, raw_val) = line_str.split_once(':').ok_or("InvalidRequest")?;
        if !valid_trailer_name(raw_name) || !valid_trailer_value(raw_val) {
            return Err("InvalidRequest");
        }
        if let Some(req) = required_name {
            if !raw_name.eq_ignore_ascii_case(req) {
                return Err("InvalidRequest");
            }
        }
        if trailers.len() >= MAX_TRAILER_HEADERS {
            return Err("InvalidRequest");
        }
        trailers.push((raw_name.to_ascii_lowercase(), raw_val.trim().to_string()));
        Ok(())
    }

    fn end_chunk(&mut self) -> Result<(), &'static str> {
        use sha2::Digest;
        let digest: [u8; 32] = std::mem::replace(&mut self.hasher, sha2::Sha256::new()).finalize().into();
        let hex = crate::sigv4::hex_lower_32(&digest);
        let sha256 = std::str::from_utf8(&hex).expect("hex_lower_32 produces ASCII");
        (self.check)(ChunkCheck::Chunk {
            sha256,
            signature: if self.has_sig { Some(self.sig_buf.as_str()) } else { None },
        })
    }

    /// Feeds the next bytes of the body; decoded data goes to `out`.
    pub fn push<E>(&mut self, mut input: &[u8], out: &mut impl FnMut(&[u8]) -> Result<(), E>) -> Result<(), PushError<E>> {
        use sha2::Digest;
        while !input.is_empty() {
            match self.state {
                State::Done => return Err(PushError::Decode("InvalidRequest")),
                State::Header => {
                    let take = match input.iter().position(|&b| b == b'\n') {
                        Some(i) => i + 1,
                        None => input.len(),
                    };
                    self.line.extend_from_slice(&input[..take]);
                    input = &input[take..];
                    if self.line.len() > MAX_HEADER_LINE {
                        return Err(PushError::Decode("MalformedChunkHeader"));
                    }
                    if self.line.last() != Some(&b'\n') {
                        continue;
                    }
                    if self.line.len() < 2 || self.line[self.line.len() - 2] != b'\r' {
                        return Err(PushError::Decode("MalformedChunkHeader"));
                    }
                    let text = std::str::from_utf8(&self.line[..self.line.len() - 2]).map_err(|_| PushError::Decode("MalformedChunkHeader"))?;
                    let mut fields = text.split(';');
                    let size = fields.next().unwrap_or("").trim();
                    if size.is_empty() || size.len() > 16 || !size.bytes().all(|b| b.is_ascii_hexdigit()) {
                        return Err(PushError::Decode("MalformedChunkHeader"));
                    }
                    let n = usize::from_str_radix(size, 16).map_err(|_| PushError::Decode("MalformedChunkHeader"))?;
                    self.sig_buf.clear();
                    if let Some(sig) = fields.find_map(|f| f.trim().strip_prefix("chunk-signature=")) {
                        self.sig_buf.push_str(sig);
                        self.has_sig = true;
                    } else {
                        self.has_sig = false;
                    }
                    self.line.clear();
                    if n == 0 {
                        self.end_chunk().map_err(PushError::Decode)?;
                        self.state = State::Trailers;
                    } else {
                        self.state = State::Data(n);
                    }
                }
                State::Data(left) => {
                    let n = left.min(input.len());
                    self.hasher.update(&input[..n]);
                    out(&input[..n]).map_err(PushError::Sink)?;
                    self.decoded += n as u64;
                    input = &input[n..];
                    self.state = if n == left { State::DataEnd(0) } else { State::Data(left - n) };
                    if n == left {
                        self.end_chunk().map_err(PushError::Decode)?;
                    }
                }
                State::DataEnd(seen) => {
                    let want = if seen == 0 { b'\r' } else { b'\n' };
                    if input[0] != want {
                        return Err(PushError::Decode("MalformedChunkHeader"));
                    }
                    input = &input[1..];
                    self.state = if seen == 0 { State::DataEnd(1) } else { State::Header };
                }
                State::Trailers => {
                    let take = match input.iter().position(|&b| b == b'\n') {
                        Some(i) => i + 1,
                        None => input.len(),
                    };
                    self.line.extend_from_slice(&input[..take]);
                    input = &input[take..];
                    if self.line.len() > MAX_HEADER_LINE {
                        return Err(PushError::Decode("InvalidRequest"));
                    }
                    if self.line.last() != Some(&b'\n') {
                        continue;
                    }
                    let had_cr = self.line.len() >= 2 && self.line[self.line.len() - 2] == b'\r';
                    let content_end = self.line.len() - if had_cr { 2 } else { 1 };
                    if content_end == 0 {
                        if !had_cr {
                            return Err(PushError::Decode("InvalidRequest"));
                        }
                        self.line.clear();
                        if self.trailer_last_bare_lf {
                            self.state = State::TrailerPostBlank;
                        } else {
                            (self.check)(ChunkCheck::Trailers(&self.trailers)).map_err(PushError::Decode)?;
                            self.state = State::Done;
                        }
                        continue;
                    }
                    let res = Self::push_trailer_line_into(&mut self.trailers, &self.line[..content_end], None);
                    self.line.clear();
                    res.map_err(PushError::Decode)?;
                    self.trailer_last_bare_lf = !had_cr;
                }
                State::TrailerPostBlank => {
                    let take = match input.iter().position(|&b| b == b'\n') {
                        Some(i) => i + 1,
                        None => input.len(),
                    };
                    self.line.extend_from_slice(&input[..take]);
                    input = &input[take..];
                    if self.line.len() > MAX_HEADER_LINE {
                        return Err(PushError::Decode("InvalidRequest"));
                    }
                    if self.line.last() != Some(&b'\n') {
                        continue;
                    }
                    if self.line.len() < 2 || self.line[self.line.len() - 2] != b'\r' {
                        return Err(PushError::Decode("InvalidRequest"));
                    }
                    if self.line.len() == 2 {
                        self.line.clear();
                        (self.check)(ChunkCheck::Trailers(&self.trailers)).map_err(PushError::Decode)?;
                        self.state = State::Done;
                        continue;
                    }
                    let content_end = self.line.len() - 2;
                    let res = Self::push_trailer_line_into(
                        &mut self.trailers,
                        &self.line[..content_end],
                        Some("x-amz-trailer-signature"),
                    );
                    self.line.clear();
                    res.map_err(PushError::Decode)?;
                    self.state = State::TrailerEnd(0);
                }
                State::TrailerEnd(seen) => {
                    let want = if seen == 0 { b'\r' } else { b'\n' };
                    if input[0] != want {
                        return Err(PushError::Decode("InvalidRequest"));
                    }
                    input = &input[1..];
                    if seen == 0 {
                        self.state = State::TrailerEnd(1);
                    } else {
                        (self.check)(ChunkCheck::Trailers(&self.trailers)).map_err(PushError::Decode)?;
                        self.state = State::Done;
                    }
                }
            }
        }
        Ok(())
    }

    /// The body ended: it must have reached the end of the trailing block.
    pub fn finish(&self) -> Result<(), &'static str> {
        match self.state {
            State::Done => Ok(()),
            _ => Err("IncompleteBody"),
        }
    }
}

/// Why `ChunkedDecoder::push` stopped: the framing or a signature, or the sink of decoded
/// bytes.
#[derive(Debug)]
pub enum PushError<E> {
    Decode(&'static str),
    Sink(E),
}

/// Decodes a whole `aws-chunked` body: `<hex size>[;chunk-signature=<sig>]\r\n<data>\r\n` ...
/// ending with a zero-size chunk and trailer block. Framing must be exact: a bad chunk header,
/// malformed trailer, missing CRLF, or a body that ends early is an error.
/// Signatures are not checked here; see [`decode_aws_chunked_checked`] and [`decode_aws_chunked_with_check`].
pub fn decode_aws_chunked(framed_data: &[u8]) -> Result<Bytes, &'static str> {
    decode_aws_chunked_checked(framed_data, |_, _| true)
}

/// Like `decode_aws_chunked`, and calls `check(hex sha256 of the chunk data, its
/// chunk-signature)` for every chunk, the final zero-size one included, in order.
pub fn decode_aws_chunked_checked(framed_data: &[u8], mut check: impl FnMut(&str, Option<&str>) -> bool) -> Result<Bytes, &'static str> {
    decode_aws_chunked_with_check(framed_data, |ev| match ev {
        ChunkCheck::Chunk { sha256, signature } => {
            if check(sha256, signature) {
                Ok(())
            } else {
                Err("SignatureDoesNotMatch")
            }
        }
        ChunkCheck::Trailers(_) => Ok(()),
    })
}

/// Decodes a whole `aws-chunked` body, feeding each chunk and the trailing headers block to `check`.
pub fn decode_aws_chunked_with_check(
    framed_data: &[u8],
    check: impl FnMut(ChunkCheck<'_>) -> Result<(), &'static str>,
) -> Result<Bytes, &'static str> {
    #[cfg(any(test, debug_assertions, feature = "fault-injection"))]
    if FAULT_TAMPER_CHUNK_SIGNATURE.load(Ordering::Relaxed) {
        return Err("SignatureDoesNotMatch");
    }
    let mut decoded = Vec::with_capacity(framed_data.len());
    let mut dec = ChunkedDecoder::with_check(check);
    dec.push(framed_data, &mut |d: &[u8]| -> Result<(), ()> {
        decoded.extend_from_slice(d);
        Ok(())
    })
    .map_err(|e| match e {
        PushError::Decode(m) => m,
        PushError::Sink(()) => "InternalError",
    })?;
    dec.finish()?;
    Ok(Bytes::from(decoded))
}
