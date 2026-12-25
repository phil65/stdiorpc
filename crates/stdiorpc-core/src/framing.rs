use memchr::{memchr, memchr2};
use serde_json::value::RawValue;

pub const DEFAULT_MAX_FRAME_BYTES: usize = 16 * 1024 * 1024;
const MAX_CONTENT_LENGTH_HEADER_BYTES: usize = 8 * 1024;
const PREVIEW_LIMIT: usize = 256;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Framing {
    Ndjson,
    ContentLength,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SkipReason {
    InvalidUtf8,
    NonJson,
    Oversized,
    InvalidHeader,
}

impl SkipReason {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::InvalidUtf8 => "invalid_utf8",
            Self::NonJson => "non_json",
            Self::Oversized => "oversized",
            Self::InvalidHeader => "invalid_header",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DecodedItem {
    Frame(Vec<u8>),
    Skipped {
        reason: SkipReason,
        preview: Vec<u8>,
    },
}

pub enum DecodedSlice<'a> {
    Frame(&'a [u8]),
    Skipped {
        reason: SkipReason,
        preview: Vec<u8>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ClState {
    Headers,
    Body { expected: usize },
    DiscardBody { remaining: usize, emitted: bool },
}

/// Incremental, linear-time frame decoder supporting both NDJSON and LSP Content-Length framing.
///
/// Reuses its internal scratch buffer across frames so large payloads (e.g. 512 KiB–10 MiB)
/// don't reallocate per frame, and supports callback-based zero-copy slice delivery via `push_with`.
pub struct FrameDecoder {
    framing: Framing,
    max_frame_bytes: usize,
    skip_non_json: bool,
    /// When false (e.g. `rpc_mode`), skip redundant full-frame `RawValue` validation because the
    /// downstream RPC envelope parser validates the JSON in a single pass.
    validate_json_syntax: bool,
    buf: Vec<u8>,
    /// Start offset into `buf` for `Content-Length` consumption without shifting on every chunk.
    cl_pos: usize,
    /// NDJSON: discarding an oversized line until the next `\n`.
    discarding_line: bool,
    /// Content-Length parser state.
    cl_state: ClState,
    /// Preview prefix captured from the start of an oversized Content-Length body.
    discard_preview: Vec<u8>,
}

impl FrameDecoder {
    pub fn new(framing: Framing, max_frame_bytes: usize, skip_non_json: bool) -> Self {
        Self::with_options(framing, max_frame_bytes, skip_non_json, skip_non_json)
    }

    pub fn with_options(
        framing: Framing,
        max_frame_bytes: usize,
        skip_non_json: bool,
        validate_json_syntax: bool,
    ) -> Self {
        Self {
            framing,
            max_frame_bytes: max_frame_bytes.max(64),
            skip_non_json,
            validate_json_syntax,
            buf: Vec::with_capacity(64 * 1024),
            cl_pos: 0,
            discarding_line: false,
            cl_state: ClState::Headers,
            discard_preview: Vec::new(),
        }
    }

    pub fn push(&mut self, chunk: &[u8], out: &mut Vec<DecodedItem>) {
        self.push_with(chunk, |item| match item {
            DecodedSlice::Frame(s) => out.push(DecodedItem::Frame(s.to_vec())),
            DecodedSlice::Skipped { reason, preview } => {
                out.push(DecodedItem::Skipped { reason, preview });
            }
        });
    }

    pub fn finish(&mut self, out: &mut Vec<DecodedItem>) {
        self.finish_with(|item| match item {
            DecodedSlice::Frame(s) => out.push(DecodedItem::Frame(s.to_vec())),
            DecodedSlice::Skipped { reason, preview } => {
                out.push(DecodedItem::Skipped { reason, preview });
            }
        });
    }

    pub fn push_with<F: FnMut(DecodedSlice<'_>)>(&mut self, chunk: &[u8], mut on_item: F) {
        if chunk.is_empty() {
            return;
        }
        match self.framing {
            Framing::Ndjson => self.push_ndjson_with(chunk, &mut on_item),
            Framing::ContentLength => self.push_content_length_with(chunk, &mut on_item),
        }
    }

    pub fn finish_with<F: FnMut(DecodedSlice<'_>)>(&mut self, mut on_item: F) {
        match self.framing {
            Framing::Ndjson => {
                if !self.discarding_line && !self.buf.is_empty() {
                    let trimmed = trim_ascii_ws(&self.buf);
                    if !trimmed.is_empty() {
                        if let Some(reason) = self.validate_ndjson_bytes(trimmed) {
                            on_item(DecodedSlice::Skipped {
                                reason,
                                preview: preview_bytes(trimmed),
                            });
                        } else {
                            on_item(DecodedSlice::Frame(trimmed));
                        }
                    }
                }
            }
            Framing::ContentLength => {
                let avail = &self.buf[self.cl_pos..];
                match self.cl_state {
                    ClState::Headers => {
                        let trimmed = trim_ascii_ws(avail);
                        if !trimmed.is_empty() {
                            on_item(DecodedSlice::Skipped {
                                reason: SkipReason::InvalidHeader,
                                preview: preview_bytes(trimmed),
                            });
                        }
                    }
                    ClState::Body { .. } => {
                        on_item(DecodedSlice::Skipped {
                            reason: SkipReason::NonJson,
                            preview: preview_bytes(avail),
                        });
                    }
                    ClState::DiscardBody { emitted: false, .. } => {
                        on_item(DecodedSlice::Skipped {
                            reason: SkipReason::Oversized,
                            preview: std::mem::take(&mut self.discard_preview),
                        });
                    }
                    ClState::DiscardBody { .. } => {}
                }
            }
        }
        self.buf.clear();
        self.cl_pos = 0;
        self.discarding_line = false;
        self.cl_state = ClState::Headers;
        self.discard_preview.clear();
    }

    fn push_ndjson_with<F: FnMut(DecodedSlice<'_>)>(&mut self, mut chunk: &[u8], on_item: &mut F) {
        while !chunk.is_empty() {
            if self.discarding_line {
                if let Some(nl) = memchr(b'\n', chunk) {
                    self.discarding_line = false;
                    chunk = &chunk[nl + 1..];
                } else {
                    return;
                }
                continue;
            }

            if let Some(nl) = memchr(b'\n', chunk) {
                let piece = &chunk[..nl];
                let total_len = self.buf.len() + piece.len();
                if total_len > self.max_frame_bytes {
                    let preview = preview_concat(&self.buf, piece);
                    self.buf.clear();
                    on_item(DecodedSlice::Skipped {
                        reason: SkipReason::Oversized,
                        preview,
                    });
                } else if self.buf.is_empty() {
                    // Fast path: whole frame arrived inside `chunk` -> zero buffer copy!
                    self.emit_ndjson_slice(piece, on_item);
                } else {
                    // Reuse `self.buf` capacity across large frames without reallocating.
                    self.buf.extend_from_slice(piece);
                    let trimmed = trim_ascii_ws(&self.buf);
                    if !trimmed.is_empty() {
                        if let Some(reason) = self.validate_ndjson_bytes(trimmed) {
                            on_item(DecodedSlice::Skipped {
                                reason,
                                preview: preview_bytes(trimmed),
                            });
                        } else {
                            on_item(DecodedSlice::Frame(trimmed));
                        }
                    }
                    self.buf.clear();
                }
                chunk = &chunk[nl + 1..];
            } else {
                if self.buf.len() + chunk.len() > self.max_frame_bytes {
                    let preview = preview_concat(&self.buf, chunk);
                    self.buf.clear();
                    self.discarding_line = true;
                    on_item(DecodedSlice::Skipped {
                        reason: SkipReason::Oversized,
                        preview,
                    });
                    return;
                }
                self.buf.extend_from_slice(chunk);
                return;
            }
        }
    }

    fn emit_ndjson_slice<F: FnMut(DecodedSlice<'_>)>(&self, raw: &[u8], on_item: &mut F) {
        let trimmed = trim_ascii_ws(raw);
        if trimmed.is_empty() {
            return;
        }
        if let Some(reason) = self.validate_ndjson_bytes(trimmed) {
            on_item(DecodedSlice::Skipped {
                reason,
                preview: preview_bytes(trimmed),
            });
            return;
        }
        on_item(DecodedSlice::Frame(trimmed));
    }

    fn validate_ndjson_bytes(&self, trimmed: &[u8]) -> Option<SkipReason> {
        if self.skip_non_json {
            let first = trimmed[0];
            if first != b'{' && first != b'[' {
                // Distinguish invalid UTF-8 from plain stray ASCII text.
                if std::str::from_utf8(trimmed).is_err() {
                    return Some(SkipReason::InvalidUtf8);
                }
                return Some(SkipReason::NonJson);
            }
        }
        if std::str::from_utf8(trimmed).is_err() {
            return Some(SkipReason::InvalidUtf8);
        }
        if self.validate_json_syntax && serde_json::from_slice::<&RawValue>(trimmed).is_err() {
            return Some(SkipReason::NonJson);
        }
        None
    }

    fn push_content_length_with<F: FnMut(DecodedSlice<'_>)>(
        &mut self,
        chunk: &[u8],
        on_item: &mut F,
    ) {
        self.buf.extend_from_slice(chunk);

        loop {
            let avail = &self.buf[self.cl_pos..];
            match self.cl_state {
                ClState::Headers => {
                    let Some(sep_idx) = find_header_end(avail) else {
                        if avail.len() > MAX_CONTENT_LENGTH_HEADER_BYTES {
                            let preview = preview_bytes(avail);
                            self.buf.clear();
                            self.cl_pos = 0;
                            on_item(DecodedSlice::Skipped {
                                reason: SkipReason::InvalidHeader,
                                preview,
                            });
                        }
                        break;
                    };

                    let header_slice = &avail[..sep_idx];
                    let parsed = parse_content_length(header_slice);
                    let invalid_preview = if parsed.is_none() {
                        preview_bytes(header_slice)
                    } else {
                        Vec::new()
                    };
                    self.cl_pos += sep_idx + 4;

                    match parsed {
                        Some(len) if len <= self.max_frame_bytes => {
                            self.cl_state = ClState::Body { expected: len };
                        }
                        Some(len) => {
                            self.discard_preview.clear();
                            self.cl_state = ClState::DiscardBody {
                                remaining: len,
                                emitted: false,
                            };
                        }
                        None => {
                            on_item(DecodedSlice::Skipped {
                                reason: SkipReason::InvalidHeader,
                                preview: invalid_preview,
                            });
                        }
                    }
                }
                ClState::Body { expected } => {
                    if avail.len() < expected {
                        break;
                    }
                    let body = &self.buf[self.cl_pos..self.cl_pos + expected];
                    if std::str::from_utf8(body).is_err() {
                        on_item(DecodedSlice::Skipped {
                            reason: SkipReason::InvalidUtf8,
                            preview: preview_bytes(body),
                        });
                    } else {
                        on_item(DecodedSlice::Frame(body));
                    }
                    self.cl_pos += expected;
                    self.cl_state = ClState::Headers;
                }
                ClState::DiscardBody { remaining, emitted } => {
                    let mut emitted = emitted;
                    if !emitted && !avail.is_empty() {
                        let need = PREVIEW_LIMIT
                            .saturating_sub(self.discard_preview.len())
                            .min(remaining)
                            .min(avail.len());
                        self.discard_preview.extend_from_slice(&avail[..need]);
                        if self.discard_preview.len() >= PREVIEW_LIMIT || avail.len() >= remaining {
                            let preview = std::mem::take(&mut self.discard_preview);
                            on_item(DecodedSlice::Skipped {
                                reason: SkipReason::Oversized,
                                preview,
                            });
                            emitted = true;
                        }
                    }
                    if avail.len() < remaining {
                        let skip = avail.len();
                        self.buf.clear();
                        self.cl_pos = 0;
                        self.cl_state = ClState::DiscardBody {
                            remaining: remaining - skip,
                            emitted,
                        };
                        break;
                    }
                    self.cl_pos += remaining;
                    self.cl_state = ClState::Headers;
                }
            }
        }

        if self.cl_pos > 0 {
            if self.cl_pos >= self.buf.len() {
                self.buf.clear();
                self.cl_pos = 0;
            } else if self.cl_pos >= 64 * 1024 {
                self.buf.drain(..self.cl_pos);
                self.cl_pos = 0;
            }
        }
    }
}

/// Encodes a single outgoing JSON payload into `out` according to `framing`.
pub fn encode_frame_into(framing: Framing, payload: &[u8], out: &mut Vec<u8>) {
    match framing {
        Framing::Ndjson => {
            if memchr2(b'\r', b'\n', payload).is_none() {
                out.reserve(payload.len() + 1);
                out.extend_from_slice(payload);
                out.push(b'\n');
            } else {
                out.reserve(payload.len() + 1);
                for &b in payload {
                    out.push(if b == b'\r' || b == b'\n' { b' ' } else { b });
                }
                out.push(b'\n');
            }
        }
        Framing::ContentLength => {
            use std::io::Write;
            out.reserve(payload.len() + 32);
            let _ = write!(out, "Content-Length: {}\r\n\r\n", payload.len());
            out.extend_from_slice(payload);
        }
    }
}

fn trim_ascii_ws(mut slice: &[u8]) -> &[u8] {
    while let Some(&first) = slice.first() {
        if first.is_ascii_whitespace() {
            slice = &slice[1..];
        } else {
            break;
        }
    }
    while let Some(&last) = slice.last() {
        if last.is_ascii_whitespace() {
            slice = &slice[..slice.len() - 1];
        } else {
            break;
        }
    }
    slice
}

fn preview_bytes(slice: &[u8]) -> Vec<u8> {
    let end = slice.len().min(PREVIEW_LIMIT);
    slice[..end].to_vec()
}

fn preview_concat(first: &[u8], second: &[u8]) -> Vec<u8> {
    let take_first = first.len().min(PREVIEW_LIMIT);
    let take_second = second.len().min(PREVIEW_LIMIT - take_first);
    let mut out = Vec::with_capacity(take_first + take_second);
    out.extend_from_slice(&first[..take_first]);
    out.extend_from_slice(&second[..take_second]);
    out
}

fn find_header_end(buf: &[u8]) -> Option<usize> {
    if buf.len() < 4 {
        return None;
    }
    buf.windows(4).position(|w| w == b"\r\n\r\n")
}

/// Finds the `Content-Length` value in a header block.
///
/// Takes the last `content-length:` (any case) that doesn't continue a longer header name, so
/// bytes glued in front of the header still resync the stream: stray text a server printed to
/// stdout (`Starting server...\nContent-Length: 42`) or the tail of a body whose declared length
/// was too short (`...}Content-Length: 42`). Matching only whole `\r\n`-separated lines would
/// turn every following body into the next "header" and lose all later frames.
fn parse_content_length(header_bytes: &[u8]) -> Option<usize> {
    const NAME: &[u8] = b"content-length:";
    let pos = header_bytes
        .windows(NAME.len())
        .enumerate()
        .rev()
        .find(|&(i, w)| {
            w.eq_ignore_ascii_case(NAME)
                && (i == 0 || {
                    let prev = header_bytes[i - 1];
                    !(prev.is_ascii_alphanumeric() || prev == b'-' || prev == b'_')
                })
        })?
        .0;
    let rest = &header_bytes[pos + NAME.len()..];
    let end = memchr2(b'\r', b'\n', rest).unwrap_or(rest.len());
    std::str::from_utf8(&rest[..end])
        .ok()?
        .trim()
        .parse::<usize>()
        .ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ndjson_handles_split_chunks_crlf_and_stray_lines() {
        let mut dec = FrameDecoder::new(Framing::Ndjson, 1024, true);
        let mut out = Vec::new();
        dec.push(b"Loading plugin...\n{\"a\":", &mut out);
        dec.push(b"1}\r\n   \n{\"b\":2}\n", &mut out);
        dec.finish(&mut out);

        assert_eq!(out.len(), 3);
        assert!(matches!(
            out[0],
            DecodedItem::Skipped {
                reason: SkipReason::NonJson,
                ..
            }
        ));
        assert_eq!(out[1], DecodedItem::Frame(b"{\"a\":1}".to_vec()));
        assert_eq!(out[2], DecodedItem::Frame(b"{\"b\":2}".to_vec()));
    }

    #[test]
    fn ndjson_recovers_after_oversized_line_and_bad_utf8() {
        let mut dec = FrameDecoder::new(Framing::Ndjson, 64, true);
        let mut out = Vec::new();
        let big = vec![b'x'; 100];
        dec.push(&big, &mut out);
        dec.push(b"more\n", &mut out);
        dec.push(b"\xff\xfe\n{\"ok\":true}\n", &mut out);

        assert_eq!(out.len(), 3);
        assert!(matches!(
            out[0],
            DecodedItem::Skipped {
                reason: SkipReason::Oversized,
                ..
            }
        ));
        assert!(matches!(
            out[1],
            DecodedItem::Skipped {
                reason: SkipReason::InvalidUtf8,
                ..
            }
        ));
        assert_eq!(out[2], DecodedItem::Frame(b"{\"ok\":true}".to_vec()));
    }

    #[test]
    fn content_length_resyncs_after_stray_bytes_before_a_header() {
        let mut dec = FrameDecoder::new(Framing::ContentLength, 1024, false);
        let mut out = Vec::new();
        let mut wire = b"Starting language server...\n".to_vec();
        for body in [&br#"{"i":0}"#[..], br#"{"i":1}"#] {
            encode_frame_into(Framing::ContentLength, body, &mut wire);
        }
        // A short Content-Length leaves the body's tail glued to the next header.
        wire.extend_from_slice(b"Content-Length: 5\r\n\r\n{\"i\":2}");
        encode_frame_into(Framing::ContentLength, br#"{"i":3}"#, &mut wire);
        wire.extend_from_slice(b"X-Content-Length: 1\r\ncontent-length:7\r\n\r\n{\"i\":4}");
        for chunk in wire.chunks(3) {
            dec.push(chunk, &mut out);
        }
        assert_eq!(
            out,
            vec![
                DecodedItem::Frame(br#"{"i":0}"#.to_vec()),
                DecodedItem::Frame(br#"{"i":1}"#.to_vec()),
                DecodedItem::Frame(br#"{"i":"#.to_vec()),
                DecodedItem::Frame(br#"{"i":3}"#.to_vec()),
                DecodedItem::Frame(br#"{"i":4}"#.to_vec()),
            ]
        );
    }

    #[test]
    fn content_length_handles_incremental_headers_and_body() {
        let mut dec = FrameDecoder::new(Framing::ContentLength, 1024, false);
        let mut out = Vec::new();
        let mut wire = Vec::new();
        encode_frame_into(
            Framing::ContentLength,
            br#"{"jsonrpc":"2.0","id":1}"#,
            &mut wire,
        );
        encode_frame_into(
            Framing::ContentLength,
            br#"{"jsonrpc":"2.0","id":2}"#,
            &mut wire,
        );

        for chunk in wire.chunks(5) {
            dec.push(chunk, &mut out);
        }
        assert_eq!(
            out,
            vec![
                DecodedItem::Frame(br#"{"jsonrpc":"2.0","id":1}"#.to_vec()),
                DecodedItem::Frame(br#"{"jsonrpc":"2.0","id":2}"#.to_vec()),
            ]
        );
    }

    #[test]
    fn content_length_oversized_preview_contains_body_prefix() {
        let mut dec = FrameDecoder::new(Framing::ContentLength, 64, false);
        let mut out = Vec::new();
        let body = format!(
            r#"{{"jsonrpc":"2.0","id":42,"result":"{}"}}"#,
            "x".repeat(200)
        );
        let mut wire = Vec::new();
        encode_frame_into(Framing::ContentLength, body.as_bytes(), &mut wire);
        encode_frame_into(Framing::ContentLength, br#"{"ok":true}"#, &mut wire);

        for chunk in wire.chunks(7) {
            dec.push(chunk, &mut out);
        }
        assert_eq!(out.len(), 2);
        match &out[0] {
            DecodedItem::Skipped { reason, preview } => {
                assert_eq!(*reason, SkipReason::Oversized);
                assert!(preview.starts_with(br#"{"jsonrpc":"2.0","id":42,"result":"#));
            }
            other => panic!("expected Skipped, got {other:?}"),
        }
        assert_eq!(out[1], DecodedItem::Frame(br#"{"ok":true}"#.to_vec()));
    }

    #[test]
    fn content_length_reports_truncated_body_and_header_at_eof() {
        let mut dec = FrameDecoder::new(Framing::ContentLength, 1024, false);
        let mut out = Vec::new();
        dec.push(b"Content-Length: 50\r\n\r\n{\"a\":1", &mut out);
        dec.finish(&mut out);
        assert_eq!(
            out,
            vec![DecodedItem::Skipped {
                reason: SkipReason::NonJson,
                preview: br#"{"a":1"#.to_vec(),
            }]
        );

        out.clear();
        dec.push(b"Content-Length: 50\r\n", &mut out);
        dec.finish(&mut out);
        assert_eq!(
            out,
            vec![DecodedItem::Skipped {
                reason: SkipReason::InvalidHeader,
                preview: b"Content-Length: 50".to_vec(),
            }]
        );
    }
}
