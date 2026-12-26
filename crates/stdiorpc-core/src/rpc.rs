use serde::Deserialize;
use serde_json::value::RawValue;

/// Validated JSON-RPC 2.0 request/response identifier.
///
/// Explicitly excludes booleans (`true`/`false`), which Python would otherwise alias to `int`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum RpcId {
    Int(i64),
    /// Arbitrary-precision JSON integer outside `i64` range (kept as raw JSON digits).
    BigInt(String),
    /// Non-integer finite JSON number such as `1.5` or `2.0` (kept as raw JSON text).
    Number(String),
    Str(String),
    Null,
    Invalid,
}

/// Zero-copy-parsed JSON-RPC 2.0 frame.
///
/// `params`, `result`, and `error` stay raw UTF-8 JSON bytes so Python can validate them
/// directly with `Model.model_validate_json(...)` in one pass (no intermediate `PyDict`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RpcFrame {
    Notification {
        method: String,
        params: Option<Vec<u8>>,
    },
    Request {
        id: RpcId,
        method: String,
        params: Option<Vec<u8>>,
    },
    InvalidMethodRequest {
        id: RpcId,
    },
    ResponseOk {
        id: RpcId,
        result: Vec<u8>,
    },
    ResponseErr {
        id: RpcId,
        error: Vec<u8>,
    },
    Batch,
    Invalid(Vec<u8>),
}

fn deserialize_present_raw<'de, D>(deserializer: D) -> Result<Option<&'de RawValue>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    <&'de RawValue>::deserialize(deserializer).map(Some)
}

#[derive(Deserialize)]
struct RawEnvelope<'a> {
    #[serde(borrow, default, deserialize_with = "deserialize_present_raw")]
    id: Option<&'a RawValue>,
    #[serde(borrow, default, deserialize_with = "deserialize_present_raw")]
    method: Option<&'a RawValue>,
    #[serde(borrow, default, deserialize_with = "deserialize_present_raw")]
    params: Option<&'a RawValue>,
    #[serde(borrow, default, deserialize_with = "deserialize_present_raw")]
    result: Option<&'a RawValue>,
    #[serde(borrow, default, deserialize_with = "deserialize_present_raw")]
    error: Option<&'a RawValue>,
}

fn is_json_integer_literal(s: &str) -> bool {
    let bytes = s.as_bytes();
    let digits = if bytes.first() == Some(&b'-') {
        &bytes[1..]
    } else {
        bytes
    };
    !digits.is_empty() && digits.iter().all(u8::is_ascii_digit)
}

fn parse_id(raw: &RawValue) -> RpcId {
    let s = raw.get().trim();
    if s == "null" {
        return RpcId::Null;
    }
    if s == "true" || s == "false" {
        return RpcId::Invalid;
    }
    if s.starts_with('"') {
        return serde_json::from_str::<String>(s)
            .map(RpcId::Str)
            .unwrap_or(RpcId::Invalid);
    }
    if let Ok(n) = s.parse::<i64>() {
        return RpcId::Int(n);
    }
    if matches!(s.as_bytes().first(), Some(b'-' | b'0'..=b'9')) {
        if is_json_integer_literal(s) {
            return RpcId::BigInt(s.to_owned());
        }
        if s.parse::<f64>().is_ok_and(f64::is_finite) {
            return RpcId::Number(s.to_owned());
        }
    }
    RpcId::Invalid
}

/// Normalizes an integral floating-point response id (e.g. `1.0` or `1e2`) to `RpcId::Int`
/// when it represents an exact `i64` integer, so peers that echo integer ids as floats still
/// match pending requests.
fn normalize_response_id(id: RpcId) -> RpcId {
    if let RpcId::Number(ref s) = id
        && let Ok(f) = s.parse::<f64>()
        && f.is_finite()
        && f.fract() == 0.0
        && (-9_223_372_036_854_775_808.0..9_223_372_036_854_775_808.0).contains(&f)
    {
        return RpcId::Int(f as i64);
    }
    id
}

/// Parses a single JSON-RPC 2.0 frame without allocating a DOM for `params`, `result`, or `error`.
pub fn parse_rpc_frame(raw: &[u8]) -> RpcFrame {
    let trimmed = trim_ascii_ws(raw);
    if trimmed.is_empty() {
        return RpcFrame::Invalid(Vec::new());
    }
    if trimmed[0] == b'[' {
        return if serde_json::from_slice::<&RawValue>(trimmed).is_ok() {
            RpcFrame::Batch
        } else {
            RpcFrame::Invalid(trimmed.to_vec())
        };
    }
    if trimmed[0] != b'{' {
        return RpcFrame::Invalid(trimmed.to_vec());
    }

    let Ok(env) = serde_json::from_slice::<RawEnvelope<'_>>(trimmed) else {
        return RpcFrame::Invalid(trimmed.to_vec());
    };

    if let Some(method_raw) = env.method {
        let method_str = serde_json::from_str::<String>(method_raw.get()).ok();
        let params = env.params.map(|p| p.get().as_bytes().to_vec());
        match (env.id, method_str) {
            (None, Some(method)) => RpcFrame::Notification { method, params },
            (Some(id_raw), Some(method)) => RpcFrame::Request {
                id: parse_id(id_raw),
                method,
                params,
            },
            (Some(id_raw), None) => RpcFrame::InvalidMethodRequest {
                id: parse_id(id_raw),
            },
            (None, None) => RpcFrame::Invalid(trimmed.to_vec()),
        }
    } else if let Some(id_raw) = env.id {
        let id = normalize_response_id(parse_id(id_raw));
        // JSON-RPC 1.0 requires `"error": null` in a successful response, and some servers still
        // send it.
        let is_error = |err: &&RawValue| err.get() != "null" || env.result.is_none();
        if let Some(err_raw) = env.error.filter(is_error) {
            RpcFrame::ResponseErr {
                id,
                error: err_raw.get().as_bytes().to_vec(),
            }
        } else if let Some(res_raw) = env.result {
            RpcFrame::ResponseOk {
                id,
                result: res_raw.get().as_bytes().to_vec(),
            }
        } else {
            RpcFrame::Invalid(trimmed.to_vec())
        }
    } else {
        RpcFrame::Invalid(trimmed.to_vec())
    }
}

fn write_rpc_id(id: &RpcId, out: &mut Vec<u8>) {
    match id {
        RpcId::Int(n) => {
            use std::io::Write;
            let _ = write!(out, "{n}");
        }
        RpcId::BigInt(raw) | RpcId::Number(raw) => {
            out.extend_from_slice(raw.as_bytes());
        }
        RpcId::Str(s) => {
            let _ = serde_json::to_writer(&mut *out, s);
        }
        RpcId::Null | RpcId::Invalid => out.extend_from_slice(b"null"),
    }
}

/// Wraps a raw JSON `params` slice (if any) into a JSON-RPC 2.0 request without re-parsing `params`.
pub fn encode_rpc_request(id: &RpcId, method: &str, params_json: Option<&[u8]>) -> Vec<u8> {
    let extra = params_json.map_or(0, |p| p.len() + 12);
    let mut out = Vec::with_capacity(48 + method.len() + extra);
    out.extend_from_slice(br#"{"jsonrpc":"2.0","id":"#);
    write_rpc_id(id, &mut out);
    out.extend_from_slice(br#","method":"#);
    let _ = serde_json::to_writer(&mut out, method);
    if let Some(params) = params_json {
        out.extend_from_slice(br#","params":"#);
        out.extend_from_slice(params);
    }
    out.push(b'}');
    out
}

/// Wraps a raw JSON `params` slice (if any) into a JSON-RPC 2.0 notification without re-parsing `params`.
pub fn encode_rpc_notification(method: &str, params_json: Option<&[u8]>) -> Vec<u8> {
    let extra = params_json.map_or(0, |p| p.len() + 12);
    let mut out = Vec::with_capacity(36 + method.len() + extra);
    out.extend_from_slice(br#"{"jsonrpc":"2.0","method":"#);
    let _ = serde_json::to_writer(&mut out, method);
    if let Some(params) = params_json {
        out.extend_from_slice(br#","params":"#);
        out.extend_from_slice(params);
    }
    out.push(b'}');
    out
}

/// Wraps a raw JSON `result` slice into a JSON-RPC 2.0 response without re-parsing `result`.
pub fn encode_rpc_response(id: &RpcId, result_json: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(36 + result_json.len());
    out.extend_from_slice(br#"{"jsonrpc":"2.0","id":"#);
    write_rpc_id(id, &mut out);
    out.extend_from_slice(br#","result":"#);
    out.extend_from_slice(result_json);
    out.push(b'}');
    out
}

/// Encodes a JSON-RPC 2.0 error response with optional raw JSON `data`.
pub fn encode_rpc_error(id: &RpcId, code: i64, message: &str, data_json: Option<&[u8]>) -> Vec<u8> {
    use std::io::Write;
    let extra = data_json.map_or(0, |d| d.len() + 8);
    let mut out = Vec::with_capacity(64 + message.len() + extra);
    out.extend_from_slice(br#"{"jsonrpc":"2.0","id":"#);
    write_rpc_id(id, &mut out);
    let _ = write!(out, r#","error":{{"code":{code},"message":"#);
    let _ = serde_json::to_writer(&mut out, message);
    if let Some(data) = data_json {
        out.extend_from_slice(br#","data":"#);
        out.extend_from_slice(data);
    }
    out.extend_from_slice(b"}}");
    out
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_request_notification_and_responses_zero_copy() {
        let notif = parse_rpc_frame(
            br#"{"jsonrpc":"2.0","method":"session/update","params":{"text":"hi"}}"#,
        );
        assert_eq!(
            notif,
            RpcFrame::Notification {
                method: "session/update".into(),
                params: Some(br#"{"text":"hi"}"#.to_vec()),
            }
        );

        let req = parse_rpc_frame(
            br#"{"jsonrpc":"2.0","id":7,"method":"fs/read","params":{"path":"a.py"}}"#,
        );
        assert_eq!(
            req,
            RpcFrame::Request {
                id: RpcId::Int(7),
                method: "fs/read".into(),
                params: Some(br#"{"path":"a.py"}"#.to_vec()),
            }
        );

        let ok = parse_rpc_frame(br#"{"jsonrpc":"2.0","id":"req-1","result":{"ok":true}}"#);
        assert_eq!(
            ok,
            RpcFrame::ResponseOk {
                id: RpcId::Str("req-1".into()),
                result: br#"{"ok":true}"#.to_vec(),
            }
        );

        let err = parse_rpc_frame(
            br#"{"jsonrpc":"2.0","id":7,"error":{"code":-32601,"message":"nope"}}"#,
        );
        assert_eq!(
            err,
            RpcFrame::ResponseErr {
                id: RpcId::Int(7),
                error: br#"{"code":-32601,"message":"nope"}"#.to_vec(),
            }
        );
    }

    #[test]
    fn rejects_bool_ids_and_detects_batches_and_non_string_methods() {
        let bool_id = parse_rpc_frame(br#"{"jsonrpc":"2.0","id":true,"method":"ping"}"#);
        assert_eq!(
            bool_id,
            RpcFrame::Request {
                id: RpcId::Invalid,
                method: "ping".into(),
                params: None,
            }
        );

        assert_eq!(
            parse_rpc_frame(br#"[{"jsonrpc":"2.0","id":1,"method":"ping"}]"#),
            RpcFrame::Batch
        );

        assert_eq!(
            parse_rpc_frame(br#"{"jsonrpc":"2.0","id":5,"method":123}"#),
            RpcFrame::InvalidMethodRequest { id: RpcId::Int(5) }
        );
    }

    #[test]
    fn preserves_explicit_json_null_for_result_id_and_method() {
        assert_eq!(
            parse_rpc_frame(br#"{"jsonrpc":"2.0","id":1,"result":null}"#),
            RpcFrame::ResponseOk {
                id: RpcId::Int(1),
                result: b"null".to_vec(),
            }
        );
        assert_eq!(
            parse_rpc_frame(br#"{"jsonrpc":"2.0","id":null,"method":"ping"}"#),
            RpcFrame::Request {
                id: RpcId::Null,
                method: "ping".into(),
                params: None,
            }
        );
        assert_eq!(
            parse_rpc_frame(br#"{"jsonrpc":"2.0","id":2,"method":null}"#),
            RpcFrame::InvalidMethodRequest { id: RpcId::Int(2) }
        );
    }

    #[test]
    fn null_error_next_to_a_result_is_a_success() {
        assert_eq!(
            parse_rpc_frame(br#"{"jsonrpc":"2.0","id":1,"result":{"ok":true},"error": null }"#),
            RpcFrame::ResponseOk {
                id: RpcId::Int(1),
                result: br#"{"ok":true}"#.to_vec(),
            }
        );
        assert_eq!(
            parse_rpc_frame(br#"{"id":1,"error":null,"result":null}"#),
            RpcFrame::ResponseOk {
                id: RpcId::Int(1),
                result: b"null".to_vec(),
            }
        );
        // JSON-RPC 1.0 errors come with `"result": null`
        assert_eq!(
            parse_rpc_frame(br#"{"id":1,"result":null,"error":{"code":1,"message":"no"}}"#),
            RpcFrame::ResponseErr {
                id: RpcId::Int(1),
                error: br#"{"code":1,"message":"no"}"#.to_vec(),
            }
        );
        assert_eq!(
            parse_rpc_frame(br#"{"id":1,"error":null}"#),
            RpcFrame::ResponseErr {
                id: RpcId::Int(1),
                error: b"null".to_vec(),
            }
        );
    }

    #[test]
    fn encodes_roundtrip_without_reparsing_payloads() {
        let req = encode_rpc_request(&RpcId::Int(42), "initialize", Some(br#"{"v":2}"#));
        assert_eq!(
            String::from_utf8(req).unwrap(),
            r#"{"jsonrpc":"2.0","id":42,"method":"initialize","params":{"v":2}}"#
        );

        let notif = encode_rpc_notification("$/cancel_request", None);
        assert_eq!(
            String::from_utf8(notif).unwrap(),
            r#"{"jsonrpc":"2.0","method":"$/cancel_request"}"#
        );

        let err = encode_rpc_error(
            &RpcId::Int(3),
            -32800,
            "Cancelled",
            Some(br#"{"why":"user"}"#),
        );
        assert_eq!(
            String::from_utf8(err).unwrap(),
            r#"{"jsonrpc":"2.0","id":3,"error":{"code":-32800,"message":"Cancelled","data":{"why":"user"}}}"#
        );
    }

    #[test]
    fn preserves_big_int_and_float_ids_and_normalizes_integral_response_ids() {
        assert_eq!(
            parse_rpc_frame(br#"{"jsonrpc":"2.0","id":9223372036854775808,"method":"ping"}"#),
            RpcFrame::Request {
                id: RpcId::BigInt("9223372036854775808".into()),
                method: "ping".into(),
                params: None,
            }
        );
        assert_eq!(
            parse_rpc_frame(br#"{"jsonrpc":"2.0","id":1.5,"method":"ping"}"#),
            RpcFrame::Request {
                id: RpcId::Number("1.5".into()),
                method: "ping".into(),
                params: None,
            }
        );
        assert_eq!(
            parse_rpc_frame(br#"{"jsonrpc":"2.0","id":1.0,"result":true}"#),
            RpcFrame::ResponseOk {
                id: RpcId::Int(1),
                result: b"true".to_vec(),
            }
        );
        assert_eq!(
            String::from_utf8(encode_rpc_response(
                &RpcId::BigInt("9223372036854775808".into()),
                b"1"
            ))
            .unwrap(),
            r#"{"jsonrpc":"2.0","id":9223372036854775808,"result":1}"#
        );
    }
}
