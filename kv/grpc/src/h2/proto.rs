//! HPACK header-block validation and gRPC status extraction.

use std::str;

use hio_req::HpackField;

use super::{CODE_CANCEL, CODE_NO_ERROR, CODE_PROTOCOL, CODE_REFUSED, EndStatus, H2Event};
use crate::{
  error::{GrpcError, GrpcStatus, STATUS_CANCELLED},
  grpc::WireEncoding,
  h2::conn::H2Shared,
};

/// Header names that HTTP/2 forbids on the wire.
fn is_forbidden_header(name: &[u8]) -> bool {
  matches!(
    name,
    b"connection" | b"keep-alive" | b"proxy-connection" | b"transfer-encoding" | b"upgrade"
  )
}

/// Parses a three-digit `:status` value.
fn parse_status(val: &[u8]) -> Option<u16> {
  if val.len() != 3 || !val.iter().all(u8::is_ascii_digit) {
    return None;
  }
  let mut out = 0u16;
  for digit in val {
    out = out * 10 + u16::from(*digit - b'0');
  }
  Some(out)
}

/// Parse state of the `grpc-status` field.
enum StatusCode {
  /// No `grpc-status` field was present.
  Absent,
  /// A well-formed integer code.
  Valid(i32),
  /// The field is present but not a valid code.
  Invalid,
}

impl StatusCode {
  /// Parses one `grpc-status` value, rejecting anything but an integer.
  fn parse(raw: &[u8]) -> Self {
    match str::from_utf8(raw)
      .ok()
      .and_then(|val| val.parse::<i32>().ok())
    {
      Some(code) => Self::Valid(code),
      None => Self::Invalid,
    }
  }
}

/// Builds the end-of-stream status from the parsed header fields.
fn end_status(code: StatusCode, message: Option<String>) -> EndStatus {
  match code {
    StatusCode::Valid(code) => EndStatus::Status(GrpcStatus {
      code,
      message: message.unwrap_or_default(),
    }),
    StatusCode::Invalid => EndStatus::Invalid,
    StatusCode::Absent => EndStatus::Missing,
  }
}

/// Decodes one complete header block and routes it to its stream.
///
/// `field_li` is already decoded so the connection-scoped HPACK table stays in
/// sync even for a block that belongs to a removed stream. Only the payload
/// values that matter (`grpc-message`) allocate.
pub(super) fn finish_head(
  shared: &H2Shared,
  id: u32,
  field_li: Vec<HpackField>,
  end_stream: bool,
) -> Result<(), u32> {
  let trailing = shared.head_seen(id);
  let mut grpc_status = StatusCode::Absent;
  let mut grpc_message: Option<String> = None;
  let mut status_code: Option<u16> = None;
  let mut wire = WireEncoding::Identity;
  let mut regular_seen = false;
  for field in field_li {
    let name = field.name.as_slice();
    if name.is_empty() || is_forbidden_header(name) {
      return Err(CODE_PROTOCOL);
    }
    if name.starts_with(b":") {
      // Pseudo-headers must precede every regular field, and a response only
      // carries `:status`.
      if trailing || regular_seen || name != b":status" || status_code.is_some() {
        return Err(CODE_PROTOCOL);
      }
      status_code = parse_status(field.val.as_slice());
      continue;
    }
    regular_seen = true;
    match name {
      b"te" if field.val.as_slice() != b"trailers" => return Err(CODE_PROTOCOL),
      b"grpc-status" => grpc_status = StatusCode::parse(field.val.as_slice()),
      b"grpc-message" => grpc_message = Some(percent_decode(field.val.as_slice())),
      b"grpc-encoding" if !trailing => {
        wire = str::from_utf8(field.val.as_slice())
          .map_or(WireEncoding::Unsupported, WireEncoding::from_header);
      }
      _ => {}
    }
  }
  if trailing {
    if !end_stream {
      return Err(CODE_PROTOCOL);
    }
    shared.push_event(id, H2Event::End(end_status(grpc_status, grpc_message)));
    return Ok(());
  }
  let http_status = status_code.ok_or(CODE_PROTOCOL)?;
  if !(100..=599).contains(&http_status) {
    return Err(CODE_PROTOCOL);
  }
  if (100..200).contains(&http_status) {
    if end_stream || !shared.bump_info(id) {
      return Err(CODE_PROTOCOL);
    }
    return Ok(());
  }
  shared.set_wire(id, wire);
  shared.mark_head(id);
  if end_stream {
    shared.push_event(id, H2Event::Head(http_status));
    shared.push_event(id, H2Event::End(end_status(grpc_status, grpc_message)));
  } else {
    shared.push_event(id, H2Event::Head(http_status));
  }
  Ok(())
}

/// Maps an HTTP/2 reset or `GOAWAY` code to a gRPC failure.
pub(crate) fn reset_error(code: u32) -> GrpcError {
  match code {
    CODE_NO_ERROR => GrpcError::Closed,
    CODE_REFUSED => GrpcError::Unavailable,
    CODE_CANCEL => GrpcError::status(GrpcStatus {
      code: STATUS_CANCELLED,
      message: String::from("stream cancelled"),
    }),
    _ => GrpcError::Unavailable,
  }
}

/// Decodes percent escapes used by `grpc-message`.
fn percent_decode(raw: &[u8]) -> String {
  let mut out = Vec::with_capacity(raw.len());
  let mut pos = 0;
  while pos < raw.len() {
    if raw[pos] == b'%' && pos + 2 < raw.len() {
      let hi = hex_val(raw[pos + 1]);
      let lo = hex_val(raw[pos + 2]);
      if let (Some(hi), Some(lo)) = (hi, lo) {
        out.push((hi << 4) | lo);
        pos += 3;
        continue;
      }
    }
    out.push(raw[pos]);
    pos += 1;
  }
  String::from_utf8_lossy(&out).into_owned()
}

/// Value of one hexadecimal digit.
fn hex_val(byte: u8) -> Option<u8> {
  match byte {
    b'0'..=b'9' => Some(byte - b'0'),
    b'a'..=b'f' => Some(byte - b'a' + 10),
    b'A'..=b'F' => Some(byte - b'A' + 10),
    _ => None,
  }
}
