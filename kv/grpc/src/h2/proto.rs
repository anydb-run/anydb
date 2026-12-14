//! HTTP/2 role adapter, HPACK validation and gRPC trailer status extraction.

use core::{ops::Range, str};
use std::rc::Rc;

use hio::buf::LocalBuf;
use hio_h2::{
  frame::{
    CODE_CANCEL, CODE_COMPRESSION, CODE_FLOW, CODE_NO_ERROR, CODE_PROTOCOL, CODE_REFUSED,
    CODE_STREAM_CLOSED, FLAG_END_STREAM, FRAME_RST_STREAM, Frame,
  },
  gate::Gate,
  hpack::HpackField,
  mux::conn::{Fail, Role, TXT_WINDOW_OVER},
};
use hio_http_base::grammar::{is_hop_field, parse_status_code};

use super::{
  EndStatus, H2Event, MAX_HEADER_FIELD_CNT,
  conn::{State, StreamSlot},
};
use crate::{
  error::{GrpcError, GrpcStatus, STATUS_CANCELLED},
  grpc::WireEncoding,
};

/// Peer closed the connection via `GOAWAY` with a non-zero error code.
const TXT_GOAWAY: &str = "peer sent GOAWAY";
/// `DATA` arrived after the stream already ended.
const TXT_DATA_CLOSED: &str = "DATA on a half-closed stream";
/// `DATA` arrived before the initial response head.
const TXT_DATA_NO_HEAD: &str = "DATA before response HEADERS";
/// `HEADERS` arrived after the stream already ended.
const TXT_HEAD_CLOSED: &str = "HEADERS on an ended stream";
/// HPACK decompression failed on a response block.
const TXT_HEAD_COMP: &str = "HPACK decompression failed";
/// Decoded header block exceeded the configured size or field limit.
const TXT_HEAD_LIST: &str = "header block exceeds limits";
/// Response header block violated HTTP/2 or gRPC header rules.
const TXT_BAD_HEAD: &str = "malformed gRPC response headers";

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

/// Client role driving `hio_h2::mux::Conn` for gRPC streams.
pub(super) struct GrpcRole<'a> {
  /// Configured per-stream receive window used to pace connection credit.
  pub(super) initial_window: u32,
  /// Wakes senders suspended on flow-control windows or stream termination.
  pub(super) send: &'a Gate,
  /// Wakes the writer task after outbound frames are queued.
  pub(super) write: &'a Gate,
}

impl GrpcRole<'_> {
  /// Flushes connection receive credit once it reaches half of `initial_window`.
  fn maybe_flush_conn_credit(&mut self, conn: &mut State) {
    let half = ((self.initial_window / 2) as usize).max(1);
    if conn.flow.credit >= half {
      conn.flush_credit(self);
    }
  }

  /// Pushes one event to `slot`, waking senders when it ends the stream.
  fn deliver_event(&self, slot: &Rc<StreamSlot>, event: H2Event) {
    let terminal = slot.extra.push_event(event);
    slot.gate.bump();
    if terminal {
      self.send.bump();
    }
  }
}

impl Role<super::stream::StreamExtra, ()> for GrpcRole<'_> {
  const HEAD_OPENS_STREAM: bool = false;

  fn on_data(&mut self, conn: &mut State, frame: Frame, full: i64, range: Range<usize>) -> bool {
    let wire = frame.payload.len();
    let data = frame.payload.slice(range);
    let Some(slot) = conn.stream_map.get(&frame.id).cloned() else {
      self.maybe_flush_conn_credit(conn);
      return true;
    };
    if slot.extra.is_ended() {
      self.reset(conn, &slot, CODE_STREAM_CLOSED, TXT_DATA_CLOSED);
      self.maybe_flush_conn_credit(conn);
      return true;
    }
    if !slot.extra.head_seen() {
      self.reset(conn, &slot, CODE_PROTOCOL, TXT_DATA_NO_HEAD);
      self.maybe_flush_conn_credit(conn);
      return true;
    }
    if !slot.flow.spend(full) {
      self.reset(conn, &slot, CODE_FLOW, TXT_WINDOW_OVER);
      self.maybe_flush_conn_credit(conn);
      return true;
    }
    let end = frame.flag & FLAG_END_STREAM != 0;
    slot.extra.push_data_and_maybe_end(data, wire, end);
    slot.gate.bump();
    if end {
      self.send.bump();
    }
    self.maybe_flush_conn_credit(conn);
    true
  }

  fn on_head(&mut self, conn: &mut State, id: u32, block: LocalBuf, end_stream: bool) -> bool {
    // Always decode the block first so the connection-scoped HPACK dynamic
    // table stays synchronized even when the target stream already ended.
    let decoded = match conn
      .decoder
      .decode_buf(&block, conn.max_header_block, MAX_HEADER_FIELD_CNT)
    {
      Ok(decoded) => decoded,
      Err(_) => return conn.fail_conn(self, CODE_COMPRESSION, TXT_HEAD_COMP),
    };
    if decoded.oversize || decoded.field_cnt_over {
      return conn.fail_conn(self, CODE_PROTOCOL, TXT_HEAD_LIST);
    }
    let Some(slot) = conn.stream_map.get(&id).cloned() else {
      conn.push_frame(
        self,
        FRAME_RST_STREAM,
        0,
        id,
        &CODE_STREAM_CLOSED.to_be_bytes(),
      );
      return true;
    };
    if slot.extra.is_ended() {
      self.reset(conn, &slot, CODE_STREAM_CLOSED, TXT_HEAD_CLOSED);
      return true;
    }
    if let Err(code) = finish_head(&slot, &decoded.field_li, end_stream) {
      return conn.fail_conn(self, code, TXT_BAD_HEAD);
    }
    slot.gate.bump();
    if slot.extra.is_ended() {
      self.send.bump();
    }
    true
  }

  fn reset(&mut self, conn: &mut State, slot: &Rc<StreamSlot>, code: u32, _detail: &'static str) {
    self.deliver_event(slot, H2Event::Reset(code));
    conn.push_frame(self, FRAME_RST_STREAM, 0, slot.id, &code.to_be_bytes());
  }

  fn abort(&mut self, _conn: &mut State, slot: &Rc<StreamSlot>, code: u32) {
    self.deliver_event(slot, H2Event::Reset(code));
  }

  fn fail_all(&mut self, conn: &mut State, _fail: Fail) {
    let mut woke = false;
    for slot in conn.stream_map.values() {
      if !slot.extra.is_ended() {
        slot.extra.push_event(H2Event::Closed);
        slot.gate.bump();
        woke = true;
      }
    }
    if woke {
      self.send.bump();
    }
  }

  fn accept_push(&mut self, _conn: &mut State, val: u32) -> bool {
    val == 0
  }

  fn peer_goaway(&mut self, conn: &mut State, last: u32, code: u32) -> bool {
    conn.goaway = true;
    for (&id, slot) in &conn.stream_map {
      if id > last {
        slot.extra.push_event(H2Event::Reset(code));
        slot.gate.bump();
      }
    }
    self.send.bump();
    if code != CODE_NO_ERROR {
      conn.fail_link(
        self,
        Fail {
          code,
          detail: TXT_GOAWAY,
          link_eof: false,
        },
      );
      return false;
    }
    true
  }

  fn wake_send(&self) {
    self.send.bump();
  }

  fn wake_write(&self) {
    self.write.bump();
  }
}

/// Validates one decoded header block and queues events on `slot`.
fn finish_head(
  slot: &Rc<StreamSlot>,
  field_li: &[HpackField],
  end_stream: bool,
) -> Result<(), u32> {
  let trailing = slot.extra.head_seen();
  let mut grpc_status = StatusCode::Absent;
  let mut grpc_message: Option<String> = None;
  let mut status_code: Option<u16> = None;
  let mut wire = WireEncoding::Identity;
  let mut regular_seen = false;
  for field in field_li {
    let name = field.name.as_slice();
    if name.is_empty() || is_hop_field(name) {
      return Err(CODE_PROTOCOL);
    }
    if name.starts_with(b":") {
      // Pseudo-headers must precede every regular field, and a response only
      // carries `:status`.
      if trailing || regular_seen || name != b":status" || status_code.is_some() {
        return Err(CODE_PROTOCOL);
      }
      status_code = parse_status_code(field.val.as_slice());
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
    slot
      .extra
      .push_event(H2Event::End(end_status(grpc_status, grpc_message)));
    return Ok(());
  }
  let http_status = status_code.ok_or(CODE_PROTOCOL)?;
  if (100..200).contains(&http_status) {
    if end_stream || !slot.extra.bump_info() {
      return Err(CODE_PROTOCOL);
    }
    return Ok(());
  }
  slot.extra.accept_head(wire, http_status);
  if end_stream {
    slot
      .extra
      .push_event(H2Event::End(end_status(grpc_status, grpc_message)));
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
