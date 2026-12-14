//! Single-core HTTP/2 client with explicit response trailer handling.
//!
//! One reader task and one writer task own the two halves of a TCP connection.
//! Incoming frames land in a per-stream queue; the reader never waits on a
//! caller and never sends credit before the caller consumed the bytes. The
//! writer drains queued frames in batches with `write_vec_all`, and the
//! outbound flow-control windows suspend `send_data` on a generation-tagged
//! [`Watch`] until the peer grants more credit.

mod conn;
mod proto;
mod pump;
mod stream;

use core::cell::Cell;

pub use conn::H2Cfg;
pub(crate) use conn::H2CoreConn;
use hio::{
  buf::LocalBuf,
  http::h2::frame::{
    self, CODE_CANCEL, CODE_COMPRESSION, CODE_FLOW, CODE_FRAME_SIZE, CODE_NO_ERROR, CODE_PROTOCOL,
    CODE_REFUSED, CODE_STREAM_CLOSED, FLAG_ACK, FLAG_END_HEADER, FLAG_END_STREAM, FLAG_PRIORITY,
    FRAME_CONTINUATION, FRAME_DATA, FRAME_GOAWAY, FRAME_HEADER, FRAME_PING, FRAME_PRIORITY,
    FRAME_PUSH_PROMISE, FRAME_RST_STREAM, FRAME_SETTING, FRAME_WINDOW_UPDATE, MAX_FRAME_SIZE,
    MAX_HEADER_BLOCK, MAX_STREAM_ID, MAX_WINDOW, PREFACE, SETTING_ENABLE_PUSH,
    SETTING_HEADER_TABLE, SETTING_INITIAL_WINDOW, SETTING_MAX_FRAME, SETTING_MAX_STREAM,
  },
  sync::Watch,
};
pub(crate) use proto::reset_error;
pub use stream::{GrpcReceiver, GrpcSender};

use crate::error::GrpcStatus;

/// Default per-stream receive window: 4 MiB.
const DEFAULT_WINDOW: u32 = 4 * 1024 * 1024;

/// Connection receive window: larger than any single stream so one stalled
/// consumer cannot starve the streams multiplexed beside it.
const CONN_RECV_WINDOW: u32 = 16 * 1024 * 1024;

/// Largest number of fields one decoded header block may carry.
const MAX_HEADER_FIELD_CNT: usize = 128;

/// Outbound frames per `write_vec_all` call.
const WRITE_BATCH_CNT: usize = 64;

/// Outbound bytes per `write_vec_all` call.
const WRITE_BATCH_BYTE_CNT: usize = 64 * 1024;

/// Largest number of informational `1xx` responses accepted per stream.
const MAX_INFO_CNT: u8 = 8;

/// Largest 31-bit flow-control increment.
const MAX_WINDOW_INC: u32 = 0x7fff_ffff;

/// Builds one `WINDOW_UPDATE` frame, clamping the increment to 31 bits.
fn window_frame(id: u32, inc: usize) -> LocalBuf {
  let inc = inc.min(MAX_WINDOW_INC as usize) as u32;
  frame::frame_buf(FRAME_WINDOW_UPDATE, 0, id, &inc.to_be_bytes())
}

/// Effective connection receive window advertised at startup.
#[inline]
const fn conn_initial_win(cfg: H2Cfg) -> u32 {
  if cfg.initial_window > CONN_RECV_WINDOW {
    cfg.initial_window
  } else {
    CONN_RECV_WINDOW
  }
}

/// Advances a generation-tagged gate and wakes every parked waiter.
///
/// [`Watch`] owns the version counter and the intrusive waiter list, so a
/// cancelled waiter unlinks itself and a notification racing with a snapshot
/// is never lost.
fn gate_bump(gate: &Watch<u64>) {
  let _ = gate.send_modify(|version| *version = version.wrapping_add(1));
}

/// Parks until the gate generation changes.
async fn gate_wait(gate: &Watch<u64>) {
  let seen = Cell::new(gate.version());
  let _ = gate.changed(&seen).await;
}

/// Final status carried by an end-of-stream event.
pub(crate) enum EndStatus {
  /// A well-formed `grpc-status` trailer.
  Status(GrpcStatus),
  /// The stream ended without any `grpc-status` trailer.
  Missing,
  /// The `grpc-status` value is not a valid integer code.
  Invalid,
}

/// Event delivered to one stream.
pub(crate) enum H2Event {
  /// Response `:status` pseudo-header.
  Head(u16),
  /// A body chunk together with the wire bytes it occupied.
  Data(LocalBuf, usize),
  /// End of the stream with the gRPC status parsed from the trailers.
  End(EndStatus),
  /// Stream was reset by the peer.
  Reset(u32),
  /// The connection ended before the stream finished.
  Closed,
}
