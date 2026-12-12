//! Single-core HTTP/2 client with explicit response trailer handling.
//!
//! One reader task and one writer task own the two halves of a TCP connection.
//! Incoming frames land in a per-stream queue; the reader never waits on a
//! caller and never sends credit before the caller consumed the bytes. The
//! writer drains queued frames in batches with `write_vec_all`, and the
//! outbound flow-control windows suspend `send_data` on an algebraic [`Gate`]
//! until the peer grants more credit.

mod conn;
mod frame;
mod proto;
mod pump;
mod stream;

use core::cell::Cell;

pub use conn::H2Cfg;
pub(crate) use conn::H2CoreConn;
use hio::{buf::LocalBuf, sync::Notify};
pub(crate) use proto::reset_error;
pub use stream::{GrpcReceiver, GrpcSender};

use crate::error::GrpcStatus;

/// Client preface of RFC 9113 section 3.4.
const PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";

/// Default per-stream receive window: 4 MiB.
const DEFAULT_WINDOW: u32 = 4 * 1024 * 1024;

/// Connection receive window: larger than any single stream so one stalled
/// consumer cannot starve the streams multiplexed beside it.
const CONN_RECV_WINDOW: u32 = 16 * 1024 * 1024;

/// Largest frame this client accepts from a peer.
const MAX_FRAME_SIZE: usize = 16_384;

/// Smallest frame size a peer may advertise.
const MIN_PEER_FRAME: usize = 16_384;

/// Length of one frame header.
const FRAME_HEAD_LEN: usize = 9;

/// Largest payload a frame header can describe: its length field is 24 bits.
const MAX_FRAME_LEN: usize = 0x00ff_ffff;

/// Bytes one read-ahead block holds.
const READ_AHEAD: usize = 2 * (MAX_FRAME_SIZE + FRAME_HEAD_LEN);

/// Spare bytes a refill keeps writable.
const MIN_READ: usize = 4096;

/// Largest header block assembled across `CONTINUATION` frames.
const MAX_HEADER_BLOCK: usize = 64 * 1024;

/// Largest number of fields one decoded header block may carry.
const MAX_HEADER_FIELD_CNT: usize = 128;

/// Outbound frames per `write_vec_all` call.
const WRITE_BATCH_CNT: usize = 64;

/// Outbound bytes per `write_vec_all` call.
const WRITE_BATCH_BYTE_CNT: usize = 64 * 1024;

/// Largest number of informational `1xx` responses accepted per stream.
const MAX_INFO_CNT: u8 = 8;

/// Frame types.
const FRAME_DATA: u8 = 0x0;
const FRAME_HEADER: u8 = 0x1;
const FRAME_PRIORITY: u8 = 0x2;
const FRAME_RST_STREAM: u8 = 0x3;
const FRAME_SETTING: u8 = 0x4;
const FRAME_PUSH_PROMISE: u8 = 0x5;
const FRAME_PING: u8 = 0x6;
const FRAME_GOAWAY: u8 = 0x7;
const FRAME_WINDOW_UPDATE: u8 = 0x8;
const FRAME_CONTINUATION: u8 = 0x9;

/// Frame flags.
const FLAG_END_STREAM: u8 = 0x1;
const FLAG_ACK: u8 = 0x1;
const FLAG_END_HEADER: u8 = 0x4;
const FLAG_PADDED: u8 = 0x8;
const FLAG_PRIORITY: u8 = 0x20;

/// Setting identifiers.
const SETTING_HEADER_TABLE: u16 = 0x1;
const SETTING_ENABLE_PUSH: u16 = 0x2;
const SETTING_MAX_CONCURRENT_STREAM: u16 = 0x3;
const SETTING_INITIAL_WINDOW: u16 = 0x4;
const SETTING_MAX_FRAME: u16 = 0x5;

/// `NO_ERROR` code.
const CODE_NO_ERROR: u32 = 0x0;
/// `PROTOCOL_ERROR` code.
const CODE_PROTOCOL: u32 = 0x1;
/// `FLOW_CONTROL_ERROR` code.
const CODE_FLOW: u32 = 0x3;
/// `STREAM_CLOSED` code.
const CODE_STREAM_CLOSED: u32 = 0x5;
/// `FRAME_SIZE_ERROR` code.
const CODE_FRAME_SIZE: u32 = 0x6;
/// `REFUSED_STREAM` code.
const CODE_REFUSED: u32 = 0x7;
/// `CANCEL` reset code.
const CODE_CANCEL: u32 = 0x8;
/// `COMPRESSION_ERROR` code.
const CODE_COMPRESSION: u32 = 0x9;

/// Largest legal stream identifier.
const MAX_STREAM_ID: u32 = 0x7fff_ffff;

/// Largest 31-bit flow-control window.
const MAX_WINDOW: i64 = 0x7fff_ffff;

/// Largest 31-bit flow-control increment.
const MAX_WINDOW_INC: u32 = 0x7fff_ffff;

/// Effective connection receive window advertised at startup.
#[inline]
const fn conn_initial_win(cfg: H2Cfg) -> u32 {
  if cfg.initial_window > CONN_RECV_WINDOW {
    cfg.initial_window
  } else {
    CONN_RECV_WINDOW
  }
}

/// Generation-tagged wakeup gate.
///
/// A waiter snapshots the current generation, re-checks its condition and only
/// parks while the generation is unchanged. A spurious wakeup therefore costs
/// one loop iteration instead of a busy retry on a stale signal, and a notify
/// that races with the snapshot is never lost because [`Gate::wait`] observes
/// the bumped generation before suspending.
struct Gate {
  epoch: Cell<u64>,
  notify: Notify,
}

impl Gate {
  /// Creates a gate at generation zero.
  #[inline]
  const fn new() -> Self {
    Self {
      epoch: Cell::new(0),
      notify: Notify::new(),
    }
  }

  /// Current generation.
  #[inline]
  fn epoch(&self) -> u64 {
    self.epoch.get()
  }

  /// Advances the generation and wakes every parked waiter.
  #[inline]
  fn bump(&self) {
    self.epoch.set(self.epoch.get().wrapping_add(1));
    self.notify.notify_waiter_li();
  }

  /// Parks until the generation differs from `seen`.
  async fn wait(&self, seen: u64) {
    while self.epoch.get() == seen {
      self.notify.notified().await;
    }
  }
}

/// Event delivered to one stream.
pub(crate) enum H2Event {
  /// Response `:status` pseudo-header.
  Head(u16),
  /// A body chunk together with the wire bytes it occupied.
  Data(LocalBuf, usize),
  /// End of the stream with the gRPC status from the trailers.
  End(Option<GrpcStatus>),
  /// Stream was reset by the peer.
  Reset(u32),
  /// The connection ended before the stream finished.
  Closed,
}
