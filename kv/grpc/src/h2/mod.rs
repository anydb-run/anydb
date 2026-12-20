//! Single-core HTTP/2 client with explicit response trailer handling.
//!
//! Connection state, header assembly, HPACK codecs, outbound batching and
//! backpressure live in `hio_h2::mux` and `hio_http_base::grammar`. This module
//! adapts that shared multiplexer to gRPC framing (`Head`, `Data`, `End` with
//! `grpc-status` trailers) while withholding per-stream `WINDOW_UPDATE` credit
//! until `GrpcReceiver` consumes each frame.

mod conn;
mod proto;
mod pump;
mod stream;

pub use conn::H2Cfg;
pub(crate) use conn::H2CoreConn;
use hio::buf::LocalBuf;
use hio_http_base::grammar::DEFAULT_MAX_FIELD_CNT;
pub(crate) use proto::reset_error;
pub use stream::{GrpcReceiver, GrpcSender};

use crate::error::GrpcStatus;

/// Default per-stream receive window: 4 MiB.
const DEFAULT_WINDOW: u32 = 4 * 1024 * 1024;

/// Default inbound `SETTINGS_MAX_FRAME_SIZE` advertised on TiKV/PD links: 256 KiB.
const DEFAULT_MAX_FRAME_SIZE: usize = 256 * 1024;

/// Connection receive window: larger than any single stream so one stalled
/// consumer cannot starve the streams multiplexed beside it.
const CONN_RECV_WINDOW: u32 = 16 * 1024 * 1024;

/// Largest number of fields one decoded header block may carry.
const MAX_HEADER_FIELD_CNT: usize = DEFAULT_MAX_FIELD_CNT;

/// Largest number of informational `1xx` responses accepted per stream.
const MAX_INFO_CNT: u8 = 8;

/// Effective connection receive window advertised at startup.
#[inline]
const fn conn_initial_win(cfg: H2Cfg) -> u32 {
  if cfg.initial_window > CONN_RECV_WINDOW {
    cfg.initial_window
  } else {
    CONN_RECV_WINDOW
  }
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
