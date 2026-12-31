//! Byte-budgeted chunked snapshot streaming over `hio_rpc` bidirectional streams.

mod fetch;
mod serve;

use core::time::Duration;

pub(crate) use self::{
  fetch::{PulledSnapshot, SnapPullCtx, fetch_snap_stream},
  serve::{ServeSnap, parse_snap_req, serve_snap_stream},
};

/// Snapshot streaming limits shared by sender and receiver.
#[derive(Debug, Clone, Copy)]
pub(crate) struct SnapStreamCfg {
  pub(crate) chunk_byte: usize,
  pub(crate) max_queue_bytes: usize,
  pub(crate) max_total_bytes: usize,
  pub(crate) timeout: Duration,
}
