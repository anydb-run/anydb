//! TiCDC `EventFeedV2` subscription over one API v2 keyspace.
//!
//! Every row is validated against the keyspace prefix before it is emitted, so
//! another org can never leak into this instance. Committed transactions
//! are released in strict `(commit_ts, start_ts)` order once the region
//! resolved watermark passes them.

mod client;
mod grpc;
mod watermark;

use anydb_kv_proto::cdcpb::EventRow;

pub use self::{
  client::CdcClient,
  grpc::GrpcCdcSource,
  watermark::{OldValueCache, ResolvedWatermark},
};
use crate::error::KvResult;

/// Mutation kind projected by the subscriber.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CdcOp {
  /// The row did not exist before.
  Insert,
  /// The row existed and was replaced.
  Update,
  /// The row was removed.
  Delete,
}

/// One committed change with the keyspace prefix already stripped.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CdcEvent {
  /// Transaction start timestamp.
  pub start_ts: u64,
  /// Commit timestamp.
  pub commit_ts: u64,
  /// Mutation kind.
  pub op: CdcOp,
  /// Logical key.
  pub key: Vec<u8>,
  /// New value, empty for a delete.
  pub value: Vec<u8>,
  /// Previous value when `OldValue` was requested.
  pub old_value: Option<Vec<u8>>,
  /// Transaction source marker.
  pub txn_source: u64,
}

/// One ordered batch of committed changes.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CdcBatch {
  /// Events ordered by `(commit_ts, start_ts)`.
  pub event_li: Vec<CdcEvent>,
  /// Resolved timestamp reached by this batch.
  pub resolved_ts: u64,
}

/// Request of one feed poll.
#[derive(Debug, Clone)]
pub struct CdcPollReq {
  /// Inclusive MemComparable observed start.
  pub observed_start: Vec<u8>,
  /// Exclusive MemComparable observed end.
  pub observed_end: Vec<u8>,
  /// Last commit timestamp already delivered.
  pub checkpoint_ts: u64,
  /// Whether events written by replication itself are filtered out.
  pub filter_loop: bool,
  /// Whether previous values are requested.
  pub extra_op_old_value: bool,
}

/// Raw response of one feed poll.
#[derive(Debug, Clone, Default)]
pub struct CdcPollResp {
  /// Committed rows in commit order.
  pub row_li: Vec<EventRow>,
  /// Store resolved timestamp.
  pub resolved_ts: u64,
  /// Per-region resolved timestamps.
  pub region_resolved_li: Vec<(u64, u64)>,
  /// Regions still registered on the source, used to prune merged regions.
  ///
  /// An empty list means the source does not track region topology.
  pub active_region_li: Vec<u64>,
}

/// Minimal source of a change feed.
pub trait CdcSource {
  /// Polls committed rows after the checkpoint.
  fn poll_commit(&self, req: CdcPollReq) -> impl Future<Output = KvResult<CdcPollResp>>;

  /// Reads the value of `key` at `ts`, used to recover a missing old value.
  ///
  /// A failed read must surface as an error so a missing old value is never
  /// mistaken for an insert.
  fn read_at(&self, key: Vec<u8>, ts: u64) -> impl Future<Output = KvResult<Option<Vec<u8>>>>;

  /// Whether the server natively fills `old_value` when `ReadOldValue` is
  /// requested, in which case an empty slice is the authoritative `None`.
  fn supports_server_old_value(&self) -> bool {
    false
  }
}
