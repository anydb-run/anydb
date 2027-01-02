//! Valkey transactions over the AnyDB storage interface.
#![forbid(unsafe_code)]

pub mod cmd;
mod meter;
pub mod pubsub;
pub mod replica;
mod reply_len;
mod ring_queue;
pub use anydb_valkey_repl::{ReplicaAuth, ReplicaCfg, replica_connect, replicaof_run};
mod script;
mod session_exec;
mod storage;
pub mod tracking;
pub mod tx;
pub mod wire;
mod worker_exec;

use core::{mem, result::Result as CoreResult};

use anydb_base::{DatabaseId, OrgId, RawUsageDelta, UserId};
use anydb_spi_kv::KvErr;
pub use anydb_valkey_lua::ScriptStore;
pub use anydb_valkey_proto::{self as proto, RespVersion};
use hio_buf::LocalBufMut;
pub use meter::{METERING_ENABLED, Meter};
use reply_len::fits_output_limit;
use session_exec::{ExecIo, decode_limited};
pub use session_exec::{PipelineCursors, PipelineState};
pub use storage::{
  ScanCursors, blocking,
  expire_index::{
    EXPIRE_BUCKET_MS, ExpireReclaimBlock, ExpireReclaimCfg, ExpireReclaimErr, ExpireReclaimOutcome,
    ExpireReclaimReq, IndexTarget, encode_index_key, expire_bucket, expire_bucket_bounds,
    expire_index_end, expire_index_prefix, reclaim_db_expired, reclaim_db_expired_with,
  },
  flush::{
    FlushMode, FlushPublishOutcome, FlushReclaimBlock, FlushReclaimCfg, FlushReclaimOutcome,
    FlushTaskTarget, check_flush_access, exec_flush_db, list_flush_tasks, load_db_slot,
    parse_flush_mode, publish_flush_db, reclaim_pending_dbs, reclaim_retired_db, resolve_db_head,
  },
};
pub use worker_exec::resolve_active_gen;

/// Effective privileges after token and resource grants have been intersected.
#[derive(Clone, Default)]
pub struct Access {
  pub prefix: Vec<u8>,
  pub read: bool,
  pub write: bool,
  pub script: bool,
  pub replica: bool,
}

/// Created after authentication. Generation is allocated once per physical keyspace.
pub struct Session {
  pub org: OrgId,
  pub resource: DatabaseId,
  pub user: UserId,
  pub generation: u64,
  pub db: u64,
  pub access: Access,
  pub scripts: ScriptStore,
  pub version: RespVersion,
}

#[derive(Debug, thiserror::Error)]
pub enum Failure {
  #[error("{0}")]
  Command(&'static str),
  #[error("ERR storage error")]
  Storage,
  #[error("ERR {0}")]
  Script(#[from] anydb_valkey_lua::Error),
  #[error("ERR invalid reply")]
  Protocol(#[from] proto::Error),
  #[error("ERR response exceeds output limit")]
  Oversize,
}
impl From<KvErr> for Failure {
  fn from(_: KvErr) -> Self {
    Self::Storage
  }
}

type Result<T> = CoreResult<T, Failure>;

// Yield to socket backpressure between replies, even within a pipeline.
const OUTPUT_WATERMARK: usize = 256 * 1024;

/// Reply buffer paired with the maximum encoded size allowed for one reply.
pub struct ReplySink<'a> {
  /// Collects encoded replies until the connection flushes them.
  pub out: &'a mut LocalBufMut,
  /// Maximum encoded bytes allowed for one reply before it is rejected.
  pub max_output: usize,
}

/// Result of one limited pipeline call.
pub enum PipelineOutcome {
  /// Every complete frame was handled and this many input bytes were consumed.
  Consumed(usize),
  /// The next reply exceeds the per-reply `max_output` limit.
  Oversize,
}

/// Usage accumulated for one resource, principal and metering hour.
pub(crate) struct UsageDelta {
  key: Option<(OrgId, DatabaseId, UserId, u64)>,
  delta: RawUsageDelta,
}

impl UsageDelta {
  /// Builds an empty accumulator.
  pub(crate) const fn new() -> Self {
    Self {
      key: None,
      delta: RawUsageDelta::new(0, 0, 0),
    }
  }

  /// Switches to the bucket of one session frame, settling any previous bucket.
  pub(crate) fn prepare<const MANUAL: bool>(
    &mut self,
    meter: &Meter<MANUAL>,
    org: OrgId,
    resource: DatabaseId,
    user: UserId,
    now: u64,
  ) {
    if !METERING_ENABLED {
      return;
    }
    let key = (org, resource, user, meter.hour(now));
    if self.key == Some(key) {
      return;
    }
    self.settle(meter);
    self.key = Some(key);
  }

  /// Returns the delta of the active bucket.
  pub(crate) fn delta_mut(&mut self) -> &mut RawUsageDelta {
    &mut self.delta
  }

  /// Adds request and reply bytes to the active bucket.
  pub(crate) fn add_bytes(&mut self, read_byte: u64, write_byte: u64) {
    if self.key.is_none() {
      return;
    }
    self.delta.read_byte = self.delta.read_byte.saturating_add(read_byte);
    self.delta.write_byte = self.delta.write_byte.saturating_add(write_byte);
  }

  /// Hands the active bucket to the worker-local meter.
  pub(crate) fn settle<const MANUAL: bool>(&mut self, meter: &Meter<MANUAL>) {
    let delta = mem::take(&mut self.delta);
    let Some((org, resource, user, hour)) = self.key.take() else {
      return;
    };
    if !delta.is_zero() {
      meter.record_hour(org, resource, user, hour, delta);
    }
  }
}
