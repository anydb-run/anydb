//! Inbound SCN applier, replication identity and storage keys.

use core::net::SocketAddr;

use anydb_base::{EngineKind, Error, Tso};
use anydb_catalog::repl_snapshot_key;
use anydb_cdc::PipelineCfg;
use anydb_engine_spi::{LogicalBatch, ReplSourceSpi, ReplicaTag};
use anydb_net::NetConn;
use anydb_store::row_prefix;
use hio_sync::AbortToken;

/// Oracle system change number of a committed stream position.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Default)]
pub struct OracleScn(u64);

impl OracleScn {
  /// SCN of an empty stream.
  pub const ZERO: Self = Self(0);

  /// Wraps a raw SCN.
  #[inline]
  #[must_use]
  pub const fn new(raw: u64) -> Self {
    Self(raw)
  }

  /// Raw SCN value.
  #[inline]
  #[must_use]
  pub const fn get(self) -> u64 {
    self.0
  }

  /// Projects a resolved TiKV commit timestamp onto the SCN space.
  #[inline]
  #[must_use]
  pub const fn from_tso(ts: Tso) -> Self {
    Self(ts.get())
  }
}

/// Inbound Oracle replication applier.
#[derive(Debug, Clone, Copy, Default)]
pub struct OracleReplSource {
  checkpoint: OracleScn,
}

impl OracleReplSource {
  /// Builds an applier starting at `checkpoint`.
  #[inline]
  #[must_use]
  pub const fn new(checkpoint: OracleScn) -> Self {
    Self { checkpoint }
  }
}

impl ReplSourceSpi for OracleReplSource {
  const ENGINE: EngineKind = EngineKind::Oracle;
  type Batch<'b> = LogicalBatch<'b>;
  type Checkpoint = OracleScn;

  fn txn_source_tag(&self) -> ReplicaTag {
    source_tag()
  }

  async fn apply_batch<'b>(
    &mut self,
    batch: &'b Self::Batch<'b>,
    abort: &'b AbortToken,
  ) -> Result<Self::Checkpoint, Error> {
    abort.check().map_err(|_| Error::Canceled)?;
    self.checkpoint = OracleScn::from_tso(batch.resolved_ts);
    Ok(self.checkpoint)
  }

  fn checkpoint(&self) -> Self::Checkpoint {
    self.checkpoint
  }
}

/// Anti-loop tag written by Oracle inbound replication.
#[must_use]
pub fn source_tag() -> ReplicaTag {
  match ReplicaTag::new(3) {
    Ok(tag) => tag,
    Err(_) => ReplicaTag::MIN,
  }
}

/// Peer address of one replication transport.
#[must_use]
pub fn peer_of(conn: &NetConn) -> Option<SocketAddr> {
  conn.peer
}

/// CDC configuration for the Oracle engine keyspace.
#[inline]
#[must_use]
pub const fn pipeline_cfg(start_ts: Tso) -> PipelineCfg {
  PipelineCfg::new(EngineKind::Oracle, start_ts)
}

/// Durable checkpoint row key of one replication stream.
#[must_use]
pub fn checkpoint_key(tenant_id: u64, db_id: u64, scn: OracleScn) -> Vec<u8> {
  repl_snapshot_key(tenant_id, db_id, scn.get())
}

/// Replay row prefix of one Oracle table.
#[must_use]
pub fn replay_prefix(phys_table_id: i64) -> Vec<u8> {
  row_prefix(phys_table_id, None)
}
