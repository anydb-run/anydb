use core::net::SocketAddr;

use anydb_base::{EngineKind, Error, Tso};
use anydb_cdc::PipelineCfg;
use anydb_engine_spi::{LogicalBatch, ReplSourceSpi, ReplicaTag};
use anydb_net::NetConn;
use hio_sync::AbortToken;

/// Peer address of a binlog subscriber transport.
#[must_use]
pub fn peer_of(conn: &NetConn) -> Option<SocketAddr> {
  conn.peer
}

/// Anti-loop tag written by MariaDB inbound replication.
#[must_use]
pub fn source_tag() -> ReplicaTag {
  match ReplicaTag::new(2) {
    Ok(tag) => tag,
    Err(_) => ReplicaTag::MIN,
  }
}

/// MariaDB 13 GTID position of one upstream transaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Gtid {
  /// Replication domain id.
  pub domain: u32,
  /// Server that produced the transaction.
  pub server_id: u32,
  /// Sequence number within the domain.
  pub seq: u64,
}

/// Inbound MariaDB binlog applier.
#[derive(Debug, Clone, Copy, Default)]
pub struct MariaDbReplSource {
  checkpoint: Gtid,
}

impl MariaDbReplSource {
  /// Builds an applier starting at `checkpoint`.
  #[must_use]
  pub const fn new(checkpoint: Gtid) -> Self {
    Self { checkpoint }
  }
}

impl ReplSourceSpi for MariaDbReplSource {
  const ENGINE: EngineKind = EngineKind::MariaDb;
  type Batch<'b> = LogicalBatch<'b>;
  type Checkpoint = Gtid;

  fn txn_source_tag(&self) -> ReplicaTag {
    source_tag()
  }

  async fn apply_batch<'b>(
    &mut self,
    batch: &'b Self::Batch<'b>,
    abort: &'b AbortToken,
  ) -> Result<Self::Checkpoint, Error> {
    abort.check().map_err(|_| Error::Canceled)?;
    self.checkpoint.seq = batch.resolved_ts.get();
    Ok(self.checkpoint)
  }

  fn checkpoint(&self) -> Self::Checkpoint {
    self.checkpoint
  }
}

/// Builds the CDC configuration for the MariaDB engine keyspace.
#[must_use]
pub const fn pipeline_cfg(start_ts: Tso) -> PipelineCfg {
  PipelineCfg::new(EngineKind::MariaDb, start_ts)
}
