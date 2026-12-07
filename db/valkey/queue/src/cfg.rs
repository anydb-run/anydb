//! Per-core queue configuration and physical key projection.

use anydb_autoid::{AutoIdCfg, AutoIdKey};
use anydb_base::{DatabaseId, EngineKind, TenantId, Tso};
use anydb_cdc::PipelineCfg;
use anydb_net::CoreCfg;
use anydb_valkey_store::{SubTag, ValkeyKeyspace, sub_key};

/// Default number of list or stream rows stored in one chunk.
pub const DEFAULT_CHUNK_ITEM_MAX: usize = 64;

/// Runtime tunables of the queue subsystem on one worker core.
#[derive(Debug, Clone)]
pub struct QueueCfg {
  /// Auto-increment windows used by the lock-free concurrent enqueue path.
  pub autoid: AutoIdCfg,
  /// Listener tunables shared with the protocol server.
  pub net: CoreCfg,
  /// Rows packed into one Fory chunk.
  pub chunk_item_max: usize,
}

impl Default for QueueCfg {
  fn default() -> Self {
    Self {
      autoid: AutoIdCfg::default(),
      net: CoreCfg::default(),
      chunk_item_max: DEFAULT_CHUNK_ITEM_MAX,
    }
  }
}

/// Identity of the auto-increment sequence backing one queue.
#[inline]
#[must_use]
pub fn queue_seq_key(tenant_id: TenantId, db_id: DatabaseId, queue_seq: u64) -> AutoIdKey {
  AutoIdKey::from_raw(tenant_id.get(), db_id.get(), queue_seq)
}

/// CDC watch configuration for one Valkey queue keyspace.
#[inline]
#[must_use]
pub const fn watch_cfg(start_ts: Tso) -> PipelineCfg {
  PipelineCfg::new(EngineKind::Valkey, start_ts)
}

/// Physical chunk key `v{tid}{did}V{ver}D{chunk_seq}` inside the Valkey keyspace.
#[must_use]
pub fn chunk_key(
  keyspace: &ValkeyKeyspace,
  tenant_id: TenantId,
  db_id: DatabaseId,
  version: u64,
  chunk_seq: i64,
) -> Vec<u8> {
  keyspace.pack(&sub_key(
    tenant_id,
    db_id,
    version,
    SubTag::Data,
    &chunk_seq.to_be_bytes(),
  ))
}
