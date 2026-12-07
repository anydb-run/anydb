//! Per-core queue configuration and physical key projection.

use anydb_autoid::{AutoIdCfg, AutoIdKey};
use anydb_base::{DatabaseId, EngineKind, TenantId, Tso};
use anydb_cdc::{PipelineCfg, WatchKind};
use anydb_net::CoreCfg;
use anydb_valkey_store::{INLINE_MAX_BYTES, SubTag, ValkeyKeyspace, sub_key};

use crate::{Error, Result};

/// Default number of list or stream rows stored in one chunk.
pub const DEFAULT_CHUNK_ITEM_MAX: usize = 64;

/// Largest number of items one command may carry, bounding pre-allocation.
pub const DEFAULT_MAX_ITEM_CNT: usize = 1 << 20;

/// Default append count after which a hot queue is promoted to AutoID mode.
pub const DEFAULT_AUTOID_PROMOTE_APPEND_CNT: u64 = 1_024;

/// Encoding tag of a list stored inline in its metadata row.
pub(crate) const LIST_ENC_INLINE: u8 = 0;
/// Encoding tag of a list stored in versioned chunk rows.
pub(crate) const LIST_ENC_CHUNKED: u8 = 1;
/// Encoding tag of a list served by the lock-free AutoID append path.
pub(crate) const LIST_ENC_AUTOID: u8 = 2;
/// Length mode of a list whose length lives in the 64 counter shards.
pub(crate) const LIST_LEN_MODE_SHARDED: u8 = 1;

/// Encoding tag of a sorted set stored inline in its metadata row.
pub(crate) const ZSET_ENC_INLINE: u8 = 0;
/// Encoding tag of a sorted set stored in versioned member and index rows.
pub(crate) const ZSET_ENC_EXTERNAL: u8 = 1;

/// Runtime tunables of the queue subsystem on one worker core.
#[derive(Debug, Clone)]
pub struct QueueCfg {
  /// Auto-increment windows used by the lock-free concurrent enqueue path.
  pub autoid: AutoIdCfg,
  /// Listener tunables shared with the protocol server.
  pub net: CoreCfg,
  /// Rows packed into one Fory chunk.
  pub chunk_item_max: usize,
  /// Largest inline list payload kept in the metadata row.
  pub inline_max_bytes: usize,
  /// Largest item count accepted by one list command.
  pub max_item_cnt: usize,
  /// Append count after which a queue promotes to AutoID mode.
  pub autoid_promote_append_cnt: u64,
}

impl Default for QueueCfg {
  fn default() -> Self {
    Self {
      autoid: AutoIdCfg::default(),
      net: CoreCfg::default(),
      chunk_item_max: DEFAULT_CHUNK_ITEM_MAX,
      inline_max_bytes: INLINE_MAX_BYTES,
      max_item_cnt: DEFAULT_MAX_ITEM_CNT,
      autoid_promote_append_cnt: DEFAULT_AUTOID_PROMOTE_APPEND_CNT,
    }
  }
}

impl QueueCfg {
  /// Rejects values that would break chunk or pre-allocation invariants.
  pub fn validate(&self) -> Result<()> {
    if self.chunk_item_max == 0 || self.chunk_item_max > DEFAULT_CHUNK_ITEM_MAX {
      return Err(Error::BadOption);
    }
    if self.inline_max_bytes == 0 || self.inline_max_bytes > INLINE_MAX_BYTES {
      return Err(Error::BadOption);
    }
    if self.max_item_cnt == 0 {
      return Err(Error::BadOption);
    }
    if self.autoid_promote_append_cnt == 0 {
      return Err(Error::BadOption);
    }
    self.autoid.validate()?;
    Ok(())
  }
}

/// Identity of the auto-increment sequence backing one queue.
#[inline]
#[must_use]
pub fn queue_seq_key(tenant_id: TenantId, db_id: DatabaseId, queue_seq: u64) -> AutoIdKey {
  AutoIdKey::from_raw(tenant_id.get(), db_id.get(), queue_seq)
}

/// Identity of the AutoID sequence feeding the left side of one queue.
#[inline]
#[must_use]
pub fn queue_head_seq_key(tenant_id: TenantId, db_id: DatabaseId, queue_seq: u64) -> AutoIdKey {
  AutoIdKey::from_raw(tenant_id.get(), db_id.get(), queue_seq ^ (1_u64 << 63))
}

/// CDC watch configuration for one Valkey queue keyspace.
#[inline]
#[must_use]
pub const fn watch_cfg(start_ts: Tso) -> PipelineCfg {
  PipelineCfg::new(EngineKind::Valkey, start_ts)
}

/// CDC consumer kind of a blocked list or sorted-set waiter.
#[inline]
#[must_use]
pub const fn blocking_watch_kind() -> WatchKind {
  WatchKind::BlockingList
}

/// Physical chunk key `v{tid}{did}V{ver}D{encode_i64(chunk_seq)}`.
#[must_use]
pub fn chunk_key(
  keyspace: &ValkeyKeyspace,
  tenant_id: TenantId,
  db_id: DatabaseId,
  version: u64,
  chunk_seq: i64,
) -> Vec<u8> {
  keyspace.pack(&list_chunk_key(tenant_id, db_id, version, chunk_seq))
}

/// Logical chunk key `v{tid}{did}V{ver}D{encode_i64(chunk_seq)}`.
#[inline]
#[must_use]
pub(crate) fn list_chunk_key(
  tenant_id: TenantId,
  db_id: DatabaseId,
  version: u64,
  chunk_seq: i64,
) -> Vec<u8> {
  sub_key(
    tenant_id,
    db_id,
    version,
    SubTag::Data,
    &encode_i64(chunk_seq),
  )
}

/// Order-preserving big-endian encoding of a signed chunk sequence.
///
/// Flipping the sign bit maps `i64::MIN..=i64::MAX` onto the unsigned byte
/// order, so a plain range scan visits chunk sequences in numeric order.
#[inline]
#[must_use]
pub fn encode_i64(value: i64) -> [u8; 8] {
  (u64::from_ne_bytes(value.to_ne_bytes()) ^ (1_u64 << 63)).to_be_bytes()
}

/// Decodes a sequence produced by [`encode_i64`].
#[inline]
#[must_use]
pub fn decode_i64(raw: &[u8]) -> Option<i64> {
  let arr: [u8; 8] = raw.try_into().ok()?;
  let ordered = u64::from_be_bytes(arr) ^ (1_u64 << 63);
  Some(i64::from_ne_bytes(ordered.to_ne_bytes()))
}

/// Chunk sequence containing `pos` for a fixed chunk width.
#[inline]
#[must_use]
pub(crate) fn chunk_seq_of(pos: i64, width: i64) -> i64 {
  pos.div_euclid(width)
}

/// First position of `chunk_seq` for a fixed chunk width.
#[inline]
#[must_use]
pub(crate) fn chunk_start_of(chunk_seq: i64, width: i64) -> i64 {
  chunk_seq.saturating_mul(width)
}
