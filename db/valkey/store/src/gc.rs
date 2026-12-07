//! Bounded lazy GC over the dedicated `SYS_VALKEY_GC` queue.
//!
//! `DEL`, `UNLINK`, `FLUSHDB`, overwrite and lazy expiry only enqueue the
//! discarded `[V{ver}, V{ver + 1})` interval. The drain path revalidates the
//! tenant and version bounds and removes the interval in bounded transactions,
//! so a huge container never blocks the request thread.

use std::time::Instant;

use anydb_base::{DatabaseId, TenantId, TimeoutBudget};
use anydb_kv::{KvClient, MutationEntry, ReadMode, ScanReq};

use crate::{
  Error, Result, ValkeyStore,
  key::{ByteRange, KeyValue, SYS_VALKEY_GC, gc_key, gc_queue_end, gc_queue_prefix},
};

/// Largest number of rows one drain call sweeps from a single version.
pub const GC_RANGE_SCAN_LIMIT: usize = 128;
/// Largest number of delete mutations committed in one GC transaction.
pub const GC_DELETE_BATCH: usize = 64;

/// One discarded container version waiting for background cleanup.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GcTask {
  /// Owning tenant.
  pub tenant_id: TenantId,
  /// Owning database.
  pub db_id: DatabaseId,
  /// Discarded version.
  pub version: u64,
}

impl GcTask {
  /// Builds one GC task.
  #[inline]
  #[must_use]
  pub const fn new(tenant_id: TenantId, db_id: DatabaseId, version: u64) -> Self {
    Self {
      tenant_id,
      db_id,
      version,
    }
  }

  /// Logical queue key of this task.
  #[must_use]
  pub fn key(&self) -> Vec<u8> {
    gc_key(self.tenant_id, self.db_id, self.version)
  }

  /// Encodes the task as its 24-byte queue value.
  #[must_use]
  pub fn encode(&self) -> Vec<u8> {
    let mut out = Vec::with_capacity(24);
    out.extend_from_slice(&self.tenant_id.get().to_be_bytes());
    out.extend_from_slice(&self.db_id.get().to_be_bytes());
    out.extend_from_slice(&self.version.to_be_bytes());
    out
  }

  /// Decodes a queue value produced by [`Self::encode`].
  pub fn decode(raw: &[u8]) -> Result<Self> {
    if raw.len() != 24 {
      return Err(Error::CorruptMeta);
    }
    Ok(Self {
      tenant_id: TenantId::new(read_u64(raw, 0)?),
      db_id: DatabaseId::new(read_u64(raw, 8)?),
      version: read_u64(raw, 16)?,
    })
  }

  /// Decodes the task carried by one queue key.
  pub fn from_key(key: &[u8]) -> Result<Self> {
    let raw = key.strip_prefix(SYS_VALKEY_GC).ok_or(Error::Namespace)?;
    Self::decode(raw)
  }
}

/// Counters reported by one bounded GC drain.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct GcDrain {
  /// Tasks whose version interval was fully removed.
  pub task_cnt: usize,
  /// Physical rows deleted across all processed tasks.
  pub key_cnt: usize,
}

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// Processes at most `max_task` queued versions.
  ///
  /// A version with more than [`GC_RANGE_SCAN_LIMIT`] rows is partially
  /// swept and stays queued, so the caller controls the per-round latency.
  pub async fn drain_gc(&self, max_task: usize) -> Result<GcDrain> {
    if max_task == 0 {
      return Ok(GcDrain::default());
    }
    let limit = u32::try_from(max_task).unwrap_or(u32::MAX);
    let task_li = self.scan_gc(limit).await?;
    let mut drain = GcDrain::default();
    for (queue_key, value) in task_li {
      let task = GcTask::from_key(&queue_key)?;
      if task.tenant_id != self.tenant_id || task.db_id != self.db_id {
        continue;
      }
      if GcTask::decode(&value)? != task {
        return Err(Error::CorruptMeta);
      }
      let (begin, end) = self.version_range(task.version)?;
      let view = self.snapshot_view().await?;
      let pair_li = self
        .view_scan(&view, &begin, &end, GC_RANGE_SCAN_LIMIT as u32)
        .await?;
      if pair_li.is_empty() {
        self.delete_task(&queue_key).await?;
        drain.task_cnt += 1;
        continue;
      }
      let finished = pair_li.len() < GC_RANGE_SCAN_LIMIT;
      let key_cnt = pair_li.len();
      // A Valkey version range starts with `v`, so the SQL-only
      // `destroy_range` guard can never accept it. The sweep therefore deletes
      // bounded batches through the transaction kernel.
      for chunk in pair_li.chunks(GC_DELETE_BATCH) {
        let mutation_li: Vec<MutationEntry> = chunk
          .iter()
          .map(|(key, _)| MutationEntry::delete(key))
          .collect();
        self.commit(mutation_li).await?;
      }
      drain.key_cnt += key_cnt;
      if finished {
        self.delete_task(&queue_key).await?;
        drain.task_cnt += 1;
      }
    }
    Ok(drain)
  }

  /// Validates one queued version interval against the bound namespace.
  pub(crate) fn version_range(&self, version: u64) -> Result<ByteRange> {
    self
      .keyspace
      .validate_version_range(self.tenant_id, self.db_id, version)
  }

  /// Scans the bounded GC queue of the bound tenant and database.
  async fn scan_gc(&self, limit: u32) -> Result<Vec<KeyValue>> {
    let begin = gc_queue_prefix(self.tenant_id, self.db_id);
    let end = gc_queue_end(self.tenant_id, self.db_id);
    self
      .keyspace
      .guard_gc_range(self.tenant_id, self.db_id, &begin, &end)?;
    let ts = self.backend.tso().await?;
    Ok(
      self
        .backend
        .scan(ScanReq {
          begin,
          end,
          limit,
          ts,
          mode: ReadMode::Leader,
          busy_threshold_ms: 0,
          not_fill_cache: false,
          request_source: "internal_valkey_gc".into(),
          budget: TimeoutBudget::empty(),
          now: Instant::now(),
        })
        .await?,
    )
  }

  /// Deletes one completed queue task.
  async fn delete_task(&self, queue_key: &[u8]) -> Result<()> {
    self.commit(vec![MutationEntry::delete(queue_key)]).await
  }
}

fn read_u64(raw: &[u8], off: usize) -> Result<u64> {
  let end = off.checked_add(8).ok_or(Error::CorruptMeta)?;
  let raw = raw.get(off..end).ok_or(Error::CorruptMeta)?;
  let arr: [u8; 8] = raw.try_into().map_err(|_| Error::CorruptMeta)?;
  Ok(u64::from_be_bytes(arr))
}
