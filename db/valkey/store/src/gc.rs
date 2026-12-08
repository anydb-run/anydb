//! Bounded lazy GC over the dedicated `SYS_VALKEY_GC` queue.
//!
//! `DEL`, `UNLINK`, `FLUSHDB`, overwrite and lazy expiry only enqueue the
//! discarded `[V{ver}, V{ver + 1})` interval. The drain path revalidates the
//! tenant and version bounds and removes the interval in bounded transactions,
//! so a huge container never blocks the request thread.

use std::time::Instant;

use anydb_base::{DatabaseId, TenantId, TimeoutBudget};
use anydb_kv::{
  KvClient, MIN_PHYSICAL_TABLE_ID, MutationEntry, ReadMode, ScanReq, unsafe_destroy_range,
};

use crate::{
  Error, Result, ValkeyStore,
  key::{ByteRange, KeyValue, SYS_VALKEY_GC, gc_key, gc_queue_end, gc_queue_prefix},
};

/// Largest number of rows one drain call sweeps from a single version.
pub const GC_RANGE_SCAN_LIMIT: usize = 128;
/// Largest number of delete mutations committed in one GC transaction.
pub const GC_DELETE_BATCH: usize = 64;
/// Grace window before a queued version may be swept.
///
/// This mirrors Kvrocks' subkey-filter safety window: a writer that started
/// just before the drop may still be adding rows to the discarded version, so
/// reclaiming it immediately could delete a row the writer is about to commit.
pub const GC_GRACE_MS: u64 = 3_000;
/// Rows examined from the queue per scan page during one drain.
const GC_QUEUE_SCAN_PAGE: u32 = 64;
/// Upper bound of queue rows examined by one drain call.
///
/// Skipping versions still inside the grace window must not let a young task at
/// the queue head stall an older ready task behind it, so the drain paginates
/// forward. This bound keeps the extra scan work deterministic.
const GC_QUEUE_SCAN_MAX: usize = 4_096;
/// Fixed-width prefix of one encoded [`GcTask`].
const GC_TASK_HEAD_LEN: usize = 32;

/// One discarded container version waiting for background cleanup.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GcTask {
  /// Owning tenant.
  pub tenant_id: TenantId,
  /// Owning database.
  pub db_id: DatabaseId,
  /// Discarded version.
  pub version: u64,
  /// PD TSO physical milliseconds when the version was enqueued.
  pub enqueued_ts: u64,
  /// Resume cursor produced by an older drain implementation.
  ///
  /// The current drain destroys a large version in one range call and deletes
  /// a small version row by row, so it honours an existing cursor but never
  /// writes a new one.
  pub cursor: Vec<u8>,
}

impl GcTask {
  /// Builds one GC task with an empty sweep cursor.
  #[inline]
  #[must_use]
  pub fn new(tenant_id: TenantId, db_id: DatabaseId, version: u64, enqueued_ts: u64) -> Self {
    Self {
      tenant_id,
      db_id,
      version,
      enqueued_ts,
      cursor: Vec::new(),
    }
  }

  /// Logical queue key of this task.
  #[must_use]
  pub fn key(&self) -> Vec<u8> {
    gc_key(self.tenant_id, self.db_id, self.version)
  }

  /// Encodes the task as its queue value.
  #[must_use]
  pub fn encode(&self) -> Vec<u8> {
    let mut out = Vec::with_capacity(GC_TASK_HEAD_LEN + self.cursor.len());
    out.extend_from_slice(&self.tenant_id.get().to_be_bytes());
    out.extend_from_slice(&self.db_id.get().to_be_bytes());
    out.extend_from_slice(&self.version.to_be_bytes());
    out.extend_from_slice(&self.enqueued_ts.to_be_bytes());
    out.extend_from_slice(&self.cursor);
    out
  }

  /// Decodes a queue value produced by [`Self::encode`].
  pub fn decode(raw: &[u8]) -> Result<Self> {
    if raw.len() < GC_TASK_HEAD_LEN {
      return Err(Error::CorruptMeta);
    }
    Ok(Self {
      tenant_id: TenantId::new(read_u64(raw, 0)?),
      db_id: DatabaseId::new(read_u64(raw, 8)?),
      version: read_u64(raw, 16)?,
      enqueued_ts: read_u64(raw, 24)?,
      cursor: raw
        .get(GC_TASK_HEAD_LEN..)
        .ok_or(Error::CorruptMeta)?
        .to_vec(),
    })
  }

  /// Decodes the task identity carried by one queue key.
  ///
  /// The key holds only `(tenant, database, version)`; the grace timestamp and
  /// sweep cursor live in the queue value.
  pub fn from_key(key: &[u8]) -> Result<Self> {
    let raw = key.strip_prefix(SYS_VALKEY_GC).ok_or(Error::Namespace)?;
    if raw.len() != 24 {
      return Err(Error::Namespace);
    }
    Ok(Self {
      tenant_id: TenantId::new(read_u64(raw, 0)?),
      db_id: DatabaseId::new(read_u64(raw, 8)?),
      version: read_u64(raw, 16)?,
      enqueued_ts: 0,
      cursor: Vec::new(),
    })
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
  /// A version with at least [`GC_RANGE_SCAN_LIMIT`] rows is discarded through
  /// one O(1) range destroy; a smaller version is row-deleted through MVCC.
  /// Versions inside the grace window are skipped without consuming the budget
  /// of the versions behind them.
  pub async fn drain_gc(&self, max_task: usize) -> Result<GcDrain> {
    if max_task == 0 {
      return Ok(GcDrain::default());
    }
    let mut drain = GcDrain::default();
    let mut begin = None;
    let mut scanned = 0_usize;
    'scan: while drain.task_cnt < max_task && scanned < GC_QUEUE_SCAN_MAX {
      let task_li = self.scan_gc(begin.as_deref(), GC_QUEUE_SCAN_PAGE).await?;
      let page_len = task_li.len();
      if page_len == 0 {
        break;
      }
      scanned = scanned.saturating_add(page_len);
      // Resume past the last examined task key, even when every task in this
      // page was skipped by the grace window.
      let next_begin = task_li.last().map(|(key, _)| {
        let mut next = key.clone();
        next.push(0);
        next
      });
      for (queue_key, value) in task_li {
        if drain.task_cnt >= max_task {
          break 'scan;
        }
        let key_task = GcTask::from_key(&queue_key)?;
        if key_task.tenant_id != self.tenant_id || key_task.db_id != self.db_id {
          continue;
        }
        let task = GcTask::decode(&value)?;
        if task.tenant_id != key_task.tenant_id
          || task.db_id != key_task.db_id
          || task.version != key_task.version
        {
          return Err(Error::CorruptMeta);
        }
        let (version_begin, end) = self.version_range(task.version)?;
        let view = self.snapshot_view().await?;
        // A deterministic test clock does not share the TSO base, so the grace
        // window only applies to production traffic.
        let grace = if self.clock_overridden() {
          0
        } else {
          GC_GRACE_MS
        };
        if view.now_ms().saturating_sub(task.enqueued_ts) < grace {
          continue;
        }
        let scan_begin = if task.cursor.is_empty() {
          version_begin.clone()
        } else {
          task.cursor.clone()
        };
        let pair_li = self
          .view_scan(&view, &scan_begin, &end, GC_RANGE_SCAN_LIMIT as u32)
          .await?;
        if pair_li.is_empty() {
          self.delete_task(&queue_key).await?;
          drain.task_cnt += 1;
          continue;
        }
        let key_cnt = pair_li.len();
        drain.key_cnt += key_cnt;
        if key_cnt >= GC_RANGE_SCAN_LIMIT {
          // At least one full scan window is present, so the container is
          // large: one O(1) range destroy reclaims the whole interval instead
          // of one tombstone per row and never needs a resume cursor.
          unsafe_destroy_range(
            &self.backend,
            &version_begin,
            &end,
            MIN_PHYSICAL_TABLE_ID,
            TimeoutBudget::empty(),
            Instant::now(),
          )
          .await?;
          self.delete_task(&queue_key).await?;
          drain.task_cnt += 1;
          continue;
        }
        // The scan returned every remaining row of the interval, so row-level
        // MVCC deletes finish the version without a range destroy.
        for chunk in pair_li.chunks(GC_DELETE_BATCH) {
          let mutation_li: Vec<MutationEntry> = chunk
            .iter()
            .map(|(key, _)| MutationEntry::delete(key))
            .collect();
          self.commit(mutation_li).await?;
        }
        self.delete_task(&queue_key).await?;
        drain.task_cnt += 1;
      }
      begin = next_begin;
      if page_len < GC_QUEUE_SCAN_PAGE as usize {
        break;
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
  ///
  /// `begin` resumes after an already examined task key; `None` starts at the
  /// queue head.
  async fn scan_gc(&self, begin: Option<&[u8]>, limit: u32) -> Result<Vec<KeyValue>> {
    let begin = begin.map_or_else(
      || gc_queue_prefix(self.tenant_id, self.db_id),
      <[u8]>::to_vec,
    );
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
          // Background GC must never evict live data from the block cache.
          not_fill_cache: true,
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
