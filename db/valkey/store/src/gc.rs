//! O(1) lazy GC over the dedicated `SYS_VALKEY_GC` queue.
//!
//! `DEL`, `UNLINK`, `FLUSHDB`, overwrite and lazy expiry only enqueue the
//! discarded `[V{ver}, V{ver + 1})` interval. Once the grace window elapses the
//! drain emits exactly one `unsafe_destroy_range`, so a container with 1.5
//! million rows costs the same as one with a handful. No row-level delete is
//! ever issued before the range destroy.
//!
//! The same drain observes the cluster-wide `anydb_ddl::GcQueue`: a Valkey task
//! persisted by the DDL plane for this database is destroyed through the same
//! O(1) path, and the durable DDL task row is retired by its owner.

use std::time::Instant;

use anydb_base::{DatabaseId, TenantId, TimeoutBudget, tso_physical_ms};
use anydb_ddl::{GcPrefix, GcQueue, valkey_version_range};
use anydb_kv::{
  KvClient, MIN_PHYSICAL_TABLE_ID, MutationEntry, ReadMode, ScanReq, unsafe_destroy_range,
};
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned, byteorder::big_endian::U64,
};

use crate::{
  Error, Result, ValkeyStore,
  key::{ByteRange, GcKeyTail, KeyValue, SYS_VALKEY_GC, gc_key, gc_queue_end, gc_queue_prefix},
  store::View,
  system_key::{pubsub_end, pubsub_expired, pubsub_key_ts, pubsub_prefix},
};

/// Rows one drain reads to report the reclaimed row count.
pub const GC_RANGE_SCAN_LIMIT: usize = 128;
/// Grace window before a queued version may be swept.
///
/// This mirrors Kvrocks' subkey-filter safety window: a writer that started
/// just before the drop may still be adding rows to the discarded version, so
/// reclaiming it immediately could delete a row the writer is about to commit.
pub const GC_GRACE_MS: u64 = 3_000;
/// Rows examined from the queue per scan page during one drain.
const GC_QUEUE_SCAN_PAGE: u32 = 64;
/// Pub/sub registry rows examined per page of the background sweep.
const PUBSUB_SWEEP_PAGE: u32 = 64;
/// Upper bound of queue rows examined by one drain call.
const GC_QUEUE_SCAN_MAX: usize = 4_096;

/// Fixed queue value of one GC task.
///
/// The queue key already carries `(tenant, database, version)`, so the value
/// holds only the grace timestamp.
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
struct GcValue {
  enqueued_ts: U64,
}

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
}

impl GcTask {
  /// Builds one GC task.
  #[inline]
  #[must_use]
  pub const fn new(tenant_id: TenantId, db_id: DatabaseId, version: u64, enqueued_ts: u64) -> Self {
    Self {
      tenant_id,
      db_id,
      version,
      enqueued_ts,
    }
  }

  /// Logical queue key of this task.
  #[must_use]
  pub fn key(&self) -> Vec<u8> {
    gc_key(self.tenant_id, self.db_id, self.version)
  }

  /// Encodes the task as its 8-byte queue value.
  ///
  /// The key already carries `(tenant, database, version)`, so the value holds
  /// only the grace timestamp.
  #[must_use]
  pub fn encode(&self) -> Vec<u8> {
    let value = GcValue {
      enqueued_ts: U64::new(self.enqueued_ts),
    };
    value.as_bytes().to_vec()
  }

  /// Decodes one queue value produced by [`Self::encode`].
  pub fn decode(raw: &[u8]) -> Result<Self> {
    let (value, tail) = GcValue::ref_from_prefix(raw).map_err(|_| Error::CorruptMeta)?;
    if !tail.is_empty() {
      return Err(Error::CorruptMeta);
    }
    Ok(Self {
      tenant_id: TenantId::new(0),
      db_id: DatabaseId::new(0),
      version: 0,
      enqueued_ts: value.enqueued_ts.get(),
    })
  }

  /// Decodes the task identity carried by one queue key.
  pub fn from_key(key: &[u8]) -> Result<Self> {
    let raw = key.strip_prefix(SYS_VALKEY_GC).ok_or(Error::Namespace)?;
    let (tail, rest) = GcKeyTail::ref_from_prefix(raw).map_err(|_| Error::Namespace)?;
    if !rest.is_empty() {
      return Err(Error::Namespace);
    }
    Ok(Self {
      tenant_id: TenantId::new(tail.tenant_id.get()),
      db_id: DatabaseId::new(tail.db_id.get()),
      version: tail.version.get(),
      enqueued_ts: 0,
    })
  }
}

/// Counters reported by one bounded GC drain.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct GcDrain {
  /// Tasks whose version interval was fully removed.
  pub task_cnt: usize,
  /// Physical rows observed in the reclaimed intervals.
  pub key_cnt: usize,
}

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// Processes at most `max_task` queued versions.
  ///
  /// Every version past its grace window is reclaimed by one O(1) range
  /// destroy, regardless of its row count. A version inside the window is
  /// skipped without consuming the budget of the versions behind it.
  pub async fn drain_gc(&self, max_task: usize) -> Result<GcDrain> {
    if max_task == 0 {
      return Ok(GcDrain::default());
    }
    // Flush deferred expiry first: those commits enqueue their GC tasks, and the
    // TSO observed afterwards is the first snapshot that can see every task.
    self.flush_deferred_expire().await?;
    self.observe_tso().await?;
    let mut drain = GcDrain::default();
    let ddl = self
      .drain_ddl_gc(max_task.saturating_sub(drain.task_cnt))
      .await?;
    drain.task_cnt = ddl.task_cnt;
    drain.key_cnt = ddl.key_cnt;
    let local = self
      .drain_local_gc(max_task.saturating_sub(drain.task_cnt))
      .await?;
    drain.task_cnt += local.task_cnt;
    drain.key_cnt += local.key_cnt;
    // The pub/sub registry keeps a short retention window; sweep a bounded page
    // on every drain so a disconnected channel is reclaimed automatically.
    self.drain_pubsub_gc(PUBSUB_SWEEP_PAGE as usize).await?;
    Ok(drain)
  }

  /// Drains the tenant/database queue written by foreground mutations.
  async fn drain_local_gc(&self, max_task: usize) -> Result<GcDrain> {
    let mut drain = GcDrain::default();
    let mut done = 0_usize;
    let mut begin = None;
    let mut scanned = 0_usize;
    'scan: while done < max_task && scanned < GC_QUEUE_SCAN_MAX {
      let task_li = self.scan_gc(begin.as_deref(), GC_QUEUE_SCAN_PAGE).await?;
      let page_len = task_li.len();
      if page_len == 0 {
        break;
      }
      scanned = scanned.saturating_add(page_len);
      let next_begin = task_li.last().map(|(key, _)| {
        let mut next = key.clone();
        next.push(0);
        next
      });
      for (queue_key, value) in task_li {
        if done >= max_task {
          break 'scan;
        }
        let key_task = GcTask::from_key(&queue_key)?;
        if key_task.tenant_id != self.tenant_id || key_task.db_id != self.db_id {
          continue;
        }
        let task = GcTask::decode(&value)?;
        if !self.gc_ready(task.enqueued_ts) {
          continue;
        }
        drain.key_cnt += self.destroy_version(key_task.version).await?.len();
        self.delete_task(&queue_key).await?;
        drain.task_cnt += 1;
        done += 1;
      }
      begin = next_begin;
      if page_len < GC_QUEUE_SCAN_PAGE as usize {
        break;
      }
    }
    Ok(drain)
  }

  /// Destroys the Valkey ranges of `anydb_ddl::GcQueue` tasks for this database.
  ///
  /// The durable DDL task row stays owned by the DDL drain, which retires it
  /// after its safe point; destroying the same interval twice is idempotent.
  async fn drain_ddl_gc(&self, max_task: usize) -> Result<GcDrain> {
    let mut drain = GcDrain::default();
    if max_task == 0 {
      return Ok(drain);
    }
    let queue = GcQueue::new();
    let task_li = queue
      .pending_li(&self.backend, TimeoutBudget::empty())
      .await?;
    for task in task_li {
      if drain.task_cnt >= max_task {
        break;
      }
      if task.tenant_id != self.tenant_id.get() {
        continue;
      }
      let GcPrefix::Valkey { db_id, version } = task.prefix else {
        continue;
      };
      if db_id != self.db_id.get() || !self.gc_ready(tso_physical_ms(task.drop_start_ts)) {
        continue;
      }
      let row_li = self.destroy_version(version).await?;
      // The DDL owner retires the durable task row; an already-empty interval
      // must not consume the budget on every later drain.
      if row_li.is_empty() {
        continue;
      }
      drain.key_cnt += row_li.len();
      drain.task_cnt += 1;
    }
    Ok(drain)
  }

  /// Reclaims expired `SYS_VALKEY_PUBSUB` registry rows.
  ///
  /// The registry keeps a short retention window, so a disconnected channel is
  /// removed by the same background pass instead of leaking forever. Each page
  /// is read and deleted in one optimistic transaction, so a row refreshed by a
  /// concurrent publisher conflicts instead of being deleted.
  pub async fn drain_pubsub_gc(&self, max_task: usize) -> Result<usize> {
    if max_task == 0 {
      return Ok(0);
    }
    let mut cursor = pubsub_prefix(self.tenant_id);
    let end = pubsub_end(self.tenant_id);
    let mut done = 0_usize;
    loop {
      let txn = self.begin_txn().await?;
      let now = self.now_ms(&View::Txn(&txn));
      let pair_li = txn.scan(&cursor, &end, PUBSUB_SWEEP_PAGE).await?;
      if pair_li.is_empty() {
        return Ok(done);
      }
      let page_len = pair_li.len();
      let mut mutation_li = Vec::new();
      for (key, _) in &pair_li {
        self.keyspace.guard_pubsub_key(self.tenant_id, key)?;
        if pubsub_key_ts(key).is_some_and(|ts| pubsub_expired(ts, now)) {
          mutation_li.push(MutationEntry::delete(key));
          done += 1;
        }
        cursor = key.clone();
        cursor.push(0);
        if done >= max_task {
          break;
        }
      }
      self.finish_txn(txn, mutation_li).await?;
      if done >= max_task || page_len < PUBSUB_SWEEP_PAGE as usize {
        break;
      }
    }
    Ok(done)
  }

  /// Whether one enqueue timestamp is outside the grace window.
  fn gc_ready(&self, enqueued_ts: u64) -> bool {
    if self.clock_overridden() {
      return true;
    }
    let now = tso_physical_ms(self.last_ts());
    now.saturating_sub(enqueued_ts) >= GC_GRACE_MS
  }

  /// Destroys one version interval with a single range call and returns the
  /// rows observed in its first scan window.
  async fn destroy_version(&self, version: u64) -> Result<Vec<KeyValue>> {
    let (version_begin, end) = self.version_range(version)?;
    let ddl = valkey_version_range(self.tenant_id.get(), self.db_id.get(), version);
    if ddl.0 != version_begin || ddl.1 != end {
      return Err(Error::CorruptMeta);
    }
    // Reuse the TSO observed by the drain instead of spending another round
    // trip on every page.
    let view = View::Snapshot(self.last_ts());
    let pair_li = self
      .view_scan(&view, &version_begin, &end, GC_RANGE_SCAN_LIMIT as u32)
      .await?;
    unsafe_destroy_range(
      &self.backend,
      &version_begin,
      &end,
      MIN_PHYSICAL_TABLE_ID,
      TimeoutBudget::empty(),
      Instant::now(),
    )
    .await?;
    Ok(pair_li)
  }

  /// Validates one queued version interval against the bound namespace.
  pub(crate) fn version_range(&self, version: u64) -> Result<ByteRange> {
    self
      .keyspace
      .validate_version_range(self.tenant_id, self.db_id, version)
  }

  /// Scans the bounded GC queue of the bound tenant and database.
  async fn scan_gc(&self, begin: Option<&[u8]>, limit: u32) -> Result<Vec<KeyValue>> {
    let begin = begin.map_or_else(
      || gc_queue_prefix(self.tenant_id, self.db_id),
      <[u8]>::to_vec,
    );
    let end = gc_queue_end(self.tenant_id, self.db_id);
    self
      .keyspace
      .guard_gc_range(self.tenant_id, self.db_id, &begin, &end)?;
    // Every page of one drain shares the TSO observed at its start.
    let ts = self.last_ts();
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
