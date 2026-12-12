//! O(1) lazy GC over the dedicated `SYS_VALKEY_GC` queue.
//!
//! `DEL`, `UNLINK`, `FLUSHDB`, overwrite and lazy expiry only enqueue the
//! discarded `[V{ver}, V{ver + 1})` interval. Once the grace window elapses the
//! drain emits exactly one `unsafe_destroy_range`, so a container with 1.5
//! million rows costs the same as one with a handful. No row-level delete is
//! ever issued before the range destroy.
//!
//! `SYS_VALKEY_GC` is the single GC track of the Valkey plane: every discarded
//! version is recorded there, and the drain observes no other queue.

use core::mem::size_of;
use std::time::Instant;

use anydb_base::{TenantId, TimeoutBudget, tso_physical_ms};
use anydb_kv::{
  KvClient, MIN_PHYSICAL_TABLE_ID, MutationEntry, ReadMode, ScanReq, unsafe_destroy_range,
};
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned, byteorder::big_endian::U64,
};

use crate::{
  Error, Result, ValkeyStore,
  key::{
    ByteRange, GcKeyTail, KeyValue, SYS_VALKEY_GC, db_end, db_prefix, gc_key, gc_queue_end,
    gc_queue_prefix,
  },
  phys_db::{DbSpace, PhysDb},
  store::View,
  system_key::{pubsub_end, pubsub_expired, pubsub_key_ts, pubsub_prefix},
};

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
/// Compile-time ceiling of the tasks one drain call may reclaim.
///
/// The caller supplies a runtime batch size, but a single background pass is
/// bounded here so a misconfigured batch can never monopolise the core or grow
/// the per-pass bookkeeping without limit.
pub const GC_DRAIN_TASK_MAX: usize = 1_024;
/// Compile-time ceiling of the pub/sub registry rows one drain call may sweep.
const PUBSUB_DRAIN_TASK_MAX: usize = 1_024;

/// Fixed queue value of one GC task.
///
/// The complete task travels in the value, so a drain decodes the identity and
/// the grace timestamp in one `zerocopy` read instead of combining a half
/// decoded key with a half decoded value. The key stays the ordered index that
/// bounds one tenant/database queue.
#[repr(C)]
#[derive(
  Debug, Clone, Copy, PartialEq, Eq, FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned,
)]
pub struct GcTask {
  /// Owning tenant.
  pub tenant_id: U64,
  /// Namespace of the owning physical database.
  pub space: u8,
  /// Owning physical database identifier.
  pub db_id: U64,
  /// Discarded version.
  pub version: U64,
  /// PD TSO physical milliseconds when the version was enqueued.
  pub enqueued_ts: U64,
}

/// Encoded width of [`GcTask`].
pub const GC_TASK_LEN: usize = size_of::<GcTask>();

impl GcTask {
  /// Builds one GC task.
  #[inline]
  #[must_use]
  pub fn new(tenant_id: TenantId, phys: impl Into<PhysDb>, version: u64, enqueued_ts: u64) -> Self {
    let phys = phys.into();
    Self {
      tenant_id: U64::new(tenant_id.get()),
      space: phys.space().tag(),
      db_id: U64::new(phys.id()),
      version: U64::new(version),
      enqueued_ts: U64::new(enqueued_ts),
    }
  }

  /// Physical database owning this task.
  pub fn phys_db(&self) -> Result<PhysDb> {
    let space = DbSpace::from_tag(self.space).ok_or(Error::CorruptMeta)?;
    Ok(match space {
      DbSpace::Identity => PhysDb::identity(self.db_id.get()),
      DbSpace::Rotation => PhysDb::rotation(self.db_id.get()),
    })
  }

  /// Logical queue key of this task.
  ///
  /// An undecodable space marker is reported instead of silently mapping the
  /// task onto the rotation namespace, which would name a different interval.
  pub fn key(&self) -> Result<Vec<u8>> {
    let phys = self.phys_db()?;
    Ok(gc_key(
      TenantId::new(self.tenant_id.get()),
      phys,
      self.version.get(),
    ))
  }

  /// Encodes the complete task as its fixed queue value.
  #[must_use]
  pub fn encode(&self) -> [u8; GC_TASK_LEN] {
    let mut out = [0_u8; GC_TASK_LEN];
    out.copy_from_slice(self.as_bytes());
    out
  }

  /// Decodes one queue value produced by [`Self::encode`].
  pub fn decode(raw: &[u8]) -> Result<Self> {
    let task = Self::read_from_bytes(raw).map_err(|_| Error::CorruptMeta)?;
    DbSpace::from_tag(task.space).ok_or(Error::CorruptMeta)?;
    Ok(task)
  }
}

/// Counters reported by one bounded GC drain.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct GcDrain {
  /// Tasks whose version interval was fully removed.
  pub task_cnt: usize,
}

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// Processes at most `max_task` queued versions.
  ///
  /// Every version past its grace window is reclaimed by one O(1) range
  /// destroy, regardless of its row count. A version inside the window is
  /// skipped without consuming the budget of the versions behind it.
  pub async fn drain_gc(&self, max_task: usize) -> Result<GcDrain> {
    let max_task = max_task.min(GC_DRAIN_TASK_MAX);
    let drain = self.drain_scope_gc(max_task).await?;
    if max_task == 0 {
      return Ok(drain);
    }
    // The pub/sub registry keeps a short retention window; sweep a bounded page
    // on every drain so a disconnected channel is reclaimed automatically.
    self.drain_pubsub_gc(PUBSUB_SWEEP_PAGE as usize).await?;
    Ok(drain)
  }

  /// Processes at most `max_task` queued versions of this physical scope.
  ///
  /// Unlike [`Self::drain_gc`], this pass never scans the tenant-level
  /// `SYS_VALKEY_PUBSUB` registry. A tenant drain serves several logical and
  /// physical scopes, so it sweeps the registry once after the loops instead of
  /// repeating the same tenant-wide scan for every scope.
  pub async fn drain_scope_gc(&self, max_task: usize) -> Result<GcDrain> {
    let max_task = max_task.min(GC_DRAIN_TASK_MAX);
    if max_task == 0 {
      return Ok(GcDrain::default());
    }
    // Flush deferred expiry first: those commits enqueue their GC tasks, and the
    // TSO observed afterwards is the first snapshot that can see every task.
    self.flush_deferred_expire().await?;
    self.observe_tso().await?;
    self.drain_local_gc(max_task).await
  }

  /// Drains the tenant/database queue written by foreground mutations.
  async fn drain_local_gc(&self, max_task: usize) -> Result<GcDrain> {
    let mut drain = GcDrain::default();
    let mut begin = None;
    let mut scanned = 0_usize;
    'scan: while drain.task_cnt < max_task && scanned < GC_QUEUE_SCAN_MAX {
      let pair_li = self.scan_gc(begin.as_deref(), GC_QUEUE_SCAN_PAGE).await?;
      let page_len = pair_li.len();
      if page_len == 0 {
        break;
      }
      scanned = scanned.saturating_add(page_len);
      let next_begin = pair_li.last().map(|(key, _)| {
        let mut next = key.clone();
        next.push(0);
        next
      });
      for (queue_key, value) in pair_li {
        if drain.task_cnt >= max_task {
          break 'scan;
        }
        let task = GcTask::decode(&value)?;
        // The ordered key and the value describe the same task; a mismatch
        // would destroy an interval the queue never named.
        let key_tail = queue_key
          .strip_prefix(SYS_VALKEY_GC)
          .ok_or(Error::CorruptMeta)?;
        let tail = GcKeyTail::ref_from_bytes(key_tail).map_err(|_| Error::CorruptMeta)?;
        if tail.tenant_id.get() != task.tenant_id.get()
          || tail.space != task.space
          || tail.db_id.get() != task.db_id.get()
          || tail.version.get() != task.version.get()
        {
          return Err(Error::CorruptMeta);
        }
        if !self.gc_ready(task.enqueued_ts.get()) {
          continue;
        }
        self.destroy_version(task.version.get()).await?;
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

  /// Reclaims expired `SYS_VALKEY_PUBSUB` registry rows.
  ///
  /// The registry keeps a short retention window, so a disconnected channel is
  /// removed by the same background pass instead of leaking forever. Each page
  /// is read and deleted in one optimistic transaction, so a row refreshed by a
  /// concurrent publisher conflicts instead of being deleted. A row that does
  /// not carry the fixed registry layout is reported instead of being skipped.
  pub async fn drain_pubsub_gc(&self, max_task: usize) -> Result<usize> {
    let max_task = max_task.min(PUBSUB_DRAIN_TASK_MAX);
    if max_task == 0 {
      return Ok(0);
    }
    let mut cursor = pubsub_prefix(self.tenant_id);
    let end = pubsub_end(self.tenant_id);
    let mut done = 0_usize;
    loop {
      let txn = self
        .begin_txn()
        .await?
        .with_request_source("internal_valkey_gc");
      let now = self.now_ms(&View::Txn(&txn));
      let pair_li = txn.scan(&cursor, &end, PUBSUB_SWEEP_PAGE).await?;
      if pair_li.is_empty() {
        return Ok(done);
      }
      let page_len = pair_li.len();
      let mut mutation_li = Vec::new();
      for (key, _) in &pair_li {
        self.keyspace.guard_pubsub_key(self.tenant_id, key)?;
        let ts_seq = pubsub_key_ts(key).ok_or(Error::CorruptMeta)?;
        if pubsub_expired(ts_seq, now) {
          mutation_li.push(MutationEntry::delete(key));
          done += 1;
        }
        cursor = key.clone();
        cursor.push(0);
        if done >= max_task {
          break;
        }
      }
      // The pub/sub registry is a tenant-level system prefix unrelated to any
      // logical or physical database, so sweeping it must not fence a database
      // map row: a rotated physical store has no matching map row of its own.
      self.commit_raw(txn, mutation_li).await?;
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

  /// Destroys one version interval with a single range call.
  ///
  /// Version zero is the reserved whole-database marker written by
  /// `FLUSHDB`/`FLUSHALL`; it destroys `[v{tid}{phys}, v{tid}{phys + 1})`,
  /// covering the metadata rows, every version interval and the search rows in
  /// one call.
  async fn destroy_version(&self, version: u64) -> Result<()> {
    let (version_begin, end) = if version == 0 {
      self.db_range()?
    } else {
      self.version_range(version)?
    };
    unsafe_destroy_range(
      &self.backend,
      &version_begin,
      &end,
      MIN_PHYSICAL_TABLE_ID,
      TimeoutBudget::empty(),
      Instant::now(),
    )
    .await?;
    Ok(())
  }

  /// Destroys one whole physical database range immediately.
  ///
  /// The caller must have committed a rotation that no longer references
  /// `phys`, so no concurrent writer can recreate a row inside the range.
  pub(crate) async fn destroy_phys_now(&self, phys: PhysDb) -> Result<()> {
    let begin = db_prefix(self.tenant_id, phys);
    let end = db_end(self.tenant_id, phys);
    self
      .keyspace
      .guard_user_range(self.tenant_id, phys, &begin, &end)?;
    unsafe_destroy_range(
      &self.backend,
      &begin,
      &end,
      MIN_PHYSICAL_TABLE_ID,
      TimeoutBudget::empty(),
      Instant::now(),
    )
    .await?;
    Ok(())
  }

  /// Range of one whole physical database of the bound tenant.
  fn db_range(&self) -> Result<ByteRange> {
    let phys = self.phys_db.get();
    let begin = db_prefix(self.tenant_id, phys);
    let end = db_end(self.tenant_id, phys);
    self
      .keyspace
      .guard_user_range(self.tenant_id, phys, &begin, &end)?;
    Ok((begin, end))
  }

  /// Validates one queued version interval against the bound namespace.
  pub(crate) fn version_range(&self, version: u64) -> Result<ByteRange> {
    self
      .keyspace
      .validate_version_range(self.tenant_id, self.phys_db.get(), version)
  }

  /// Scans the bounded GC queue of the bound tenant and database.
  async fn scan_gc(&self, begin: Option<&[u8]>, limit: u32) -> Result<Vec<KeyValue>> {
    let phys = self.phys_db.get();
    let begin = begin.map_or_else(|| gc_queue_prefix(self.tenant_id, phys), <[u8]>::to_vec);
    let end = gc_queue_end(self.tenant_id, phys);
    self
      .keyspace
      .guard_gc_range(self.tenant_id, phys, &begin, &end)?;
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
