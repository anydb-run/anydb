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

use anydb_base::{TSO_LOGICAL_BIT, TenantId, TimeoutBudget};
use anydb_kv::{
  GcPd, KvClient, MIN_PHYSICAL_TABLE_ID, MutationEntry, ReadMode, ScanReq, unsafe_destroy_range,
};
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned, byteorder::big_endian::U64,
};

use crate::{
  Error, Result, ValkeyStore,
  gc_permit::{GcDenyReason, GcPermit, GcPermitCtx, UnattachedGcPd},
  gc_stamp::GcRepairOutcome,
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
/// Lease window of one validated database-map read, in full-TSO units.
///
/// [`crate::DbMapLease`] grants every writer the span between its leader read
/// of the `SYS_VALKEY_DB_MAP` row and its commit, so a rotation that retires
/// the physical database behind the map entry must not destroy that range
/// before one whole window elapsed after its own enqueue timestamp. Carrying
/// the window in TSO units keeps the comparison against `enqueued_ts` exact;
/// truncating to milliseconds would admit readers that committed inside the
/// same millisecond.
pub const DB_MAP_LEASE_TSO: u64 = GC_GRACE_MS << TSO_LOGICAL_BIT;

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
  /// Owning tenant generation.
  pub tenant_gen: U64,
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
      tenant_gen: U64::new(phys.tenant_gen()),
      space: phys.space().tag(),
      db_id: U64::new(phys.id()),
      version: U64::new(version),
      enqueued_ts: U64::new(enqueued_ts),
    }
  }

  /// Physical database owning this task.
  pub fn phys_db(&self) -> Result<PhysDb> {
    let space = DbSpace::from_tag(self.space).ok_or(Error::CorruptMeta)?;
    Ok(
      match space {
        DbSpace::Identity => PhysDb::identity(self.db_id.get()),
        DbSpace::Rotation => PhysDb::rotation(self.db_id.get()),
      }
      .with_gen(self.tenant_gen.get()),
    )
  }

  /// Logical queue key of this task.
  ///
  /// The key carries the enqueue TSO ahead of the version, so the queue reads
  /// as a time-ordered index and the drain always meets lease-expired tasks
  /// first. An undecodable space marker is reported instead of silently
  /// mapping the task onto the rotation namespace, which would name a
  /// different interval.
  pub fn key(&self) -> Result<Vec<u8>> {
    let phys = self.phys_db()?;
    Ok(gc_key(
      TenantId::new(self.tenant_id.get()),
      phys,
      self.enqueued_ts.get(),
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

/// Detailed counters and deferral reasons reported by one bounded GC drain.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GcDrainReport {
  /// Tasks whose version interval was fully removed.
  pub task_cnt: usize,
  /// Pending commit stamps repaired with a conservative TSO upper bound.
  pub repaired_cnt: usize,
  /// Tasks retained in the queue because physical deletion was not permitted.
  pub deferred_cnt: usize,
  /// Distinct permission-denial reasons observed during this pass.
  pub deny_reason_li: Vec<GcDenyReason>,
}

/// Records one deferral reason without duplicating entries.
fn record_deny(report: &mut GcDrainReport, reason: GcDenyReason) {
  report.deferred_cnt = report.deferred_cnt.saturating_add(1);
  if !report.deny_reason_li.contains(&reason) {
    report.deny_reason_li.push(reason);
  }
}

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// Processes at most `max_task` queued versions in standalone unattached mode.
  pub async fn drain_gc(&self, max_task: usize) -> Result<GcDrain> {
    let report = self
      .drain_gc_with_pd(max_task, &GcPermitCtx::<UnattachedGcPd>::unattached())
      .await?;
    Ok(GcDrain {
      task_cnt: report.task_cnt,
    })
  }

  /// Processes at most `max_task` queued versions gated by the unified
  /// permission check over `ctx`.
  pub async fn drain_gc_with_pd<P: GcPd>(
    &self,
    max_task: usize,
    ctx: &GcPermitCtx<'_, P>,
  ) -> Result<GcDrainReport> {
    let max_task = max_task.min(GC_DRAIN_TASK_MAX);
    let report = self.drain_scope_gc_with_pd(max_task, ctx).await?;
    if max_task == 0 {
      return Ok(report);
    }
    // The pub/sub registry keeps a short retention window; sweep a bounded page
    // on every drain so a disconnected channel is reclaimed automatically.
    self.drain_pubsub_gc(PUBSUB_SWEEP_PAGE as usize).await?;
    Ok(report)
  }

  /// Processes at most `max_task` queued versions of this physical scope in
  /// standalone unattached mode.
  pub async fn drain_scope_gc(&self, max_task: usize) -> Result<GcDrain> {
    let report = self
      .drain_scope_gc_with_pd(max_task, &GcPermitCtx::<UnattachedGcPd>::unattached())
      .await?;
    Ok(GcDrain {
      task_cnt: report.task_cnt,
    })
  }

  /// Processes at most `max_task` queued versions of this physical scope gated
  /// by `ctx`.
  pub async fn drain_scope_gc_with_pd<P: GcPd>(
    &self,
    max_task: usize,
    ctx: &GcPermitCtx<'_, P>,
  ) -> Result<GcDrainReport> {
    let max_task = max_task.min(GC_DRAIN_TASK_MAX);
    if max_task == 0 {
      return Ok(GcDrainReport::default());
    }
    // Flush deferred expiry first: those commits enqueue their GC tasks, and the
    // TSO observed afterwards is the first snapshot that can see every task.
    self.flush_deferred_expire().await?;
    self.observe_tso().await?;
    self.drain_local_gc_with_permit(max_task, ctx).await
  }

  /// Drains the tenant/database queue, recovering unfinalised commit stamps
  /// conservatively before checking physical destruction permission.
  async fn drain_local_gc_with_permit<P: GcPd>(
    &self,
    max_task: usize,
    ctx: &GcPermitCtx<'_, P>,
  ) -> Result<GcDrainReport> {
    let mut report = GcDrainReport::default();
    let mut begin = None;
    let mut scanned = 0_usize;
    let obs_ts = self.last_ts();
    'scan: while report.task_cnt < max_task && scanned < GC_QUEUE_SCAN_MAX {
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
      let mut decoded_li = Vec::with_capacity(page_len);
      for (queue_key, value) in pair_li {
        let task = GcTask::decode(&value)?;
        // The ordered key and the value describe the same task; a mismatch
        // would destroy an interval the queue never named.
        let key_tail = queue_key
          .strip_prefix(SYS_VALKEY_GC)
          .ok_or(Error::CorruptMeta)?;
        let tail = GcKeyTail::ref_from_bytes(key_tail).map_err(|_| Error::CorruptMeta)?;
        if tail.tenant_id.get() != task.tenant_id.get()
          || tail.tenant_gen.get() != task.tenant_gen.get()
          || tail.space != task.space
          || tail.db_id.get() != task.db_id.get()
          || tail.enqueued_ts.get() != task.enqueued_ts.get()
          || tail.version.get() != task.version.get()
        {
          return Err(Error::CorruptMeta);
        }
        decoded_li.push((queue_key, task));
      }
      let mut stamp_map = self.load_gc_stamp_map(&decoded_li, obs_ts).await?;
      for (queue_key, task) in decoded_li {
        let phys = task.phys_db()?;
        let version = task.version.get();
        let (drop_ts, just_repaired, current_queue_key) =
          match stamp_map.remove(&(phys, version)) {
            Some(stamp) if !stamp.is_finalized() => {
              match self
                .repair_gc_stamp_at(obs_ts, &queue_key, &task, &stamp)
                .await?
              {
                GcRepairOutcome::Gone => continue,
                GcRepairOutcome::Retry => {
                  record_deny(&mut report, GcDenyReason::UnfinalisedCommitBound);
                  continue;
                }
                GcRepairOutcome::Finalized {
                  drop_ts,
                  queue_key_updated,
                } => {
                  report.repaired_cnt = report.repaired_cnt.saturating_add(1);
                  let key = if queue_key_updated {
                    gc_key(self.tenant_id, phys, drop_ts, version)
                  } else {
                    queue_key
                  };
                  (drop_ts, true, key)
                }
              }
            }
            Some(stamp) => (
              stamp.commit_ts.get().max(task.enqueued_ts.get()),
              false,
              queue_key,
            ),
            None => (task.enqueued_ts.get(), false, queue_key),
          };
        if !self.gc_ready(drop_ts) {
          record_deny(&mut report, GcDenyReason::GraceWindow);
          if just_repaired {
            continue;
          }
          break 'scan;
        }
        match self.destroy_version_with_permit(version, drop_ts, ctx).await? {
          GcPermit::Allow => {
            self
              .delete_task_and_stamp(&current_queue_key, phys, version)
              .await?;
            report.task_cnt = report.task_cnt.saturating_add(1);
            if report.task_cnt >= max_task {
              break 'scan;
            }
          }
          GcPermit::Deny(reason) => {
            record_deny(&mut report, reason);
          }
        }
      }
      begin = next_begin;
      if page_len < GC_QUEUE_SCAN_PAGE as usize {
        break;
      }
    }
    Ok(report)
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

  /// Whether one enqueue TSO left the whole lease window behind.
  ///
  /// Both stamps are complete 64-bit commit TSOs, so the subtraction is exact:
  /// a task enqueued within the same millisecond as the observed timestamp
  /// still counts as inside the window instead of passing through a
  /// millisecond truncation.
  pub(crate) fn gc_ready(&self, enqueued_ts: u64) -> bool {
    if self.clock_overridden() {
      return true;
    }
    self.last_ts().saturating_sub(enqueued_ts) >= DB_MAP_LEASE_TSO
  }

  /// Destroys one version interval once the unified permission check allows it.
  async fn destroy_version_with_permit<P: GcPd>(
    &self,
    version: u64,
    drop_ts: u64,
    ctx: &GcPermitCtx<'_, P>,
  ) -> Result<GcPermit> {
    let (version_begin, end) = if version == 0 {
      self.db_range()?
    } else {
      self.version_range(version)?
    };
    let permit = self
      .check_destroy_permit(&version_begin, &end, drop_ts, ctx)
      .await?;
    if permit != GcPermit::Allow {
      return Ok(permit);
    }
    unsafe_destroy_range(
      &self.backend,
      &version_begin,
      &end,
      MIN_PHYSICAL_TABLE_ID,
      TimeoutBudget::empty(),
      Instant::now(),
    )
    .await?;
    Ok(GcPermit::Allow)
  }

  /// Destroys one whole physical database range once permitted by the unified
  /// permission check, returning `GcPermit::Allow` or `GcPermit::Deny`.
  pub(crate) async fn destroy_phys_now_with_permit<P: GcPd>(
    &self,
    phys: PhysDb,
    drop_ts: u64,
    ctx: &GcPermitCtx<'_, P>,
  ) -> Result<GcPermit> {
    let begin = db_prefix(self.tenant_id, phys);
    let end = db_end(self.tenant_id, phys);
    self
      .keyspace
      .guard_user_range(self.tenant_id, phys, &begin, &end)?;
    let permit = self.check_destroy_permit(&begin, &end, drop_ts, ctx).await?;
    if permit != GcPermit::Allow {
      return Ok(permit);
    }
    unsafe_destroy_range(
      &self.backend,
      &begin,
      &end,
      MIN_PHYSICAL_TABLE_ID,
      TimeoutBudget::empty(),
      Instant::now(),
    )
    .await?;
    Ok(GcPermit::Allow)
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

  /// Validates one GC task row against the bound tenant and database queue.
  ///
  /// A time-ordered task key is one single-key range inside the queue, so the
  /// range guard covers it without a second fixed-width namespace contract.
  pub(crate) fn guard_gc_task_row(&self, phys: PhysDb, key: &[u8]) -> Result<()> {
    let mut end = key.to_vec();
    end.push(0);
    self
      .keyspace
      .guard_gc_range(self.tenant_id, phys, key, &end)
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
}
