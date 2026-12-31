//! Dual-track range GC: probe, MVCC tombstone or range deletion.
//!
//! A task is retired in `(keyspace, drop_ts, org, task_id)` key order. One SQL
//! range that is empty costs zero writes, a small one is deleted as ordinary
//! MVCC tombstones, and a larger range or a non-table task goes through
//! `delete_range`. The probe is a single bounded scan, so a huge table is never
//! read to decide its track.

use anydb_base::{
  KeyRange as BaseKeyRange, TimeoutBudget, TimeoutKind, tso_physical_ms, tso_to_hlc_u64,
};
use anydb_catalog::{
  CatalogMutation, gc_task_done_key, gc_task_final_keyspace_prefix, gc_task_key,
  gc_task_open_keyspace_prefix, gc_task_quarantine_key, gc_task_quarantine_keyspace_prefix,
  is_cas_conflict,
};
use anydb_spi_kv::{KeyRange, KvErr, KvPair, KvStore, WriteCond};
use anydb_spi_type::KeyspaceCodec;
use hio_sync::AbortToken;
use log::warn;
use ordkey::prefix_end;

use super::{
  GC_TASK_PAGE, GcBound, GcDrain, GcPrefix, GcQueue, GcRoute, GcTarget, GcTask, NoSafePoint,
  SafePointPlane,
  advance::sample_tso_ts,
  kv_plane::{kv_barrier_floor, kv_load_watermark},
  validate_task,
};
use crate::error::{Error, Result, commit_ddl_mutations};

/// Largest SQL range retired as ordinary MVCC tombstones instead of a range
/// deletion. Above this bound a range is assumed to span many extents.
const GC_SMALL_RANGE_KEYS: usize = 1_024;
/// Largest key bytes of a SQL range retired as ordinary MVCC tombstones.
///
/// Long keys are bounded independently of the row count so the key-only probe
/// and its tombstone batch never grow unbounded.
const GC_SMALL_RANGE_BYTE_MAX: usize = 1 << 20;
/// Deletions committed by one small-range MVCC batch.
const GC_DELETE_BATCH: usize = 256;

/// One durable GC task queue scanned by a drain pass.
#[derive(Clone, Copy)]
enum GcQueueTag {
  Final,
  Quarantine,
}

impl GcQueueTag {
  /// Keyspace prefix of this queue.
  fn prefix(self, keyspace_id: u32) -> Vec<u8> {
    match self {
      Self::Final => gc_task_final_keyspace_prefix(keyspace_id),
      Self::Quarantine => gc_task_quarantine_keyspace_prefix(keyspace_id),
    }
  }

  /// Key of one task of this queue dropped at `drop_ts`.
  fn key(self, keyspace_id: u32, drop_ts: u64) -> Vec<u8> {
    match self {
      Self::Final => gc_task_key(keyspace_id, drop_ts, 0, 0),
      Self::Quarantine => gc_task_quarantine_key(keyspace_id, drop_ts, 0, 0),
    }
  }

  /// Exclusive end of one keyspace queue the bound can retire.
  fn scan_end(self, keyspace_id: u32, bound: GcBound) -> Result<Vec<u8>> {
    if bound.min() == u64::MAX {
      let prefix = self.prefix(keyspace_id);
      prefix_end(&prefix).ok_or(Error::UnsafeRange("GC task prefix has no successor"))
    } else {
      Ok(self.key(keyspace_id, bound.min() + 1))
    }
  }

  /// Classifies one scanned row, rejecting or preserving invalid rows by queue.
  fn classify(self, keyspace_id: u32, raw: &[u8]) -> QueueRow {
    let task = match GcTask::decode(raw) {
      Ok(task) => task,
      Err(err) => {
        match self {
          Self::Final => warn!("quarantining malformed SYS_GC_TASK row: {err}"),
          Self::Quarantine => {
            warn!("leaving malformed quarantined SYS_GC_TASK row for manual repair: {err}");
          }
        }
        return self.invalid_row();
      }
    };
    if matches!(self, Self::Quarantine) && !task.is_finalised() {
      warn!("leaving unfinalised quarantined SYS_GC_TASK row untouched");
      return self.invalid_row();
    }
    if task.keyspace_id != keyspace_id {
      match self {
        Self::Final => warn!("quarantining SYS_GC_TASK row stored under a foreign keyspace"),
        Self::Quarantine => {
          warn!("leaving quarantined SYS_GC_TASK row stored under a foreign keyspace");
        }
      }
      return self.invalid_row();
    }
    if let Err(err) = validate_task(&task) {
      match self {
        Self::Final => warn!("quarantining invalid SYS_GC_TASK row: {err}"),
        Self::Quarantine => {
          warn!("leaving invalid quarantined SYS_GC_TASK row for manual repair: {err}");
        }
      }
      return self.invalid_row();
    }
    QueueRow::Task(task)
  }

  /// Outcome of an invalid row: live rows are removed, quarantined rows kept.
  fn invalid_row(self) -> QueueRow {
    match self {
      Self::Final => QueueRow::Poison,
      Self::Quarantine => QueueRow::Leave,
    }
  }
}

/// Classification of one scanned GC task row.
enum QueueRow {
  Task(GcTask),
  Poison,
  Leave,
}

/// Safe-point bound, pre-scanned per-keyspace barrier floors, and optional round TSO timestamp.
pub(super) type DrainFloors<'a> = (GcBound, &'a [(u32, Option<u64>)], Option<u64>);

/// Shared state of one routed drain pass over a keyspace segment.
struct DrainCtx<'a, B: KvStore> {
  backend: &'a B,
  keyspace: &'a KeyspaceCodec,
  target_li: &'a [GcTarget<'a, B>],
  scan_keyspace: u32,
  ts: u64,
  budget: TimeoutBudget,
  abort: &'a AbortToken,
}

impl<B: KvStore> DrainCtx<'_, B> {
  /// Scans one page of a GC task range at `LATEST`; mutations guard via CAS/version.
  async fn scan(&self, begin: Vec<u8>, end: Vec<u8>) -> Result<Vec<KvPair>> {
    let deadline = self.budget.effective_deadline_checked()?;
    self
      .backend
      .scan(
        &KeyRange::forward(begin, end, GC_TASK_PAGE as usize),
        None,
        deadline,
      )
      .await
      .map_err(Error::from)
  }
}

impl GcQueue {
  /// Retires every task of the scanning keyspace the safe point passed.
  ///
  /// This is the single-keyspace entry point. A task stamped with another
  /// keyspace is left for the routed runtime that owns it instead of being
  /// destroyed through this backend.
  pub async fn drain<B: KvStore>(
    &mut self,
    keyspace: &KeyspaceCodec,
    backend: &B,
    safe_point: GcBound,
    run: GcDrain<'_>,
  ) -> Result<usize> {
    self
      .drain_routed(
        GcRoute {
          target_li: &[],
          safe_point: &NoSafePoint,
        },
        keyspace,
        backend,
        safe_point,
        run,
      )
      .await
  }

  /// Retires every task the safe point already passed.
  ///
  /// Finalised tasks are streamed in `(keyspace, drop_ts, org, task_id)` key
  /// order, each keyspace truncated at its own safe point, so protected tasks
  /// are never read and an old protected task cannot hide a newer collectable
  /// one. Open tasks advance one bounded page per keyspace before the finalised
  /// queue. A `DROP` that queues several ranges is one task, and each range
  /// picks its own track: a probed empty range costs zero writes, a range with
  /// at most `GC_SMALL_RANGE_KEYS` rows is deleted as ordinary MVCC
  /// tombstones, and a larger range or a non-table task goes through
  /// `delete_range`.
  ///
  /// `target_li` names every keyspace this runtime owns. A stamped task is
  /// destroyed through its own backend and keyspace, and it is gated by the GC
  /// state of that same keyspace: borrowing the scanning keyspace's safe point
  /// would destroy data another keyspace still protects with a `GcBarrier`. An
  /// unstamped task (`keyspace_id == 0`) is rejected as invalid by the queue
  /// classifier. A stamped task whose keyspace is not owned by this runtime is
  /// left untouched for the runtime that does own it.
  pub async fn drain_routed<P: SafePointPlane, B: KvStore>(
    &mut self,
    route: GcRoute<'_, B, P>,
    keyspace: &KeyspaceCodec,
    backend: &B,
    safe_point: GcBound,
    run: GcDrain<'_>,
  ) -> Result<usize> {
    self
      .drain_routed_with_floors(route, (keyspace, backend), (safe_point, &[], None), run)
      .await
  }

  /// Routed drain reusing per-keyspace barrier floors and optional `now_ts` measured during watermark advance.
  pub(super) async fn drain_routed_with_floors<P: SafePointPlane, B: KvStore>(
    &mut self,
    route: GcRoute<'_, B, P>,
    (keyspace, backend): (&KeyspaceCodec, &B),
    (safe_point, floor_li, now_ts): DrainFloors<'_>,
    run: GcDrain<'_>,
  ) -> Result<usize> {
    let GcRoute {
      target_li,
      safe_point: plane,
    } = route;
    let GcDrain {
      stamp,
      budget,
      abort,
    } = run;
    // Only the core that holds `SYS_GC_LEASE` may destroy ranges; a follower
    // reaching this path is a stale scheduler and must not touch data.
    let scan_keyspace = keyspace.id().get();
    Self::verify_stamp(backend, scan_keyspace, stamp, budget).await?;
    let ts = match now_ts {
      Some(ts) => ts,
      None => sample_tso_ts(backend, budget).await?,
    };
    let now_ms = tso_physical_ms(ts);
    let scan_floor = match floor_li.iter().find(|(id, _)| *id == scan_keyspace) {
      Some((_, floor)) => *floor,
      None => kv_barrier_floor(backend, scan_keyspace, now_ms, budget).await?,
    };
    let clamped_scan_bound = match scan_floor {
      Some(floor) => GcBound {
        txn_safe_point: safe_point.txn_safe_point.min(floor),
        gc_safe_point: safe_point.gc_safe_point.min(floor),
      },
      None => safe_point,
    };
    self.last_safe_point = self.last_safe_point.max(clamped_scan_bound.gc_safe_point);
    let mut segment_li = Vec::with_capacity(1 + target_li.len());
    segment_li.push((scan_keyspace, clamped_scan_bound));
    for target in target_li {
      let keyspace_id = target.keyspace.id().get();
      if segment_li.iter().any(|(id, _)| *id == keyspace_id) {
        continue;
      }
      let mut bound = plane.gc_bound(keyspace_id)?;
      let kv_bound = kv_load_watermark(target.backend, keyspace_id, budget).await?;
      bound.txn_safe_point = bound.txn_safe_point.max(kv_bound.txn_safe_point);
      bound.gc_safe_point = bound.gc_safe_point.max(kv_bound.gc_safe_point);
      if let Some((_, cached_floor)) = floor_li.iter().find(|(id, _)| *id == keyspace_id) {
        if let Some(floor) = *cached_floor {
          bound.txn_safe_point = bound.txn_safe_point.min(floor);
          bound.gc_safe_point = bound.gc_safe_point.min(floor);
        }
      } else {
        if let Some(floor) = kv_barrier_floor(target.backend, keyspace_id, now_ms, budget).await? {
          bound.txn_safe_point = bound.txn_safe_point.min(floor);
          bound.gc_safe_point = bound.gc_safe_point.min(floor);
        }
        if let Some(floor) = kv_barrier_floor(backend, keyspace_id, now_ms, budget).await? {
          bound.txn_safe_point = bound.txn_safe_point.min(floor);
          bound.gc_safe_point = bound.gc_safe_point.min(floor);
        }
      }
      segment_li.push((keyspace_id, bound));
    }
    segment_li.sort_unstable_by_key(|(keyspace_id, _)| *keyspace_id);
    let ctx = DrainCtx {
      backend,
      keyspace,
      target_li,
      scan_keyspace,
      ts,
      budget,
      abort,
    };
    let mut done = 0_usize;
    for (keyspace_id, bound) in segment_li {
      if abort.is_aborted() {
        break;
      }
      let repaired_li = Self::repair_open_page(&ctx, keyspace_id).await?;
      for (key, task) in repaired_li {
        if abort.is_aborted() {
          break;
        }
        done = done.saturating_add(self.handle_final_task(&ctx, &task, bound, &key).await?);
      }
      if abort.is_aborted() {
        break;
      }
      if bound.min() == 0 {
        continue;
      }
      for tag in [GcQueueTag::Final, GcQueueTag::Quarantine] {
        done = done.saturating_add(self.drain_queue_ks(&ctx, tag, keyspace_id, bound).await?);
        if abort.is_aborted() {
          break;
        }
      }
    }
    Ok(done)
  }

  /// Advances one bounded page of open tasks of one keyspace.
  async fn repair_open_page<B: KvStore>(
    ctx: &DrainCtx<'_, B>,
    keyspace_id: u32,
  ) -> Result<Vec<(Vec<u8>, GcTask)>> {
    let begin = gc_task_open_keyspace_prefix(keyspace_id);
    let (begin, end) = BaseKeyRange::prefix_range(&begin).to_kv_bounds();
    let pair_li = ctx.scan(begin, end).await?;
    let mut out = Vec::new();
    let mut poison_key_li = Vec::new();
    for pair in pair_li {
      if ctx.abort.is_aborted() {
        break;
      }
      let task = match GcTask::decode(&pair.val) {
        Ok(task) => task,
        Err(err) => {
          warn!("quarantining malformed SYS_GC_TASK row: {err}");
          poison_key_li.push(pair.key);
          continue;
        }
      };
      if task.is_finalised() || task.keyspace_id != keyspace_id || validate_task(&task).is_err() {
        warn!("quarantining invalid open SYS_GC_TASK row");
        poison_key_li.push(pair.key);
        continue;
      }
      let task = match Self::repair_at(ctx.backend, task, ctx.ts, ctx.budget).await {
        Ok(task) => task,
        Err(Error::Kv(err)) if is_cas_conflict(&err) => continue,
        Err(err) => return Err(err),
      };
      let key = gc_task_key(task.keyspace_id, task.drop_ts, task.org_id, task.task_id);
      out.push((key, task));
    }
    if !poison_key_li.is_empty() && !ctx.abort.is_aborted() {
      Self::delete_task_li(ctx.backend, poison_key_li, ctx.budget).await?;
    }
    Ok(out)
  }

  /// Streams one queue of one keyspace up to its safe point.
  async fn drain_queue_ks<B: KvStore>(
    &self,
    ctx: &DrainCtx<'_, B>,
    tag: GcQueueTag,
    keyspace_id: u32,
    bound: GcBound,
  ) -> Result<usize> {
    let end = tag.scan_end(keyspace_id, bound)?;
    let range = BaseKeyRange::new(tag.prefix(keyspace_id), end);
    let (begin, end) = range.to_kv_bounds();
    let mut cursor = begin;
    let mut done = 0_usize;
    loop {
      if ctx.abort.is_aborted() {
        break;
      }
      let pair_li = ctx.scan(cursor.clone(), end.clone()).await?;
      let Some(last_pair) = pair_li.last() else {
        break;
      };
      let last_key = last_pair.key.clone();
      let mut poison_key_li = Vec::new();
      for pair in pair_li {
        if ctx.abort.is_aborted() {
          break;
        }
        match tag.classify(keyspace_id, &pair.val) {
          QueueRow::Task(task) => {
            let usage = matches!(task.prefix, GcPrefix::SqlUsage { .. });
            let retired = match tag {
              GcQueueTag::Final => self.handle_final_task(ctx, &task, bound, &pair.key).await?,
              GcQueueTag::Quarantine => {
                self
                  .handle_quarantine_task(ctx, &task, bound, &pair.key)
                  .await?
              }
            };
            done = done.saturating_add(retired);
            // A paged accounting task must finish before the later destroy
            // task of the same table becomes eligible in key order.
            if usage && matches!(tag, GcQueueTag::Final) && retired == 0 {
              return Ok(done);
            }
          }
          QueueRow::Poison => poison_key_li.push(pair.key),
          QueueRow::Leave => {}
        }
      }
      if !poison_key_li.is_empty() && !ctx.abort.is_aborted() {
        Self::delete_task_li(ctx.backend, poison_key_li, ctx.budget).await?;
      }
      if ctx.abort.is_aborted() {
        break;
      }
      let Some(next) = range.next_page_cursor(&cursor, &last_key) else {
        break;
      };
      cursor = next;
    }
    Ok(done)
  }

  /// Retires one finalised or repaired task and closes its key and marker.
  async fn handle_final_task<B: KvStore>(
    &self,
    ctx: &DrainCtx<'_, B>,
    task: &GcTask,
    bound: GcBound,
    key: &[u8],
  ) -> Result<usize> {
    if ctx.abort.is_aborted() || !bound.allows_destroy(task.drop_ts) {
      return Ok(0);
    }
    let Some((task_keyspace, task_backend)) = select_task_target(
      ctx.target_li,
      ctx.keyspace,
      ctx.backend,
      ctx.scan_keyspace,
      task,
    ) else {
      return Ok(0);
    };
    if matches!(task.prefix, GcPrefix::SqlUsage { .. }) {
      return super::usage::step_usage_task(task_backend, key, task, ctx.budget, ctx.abort).await;
    }
    let retire = RetireTask {
      keyspace: task_keyspace,
      backend: task_backend,
      safe_point: bound,
      task,
      budget: ctx.budget,
      abort: ctx.abort,
    };
    match self.retire_task(&retire).await {
      Ok(()) => {
        Self::delete_final_task(ctx.backend, key, task, ctx.budget).await?;
        Ok(task.range_li.len())
      }
      Err(err) => {
        if !permanent_destroy_rejection(&err) {
          return Err(err);
        }
        // The safety guard will keep rejecting this range, but deleting the
        // row would erase the only record of data that still needs cleanup.
        // Move it to the quarantine namespace so later tasks keep moving
        // while the row stays inspectable, retryable and removable.
        warn!(
          "quarantining GC task {} after a permanent rejection: {err}",
          task.task_id
        );
        Self::quarantine_task(ctx.backend, key, task, ctx.budget).await?;
        Ok(0)
      }
    }
  }

  /// Retires one quarantined task once its own safe point allows it.
  async fn handle_quarantine_task<B: KvStore>(
    &self,
    ctx: &DrainCtx<'_, B>,
    task: &GcTask,
    bound: GcBound,
    key: &[u8],
  ) -> Result<usize> {
    if ctx.abort.is_aborted() || !bound.allows_destroy(task.drop_ts) {
      return Ok(0);
    }
    let Some((task_keyspace, task_backend)) = select_task_target(
      ctx.target_li,
      ctx.keyspace,
      ctx.backend,
      ctx.scan_keyspace,
      task,
    ) else {
      return Ok(0);
    };
    let retire = RetireTask {
      keyspace: task_keyspace,
      backend: task_backend,
      safe_point: bound,
      task,
      budget: ctx.budget,
      abort: ctx.abort,
    };
    match self.retire_task(&retire).await {
      Ok(()) => {
        Self::delete_task_li(ctx.backend, vec![key.to_vec()], ctx.budget).await?;
        warn!("retired quarantined GC task {} after retry", task.task_id);
        Ok(task.range_li.len())
      }
      Err(err) => {
        if permanent_destroy_rejection(&err) {
          warn!("GC task {} remains quarantined: {err}", task.task_id);
        } else {
          // A transient retry failure must not stall the live queue; the
          // quarantined row survives for the next round.
          warn!("quarantined GC task {} retry failed: {err}", task.task_id);
        }
        Ok(0)
      }
    }
  }

  /// Retires every range of one task through its own GC track.
  async fn retire_task<B: KvStore>(&self, retire: &RetireTask<'_, B>) -> Result<()> {
    if retire.keyspace.id().get() != retire.task.keyspace_id {
      return Err(anydb_cdc::Error::SafePointMismatch.into());
    }
    if !retire.safe_point.allows_destroy(retire.task.drop_ts) {
      return Err(Error::UnsafeRange(
        "drop timestamp is still protected by safe point",
      ));
    }
    let deadline = retire.budget.effective_deadline_checked()?;
    for (start, end) in &retire.task.range_li {
      if retire.abort.is_aborted() {
        return Err(Error::Timeout(TimeoutKind::Statement));
      }
      if self.retire_range(retire, start, end).await? {
        continue;
      }
      anydb_cdc::validate_keyspace_range(retire.keyspace, start, end)
        .map_err(|_| anydb_base::Error::KeyRange("physical range outside configured keyspace"))?;
      let fence = retire.backend.shard_fence(start)?;
      retire
        .backend
        .delete_range(&[fence], start, end, deadline)
        .await?;
    }
    Ok(())
  }

  /// Deletes one small SQL range through ordinary MVCC tombstones.
  ///
  /// Returns `true` when the range needs no range deletion, which is the case
  /// for an empty range and for one whose rows were all tombstoned.
  async fn retire_range<B: KvStore>(
    &self,
    retire: &RetireTask<'_, B>,
    start: &[u8],
    end: &[u8],
  ) -> Result<bool> {
    if !matches!(
      retire.task.prefix,
      GcPrefix::Sql(_) | GcPrefix::SqlExtent { .. }
    ) {
      return Ok(false);
    }
    let deadline = retire.budget.effective_deadline_checked()?;
    let pair_li = retire
      .backend
      .scan(
        &KeyRange::forward(start.to_vec(), end.to_vec(), GC_SMALL_RANGE_KEYS + 1),
        Some(tso_to_hlc_u64(retire.safe_point.min())),
        deadline,
      )
      .await?;
    if pair_li.is_empty() {
      return Ok(true);
    }
    let total_key_byte: usize = pair_li.iter().map(|pair| pair.key.len()).sum();
    if pair_li.len() > GC_SMALL_RANGE_KEYS || total_key_byte > GC_SMALL_RANGE_BYTE_MAX {
      return Ok(false);
    }
    for batch in pair_li.chunks(GC_DELETE_BATCH) {
      if retire.abort.is_aborted() {
        return Err(Error::Timeout(TimeoutKind::Statement));
      }
      let mutation_li: Vec<CatalogMutation> = batch
        .iter()
        .map(|pair| CatalogMutation::delete(&pair.key))
        .collect();
      commit_ddl_mutations(retire.backend, mutation_li, retire.budget).await?;
    }
    Ok(true)
  }

  /// Deletes every retired or quarantined task of one page atomically.
  ///
  /// A CAS loss means another node retired part of the page already, so the
  /// fallback deletes each surviving key individually and ignores rows that
  /// disappeared in the meantime. The ranges were destroyed before this call,
  /// which keeps both paths idempotent.
  async fn delete_task_li<B: KvStore>(
    backend: &B,
    key_li: Vec<Vec<u8>>,
    budget: TimeoutBudget,
  ) -> Result<()> {
    if key_li.is_empty() {
      return Ok(());
    }
    let mutation_li: Vec<CatalogMutation> = key_li
      .iter()
      .map(|key| CatalogMutation::delete(key).with_cond(WriteCond::IfPresent))
      .collect();
    match commit_ddl_mutations(backend, mutation_li, budget).await {
      Ok(_) => Ok(()),
      Err(Error::Kv(err)) if is_cas_conflict(&err) => {
        for key in key_li {
          match commit_ddl_mutations(
            backend,
            vec![CatalogMutation::delete(&key).with_cond(WriteCond::IfPresent)],
            budget,
          )
          .await
          {
            Ok(_) => {}
            Err(Error::Kv(err)) if is_cas_conflict(&err) => {}
            Err(err) => return Err(err),
          }
        }
        Ok(())
      }
      Err(err) => Err(err),
    }
  }

  /// Moves one permanently rejected task into the quarantine namespace.
  ///
  /// The move is atomic, so an observer sees either the original live row or
  /// the quarantined copy. A lost CAS means another node already retired or
  /// quarantined the row.
  async fn quarantine_task<B: KvStore>(
    backend: &B,
    key: &[u8],
    task: &GcTask,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let quarantine_key =
      gc_task_quarantine_key(task.keyspace_id, task.drop_ts, task.org_id, task.task_id);
    let done_key = gc_task_done_key(task.keyspace_id, task.org_id, task.task_id);
    let mutation_li = vec![
      CatalogMutation::delete(key).with_cond(WriteCond::IfPresent),
      CatalogMutation::delete(&done_key),
      CatalogMutation::put(&quarantine_key, &task.encode()?),
    ];
    match commit_ddl_mutations(backend, mutation_li, budget).await {
      Ok(_) => Ok(()),
      Err(Error::Kv(err)) if is_cas_conflict(&err) => Ok(()),
      Err(err) => Err(err),
    }
  }

  /// Deletes one retired task row together with its completion marker.
  async fn delete_final_task<B: KvStore>(
    backend: &B,
    key: &[u8],
    task: &GcTask,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let done_key = gc_task_done_key(task.keyspace_id, task.org_id, task.task_id);
    let mutation_li = vec![
      CatalogMutation::delete(key).with_cond(WriteCond::IfPresent),
      CatalogMutation::delete(&done_key),
    ];
    match commit_ddl_mutations(backend, mutation_li, budget).await {
      Ok(_) => Ok(()),
      Err(Error::Kv(err)) if is_cas_conflict(&err) => Ok(()),
      Err(err) => Err(err),
    }
  }
}

/// One task retirement bound to its keyspace, backend, safe point and deadline.
struct RetireTask<'a, B: KvStore> {
  keyspace: &'a KeyspaceCodec,
  backend: &'a B,
  safe_point: GcBound,
  task: &'a GcTask,
  budget: TimeoutBudget,
  abort: &'a AbortToken,
}

/// Whether a range destruction failure is permanent.
///
/// A safety guard rejection names a malformed or forbidden range, so retrying
/// the same task can never succeed and the dead letter must be moved to
/// quarantine.
fn permanent_destroy_rejection(err: &Error) -> bool {
  match err {
    Error::Kv(kv) => matches!(kv, KvErr::InvalidRange),
    Error::UnsafeRange(_) => true,
    Error::Cdc(cdc) => matches!(**cdc, anydb_cdc::Error::SafePointMismatch),
    Error::Base(base) => matches!(**base, anydb_base::Error::Scope(_)),
    _ => false,
  }
}

/// Resolves the keyspace and backend that own one task.
fn select_task_target<'a, B: KvStore>(
  target_li: &'a [GcTarget<'a, B>],
  keyspace: &'a KeyspaceCodec,
  backend: &'a B,
  scan_keyspace: u32,
  task: &GcTask,
) -> Option<(&'a KeyspaceCodec, &'a B)> {
  if task.keyspace_id == scan_keyspace {
    Some((keyspace, backend))
  } else {
    target_li
      .iter()
      .find(|target| target.matches(task))
      .map(|target| (&target.keyspace, target.backend))
  }
}
