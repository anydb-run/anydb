//! Dual-track range GC: probe, MVCC tombstone or range destruction.
//!
//! A task is retired in `(keyspace, drop_ts, org, task_id)` key order. One SQL
//! range that is empty
//! costs zero writes, a small one is deleted as ordinary MVCC tombstones, and a
//! larger range or a Valkey version interval goes through
//! `unsafe_destroy_range`. The probe is a single bounded scan, so a huge table is
//! never read to decide its track.

use core::slice;
use std::time::Instant;

use anydb_base::{TimeoutBudget, TimeoutKind, next_key, strinc};
use anydb_catalog::{
  commit_mutation_li, gc_task_done_key, gc_task_final_keyspace_prefix, gc_task_key,
  gc_task_open_keyspace_prefix, gc_task_quarantine_key, gc_task_quarantine_keyspace_prefix,
  is_cas_conflict,
};
use anydb_kv::{
  GcBound, GcCoordinator, GcDestroyTask, GcPd, KvClient, KvError, MutationEntry, ReadMode, ScanReq,
};
use anydb_kv_proto::kvrpcpb::Assertion;
use anydb_tuple::TABLE_PREFIX;
use hio_sync::AbortToken;
use log::warn;

use super::{
  GC_TASK_PAGE, GcDrain, GcPrefix, GcQueue, GcRoute, GcTarget, GcTask, NoGcPd, validate_task,
};
use crate::error::{Error, Result};

/// Largest SQL range retired as ordinary MVCC tombstones instead of a range
/// destruction. Above this bound a range is assumed to span many Regions.
const GC_SMALL_RANGE_KEYS: usize = 1_024;
/// Largest key bytes of a SQL range retired as ordinary MVCC tombstones.
///
/// Long keys are bounded independently of the row count so the key-only probe
/// and its tombstone batch never grow unbounded.
const GC_SMALL_RANGE_BYTE_MAX: usize = 1 << 20;
/// Deletions committed by one small-range MVCC batch.
const GC_DELETE_BATCH: usize = 256;
/// Exclusive upper bound of one tagged GC task prefix.
fn prefix_end(prefix: &[u8]) -> Vec<u8> {
  strinc(prefix).unwrap_or_else(|| vec![TABLE_PREFIX + 1])
}

/// Exclusive end of the finalised tasks of one keyspace the bound can retire.
fn final_scan_end(keyspace_id: u32, bound: GcBound) -> Vec<u8> {
  let prefix = gc_task_final_keyspace_prefix(keyspace_id);
  if bound.min() == u64::MAX {
    prefix_end(&prefix)
  } else {
    gc_task_key(keyspace_id, bound.min() + 1, 0, 0)
  }
}

/// Exclusive end of the quarantined tasks of one keyspace the bound can retry.
fn quarantine_scan_end(keyspace_id: u32, bound: GcBound) -> Vec<u8> {
  let prefix = gc_task_quarantine_keyspace_prefix(keyspace_id);
  if bound.min() == u64::MAX {
    prefix_end(&prefix)
  } else {
    gc_task_quarantine_key(keyspace_id, bound.min() + 1, 0, 0)
  }
}

/// Shared state of one routed drain pass over a keyspace segment.
struct DrainCtx<'a, B: KvClient> {
  backend: &'a B,
  coordinator: &'a GcCoordinator,
  target_li: &'a [GcTarget<'a, B>],
  scan_keyspace: u32,
  ts: u64,
  budget: TimeoutBudget,
  abort: &'a AbortToken,
}

impl GcQueue {
  /// Retires every task of the scanning keyspace the safe point passed.
  ///
  /// This is the single-keyspace entry point. A task stamped with another
  /// keyspace is left for the routed runtime that owns it instead of being
  /// destroyed through this backend.
  pub async fn drain<B: KvClient>(
    &mut self,
    coordinator: &GcCoordinator,
    backend: &B,
    safe_point: GcBound,
    run: GcDrain<'_>,
  ) -> Result<usize> {
    self
      .drain_routed(
        GcRoute {
          target_li: &[],
          pd: &NoGcPd,
        },
        coordinator,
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
  /// picks its own track:
  /// a probed empty range costs zero writes, a range with at most
  /// [`GC_SMALL_RANGE_KEYS`] rows is deleted as ordinary MVCC tombstones, and a
  /// larger range or a Valkey version interval goes through
  /// `unsafe_destroy_range`.
  ///
  /// `target_li` names every keyspace this runtime owns. A stamped task is
  /// destroyed through its own backend and coordinator, and it is gated by the
  /// GC state of that same keyspace: borrowing the scanning keyspace's safe
  /// point would destroy data another keyspace still protects with a PD 9
  /// `GcBarrier`. An unstamped task (`keyspace_id == 0`), or a call with no
  /// targets, keeps the scanning backend for single-keyspace deployments. A
  /// stamped task whose keyspace is not owned by this runtime is left untouched
  /// for the runtime that does own it.
  pub async fn drain_routed<P: GcPd, B: KvClient>(
    &mut self,
    route: GcRoute<'_, B, P>,
    coordinator: &GcCoordinator,
    backend: &B,
    safe_point: GcBound,
    run: GcDrain<'_>,
  ) -> Result<usize> {
    let GcRoute { target_li, pd } = route;
    let GcDrain {
      stamp,
      budget,
      abort,
    } = run;
    // Only the core that holds `SYS_GC_LEASE` may destroy ranges; a follower
    // reaching this path is a stale scheduler and must not touch data.
    Self::verify_stamp(
      backend,
      backend.keyspace().id().get(),
      stamp,
      budget,
    )
    .await?;
    self.last_safe_point = self.last_safe_point.max(safe_point.gc_safe_point);
    let scan_keyspace = backend.keyspace().id().get();
    let ts = backend.tso().await?;
    let mut segment_li = Vec::with_capacity(1 + target_li.len());
    segment_li.push((scan_keyspace, safe_point));
    for target in target_li {
      let keyspace_id = target.backend.keyspace().id().get();
      if segment_li.iter().any(|(id, _)| *id == keyspace_id) {
        continue;
      }
      let bound = keyspace_bound(pd, keyspace_id).await?;
      segment_li.push((keyspace_id, bound));
    }
    segment_li.sort_unstable_by_key(|(keyspace_id, _)| *keyspace_id);
    let ctx = DrainCtx {
      backend,
      coordinator,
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
      done = done.saturating_add(self.drain_final_ks(&ctx, keyspace_id, bound).await?);
      if abort.is_aborted() {
        break;
      }
      done = done.saturating_add(self.drain_quarantine_ks(&ctx, keyspace_id, bound).await?);
    }
    Ok(done)
  }

  /// Advances one bounded page of open tasks of one keyspace.
  async fn repair_open_page<B: KvClient>(
    ctx: &DrainCtx<'_, B>,
    keyspace_id: u32,
  ) -> Result<Vec<(Vec<u8>, GcTask)>> {
    let begin = gc_task_open_keyspace_prefix(keyspace_id);
    let end = prefix_end(&begin);
    let pair_li = ctx
      .backend
      .scan(ScanReq {
        begin,
        end,
        limit: GC_TASK_PAGE,
        ts: ctx.ts,
        mode: ReadMode::Leader,
        busy_threshold_ms: 0,
        not_fill_cache: true,
        request_source: crate::INTERNAL_DDL_SOURCE,
        budget: ctx.budget,
        now: Instant::now(),
      })
      .await?;
    let mut out = Vec::new();
    let mut poison_key_li = Vec::new();
    for (key, raw) in pair_li {
      if ctx.abort.is_aborted() {
        break;
      }
      let task = match GcTask::decode(&raw) {
        Ok(task) => task,
        Err(err) => {
          warn!("quarantining malformed SYS_GC_TASK row: {err}");
          poison_key_li.push(key);
          continue;
        }
      };
      if task.is_finalised() || task.keyspace_id != keyspace_id || validate_task(&task).is_err() {
        warn!("quarantining invalid open SYS_GC_TASK row");
        poison_key_li.push(key);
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

  /// Streams the finalised queue of one keyspace up to its safe point.
  async fn drain_final_ks<B: KvClient>(
    &self,
    ctx: &DrainCtx<'_, B>,
    keyspace_id: u32,
    bound: GcBound,
  ) -> Result<usize> {
    let begin = gc_task_final_keyspace_prefix(keyspace_id);
    let end = final_scan_end(keyspace_id, bound);
    let mut cursor = begin;
    let mut done = 0_usize;
    loop {
      if ctx.abort.is_aborted() {
        break;
      }
      let pair_li = ctx
        .backend
        .scan(ScanReq {
          begin: cursor.clone(),
          end: end.clone(),
          limit: GC_TASK_PAGE,
          ts: ctx.ts,
          mode: ReadMode::Leader,
          busy_threshold_ms: 0,
          not_fill_cache: true,
          request_source: crate::INTERNAL_DDL_SOURCE,
          budget: ctx.budget,
          now: Instant::now(),
        })
        .await?;
      let Some(last) = pair_li.last().map(|(key, _)| key.clone()) else {
        break;
      };
      let full_page = pair_li.len() == GC_TASK_PAGE as usize;
      let mut poison_key_li = Vec::new();
      for (key, raw) in pair_li {
        if ctx.abort.is_aborted() {
          break;
        }
        let task = match GcTask::decode(&raw) {
          Ok(task) => task,
          Err(err) => {
            warn!("quarantining malformed SYS_GC_TASK row: {err}");
            poison_key_li.push(key);
            continue;
          }
        };
        if task.keyspace_id != keyspace_id {
          warn!("quarantining SYS_GC_TASK row stored under a foreign keyspace");
          poison_key_li.push(key);
          continue;
        }
        if let Err(err) = validate_task(&task) {
          warn!("quarantining invalid SYS_GC_TASK row: {err}");
          poison_key_li.push(key);
          continue;
        }
        done = done.saturating_add(self.handle_final_task(ctx, &task, bound, &key).await?);
      }
      if !poison_key_li.is_empty() && !ctx.abort.is_aborted() {
        Self::delete_task_li(ctx.backend, poison_key_li, ctx.budget).await?;
      }
      if ctx.abort.is_aborted() || !full_page {
        break;
      }
      cursor = next_key(&last);
      if cursor >= end {
        break;
      }
    }
    Ok(done)
  }

  /// Retries the quarantined queue of one keyspace up to its safe point.
  async fn drain_quarantine_ks<B: KvClient>(
    &self,
    ctx: &DrainCtx<'_, B>,
    keyspace_id: u32,
    bound: GcBound,
  ) -> Result<usize> {
    let begin = gc_task_quarantine_keyspace_prefix(keyspace_id);
    let end = quarantine_scan_end(keyspace_id, bound);
    let mut cursor = begin;
    let mut done = 0_usize;
    loop {
      if ctx.abort.is_aborted() {
        break;
      }
      let pair_li = ctx
        .backend
        .scan(ScanReq {
          begin: cursor.clone(),
          end: end.clone(),
          limit: GC_TASK_PAGE,
          ts: ctx.ts,
          mode: ReadMode::Leader,
          busy_threshold_ms: 0,
          not_fill_cache: true,
          request_source: crate::INTERNAL_DDL_SOURCE,
          budget: ctx.budget,
          now: Instant::now(),
        })
        .await?;
      let Some(last) = pair_li.last().map(|(key, _)| key.clone()) else {
        break;
      };
      let full_page = pair_li.len() == GC_TASK_PAGE as usize;
      for (key, raw) in pair_li {
        if ctx.abort.is_aborted() {
          break;
        }
        let task = match GcTask::decode(&raw) {
          Ok(task) if task.is_finalised() => task,
          Ok(_) => {
            warn!("leaving unfinalised quarantined SYS_GC_TASK row untouched");
            continue;
          }
          Err(err) => {
            warn!("leaving malformed quarantined SYS_GC_TASK row for manual repair: {err}");
            continue;
          }
        };
        if task.keyspace_id != keyspace_id {
          warn!("leaving quarantined SYS_GC_TASK row stored under a foreign keyspace");
          continue;
        }
        if let Err(err) = validate_task(&task) {
          warn!("leaving invalid quarantined SYS_GC_TASK row for manual repair: {err}");
          continue;
        }
        done = done.saturating_add(self.handle_quarantine_task(ctx, &task, bound, &key).await?);
      }
      if ctx.abort.is_aborted() || !full_page {
        break;
      }
      cursor = next_key(&last);
      if cursor >= end {
        break;
      }
    }
    Ok(done)
  }

  /// Retires one finalised or repaired task and closes its key and marker.
  async fn handle_final_task<B: KvClient>(
    &self,
    ctx: &DrainCtx<'_, B>,
    task: &GcTask,
    bound: GcBound,
    key: &[u8],
  ) -> Result<usize> {
    if ctx.abort.is_aborted() || !bound.allows_destroy(task.drop_ts) {
      return Ok(0);
    }
    let Some((task_backend, task_coordinator)) = select_task_target(
      ctx.target_li,
      ctx.backend,
      ctx.coordinator,
      ctx.scan_keyspace,
      task,
    ) else {
      return Ok(0);
    };
    let retire = RetireTask {
      coordinator: task_coordinator,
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
        let Error::Kv(kv) = &err else {
          return Err(err);
        };
        if !permanent_destroy_rejection(kv) {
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
  async fn handle_quarantine_task<B: KvClient>(
    &self,
    ctx: &DrainCtx<'_, B>,
    task: &GcTask,
    bound: GcBound,
    key: &[u8],
  ) -> Result<usize> {
    if ctx.abort.is_aborted() || !bound.allows_destroy(task.drop_ts) {
      return Ok(0);
    }
    let Some((task_backend, task_coordinator)) = select_task_target(
      ctx.target_li,
      ctx.backend,
      ctx.coordinator,
      ctx.scan_keyspace,
      task,
    ) else {
      return Ok(0);
    };
    let retire = RetireTask {
      coordinator: task_coordinator,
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
        let Error::Kv(kv) = &err else {
          return Err(err);
        };
        if permanent_destroy_rejection(kv) {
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
  async fn retire_task<B: KvClient>(&self, retire: &RetireTask<'_, B>) -> Result<()> {
    for (start, end) in &retire.task.range_li {
      if self.retire_range(retire, start, end).await? {
        continue;
      }
      let range = (start.clone(), end.clone());
      retire
        .coordinator
        .drain_destroy(
          retire.backend,
          GcDestroyTask {
            safe_point: retire.safe_point,
            drop_ts: retire.task.drop_ts,
            range_li: slice::from_ref(&range),
          },
          retire.budget,
          Some(retire.abort),
        )
        .await
        .map_err(Error::from)?;
    }
    Ok(())
  }

  /// Deletes one small SQL range through ordinary MVCC tombstones.
  ///
  /// Returns `true` when the range needs no range destruction, which is the
  /// case for an empty range and for one whose rows were all tombstoned.
  async fn retire_range<B: KvClient>(
    &self,
    retire: &RetireTask<'_, B>,
    start: &[u8],
    end: &[u8],
  ) -> Result<bool> {
    if !matches!(retire.task.prefix, GcPrefix::Sql(_)) {
      return Ok(false);
    }
    let ts = retire.backend.tso().await?;
    let page = retire
      .backend
      .scan_key_byte(
        ScanReq {
          begin: start.to_vec(),
          end: end.to_vec(),
          limit: u32::try_from(GC_SMALL_RANGE_KEYS).unwrap_or(u32::MAX) + 1,
          ts,
          mode: ReadMode::Leader,
          busy_threshold_ms: 0,
          not_fill_cache: true,
          request_source: crate::INTERNAL_DDL_SOURCE,
          budget: retire.budget,
          now: Instant::now(),
        },
        GC_SMALL_RANGE_BYTE_MAX,
      )
      .await?;
    if page.key_li.is_empty() {
      return Ok(true);
    }
    if page.has_more || page.key_li.len() > GC_SMALL_RANGE_KEYS {
      return Ok(false);
    }
    for batch in page.key_li.chunks(GC_DELETE_BATCH) {
      if retire.abort.is_aborted() {
        return Err(Error::from(KvError::Timeout(TimeoutKind::Statement)));
      }
      let mutation_li: Vec<MutationEntry> =
        batch.iter().map(|key| MutationEntry::delete(key)).collect();
      commit_mutation_li(
        retire.backend,
        mutation_li,
        &batch[0],
        retire.budget,
        "internal_ddl",
      )
      .await?;
    }
    Ok(true)
  }

  /// Deletes every retired or quarantined task of one page atomically.
  ///
  /// A CAS loss means another node retired part of the page already, so the
  /// fallback deletes each surviving key individually and ignores rows that
  /// disappeared in the meantime. The ranges were destroyed before this call,
  /// which keeps both paths idempotent.
  async fn delete_task_li<B: KvClient>(
    backend: &B,
    key_li: Vec<Vec<u8>>,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let Some(primary) = key_li.first() else {
      return Ok(());
    };
    let mutation_li: Vec<MutationEntry> = key_li
      .iter()
      .map(|key| MutationEntry::delete(key).with_assertion(Assertion::Exist))
      .collect();
    match commit_mutation_li(backend, mutation_li, primary, budget, "internal_ddl").await {
      Ok(_) => Ok(()),
      Err(err) if is_cas_conflict(&err) => {
        for key in key_li {
          match commit_mutation_li(
            backend,
            vec![MutationEntry::delete(&key).with_assertion(Assertion::Exist)],
            &key,
            budget,
            "internal_ddl",
          )
          .await
          {
            Ok(_) => {}
            Err(err) if is_cas_conflict(&err) => {}
            Err(err) => return Err(Error::from(err)),
          }
        }
        Ok(())
      }
      Err(err) => Err(Error::from(err)),
    }
  }

  /// Moves one permanently rejected task into the quarantine namespace.
  ///
  /// The move is atomic, so an observer sees either the original live row or
  /// the quarantined copy. A lost CAS means another node already retired or
  /// quarantined the row.
  async fn quarantine_task<B: KvClient>(
    backend: &B,
    key: &[u8],
    task: &GcTask,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let quarantine_key =
      gc_task_quarantine_key(task.keyspace_id, task.drop_ts, task.org_id, task.task_id);
    let done_key = gc_task_done_key(task.keyspace_id, task.org_id, task.task_id);
    let mutation_li = vec![
      MutationEntry::delete(key).with_assertion(Assertion::Exist),
      MutationEntry::delete(&done_key),
      MutationEntry::put(&quarantine_key, &task.encode()?),
    ];
    match commit_mutation_li(backend, mutation_li, key, budget, "internal_ddl").await {
      Ok(_) => Ok(()),
      Err(err) if is_cas_conflict(&err) => Ok(()),
      Err(err) => Err(Error::from(err)),
    }
  }

  /// Deletes one retired task row together with its completion marker.
  async fn delete_final_task<B: KvClient>(
    backend: &B,
    key: &[u8],
    task: &GcTask,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let done_key = gc_task_done_key(task.keyspace_id, task.org_id, task.task_id);
    let mutation_li = vec![
      MutationEntry::delete(key).with_assertion(Assertion::Exist),
      MutationEntry::delete(&done_key),
    ];
    match commit_mutation_li(backend, mutation_li, key, budget, "internal_ddl").await {
      Ok(_) => Ok(()),
      Err(err) if is_cas_conflict(&err) => Ok(()),
      Err(err) => Err(Error::from(err)),
    }
  }
}

/// One task retirement bound to its coordinator, safe point and deadline.
struct RetireTask<'a, B: KvClient> {
  coordinator: &'a GcCoordinator,
  backend: &'a B,
  safe_point: GcBound,
  task: &'a GcTask,
  budget: TimeoutBudget,
  abort: &'a AbortToken,
}

/// Whether a range destruction failure is permanent.
///
/// A safety guard rejection names a malformed or forbidden range, so retrying
/// the same task can never succeed and the dead letter must be retired.
fn permanent_destroy_rejection(err: &KvError) -> bool {
  matches!(
    err,
    KvError::UnsafeDestroyRejected(_) | KvError::InvalidKeyspace(_)
  )
}

/// Resolves the backend, coordinator and keyspace that own one task.
fn select_task_target<'a, B: KvClient>(
  target_li: &'a [GcTarget<'a, B>],
  backend: &'a B,
  coordinator: &'a GcCoordinator,
  scan_keyspace: u32,
  task: &GcTask,
) -> Option<(&'a B, &'a GcCoordinator)> {
  if task.keyspace_id == 0 || task.keyspace_id == scan_keyspace {
    Some((backend, coordinator))
  } else {
    target_li
      .iter()
      .find(|target| target.matches(task))
      .map(|target| (target.backend, &target.coordinator))
  }
}

/// Reads the GC bound of one target keyspace.
async fn keyspace_bound<P: GcPd>(pd: &P, keyspace_id: u32) -> Result<GcBound> {
  let observed = GcBound::from_state(&pd.get_gc_state(keyspace_id).await.map_err(Error::from)?);
  Ok(observed)
}
