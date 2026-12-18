//! Dual-track range GC: probe, MVCC tombstone or range destruction.
//!
//! A task is retired in `(drop_ts, task_id)` order. One SQL range that is empty
//! costs zero writes, a small one is deleted as ordinary MVCC tombstones, and a
//! larger range or a Valkey version interval goes through
//! `unsafe_destroy_range`. The probe is a single bounded scan, so a huge table is
//! never read to decide its track.

use core::slice;
use std::time::Instant;

use anydb_base::{TimeoutBudget, TimeoutKind, next_key, strinc};
use anydb_catalog::{commit_mutation_li, gc_task_key, gc_task_prefix, is_cas_conflict};
use anydb_kv::{
  GcBound, GcCoordinator, GcDestroyTask, GcPd, KvClient, KvError, MutationEntry, ReadMode, ScanReq,
};
use anydb_kv_proto::kvrpcpb::Assertion;
use anydb_tuple::{ID_LEN, PREFIX_LEN, TABLE_PREFIX};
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
/// Suffix of a quarantined task key below the `SYS_GC_TASK` table prefix.
///
/// A live task key is exactly `org_id` plus `task_id` wide, so the extra byte
/// keeps quarantined rows out of the active scan while leaving them visible to
/// `pending_li` and manual inspection or deletion.
const GC_QUARANTINE_TAG: u8 = b'q';
/// Width of one live `SYS_GC_TASK(org_id, task_id)` key.
const LIVE_TASK_KEY_LEN: usize = PREFIX_LEN + ID_LEN * 2;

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
  /// Tasks are processed in `(drop_ts, task_id)` order after the listing is
  /// repaired, so the first task above the safe point ends the round and an
  /// old, still protected task cannot hide a newer collectable one. A `DROP`
  /// that queues several ranges is one task, and each range picks its own track:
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
      lease_held,
      budget,
      abort,
    } = run;
    // Only the core that holds `SYS_GC_LEASE` may destroy ranges; a follower
    // reaching this path is a stale scheduler and must not touch data.
    if !lease_held {
      return Ok(0);
    }
    self.last_safe_point = self.last_safe_point.max(safe_point.gc_safe_point);
    let scan_keyspace = backend.keyspace().id().get();
    let (mut task_li, quarantine_li, poison_key_li) =
      self.drain_task_li(backend, budget).await?;
    // A malformed or invalid row can never become drainable, so retire the dead
    // letter immediately instead of rewriting it on every round.
    if !poison_key_li.is_empty() {
      for page in poison_key_li.chunks(GC_TASK_PAGE as usize) {
        Self::delete_task_li(backend, page.to_vec(), budget).await?;
      }
    }
    task_li.sort_unstable_by_key(|(_, task)| (task.drop_ts, task.task_id));
    let mut bound_cache: Vec<(u32, GcBound)> = Vec::new();
    let mut done = 0_usize;
    for (key, task) in task_li {
      if abort.is_aborted() {
        break;
      }
      let Some((task_backend, task_coordinator, task_keyspace)) =
        select_task_target(target_li, backend, coordinator, scan_keyspace, &task)
      else {
        // Another runtime owns this keyspace; this scan must not destroy it.
        continue;
      };
      let bound = task_bound(
        pd,
        safe_point,
        scan_keyspace,
        task_keyspace,
        &mut bound_cache,
      )
      .await?;
      // A task of another keyspace is only destroyable once that keyspace's own
      // safe point passed its drop timestamp.
      if !bound.allows_destroy(task.drop_ts) {
        continue;
      }
      let retire = RetireTask {
        coordinator: task_coordinator,
        backend: task_backend,
        safe_point: bound,
        task: &task,
        budget,
        abort,
      };
      match self.retire_task(&retire).await {
        Ok(()) => {
          done = done.saturating_add(task.range_li.len());
          Self::delete_task_li(backend, vec![key], budget).await?;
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
          Self::quarantine_task(backend, &key, &task, budget).await?;
        }
      }
    }
    for (key, task) in quarantine_li {
      if abort.is_aborted() {
        break;
      }
      let Some((task_backend, task_coordinator, task_keyspace)) =
        select_task_target(target_li, backend, coordinator, scan_keyspace, &task)
      else {
        continue;
      };
      let bound = task_bound(
        pd,
        safe_point,
        scan_keyspace,
        task_keyspace,
        &mut bound_cache,
      )
      .await?;
      if !bound.allows_destroy(task.drop_ts) {
        continue;
      }
      let retire = RetireTask {
        coordinator: task_coordinator,
        backend: task_backend,
        safe_point: bound,
        task: &task,
        budget,
        abort,
      };
      match self.retire_task(&retire).await {
        Ok(()) => {
          done = done.saturating_add(task.range_li.len());
          Self::delete_task_li(backend, vec![key], budget).await?;
          warn!(
            "retired quarantined GC task {} after retry",
            task.task_id
          );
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
        }
      }
    }
    Ok(done)
  }

  /// Lists and validates every task, repairing open rows from the scan time.
  async fn drain_task_li<B: KvClient>(
    &self,
    backend: &B,
    budget: TimeoutBudget,
  ) -> Result<(
    Vec<(Vec<u8>, GcTask)>,
    Vec<(Vec<u8>, GcTask)>,
    Vec<Vec<u8>>,
  )> {
    let begin = gc_task_prefix();
    let end = strinc(&begin).unwrap_or_else(|| vec![TABLE_PREFIX + 1]);
    let mut cursor = begin;
    let mut out = Vec::new();
    let mut quarantine = Vec::new();
    let mut poison_key_li = Vec::new();
    // One TSO pins the whole listing, so every page reads the same snapshot and
    // `repair_at` validates against the timestamp that produced the task list.
    let ts = backend.tso().await?;
    loop {
      let pair_li = backend
        .scan(ScanReq {
          begin: cursor.clone(),
          end: end.clone(),
          limit: GC_TASK_PAGE,
          ts,
          mode: ReadMode::Leader,
          busy_threshold_ms: 0,
          not_fill_cache: true,
          request_source: crate::INTERNAL_DDL_SOURCE,
          budget,
          now: Instant::now(),
        })
        .await?;
      let Some(last) = pair_li.last().map(|(key, _)| key.clone()) else {
        break;
      };
      let full_page = pair_li.len() == GC_TASK_PAGE as usize;
      for (key, raw) in pair_li {
        if is_quarantine_key(&key) {
          match GcTask::decode(&raw) {
            Ok(task) if task.is_finalised() => {
              if let Err(err) = validate_task(&task) {
                warn!(
                  "leaving invalid quarantined SYS_GC_TASK row for manual repair: {err}"
                );
              } else {
                quarantine.push((key, task));
              }
            }
            Ok(_) => warn!("leaving unfinalised quarantined SYS_GC_TASK row untouched"),
            Err(err) => {
              warn!("leaving malformed quarantined SYS_GC_TASK row for manual repair: {err}");
            }
          }
          continue;
        }
        let mut task = match GcTask::decode(&raw) {
          Ok(task) => task,
          Err(err) => {
            warn!("quarantining malformed SYS_GC_TASK row: {err}");
            poison_key_li.push(key);
            continue;
          }
        };
        if let Err(err) = validate_task(&task) {
          warn!("quarantining invalid SYS_GC_TASK row: {err}");
          poison_key_li.push(key);
          continue;
        }
        if !task.is_finalised() {
          task.drop_ts = ts.max(task.drop_start_ts);
          match Self::repair_at(backend, &task, ts, budget).await {
            Ok(()) => {}
            // Another node won the repair, so this stale view must not
            // rewrite or destroy the row again.
            Err(Error::Kv(err)) if is_cas_conflict(&err) => continue,
            Err(err) => return Err(err),
          }
        }
        out.push((key, task));
      }
      if !full_page {
        break;
      }
      cursor = next_key(&last);
      if cursor >= end {
        break;
      }
    }
    Ok((out, quarantine, poison_key_li))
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
      let mutation_li: Vec<MutationEntry> = batch
        .iter()
        .map(|key| MutationEntry::delete(key))
        .collect();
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
    let quarantine_key = quarantine_key(task);
    let mutation_li = vec![
      MutationEntry::delete(key).with_assertion(Assertion::Exist),
      MutationEntry::put(&quarantine_key, &task.encode()?),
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

/// Key of a quarantined task row.
fn quarantine_key(task: &GcTask) -> Vec<u8> {
  let mut out = gc_task_key(task.org_id, task.task_id);
  out.push(GC_QUARANTINE_TAG);
  out
}

/// Whether `key` names a quarantined task row rather than a live task.
fn is_quarantine_key(key: &[u8]) -> bool {
  key.len() == LIVE_TASK_KEY_LEN + 1 && key.last() == Some(&GC_QUARANTINE_TAG)
}

/// Resolves the backend, coordinator and keyspace that own one task.
fn select_task_target<'a, B: KvClient>(
  target_li: &'a [GcTarget<'a, B>],
  backend: &'a B,
  coordinator: &'a GcCoordinator,
  scan_keyspace: u32,
  task: &GcTask,
) -> Option<(&'a B, &'a GcCoordinator, u32)> {
  if task.keyspace_id == 0 || task.keyspace_id == scan_keyspace {
    Some((backend, coordinator, scan_keyspace))
  } else {
    target_li.iter().find(|target| target.matches(task)).map(|target| {
      (
        target.backend,
        &target.coordinator,
        target.backend.keyspace().id().get(),
      )
    })
  }
}

/// Reads and caches the GC bound of a task keyspace.
async fn task_bound<P: GcPd>(
  pd: &P,
  safe_point: GcBound,
  scan_keyspace: u32,
  task_keyspace: u32,
  bound_cache: &mut Vec<(u32, GcBound)>,
) -> Result<GcBound> {
  if task_keyspace == scan_keyspace {
    return Ok(safe_point);
  }
  if let Some((_, cached)) = bound_cache
    .iter()
    .find(|(id, _)| *id == task_keyspace)
    .copied()
  {
    return Ok(cached);
  }
  let observed = GcBound::from_state(&pd.get_gc_state(task_keyspace).await.map_err(Error::from)?);
  bound_cache.push((task_keyspace, observed));
  Ok(observed)
}
