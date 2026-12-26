//! Range GC gated behind keyspace transaction safe points.
//!
//! A `TRUNCATE` or `DROP` only records the ranges that became unreachable and
//! returns; no SST is touched. [`GcQueue`] is stateless: it pages directly
//! through the durable `SYS_GC_TASK` rows, so any node that wins the
//! `SYS_GC_LEASE` can retire a task committed by any other node. A task is
//! written with `drop_ts = 0` and its `drop_start_ts` in the same atomic DDL
//! transaction, then finalised with the real commit timestamp; a crashed
//! writer is repaired from the visibility timestamp of the durable row.

use std::time::Instant;

use anydb_base::{
  OrgId, TSO_LOGICAL_BIT, TimeoutBudget, ValkeyDestroyScope, hlc_to_tso_u64,
  is_valid_phys_extent_range, parse_valkey_destroy_scope, valkey_gen_range_stack,
  valkey_version_bounds_stack,
};
use anydb_catalog::{
  CatalogMutation, FIRST_USER_PHYS_TABLE_ID, gc_task_done_key, gc_task_final_prefix, gc_task_key,
  gc_task_open_key, gc_task_open_prefix, gc_task_quarantine_prefix, is_cas_conflict,
  table_boundary,
};
use anydb_spi_kv::{KeyRange, KvStore, KvTxn, WriteCond};
use anydb_spi_type::{KeyspaceCodec, KeyspaceSlot};
use anydb_tuple::{ID_LEN, TABLE_PREFIX, sql_range_end, table_end};
use hio_sync::AbortToken;
use ordkey::{next_key, prefix_end};

use crate::error::{Error, Result, commit_ddl_mutations, commit_ddl_txn_mutations};

mod advance;
mod drain;
mod kv_plane;
mod lock;
mod task;
mod usage;
pub use kv_plane::{KvSafePointPlane, kv_delete_barrier, kv_gc_bound, kv_set_barrier};
pub use lock::{GcBound, GcLeaseStamp, SafePointPlane, SafePointSet};
pub use task::{GcPrefix, GcTask, GcTaskCtx, ValkeyGcTarget};

/// Returns the exclusive upper bound for a system prefix scan, clamped above
/// the table prefix domain when `prefix_end` overflows.
#[inline]
pub(super) fn gc_prefix_upper(begin: &[u8]) -> Vec<u8> {
  match prefix_end(begin) {
    Some(end) => end,
    None => vec![TABLE_PREFIX + 1],
  }
}

/// One half-open logical range.
pub type GcRange = (Vec<u8>, Vec<u8>);

/// One keyspace a drain pass may route a task to.
///
/// A runtime owns one target per enabled slot, so a task's persisted keyspace
/// selects its backend instead of the loop variable that happened to scan the
/// row.
pub struct GcTarget<'a, B: KvStore> {
  /// Slot of the target keyspace.
  pub slot: KeyspaceSlot,
  /// Keyspace codec bound to that slot.
  pub keyspace: KeyspaceCodec,
  /// Backend bound to that slot.
  pub backend: &'a B,
}

impl<'a, B: KvStore> GcTarget<'a, B> {
  /// Builds the target of one slot from its keyspace codec and backend.
  pub fn new(slot: KeyspaceSlot, keyspace: KeyspaceCodec, backend: &'a B) -> Self {
    Self {
      slot,
      keyspace,
      backend,
    }
  }

  /// Whether a task stamped with a routing identity belongs to this target.
  fn matches(&self, task: &GcTask) -> bool {
    self.keyspace.id().get() == task.keyspace_id && self.slot == task.slot
  }
}

/// Single-keyspace drain handle that rejects cross-keyspace safe-point lookups.
pub(crate) struct NoSafePoint;

impl SafePointPlane for NoSafePoint {
  fn gc_bound(&self, _keyspace_id: u32) -> Result<GcBound> {
    Err(anydb_cdc::Error::SafePointMismatch.into())
  }

  fn advance_txn_safe_point(&self, _keyspace_id: u32, _target: u64, _now: Instant) -> Result<u64> {
    Err(anydb_cdc::Error::SafePointMismatch.into())
  }

  fn advance_gc_safe_point(&self, _keyspace_id: u32, _target: u64, _now: Instant) -> Result<u64> {
    Err(anydb_cdc::Error::SafePointMismatch.into())
  }

  fn set_barrier(
    &self,
    _keyspace_id: u32,
    _barrier_id: &str,
    _barrier_ts: u64,
    _ttl_s: i64,
    _now: Instant,
  ) -> Result<u64> {
    Err(anydb_cdc::Error::SafePointMismatch.into())
  }

  fn delete_barrier(
    &self,
    _keyspace_id: u32,
    _barrier_id: &str,
    _now: Instant,
  ) -> Result<Option<u64>> {
    Err(anydb_cdc::Error::SafePointMismatch.into())
  }
}

/// Targets and safe-point plane of one routed drain pass.
///
/// Keeping the owned keyspace list beside the safe-point plane that answers its
/// safe points makes every drain pass explicit about both halves of the routing
/// identity.
pub struct GcRoute<'a, B: KvStore, P: SafePointPlane> {
  /// Keyspaces this runtime owns.
  pub target_li: &'a [GcTarget<'a, B>],
  /// GC control plane that owns every keyspace safe point.
  pub safe_point: &'a P,
}

/// Range `[b't' || encode_i64(table_id), table_end(table_id))` of one table.
///
/// The range covers records and every secondary index because both live below
/// the same table prefix. The upper bound is the next full table id instead of
/// a truncated prefix successor, so it always names a complete table id even
/// when the last encoded byte is `0xFF`; the last possible table ends at `b'u'`.
pub fn table_range(phys_table_id: i64) -> GcRange {
  (table_boundary(phys_table_id), table_end(phys_table_id))
}

/// Logical range covering one contiguous physical table extent `[start, end)`.
pub fn extent_range(start_phys_id: i64, end_phys_id: i64) -> GcRange {
  (table_boundary(start_phys_id), table_boundary(end_phys_id))
}

/// Range of one physical table.
///
/// `table_range` already covers rows, secondary indexes and SSI epochs because
/// they share the `b't' || table_id` prefix, so appending per-index ranges here
/// would multiply the cluster-wide broadcast.
pub fn physical_range_li(phys_table_id: i64) -> Vec<GcRange> {
  vec![table_range(phys_table_id)]
}

/// Validates a logical range before it can reach `delete_range`.
pub fn validate_range(start: &[u8], end: &[u8], min_phys_table_id: i64) -> Result<()> {
  if start.is_empty() || end.is_empty() || start >= end {
    return Err(Error::UnsafeRange("range must be a non-empty interval"));
  }
  if end > [TABLE_PREFIX + 1].as_slice() {
    return Err(Error::UnsafeRange("range end escapes the table namespace"));
  }
  let raw = start
    .strip_prefix(&[TABLE_PREFIX])
    .ok_or(Error::UnsafeRange("range does not start at a table"))?;
  let table_buf: [u8; ID_LEN] = raw
    .get(..ID_LEN)
    .and_then(|slice| slice.try_into().ok())
    .ok_or(Error::UnsafeRange("malformed table key"))?;
  let table = u64::from_be_bytes(table_buf) as i64;
  if table < min_phys_table_id {
    return Err(Error::UnsafeRange("range touches a reserved table"));
  }
  let expected = sql_range_end(start).ok_or(Error::UnsafeRange("malformed table range"))?;
  if end != expected.as_slice() {
    let extent_ok = raw.len() == ID_LEN
      && end
        .strip_prefix(&[TABLE_PREFIX])
        .filter(|tail| tail.len() == ID_LEN)
        .and_then(|tail| <[u8; ID_LEN]>::try_from(tail).ok())
        .map(|buf| u64::from_be_bytes(buf) as i64)
        .is_some_and(|end_id| is_valid_phys_extent_range(table, end_id, min_phys_table_id));
    if !extent_ok {
      return Err(Error::UnsafeRange(
        "range end does not match the table interval",
      ));
    }
  }
  Ok(())
}

/// Fixed number of tasks read per `SYS_GC_TASK` page.
pub(super) const GC_TASK_PAGE: u32 = 256;
/// Payload of one GC task completion marker row.
const GC_TASK_DONE_VALUE: u8 = 1;

/// Validates every Valkey GC range against the expected stack-encoded bounds and
/// `anydb_base::parse_valkey_destroy_scope` without heap allocation.
fn validate_valkey_task_ranges(
  range_li: &[GcRange],
  prefix_start: &[u8],
  prefix_end: &[u8],
  want_scope: ValkeyDestroyScope,
) -> Result<()> {
  if prefix_start >= prefix_end {
    return Err(Error::UnsafeRange("empty GC safe prefix"));
  }
  for (start, end) in range_li {
    if start.is_empty() || end.is_empty() || start >= end {
      return Err(Error::UnsafeRange("range must be a non-empty interval"));
    }
    if start.as_slice() < prefix_start || end.as_slice() > prefix_end {
      return Err(Error::UnsafeRange(
        "range escapes the safe prefix that owns the task",
      ));
    }
    if start.as_slice() != prefix_start || end.as_slice() != prefix_end {
      return Err(Error::UnsafeRange(
        "valkey task must destroy its exact version interval",
      ));
    }
    let scope = parse_valkey_destroy_scope(start, end)
      .map_err(|_| Error::UnsafeRange("valkey task violates destroy scope"))?;
    if scope != want_scope {
      return Err(Error::UnsafeRange("valkey task scope mismatch"));
    }
  }
  Ok(())
}

/// Rejects a task whose ranges escape its verified safe prefix.
///
/// A SQL task may destroy sub-ranges of its own physical table. A Valkey task
/// must cover exactly one container version or org generation interval.
fn validate_task(task: &GcTask) -> Result<()> {
  if task.keyspace_id == 0 {
    return Err(Error::InvalidJob("GC task has no keyspace identity"));
  }
  match task.prefix {
    GcPrefix::Valkey {
      org_gen,
      space,
      db_id,
      version,
    } => {
      if task.org_id == 0 {
        return Err(Error::UnsafeRange("valkey GC task uses the reserved org"));
      }
      let org_id = OrgId::new(task.org_id);
      let (prefix_start, prefix_end) =
        valkey_version_bounds_stack(org_id, org_gen, space, db_id, version);
      return validate_valkey_task_ranges(
        &task.range_li,
        &prefix_start,
        &prefix_end,
        ValkeyDestroyScope::Version {
          org_id,
          org_gen,
          space,
          db_id,
          version,
        },
      );
    }
    GcPrefix::ValkeyGen { org_gen } => {
      if task.org_id == 0 {
        return Err(Error::UnsafeRange("valkey GC task uses the reserved org"));
      }
      let org_id = OrgId::new(task.org_id);
      let (prefix_start, prefix_end) = valkey_gen_range_stack(org_id, org_gen);
      return validate_valkey_task_ranges(
        &task.range_li,
        &prefix_start,
        &prefix_end,
        ValkeyDestroyScope::OrgGen { org_id, org_gen },
      );
    }
    GcPrefix::SqlExtent {
      start_phys_id,
      end_phys_id,
    } => {
      if !is_valid_phys_extent_range(start_phys_id, end_phys_id, FIRST_USER_PHYS_TABLE_ID) {
        return Err(Error::UnsafeRange("invalid physical extent GC range"));
      }
    }
    GcPrefix::Sql(_) | GcPrefix::SqlUsage { .. } => {}
  }
  let (prefix_start, prefix_end) = task.prefix.bounds(task.org_id);
  if prefix_start >= prefix_end {
    return Err(Error::UnsafeRange("empty GC safe prefix"));
  }
  for (start, end) in &task.range_li {
    if start.is_empty() || end.is_empty() || start >= end {
      return Err(Error::UnsafeRange("range must be a non-empty interval"));
    }
    let start_ok = match task.prefix {
      GcPrefix::Sql(_) | GcPrefix::SqlUsage { .. } => start >= &prefix_start && end <= &prefix_end,
      GcPrefix::SqlExtent { .. } => start == &prefix_start && end == &prefix_end,
      GcPrefix::Valkey { .. } | GcPrefix::ValkeyGen { .. } => false,
    };
    if !start_ok || end > &prefix_end {
      return Err(Error::UnsafeRange(
        "range escapes the safe prefix that owns the task",
      ));
    }
    if matches!(task.prefix, GcPrefix::Sql(_) | GcPrefix::SqlExtent { .. }) {
      validate_range(start, end, FIRST_USER_PHYS_TABLE_ID)?;
    }
  }
  Ok(())
}

/// Stateless GC task queue.
///
/// The queue holds no task mirror on purpose: every operation pages through
/// `SYS_GC_TASK`, so a node that restarts or never saw the original DDL still
/// retires the range once the safe point passes.
#[derive(Debug, Default)]
pub struct GcQueue {
  last_safe_point: u64,
  last_txn_safe_point: u64,
}

impl GcQueue {
  /// Creates an empty queue.
  pub fn new() -> Self {
    Self::default()
  }

  /// Latest observed GC safe point applied during [`Self::drain`].
  #[inline]
  pub const fn last_safe_point(&self) -> u64 {
    self.last_safe_point
  }

  /// Latest approved transaction safe point observed during `advance_and_drain`.
  #[inline]
  pub const fn last_txn_safe_point(&self) -> u64 {
    self.last_txn_safe_point
  }

  /// Reads every durable task, repairing open tasks left by a crashed writer.
  pub async fn load<B: KvStore>(&mut self, backend: &B, budget: TimeoutBudget) -> Result<usize> {
    let task_li = self.pending_li(backend, budget).await?;
    Ok(task_li.len())
  }

  /// Pages through every durable task.
  pub async fn pending_li<B: KvStore>(
    &self,
    backend: &B,
    budget: TimeoutBudget,
  ) -> Result<Vec<GcTask>> {
    let deadline = budget.effective_deadline_checked()?;
    // One transaction pins every page of the listing to the same snapshot, so
    // a task committed between two pages cannot be skipped by the cursor.
    let txn = backend.begin(deadline).await?;
    let ts = match hlc_to_tso_u64(txn.start_ts()) {
      Ok(ts) => ts,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err.into());
      }
    };
    let mut raw_li = Vec::new();
    for (begin, open) in [
      (gc_task_final_prefix(), false),
      (gc_task_open_prefix(), true),
      (gc_task_quarantine_prefix(), false),
    ] {
      let end = gc_prefix_upper(&begin);
      let mut cursor = begin;
      loop {
        let pair_li = match txn
          .scan(
            &KeyRange::forward(cursor.clone(), end.clone(), GC_TASK_PAGE as usize),
            deadline,
          )
          .await
        {
          Ok(pair_li) => pair_li,
          Err(err) => {
            let _ = txn.rollback().await;
            return Err(err.into());
          }
        };
        let Some(last) = pair_li.last().map(|pair| pair.key.clone()) else {
          break;
        };
        let full_page = pair_li.len() == GC_TASK_PAGE as usize;
        for pair in pair_li {
          raw_li.push((open, pair.val));
        }
        if !full_page {
          break;
        }
        cursor = next_key(&last);
        if cursor >= end {
          break;
        }
      }
    }
    let _ = txn.rollback().await;

    let mut out = Vec::with_capacity(raw_li.len());
    for (open, raw) in raw_li {
      let task = GcTask::decode(&raw)?;
      let task = if open && !task.is_finalised() {
        match Self::repair_at(backend, task, ts, budget).await {
          Ok(task) => task,
          // Another node finalised or drained the row between the scan
          // and the repair; never resurrect it from this stale view.
          Err(Error::Kv(err)) if is_cas_conflict(&err) => continue,
          Err(err) => return Err(err),
        }
      } else {
        task
      };
      out.push(task);
    }
    Ok(out)
  }

  /// Persists one task row with a fresh transaction.
  pub async fn persist<B: KvStore>(
    &self,
    keyspace: &KeyspaceCodec,
    backend: &B,
    task: &GcTask,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let mut stamped = task.clone();
    stamped.stamp_keyspace(keyspace, stamped.slot);
    validate_task(&stamped)?;
    let key = if stamped.is_finalised() {
      gc_task_key(
        stamped.keyspace_id,
        stamped.drop_ts,
        stamped.org_id,
        stamped.task_id,
      )
    } else {
      gc_task_open_key(stamped.keyspace_id, stamped.org_id, stamped.task_id)
    };
    commit_ddl_mutations(
      backend,
      vec![CatalogMutation::put(&key, &stamped.encode()?)],
      budget,
    )
    .await?;
    Ok(())
  }

  /// Finalises one open task without resurrecting a destroyed row.
  ///
  /// The existence check and the atomic key switch share one transaction, so a
  /// slow DDL writer whose task was already repaired and drained by another
  /// node cannot put the row back. The completion marker keeps a repeated
  /// finalisation idempotent after the open row is gone.
  pub async fn finalise<B: KvStore>(
    &self,
    backend: &B,
    task: &GcTask,
    budget: TimeoutBudget,
  ) -> Result<()> {
    validate_task(task)?;
    if !task.is_finalised() {
      return Err(Error::InvalidJob(
        "finalising a task requires a drop timestamp",
      ));
    }
    let keyspace_id = task.keyspace_id;
    let open_key = gc_task_open_key(keyspace_id, task.org_id, task.task_id);
    let done_key = gc_task_done_key(keyspace_id, task.org_id, task.task_id);
    let lookup_final_key = gc_task_key(keyspace_id, task.drop_ts, task.org_id, task.task_id);
    let deadline = budget.effective_deadline_checked()?;
    let txn = backend.begin(deadline).await?;
    let mut raw_li = match txn
      .batch_get(
        &[
          open_key.as_slice(),
          done_key.as_slice(),
          lookup_final_key.as_slice(),
        ],
        deadline,
      )
      .await
    {
      Ok(raw_li) => raw_li.into_iter(),
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err.into());
      }
    };
    let open_raw = raw_li.next().flatten();
    let done_raw = raw_li.next().flatten();
    let final_raw = raw_li.next().flatten();
    if done_raw.is_some() || final_raw.is_some() {
      let _ = txn.rollback().await;
      return Ok(());
    }
    let Some(raw) = open_raw else {
      let _ = txn.rollback().await;
      return Err(Error::InvalidJob("GC task disappeared before finalisation"));
    };
    let current = match GcTask::decode(&raw) {
      Ok(current) => current,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err);
      }
    };
    if current.is_finalised() {
      let _ = txn.rollback().await;
      return Ok(());
    }
    let mut finalised = current;
    finalised.drop_ts = task.drop_ts.max(finalised.drop_start_ts);
    if let Err(err) = validate_task(&finalised) {
      let _ = txn.rollback().await;
      return Err(err);
    }
    let final_key = gc_task_key(
      finalised.keyspace_id,
      finalised.drop_ts,
      finalised.org_id,
      finalised.task_id,
    );
    let done_key = gc_task_done_key(finalised.keyspace_id, finalised.org_id, finalised.task_id);
    let encoded = match finalised.encode() {
      Ok(encoded) => encoded,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err);
      }
    };
    commit_ddl_txn_mutations(
      backend,
      txn,
      vec![
        CatalogMutation::delete(&open_key).with_cond(WriteCond::IfPresent),
        CatalogMutation::put(&final_key, &encoded).with_cond(WriteCond::IfAbsent),
        CatalogMutation::put(&done_key, &[GC_TASK_DONE_VALUE]).with_cond(WriteCond::IfAbsent),
      ],
      budget,
    )
    .await?;
    Ok(())
  }

  /// Finalises an open task observed by an earlier scan at `observed_ts`.
  ///
  /// Preconditions (`IfPresent` on `open_key`, `IfAbsent` on `final_key` and
  /// `done_key`) guarantee that a row repaired or drained concurrently cannot be
  /// resurrected.
  async fn repair_at<B: KvStore>(
    backend: &B,
    mut task: GcTask,
    observed_ts: u64,
    budget: TimeoutBudget,
  ) -> Result<GcTask> {
    let deadline = budget.effective_deadline_checked()?;
    let txn = backend.begin(deadline).await?;
    let start_ts = match hlc_to_tso_u64(txn.start_ts()) {
      Ok(ts) => ts,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err.into());
      }
    };
    task.drop_ts = task
      .drop_ts
      .max(task.drop_start_ts)
      .max(observed_ts)
      .max(start_ts);
    if let Err(err) = validate_task(&task) {
      let _ = txn.rollback().await;
      return Err(err);
    }
    let open_key = gc_task_open_key(task.keyspace_id, task.org_id, task.task_id);
    let final_key = gc_task_key(task.keyspace_id, task.drop_ts, task.org_id, task.task_id);
    let done_key = gc_task_done_key(task.keyspace_id, task.org_id, task.task_id);
    let encoded = match task.encode() {
      Ok(encoded) => encoded,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err);
      }
    };
    commit_ddl_txn_mutations(
      backend,
      txn,
      vec![
        CatalogMutation::delete(&open_key).with_cond(WriteCond::IfPresent),
        CatalogMutation::put(&final_key, &encoded).with_cond(WriteCond::IfAbsent),
        CatalogMutation::put(&done_key, &[GC_TASK_DONE_VALUE]).with_cond(WriteCond::IfAbsent),
      ],
      budget,
    )
    .await?;
    Ok(task)
  }
}

/// Half-open range of one Valkey container version in one physical space.
pub fn valkey_version_range(
  org_id: u64,
  org_gen: u64,
  space: u8,
  db_id: u64,
  version: u64,
) -> GcRange {
  let (start, end) =
    valkey_version_bounds_stack(OrgId::new(org_id), org_gen, space, db_id, version);
  (start.to_vec(), end.to_vec())
}

/// Half-open range of one whole Valkey org generation.
pub fn valkey_gen_range(org_id: u64, org_gen: u64) -> GcRange {
  let (start, end) = valkey_gen_range_stack(OrgId::new(org_id), org_gen);
  (start.to_vec(), end.to_vec())
}

/// Default `gc_life_time` in milliseconds: history is kept for ten minutes.
pub const GC_LIFE_TIME_MS: u64 = 600_000;

/// Inputs of one safe-point advancement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GcAdvance {
  /// Caller-held `SYS_GC_LEASE` stamp verified before advancing.
  pub stamp: GcLeaseStamp,
  /// Candidate safe point, normally the oldest live transaction timestamp.
  pub candidate: u64,
  /// GC barrier lease in seconds.
  pub ttl: i64,
}

impl GcAdvance {
  /// Safe point this tick may advance to.
  ///
  /// Both boundaries are TSO values. The result never exceeds
  /// `now - gc_life_time_ms` and never exceeds the oldest live transaction
  /// start timestamp. Idle nodes report zero and are filtered by
  /// [`GcQueue::oldest_active_start_ts`], so a cluster without in-flight
  /// transactions advances to the GC lifetime horizon instead of pinning the
  /// safe point at zero. A non-zero `candidate` is only an additional upper
  /// bound, never a way to jump ahead of the lifetime horizon.
  pub fn safe_point(self, now_ts: u64, oldest_active_start_ts: Option<u64>) -> u64 {
    let horizon = now_ts.saturating_sub(GC_LIFE_TIME_MS << TSO_LOGICAL_BIT);
    let bounded = if self.candidate == 0 {
      horizon
    } else {
      horizon.min(self.candidate)
    };
    oldest_active_start_ts.map_or(bounded, |oldest| bounded.min(oldest))
  }
}

/// One GC advancement bound to its deadline and cancellation token.
#[derive(Debug, Clone, Copy)]
pub struct GcRun<'a> {
  /// Safe-point policy of this tick.
  pub policy: GcAdvance,
  /// Deadline shared by every storage call of the tick.
  pub budget: TimeoutBudget,
  /// Cooperative cancellation token of the tick.
  pub abort: &'a AbortToken,
}

/// One drain bound to its holding state, deadline and cancellation token.
#[derive(Debug, Clone, Copy)]
pub struct GcDrain<'a> {
  /// Caller-held `SYS_GC_LEASE` stamp verified before draining.
  pub stamp: GcLeaseStamp,
  /// Deadline shared by every storage call of the tick.
  pub budget: TimeoutBudget,
  /// Cooperative cancellation token of the tick.
  pub abort: &'a AbortToken,
}
