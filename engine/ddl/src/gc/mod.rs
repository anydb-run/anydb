//! Range GC gated behind the PD 9 transaction safe point.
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
  KeyspaceSlot, LeaseOwnerId, ScopeId, TSO_LOGICAL_BIT, TimeoutBudget, next_key, strinc,
  tso_physical_ms,
};
use anydb_catalog::{
  Catalog, FIRST_USER_PHYS_TABLE_ID, GcLease, NodeLease, SYS_GC_LEASE_TABLE, commit_mutation_li,
  commit_mutation_li_at, gc_task_done_key, gc_task_final_prefix, gc_task_key, gc_task_open_key,
  gc_task_open_prefix, gc_task_quarantine_prefix, is_cas_conflict, node_lease_prefix,
};
use anydb_kv::{
  GcBarrier, GcCoordinator, GcLeaseStamp, GcLockProof, GcPd, GcSafePointAdvance, GcState, GetReq,
  KvClient, KvError, MutationEntry, ReadMode, ScanReq, TxnSafePointAdvance,
};
use anydb_kv_proto::kvrpcpb::Assertion;
use anydb_store::{index_scope_range, row_scope_range, ssi_scope_range};
use anydb_tuple::{ID_LEN, TABLE_PREFIX, decode_i64, encode_i64, sql_range_end, table_end};
use hio_sync::AbortToken;
use log::warn;

use crate::error::{Error, Result};

mod drain;
mod lock;
mod task;
pub use task::{GcPrefix, GcTask, ValkeyGcTarget};

/// One half-open logical range.
pub type GcRange = (Vec<u8>, Vec<u8>);

/// One keyspace a drain pass may route a task to.
///
/// A runtime owns one target per enabled slot, so a task's persisted keyspace
/// selects its backend instead of the loop variable that happened to scan the
/// row. The coordinator is bound to the same backend keyspace, which keeps the
/// destroy choke point consistent with the routing identity.
pub struct GcTarget<'a, B: KvClient> {
  /// Slot of the target keyspace.
  pub slot: KeyspaceSlot,
  /// Backend bound to that slot.
  pub backend: &'a B,
  /// Coordinator bound to the backend keyspace.
  pub coordinator: GcCoordinator,
}

impl<'a, B: KvClient> GcTarget<'a, B> {
  /// Builds the target of one slot from its backend.
  pub fn new(slot: KeyspaceSlot, backend: &'a B) -> Self {
    Self {
      slot,
      backend,
      coordinator: GcCoordinator::new(backend.keyspace(), SYS_GC_LEASE_TABLE),
    }
  }

  /// Whether a task stamped with a routing identity belongs to this target.
  ///
  /// An unstamped task (`keyspace_id == 0`) never matches, keeping routing
  /// explicit per keyspace and slot.
  fn matches(&self, task: &GcTask) -> bool {
    task.keyspace_id != 0
      && self.backend.keyspace().id().get() == task.keyspace_id
      && self.slot == task.slot
  }
}

/// Single-keyspace drain handle that never consults a PD control plane.
///
/// [`GcQueue::drain`] keeps the pre-routing entry point for callers that own
/// exactly one keyspace; it only retires tasks that belong to the scanning
/// keyspace, so every one of its tasks is gated by the caller supplied bound
/// and this handle is never reached.
struct NoGcPd;

impl GcPd for NoGcPd {
  async fn get_gc_state(&self, _keyspace_id: u32) -> anydb_kv::KvResult<GcState> {
    Err(no_routed_pd())
  }

  async fn advance_txn_safe_point(
    &self,
    _keyspace_id: u32,
    _target: u64,
  ) -> anydb_kv::KvResult<TxnSafePointAdvance> {
    Err(no_routed_pd())
  }

  async fn advance_gc_safe_point(
    &self,
    _keyspace_id: u32,
    _target: u64,
  ) -> anydb_kv::KvResult<GcSafePointAdvance> {
    Err(no_routed_pd())
  }

  async fn set_gc_barrier(
    &self,
    _keyspace_id: u32,
    _barrier_id: &str,
    _barrier_ts: u64,
    _ttl_second: i64,
  ) -> anydb_kv::KvResult<GcBarrier> {
    Err(no_routed_pd())
  }

  async fn delete_gc_barrier(
    &self,
    _keyspace_id: u32,
    _barrier_id: &str,
  ) -> anydb_kv::KvResult<()> {
    Err(no_routed_pd())
  }
}

/// Error returned when a single-keyspace drain reaches a routed lookup.
fn no_routed_pd() -> KvError {
  KvError::RegionError("single-keyspace drain has no routed PD")
}

/// Targets and PD handle of one routed drain pass.
///
/// Keeping the owned keyspace list beside the PD handle that answers its safe
/// points makes every drain pass explicit about both halves of the routing
/// identity.
pub struct GcRoute<'a, B: KvClient, P: GcPd> {
  /// Keyspaces this runtime owns.
  pub target_li: &'a [GcTarget<'a, B>],
  /// GC control plane that owns every keyspace safe point.
  pub pd: &'a P,
}

/// Range `[b't' || encode_i64(table_id), table_end(table_id))` of one table.
///
/// The range covers records and every secondary index because both live below
/// the same table prefix. The upper bound is the next full table id instead of
/// a truncated prefix successor, so it always names a complete table id even
/// when the last encoded byte is `0xFF`; the last possible table ends at `b'u'`.
pub fn table_range(phys_table_id: i64) -> GcRange {
  let mut start = Vec::with_capacity(1 + ID_LEN);
  start.push(TABLE_PREFIX);
  start.extend_from_slice(&encode_i64(phys_table_id));
  (start, table_end(phys_table_id))
}

/// Row, index and SSI range-epoch ranges of one Mode A scope.
pub fn scope_range_li(phys_table_id: i64, scope_id: u64, index_id_li: &[i64]) -> Vec<GcRange> {
  let scope = ScopeId::new(scope_id);
  let mut out = Vec::with_capacity(2 + index_id_li.len());
  out.push(row_scope_range(phys_table_id, Some(scope)).to_kv_bounds());
  for &index_id in index_id_li {
    out.push(index_scope_range(phys_table_id, index_id, Some(scope)).to_kv_bounds());
  }
  out.push(ssi_scope_range(phys_table_id, Some(scope)).to_kv_bounds());
  out
}

/// Range of one Mode B physical table.
///
/// `table_range` already covers both the row space and every secondary index
/// because they share the `b't' || table_id` prefix, so appending per-index
/// ranges here would multiply the cluster-wide broadcast.
pub fn physical_range_li(phys_table_id: i64) -> Vec<GcRange> {
  vec![table_range(phys_table_id)]
}

/// Validates a logical range before it can reach `unsafe_destroy_range`.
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
  let table = decode_i64(raw).map_err(|_| Error::UnsafeRange("malformed table key"))?;
  if table < min_phys_table_id {
    return Err(Error::UnsafeRange("range touches a reserved table"));
  }
  let expected = sql_range_end(start).ok_or(Error::UnsafeRange("malformed table range"))?;
  if end != expected.as_slice() {
    return Err(Error::UnsafeRange(
      "range end does not match the table interval",
    ));
  }
  Ok(())
}

/// Fixed number of tasks read per `SYS_GC_TASK` page.
pub(super) const GC_TASK_PAGE: u32 = 256;
/// Payload of one GC task completion marker row.
const GC_TASK_DONE_VALUE: u8 = 1;
/// Rejects a task whose ranges escape its verified safe prefix.
///
/// A SQL task may destroy sub-ranges of its own physical table. A Valkey task
/// must cover exactly one container version interval, because that is the only
/// shape the storage layer accepts for `unsafe_destroy_range`.
fn validate_task(task: &GcTask) -> Result<()> {
  // A zero org owns no Valkey keyspace, so such a task would hand the
  // storage layer a reserved prefix it always rejects.
  if matches!(
    task.prefix,
    GcPrefix::Valkey { .. } | GcPrefix::ValkeyGen { .. }
  ) && task.org_id == 0
  {
    return Err(Error::UnsafeRange("valkey GC task uses the reserved org"));
  }
  let (prefix_start, prefix_end) = task.prefix.bounds(task.org_id);
  if prefix_start >= prefix_end {
    return Err(Error::UnsafeRange("empty GC safe prefix"));
  }
  for (start, end) in &task.range_li {
    if start.is_empty() || end.is_empty() || start >= end {
      return Err(Error::UnsafeRange("range must be a non-empty interval"));
    }
    if start < &prefix_start || end > &prefix_end {
      return Err(Error::UnsafeRange(
        "range escapes the safe prefix that owns the task",
      ));
    }
    match task.prefix {
      GcPrefix::Sql(_) => validate_range(start, end, FIRST_USER_PHYS_TABLE_ID)?,
      GcPrefix::Valkey { .. } | GcPrefix::ValkeyGen { .. } => {
        if start != &prefix_start || end != &prefix_end {
          return Err(Error::UnsafeRange(
            "valkey task must destroy its exact version interval",
          ));
        }
      }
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
  last_lock_proof: Option<GcLockProof>,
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

  /// Latest approved transaction safe point observed during `advance_and_drain`
  /// or `advance_and_resolve_with_lease`.
  #[inline]
  pub const fn last_txn_safe_point(&self) -> u64 {
    self.last_txn_safe_point
  }

  /// Latest verified lock-resolution completion proof produced by this queue.
  #[inline]
  pub fn last_lock_proof(&self) -> Option<&GcLockProof> {
    self.last_lock_proof.as_ref()
  }

  /// Reads every durable task, repairing open tasks left by a crashed writer.
  pub async fn load<B: KvClient>(&mut self, backend: &B, budget: TimeoutBudget) -> Result<usize> {
    let task_li = self.pending_li(backend, budget).await?;
    Ok(task_li.len())
  }

  /// Pages through every durable task.
  pub async fn pending_li<B: KvClient>(
    &self,
    backend: &B,
    budget: TimeoutBudget,
  ) -> Result<Vec<GcTask>> {
    let mut out = Vec::new();
    // One TSO pins every page of the listing to the same snapshot, so a task
    // committed between two pages cannot be skipped by the cursor.
    let ts = backend.tso().await?;
    for (begin, open) in [
      (gc_task_final_prefix(), false),
      (gc_task_open_prefix(), true),
      (gc_task_quarantine_prefix(), false),
    ] {
      let end = strinc(&begin).unwrap_or_else(|| vec![TABLE_PREFIX + 1]);
      let mut cursor = begin;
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
        for (_, raw) in pair_li {
          match GcTask::decode(&raw) {
            Ok(task) => {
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
            Err(err) => warn!("skipping malformed SYS_GC_TASK row: {err}"),
          }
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
    Ok(out)
  }

  /// Persists one task row with a fresh transaction.
  pub async fn persist<B: KvClient>(
    &self,
    backend: &B,
    task: &GcTask,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let mut stamped = task.clone();
    stamped.stamp_keyspace(backend.keyspace());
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
    commit_mutation_li(
      backend,
      vec![MutationEntry::put(&key, &stamped.encode()?)],
      &key,
      budget,
      "internal_ddl",
    )
    .await?;
    Ok(())
  }

  /// Finalises one open task without resurrecting a destroyed row.
  ///
  /// The existence check and the atomic key switch share one `start_ts`, so a
  /// slow DDL writer whose task was already repaired and drained by another
  /// node cannot put the row back. The completion marker keeps a repeated
  /// finalisation idempotent after the open row is gone.
  pub async fn finalise<B: KvClient>(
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
    let keyspace_id = if task.keyspace_id == 0 {
      backend.keyspace().id().get()
    } else {
      task.keyspace_id
    };
    let open_key = gc_task_open_key(keyspace_id, task.org_id, task.task_id);
    let done_key = gc_task_done_key(keyspace_id, task.org_id, task.task_id);
    let lookup_final_key = gc_task_key(keyspace_id, task.drop_ts, task.org_id, task.task_id);
    let start_ts = backend.tso().await?;
    let mut raw_li = backend
      .get(GetReq {
        key_li: vec![open_key.clone(), done_key.clone(), lookup_final_key],
        ts: start_ts,
        mode: ReadMode::Leader,
        budget,
        now: Instant::now(),
        request_source: Some(crate::INTERNAL_DDL_SOURCE),
      })
      .await?
      .into_iter();
    let open_raw = raw_li.next().flatten();
    let done_raw = raw_li.next().flatten();
    let final_raw = raw_li.next().flatten();
    if done_raw.is_some() || final_raw.is_some() {
      return Ok(());
    }
    let Some(raw) = open_raw else {
      return Err(Error::InvalidJob("GC task disappeared before finalisation"));
    };
    let current = GcTask::decode(&raw)?;
    if current.is_finalised() {
      return Ok(());
    }
    let mut finalised = current;
    if finalised.keyspace_id == 0 {
      finalised.stamp_keyspace(backend.keyspace());
    }
    finalised.drop_ts = task.drop_ts.max(finalised.drop_start_ts);
    validate_task(&finalised)?;
    let final_key = gc_task_key(
      finalised.keyspace_id,
      finalised.drop_ts,
      finalised.org_id,
      finalised.task_id,
    );
    let done_key = gc_task_done_key(finalised.keyspace_id, finalised.org_id, finalised.task_id);
    commit_mutation_li_at(
      backend,
      start_ts,
      vec![
        MutationEntry::delete(&open_key).with_assertion(Assertion::Exist),
        MutationEntry::put(&final_key, &finalised.encode()?).with_assertion(Assertion::NotExist),
        MutationEntry::put(&done_key, &[GC_TASK_DONE_VALUE]).with_assertion(Assertion::NotExist),
      ],
      &open_key,
      budget,
      "internal_ddl",
    )
    .await?;
    Ok(())
  }

  /// Finalises an open task that the caller observed at `start_ts`.
  ///
  /// The scan that produced `task` ran at `start_ts`, so committing at the same
  /// timestamp validates existence and atomically moves the open row into the
  /// finalised queue with a completion marker.
  async fn repair_at<B: KvClient>(
    backend: &B,
    mut task: GcTask,
    start_ts: u64,
    budget: TimeoutBudget,
  ) -> Result<GcTask> {
    task.drop_ts = task.drop_ts.max(task.drop_start_ts).max(start_ts);
    if task.keyspace_id == 0 {
      task.stamp_keyspace(backend.keyspace());
    }
    validate_task(&task)?;
    let open_key = gc_task_open_key(task.keyspace_id, task.org_id, task.task_id);
    let final_key = gc_task_key(task.keyspace_id, task.drop_ts, task.org_id, task.task_id);
    let done_key = gc_task_done_key(task.keyspace_id, task.org_id, task.task_id);
    commit_mutation_li_at(
      backend,
      start_ts,
      vec![
        MutationEntry::delete(&open_key).with_assertion(Assertion::Exist),
        MutationEntry::put(&final_key, &task.encode()?).with_assertion(Assertion::NotExist),
        MutationEntry::put(&done_key, &[GC_TASK_DONE_VALUE]).with_assertion(Assertion::NotExist),
      ],
      &open_key,
      budget,
      "internal_ddl",
    )
    .await?;
    Ok(task)
  }

  /// Oldest active transaction start timestamp across live nodes.
  ///
  /// PD derives the transaction safe point from this watermark together with
  /// `gc_life_time`; a zero candidate handed to [`Self::advance_and_drain`] is
  /// replaced by this value.
  pub async fn oldest_active_start_ts<B: KvClient>(
    &self,
    backend: &B,
    budget: TimeoutBudget,
  ) -> Result<Option<u64>> {
    let ts = backend.tso().await?;
    let now_ms = tso_physical_ms(ts);
    let begin = node_lease_prefix();
    let end = strinc(&begin).unwrap_or_else(|| vec![TABLE_PREFIX + 1]);
    let mut cursor = begin;
    let mut oldest: Option<u64> = None;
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
          request_source: crate::INTERNAL_SCHEMA_SOURCE,
          budget,
          now: Instant::now(),
        })
        .await?;
      let Some(last) = pair_li.last().map(|(key, _)| key.clone()) else {
        break;
      };
      let full_page = pair_li.len() == GC_TASK_PAGE as usize;
      for (_, raw) in pair_li {
        let lease = NodeLease::decode(&raw)?;
        // An idle node reports zero; treating it as a lower bound would pin
        // the cluster safe point at zero forever.
        if lease.is_live(now_ms) && lease.oldest_active_start_ts != 0 {
          oldest = Some(oldest.map_or(lease.oldest_active_start_ts, |cur| {
            cur.min(lease.oldest_active_start_ts)
          }));
        }
      }
      if !full_page {
        break;
      }
      cursor = next_key(&last);
      if cursor >= end {
        break;
      }
    }
    Ok(oldest)
  }

  /// Collects the safety proof of one GC round and publishes its fixed bound.
  ///
  /// The round ceiling is captured before any node lease is read, so a reader
  /// that starts after the round begins can never observe a deleted epoch key
  /// it still needs. The proof records every live node incarnation generation
  /// and its registered oldest snapshot; the candidate watermark is published
  /// first and then verified against a fresh scan, so a reader registration
  /// committed in between forces the round to abort instead of deleting.
  pub async fn ssi_gc_bound<B: KvClient>(
    &self,
    catalog: &Catalog<B>,
    backend: &B,
    stamp: GcLeaseStamp,
    budget: TimeoutBudget,
  ) -> Result<Option<u64>> {
    let keyspace_id = stamp.keyspace_id;
    let round_ts = backend.tso().await?;
    Self::verify_stamp(backend, keyspace_id, stamp, budget).await?;
    let scan_ts = backend.tso().await?;
    let proof_li = collect_ssi_node_proof(backend, scan_ts, budget).await?;
    let oldest = proof_li
      .iter()
      .filter(|proof| proof.oldest != 0)
      .map(|proof| proof.oldest)
      .min();
    let watermark = oldest.map_or(round_ts, |oldest| round_ts.min(oldest));
    if watermark == 0 {
      return Ok(None);
    }
    let owner_id = LeaseOwnerId::new(stamp.owner_id);
    if catalog
      .publish_ssi_safe_point(
        keyspace_id,
        owner_id,
        stamp.lease_epoch,
        watermark,
        budget,
      )
      .await?
      .is_none()
    {
      return Ok(None);
    }
    let verify_ts = backend.tso().await?;
    Self::verify_stamp(backend, keyspace_id, stamp, budget).await?;
    let after_li = collect_ssi_node_proof(backend, verify_ts, budget).await?;
    for before in &proof_li {
      let Some(after) = after_li
        .iter()
        .find(|proof| proof.node_id == before.node_id)
      else {
        return Ok(None);
      };
      if after.owner_id != before.owner_id || after.generation != before.generation {
        return Ok(None);
      }
    }
    if after_li
      .iter()
      .any(|proof| proof.oldest != 0 && proof.oldest < watermark)
    {
      return Ok(None);
    }
    Ok(Some(watermark))
  }

  /// Acquires or renews the per-keyspace `SYS_GC_LEASE`.
  ///
  /// The owner is a 128-bit globally unique nonce and expiry is a PD TSO
  /// physical millisecond, so a fast local clock cannot steal a live lease.
  /// `Catalog` owns the zero-TTL rejection, so this path returns the same
  /// unified error instead of duplicating the check.
  pub async fn acquire_lease<B: KvClient>(
    catalog: &Catalog<B>,
    keyspace_id: u32,
    owner_id: LeaseOwnerId,
    lease_epoch: u64,
    ttl_ms: u64,
    budget: TimeoutBudget,
  ) -> Result<Option<GcLease>> {
    Ok(
      catalog
        .acquire_gc_lease(keyspace_id, owner_id, lease_epoch, ttl_ms, budget)
        .await?,
    )
  }

  /// Whether `owner_id` currently holds a live lease at a PD TSO physical
  /// millisecond.
  pub async fn lease_held<B: KvClient>(
    catalog: &Catalog<B>,
    keyspace_id: u32,
    owner_id: LeaseOwnerId,
    now_ms: u64,
    budget: TimeoutBudget,
  ) -> Result<bool> {
    Ok(
      catalog
        .get_gc_lease(keyspace_id, budget)
        .await?
        .is_some_and(|lease| lease.is_live(now_ms) && lease.owner_id == owner_id),
    )
  }

  /// Advances the safe points through `pd` and then drains eligible tasks.
  pub async fn advance_and_drain<P: GcPd, B: KvClient>(
    &mut self,
    coordinator: &GcCoordinator,
    pd: &P,
    backend: &B,
    run: GcRun<'_>,
  ) -> Result<usize> {
    self
      .advance_and_drain_routed(&[], coordinator, pd, backend, run)
      .await
  }

  /// Advances the safe point of one keyspace and drains through routed targets.
  ///
  /// The scan still runs on `backend` because that is where the caller pages
  /// its durable rows, but every task that carries a routing identity is
  /// destroyed through the backend and coordinator of its own keyspace.
  pub async fn advance_and_drain_routed<P: GcPd, B: KvClient>(
    &mut self,
    target_li: &[GcTarget<'_, B>],
    coordinator: &GcCoordinator,
    pd: &P,
    backend: &B,
    run: GcRun<'_>,
  ) -> Result<usize> {
    let GcRun {
      policy,
      budget,
      abort,
    } = run;
    // Only the caller holding the verified `SYS_GC_LEASE` stamp may advance
    // the safe point or destroy ranges. Checking before `advance_txn` rejects
    // a stale holder that lost the lease to a newer epoch.
    let stamp = policy.stamp;
    let keyspace_id = coordinator.keyspace().id().get();
    Self::verify_stamp(backend, keyspace_id, stamp, budget).await?;
    let now_ts = backend.tso().await?;
    let oldest = self.oldest_active_start_ts(backend, budget).await?;
    let candidate = policy.safe_point(now_ts, oldest);
    // Early in the cluster lifetime the lifetime horizon is still zero; there
    // is nothing safe to advance to and nothing eligible to drain.
    if candidate == 0 {
      return Ok(0);
    }
    let adv = coordinator
      .advance_txn(pd, candidate, policy.ttl, budget, Some(abort))
      .await?;
    self.last_txn_safe_point = self.last_txn_safe_point.max(adv.new_txn_safe_point);
    let drain_run = GcDrain {
      stamp,
      budget,
      abort,
    };
    let safe_point = self
      .resolve_and_advance_gc(coordinator, pd, backend, adv.new_txn_safe_point, drain_run)
      .await?;
    self
      .drain_routed(
        GcRoute { target_li, pd },
        coordinator,
        backend,
        safe_point,
        drain_run,
      )
      .await
  }
}

/// One live node's incarnation and registered oldest snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct SsiNodeProof {
  /// Global node identifier.
  node_id: u64,
  /// Process incarnation owner bytes of the current node lease.
  owner_id: [u8; 16],
  /// Durable incarnation generation of the node.
  generation: u64,
  /// Oldest active snapshot reported by the node, or zero when idle.
  oldest: u64,
}

/// Scans every live node lease and its incarnation generation at one snapshot.
async fn collect_ssi_node_proof<B: KvClient>(
  backend: &B,
  ts: u64,
  budget: TimeoutBudget,
) -> Result<Vec<SsiNodeProof>> {
  let now_ms = tso_physical_ms(ts);
  let begin = node_lease_prefix();
  let end = strinc(&begin).unwrap_or_else(|| vec![TABLE_PREFIX + 1]);
  let mut cursor = begin;
  let mut lease_li = Vec::new();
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
        request_source: crate::INTERNAL_SCHEMA_SOURCE,
        budget,
        now: Instant::now(),
      })
      .await?;
    let Some(last) = pair_li.last().map(|(key, _)| key.clone()) else {
      break;
    };
    let full_page = pair_li.len() == GC_TASK_PAGE as usize;
    for (_, raw) in pair_li {
      let lease = NodeLease::decode(&raw)?;
      if lease.is_live(now_ms) {
        lease_li.push(lease);
      }
    }
    if !full_page {
      break;
    }
    cursor = next_key(&last);
    if cursor >= end {
      break;
    }
  }
  if lease_li.is_empty() {
    return Ok(Vec::new());
  }
  let key_li: Vec<Vec<u8>> = lease_li
    .iter()
    .map(|lease| GcLease::node_generation_key(lease.node_id.get()))
    .collect();
  let generation_li = backend
    .get(GetReq {
      key_li,
      ts,
      mode: ReadMode::Leader,
      budget,
      now: Instant::now(),
      request_source: Some(crate::INTERNAL_SCHEMA_SOURCE),
    })
    .await?;
  let mut proof_li = Vec::with_capacity(lease_li.len());
  for (lease, raw) in lease_li.into_iter().zip(generation_li) {
    let generation = raw
      .as_deref()
      .map(GcLease::decode_counter)
      .transpose()?
      .unwrap_or(0);
    proof_li.push(SsiNodeProof {
      node_id: lease.node_id.get(),
      owner_id: lease.owner_id.get(),
      generation,
      oldest: lease.oldest_active_start_ts,
    });
  }
  proof_li.sort_unstable_by_key(|proof| proof.node_id);
  Ok(proof_li)
}

/// Half-open range of one Valkey container version in one physical space.
pub fn valkey_version_range(
  org_id: u64,
  org_gen: u64,
  space: u8,
  db_id: u64,
  version: u64,
) -> GcRange {
  GcPrefix::Valkey {
    org_gen,
    space,
    db_id,
    version,
  }
  .bounds(org_id)
}

/// Half-open range of one whole Valkey org generation.
pub fn valkey_gen_range(org_id: u64, org_gen: u64) -> GcRange {
  GcPrefix::ValkeyGen { org_gen }.bounds(org_id)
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
  /// Both boundaries are TiKV TSO values. The result never exceeds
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
