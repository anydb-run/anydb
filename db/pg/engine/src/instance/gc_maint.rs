//! Low-frequency GC lease renewal and expired-state sweeps for the Infra core.

use std::rc::Rc;

use anydb_base::{LeaseOwnerId, TimeoutBudget};
use anydb_catalog::{Catalog, GcLease};
use anydb_ddl::GcQueue;
use anydb_fts::store::KvGinStore;
use anydb_pg_server::{
  Error as ServerError, Result as ServerResult,
  notify::{KvPair, NotifyLogStore, gc_expired_page, notify_bucket, notify_log_prefix},
};
use anydb_spi_kv::{KeyRange, KvStore};
use anydb_spi_tenant::TenantPlaneSpi;
use anydb_store::{SqlTxn, SqlTxnCfg};
use ihash::HashMap;
use ordkey::prefix_end;

use crate::{Error, Result, engine::EngineCtx};

/// Interval between expired advisory-holder sweeps on the GC lease holder.
pub(crate) const ADVISORY_SWEEP_INTERVAL_MS: u64 = 60_000;
/// Interval between expired `SYS_NOTIFY_LOG` bucket sweeps on the GC lease holder.
pub(crate) const NOTIFY_SWEEP_INTERVAL_MS: u64 = 60_000;
/// Maximum advisory lock rows inspected per low-frequency cleanup tick.
pub(crate) const ADVISORY_SWEEP_PAGE_LIMIT: u32 = 128;
/// Maximum notification log rows inspected per low-frequency cleanup tick.
pub(crate) const NOTIFY_SWEEP_PAGE_LIMIT: u32 = 256;
/// Interval between GIN delta compaction ticks on the GC lease holder.
pub(crate) const GIN_COMPACT_INTERVAL_MS: u64 = 10_000;
/// Interval between `SYS_SCHEMA_DIFF` pruning ticks on the GC lease holder.
pub(crate) const SCHEMA_DIFF_PRUNE_INTERVAL_MS: u64 = 60_000;
/// Delta pages merged by one GIN compaction transaction.
const GIN_COMPACT_PAGE_MAX: u32 = 1;
/// Maximum GIN indexes advanced by one low-frequency tick.
const GIN_COMPACT_INDEX_MAX: usize = 4;

/// Persistent GC-lease-holder state retained across Infra core ticks.
#[derive(Debug, Clone, Default)]
pub(crate) struct MaintCursorState {
  /// Whether this core currently believes it holds a valid `SYS_GC_LEASE`.
  pub(crate) gc_lease_held: bool,
  /// Resumable scan cursor for `SYS_ADVISORY_LOCK` dead-holder sweeps.
  pub(crate) advisory_sweep_cursor: Option<Vec<u8>>,
  /// Resumable scan cursor for `SYS_NOTIFY_LOG` expired-bucket sweeps.
  pub(crate) notify_sweep_cursor: Option<Vec<u8>>,
  /// Last timestamp (ms) when an advisory dead-holder sweep page ran.
  pub(crate) last_holder_sweep_ms: u64,
  /// Last timestamp (ms) when a notification-log cleanup page ran.
  pub(crate) last_notify_sweep_ms: u64,
  /// Resumable delta-scan cursors keyed by `(table_id, index_id)`.
  pub(crate) gin_cursor_map: HashMap<(u64, u64), Vec<u8>>,
  /// Last timestamp (ms) when a GIN delta compaction tick ran.
  pub(crate) last_gin_compact_ms: u64,
  /// Last GIN index key advanced, so ticks rotate across every index.
  pub(crate) gin_index_cursor: Option<(u64, u64)>,
  /// Last timestamp (ms) when a `SYS_SCHEMA_DIFF` prune tick ran.
  pub(crate) last_schema_diff_prune_ms: u64,
}

/// Inputs needed to renew or acquire `SYS_GC_LEASE` for one Infra tick.
pub(crate) struct GcLeaseReq<'a> {
  /// Target keyspace id.
  pub(crate) keyspace_id: u32,
  /// Stable owner identity of this node.
  pub(crate) owner_id: LeaseOwnerId,
  /// Last known lease epoch, updated on success.
  pub(crate) lease_epoch: &'a mut u64,
  /// Lease TTL in milliseconds.
  pub(crate) ttl_ms: u64,
  /// Timeout budget for this maintenance RPC.
  pub(crate) budget: TimeoutBudget,
}

/// Renews an already held GC lease to preserve `lease_epoch`, falling back to
/// acquisition only when unheld or when renewal reports the lease lost.
pub(crate) async fn ensure_gc_lease<B: KvStore + Clone + 'static>(
  catalog: &Catalog<B>,
  state: &mut MaintCursorState,
  req: GcLeaseReq<'_>,
) -> Result<Option<GcLease>> {
  let GcLeaseReq {
    keyspace_id,
    owner_id,
    lease_epoch,
    ttl_ms,
    budget,
  } = req;
  if state.gc_lease_held {
    match catalog
      .renew_gc_lease(keyspace_id, owner_id, *lease_epoch, ttl_ms, budget)
      .await
    {
      Ok(Some(lease)) => {
        *lease_epoch = lease.lease_epoch;
        return Ok(Some(lease));
      }
      Ok(None) => {
        // Lease expired, vanished, or was taken over; fall through to acquire.
        state.gc_lease_held = false;
      }
      // Keep `gc_lease_held = true` on transient RPC failure so the next tick
      // tries renewal first before risking an unnecessary epoch bump.
      Err(err) => return Err(Error::from(err)),
    }
  }
  match GcQueue::acquire_lease(catalog, keyspace_id, owner_id, *lease_epoch, ttl_ms, budget).await {
    Ok(Some(lease)) => {
      *lease_epoch = lease.lease_epoch;
      state.gc_lease_held = true;
      Ok(Some(lease))
    }
    Ok(None) => {
      state.gc_lease_held = false;
      Ok(None)
    }
    Err(err) => {
      state.gc_lease_held = false;
      Err(Error::from(err))
    }
  }
}

/// Runs one bounded page of dead-holder advisory lock reclamation when due.
pub(crate) async fn sweep_expired_holders_tick<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  engine: &EngineCtx<B, P>,
  now_ms: u64,
  state: &mut MaintCursorState,
  budget: TimeoutBudget,
) -> Result<u32> {
  if state.last_holder_sweep_ms != 0
    && state.advisory_sweep_cursor.is_none()
    && now_ms.saturating_sub(state.last_holder_sweep_ms) < ADVISORY_SWEEP_INTERVAL_MS
  {
    return Ok(0);
  }
  // Stamp on attempt so repeated RPC failures back off for the full interval
  // instead of retrying on every GC lease renewal tick.
  state.last_holder_sweep_ms = now_ms;
  let (reclaimed, next) = engine
    .cluster
    .advisory
    .sweep_expired_holder_page(
      state.advisory_sweep_cursor.as_deref(),
      ADVISORY_SWEEP_PAGE_LIMIT,
      budget,
    )
    .await?;
  state.advisory_sweep_cursor = next;
  Ok(reclaimed)
}

/// Adapter exposing any generic `SqlTxn<B>` to the notification-log GC helper.
struct TxnNotifyStore<'a, B: KvStore + Clone + 'static> {
  txn: &'a mut SqlTxn<B>,
}

impl<B: KvStore + Clone + 'static> NotifyLogStore for TxnNotifyStore<'_, B> {
  async fn scan(&mut self, begin: &[u8], end: &[u8], limit: u32) -> ServerResult<Vec<KvPair>> {
    self
      .txn
      .scan(begin, end, limit)
      .await
      .map_err(|err| ServerError::store(err.sqlstate(), err.to_string()))
  }

  async fn delete(&mut self, key: &[u8]) -> ServerResult<()> {
    self
      .txn
      .delete(key)
      .map_err(|err| ServerError::store(err.sqlstate(), err.to_string()))
  }
}

/// Runs one bounded page of expired `SYS_NOTIFY_LOG` bucket cleanup when due.
///
/// No row is removed until `cutoff_ts` is positive (proven safe point).
pub(crate) async fn sweep_expired_notify_tick<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  engine: &EngineCtx<B, P>,
  now_ms: u64,
  cutoff_ts: u64,
  state: &mut MaintCursorState,
  budget: TimeoutBudget,
) -> Result<usize> {
  if cutoff_ts == 0 {
    return Ok(0);
  }
  if state.last_notify_sweep_ms != 0
    && state.notify_sweep_cursor.is_none()
    && now_ms.saturating_sub(state.last_notify_sweep_ms) < NOTIFY_SWEEP_INTERVAL_MS
  {
    return Ok(0);
  }
  state.last_notify_sweep_ms = now_ms;
  let cutoff_bucket = notify_bucket(cutoff_ts);
  let table_prefix = notify_log_prefix();
  let table_end =
    prefix_end(&table_prefix).ok_or_else(|| Error::runtime("notify log prefix cannot advance"))?;
  let cur = match state.notify_sweep_cursor.as_deref() {
    Some(cursor) if cursor > table_prefix.as_slice() => cursor.to_vec(),
    _ => table_prefix,
  };
  if cur >= table_end {
    state.notify_sweep_cursor = None;
    return Ok(0);
  }
  // Probe one latest row without a transaction so an empty table never opens
  // an MVCC transaction or registers a reader on every shard.
  let deadline = budget.effective_deadline_checked()?;
  let probe_range = KeyRange::forward(cur, table_end, 1);
  let probe = engine
    .kv_backend()
    .scan(&probe_range, None, deadline)
    .await?;
  if probe.is_empty() {
    state.notify_sweep_cursor = None;
    return Ok(0);
  }
  let cfg = SqlTxnCfg::new()
    .with_keyspace_id(engine.store.keyspace.id())
    .with_budget(budget)
    .with_request_source("internal_notify_gc");
  let mut txn = SqlTxn::begin(engine.kv_backend(), cfg).await?;
  let page = {
    let mut store = TxnNotifyStore { txn: &mut txn };
    gc_expired_page(
      &mut store,
      cutoff_bucket,
      state.notify_sweep_cursor.as_deref(),
      NOTIFY_SWEEP_PAGE_LIMIT,
    )
    .await
  };
  let (deleted, next) = match page {
    Ok(page) => page,
    Err(err) => {
      let _ = txn.rollback().await;
      return Err(Error::runtime(format!("notify log GC failed: {err}")));
    }
  };
  if deleted > 0 {
    txn.commit().await?;
  } else {
    let _ = txn.rollback().await;
  }
  state.notify_sweep_cursor = next;
  Ok(deleted)
}

/// Merges one bounded page of closed GIN delta generations per selected index.
///
/// The task only runs on the core holding `SYS_GC_LEASE` and commits each index
/// in its own transaction, so a slow index never holds the lease or another
/// index's mutations.
async fn sweep_gin_delta_tick<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  engine: &EngineCtx<B, P>,
  now_ms: u64,
  state: &mut MaintCursorState,
  budget: TimeoutBudget,
) -> Result<usize> {
  if !state.gc_lease_held {
    return Ok(0);
  }
  if state.last_gin_compact_ms != 0
    && state.gin_cursor_map.is_empty()
    && now_ms.saturating_sub(state.last_gin_compact_ms) < GIN_COMPACT_INTERVAL_MS
  {
    return Ok(0);
  }
  state.last_gin_compact_ms = now_ms;
  let mut gin_li: Vec<_> = {
    let map = engine.tier2.gin_map.borrow();
    map
      .iter()
      .map(|(key, entry)| (*key, Rc::clone(&entry.gin)))
      .collect()
  };
  state
    .gin_cursor_map
    .retain(|key, _| gin_li.iter().any(|(present, _)| present == key));
  if gin_li.is_empty() {
    return Ok(0);
  }
  gin_li.sort_unstable_by_key(|(key, _)| *key);
  let start = state
    .gin_index_cursor
    .and_then(|cursor| gin_li.iter().position(|(key, _)| *key > cursor))
    .unwrap_or(0);
  let count = gin_li.len().min(GIN_COMPACT_INDEX_MAX);
  let mut merged = 0_usize;
  for step in 0..count {
    let index = (start + step) % gin_li.len();
    let (key, gin) = &gin_li[index];
    let mut cursor = state.gin_cursor_map.remove(key);
    let cfg = SqlTxnCfg::new()
      .with_keyspace_id(engine.store.keyspace.id())
      .with_budget(budget)
      .with_request_source("internal_gin_compact");
    let mut txn = SqlTxn::begin(engine.kv_backend(), cfg).await?;
    let report = {
      let mut store = KvGinStore::new(&mut txn);
      gin
        .compact_scheduled(
          &mut store,
          now_ms,
          GIN_COMPACT_PAGE_MAX,
          &mut cursor,
          budget,
        )
        .await
        .map_err(|err| Error::runtime(format!("gin compaction failed: {err}")))?
    };
    if report.delta_cnt > 0 {
      txn.commit().await?;
    } else {
      let _ = txn.rollback().await;
    }
    merged = merged.saturating_add(report.delta_cnt);
    if let Some(next) = cursor {
      state.gin_cursor_map.insert(*key, next);
    }
    state.gin_index_cursor = Some(*key);
  }
  Ok(merged)
}

/// Prunes obsolete `SYS_SCHEMA_DIFF` entries when the periodic tick is due.
async fn sweep_schema_diff_tick<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  engine: &EngineCtx<B, P>,
  now_ms: u64,
  state: &mut MaintCursorState,
  budget: TimeoutBudget,
) -> Result<usize> {
  if !state.gc_lease_held {
    return Ok(0);
  }
  if state.last_schema_diff_prune_ms != 0
    && now_ms.saturating_sub(state.last_schema_diff_prune_ms) < SCHEMA_DIFF_PRUNE_INTERVAL_MS
  {
    return Ok(0);
  }
  // Stamp on attempt so a failed prune backs off for SCHEMA_DIFF_PRUNE_INTERVAL_MS.
  state.last_schema_diff_prune_ms = now_ms;
  let removed = engine.catalog.kv.truncate_schema_diff(budget).await?;
  if removed > 0 {
    log::debug!("anydb: pruned {removed} obsolete SYS_SCHEMA_DIFF rows");
  }
  Ok(removed)
}

/// Best-effort release of `SYS_GC_LEASE` during clean shutdown.
pub(crate) async fn release_gc_lease_best_effort<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  engine: &EngineCtx<B, P>,
  owner_id: LeaseOwnerId,
  lease_epoch: u64,
  state: &mut MaintCursorState,
) {
  if !state.gc_lease_held {
    return;
  }
  let budget = super::usage_flush_budget();
  let keyspace_id = engine.store.keyspace.id().get();
  match engine
    .catalog
    .kv
    .release_gc_lease(keyspace_id, owner_id, lease_epoch, budget)
    .await
  {
    Ok(_) => state.gc_lease_held = false,
    Err(err) => log::warn!("anydb: gc lease release failed during shutdown: {err}"),
  }
}

/// Bounds one maintenance sweep by both `budget` and [`super::infra_rpc_budget`].
fn sweep_step_budget(budget: TimeoutBudget) -> TimeoutBudget {
  let fresh = super::infra_rpc_budget();
  let stmt_deadline = match (fresh.stmt_deadline, budget.stmt_deadline) {
    (Some(a), Some(b)) => Some(a.min(b)),
    (a, b) => a.or(b),
  };
  TimeoutBudget::new(stmt_deadline, budget.txn_deadline, budget.lock_deadline)
}

/// Runs low-frequency GC-lease-holder sweeps bounded by `budget` and logs transient failures.
///
/// Each sequential sweep receives its own [`super::infra_rpc_budget`] capped by
/// `budget` so latency in an earlier sweep does not starve later ones while still
/// honoring the caller's deadline.
pub(crate) async fn run_holder_sweeps<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  engine: &EngineCtx<B, P>,
  now_ms: u64,
  state: &mut MaintCursorState,
  budget: TimeoutBudget,
) {
  if budget.expired_kind_now().is_some() {
    return;
  }
  if let Err(err) =
    sweep_expired_holders_tick(engine, now_ms, state, sweep_step_budget(budget)).await
  {
    log::warn!("anydb: infra advisory dead-holder sweep failed: {err}");
  }
  if budget.expired_kind_now().is_some() {
    return;
  }
  let cutoff_ts = engine.gc_queue().borrow().last_safe_point();
  if let Err(err) =
    sweep_expired_notify_tick(engine, now_ms, cutoff_ts, state, sweep_step_budget(budget)).await
  {
    log::warn!("anydb: infra notify log GC failed: {err}");
  }
  if budget.expired_kind_now().is_some() {
    return;
  }
  if let Err(err) = sweep_gin_delta_tick(engine, now_ms, state, sweep_step_budget(budget)).await {
    log::warn!("anydb: infra GIN delta compaction failed: {err}");
  }
  if budget.expired_kind_now().is_some() {
    return;
  }
  if let Err(err) = sweep_schema_diff_tick(engine, now_ms, state, sweep_step_budget(budget)).await {
    log::warn!("anydb: infra schema diff prune failed: {err}");
  }
}
