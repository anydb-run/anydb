//! Cached primary-key point update fast path.
use core::{cell::Cell, time::Duration};

use anydb_base::{Error as BaseError, now_instant};
use anydb_catalog::SchemaFence;
use anydb_pg_err::SQLSTATE_QUERY_CANCELED;
use anydb_spi_kv::{KeyVersion, KvErr, KvStore, WriteCond};
use anydb_spi_type::KeyspaceId;
use anydb_store::{Error as StoreError, IsolationLevel, SqlTxnCfg};
use anydb_tuple::RowKeyAad;
use hio_ctrl::{AbortableBackoff, ExpBackoff};
use hio_sync::AbortToken;

mod autocommit;
mod plan;

use anydb_spi_tenant::TenantPlaneSpi;
pub(crate) use plan::PointUpdateFastPlan;
use plan::{apply_assignments, mark_non_finite_numeric_if_needed};

use super::{prelude::*, *};
use crate::{
  engine::{PRIV_SELECT, PRIV_UPDATE},
  sql::diag::{attach_secondary_detail, check_deadline, store_error_diag},
};

/// Rolls back `txn` after a terminal error, preserving `primary` and attaching
/// any rollback failure to its detail line instead of swallowing it.
async fn rollback_with_primary<B: KvStore + Clone + 'static>(
  txn: &mut SqlTxn<B>,
  primary: Box<PgDiag>,
) -> Box<PgDiag> {
  match txn.rollback().await {
    Ok(()) => primary,
    Err(rb_err) => {
      log::warn!(
        "fast update rollback failed after {}: {rb_err}",
        primary.message
      );
      attach_secondary_detail(primary, "rollback failed", rb_err)
    }
  }
}

/// Shared execution facts used by both bridge-backed and autocommit point updates.
pub(super) struct UpdateExecCtx<'a, 'b, B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> {
  pub(super) engine: &'a EngineCtx<B, P>,
  pub(super) auth: &'a SessionIdentity,
  pub(super) bridge: Option<&'a BridgeCtx<'b, B, P>>,
  pub(super) stmt_now_micro: i64,
  pub(super) budget: TimeoutBudget,
  pub(super) lock_timeout_ms: u64,
  pub(super) abort: &'a AbortToken,
  pub(super) effect: Option<&'a RefCell<EvalEffect>>,
  pub(super) cancelled: &'a Cell<bool>,
  pub(super) stale_schema: &'a Cell<bool>,
}
/// Outcome of one fast point update.
pub(crate) struct PointUpdateOutcome {
  pub affected_cnt: usize,
  pub committed: bool,
}

impl PointUpdateOutcome {
  pub(super) fn none(committed: bool) -> Self {
    Self {
      affected_cnt: 0,
      committed,
    }
  }

  pub(super) fn one(committed: bool) -> Self {
    Self {
      affected_cnt: 1,
      committed,
    }
  }
}
/// Schema validation and cancellation reporting for one point update.
#[derive(Clone, Copy)]
pub(crate) struct FastCommit<'a> {
  pub cancelled: &'a Cell<bool>,
  pub fence: Option<SchemaFence>,
  pub armed: bool,
}
const MAX_FAST_UPDATE_RETRY: u32 = 64;
/// Whether a failed fast update may be replayed against the latest row.
///
/// `SqlTxn::get_for_update_row` converts transient `KvErr::KeyLocked` into
/// `StoreError::LockUnavailable`, whereas explicit lock timeouts surface as
/// `StoreError::Timeout(TimeoutKind::Lock)` and stay non-retryable.
pub(super) fn is_fast_update_kv_retryable(err: &KvErr) -> bool {
  matches!(
    err,
    KvErr::Conflict
      | KvErr::VersionMismatch
      | KvErr::KeyLocked
      | KvErr::LockTimeout
      | KvErr::StaleEpoch { .. }
  )
}

fn is_fast_update_retryable(err: &StoreError) -> bool {
  match err {
    StoreError::Serialization(_) | StoreError::LockUnavailable(_) => true,
    StoreError::Kv(kv_err) => is_fast_update_kv_retryable(kv_err),
    _ => false,
  }
}

async fn apply_store_update<B: KvStore + Clone + 'static>(
  store: &TableStore,
  txn: &mut SqlTxn<B>,
  handle: &Handle,
  new_value_li: &[(ColId, OwnedDatum)],
  raw: &[u8],
) -> anydb_store::Result<bool> {
  if store.has_maintained_indexes() {
    store
      .update_with_old(txn, handle, new_value_li, Some(raw))
      .await
  } else {
    store
      .update_with_verified_old(txn, handle, new_value_li, raw.len())
      .await
  }
}

pub(super) fn check_abort(abort: &AbortToken) -> PgResult<()> {
  if abort.is_aborted() {
    return Err(pg_error(
      SQLSTATE_QUERY_CANCELED,
      "canceling statement due to user request",
    ));
  }
  Ok(())
}

pub(super) fn build_slot(
  has_param: bool,
  param_li: &[OwnedDatum],
  effect: Option<Rc<RefCell<EvalEffect>>>,
) -> SlotValue {
  let param_vec = if has_param && !param_li.is_empty() {
    param_li.to_vec()
  } else {
    Vec::new()
  };
  SlotValue {
    param_li: param_vec,
    effect,
    ..SlotValue::default()
  }
}

/// Waits one fully jittered backoff step clamped to `budget` and `abort`.
async fn wait_fast_update_retry(
  backoff: &mut AbortableBackoff<'_>,
  budget: TimeoutBudget,
) -> PgResult<()> {
  backoff
    .wait()
    .await
    .map(|_| ())
    .map_err(|err| match budget.backoff_error(err) {
      BaseError::Canceled => pg_error(
        SQLSTATE_QUERY_CANCELED,
        "canceling statement due to user request",
      ),
      BaseError::Timeout(kind) => pg_error(kind.sqlstate(), kind.message()),
      other => pg_error(SQLSTATE_INTERNAL_ERROR, other.to_string()),
    })
}

type OptimisticRow<'a> = (
  &'a Handle,
  &'a [u8],
  &'a [(ColId, OwnedDatum)],
  &'a [u8],
  Option<KeyVersion>,
);

pub(super) async fn prepare_optimistic_assignments<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  exec_ctx: &UpdateExecCtx<'_, '_, B, P>,
  fast: &PointUpdateFastPlan,
  plan_ref: &PlanRef<'_>,
  slot: &SlotValue,
  row: (&[u8], &[u8], KeyspaceId),
) -> PgResult<Option<Vec<(ColId, OwnedDatum)>>> {
  let (key, raw, keyspace_id) = row;
  let aad = RowKeyAad::new(keyspace_id, key);
  let row_val_li = fast
    .store
    .decode_projected(raw, &fast.projection, aad)
    .map_err(store_error_diag)?;
  let Some(new_value_li) = apply_assignments(exec_ctx, fast, plan_ref, slot, row_val_li)? else {
    return Ok(None);
  };
  mark_non_finite_numeric_if_needed(
    exec_ctx.engine,
    fast.store.meta(),
    &new_value_li,
    exec_ctx.budget,
  )
  .await?;
  Ok(Some(new_value_li))
}

pub(super) async fn finish_optimistic_update<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  exec_ctx: &UpdateExecCtx<'_, '_, B, P>,
  fast: &PointUpdateFastPlan,
  txn: &mut SqlTxn<B>,
  row: OptimisticRow<'_>,
  fence: FastCommit<'_>,
) -> PgResult<Option<PointUpdateOutcome>> {
  let (handle, key, new_value_li, raw, expected_version) = row;
  let FastCommit {
    fence: schema_fence,
    armed: fence_armed,
    ..
  } = fence;
  if let Some(version) = expected_version
    && let Err(err) = txn.put_with_cond(key, &[], WriteCond::IfVersion(version))
  {
    return Err(rollback_with_primary(txn, store_error_diag(err)).await);
  }
  if let Err(err) = apply_store_update(&fast.store, txn, handle, new_value_li, raw).await {
    if is_fast_update_retryable(&err) {
      txn.rollback().await.map_err(store_error_diag)?;
      return Ok(None);
    }
    return Err(rollback_with_primary(txn, store_error_diag(err)).await);
  }
  if let Err(err) = check_abort(exec_ctx.abort).and_then(|()| check_deadline(exec_ctx.budget)) {
    return Err(rollback_with_primary(txn, err).await);
  }
  match txn.commit_observed(exec_ctx.cancelled).await {
    Ok(outcome) => {
      exec_ctx
        .engine
        .record_txn_usage(&outcome.usage, exec_ctx.auth, outcome.commit_ts);
      if fence_armed && let Some(fence) = schema_fence {
        exec_ctx
          .engine
          .record_schema_fence_verified(&fence, now_instant());
      }
      Ok(Some(PointUpdateOutcome::one(true)))
    }
    Err(err)
      if is_fast_update_retryable(&err)
        || (expected_version.is_some()
          && fast.store.has_maintained_indexes()
          && matches!(err, StoreError::Kv(KvErr::AlreadyExists))) =>
    {
      txn.rollback().await.map_err(store_error_diag)?;
      Ok(None)
    }
    Err(err) => {
      if is_schema_fence_err(&err) {
        exec_ctx.stale_schema.set(true);
      }
      Err(rollback_with_primary(txn, store_error_diag(err)).await)
    }
  }
}

/// Executes a cached point update inside the statement transaction.
pub(crate) async fn execute_point_update_fast<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  ctx: &BridgeCtx<'_, B, P>,
  fast: &PointUpdateFastPlan,
  plan: &Rc<PlanIr>,
  param_li: &[OwnedDatum],
  explicit: bool,
  fence: FastCommit<'_>,
) -> PgResult<Option<PointUpdateOutcome>> {
  check_abort(ctx.abort)?;
  // A staged GUC write must reach the transaction before its commit, so the
  // generic path owns that ordering.
  if !ctx.guc_update_li.borrow().is_empty() {
    return Ok(None);
  }
  super::priv_check::check_one_table_priv(
    ctx.engine,
    ctx.auth,
    ctx.catalog.as_deref(),
    fast.store.meta(),
    PRIV_UPDATE | PRIV_SELECT,
    ctx.backend_pid,
  )?;
  let plan_ref = PlanIr::as_ref(plan);
  let effect = fast.needs_effect.then(|| Rc::clone(&ctx.effect));
  let slot = build_slot(fast.has_param, param_li, effect);
  let Some(handle_li) = extract_pk_point_handle_li(
    &plan_ref,
    &[fast.filter],
    fast.store.meta(),
    None,
    &slot,
    Some(ctx.stmt_now_micro),
  ) else {
    return Ok(None);
  };
  let [handle] = handle_li.as_slice() else {
    return Ok(None);
  };
  let exec_ctx = UpdateExecCtx {
    engine: ctx.engine,
    auth: ctx.auth,
    bridge: Some(ctx),
    stmt_now_micro: ctx.stmt_now_micro,
    budget: ctx.budget,
    lock_timeout_ms: ctx.lock_timeout_ms,
    abort: ctx.abort,
    effect: fast.needs_effect.then_some(ctx.effect.as_ref()),
    stale_schema: &ctx.stale_schema,
    cancelled: fence.cancelled,
  };
  if explicit {
    execute_update_locked(ctx, &exec_ctx, fast, &plan_ref, &slot, handle).await
  } else {
    execute_update_optimistic(&exec_ctx, fast, &plan_ref, &slot, handle, fence).await
  }
}
/// Locks the current row once and updates it inside an explicit transaction.
async fn execute_update_locked<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  ctx: &BridgeCtx<'_, B, P>,
  exec_ctx: &UpdateExecCtx<'_, '_, B, P>,
  fast: &PointUpdateFastPlan,
  plan_ref: &PlanRef<'_>,
  slot: &SlotValue,
  handle: &Handle,
) -> PgResult<Option<PointUpdateOutcome>> {
  let mut txn = ctx.txn.lease().map_err(store_error_diag)?;
  if !txn.isolation().is_read_committed() {
    return Ok(None);
  }
  let key = fast.store.row_key(handle);
  let keyspace_id = txn.keyspace_id();
  let Some(raw) = txn
    .get_for_update_row(&key, StoreLockStrength::Update, LockWait::Block)
    .await
    .map_err(store_error_diag)?
  else {
    return Ok(Some(PointUpdateOutcome::none(false)));
  };
  let aad = RowKeyAad::new(keyspace_id, &key);
  let row_val_li = fast
    .store
    .decode_projected(&raw, &fast.projection, aad)
    .map_err(store_error_diag)?;
  let Some(new_value_li) = apply_assignments(exec_ctx, fast, plan_ref, slot, row_val_li)? else {
    return Ok(Some(PointUpdateOutcome::none(false)));
  };
  mark_non_finite_numeric_if_needed(
    exec_ctx.engine,
    fast.store.meta(),
    &new_value_li,
    exec_ctx.budget,
  )
  .await?;
  apply_store_update(&fast.store, &mut txn, handle, &new_value_li, &raw)
    .await
    .map_err(store_error_diag)?;
  Ok(Some(PointUpdateOutcome::one(false)))
}
/// Reads without a lock, writes the row and commits with one-phase commit.
async fn execute_update_optimistic<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  exec_ctx: &UpdateExecCtx<'_, '_, B, P>,
  fast: &PointUpdateFastPlan,
  plan_ref: &PlanRef<'_>,
  slot: &SlotValue,
  handle: &Handle,
  fence: FastCommit<'_>,
) -> PgResult<Option<PointUpdateOutcome>> {
  let Some(ctx) = exec_ctx.bridge else {
    return Ok(None);
  };
  let mut txn = ctx.txn.lease().map_err(store_error_diag)?;
  if !txn.isolation().is_read_committed() {
    return Ok(None);
  }
  let key = fast.store.row_key(handle);
  let keyspace_id = txn.keyspace_id();
  let raw = match txn.get(&key).await {
    Ok(raw) => raw,
    Err(err) if is_fast_update_retryable(&err) => {
      txn.rollback().await.map_err(store_error_diag)?;
      drop(txn);
      return execute_update_pessimistic(
        exec_ctx,
        fast,
        plan_ref,
        slot,
        (handle, &key),
        fence.fence,
      )
      .await;
    }
    Err(err) => return Err(store_error_diag(err)),
  };
  let Some(raw) = raw else {
    return Ok(Some(PointUpdateOutcome::none(false)));
  };
  let Some(new_value_li) =
    prepare_optimistic_assignments(exec_ctx, fast, plan_ref, slot, (&key, &raw, keyspace_id))
      .await?
  else {
    return Ok(Some(PointUpdateOutcome::none(false)));
  };
  match finish_optimistic_update(
    exec_ctx,
    fast,
    &mut txn,
    (handle, &key, &new_value_li, &raw, None),
    fence,
  )
  .await?
  {
    Some(out) => Ok(Some(out)),
    None => {
      drop(txn);
      execute_update_pessimistic(exec_ctx, fast, plan_ref, slot, (handle, &key), fence.fence).await
    }
  }
}
/// Retries a conflicted autocommit update through a pessimistic lock.
pub(super) async fn execute_update_pessimistic<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  ctx: &UpdateExecCtx<'_, '_, B, P>,
  fast: &PointUpdateFastPlan,
  plan_ref: &PlanRef<'_>,
  slot: &SlotValue,
  row: (&Handle, &[u8]),
  schema_fence: Option<SchemaFence>,
) -> PgResult<Option<PointUpdateOutcome>> {
  let (handle, key) = row;
  let retry_budget = if ctx.budget.lock_deadline.is_none() && ctx.lock_timeout_ms != 0 {
    ctx
      .budget
      .with_lock_deadline(now_instant().checked_add(Duration::from_millis(ctx.lock_timeout_ms)))
  } else {
    ctx.budget
  };
  let mut backoff = AbortableBackoff::new(
    ExpBackoff::cas(),
    retry_budget.effective_deadline(),
    ctx.abort,
  );
  let mut attempt = 0u32;
  loop {
    check_abort(ctx.abort)?;
    if retry_budget.effective_deadline().is_some()
      && let Some(kind) = retry_budget.expired_kind_now()
    {
      return Err(pg_error(kind.sqlstate(), kind.message()));
    }
    let fence_armed =
      schema_fence.is_some_and(|fence| !ctx.engine.is_schema_fence_fresh(&fence, now_instant()));
    let mut txn = begin_fast_txn(ctx, retry_budget).await?;
    if fence_armed && let Some(fence) = schema_fence {
      txn.set_schema_fence(fence);
    }
    let raw = match txn
      .get_for_update_row(key, StoreLockStrength::Update, LockWait::Block)
      .await
    {
      Ok(Some(raw)) => raw,
      Ok(None) => {
        txn.rollback().await.map_err(store_error_diag)?;
        return Ok(Some(PointUpdateOutcome::none(true)));
      }
      Err(err) if is_fast_update_retryable(&err) && attempt < MAX_FAST_UPDATE_RETRY => {
        txn.rollback().await.map_err(store_error_diag)?;
        wait_fast_update_retry(&mut backoff, retry_budget).await?;
        attempt += 1;
        continue;
      }
      Err(err) => {
        return Err(rollback_with_primary(&mut txn, store_error_diag(err)).await);
      }
    };
    let aad = RowKeyAad::new(txn.keyspace_id(), key);
    let row_val_li = match fast.store.decode_projected(&raw, &fast.projection, aad) {
      Ok(row_val_li) => row_val_li,
      Err(err) => {
        return Err(rollback_with_primary(&mut txn, store_error_diag(err)).await);
      }
    };
    let new_value_li = match apply_assignments(ctx, fast, plan_ref, slot, row_val_li) {
      Ok(Some(new_value_li)) => new_value_li,
      Ok(None) => {
        txn.rollback().await.map_err(store_error_diag)?;
        return Ok(Some(PointUpdateOutcome::none(true)));
      }
      Err(err) => {
        return Err(rollback_with_primary(&mut txn, err).await);
      }
    };
    if let Err(err) =
      mark_non_finite_numeric_if_needed(ctx.engine, fast.store.meta(), &new_value_li, ctx.budget)
        .await
    {
      return Err(rollback_with_primary(&mut txn, err).await);
    }
    if let Err(err) = apply_store_update(&fast.store, &mut txn, handle, &new_value_li, &raw).await {
      if is_fast_update_retryable(&err) && attempt < MAX_FAST_UPDATE_RETRY {
        txn.rollback().await.map_err(store_error_diag)?;
        wait_fast_update_retry(&mut backoff, retry_budget).await?;
        attempt += 1;
        continue;
      }
      return Err(rollback_with_primary(&mut txn, store_error_diag(err)).await);
    }
    if let Err(err) = check_abort(ctx.abort).and_then(|()| check_deadline(ctx.budget)) {
      return Err(rollback_with_primary(&mut txn, err).await);
    }
    match txn.commit_observed(ctx.cancelled).await {
      Ok(outcome) => {
        ctx
          .engine
          .record_txn_usage(&outcome.usage, ctx.auth, outcome.commit_ts);
        if fence_armed && let Some(fence) = schema_fence {
          ctx
            .engine
            .record_schema_fence_verified(&fence, now_instant());
        }
        return Ok(Some(PointUpdateOutcome::one(true)));
      }
      Err(err) if is_fast_update_retryable(&err) && attempt < MAX_FAST_UPDATE_RETRY => {
        txn.rollback().await.map_err(store_error_diag)?;
        wait_fast_update_retry(&mut backoff, retry_budget).await?;
        attempt += 1;
        continue;
      }
      Err(err) => {
        if is_schema_fence_err(&err) {
          ctx.stale_schema.set(true);
        }
        return Err(rollback_with_primary(&mut txn, store_error_diag(err)).await);
      }
    }
  }
}
/// Starts a pessimistic transaction for fast point-update fallback.
async fn begin_fast_txn<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  ctx: &UpdateExecCtx<'_, '_, B, P>,
  budget: TimeoutBudget,
) -> PgResult<SqlTxn<B>> {
  let cfg = SqlTxnCfg::new()
    .with_keyspace_id(ctx.engine.store.keyspace.id())
    .with_budget(budget)
    .with_isolation(IsolationLevel::ReadCommitted)
    .with_lock_wait_ms(ctx.lock_timeout_ms)
    .with_rc_check_ts(ctx.engine.runtime.enable_rc_check_ts)
    .with_owner(Some(ctx.auth.principal_id.get()))
    .pessimistic();
  let mut txn = SqlTxn::begin(ctx.engine.backend.clone(), cfg)
    .await
    .map_err(store_error_diag)?;
  ctx.engine.attach_schema_validator(&mut txn);
  txn
    .pin_autocommit_snapshot()
    .await
    .map_err(store_error_diag)?;
  Ok(txn)
}
