//! Cached primary-key point read and point update fast paths.
//!
//! A point select or single-row update is fully described by the bound plan and
//! the catalog snapshot it was prepared against. Resolving the store and the
//! expression slots once lets a cache hit skip the splitter, the compiler and
//! the generic DML row pipeline.

use core::time::Duration;

use anydb_catalog::{GeneratedKind, SchemaFence};
use anydb_exec::predicate_holds_env;
use anydb_kv::KvError;
use anydb_pg_err::SQLSTATE_QUERY_CANCELED;
use anydb_plan::{CatalogView, StmtKind};
use anydb_store::{Error as StoreError, IsolationLevel, SqlTxnCfg};
use hio::time::sleep;

use super::{prelude::*, *};
use crate::sql::{
  diag::store_error_diag,
  dml::{coerce_for_column, validate_fast_update_row},
};

/// One decoded row as column-id/value pairs.
type RowValueLi = Vec<(ColId, OwnedDatum)>;

/// Pre-resolved executor metadata of a single-table primary-key point select.
///
/// The binder output of `SELECT ... WHERE pk = ...` is stable for the whole
/// catalog epoch, so the table store, the scan projection and the predicate
/// list are resolved once at prepare time. A cache hit then reads the row and
/// projects it without running the splitter, the compiler or a `PhysExec` tree.
pub(crate) struct PointSelectFastPlan {
  /// Store bound to the pinned table descriptor.
  pub store: TableStore,
  /// Scan and post-scan predicates, all of which must hold for the row.
  pub pred_li: Vec<ExprId>,
  /// Columns decoded from the stored row.
  pub projection: Vec<ColId>,
  /// Direct column expressions of the final projection, in output order.
  pub project_expr_li: Vec<ExprId>,
}

impl fmt::Debug for PointSelectFastPlan {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("PointSelectFastPlan")
      .field("table", &self.store.meta().name.as_str())
      .field("col_cnt", &self.projection.len())
      .finish_non_exhaustive()
  }
}

/// Pre-resolved executor metadata of a single-table primary-key point update.
///
/// The target table has no trigger, check constraint, generated column, GIN
/// index, foreign key, secondary index or partition, so a hit can update the
/// encoded row in place without the generic DML target scan.
pub(crate) struct PointUpdateFastPlan {
  /// Store bound to the pinned table descriptor.
  pub store: TableStore,
  /// Point predicate, including any residual conjuncts.
  pub filter: ExprId,
  /// Assignments in statement order.
  pub assignment_li: Vec<Assignment>,
  /// Projection slot of each assignment target.
  pub assign_slot_li: Vec<usize>,
  /// Columns decoded from and re-encoded into the stored row.
  pub projection: Vec<ColId>,
}

impl fmt::Debug for PointUpdateFastPlan {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("PointUpdateFastPlan")
      .field("table", &self.store.meta().name.as_str())
      .field("assignment_cnt", &self.assignment_li.len())
      .finish_non_exhaustive()
  }
}

/// Whether `expr` only uses operators a host-free evaluator can run.
fn plain_pred(ir: &ExprIr<'_>, expr: ExprId, depth: u32) -> bool {
  if depth > 64 {
    return false;
  }
  match ir.node(expr) {
    Some(
      ExprNode::Null
      | ExprNode::Bool(_)
      | ExprNode::Int1(_)
      | ExprNode::Uint1(_)
      | ExprNode::Int2(_)
      | ExprNode::Uint2(_)
      | ExprNode::Int4(_)
      | ExprNode::Uint4(_)
      | ExprNode::Int8(_)
      | ExprNode::Uint8(_)
      | ExprNode::Int128(_)
      | ExprNode::Uint128(_)
      | ExprNode::Float4(_)
      | ExprNode::Float8(_)
      | ExprNode::Text(_)
      | ExprNode::Bytea(_)
      | ExprNode::Uuid(_)
      | ExprNode::Column(_)
      | ExprNode::Param(_),
    ) => true,
    Some(ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg)) => {
      plain_pred(ir, *arg, depth.saturating_add(1))
    }
    Some(
      ExprNode::Binary { left, right, .. }
      | ExprNode::And(left, right)
      | ExprNode::Or(left, right)
      | ExprNode::IsDistinct { left, right, .. },
    ) => {
      plain_pred(ir, *left, depth.saturating_add(1))
        && plain_pred(ir, *right, depth.saturating_add(1))
    }
    _ => false,
  }
}

/// Whether every column reference of `expr` addresses the decoded row.
fn slots_within(ir: &ExprIr<'_>, expr: ExprId, col_cnt: usize, depth: u32) -> bool {
  if depth > 64 {
    return false;
  }
  match ir.node(expr) {
    Some(ExprNode::Column(slot)) => (*slot as usize) < col_cnt,
    Some(ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg)) => {
      slots_within(ir, *arg, col_cnt, depth.saturating_add(1))
    }
    Some(
      ExprNode::Binary { left, right, .. }
      | ExprNode::And(left, right)
      | ExprNode::Or(left, right)
      | ExprNode::IsDistinct { left, right, .. },
    ) => {
      slots_within(ir, *left, col_cnt, depth.saturating_add(1))
        && slots_within(ir, *right, col_cnt, depth.saturating_add(1))
    }
    _ => true,
  }
}

impl PointSelectFastPlan {
  /// Recognizes the single-table point-select shape and resolves its metadata.
  pub(crate) fn build(plan: &Rc<PlanIr>, catalog: &EmbedCatalog) -> Option<Rc<Self>> {
    if plan.stmt_kind() != StmtKind::Select
      || !plan.dml_cte_li.is_empty()
      || !plan.lock_li.is_empty()
      || !plan.rls_scan_li.is_empty()
      || !plan.recursive_cte_li.is_empty()
      || !plan.hierarchy_li.is_empty()
      || !plan.sequence_li.is_empty()
      || plan.node_li.len() != 3
    {
      return None;
    }
    let plan_ref = PlanIr::as_ref(plan);
    let PlanNode::Project {
      input: filter_id,
      item_li,
    } = plan.node(plan.root())?
    else {
      return None;
    };
    let PlanNode::Filter {
      input: scan_id,
      pred,
    } = plan.node(*filter_id)?
    else {
      return None;
    };
    let PlanNode::Scan(scan) = plan.node(*scan_id)? else {
      return None;
    };
    if !scan.sys_col_li.is_empty()
      || scan.tier_policy != TierPolicy::HOT_ONLY
      || super::gin::plan_has_tsvector_match(&plan_ref)
      || super::host::plan_uses_ext(&plan_ref)
    {
      return None;
    }
    let projection = extract_col_ref_li(&plan_ref, scan.col_li.clone()).ok()?;
    let item_li = plan
      .project_item_li
      .get(item_li.start as usize..item_li.end as usize)?;
    let mut project_expr_li = Vec::with_capacity(item_li.len());
    for item in item_li {
      // Restrict the projection to plain columns so expression semantics stay
      // with the generic compiler.
      if !matches!(plan_ref.expr.node(item.expr), Some(ExprNode::Column(_))) {
        return None;
      }
      project_expr_li.push(item.expr);
    }
    if project_expr_li.is_empty() {
      return None;
    }
    let mut pred_li = vec![*pred];
    if let Some(extra) = scan.filter {
      pred_li.push(extra);
    }
    // A function call could read session or cluster state that only the full
    // executor binds; keep those predicates on the generic path.
    if !pred_li
      .iter()
      .all(|expr| plain_pred(&plan_ref.expr, *expr, 0))
    {
      return None;
    }
    let col_cnt = projection.len();
    if !pred_li
      .iter()
      .all(|expr| slots_within(&plan_ref.expr, *expr, col_cnt, 0))
      || !project_expr_li
        .iter()
        .all(|expr| slots_within(&plan_ref.expr, *expr, col_cnt, 0))
    {
      return None;
    }
    let meta = &catalog.table_by_id(scan.table_id)?.meta;
    pk_col_li(meta)?;
    let store = TableStore::new(meta.clone(), handle_col(meta)).ok()?;
    Some(Rc::new(Self {
      store,
      pred_li,
      projection,
      project_expr_li,
    }))
  }
}

impl PointUpdateFastPlan {
  /// Recognizes the single-table point-update shape and resolves its metadata.
  pub(crate) fn build(
    plan: &Rc<PlanIr>,
    catalog: &EmbedCatalog,
    engine: &EngineCtx,
    auth: &SessionIdentity,
  ) -> Option<Rc<Self>> {
    if plan.stmt_kind() != StmtKind::Update
      || !plan.dml_cte_li.is_empty()
      || !plan.lock_li.is_empty()
      || !plan.rls_scan_li.is_empty()
      || !plan.recursive_cte_li.is_empty()
      || !plan.hierarchy_li.is_empty()
      || !plan.sequence_li.is_empty()
    {
      return None;
    }
    let plan_ref = PlanIr::as_ref(plan);
    let PlanNode::Update(update) = plan.node(plan.root())? else {
      return None;
    };
    if !update.from_plan_li.is_empty()
      || !update.returning_li.is_empty()
      || !update.fk_li.is_empty()
      || update.check.is_some()
      || update.assignment_li.is_empty()
    {
      return None;
    }
    let filter = update.filter?;
    let meta = &catalog.table_by_id(update.table_id)?.meta;
    let pk_li = pk_col_li(meta)?;
    let [pk_col] = pk_li else {
      return None;
    };
    // Secondary-index maintenance, generated columns, CHECK constraints,
    // triggers, GIN indexes, foreign keys and partitioning all have generic
    // paths with extra writes or validation this fast path cannot reproduce.
    if !meta.index_li.is_empty()
      || meta
        .column_li
        .iter()
        .any(|col| !col.dropped && col.attgenerated != GeneratedKind::None)
      || meta
        .constraint_li
        .iter()
        .any(|constraint| constraint.kind == ConstraintKind::Check)
      || engine.tier2.has_trigger(update.table_id.get())
      || engine.tier2.has_gin(update.table_id.get())
      || engine
        .tier2
        .is_partitioned(meta.tenant_id, meta.db_id, meta.name.as_str())
      || engine
        .dir
        .borrow()
        .table_by_id(auth.tenant_id, auth.db_id, update.table_id)
        .is_some_and(|table| !table.fk_li.is_empty())
    {
      return None;
    }
    let projection: Vec<ColId> = meta
      .column_li
      .iter()
      .filter(|col| !col.dropped)
      .map(|col| col.col_id)
      .collect();
    let assignment_li = assignment_li(&plan_ref, update.assignment_li.clone()).ok()?;
    let mut assign_slot_li = Vec::with_capacity(assignment_li.len());
    for assignment in &assignment_li {
      // Updating the primary key changes the row key, which needs the generic
      // delete/insert path.
      if assignment.col_id == *pk_col {
        return None;
      }
      let slot = projection
        .iter()
        .position(|col| *col == assignment.col_id)?;
      if !plain_pred(&plan_ref.expr, assignment.value, 0) {
        return None;
      }
      assign_slot_li.push(slot);
    }
    let col_cnt = projection.len();
    if !plain_pred(&plan_ref.expr, filter, 0)
      || !slots_within(&plan_ref.expr, filter, col_cnt, 0)
      || !assignment_li
        .iter()
        .all(|assignment| slots_within(&plan_ref.expr, assignment.value, col_cnt, 0))
    {
      return None;
    }
    let store = TableStore::new(meta.clone(), handle_col(meta)).ok()?;
    Some(Rc::new(Self {
      store,
      filter,
      assignment_li,
      assign_slot_li,
      projection,
    }))
  }
}

/// Outcome of one fast point update.
pub(crate) struct PointUpdateOutcome {
  /// Rows affected by the statement.
  pub affected_cnt: usize,
  /// Whether the fast path already committed the autocommit transaction.
  pub committed: bool,
}

/// Schema fence of one fast update and whether its transaction armed it.
#[derive(Clone, Copy)]
pub(crate) struct FastFence {
  /// Fence planned for the target table, if any.
  pub fence: Option<SchemaFence>,
  /// Whether the statement transaction armed `fence` before execution.
  pub armed: bool,
}

/// Maximum number of pessimistic retries after a retryable conflict.
const MAX_FAST_UPDATE_RETRY: u32 = 16;

/// Whether a failed fast update may be replayed against the latest row.
///
/// A serialization failure or a transaction-status mismatch means no write
/// reached storage, so a fresh pessimistic transaction can re-evaluate the
/// predicate after taking the row lock.
fn is_fast_update_retryable(err: &StoreError) -> bool {
  matches!(
    err,
    StoreError::Serialization(_)
      | StoreError::Kv(
        KvError::Conflict
          | KvError::KeyLocked(_)
          | KvError::Deadlock
          | KvError::CommitTsExpired
          | KvError::TxnNotFound
          | KvError::TxnLockNotFound
          | KvError::PrimaryMismatch
      )
  )
}

/// Bounded exponential backoff between two pessimistic attempts.
fn fast_update_backoff(attempt: u32) -> Duration {
  Duration::from_millis(1u64 << attempt.min(3))
}

/// Executes a cached point select, or returns `None` when its parameters do
/// not resolve to exactly one primary key.
pub(crate) async fn execute_point_select_fast(
  ctx: &BridgeCtx<'_>,
  fast: &PointSelectFastPlan,
  plan: &Rc<PlanIr>,
  param_li: &[OwnedDatum],
) -> PgResult<Option<Vec<DataRow>>> {
  let plan_ref = PlanIr::as_ref(plan);
  let slot = SlotValue {
    param_li: param_li.to_vec(),
    ..SlotValue::default()
  };
  let Some(handle_li) = extract_pk_point_handle_li(
    &plan_ref,
    &fast.pred_li,
    fast.store.meta(),
    Some(&fast.projection),
    &slot,
    Some(ctx.stmt_now_micro),
  ) else {
    return Ok(None);
  };
  let [handle] = handle_li.as_slice() else {
    return Ok(None);
  };
  let row = {
    let mut txn = ctx.txn.lock().await;
    fast
      .store
      .get_projected_row(&mut txn, handle, &fast.projection)
      .await
      .map_err(store_diag)?
  };
  let Some(row) = row else {
    return Ok(Some(Vec::new()));
  };
  let env: EvalEnv<'_, NoSysViewProvider> = EvalEnv {
    host: None,
    policy: dialect_policy::<PgDialect>(),
    now_micro: Some(ctx.stmt_now_micro),
    effect: None,
  };
  for pred in &fast.pred_li {
    if !predicate_holds_env(&plan_ref, *pred, &row, &slot, env).map_err(exec_diag)? {
      return Ok(Some(Vec::new()));
    }
  }
  let mut out = Vec::with_capacity(fast.project_expr_li.len());
  for expr in &fast.project_expr_li {
    out.push(eval_expr_env(&plan_ref, *expr, &row, &slot, env).map_err(exec_diag)?);
  }
  Ok(Some(vec![out]))
}

/// Executes a cached point update inside the statement transaction.
///
/// `explicit` selects the locking behaviour: an explicit transaction locks the
/// current row with `get_for_update`, while an autocommit statement first tries
/// an optimistic read plus one-phase commit and only falls back to a pessimistic
/// lock when that commit conflicts.
pub(crate) async fn execute_point_update_fast(
  ctx: &BridgeCtx<'_>,
  fast: &PointUpdateFastPlan,
  plan: &Rc<PlanIr>,
  param_li: &[OwnedDatum],
  explicit: bool,
  fence: FastFence,
) -> PgResult<Option<PointUpdateOutcome>> {
  if ctx.abort.is_aborted() {
    return Err(pg_error(
      SQLSTATE_QUERY_CANCELED,
      "canceling statement due to user request",
    ));
  }
  // A staged GUC write must reach the transaction before its commit, so the
  // generic path owns that ordering.
  if !ctx.guc_update_li.borrow().is_empty() {
    return Ok(None);
  }
  let plan_ref = PlanIr::as_ref(plan);
  let slot = SlotValue {
    param_li: param_li.to_vec(),
    ..SlotValue::default()
  };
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
  if explicit {
    execute_update_locked(ctx, fast, &plan_ref, &slot, handle).await
  } else {
    execute_update_optimistic(ctx, fast, &plan_ref, &slot, handle, fence).await
  }
}

/// Locks the current row once and updates it inside an explicit transaction.
async fn execute_update_locked(
  ctx: &BridgeCtx<'_>,
  fast: &PointUpdateFastPlan,
  plan_ref: &PlanRef<'_>,
  slot: &SlotValue,
  handle: &Handle,
) -> PgResult<Option<PointUpdateOutcome>> {
  let mut txn = ctx.txn.lock().await;
  if !txn.isolation().is_read_committed() {
    return Ok(None);
  }
  let key = fast.store.row_key(handle);
  let Some(raw) = txn
    .get_for_update(&key, StoreLockStrength::Update, LockWait::Block)
    .await
    .map_err(store_diag)?
  else {
    return Ok(Some(PointUpdateOutcome {
      affected_cnt: 0,
      committed: false,
    }));
  };
  let value_li = fast
    .store
    .decode(&raw, &fast.projection)
    .map_err(store_diag)?;
  let Some(new_value_li) = apply_assignments(ctx, fast, plan_ref, slot, value_li)? else {
    return Ok(Some(PointUpdateOutcome {
      affected_cnt: 0,
      committed: false,
    }));
  };
  fast
    .store
    .put_row(&mut txn, handle, &new_value_li)
    .map_err(store_diag)?;
  Ok(Some(PointUpdateOutcome {
    affected_cnt: 1,
    committed: false,
  }))
}

/// Reads without a lock, writes the row and commits with one-phase commit.
///
/// A retryable commit conflict means a concurrent transaction changed the row
/// after the snapshot, so the update is retried through a pessimistic lock that
/// re-evaluates the predicate against the latest committed row.
async fn execute_update_optimistic(
  ctx: &BridgeCtx<'_>,
  fast: &PointUpdateFastPlan,
  plan_ref: &PlanRef<'_>,
  slot: &SlotValue,
  handle: &Handle,
  fence: FastFence,
) -> PgResult<Option<PointUpdateOutcome>> {
  let FastFence {
    fence: schema_fence,
    armed: fence_armed,
  } = fence;
  let mut txn = ctx.txn.lock().await;
  if !txn.isolation().is_read_committed() {
    return Ok(None);
  }
  let value_li = match fast.store.get(&mut txn, handle, &fast.projection).await {
    Ok(value_li) => value_li,
    Err(err) if is_fast_update_retryable(&err) => {
      // A read conflict leaves no write behind; discard the snapshot and
      // replay against a fresh pessimistic transaction.
      let _ = txn.rollback().await;
      drop(txn);
      return execute_update_pessimistic(ctx, fast, plan_ref, slot, handle, schema_fence).await;
    }
    Err(err) => return Err(store_diag(err)),
  };
  let Some(value_li) = value_li else {
    return Ok(Some(PointUpdateOutcome {
      affected_cnt: 0,
      committed: false,
    }));
  };
  let Some(new_value_li) = apply_assignments(ctx, fast, plan_ref, slot, value_li)? else {
    return Ok(Some(PointUpdateOutcome {
      affected_cnt: 0,
      committed: false,
    }));
  };
  fast
    .store
    .put_row(&mut txn, handle, &new_value_li)
    .map_err(store_diag)?;
  match txn.commit().await {
    Ok(_) => {
      if fence_armed && let Some(fence) = schema_fence {
        ctx
          .engine
          .record_schema_fence_verified(&fence, Instant::now());
      }
      Ok(Some(PointUpdateOutcome {
        affected_cnt: 1,
        committed: true,
      }))
    }
    // A retryable conflict aborted this optimistic attempt without committing,
    // so the statement is safe to replay through a pessimistic lock. Other
    // errors (deadline or transport) keep their own diagnostic.
    Err(err) if is_fast_update_retryable(&err) => {
      let _ = txn.rollback().await;
      drop(txn);
      execute_update_pessimistic(ctx, fast, plan_ref, slot, handle, schema_fence).await
    }
    Err(err) => Err(store_error_diag(err)),
  }
}

/// Retries a conflicted autocommit update through a pessimistic lock.
///
/// Every attempt starts from a fresh Read Committed transaction, so the row
/// predicate is re-evaluated against the latest committed value and a retry
/// never duplicates or drops an update. Each failure rolls back before the
/// bounded backoff, so a hot-key conflict leaves no lock behind.
async fn execute_update_pessimistic(
  ctx: &BridgeCtx<'_>,
  fast: &PointUpdateFastPlan,
  plan_ref: &PlanRef<'_>,
  slot: &SlotValue,
  handle: &Handle,
  schema_fence: Option<SchemaFence>,
) -> PgResult<Option<PointUpdateOutcome>> {
  let key = fast.store.row_key(handle);
  let mut attempt = 0u32;
  loop {
    if ctx.abort.is_aborted() {
      return Err(pg_error(
        SQLSTATE_QUERY_CANCELED,
        "canceling statement due to user request",
      ));
    }
    if ctx.budget.effective_deadline().is_some()
      && let Some(kind) = ctx.budget.expired_kind(Instant::now())
    {
      return Err(pg_error(kind.sqlstate(), kind.message()));
    }
    // A fence verified within the lease is still authoritative; otherwise the
    // new transaction must verify the descriptor version at commit time.
    let fence_armed =
      schema_fence.is_some_and(|fence| !ctx.engine.is_schema_fence_fresh(&fence, Instant::now()));
    let mut txn = begin_fast_txn(ctx).await?;
    txn.set_budget(ctx.budget);
    txn.set_lock_wait_ms(ctx.lock_timeout_ms);
    if fence_armed && let Some(fence) = schema_fence {
      txn.set_schema_fence(fence);
    }
    let raw = match txn
      .get_for_update(&key, StoreLockStrength::Update, LockWait::Block)
      .await
    {
      Ok(Some(raw)) => raw,
      Ok(None) => {
        let _ = txn.rollback().await;
        return Ok(Some(PointUpdateOutcome {
          affected_cnt: 0,
          committed: true,
        }));
      }
      Err(err) if is_fast_update_retryable(&err) => {
        let _ = txn.rollback().await;
        if attempt < MAX_FAST_UPDATE_RETRY {
          sleep(fast_update_backoff(attempt)).await;
          attempt += 1;
          continue;
        }
        return Err(store_diag(err));
      }
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(store_diag(err));
      }
    };
    let value_li = match fast.store.decode(&raw, &fast.projection) {
      Ok(value_li) => value_li,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(store_diag(err));
      }
    };
    let new_value_li = match apply_assignments(ctx, fast, plan_ref, slot, value_li) {
      Ok(Some(new_value_li)) => new_value_li,
      Ok(None) => {
        let _ = txn.rollback().await;
        return Ok(Some(PointUpdateOutcome {
          affected_cnt: 0,
          committed: true,
        }));
      }
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err);
      }
    };
    if let Err(err) = fast.store.put_row(&mut txn, handle, &new_value_li) {
      let _ = txn.rollback().await;
      return Err(store_diag(err));
    }
    match txn.commit().await {
      Ok(_) => {
        if fence_armed && let Some(fence) = schema_fence {
          ctx
            .engine
            .record_schema_fence_verified(&fence, Instant::now());
        }
        return Ok(Some(PointUpdateOutcome {
          affected_cnt: 1,
          committed: true,
        }));
      }
      Err(err) if is_fast_update_retryable(&err) => {
        let _ = txn.rollback().await;
        if attempt < MAX_FAST_UPDATE_RETRY {
          sleep(fast_update_backoff(attempt)).await;
          attempt += 1;
          continue;
        }
        return Err(store_error_diag(err));
      }
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(store_error_diag(err));
      }
    }
  }
}

/// Starts a fresh pessimistic transaction for a conflict retry.
async fn begin_fast_txn(ctx: &BridgeCtx<'_>) -> PgResult<SqlTxn> {
  let cfg = SqlTxnCfg::new()
    .with_budget(ctx.budget)
    .with_isolation(IsolationLevel::ReadCommitted)
    .with_lock_wait_ms(ctx.lock_timeout_ms)
    .with_rc_check_ts(ctx.engine.enable_rc_check_ts)
    .pessimistic();
  match &ctx.engine.real_client {
    Some(client) => SqlTxn::begin_tikv(client.clone(), cfg)
      .await
      .map_err(store_diag),
    None => SqlTxn::begin_mock(ctx.engine.cluster.clone(), ctx.engine.keyspace.clone(), cfg)
      .await
      .map_err(store_diag),
  }
}

/// Evaluates the predicate and assignments against one decoded row.
///
/// Returns `None` when the predicate rejects the row. All assignments observe
/// the original row, matching PostgreSQL `SET` semantics.
fn apply_assignments(
  ctx: &BridgeCtx<'_>,
  fast: &PointUpdateFastPlan,
  plan_ref: &PlanRef<'_>,
  slot: &SlotValue,
  value_li: RowValueLi,
) -> PgResult<Option<RowValueLi>> {
  let eval_row: DataRow = value_li.iter().map(|(_, value)| value.clone()).collect();
  let env: EvalEnv<'_, NoSysViewProvider> = EvalEnv {
    host: None,
    policy: dialect_policy::<PgDialect>(),
    now_micro: Some(ctx.stmt_now_micro),
    effect: None,
  };
  if !predicate_holds_env(plan_ref, fast.filter, &eval_row, slot, env).map_err(exec_diag)? {
    return Ok(None);
  }
  let meta = fast.store.meta();
  let mut new_value_li = value_li;
  for (assignment, slot_idx) in fast.assignment_li.iter().zip(&fast.assign_slot_li) {
    let value =
      eval_expr_env(plan_ref, assignment.value, &eval_row, slot, env).map_err(exec_diag)?;
    let col_meta = meta
      .column(assignment.col_id)
      .ok_or_else(|| internal("assignment column is missing"))?;
    let coerced = coerce_for_column(col_meta, value)?;
    let cell = new_value_li
      .get_mut(*slot_idx)
      .ok_or_else(|| internal("assignment slot is out of bound"))?;
    cell.1 = coerced;
  }
  validate_fast_update_row(ctx, meta, &new_value_li)?;
  Ok(Some(new_value_li))
}
