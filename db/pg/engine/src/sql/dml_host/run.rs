//! Data-modifying statement dispatch over the shared `anydb_exec` operators.

use core::ops::Deref;
use std::rc::Rc;

use anydb_base::{IndexId, OwnedDatum};
use anydb_exec::{
  ConflictActionSpec, ConflictSpec, DataChunk, DataRow, DeleteExec, ExecContext, InsertCfg,
  InsertExec, MergeExec, PhysExec, Predicate, ReturningSpec, ScalarExpr, UpdateExec, ValuesExec,
  deferred_auto_id,
};
use anydb_plan::ir::CopyFormat;
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::TenantPlaneSpi;
use ihash::HashMap;

use super::*;
use crate::{
  engine::auto_id_key_for_column,
  sql::{
    ON_CONFLICT_DEFER_AUTOID,
    copy_stream::{CopyInSpec, CopyOutStream},
    dml_host::{
      host::EmbedDmlHost,
      mutate::{run_delete, run_merge, run_update},
    },
    exec_bridge::{PgQueryProvider, check_billing_privilege, exec_query_tracker},
  },
  static_rel::check_static_table_access,
};

/// Header of one `COPY TO STDOUT` stream.
#[derive(Debug, Clone)]
pub(crate) struct CopyOutPayload {
  pub binary: bool,
  pub col_format_li: Vec<FormatCode>,
}

/// One live `COPY TO STDOUT` stream and its wire header.
pub(crate) struct CopyOutPlan<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> {
  pub payload: CopyOutPayload,
  pub stream: CopyOutStream<B, P>,
}

/// Pending `COPY FROM STDIN` input stream.
#[derive(Debug, Clone)]
pub(crate) struct CopyInPayload {
  /// Target relation.
  pub table_id: TableId,
  /// Target columns in input order.
  pub col_li: Vec<ColId>,
  /// Types and parse options of those columns, in input order.
  pub col_ty_li: CopyInSpec,
  /// Descriptor version the target was resolved against.
  pub fence: anydb_catalog::SchemaFence,
  /// Number of input columns.
  pub col_cnt: usize,
}

/// Read-only wire flag derived from the payload's single copy config.
pub(crate) struct CopyInView {
  /// Whether the stream uses the binary `PGCOPY` wire format.
  pub binary: bool,
}

static BINARY_VIEW: CopyInView = CopyInView { binary: true };
static TEXT_VIEW: CopyInView = CopyInView { binary: false };

impl Deref for CopyInPayload {
  type Target = CopyInView;

  fn deref(&self) -> &CopyInView {
    if self.col_ty_li.config.format == CopyFormat::Binary {
      &BINARY_VIEW
    } else {
      &TEXT_VIEW
    }
  }
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> Default for DmlOut<B, P> {
  fn default() -> Self {
    Self {
      row_li: Vec::new(),
      affected_cnt: 0,
      tag: String::new(),
      auto_id_fetch_cnt: 0,
      copy_out: None,
      copy_in: None,
    }
  }
}

/// Mutable execution inputs of one DML or `COPY` plan node.
pub(crate) struct DmlExecCtx<'a, B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> {
  pub(crate) bridge: &'a BridgeCtx<'a, B, P>,
  pub(crate) plan: &'a PlanIr,
  /// Shared handle of `plan`, so operators bind expressions without cloning
  /// the whole [`PlanIr`] per statement.
  pub(crate) plan_rc: &'a Rc<PlanIr>,
  pub(crate) plan_ref: &'a PlanRef<'a>,
  /// Plan node of the DML statement being executed (top-level or CTE).
  pub(crate) root: PlanId,
  pub(crate) slot: &'a SlotValue,
  pub(crate) sys_host: Option<Rc<PgQueryHost<B, P>>>,
  pub(crate) param_li: &'a [OwnedDatum],
  pub(crate) cte_state: &'a CteStateMap,
}

/// Output of one DML or `COPY` execution.
pub(crate) struct DmlOut<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> {
  pub row_li: Vec<DataRow>,
  pub affected_cnt: usize,
  pub tag: String,
  pub auto_id_fetch_cnt: u64,
  pub copy_out: Option<CopyOutPlan<B, P>>,
  pub copy_in: Option<CopyInPayload>,
}

struct DmlRunReq<'a, B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> {
  bridge: &'a BridgeCtx<'a, B, P>,
  /// Shared plan handle; `plan` borrows from it, so no copy is ever made.
  plan_rc: &'a Rc<PlanIr>,
  root: PlanId,
  param_li: &'a [OwnedDatum],
  defer_autoid: bool,
}

/// Executes `INSERT`, `UPDATE`, `DELETE`, `MERGE`, or `COPY` plans.
pub(crate) async fn run_dml<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  bridge: &BridgeCtx<'_, B, P>,
  plan_rc: &Rc<PlanIr>,
  root: PlanId,
  param_li: &[OwnedDatum],
  defer_autoid: bool,
) -> PgResult<DmlOut<B, P>> {
  let empty = HashMap::default();
  run_dml_inner(
    DmlRunReq {
      bridge,
      plan_rc,
      root,
      param_li,
      defer_autoid,
    },
    &empty,
  )
  .await
}

/// Executes one DML plan node with materialized data-modifying CTE state.
pub(crate) async fn run_dml_cte<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  bridge: &BridgeCtx<'_, B, P>,
  plan_rc: &Rc<PlanIr>,
  root: PlanId,
  param_li: &[OwnedDatum],
  cte_state: &CteStateMap,
) -> PgResult<DmlOut<B, P>> {
  run_dml_inner(
    DmlRunReq {
      bridge,
      plan_rc,
      root,
      param_li,
      // A data-modifying CTE must honor the same session GUC as a top-level
      // statement; the bridge's GUC map mirrors the session value.
      defer_autoid: bridge.guc.get(ON_CONFLICT_DEFER_AUTOID).map_or(
        bridge.engine.runtime.on_conflict_defer_autoid,
        |value| {
          matches!(
            value.trim().to_ascii_lowercase().as_str(),
            "on" | "true" | "1" | "yes"
          )
        },
      ),
    },
    cte_state,
  )
  .await
}

async fn run_dml_inner<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  req: DmlRunReq<'_, B, P>,
  cte_state: &CteStateMap,
) -> PgResult<DmlOut<B, P>> {
  let DmlRunReq {
    bridge,
    plan_rc,
    root,
    param_li,
    defer_autoid,
  } = req;
  let plan: &PlanIr = plan_rc.as_ref();
  if root == plan.root() {
    check_billing_privilege(plan, bridge.auth)?;
    super::super::exec_bridge::check_plan_table_priv_with_transition(
      bridge.engine,
      bridge.auth,
      bridge.catalog.as_deref(),
      plan,
      bridge.transition_table_map.as_deref(),
      bridge.backend_pid,
    )?;
  }
  let Some(node) = plan.node(root).cloned() else {
    return Err(internal("plan node is missing"));
  };
  let mut local_cte = cte_state.clone();
  if root == plan.root() {
    for &(cte_plan, _) in &plan.dml_cte_li {
      if cte_plan == root {
        continue;
      }
      // This edge is recursive even when cold_stack inlines futures in release builds.
      let out = Box::pin(run_dml_cte(bridge, plan_rc, cte_plan, param_li, &local_cte)).await?;
      local_cte.insert(cte_plan, Rc::new(RefCell::new(Some(out.row_li))));
    }
  }
  let plan_ref = PlanIr::as_ref(plan);
  let slot = SlotValue {
    param_li: param_li.to_vec(),
    effect: Some(Rc::clone(&bridge.effect)),
    ..SlotValue::default()
  };
  let (sys_host, _spi_cache, _static_scans) =
    pinned(|| prepare_exec_host(bridge, &plan_ref, param_li)).await?;
  let ctx = DmlExecCtx {
    bridge,
    plan,
    plan_rc,
    plan_ref: &plan_ref,
    root,
    slot: &slot,
    sys_host,
    param_li,
    cte_state: &local_cte,
  };
  if bridge.engine.store.split_system
    && !matches!(&node, PlanNode::Copy(copy) if !copy.from_stdin)
    && let Some(id) = dml_target_table_id(&node)
    && bridge
      .txn
      .lease()
      .map_err(store_error_diag)?
      .conflicts_with_write(bridge.engine.static_schema(id).is_some())
  {
    return Err(pg_error(
      SQLSTATE_ACTIVE_SQL_TRANSACTION,
      "cannot write both data and system backends in one transaction",
    ));
  }
  if let Some(table_id) = dml_target_table_id(&node)
    && let Some(schema) = bridge.engine.static_schema(table_id)
  {
    let writes = !matches!(&node, PlanNode::Copy(copy) if !copy.from_stdin);
    check_static_table_access(schema, bridge.auth, writes)?;
  }
  // Every executed target table, including a data-modifying CTE target, pins
  // its descriptor version so a concurrent online DDL rejects the commit.
  if let Some(table_id) = dml_target_table_id(&node) {
    let table = bridge.table_meta(table_id)?;
    // `KvHnswIndex` writes graph nodes outside the `SqlTxn`, so a rollback
    // could not undo them. Reject the write instead of leaving the graph
    // inconsistent with the base table. `COPY ... TO STDOUT` only reads.
    let writes = !matches!(&node, PlanNode::Copy(copy) if !copy.from_stdin);
    if writes && bridge.explicit_txn && bridge.engine.tier2.has_hnsw(table_id.get()) {
      return Err(pg_error(
        SQLSTATE_ACTIVE_SQL_TRANSACTION,
        "DML on a table with an HNSW index cannot run inside a transaction block",
      ));
    }
    let mut txn = bridge.txn.lease().map_err(store_error_diag)?;
    txn.set_schema_fence(SchemaFence::from_meta(&table));
  }
  match node {
    PlanNode::Insert(insert) => pinned(|| run_insert(ctx, &insert, defer_autoid)).await,
    PlanNode::Update(update) => pinned(|| run_update(ctx, &update)).await,
    PlanNode::Delete(delete) => pinned(|| run_delete(ctx, &delete)).await,
    PlanNode::Merge(merge) => pinned(|| run_merge(ctx, &merge)).await,
    PlanNode::Copy(copy) => pinned(|| run_copy(&ctx, &copy)).await,
    _ => Err(internal("unexpected DML node")),
  }
}

/// Target table of one data-modifying plan node, when it names one.
pub(crate) fn dml_target_table_id(node: &PlanNode) -> Option<TableId> {
  match node {
    PlanNode::Insert(item) => Some(item.table_id),
    PlanNode::Update(item) => Some(item.table_id),
    PlanNode::Delete(item) => Some(item.table_id),
    PlanNode::Merge(item) => Some(item.table_id),
    PlanNode::Copy(item) => item.table_id,
    _ => None,
  }
}

/// Builds a bound scalar expression over `plan`.
pub(super) fn bound_expr(plan: &Rc<PlanIr>, expr: ExprId, slot: &SlotValue) -> ScalarExpr {
  ScalarExpr::Bound(Box::new(anydb_exec::BoundScalar {
    plan: Rc::clone(plan),
    expr,
    slot: Rc::new(slot.clone()),
  }))
}

/// Builds a bound predicate over `plan`.
pub(super) fn bound_pred(plan: &Rc<PlanIr>, expr: ExprId, slot: &SlotValue) -> Predicate {
  Predicate::Bound(bound_expr(plan, expr, slot))
}

/// Builds the evaluation-only execution context used by one DML operator.
pub(super) fn exec_context<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  bridge: &BridgeCtx<'_, B, P>,
  sys_host: Option<&Rc<PgQueryHost<B, P>>>,
) -> ExecContext<PgDialect, PgQueryProvider<B, P>, B> {
  let work_mem = bridge.engine.runtime.work_mem.max(MIN_WORK_MEM);
  let mut ctx = ExecContext::<PgDialect, PgQueryProvider<B, P>, B>::new_in(bridge.budget)
    .with_abort(bridge.abort.clone())
    .with_effect(Rc::clone(&bridge.effect))
    .with_work_mem(work_mem)
    .with_spill_work_mem(work_mem)
    .with_spill_dir(bridge.engine.spill_dir().to_path_buf())
    .with_query_tracker(exec_query_tracker(work_mem));
  ctx.now_micro = bridge.stmt_now_micro;
  if let Some(host) = sys_host {
    ctx = ctx.with_sys_host(Rc::clone(host));
  }
  ctx
}

/// Pulls one operator to completion through an explicit host.
pub(super) async fn pull_exec<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
  H: anydb_exec::DmlHostSpi<B>,
>(
  exec: &mut impl PullHost<B, P>,
  host: &mut H,
  ctx: &mut ExecContext<PgDialect, PgQueryProvider<B, P>, B>,
) -> PgResult<Vec<DataRow>> {
  let chunk = exec.pull(host, ctx).await.map_err(exec_diag)?;
  Ok(chunk.map(|chunk| chunk_row_li(&chunk)).unwrap_or_default())
}

/// Materializes one returned batch as rows for the DML host.
fn chunk_row_li(chunk: &DataChunk) -> Vec<DataRow> {
  let mut row_li = Vec::with_capacity(chunk.row_len());
  for row in 0..chunk.row_len() {
    let mut value_li = Vec::with_capacity(chunk.col_len());
    for col in 0..chunk.col_len() {
      value_li.push(chunk.owned(row, col).unwrap_or(OwnedDatum::Null));
    }
    row_li.push(value_li);
  }
  row_li
}

/// One operator that can be pulled with an explicit host.
pub(super) trait PullHost<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> {
  async fn pull<H: anydb_exec::DmlHostSpi<B>>(
    &mut self,
    host: &mut H,
    ctx: &mut ExecContext<PgDialect, PgQueryProvider<B, P>, B>,
  ) -> anydb_exec::Result<Option<anydb_exec::DataChunk>>;
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> PullHost<B, P> for InsertExec<B> {
  async fn pull<H: anydb_exec::DmlHostSpi<B>>(
    &mut self,
    host: &mut H,
    ctx: &mut ExecContext<PgDialect, PgQueryProvider<B, P>, B>,
  ) -> anydb_exec::Result<Option<anydb_exec::DataChunk>> {
    self.next_chunk_with_host(ctx, host).await
  }
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> PullHost<B, P> for UpdateExec<B> {
  async fn pull<H: anydb_exec::DmlHostSpi<B>>(
    &mut self,
    host: &mut H,
    ctx: &mut ExecContext<PgDialect, PgQueryProvider<B, P>, B>,
  ) -> anydb_exec::Result<Option<anydb_exec::DataChunk>> {
    self.next_chunk_with_host(ctx, host).await
  }
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> PullHost<B, P> for DeleteExec<B> {
  async fn pull<H: anydb_exec::DmlHostSpi<B>>(
    &mut self,
    host: &mut H,
    ctx: &mut ExecContext<PgDialect, PgQueryProvider<B, P>, B>,
  ) -> anydb_exec::Result<Option<anydb_exec::DataChunk>> {
    self.next_chunk_with_host(ctx, host).await
  }
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> PullHost<B, P> for MergeExec<B> {
  async fn pull<H: anydb_exec::DmlHostSpi<B>>(
    &mut self,
    host: &mut H,
    ctx: &mut ExecContext<PgDialect, PgQueryProvider<B, P>, B>,
  ) -> anydb_exec::Result<Option<anydb_exec::DataChunk>> {
    self.next_chunk_with_host(ctx, host).await
  }
}

/// Output width of one `RETURNING` projection.
pub(super) fn returning_out_ty<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  ctx: &DmlExecCtx<'_, B, P>,
  range: Range<u32>,
) -> PgResult<Vec<SqlType>> {
  let cnt = expr_ref_li(ctx.plan_ref, range)?.len();
  Ok(vec![SqlType::Unknown; cnt])
}

/// Builds a `VALUES` operator over already materialized rows.
pub(super) fn values_exec<B: KvStore + Clone + 'static>(
  out_ty: Vec<SqlType>,
  row_li: Vec<DataRow>,
) -> Box<PhysExec<B>> {
  Box::new(PhysExec::Values(ValuesExec::new(out_ty, row_li)))
}

/// Column types of one projected row.
pub(super) fn input_type_li(meta: &TableMeta, projection: &[ColId]) -> Vec<SqlType> {
  projection
    .iter()
    .map(|col| {
      meta
        .column(*col)
        .map_or(SqlType::Unknown, |column| column.pg_type)
    })
    .collect()
}

/// Builds the `RETURNING` projection of one statement.
pub(super) fn returning_spec<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  ctx: &DmlExecCtx<'_, B, P>,
  plan: &Rc<PlanIr>,
  range: Range<u32>,
  old_new: Option<&ReturningOldNew>,
  sys_col_li: &[SystemColumn],
  slot: &SlotValue,
) -> PgResult<ReturningSpec> {
  let expr_li = expr_ref_li(ctx.plan_ref, range)?;
  Ok(ReturningSpec {
    item_li: expr_li
      .into_iter()
      .map(|expr| bound_expr(plan, expr, slot))
      .collect(),
    old_new: old_new.is_some_and(|cfg| cfg.explicit),
    returning_into_li: Vec::new(),
    sys_col_li: sys_col_li.to_vec(),
  })
}

/// Builds the `ON CONFLICT` specification of one insert plan.
type ConflictParts = (ConflictSpec, Vec<ColId>, Vec<IndexId>);

fn conflict_spec<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  ctx: &DmlExecCtx<'_, B, P>,
  plan: &Rc<PlanIr>,
  full: &[ColId],
  conflict: &anydb_plan::OnConflictPlan,
  slot: &SlotValue,
) -> PgResult<ConflictParts> {
  let action = match &conflict.action {
    ConflictAction::Nothing => ConflictActionSpec::Nothing,
    ConflictAction::Update {
      set_li,
      where_clause,
    } => {
      let assignment_li = assignment_li(ctx.plan_ref, set_li.clone())?;
      let set_li = assignment_li
        .into_iter()
        .filter_map(|assignment| {
          let position = full.iter().position(|col| *col == assignment.col_id)?;
          Some((position, bound_expr(plan, assignment.value, slot)))
        })
        .collect();
      ConflictActionSpec::Update {
        set_li,
        where_clause: where_clause.map(|expr| bound_pred(plan, expr, slot)),
      }
    }
    ConflictAction::Select {
      lock_mode,
      where_clause,
    } => ConflictActionSpec::Select {
      lock: *lock_mode,
      where_clause: where_clause.map(|expr| bound_pred(plan, expr, slot)),
    },
  };
  Ok((
    ConflictSpec {
      action,
      using_filter: conflict
        .using_filter
        .map(|expr| bound_pred(plan, expr, slot)),
      check: conflict.check.map(|expr| bound_pred(plan, expr, slot)),
      skip_unchanged_update: false,
      allow_repeat_update: false,
    },
    col_ref_li(ctx.plan_ref, conflict.target_li.clone())?,
    conflict.arbiter_index_li.clone(),
  ))
}

/// Builds the deferred identity descriptor of one table.
pub(super) fn deferred_identity<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  bridge: &BridgeCtx<'_, B, P>,
  table: &TableMeta,
  full: &[ColId],
  defer_autoid: bool,
) -> PgResult<Option<anydb_exec::DeferredAutoId<B>>> {
  let Some(col) = table.identity_col else {
    return Ok(None);
  };
  let Some(position) = full.iter().position(|item| *item == col) else {
    return Ok(None);
  };
  let (key, kind) =
    auto_id_key_for_column(table, col).map_err(|err| pg_error("XX000", err.to_string()))?;
  let column = table
    .column(col)
    .ok_or_else(|| internal("identity column is missing from the table"))?;
  Ok(Some(
    deferred_auto_id(
      Rc::clone(&bridge.engine.catalog.auto_id),
      key,
      kind,
      position,
      defer_autoid,
    )
    .with_sql_type(column.pg_type),
  ))
}

/// Reserves `cnt` synthetic row handles for a primary-key-less write.
pub(super) async fn reserve_row_id_li<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  bridge: &BridgeCtx<'_, B, P>,
  table: &TableMeta,
  cnt: usize,
) -> PgResult<Vec<i64>> {
  let mut out = Vec::with_capacity(cnt);
  for _ in 0..cnt {
    out.push(
      bridge
        .engine
        .alloc_row_id(table.org_id, table.db_id, bridge.budget)
        .await
        .map_err(error_diag)?,
    );
  }
  Ok(out)
}

/// Converts one PL/pgSQL expression failure into its PostgreSQL diagnostic.
pub(crate) fn pl_diag_err(err: anydb_pg_plpgsql::Error) -> Box<PgDiag> {
  tier2_diag(Tier2Error::from_pl(err))
}

/// Converts a Tier-2 host/trigger failure into its diagnostic while keeping SQLSTATE.
pub(super) fn tier2_diag(err: Tier2Error) -> Box<PgDiag> {
  Box::new(err.to_diag())
}

include!("run_insert.rs");
