//! Streaming `KvRelEngine` scanner for native `anydb.*` static control-plane tables.

use core::ops::Range;
use std::{collections::VecDeque, rc::Rc};

use anydb_base::{ColId, OwnedDatum, TableId};
use anydb_exec::{
  ChunkRowsExec, DEFAULT_CHUNK_ROW_CNT, DataRow, Error as ExecError, EvalEnv, Result as ExecResult,
  SlotValue, SysViewError, eval_expr_env,
};
use anydb_expr::{BinaryOp, ExprId, ExprNode};
use anydb_pg_err::SQLSTATE_INTERNAL_ERROR;
use anydb_pg_proto::PgResult;
use anydb_plan::{PlanNode, PlanRef, SystemColumn};
use anydb_rel_sys::TenantChildRow;
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{RelRow, ShardKey, StaticTable, TableSchema};
use anydb_spi_tenant::{TenantPlaneSpi, sys_table_id};
use anydb_spi_type::{ColId as SpiColId, RowScratch, SqlType, TableId as SpiTableId, TenantId};
use anydb_sql_dialect::NoSysView;
use anydb_store::{KvRelTable, SqlTxn, SqlTxnHandle};
use ihash::{HashMap, HashSet};

use super::{
  CRON_JOB_VIEW_ID, CRON_RUN_DETAILS_VIEW_ID, check_static_table_access, decode_projected_row_at,
  is_mail_view_id, is_root_admin, spi_datum_to_base,
};
use crate::{
  engine::{EmbedCatalog, EngineCtx},
  sql::exec_bridge::BridgeCtx,
};

/// Collects every static `TableId` (`<= TableId::STATIC_MAX`) referenced directly
/// or through a view (such as `cron.job` / `cron.job_run_details`) in `plan`.
pub(crate) fn collect_static_scan_targets(
  plan: &PlanRef<'_>,
  catalog: Option<&EmbedCatalog>,
  schema_li: &[&'static TableSchema],
) -> Vec<TableId> {
  let mut out = Vec::new();
  for node in plan.node_li {
    match node {
      PlanNode::Scan(scan) if scan.table_id.get() <= SpiTableId::STATIC_MAX => {
        if !out.contains(&scan.table_id) {
          out.push(scan.table_id);
        }
      }
      PlanNode::ViewScan(view) => {
        if view.view_id == CRON_JOB_VIEW_ID {
          push_tid(&mut out, TableId::new(sys_table_id::CRON_JOB.get()));
        } else if view.view_id == CRON_RUN_DETAILS_VIEW_ID {
          push_tid(&mut out, TableId::new(sys_table_id::CRON_RUN.get()));
        } else if is_mail_view_id(view.view_id) {
          // Mail views enforce CAP_TENANT_ADMIN in mail_scan.
        } else if let Some(cat) = catalog
          && let Some(entry) = cat.view_li.iter().find(|v| v.view_id == view.view_id)
        {
          let lower = entry.name.to_ascii_lowercase();
          for &schema in schema_li {
            let tid = TableId::new(schema.table_id.get());
            if !out.contains(&tid) && lower.contains(schema.name) {
              out.push(tid);
            }
          }
          // Conservative fallback when a user view references any static `anydb.*` table.
          if !schema_li.is_empty() && entry.view_id >= 16_384 {
            for &schema in schema_li {
              push_tid(&mut out, TableId::new(schema.table_id.get()));
            }
          }
        }
      }
      _ => {}
    }
  }
  out
}

fn push_tid(out: &mut Vec<TableId>, tid: TableId) {
  if !out.contains(&tid) {
    out.push(tid);
  }
}

fn unwrap_col_slot(plan: &PlanRef<'_>, mut expr: ExprId) -> Option<u32> {
  for _ in 0..8 {
    match plan.expr.node(expr)? {
      ExprNode::Column(slot) => return Some(*slot),
      ExprNode::Cast { arg, .. } => expr = *arg,
      _ => return None,
    }
  }
  None
}

fn unwrap_const_u64(
  plan: &PlanRef<'_>,
  expr: ExprId,
  slot: &SlotValue,
  now_micro: i64,
) -> Option<u64> {
  let mut env = EvalEnv::<NoSysView>::pg();
  env.now_micro = Some(now_micro);
  if let Ok(datum) = eval_expr_env(plan, expr, &[], slot, env) {
    match datum {
      OwnedDatum::Uint1(v) => return Some(u64::from(v)),
      OwnedDatum::Uint2(v) => return Some(u64::from(v)),
      OwnedDatum::Uint4(v) => return Some(u64::from(v)),
      OwnedDatum::Uint8(v) => return Some(v),
      OwnedDatum::Uint128(v) => return u64::try_from(v.get()).ok(),
      OwnedDatum::Int1(v) => return u64::try_from(v).ok(),
      OwnedDatum::Int2(v) => return u64::try_from(v).ok(),
      OwnedDatum::Int4(v) => return u64::try_from(v).ok(),
      OwnedDatum::Int8(v) => return u64::try_from(v).ok(),
      OwnedDatum::Int128(v) => return u64::try_from(v.get()).ok(),
      OwnedDatum::Numeric(v) => return v.to_string().parse::<u64>().ok(),
      _ => {}
    }
  }
  let mut cur = expr;
  for _ in 0..8 {
    match plan.expr.node(cur)? {
      ExprNode::Uint1(v) => return Some(u64::from(*v)),
      ExprNode::Uint2(v) => return Some(u64::from(*v)),
      ExprNode::Uint4(v) => return Some(u64::from(*v)),
      ExprNode::Uint8(v) => return Some(*v),
      ExprNode::Uint128(v) => return u64::try_from(v.get()).ok(),
      ExprNode::Int1(v) => return u64::try_from(*v).ok(),
      ExprNode::Int2(v) => return u64::try_from(*v).ok(),
      ExprNode::Int4(v) => return u64::try_from(*v).ok(),
      ExprNode::Int8(v) => return u64::try_from(*v).ok(),
      ExprNode::Int128(v) => return u64::try_from(v.get()).ok(),
      ExprNode::Text(s) => return s.parse::<u64>().ok(),
      ExprNode::Cast { arg, .. } => cur = *arg,
      _ => return None,
    }
  }
  None
}

fn resolve_scan_slot_col(
  plan: &PlanRef<'_>,
  scan_idx: usize,
  scan_cols: Range<u32>,
  mut node_idx: usize,
  mut slot: u32,
) -> Option<ColId> {
  for _ in 0..16 {
    if node_idx == scan_idx {
      return plan
        .col_ref_li
        .get(scan_cols.start as usize + slot as usize)
        .copied();
    }
    match plan.node_li.get(node_idx)? {
      PlanNode::Filter { input, .. }
      | PlanNode::Limit { input, .. }
      | PlanNode::Distinct { input, .. }
      | PlanNode::Sort { input, .. } => {
        node_idx = input.0 as usize;
      }
      PlanNode::Project { input, item_li } => {
        let item = plan
          .project_item_li
          .get(item_li.start as usize + slot as usize)?;
        slot = unwrap_col_slot(plan, item.expr)?;
        node_idx = input.0 as usize;
      }
      _ => return None,
    }
  }
  None
}

struct ScanEqCtx<'a> {
  plan: &'a PlanRef<'a>,
  scan_idx: usize,
  scan_cols: Range<u32>,
  slot_ctx: &'a SlotValue,
  now_micro: i64,
}

fn collect_eq_u64(
  ctx: &ScanEqCtx<'_>,
  input_idx: usize,
  expr: ExprId,
  eq_map: &mut HashMap<ColId, u64>,
) {
  match ctx.plan.expr.node(expr) {
    Some(ExprNode::And(lhs, rhs)) => {
      collect_eq_u64(ctx, input_idx, *lhs, eq_map);
      collect_eq_u64(ctx, input_idx, *rhs, eq_map);
    }
    Some(ExprNode::Binary {
      op: BinaryOp::Eq,
      left,
      right,
    }) => {
      let pair = if let Some(slot) = unwrap_col_slot(ctx.plan, *left) {
        unwrap_const_u64(ctx.plan, *right, ctx.slot_ctx, ctx.now_micro).map(|val| (slot, val))
      } else if let Some(slot) = unwrap_col_slot(ctx.plan, *right) {
        unwrap_const_u64(ctx.plan, *left, ctx.slot_ctx, ctx.now_micro).map(|val| (slot, val))
      } else {
        None
      };
      if let Some((slot, val)) = pair
        && let Some(cid) = resolve_scan_slot_col(
          ctx.plan,
          ctx.scan_idx,
          ctx.scan_cols.clone(),
          input_idx,
          slot,
        )
      {
        eq_map.entry(cid).or_insert(val);
      }
    }
    _ => {}
  }
}

fn push_shard_eq_hint(
  plan: &PlanRef<'_>,
  table_id: TableId,
  schema: &TableSchema,
  slot_ctx: &SlotValue,
  now_micro: i64,
) -> Option<u64> {
  let shard_col_id = ColId::new(schema.shard_by.first().copied()?.get());
  let mut matched_scan = None;
  for (idx, node) in plan.node_li.iter().enumerate() {
    match node {
      PlanNode::Scan(scan) if scan.table_id == table_id => {
        if matched_scan.is_some() {
          return None;
        }
        matched_scan = Some((idx, scan.as_ref()));
      }
      PlanNode::ViewScan(_) => return None,
      _ => {}
    }
  }
  let (scan_idx, scan) = matched_scan?;
  let ctx = ScanEqCtx {
    plan,
    scan_idx,
    scan_cols: scan.col_li.clone(),
    slot_ctx,
    now_micro,
  };
  let mut eq_map = HashMap::default();
  if let Some(pred) = scan.filter {
    collect_eq_u64(&ctx, scan_idx, pred, &mut eq_map);
  }
  for node in plan.node_li {
    if let PlanNode::Filter { input, pred } = node {
      collect_eq_u64(&ctx, input.0 as usize, *pred, &mut eq_map);
    }
  }
  eq_map.get(&shard_col_id).copied()
}

#[derive(Clone, Copy)]
enum Scope {
  Empty,
  Global,
  Tenant(u64),
  Subtree { root: u64, target: Option<u64> },
}

/// Request for a static-table cursor constrained to `[start, stop)` handles.
pub(crate) struct BoundedScanReq {
  pub schema: &'static TableSchema,
  pub projection: Vec<ColId>,
  pub sys_col_li: Vec<SystemColumn>,
  pub out_ty: Vec<SqlType>,
  pub start: Vec<u8>,
  pub stop: Option<Vec<u8>>,
}

/// Shares one snapshot across the statement, including self-joins and rescans.
/// Every cursor borrows the SQL transaction. Only the session may finish it.
pub(crate) struct StaticScanMap<B: KvStore, P: TenantPlaneSpi + 'static> {
  txn: SqlTxnHandle<B>,
  engine: Rc<EngineCtx<B, P>>,
  scope: HashMap<TableId, Scope>,
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> StaticScanMap<B, P> {
  pub(crate) fn scan(
    self: &Rc<Self>,
    schema: &'static TableSchema,
    projection: Vec<ColId>,
    sys_col_li: Vec<SystemColumn>,
    out_ty: Vec<SqlType>,
  ) -> ExecResult<ChunkRowsExec> {
    self.scan_bounded(BoundedScanReq {
      schema,
      projection,
      sys_col_li,
      out_ty,
      start: Vec::new(),
      stop: None,
    })
  }

  /// Builds a static-table cursor constrained to `[start, stop)` handles.
  pub(crate) fn scan_bounded(self: &Rc<Self>, req: BoundedScanReq) -> ExecResult<ChunkRowsExec> {
    let BoundedScanReq {
      schema,
      projection,
      sys_col_li,
      out_ty,
      start,
      stop,
    } = req;
    let scope = *self
      .scope
      .get(&TableId::new(schema.table_id.get()))
      .ok_or(ExecError::Invalid("unplanned static table scan"))?;
    let projection: Vec<_> = projection
      .into_iter()
      .map(|cid| SpiColId::new(cid.get()))
      .collect();
    if projection.iter().any(|&cid| schema.is_hidden(cid)) {
      return Err(ExecError::Invalid("attempted read of hidden column"));
    }
    let cursor = StaticCursor {
      plan: Rc::clone(self),
      table: self
        .engine
        .rel_catalog()
        .table_handle(schema.table_id)
        .map_err(scan_error)?,
      schema,
      scope,
      shard: ShardCursor::new(scope),
      initial_start: start.clone(),
      start,
      stop,
      scratch: RowScratch::new(),
      projection,
      sys_col_li,
      row_seq: 1,
    };
    Ok(ChunkRowsExec::new_async(
      out_ty,
      cursor,
      StaticCursor::pull,
      StaticCursor::reset,
    ))
  }
}

/// Resolve visibility before the executor starts. No data or directory rows
/// are read until a leaf is pulled.
pub(crate) async fn prepare_static_scans<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  ctx: &BridgeCtx<'_, B, P>,
  plan: &PlanRef<'_>,
  param_li: &[OwnedDatum],
) -> PgResult<Option<StaticScanMap<B, P>>> {
  let static_li = ctx.engine.static_schemas();
  let targets = collect_static_scan_targets(plan, ctx.catalog.as_deref(), &static_li);
  if targets.is_empty() {
    let has_mail_view = plan
      .node_li
      .iter()
      .any(|node| matches!(node, PlanNode::ViewScan(v) if is_mail_view_id(v.view_id)));
    if has_mail_view {
      super::open_system_snapshot(ctx).await?;
    }
    return Ok(None);
  }
  let mut scope = HashMap::default();
  let slot_ctx = SlotValue {
    param_li: param_li.to_vec(),
    ..SlotValue::default()
  };
  let tid = ctx.auth.tenant_id.get();
  for table_id in targets {
    let Some(schema) = ctx.engine.static_schema(table_id) else {
      continue;
    };
    check_static_table_access(schema, ctx.auth, false)?;
    let target = push_shard_eq_hint(plan, table_id, schema, &slot_ctx, ctx.stmt_now_micro);
    let can_scan_children =
      schema.table_id == sys_table_id::TENANT && (ctx.auth.is_superuser || ctx.auth.is_system);
    let visibility = if schema.shard_by.is_empty() {
      Scope::Global
    } else if let Some(id) = target {
      if is_root_admin(ctx.auth) || id == tid {
        Scope::Tenant(id)
      } else if can_scan_children {
        Scope::Subtree { root: tid, target }
      } else {
        Scope::Empty
      }
    } else if is_root_admin(ctx.auth) || can_scan_children {
      Scope::Subtree {
        root: tid,
        target: None,
      }
    } else {
      Scope::Tenant(tid)
    };
    scope.insert(table_id, visibility);
  }
  super::open_system_snapshot(ctx).await?;
  Ok(Some(StaticScanMap {
    txn: ctx.txn.clone(),
    engine: Rc::clone(&ctx.engine_rc),
    scope,
  }))
}

fn scan_error(err: impl ToString) -> ExecError {
  ExecError::SysView(Box::new(SysViewError {
    sqlstate: SQLSTATE_INTERNAL_ERROR,
    message: err.to_string().into_boxed_str(),
  }))
}

struct StaticCursor<B: KvStore, P: TenantPlaneSpi + 'static> {
  plan: Rc<StaticScanMap<B, P>>,
  table: KvRelTable,
  schema: &'static TableSchema,
  scope: Scope,
  shard: ShardCursor,
  initial_start: Vec<u8>,
  start: Vec<u8>,
  stop: Option<Vec<u8>>,
  scratch: RowScratch,
  projection: Vec<SpiColId>,
  sys_col_li: Vec<SystemColumn>,
  row_seq: u64,
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> StaticCursor<B, P> {
  fn reset(&mut self) {
    self.shard = ShardCursor::new(self.scope);
    self.start = self.initial_start.clone();
    self.row_seq = 1;
  }

  async fn pull(&mut self) -> ExecResult<Option<Vec<DataRow>>> {
    let mut txn = self.plan.txn.lease().map_err(scan_error)?;
    if self.shard.ready.is_empty() {
      if self.shard.parent.is_empty() {
        return Ok(None);
      }
      let dir = self
        .plan
        .engine
        .rel_catalog()
        .table_handle(TenantChildRow::TABLE)
        .map_err(scan_error)?;
      self.shard.discover(&mut txn, &dir).await?;
    }
    let Some(shard) = self.shard.ready.front() else {
      // Yield to the executor checkpoint before searching another directory page.
      return Ok(Some(Vec::new()));
    };
    let rows = if matches!(
      self.schema.table_id,
      sys_table_id::OUTBOX | sys_table_id::TRIGGER_ERROR
    ) {
      self
        .table
        .scan_sql_primary(&mut txn, shard, &mut self.start, DEFAULT_CHUNK_ROW_CNT)
        .await
        .map_err(scan_error)?
    } else {
      self
        .table
        .scan_sql(&mut txn, shard, &mut self.start, DEFAULT_CHUNK_ROW_CNT)
        .await
        .map_err(scan_error)?
    };
    drop(txn);

    let mut out = Vec::with_capacity(rows.len());
    let mut stopped = false;
    for (handle, val) in rows {
      if self
        .stop
        .as_ref()
        .is_some_and(|stop| handle.as_slice() >= stop.as_slice())
      {
        stopped = true;
        break;
      }
      let decoded = decode_projected_row_at(
        self.schema,
        shard.as_slice(),
        handle.as_slice(),
        &val,
        &self.projection,
        &mut self.scratch,
      )
      .map_err(scan_error)?;
      let mut row = Vec::with_capacity(self.projection.len() + self.sys_col_li.len());
      for &cid in &self.projection {
        let cell = match decoded.get(cid) {
          Some(raw) => spi_datum_to_base(raw).map_err(ExecError::Invalid)?,
          None => OwnedDatum::Null,
        };
        row.push(cell);
      }
      for sys in &self.sys_col_li {
        row.push(match sys {
          SystemColumn::Ctid => OwnedDatum::Text(format!("(0,{})", self.row_seq).into()),
          SystemColumn::Xmin | SystemColumn::Xmax | SystemColumn::Cmin | SystemColumn::Cmax => {
            OwnedDatum::Uint4(0)
          }
          SystemColumn::TableOid => OwnedDatum::Oid(0),
        });
      }
      self.row_seq += 1;
      out.push(row);
    }
    if stopped || self.start.is_empty() {
      self.shard.ready.pop_front();
      self.start = self.initial_start.clone();
    }
    Ok(Some(out))
  }
}

const SUBTREE_SCAN_WAVE: usize = 32;

/// Breadth-first discovery advances only after the ready shards have been read.
/// Directory pages and data rows use the same transaction.
#[derive(Default)]
struct ShardCursor {
  ready: VecDeque<ShardKey>,
  parent: VecDeque<(u64, Vec<u8>)>,
  visited: HashSet<u64>,
  target: Option<u64>,
}

impl ShardCursor {
  fn new(scope: Scope) -> Self {
    let mut cursor = Self::default();
    match scope {
      Scope::Empty => {}
      Scope::Global => cursor.ready.push_back(ShardKey::empty()),
      Scope::Tenant(id) => cursor.ready.push_back(ShardKey::from_u64(id)),
      Scope::Subtree { root, target } => {
        cursor.target = target;
        cursor.visit(root);
      }
    }
    cursor
  }

  fn visit(&mut self, tid: u64) {
    if !self.visited.insert(tid) {
      return;
    }
    if self.target.is_none_or(|id| id == tid) {
      self.ready.push_back(ShardKey::from_u64(tid));
    }
    self.parent.push_back((tid, Vec::new()));
  }

  async fn discover<B: KvStore>(
    &mut self,
    txn: &mut SqlTxn<B>,
    dir: &KvRelTable,
  ) -> ExecResult<()> {
    let width = self.parent.len().min(SUBTREE_SCAN_WAVE);
    let limit = DEFAULT_CHUNK_ROW_CNT / width;
    let mut scratch = RowScratch::new();
    for _ in 0..width {
      let Some((parent, mut start)) = self.parent.pop_front() else {
        break;
      };
      let shard = ShardKey::from_u64(parent);
      let rows = dir
        .scan_sql(txn, &shard, &mut start, limit)
        .await
        .map_err(scan_error)?;
      if !start.is_empty() {
        self.parent.push_back((parent, start));
      }
      for (handle, val) in rows {
        let decoded = decode_projected_row_at(
          &TenantChildRow::SCHEMA,
          shard.as_slice(),
          handle.as_slice(),
          &val,
          &[],
          &mut scratch,
        )
        .map_err(scan_error)?;
        let child = TenantChildRow::decode(&decoded).map_err(scan_error)?;
        let tid = TenantId::new(child.child_id)
          .ok_or_else(|| scan_error("corrupt tenant child row: zero child tenant id"))?;
        self.visit(tid.get());
        if self.target == Some(tid.get()) {
          self.parent.clear();
          return Ok(());
        }
      }
    }
    Ok(())
  }
}
