use anydb_expr::{BatchCol, BatchScratch, Error as ExprError};
use anydb_plan::PlanRef;
use anydb_spi_plugin::PluginFuncDef;

use crate::eval::{
  EvalEnv, EvalInput, SysEvalHost, eval_expr_offset_env, eval_expr_with_col_li_env,
  eval_expr_with_offset_env, eval_plugin_srf,
};

/// One materialized projection column.
enum ProjectColumn {
  /// A scalar value repeated across every expanded row.
  Scalar(OwnedDatum),
  /// Elements of a set-returning expression.
  Spread(Vec<OwnedDatum>),
}

/// Evaluates one projection `Unnest` target, dispatching registered plugin SRFs
/// through `eval_plugin_srf` while leaving builtin/array targets on scalar eval.
fn eval_unnest_target<D: SqlDialect, P: SysViewHostSpi, B: KvStore>(
  target: &ScalarExpr,
  needs_row: bool,
  value_li: &[OwnedDatum],
  datum_li: &[Datum<'_>],
  ctx: &ExecContext<D, P, B>,
) -> Result<OwnedDatum> {
  if let ScalarExpr::Bound(bound) = target
    && let Some(array_datum) = eval_bound_plugin_srf(bound, (value_li, datum_li, needs_row), ctx)?
  {
    return Ok(array_datum);
  }
  if needs_row {
    target.eval_in(value_li, ctx)
  } else {
    target.eval_with_col_li_in(&[], datum_li, ctx)
  }
}

/// Evaluates a top-level projection `BoundScalar` when it invokes a registered
/// set-returning plugin function, returning `Ok(None)` for every other node.
fn eval_bound_plugin_srf<'a, D: SqlDialect, P: SysViewHostSpi, B: KvStore>(
  bound: &'a BoundScalar,
  row_input: (&'a [OwnedDatum], &'a [Datum<'a>], bool),
  ctx: &'a ExecContext<D, P, B>,
) -> Result<Option<OwnedDatum>> {
  let plan_ref = PlanIr::as_ref(&bound.plan);
  let Some(ExprNode::FuncCall { id, arg_li }) = plan_ref.expr.node(bound.expr) else {
    return Ok(None);
  };
  if !id.is_sys_func() {
    return Ok(None);
  }
  let Some(host) = ctx.sys_host.as_deref() else {
    return Ok(None);
  };
  let fname = plan_ref.func_name(bound.expr).unwrap_or("");
  let arg_id_li = plan_ref
    .expr
    .arg_slice(arg_li.clone())
    .ok_or(Error::Invalid("function argument range out of bounds"))?;
  let is_plugin_srf = host
    .plugin_reg
    .as_ref()
    .is_some_and(|reg| reg.borrow().func_returns_set(fname, arg_id_li.len()));
  if !is_plugin_srf {
    return Ok(None);
  }
  let env = EvalEnv {
    host: Some(host),
    policy: ctx.policy(),
    now_micro: Some(ctx.now_micro),
    effect: ctx.effect().or_else(|| host.effect()),
  };
  let mut eval_arg_li = Vec::with_capacity(arg_id_li.len());
  for &child in arg_id_li {
    eval_arg_li.push(eval_bound_srf_arg(
      &plan_ref,
      child,
      row_input,
      &bound.slot,
      env,
    )?);
  }
  let (func_def, row_li) = eval_plugin_srf(host, fname, &eval_arg_li)?;
  encode_plugin_srf_array(host, &func_def, row_li).map(Some)
}

/// Evaluates one child argument of a projection plugin SRF in scalar context.
fn eval_bound_srf_arg<'a, P: SysViewHostSpi>(
  plan: &'a PlanRef<'a>,
  expr: ExprId,
  row_input: (&'a [OwnedDatum], &'a [Datum<'a>], bool),
  slot: &'a SlotValue,
  env: EvalEnv<'a, P>,
) -> Result<OwnedDatum> {
  let (row, col_li, needs_row) = row_input;
  if !needs_row && let Some(scratch) = &slot.scratch {
    let mut scratch = scratch.borrow_mut();
    return eval_expr_with_col_li_env(
      plan,
      expr,
      row,
      col_li,
      &mut scratch,
      EvalInput::new(slot, env),
    );
  }
  match &slot.scratch {
    Some(scratch) => {
      let mut scratch = scratch.borrow_mut();
      eval_expr_with_offset_env(plan, expr, row, 0, &mut scratch, EvalInput::new(slot, env))
    }
    None => eval_expr_offset_env(plan, expr, row, 0, slot, env),
  }
}

/// Packs raw extension set-returning rows into a scalar or `record` array.
fn encode_plugin_srf_array<P: SysViewHostSpi>(
  host: &SysEvalHost<P>,
  func_def: &PluginFuncDef,
  row_li: Vec<Vec<OwnedDatum>>,
) -> Result<OwnedDatum> {
  let ret_ty = SqlType::from_type_id(func_def.ret_ty.type_id()).unwrap_or(SqlType::Unknown);
  let is_record = func_def.out_col_li.len() > 1
    || ret_ty == SqlType::Record
    || row_li.iter().any(|row| row.len() > 1);
  if is_record {
    let mut record_li = Vec::with_capacity(row_li.len());
    for row in row_li {
      record_li.push(encode_srf_record_row(host, func_def, row)?);
    }
    return Ok(OwnedDatum::Array(SqlArray::from_owned_slice(
      SqlType::Bytea,
      &record_li,
    )?));
  }
  let declared_ty = func_def.out_col_li.first().map_or(ret_ty, |col| {
    SqlType::from_type_id(col.ty.type_id()).unwrap_or(SqlType::Unknown)
  });
  let elem_li: Vec<OwnedDatum> = row_li
    .into_iter()
    .map(|mut row| {
      if row.is_empty() {
        OwnedDatum::Null
      } else {
        row.swap_remove(0)
      }
    })
    .collect();
  let elem_ty = srf_scalar_array_elem_ty(declared_ty, &elem_li);
  Ok(OwnedDatum::Array(SqlArray::from_owned_slice(
    elem_ty, &elem_li,
  )?))
}

/// Encodes one multi-column or `record` SRF row using `host.encode_record`.
fn encode_srf_record_row<P: SysViewHostSpi>(
  host: &SysEvalHost<P>,
  func_def: &PluginFuncDef,
  row: Vec<OwnedDatum>,
) -> Result<OwnedDatum> {
  if !func_def.out_col_li.is_empty() {
    let field_li: Vec<(SqlType, OwnedDatum)> = func_def
      .out_col_li
      .iter()
      .enumerate()
      .map(|(idx, col)| {
        let ty = SqlType::from_type_id(col.ty.type_id()).unwrap_or(SqlType::Unknown);
        (ty, row.get(idx).cloned().unwrap_or(OwnedDatum::Null))
      })
      .collect();
    return host.encode_record(&field_li);
  }
  if row.len() == 1 && matches!(row.first(), Some(OwnedDatum::Bytea(_) | OwnedDatum::Null)) {
    return Ok(row.into_iter().next().unwrap_or(OwnedDatum::Null));
  }
  let field_li: Vec<(SqlType, OwnedDatum)> = row
    .into_iter()
    .map(|val| (val.sql_type().unwrap_or(SqlType::Text), val))
    .collect();
  host.encode_record(&field_li)
}

/// Chooses the packed `SqlArray` element type for a single-column plugin SRF.
fn srf_scalar_array_elem_ty(declared: SqlType, item_li: &[OwnedDatum]) -> SqlType {
  if !matches!(
    declared,
    SqlType::Any
      | SqlType::AnyArray
      | SqlType::AnyElement
      | SqlType::AnyNonArray
      | SqlType::Unknown
      | SqlType::Void
      | SqlType::Trigger
  ) && !declared.is_array()
  {
    return declared;
  }
  item_li
    .iter()
    .find_map(OwnedDatum::sql_type)
    .filter(|ty| !ty.is_array() && *ty != SqlType::Record)
    .unwrap_or(SqlType::Text)
}

/// Decomposes one unnested array datum into its elements.
///
/// SQL `NULL` and non-array values produce no rows, matching PostgreSQL's
/// `unnest` on a null array.
pub fn unnest_item_li(value: OwnedDatum) -> Vec<OwnedDatum> {
  match value {
    OwnedDatum::Array(arr) => {
      let view = arr.as_ref();
      (0..view.len())
        .map(|idx| view.get_owned(idx).unwrap_or(OwnedDatum::Null))
        .collect()
    }
    _ => Vec::new(),
  }
}

/// Whether the vector arithmetic path reproduces the declared output type.
///
/// The kernel only reads one source lane, so the expression must be a binary
/// node over that same lane type without a widening cast.
fn vector_result_matches(
  plan: &anydb_plan::PlanRef<'_>,
  expr: anydb_expr::ExprId,
  chunk: &DataChunk,
  ty: SqlType,
) -> bool {
  if plan.expr_ty(expr).sql_type != ty {
    return false;
  }
  let Some(ExprNode::Binary { left, .. }) = plan.expr.node(expr) else {
    return false;
  };
  let Some(ExprNode::Column(col)) = plan.expr.node(*left) else {
    return false;
  };
  let Ok(col) = usize::try_from(*col) else {
    return false;
  };
  chunk.lane(col).is_some_and(|lane| lane.ty() == ty)
}

/// Whether one projection item is a pure bound expression.
fn pure_bound_item(item: &ScalarExpr) -> bool {
  let ScalarExpr::Bound(bound) = item else {
    return false;
  };
  let BoundScalar { plan, expr, slot } = &**bound;
  slot.outer_li.is_empty()
    && slot.subquery_li.is_empty()
    && slot.subquery_shared.is_none()
    && slot.outer_shared.is_none()
    && anydb_expr::is_pure_vectorizable(&PlanIr::as_ref(plan).expr, *expr)
}

/// Column sink that appends projected values straight into an output lane.
struct LaneSink<'a> {
  /// Output lane.
  lane: &'a mut ColumnVec,
}

impl anydb_expr::ColumnSink for LaneSink<'_> {
  fn push_null(&mut self) -> anydb_expr::Result<()> {
    self.lane.push_null().map_err(lane_error)
  }

  fn push_i32(&mut self, value: i32) -> anydb_expr::Result<()> {
    self.lane.push_i32(value).map_err(lane_error)
  }

  fn push_i64(&mut self, value: i64) -> anydb_expr::Result<()> {
    self.lane.push_i64(value).map_err(lane_error)
  }

  fn push_f32(&mut self, value: f32) -> anydb_expr::Result<()> {
    self.lane.push_f32(value).map_err(lane_error)
  }

  fn push_f64(&mut self, value: f64) -> anydb_expr::Result<()> {
    self.lane.push_f64(value).map_err(lane_error)
  }
}

/// Maps a lane append failure into the expression error space.
fn lane_error(_: Error) -> ExprError {
  ExprError::TypeMismatch(Box::new(anydb_expr::TypeMismatchData {
    expected: "projection lane",
    actual: "output type",
  }))
}

/// Persistent scratch buffers reused across `ProjectExec::project_sparse` batches.
#[derive(Default)]
struct ProjectSparseScratch {
  out_slot_li: Vec<Option<ColumnVec>>,
  fallback_li: Vec<(usize, SqlType)>,
  cached_fallback_cols: Vec<usize>,
  used_col_li: Vec<usize>,
  used_cols_valid: bool,
  full_row: bool,
  any_needs_row: bool,
  all_needs_row: bool,
  all_pure: bool,
  active_li: Vec<bool>,
  expanded_li: Vec<OwnedDatum>,
  lane_li: Vec<ColumnVec>,
  value_li: Vec<OwnedDatum>,
  row_val_li: Vec<OwnedDatum>,
  input_slot_li: Vec<Option<ColumnVec>>,
  last_use: Vec<usize>,
}

impl ProjectSparseScratch {
  fn clear_transient(&mut self) {
    self.out_slot_li.clear();
    self.fallback_li.clear();
    self.active_li.clear();
    self.expanded_li.clear();
    self.lane_li.clear();
    self.value_li.clear();
    self.row_val_li.clear();
    self.input_slot_li.clear();
    self.last_use.clear();
  }
}

/// Projection.
pub struct ProjectExec<B: KvStore> {
  out_ty: Vec<SqlType>,
  input: Box<PhysExec<B>>,
  item_li: Vec<ScalarExpr>,
  has_unnest: bool,
  scratch: BatchScratch,
  sparse_scratch: Option<Box<ProjectSparseScratch>>,
}

impl<B: KvStore> ProjectExec<B> {
  /// Creates the operator.
  pub fn new(input: Box<PhysExec<B>>, item_li: Vec<ScalarExpr>, out_ty: Vec<SqlType>) -> Self {
    let has_unnest = item_li.iter().any(|item| item.unnest_arg().is_some());
    Self {
      out_ty,
      input,
      item_li,
      has_unnest,
      scratch: BatchScratch::new(),
      sparse_scratch: None,
    }
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    ctx.checkpoint().await?;
    let Some(chunk) = next_boxed(&mut self.input, ctx).await? else {
      return Ok(None);
    };
    if self.item_li.len() != self.out_ty.len() {
      return Err(Error::RowWidth);
    }
    if !self.has_unnest && self.all_identity_lane(&chunk) {
      let sparse = self.sparse_scratch.get_or_insert_with(Default::default);
      sparse.out_slot_li.clear();
      return Ok(Some(assemble_projected_chunk(
        &self.out_ty,
        &self.item_li,
        chunk,
        sparse,
      )?));
    }
    if self.has_unnest {
      return self.project_unnest(chunk, ctx).await.map(Some);
    }
    self.project_sparse(chunk, ctx).await.map(Some)
  }

  /// Projects expressions while preserving a sparse selection over the input.
  ///
  /// Identity columns move their input lane unchanged, pure bound trees run
  /// through the columnar evaluator (dense or sparse), and any remaining cold
  /// expressions share a single physical row loop reading only referenced cols.
  async fn project_sparse<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    chunk: DataChunk,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<DataChunk> {
    let physical_row_cnt = chunk.physical_row_len();
    let sel_row_li = chunk.sel_row_li();
    let sparse = self.sparse_scratch.get_or_insert_with(Default::default);
    sparse.out_slot_li.clear();
    sparse.out_slot_li.resize_with(self.item_li.len(), || None);
    sparse.fallback_li.clear();
    for (out_col, item) in self.item_li.iter().enumerate() {
      let ty = self.out_ty.get(out_col).copied().ok_or(Error::RowWidth)?;
      if let ScalarExpr::Col(col) = item
        && chunk.lane(*col).is_some_and(|lane| lane.ty() == ty)
      {
        continue;
      }
      if let ScalarExpr::Bound(bound) = item
        && bound.slot.col_map.is_none()
        && pure_bound_item(item)
      {
        let BoundScalar { plan, expr, slot } = &**bound;
        let plan_ref = PlanIr::as_ref(plan);
        if plan_ref.expr_ty(*expr).sql_type == ty
          && let Some(param_li) = slot_aligned_param_li(slot, &plan_ref, &mut sparse.expanded_li)
        {
          if sel_row_li.is_none() && vector_result_matches(&plan_ref, *expr, &chunk, ty) {
            let mut lane = ColumnVec::with_capacity(ty, physical_row_cnt);
            let mut sink = LaneSink { lane: &mut lane };
            if anydb_expr::eval_batch_project_into(
              &plan_ref.expr,
              *expr,
              &chunk,
              &param_li,
              ctx.policy(),
              &mut sink,
            )? {
              if let Some(slot_out) = sparse.out_slot_li.get_mut(out_col) {
                *slot_out = Some(lane);
              }
              continue;
            }
          }
          if let Some(batch_col) = anydb_expr::eval_batch_tree(
            &plan_ref.expr,
            *expr,
            &chunk,
            &param_li,
            ctx.policy(),
            &mut self.scratch,
          )? && let Some(lane) = batch_col_to_lane(
            batch_col,
            ty,
            physical_row_cnt,
            sel_row_li,
            &mut self.scratch,
          ) {
            if let Some(slot_out) = sparse.out_slot_li.get_mut(out_col) {
              *slot_out = Some(lane);
            }
            continue;
          }
        }
      }
      sparse.fallback_li.push((out_col, ty));
    }
    sparse.expanded_li.clear();
    if !sparse.fallback_li.is_empty() {
      if let Some(sel) = sel_row_li {
        sparse.active_li.clear();
        sparse.active_li.resize(physical_row_cnt, false);
        for (index, &row) in sel.iter().enumerate() {
          ctx.tick(index)?;
          if let Some(active) = sparse.active_li.get_mut(row as usize) {
            *active = true;
          }
        }
      }
      prepare_fallback_cols(&self.item_li, sparse);
      sparse.lane_li.clear();
      for &(_, ty) in &sparse.fallback_li {
        sparse
          .lane_li
          .push(ColumnVec::with_capacity(ty, physical_row_cnt));
      }
      if sparse.all_pure {
        project_sparse_pure(&chunk, &self.item_li, sel_row_li, sparse, ctx)?;
      } else {
        let col_len = chunk.col_len();
        let mut datum_li: SmallVec<[Datum<'_>; 16]> = SmallVec::with_capacity(col_len);
        datum_li.resize(col_len, Datum::Null);
        let (full_row, any_needs_row, all_needs_row) =
          (sparse.full_row, sparse.any_needs_row, sparse.all_needs_row);
        if any_needs_row {
          sparse.value_li.clear();
          sparse.value_li.resize(col_len, OwnedDatum::Null);
        }
        sparse.row_val_li.clear();
        sparse
          .row_val_li
          .resize(sparse.fallback_li.len(), OwnedDatum::Null);
        let item_li = &self.item_li;
        let (fallback_li, used_col_li, active_li) =
          (&sparse.fallback_li, &sparse.used_col_li, &sparse.active_li);
        let (lane_li, value_li, row_val_li) = (
          &mut sparse.lane_li,
          &mut sparse.value_li,
          &mut sparse.row_val_li,
        );
        eval_batch_async(ctx, physical_row_cnt, |ctx, physical| {
          let active = sel_row_li.is_none() || active_li.get(physical).copied().unwrap_or(false);
          if !active {
            for lane in lane_li.iter_mut() {
              lane.push_null()?;
            }
            return Ok(());
          }
          if any_needs_row {
            value_li.fill(OwnedDatum::Null);
            for (col, slot) in value_li.iter_mut().enumerate() {
              if let Some(value) = chunk.physical_owned(physical, col) {
                *slot = value;
              }
            }
          }
          if !all_needs_row {
            fill_physical_datum_li(&chunk, physical, full_row, used_col_li, &mut datum_li)?;
          }
          // Evaluate every fallback column into a row buffer before mutating
          // `lane_li`, so a cooperative replay on `SequenceRefill` or
          // `AdvisoryLockWait` never double-pushes earlier columns.
          for (idx, &(out_col, _)) in fallback_li.iter().enumerate() {
            let item = item_li.get(out_col).ok_or(Error::RowWidth)?;
            let value = if item.needs_row() {
              item.eval_in(value_li, ctx)?
            } else {
              item.eval_with_col_li_in(&[], &datum_li, ctx)?
            };
            if let Some(slot) = row_val_li.get_mut(idx) {
              *slot = value;
            }
          }
          for (lane, value) in lane_li.iter_mut().zip(row_val_li.iter()) {
            lane.push_datum(value.as_datum())?;
          }
          Ok(())
        })
        .await?;
        value_li.clear();
        row_val_li.clear();
      }
      for (&(out_col, _), lane) in sparse.fallback_li.iter().zip(sparse.lane_li.drain(..)) {
        if let Some(slot_out) = sparse.out_slot_li.get_mut(out_col) {
          *slot_out = Some(lane);
        }
      }
    }
    assemble_projected_chunk(&self.out_ty, &self.item_li, chunk, sparse)
  }

  /// Expands set-returning items row by row into a dense output batch.
  async fn project_unnest<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    chunk: DataChunk,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<DataChunk> {
    let row_cnt = chunk.row_len();
    let needs_row = self.item_li.iter().any(ScalarExpr::needs_row);
    let mut datum_li = Vec::with_capacity(chunk.col_len());
    let mut value_li = vec![OwnedDatum::Null; chunk.col_len()];
    let mut out_row = vec![OwnedDatum::Null; self.out_ty.len()];
    let mut out = DataChunk::with_lane_capacity(self.out_ty.clone(), row_cnt);
    let mut emitted = 0usize;
    eval_batch_async(ctx, row_cnt, |ctx, row| {
      chunk.datum_li_into(row, &mut datum_li)?;
      if needs_row {
        value_li.fill(OwnedDatum::Null);
        for (col, slot) in value_li.iter_mut().enumerate() {
          if let Some(value) = chunk.owned(row, col) {
            *slot = value;
          }
        }
      }
      let mut column_li = Vec::with_capacity(self.item_li.len());
      let mut spread_cnt = 0usize;
      for item in &self.item_li {
        if let Some(target) = item.unnest_arg() {
          let value = eval_unnest_target(target, needs_row, &value_li, &datum_li, ctx)?;
          let item_li = unnest_item_li(value);
          spread_cnt = spread_cnt.max(item_li.len());
          column_li.push(ProjectColumn::Spread(item_li));
        } else {
          let value = if needs_row {
            item.eval_in(&value_li, ctx)?
          } else {
            item.eval_with_col_li_in(&[], &datum_li, ctx)?
          };
          column_li.push(ProjectColumn::Scalar(value));
        }
      }
      for index in 0..spread_cnt {
        ctx.tick(index)?;
        out_row.fill(OwnedDatum::Null);
        for (slot, column) in out_row.iter_mut().zip(&column_li) {
          *slot = match column {
            ProjectColumn::Scalar(value) => value.clone(),
            ProjectColumn::Spread(item_li) => {
              item_li.get(index).cloned().unwrap_or(OwnedDatum::Null)
            }
          };
        }
        out.push_owned_li(&out_row)?;
        emitted = emitted.saturating_add(1);
      }
      Ok(())
    })
    .await?;
    // A zero-width batch has no lane to publish through `push_owned_li`, so it
    // reports the rows actually spread above; a NULL or empty array spreads
    // zero rows. Every wider batch already tracks its exact row count.
    if self.out_ty.is_empty() {
      return DataChunk::with_row_cnt(Vec::new(), emitted);
    }
    Ok(out)
  }

  /// Whether every projection item is a column reference whose lane already
  /// carries the declared output type.
  fn all_identity_lane(&self, chunk: &DataChunk) -> bool {
    self
      .item_li
      .iter()
      .zip(&self.out_ty)
      .all(|(item, ty)| match item {
        ScalarExpr::Col(col) => chunk.lane(*col).is_some_and(|lane| lane.ty() == *ty),
        _ => false,
      })
  }

  /// Restarts the input scan.
  pub fn reset(&mut self) -> Result<()> {
    if let Some(sparse) = self.sparse_scratch.as_mut() {
      sparse.clear_transient();
    }
    self.input.reset()
  }
}

/// Assembles the output batch by taking computed slots and moving or cloning identity lanes.
fn assemble_projected_chunk(
  out_ty: &[SqlType],
  item_li: &[ScalarExpr],
  chunk: DataChunk,
  sparse: &mut ProjectSparseScratch,
) -> Result<DataChunk> {
  let (lane_li, row_cnt, sel_row_li) = chunk.take_lane_li();
  sparse.input_slot_li.clear();
  sparse.input_slot_li.extend(lane_li.into_iter().map(Some));
  sparse.last_use.clear();
  sparse.last_use.resize(sparse.input_slot_li.len(), 0);
  for (index, item) in item_li.iter().enumerate() {
    if let ScalarExpr::Col(col) = item
      && let Some(slot) = sparse.last_use.get_mut(*col)
    {
      *slot = index;
    }
  }
  let mut out_lane_li = Vec::with_capacity(out_ty.len());
  for (out_col, item) in item_li.iter().enumerate() {
    if let Some(lane) = sparse.out_slot_li.get_mut(out_col).and_then(Option::take) {
      out_lane_li.push(lane);
      continue;
    }
    let ScalarExpr::Col(col) = item else {
      return Err(Error::Invalid("projection slot is missing its lane"));
    };
    let slot = sparse.input_slot_li.get_mut(*col).ok_or(Error::RowWidth)?;
    let lane = if sparse.last_use.get(*col).copied() == Some(out_col) {
      slot.take().ok_or(Error::RowWidth)?
    } else {
      slot.as_ref().ok_or(Error::RowWidth)?.clone()
    };
    out_lane_li.push(lane);
  }
  sparse.input_slot_li.clear();
  DataChunk::from_lane_li(out_ty.to_vec(), out_lane_li, row_cnt, sel_row_li)
}

/// Precomputes referenced fallback columns and evaluation mode when the fallback
/// item list changes.
fn prepare_fallback_cols(item_li: &[ScalarExpr], sparse: &mut ProjectSparseScratch) {
  if sparse.used_cols_valid
    && sparse
      .cached_fallback_cols
      .iter()
      .copied()
      .eq(sparse.fallback_li.iter().map(|&(out_col, _)| out_col))
  {
    return;
  }
  sparse.cached_fallback_cols.clear();
  sparse.used_col_li.clear();
  sparse.full_row = false;
  sparse.any_needs_row = false;
  sparse.all_needs_row = true;
  sparse.all_pure = true;
  for &(out_col, _) in &sparse.fallback_li {
    sparse.cached_fallback_cols.push(out_col);
    let Some(item) = item_li.get(out_col) else {
      sparse.full_row = true;
      sparse.all_needs_row = false;
      sparse.all_pure = false;
      continue;
    };
    let needs_row = item.needs_row();
    sparse.any_needs_row |= needs_row;
    sparse.all_needs_row &= needs_row;
    sparse.all_pure &= pure_bound_item(item);
    if !sparse.full_row && (needs_row || !collect_item_used_cols(item, &mut sparse.used_col_li)) {
      sparse.full_row = true;
    }
  }
  sparse.used_cols_valid = true;
}

/// Populates `datum_li` for one physical row using either all columns or `used_col_li`.
fn fill_physical_datum_li<'a>(
  chunk: &'a DataChunk,
  physical: usize,
  full_row: bool,
  used_col_li: &[usize],
  datum_li: &mut SmallVec<[Datum<'a>; 16]>,
) -> Result<()> {
  if full_row {
    datum_li.clear();
    for col in 0..chunk.col_len() {
      datum_li.push(
        chunk
          .lane(col)
          .and_then(|l| l.datum(physical))
          .ok_or(Error::RowWidth)?,
      );
    }
    return Ok(());
  }
  for &col in used_col_li {
    if let (Some(slot), Some(lane)) = (datum_li.get_mut(col), chunk.lane(col)) {
      *slot = lane.datum(physical).unwrap_or(Datum::Null);
    }
  }
  Ok(())
}

/// Synchronous physical-row loop for pure bound fallback projections.
fn project_sparse_pure<D: SqlDialect, P: SysViewHostSpi, B: KvStore>(
  chunk: &DataChunk,
  item_li: &[ScalarExpr],
  sel_row_li: Option<&[u32]>,
  sparse: &mut ProjectSparseScratch,
  ctx: &ExecContext<D, P, B>,
) -> Result<()> {
  let physical_row_cnt = chunk.physical_row_len();
  let col_len = chunk.col_len();
  let mut datum_li: SmallVec<[Datum<'_>; 16]> = SmallVec::with_capacity(col_len);
  datum_li.resize(col_len, Datum::Null);
  for physical in 0..physical_row_cnt {
    ctx.tick(physical)?;
    let active = sel_row_li.is_none() || sparse.active_li.get(physical).copied().unwrap_or(false);
    if !active {
      for lane in &mut sparse.lane_li {
        lane.push_null()?;
      }
      continue;
    }
    fill_physical_datum_li(
      chunk,
      physical,
      sparse.full_row,
      &sparse.used_col_li,
      &mut datum_li,
    )?;
    for (idx, &(out_col, _)) in sparse.fallback_li.iter().enumerate() {
      let item = item_li.get(out_col).ok_or(Error::RowWidth)?;
      let value = item.eval_with_col_li_in(&[], &datum_li, ctx)?;
      if let Some(lane) = sparse.lane_li.get_mut(idx) {
        lane.push_datum(value.as_datum())?;
      }
    }
  }
  Ok(())
}

impl<B: KvStore> ExecutorMeta for ProjectExec<B> {
  fn name(&self) -> &'static str {
    "Project"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}
