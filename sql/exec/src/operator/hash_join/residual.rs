/// Evaluates one join key of a selected row with the replay guard.
///
/// A plain column key reads its lane without owning the row; every other
/// shape materializes the row once and evaluates through the async entry so
/// sequence and advisory replays stay cooperative.
async fn eval_join_key_of<D: SqlDialect, P: SysViewHostSpi, B: ExecBackend>(
  chunk: &DataChunk,
  row: usize,
  key: &ScalarExpr,
  ctx: &mut ExecContext<D, P, B>,
) -> Result<OwnedDatum> {
  match key {
    ScalarExpr::Col(col) => chunk.owned(row, *col).ok_or(Error::RowWidth),
    _ => {
      let owned = owned_row(chunk, row)?;
      eval_row_async(ctx, |ctx| key.eval_in(&owned, ctx)).await
    }
  }
}

/// Shared residual column map, or `None` for the identity layout.
type ResidualColMap = Option<Rc<Vec<u32>>>;

/// One equality candidate awaiting residual filtering.
#[derive(Clone, Copy)]
struct ResidualCandidate {
  index: usize,
  handle: RowHandle,
}

/// Probe-row span over one contiguous slice of `ResidualProbeScratch::cand_li`.
#[derive(Clone, Copy)]
struct ResidualProbeSpan {
  probe_row: usize,
  probe_phys_u32: u32,
  cand_start: usize,
  cand_end: usize,
  initial_found: bool,
  completed: bool,
  end_cursor: ChainCursor,
}

/// Persistent scratch buffers reused across batched residual probe calls.
#[derive(Default)]
struct ResidualProbeScratch {
  cand_li: Vec<ResidualCandidate>,
  probe_phys_li: Vec<u32>,
  span_li: Vec<ResidualProbeSpan>,
  lane_map: Vec<Option<usize>>,
  lane_li: Vec<ColumnVec>,
  hit_li: Vec<Option<(u32, u32)>>,
  mask: Vec<u64>,
}

impl ResidualProbeScratch {
  fn clear_batch(&mut self) {
    self.cand_li.clear();
    self.probe_phys_li.clear();
    self.span_li.clear();
    self.hit_li.clear();
    self.mask.clear();
    for lane in &mut self.lane_li {
      lane.truncate(0);
    }
  }

  fn reset(&mut self) {
    self.clear_batch();
    self.lane_map.clear();
    self.lane_li.clear();
  }
}

/// Sparse columnar view over gathered candidate columns in `probe || build` order.
struct ResidualJoinView<'a> {
  row_cnt: usize,
  col_len: usize,
  lane_map: &'a [Option<usize>],
  lane_li: &'a [ColumnVec],
}

impl ResidualJoinView<'_> {
  fn lane(&self, col: usize) -> Option<&ColumnVec> {
    self
      .lane_map
      .get(col)
      .copied()
      .flatten()
      .and_then(|index| self.lane_li.get(index))
  }

  fn datum(&self, col: usize, row: usize) -> Datum<'_> {
    self
      .lane(col)
      .and_then(|lane| lane.datum(row))
      .unwrap_or(Datum::Null)
  }
}

impl ColumnView for ResidualJoinView<'_> {
  fn row_len(&self) -> usize {
    self.row_cnt
  }

  fn col_len(&self) -> usize {
    self.col_len
  }

  fn col_ty(&self, col: usize) -> Option<SqlType> {
    self.lane(col).map(ColumnVec::ty)
  }

  fn is_null(&self, col: usize, row: usize) -> bool {
    self.lane(col).is_none_or(|lane| lane.is_null(row))
  }

  fn is_dense(&self) -> bool {
    true
  }

  fn i32_lane(&self, col: usize) -> Option<&[i32]> {
    self.lane(col)?.i32_lane()
  }

  fn i64_lane(&self, col: usize) -> Option<&[i64]> {
    self.lane(col)?.i64_lane()
  }

  fn f32_lane(&self, col: usize) -> Option<&[f32]> {
    self.lane(col)?.f32_lane()
  }

  fn f64_lane(&self, col: usize) -> Option<&[f64]> {
    self.lane(col)?.f64_lane()
  }

  fn decimal64_lane(&self, col: usize) -> Option<(&[i64], i16)> {
    self.lane(col)?.decimal64_lane()
  }

  fn decimal128_lane(&self, col: usize) -> Option<(&[i128], i16)> {
    self.lane(col)?.decimal128_lane()
  }

  fn date_lane(&self, col: usize) -> Option<&[i32]> {
    self.lane(col)?.date_lane()
  }

  fn text_lane(&self, col: usize) -> Option<TextLane<'_>> {
    self.lane(col)?.text_lane()
  }

  fn bool_at(&self, col: usize, row: usize) -> Option<bool> {
    self.lane(col)?.bool_at(row)
  }

  fn null_word_li(&self, col: usize) -> Option<&[u64]> {
    self.lane(col)?.null_word_li()
  }
}

/// Column view that applies one logical-to-row index map to `inner`.
struct ResidualMappedView<'a, V: ColumnView> {
  inner: &'a V,
  map: Option<&'a [u32]>,
}

impl<V: ColumnView> ResidualMappedView<'_, V> {
  fn map_col(&self, col: usize) -> usize {
    self
      .map
      .and_then(|map| map.get(col))
      .copied()
      .and_then(|mapped| usize::try_from(mapped).ok())
      .unwrap_or(col)
  }
}

impl<V: ColumnView> ColumnView for ResidualMappedView<'_, V> {
  fn row_len(&self) -> usize {
    self.inner.row_len()
  }

  fn col_len(&self) -> usize {
    self.inner.col_len()
  }

  fn col_ty(&self, col: usize) -> Option<SqlType> {
    self.inner.col_ty(self.map_col(col))
  }

  fn is_null(&self, col: usize, row: usize) -> bool {
    self.inner.is_null(self.map_col(col), row)
  }

  fn physical_row(&self, row: usize) -> Option<usize> {
    self.inner.physical_row(row)
  }

  fn is_dense(&self) -> bool {
    self.inner.is_dense()
  }

  fn i32_lane(&self, col: usize) -> Option<&[i32]> {
    self.inner.i32_lane(self.map_col(col))
  }

  fn i64_lane(&self, col: usize) -> Option<&[i64]> {
    self.inner.i64_lane(self.map_col(col))
  }

  fn f32_lane(&self, col: usize) -> Option<&[f32]> {
    self.inner.f32_lane(self.map_col(col))
  }

  fn f64_lane(&self, col: usize) -> Option<&[f64]> {
    self.inner.f64_lane(self.map_col(col))
  }

  fn decimal64_lane(&self, col: usize) -> Option<(&[i64], i16)> {
    self.inner.decimal64_lane(self.map_col(col))
  }

  fn decimal128_lane(&self, col: usize) -> Option<(&[i128], i16)> {
    self.inner.decimal128_lane(self.map_col(col))
  }

  fn date_lane(&self, col: usize) -> Option<&[i32]> {
    self.inner.date_lane(self.map_col(col))
  }

  fn text_lane(&self, col: usize) -> Option<TextLane<'_>> {
    self.inner.text_lane(self.map_col(col))
  }

  fn bool_at(&self, col: usize, row: usize) -> Option<bool> {
    self.inner.bool_at(self.map_col(col), row)
  }

  fn null_word_li(&self, col: usize) -> Option<&[u64]> {
    self.inner.null_word_li(self.map_col(col))
  }
}

/// Whether one bound residual can run through the vector mask kernel.
fn residual_bound_batch_ready(bound: &BoundScalar) -> bool {
  let slot = bound.slot.as_ref();
  if !slot.outer_li.is_empty()
    || !slot.subquery_li.is_empty()
    || slot.subquery_shared.is_some()
    || slot.outer_shared.is_some()
  {
    return false;
  }
  let plan_ref = PlanIr::as_ref(&bound.plan);
  anydb_expr::is_pure_vectorizable(&plan_ref.expr, bound.expr)
    && plan_ref
      .slot_li
      .iter()
      .all(|entry| matches!(entry, Slot::Literal(_) | Slot::Param(_)))
}

fn residual_scalar_batch_ready(expr: &ScalarExpr) -> bool {
  match expr {
    ScalarExpr::Const(_) | ScalarExpr::Col(_) => true,
    ScalarExpr::Bound(bound) => residual_bound_batch_ready(bound),
    ScalarExpr::ColOffset { .. } | ScalarExpr::LaneBound(_) | ScalarExpr::Unnest(_) => false,
  }
}

fn predicate_always_only(pred: &Predicate) -> bool {
  match pred {
    Predicate::Always(_) => true,
    Predicate::Not(inner) => predicate_always_only(inner),
    Predicate::And(pred_li) | Predicate::Or(pred_li) => pred_li.iter().all(predicate_always_only),
    _ => false,
  }
}

fn residual_predicate_shape_ready(pred: &Predicate) -> bool {
  match pred {
    Predicate::Always(_) => true,
    Predicate::IsNull(expr) | Predicate::IsNotNull(expr) => residual_scalar_batch_ready(expr),
    Predicate::Eq(left, right)
    | Predicate::Ne(left, right)
    | Predicate::Lt(left, right)
    | Predicate::Le(left, right)
    | Predicate::Gt(left, right)
    | Predicate::Ge(left, right) => {
      residual_scalar_batch_ready(left) && residual_scalar_batch_ready(right)
    }
    Predicate::In { expr, value_li, .. } => {
      residual_scalar_batch_ready(expr) && value_li.iter().all(residual_scalar_batch_ready)
    }
    Predicate::And(pred_li) | Predicate::Or(pred_li) => {
      pred_li.iter().all(residual_predicate_shape_ready)
    }
    Predicate::Not(inner) => predicate_always_only(inner),
    Predicate::Bound(expr) => residual_scalar_batch_ready(expr),
  }
}

/// Returns the shared residual column map, `Some(None)` for identity columns,
/// or `None` when bounds disagree on their layout map.
fn predicate_col_map(pred: &Predicate) -> Option<ResidualColMap> {
  fn record(seen: &mut Option<ResidualColMap>, mixed: &mut bool, map: ResidualColMap) {
    match seen {
      None => *seen = Some(map),
      Some(previous) => {
        let same = match (previous, &map) {
          (None, None) => true,
          (Some(left), Some(right)) => left.as_slice() == right.as_slice(),
          _ => false,
        };
        if !same {
          *mixed = true;
        }
      }
    }
  }
  fn visit_scalar(expr: &ScalarExpr, seen: &mut Option<ResidualColMap>, mixed: &mut bool) {
    match expr {
      ScalarExpr::Const(_) => {}
      ScalarExpr::Col(_) => record(seen, mixed, None),
      ScalarExpr::Bound(bound) => record(seen, mixed, bound.slot.col_map.clone()),
      ScalarExpr::ColOffset { inner, .. } => visit_scalar(inner, seen, mixed),
      ScalarExpr::LaneBound(bound) => visit_scalar(&bound.inner, seen, mixed),
      ScalarExpr::Unnest(inner) => visit_scalar(inner, seen, mixed),
    }
  }
  fn visit(pred: &Predicate, seen: &mut Option<ResidualColMap>, mixed: &mut bool) {
    match pred {
      Predicate::Always(_) => {}
      Predicate::IsNull(expr) | Predicate::IsNotNull(expr) => {
        visit_scalar(expr, seen, mixed);
      }
      Predicate::Eq(left, right)
      | Predicate::Ne(left, right)
      | Predicate::Lt(left, right)
      | Predicate::Le(left, right)
      | Predicate::Gt(left, right)
      | Predicate::Ge(left, right) => {
        visit_scalar(left, seen, mixed);
        visit_scalar(right, seen, mixed);
      }
      Predicate::In { expr, value_li, .. } => {
        visit_scalar(expr, seen, mixed);
        for value in value_li {
          visit_scalar(value, seen, mixed);
        }
      }
      Predicate::And(pred_li) | Predicate::Or(pred_li) => {
        for child in pred_li {
          visit(child, seen, mixed);
        }
      }
      Predicate::Not(inner) => visit(inner, seen, mixed),
      Predicate::Bound(expr) => visit_scalar(expr, seen, mixed),
    }
  }
  let mut seen = None;
  let mut mixed = false;
  visit(pred, &mut seen, &mut mixed);
  if mixed {
    None
  } else {
    Some(seen.unwrap_or(None))
  }
}

fn predicate_batch_ready(pred: &Predicate) -> bool {
  predicate_col_map(pred).is_some() && residual_predicate_shape_ready(pred)
}

fn collect_plan_expr_row_cols(
  plan: &anydb_plan::PlanRef<'_>,
  root: ExprId,
  map: Option<&[u32]>,
  mark: &mut [bool],
) {
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    let Some(node) = plan.expr.node(id) else {
      continue;
    };
    match node {
      ExprNode::Column(col) => {
        let mapped = map
          .and_then(|map| map.get(*col as usize))
          .copied()
          .unwrap_or(*col);
        if let Some(flag) = mark.get_mut(mapped as usize) {
          *flag = true;
        }
      }
      ExprNode::Param(_) => {}
      ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg) => {
        stack.push(*arg);
      }
      ExprNode::Binary { left, right, .. }
      | ExprNode::And(left, right)
      | ExprNode::Or(left, right)
      | ExprNode::IsDistinct { left, right, .. }
      | ExprNode::NullIf(left, right) => {
        stack.push(*left);
        stack.push(*right);
      }
      ExprNode::Case { when_li, default } => {
        stack.push(*default);
        if let Some(args) = plan.expr.arg_slice(when_li.clone()) {
          stack.extend_from_slice(args);
        }
      }
      ExprNode::Coalesce(range) | ExprNode::FuncCall { arg_li: range, .. } => {
        if let Some(args) = plan.expr.arg_slice(range.clone()) {
          stack.extend_from_slice(args);
        }
      }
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
      | ExprNode::SqlUdf(_) => {}
    }
  }
}

fn collect_scalar_row_cols(expr: &ScalarExpr, map: Option<&[u32]>, mark: &mut [bool]) {
  match expr {
    ScalarExpr::Const(_) => {}
    ScalarExpr::Col(col) => {
      let index = match map.and_then(|map| map.get(*col)).copied() {
        Some(mapped) => mapped as usize,
        None => *col,
      };
      if let Some(flag) = mark.get_mut(index) {
        *flag = true;
      }
    }
    ScalarExpr::Bound(bound) => {
      let plan_ref = PlanIr::as_ref(&bound.plan);
      collect_plan_expr_row_cols(
        &plan_ref,
        bound.expr,
        bound.slot.col_map.as_ref().map(|map| map.as_slice()),
        mark,
      );
    }
    ScalarExpr::ColOffset { inner, .. } => collect_scalar_row_cols(inner, map, mark),
    ScalarExpr::LaneBound(bound) => collect_scalar_row_cols(&bound.inner, map, mark),
    ScalarExpr::Unnest(inner) => collect_scalar_row_cols(inner, map, mark),
  }
}

fn collect_residual_row_cols(pred: &Predicate, mark: &mut [bool]) {
  match pred {
    Predicate::Always(_) => {}
    Predicate::IsNull(expr) | Predicate::IsNotNull(expr) => {
      collect_scalar_row_cols(expr, None, mark);
    }
    Predicate::Eq(left, right)
    | Predicate::Ne(left, right)
    | Predicate::Lt(left, right)
    | Predicate::Le(left, right)
    | Predicate::Gt(left, right)
    | Predicate::Ge(left, right) => {
      collect_scalar_row_cols(left, None, mark);
      collect_scalar_row_cols(right, None, mark);
    }
    Predicate::In { expr, value_li, .. } => {
      collect_scalar_row_cols(expr, None, mark);
      for value in value_li {
        collect_scalar_row_cols(value, None, mark);
      }
    }
    Predicate::And(pred_li) | Predicate::Or(pred_li) => {
      for child in pred_li {
        collect_residual_row_cols(child, mark);
      }
    }
    Predicate::Not(inner) => collect_residual_row_cols(inner, mark),
    Predicate::Bound(expr) => collect_scalar_row_cols(expr, None, mark),
  }
}

/// Evaluates a predicate over a candidate batch with the vector mask kernel.
fn predicate_vector_mask<V: ColumnView>(
  pred: &Predicate,
  view: &V,
  row_cnt: usize,
) -> Result<Option<Vec<u64>>> {
  match pred {
    Predicate::Always(value) => Ok(Some(if *value {
      bitmap_all_ones(row_cnt)
    } else {
      vec![0_u64; row_cnt.div_ceil(64)]
    })),
    Predicate::And(pred_li) => {
      let mut out = bitmap_all_ones(row_cnt);
      for child in pred_li {
        let Some(mask) = predicate_vector_mask(child, view, row_cnt)? else {
          return Ok(None);
        };
        for (acc, bits) in out.iter_mut().zip(&mask) {
          *acc &= *bits;
        }
      }
      Ok(Some(out))
    }
    Predicate::Or(pred_li) => {
      let mut out = vec![0_u64; row_cnt.div_ceil(64)];
      for child in pred_li {
        let Some(mask) = predicate_vector_mask(child, view, row_cnt)? else {
          return Ok(None);
        };
        for (acc, bits) in out.iter_mut().zip(&mask) {
          *acc |= *bits;
        }
      }
      Ok(Some(out))
    }
    Predicate::Not(inner) => {
      // `eval_batch_mask` collapses SQL UNKNOWN into 0, so bitwise inversion
      // would flip `NOT NULL` to TRUE unless the subtree is strictly two-valued.
      if !predicate_always_only(inner) {
        return Ok(None);
      }
      let Some(mask) = predicate_vector_mask(inner, view, row_cnt)? else {
        return Ok(None);
      };
      let all = bitmap_all_ones(row_cnt);
      Ok(Some(
        all
          .into_iter()
          .zip(mask)
          .map(|(all, bits)| all & !bits)
          .collect(),
      ))
    }
    Predicate::Bound(ScalarExpr::Bound(bound)) => {
      if !residual_bound_batch_ready(bound) {
        return Ok(None);
      }
      let plan_ref = PlanIr::as_ref(&bound.plan);
      let mut expanded_li = Vec::new();
      let Some(param_li) = slot_aligned_param_li(&bound.slot, &plan_ref, &mut expanded_li) else {
        return Ok(None);
      };
      let mapped = ResidualMappedView {
        inner: view,
        map: bound.slot.col_map.as_ref().map(|map| map.as_slice()),
      };
      Ok(anydb_expr::eval_batch_mask(
        &plan_ref.expr,
        bound.expr,
        &mapped,
        &param_li,
      )?)
    }
    _ => Ok(None),
  }
}
