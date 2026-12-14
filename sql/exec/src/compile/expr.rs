use crate::dml::DmlCorrelatedSubquery;

/// Per-row correlated plans plus the outer-row cell they share.
type CorrelatedPlanBuild<B> = (Vec<CorrelatedSubqueryPlan<B>>, OuterRowCell);

impl<D: SqlDialect, P: SysViewHostSpi, L, B: KvClient> Compiler<D, P, L, B>
where
  L: LeafBuilder<B>,
{
  fn frame_bound(&self, bound: FrameBoundKind) -> Result<FrameBound> {
    Ok(match bound {
      FrameBoundKind::UnboundedPreceding => FrameBound::UnboundedPreceding,
      FrameBoundKind::Preceding(expr) => FrameBound::Preceding(self.offset_value(expr, false)?),
      FrameBoundKind::CurrentRow => FrameBound::CurrentRow,
      FrameBoundKind::Following(expr) => FrameBound::Following(self.offset_value(expr, false)?),
      FrameBoundKind::UnboundedFollowing => FrameBound::UnboundedFollowing,
    })
  }

  fn offset_value(&self, expr: Option<anydb_expr::ExprId>, allow_negative: bool) -> Result<i64> {
    match expr {
      Some(expr) => {
        let value = self.int_const(expr)?;
        if value < 0 && !allow_negative {
          return Err(Error::InvalidWindowFrame(
            "argument of PRECEDING/FOLLOWING must not be negative",
          ));
        }
        Ok(value)
      }
      None => Ok(1),
    }
  }

  fn window_order_li(&self, start: u32, end: u32) -> Result<Vec<SortKeySpec>> {
    let key_li = PlanIr::as_ref(&self.plan)
      .sort_key_li
      .get(start as usize..end as usize)
      .ok_or(Error::Invalid("window order range is out of range"))?;
    key_li.iter().map(|key| self.sort_key_spec(*key)).collect()
  }

  fn sort_key_spec(&self, key: SortKey) -> Result<SortKeySpec> {
    let col = column_of(&PlanIr::as_ref(&self.plan), key.expr)
      .ok_or(Error::Unsupported("sort key is not a column"))?;
    Ok(
      SortKeySpec {
        col,
        dir: key.dir,
        null_order: key.null_order,
      }
      .resolved::<D>(),
    )
  }

  fn column_slot_li(&self, start: u32, end: u32) -> Result<Vec<usize>> {
    let plan_ref = PlanIr::as_ref(&self.plan);
    let expr_li = plan_ref
      .expr_ref_li
      .get(start as usize..end as usize)
      .ok_or(Error::Invalid("expression range is out of range"))?;
    expr_li
      .iter()
      .map(|expr| {
        column_of(&plan_ref, *expr).ok_or(Error::Unsupported("grouping expression is not a column"))
      })
      .collect()
  }

  /// Aggregate or window result lane produced directly by `id`, if any.
  fn lane_info(&self, id: PlanId) -> Option<LaneInfo> {
    let plan_ref = PlanIr::as_ref(&self.plan);
    match plan_ref.node(id)? {
      PlanNode::Aggregate(agg) => {
        let base = agg.group_li.end.saturating_sub(agg.group_li.start) as usize;
        let index_li = plan_ref
          .agg_ref_li
          .get(agg.agg_li.start as usize..agg.agg_li.end as usize)?
          .to_vec();
        Some((SlotLane::Aggregate, base, index_li))
      }
      PlanNode::Window(window) => {
        let index_li = plan_ref
          .window_ref_li
          .get(window.window_li.start as usize..window.window_li.end as usize)?
          .to_vec();
        Some((SlotLane::Window, window.input_col_len as usize, index_li))
      }
      _ => None,
    }
  }

  fn item_out_ty(&self, item_li: &[anydb_plan::ProjectItem]) -> Vec<SqlType> {
    item_li
      .iter()
      .map(|item| self.plan.as_ref().expr_ty(item.expr).sql_type)
      .collect()
  }

  fn expr(&self, expr: anydb_expr::ExprId) -> ScalarExpr {
    // Only a subtree that reads a subquery result needs the shared cell; every
    // other expression keeps the zero-copy borrowed evaluation path.
    let plan_ref = PlanIr::as_ref(&self.plan);
    let subquery_shared =
      expr_has_subquery(&plan_ref, expr).then(|| Rc::clone(&self.subquery_shared));
    let slot = SlotValue {
      param_li: self.param_li.clone(),
      scratch: Some(Rc::clone(&self.scratch)),
      plan_seq: self.plan_seq,
      subquery_shared,
      outer_shared: self.outer_shared.clone(),
      ..SlotValue::default()
    };
    ScalarExpr::Bound(Box::new(BoundScalar {
      plan: Rc::clone(&self.plan),
      expr,
      slot: Rc::new(slot),
    }))
  }

  /// Lowers one projection item, wrapping a top-level set-returning call so
  /// the projection executor can expand it into multiple rows.
  fn project_expr(&self, expr: ExprId) -> ScalarExpr {
    let plan_ref = PlanIr::as_ref(&self.plan);
    // A binder-marked set-returning call yields an array datum that the
    // projection executor spreads into one row per element. This covers
    // extension and catalog functions whose set semantics the IR cannot infer
    // from the node kind alone, while keeping hidden `ORDER BY` expressions on
    // the scalar path so they still reject with `0A000`.
    if plan_ref.is_set_returning(expr) && !self.is_hidden_order_expr(&plan_ref, expr) {
      return ScalarExpr::Unnest(Box::new(self.expr(expr)));
    }
    if let Some(ExprNode::FuncCall { id, arg_li }) = plan_ref.expr.node(expr)
      && (arg_li.end == arg_li.start.saturating_add(1) || *id == FuncId::GenerateSubscripts)
    {
      let inner = match id {
        // `unnest` maps a SQL array to one row per element, so its array
        // argument is what the projection executor expands.
        FuncId::Unnest => self
          .plan
          .expr_arg_li
          .get(arg_li.start as usize)
          .copied()
          .map(|arg| self.expr(arg)),
        // `jsonb_array_elements*` builds the SQL array at runtime, so the call
        // itself stays wrapped: expanding the raw JSONB argument would yield
        // no rows because only an array datum can be unnested.
        FuncId::JsonbArrayElements
        | FuncId::JsonbArrayElementsText
        | FuncId::JsonArrayElements
        | FuncId::JsonArrayElementsText
        | FuncId::JsonObjectKeys
        | FuncId::JsonbObjectKeys
        | FuncId::GenerateSubscripts => Some(self.expr(expr)),
        _ => None,
      };
      if let Some(inner) = inner {
        return ScalarExpr::Unnest(Box::new(inner));
      }
    }
    self.expr(expr)
  }

  /// Whether `expr` only appears as a hidden `ORDER BY` projection slot below
  /// a `Sort` node rather than in the query's visible target list.
  fn is_hidden_order_expr(&self, plan_ref: &PlanRef<'_>, expr: ExprId) -> bool {
    let visible_cnt = self.plan.output_li.len();
    if visible_cnt == 0 {
      return false;
    }
    let sort_id = match plan_ref.node(plan_ref.root) {
      Some(PlanNode::Sort { .. }) => plan_ref.root,
      Some(PlanNode::Limit { input, .. })
        if matches!(plan_ref.node(*input), Some(PlanNode::Sort { .. })) =>
      {
        *input
      }
      _ => return false,
    };
    let Some(PlanNode::Sort { input, key_li }) = plan_ref.node(sort_id) else {
      return false;
    };
    let proj_id = match plan_ref.node(*input) {
      Some(PlanNode::Distinct { input, .. }) => *input,
      _ => *input,
    };
    let Some(PlanNode::Project { item_li, .. }) = plan_ref.node(proj_id) else {
      return false;
    };
    let Some(item_slice) = plan_ref
      .project_item_li
      .get(item_li.start as usize..item_li.end as usize)
    else {
      return false;
    };
    if item_slice.len() <= visible_cnt
      || item_slice[..visible_cnt]
        .iter()
        .any(|item| item.expr == expr)
    {
      return false;
    }
    let Some(key_slice) = plan_ref
      .sort_key_li
      .get(key_li.start as usize..key_li.end as usize)
    else {
      return false;
    };
    item_slice[visible_cnt..]
      .iter()
      .enumerate()
      .any(|(offset, item)| {
        let slot = visible_cnt.saturating_add(offset);
        item.expr == expr
          && key_slice
            .iter()
            .any(|key| column_of(plan_ref, key.expr) == Some(slot))
      })
  }

  /// Wraps a predicate so its aggregate or window slots are read from the
  /// columns the producing operator appended to each row.
  fn lane_pred(
    &self,
    expr: anydb_expr::ExprId,
    lane: SlotLane,
    base: usize,
    index_li: Vec<u32>,
  ) -> Predicate {
    Predicate::Bound(ScalarExpr::lane_bound(
      self.expr(expr),
      lane,
      base,
      index_li,
    ))
  }

  fn compile_agg_spec(&self, agg: &AggregateNode) -> Result<CompiledAggSpec> {
    let plan_ref = PlanIr::as_ref(&self.plan);
    let agg_ref_li = plan_ref
      .agg_ref_li
      .get(agg.agg_li.start as usize..agg.agg_li.end as usize)
      .ok_or(Error::Invalid("aggregate range is out of range"))?
      .to_vec();
    let mut spec_li = Vec::with_capacity(agg_ref_li.len());
    let mut agg_ty_li = Vec::with_capacity(agg_ref_li.len());
    for index in &agg_ref_li {
      let item = plan_ref
        .agg_item_li
        .get(*index as usize)
        .ok_or(Error::Invalid("aggregate item is out of range"))?;
      let order_li = if item.order_li.is_empty() {
        Vec::new()
      } else {
        let key_li = plan_ref
          .sort_key_li
          .get(item.order_li.start as usize..item.order_li.end as usize)
          .ok_or(Error::Invalid("aggregate order range is out of range"))?;
        key_li
          .iter()
          .map(|key| {
            let null_order = if key.null_order == NullOrder::Default {
              default_null_order::<D>(key.dir)
            } else {
              key.null_order
            };
            AggOrderKey {
              expr: self.expr(key.expr),
              dir: key.dir,
              null_order,
            }
          })
          .collect()
      };
      let arg = item.arg.map(|expr| self.expr(expr));
      let delim = item.delim.map(|expr| self.expr(expr));
      let filter = item.filter.map(|expr| self.pred(expr));
      let arg_ty = item.arg.map(|expr| self.plan.as_ref().expr_ty(expr));
      agg_ty_li.push(agg_out_ty(item.func, arg_ty.map(|ty| ty.sql_type)));
      spec_li.push(AggSpec {
        func: item.func,
        arg,
        delim,
        order_li,
        distinct: item.distinct,
        filter,
        within_group_dir: item.within_group_dir,
        partial: None,
      });
    }
    Ok((agg_ref_li, spec_li, agg_ty_li))
  }

  fn pred(&self, expr: anydb_expr::ExprId) -> Predicate {
    Predicate::Bound(self.expr(expr))
  }

  fn correlated_subquery_li(&self, root_li: &[anydb_expr::ExprId]) -> Vec<SubqueryRef> {
    let plan_ref = PlanIr::as_ref(&self.plan);
    let mut all = Vec::new();
    for &root in root_li {
      collect_expr_subquery_li(&plan_ref, root, &mut all);
    }
    all
      .into_iter()
      .filter(|reference| {
        plan_uses_outer(&plan_ref, reference.plan)
          || (matches!(reference.kind, SubqueryKind::In | SubqueryKind::RowIn)
            && plan_ref
              .expr
              .arg_slice(reference.left_li.clone())
              .is_some_and(|left_li| {
                left_li
                  .iter()
                  .any(|&left| expr_uses_outer_or_col(&plan_ref, left))
              }))
      })
      .collect()
  }

  /// Builds the per-row correlated plan set of one DML statement.
  ///
  /// The subquery references are collected from `id` and its clauses and the
  /// result is attached through `with_correlated` on the DML executor. A
  /// statement without a correlated DML subquery returns `None`.
  pub fn build_dml_correlated(&mut self, id: PlanId) -> Result<Option<DmlCorrelatedSubquery<B>>> {
    let corr_li = {
      let plan_ref = PlanIr::as_ref(&self.plan);
      dml_correlated_subquery_li(&plan_ref, id)
    };
    if corr_li.is_empty() {
      return Ok(None);
    }
    let (plan_li, outer) = self.build_correlated_plan_li(&dedupe_subquery_li(corr_li))?;
    Ok(Some(DmlCorrelatedSubquery::new(
      plan_li,
      outer,
      Rc::clone(&self.subquery_shared),
    )))
  }

  fn build_correlated_plan_li(
    &mut self,
    corr_li: &[SubqueryRef],
  ) -> Result<CorrelatedPlanBuild<B>> {
    let outer: OuterRowCell = Rc::new(RefCell::new(Vec::new()));
    let mut plan_li = Vec::with_capacity(corr_li.len());
    for reference in corr_li {
      if !self.correlated_set.contains(&reference.plan) {
        self.correlated_set.insert(reference.plan);
      }
      let mode = match self.try_build_decorrelated(reference, &outer) {
        Ok(Some(mode)) => mode,
        _ => {
          let mut compiler = Compiler::<D, P, L, B>::with_outer(
            Rc::clone(&self.plan),
            Rc::clone(&self.leaf),
            Rc::clone(&outer),
            SharedCfg {
              param_li: self.param_li.clone(),
              sys_host: self.sys_host.clone(),
              effect: self.effect.clone(),
              cte_state: self.cte_state.clone(),
              spill: SpillCfg {
                dir: self.spill_dir.clone(),
                work_mem: self.spill_work_mem,
                dag_stat: self.dag_stat.clone(),
              },
              sequence_state: self.sequence_state.clone(),
            },
          );
          let sub_plan_id = reference.plan;
          let child = compiler.build(sub_plan_id)?;
          let child = compiler.wrap_subquery(sub_plan_id, child)?;
          CorrelatedExecMode::PerRow(Box::new(child))
        }
      };
      let left_li: Vec<ScalarExpr> = self
        .plan
        .expr_arg_li
        .get(reference.left_li.start as usize..reference.left_li.end as usize)
        .map(|slice| slice.iter().map(|&expr| self.expr(expr)).collect())
        .unwrap_or_default();
      plan_li.push(CorrelatedSubqueryPlan {
        kind: reference.kind,
        left_li,
        elem_ty: reference.elem_ty,
        mode,
        index: reference.plan.index(),
      });
    }
    Ok((plan_li, outer))
  }

  fn outer_key_expr(&self, expr: ExprId, outer: &OuterRowCell) -> OuterKeyExpr {
    let plan_ref = PlanIr::as_ref(&self.plan);
    if let Some(ExprNode::Param(slot)) = plan_ref.expr.node(expr)
      && let Some(Slot::OuterRef(reference)) = plan_ref.slot_li.get(*slot as usize)
      && reference.depth == 1
    {
      return OuterKeyExpr::Col(reference.col_slot as usize);
    }
    let subquery_shared =
      expr_has_subquery(&plan_ref, expr).then(|| Rc::clone(&self.subquery_shared));
    let slot = SlotValue {
      param_li: self.param_li.clone(),
      scratch: Some(Rc::clone(&self.scratch)),
      plan_seq: self.plan_seq,
      subquery_shared,
      outer_shared: Some(Rc::clone(outer)),
      ..SlotValue::default()
    };
    OuterKeyExpr::Expr(ScalarExpr::Bound(Box::new(BoundScalar {
      plan: Rc::clone(&self.plan),
      expr,
      slot: Rc::new(slot),
    })))
  }

  fn build_decorrelated_inner(
    &mut self,
    filter_root: PlanId,
    outer: &OuterRowCell,
  ) -> Result<Option<DecorrelatedInner<B>>> {
    let plan_rc = Rc::clone(&self.plan);
    let plan_ref = PlanIr::as_ref(&plan_rc);
    let mut cur = filter_root;
    let mut filter_pred_li = Vec::new();
    while let Some(PlanNode::Filter { input, pred }) = plan_ref.node(cur) {
      filter_pred_li.push(*pred);
      cur = *input;
    }
    if filter_pred_li.is_empty() || plan_uses_outer(&plan_ref, cur) {
      return Ok(None);
    }
    let mut stack = filter_pred_li;
    let mut conjunct_li = Vec::new();
    while let Some(id) = stack.pop() {
      match plan_ref.expr.node(id) {
        Some(ExprNode::And(left, right)) => {
          stack.push(*right);
          stack.push(*left);
        }
        Some(_) => conjunct_li.push(id),
        None => return Ok(None),
      }
    }
    let mut corr_pair_li = Vec::new();
    let mut local_pred_li = Vec::new();
    for expr in conjunct_li {
      if !self.correlated_subquery_li(&[expr]).is_empty() {
        return Ok(None);
      }
      if !expr_uses_outer(&plan_ref, expr) {
        local_pred_li.push(expr);
        continue;
      }
      let Some(ExprNode::Binary {
        op: BinaryOp::Eq,
        left,
        right,
      }) = plan_ref.expr.node(expr)
      else {
        return Ok(None);
      };
      let left_outer = expr_uses_outer(&plan_ref, *left);
      let right_outer = expr_uses_outer(&plan_ref, *right);
      let (inner_expr, outer_expr) = if !left_outer
        && right_outer
        && self.correlated_subquery_li(&[*left]).is_empty()
        && expr_only_outer_depth1(&plan_ref, *right)
      {
        (*left, *right)
      } else if left_outer
        && !right_outer
        && self.correlated_subquery_li(&[*right]).is_empty()
        && expr_only_outer_depth1(&plan_ref, *left)
      {
        (*right, *left)
      } else {
        return Ok(None);
      };
      corr_pair_li.push((inner_expr, outer_expr));
    }
    if corr_pair_li.is_empty() {
      return Ok(None);
    }

    let inner_exec = if let Some(PlanNode::Join(join)) = plan_ref.node(cur).cloned()
      && matches!(join.kind, AstJoinKind::Inner | AstJoinKind::Cross)
      && !matches!(plan_ref.node(join.right), Some(PlanNode::Lateral { .. }))
      && !local_pred_li.is_empty()
      && self.correlated_subquery_li(&local_pred_li).is_empty()
    {
      self.build_join_with_filter(join, local_pred_li)?
    } else {
      let base = self.build(cur)?;
      if local_pred_li.is_empty() {
        base
      } else {
        let out_ty = base.schema().to_vec();
        let pred_li = local_pred_li.iter().map(|e| self.pred(*e)).collect();
        PhysExec::<B>::Filter(FilterExec::new(
          Box::new(base),
          Predicate::And(pred_li),
          out_ty,
        ))
      }
    };

    let mut inner_key_li = Vec::with_capacity(corr_pair_li.len());
    let mut outer_key_li = Vec::with_capacity(corr_pair_li.len());
    for (inner_expr, outer_expr) in corr_pair_li {
      inner_key_li.push(self.expr(inner_expr));
      outer_key_li.push(self.outer_key_expr(outer_expr, outer));
    }
    Ok(Some((Box::new(inner_exec), inner_key_li, outer_key_li)))
  }

  fn try_build_decorrelated(
    &mut self,
    reference: &SubqueryRef,
    outer: &OuterRowCell,
  ) -> Result<Option<CorrelatedExecMode<B>>> {
    if !matches!(reference.kind, SubqueryKind::Exists | SubqueryKind::Scalar) {
      return Ok(None);
    }
    let plan_rc = Rc::clone(&self.plan);
    let plan_ref = PlanIr::as_ref(&plan_rc);
    if plan_has_deep_outer(&plan_ref, reference.plan) {
      return Ok(None);
    }

    let mut cur = reference.plan;
    let mut top_proj_expr: Option<(ExprId, Option<LaneInfo>)> = None;
    if let Some(PlanNode::Project { input, item_li }) = plan_ref.node(cur) {
      let Some(item_slice) = plan_ref
        .project_item_li
        .get(item_li.start as usize..item_li.end as usize)
      else {
        return Ok(None);
      };
      for item in item_slice {
        if expr_uses_outer(&plan_ref, item.expr)
          || !self.correlated_subquery_li(&[item.expr]).is_empty()
        {
          return Ok(None);
        }
      }
      if reference.kind == SubqueryKind::Scalar {
        let [single] = item_slice else {
          return Ok(None);
        };
        top_proj_expr = Some((single.expr, self.lane_info(*input)));
      }
      cur = *input;
    }

    if reference.kind == SubqueryKind::Exists {
      if let Some(PlanNode::Limit {
        input,
        limit,
        offset,
      }) = plan_ref.node(cur)
      {
        if offset.is_some() {
          return Ok(None);
        }
        if let Some(expr) = limit
          && !self.int_const(*expr).is_ok_and(|val| val > 0)
        {
          // A parameterized, non-constant or non-positive `LIMIT` cannot be
          // stripped: stripping it would change the EXISTS result.
          return Ok(None);
        }
        cur = *input;
      }
      let Some((inner, inner_key_li, outer_key_li)) = self.build_decorrelated_inner(cur, outer)?
      else {
        return Ok(None);
      };
      return Ok(Some(CorrelatedExecMode::HashExists(DecorrelatedExists {
        inner: Some(inner),
        inner_key_li,
        outer_key_li,
        set: None,
      })));
    }

    let Some(PlanNode::Aggregate(agg)) = plan_ref.node(cur).cloned() else {
      return Ok(None);
    };
    if agg.group_li.start != agg.group_li.end
      || agg.having.is_some()
      || agg.grouping_set_li.iter().any(|set| !set.is_empty())
    {
      return Ok(None);
    }
    let Some(agg_ref_slice) = plan_ref
      .agg_ref_li
      .get(agg.agg_li.start as usize..agg.agg_li.end as usize)
    else {
      return Ok(None);
    };
    if agg_ref_slice.is_empty() {
      return Ok(None);
    }
    for &idx in agg_ref_slice {
      let Some(item) = plan_ref.agg_item_li.get(idx as usize) else {
        return Ok(None);
      };
      for expr_opt in [item.arg, item.delim, item.filter] {
        if let Some(expr) = expr_opt
          && (expr_uses_outer(&plan_ref, expr) || !self.correlated_subquery_li(&[expr]).is_empty())
        {
          return Ok(None);
        }
      }
    }
    let (_, agg_li, agg_out_ty) = self.compile_agg_spec(&agg)?;
    let top_project = top_proj_expr.map(|(expr, lane)| {
      let bound = self.expr(expr);
      match lane {
        Some((lane, base, index_li)) => ScalarExpr::lane_bound(bound, lane, base, index_li),
        None => bound,
      }
    });
    let Some((inner, inner_key_li, outer_key_li)) =
      self.build_decorrelated_inner(agg.input, outer)?
    else {
      return Ok(None);
    };
    Ok(Some(CorrelatedExecMode::HashScalarAgg(Box::new(
      DecorrelatedScalarAgg {
        inner: Some(inner),
        inner_key_li,
        outer_key_li,
        agg_li,
        agg_out_ty,
        top_project,
        result_map: None,
        empty_value: OwnedDatum::Null,
      },
    ))))
  }
}

/// Children of one plan node, restricted to the operators a CTE can nest in.
fn plan_child_li(node: &PlanNode) -> Vec<PlanId> {
  match node {
    PlanNode::Filter { input, .. }
    | PlanNode::Project { input, .. }
    | PlanNode::Limit { input, .. }
    | PlanNode::Distinct { input, .. }
    | PlanNode::Sort { input, .. }
    | PlanNode::Lateral { input, .. }
    | PlanNode::CteRef(input) => vec![*input],
    PlanNode::Aggregate(agg) => vec![agg.input],
    PlanNode::Window(window) => vec![window.input],
    PlanNode::Join(join) => vec![join.left, join.right],
    PlanNode::SetOp { left, right, .. } => vec![*left, *right],
    _ => Vec::new(),
  }
}

/// Whether `target` is reachable from `root`, which detects a recursive CTE.
fn subtree_contains(plan: &PlanIr, root: PlanId, target: PlanId) -> bool {
  let mut stack = vec![root];
  let mut seen = Vec::new();
  while let Some(id) = stack.pop() {
    if id == target {
      return true;
    }
    if seen.contains(&id) {
      continue;
    }
    seen.push(id);
    if let Some(node) = plan.node(id) {
      stack.extend(plan_child_li(node));
    }
  }
  false
}

fn as_plain_unbounded_scan<B: KvClient>(exec: &PhysExec<B>) -> Option<&TableScanExec<B>> {
  match exec {
    PhysExec::<B>::Scan(scan) => match scan.as_ref() {
      ScanExec::Table(ts) if ts.is_plain_unbounded() => Some(ts),
      _ => None,
    },
    _ => None,
  }
}

fn as_pk_lookup_target<B: KvClient>(exec: &PhysExec<B>) -> Option<&TableScanExec<B>> {
  match exec {
    PhysExec::<B>::Scan(scan) => match scan.as_ref() {
      ScanExec::Table(ts) if ts.is_pk_lookup_target() => Some(ts),
      _ => None,
    },
    _ => None,
  }
}

fn is_plain_unbounded_scan<B: KvClient>(exec: &PhysExec<B>) -> bool {
  as_plain_unbounded_scan(exec).is_some()
}

fn combined_out_ty<B: KvClient>(left: &PhysExec<B>, right: &PhysExec<B>) -> Vec<SqlType> {
  let mut out_ty = left.schema().to_vec();
  out_ty.extend_from_slice(right.schema());
  out_ty
}

fn finish_pk_lookup_join<B: KvClient>(
  outer: PhysExec<B>,
  inner: PhysExec<B>,
  mut cfg: PkLookupJoinCfg,
) -> Result<PhysExec<B>> {
  let PhysExec::<B>::Scan(scan_box) = inner else {
    return Err(Error::Invalid("pk lookup inner is not a scan"));
  };
  let ScanExec::Table(table_scan) = *scan_box else {
    return Err(Error::Invalid("pk lookup inner is not a table scan"));
  };
  let Some((store, txn, projection, inner_scan_residual, _)) = table_scan.into_pk_lookup_part()
  else {
    return Err(Error::Invalid("pk lookup inner scan is not eligible"));
  };
  cfg.projection = projection;
  cfg.inner_scan_residual = inner_scan_residual;
  Ok(PhysExec::<B>::PkLookupJoin(Box::new(
    PkLookupJoinExec::new(Box::new(outer), store, txn, cfg),
  )))
}

struct PkLookupBuildReq<'a, B: KvClient = TiKvClient> {
  inner: &'a PhysExec<B>,
  inner_offset: usize,
  outer_offset: usize,
  inner_only_li: &'a [ExprId],
  join_conjunct_li: &'a [ExprId],
  swap_output: bool,
  /// Whether unmatched outer rows are preserved with NULL inner columns.
  left_join: bool,
  out_ty: Vec<SqlType>,
}

fn unwrap_same_family_slot(plan: &PlanRef<'_>, mut expr: ExprId) -> Option<usize> {
  while let Some(node) = plan.expr.node(expr) {
    match node {
      ExprNode::Column(slot) => return Some(*slot as usize),
      ExprNode::Cast { arg, to, .. } => {
        let from_ty = plan.expr_ty(*arg).sql_type;
        let same_int = matches!(
          from_ty,
          SqlType::Int1 | SqlType::Int2 | SqlType::Int4 | SqlType::Int8
        ) && matches!(
          to,
          SqlType::Int1 | SqlType::Int2 | SqlType::Int4 | SqlType::Int8
        );
        let same_text = matches!(from_ty, SqlType::Text | SqlType::Varchar | SqlType::Char)
          && matches!(to, SqlType::Text | SqlType::Varchar | SqlType::Char);
        if same_int || same_text {
          expr = *arg;
        } else {
          return None;
        }
      }
      _ => return None,
    }
  }
  None
}

fn column_of(plan: &PlanRef<'_>, expr: anydb_expr::ExprId) -> Option<usize> {
  match plan.expr.node(expr)? {
    ExprNode::Column(slot) => Some(*slot as usize),
    _ => None,
  }
}

/// Keeps the first reference to each subquery plan so one shared slot is
/// populated once even when several aggregate operands use the same subquery.
fn dedupe_subquery_li(mut ref_li: Vec<SubqueryRef>) -> Vec<SubqueryRef> {
  let mut seen_li: HashSet<usize> = HashSet::default();
  ref_li.retain(|reference| {
    let index = reference.plan.index();
    seen_li.insert(index)
  });
  ref_li
}
