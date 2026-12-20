// Aggregate lowering split out of the main plan walker.

impl<D: SqlDialect, P: SysViewHostSpi, L, B: KvClient> Compiler<D, P, L, B>
where
  L: LeafBuilder<B>,
{
  fn build_aggregate(&mut self, agg: AggregateNode) -> Result<PhysExec<B>> {
    if let Some((scan_id, layout)) = self.partial_aggregate_input(agg.input) {
      let proj_li = self.partial_aggregate_project(agg.input);
      let child = self.build(scan_id)?;
      return self.build_partial_aggregate(agg, child, layout, proj_li);
    }
    let mut child = self.build(agg.input)?;
    let child_width = child.schema().len();
    // Aggregate arguments, FILTER predicates and non-column grouping
    // expressions may contain correlated subqueries. Their results are
    // projected as extra input columns behind one `CorrelatedSubqueryExec`,
    // then the aggregate specs read those columns instead of re-evaluating
    // the subquery without a populated shared cell.
    let (group_expr_li, extra_expr_li, extra_ty_li, arg_extra_li, delim_extra_li, filter_extra_li) = {
      let plan_ref = PlanIr::as_ref(&self.plan);
      let group_expr_li = plan_ref
        .expr_ref_li
        .get(agg.group_li.start as usize..agg.group_li.end as usize)
        .ok_or(Error::Invalid("grouping range is out of range"))?
        .to_vec();
      let agg_ref_li = plan_ref
        .agg_ref_li
        .get(agg.agg_li.start as usize..agg.agg_li.end as usize)
        .ok_or(Error::Invalid("aggregate range is out of range"))?
        .to_vec();
      let mut extra_expr_li = Vec::new();
      let mut extra_ty_li = Vec::new();
      for expr in &group_expr_li {
        if column_of(&plan_ref, *expr).is_none() {
          extra_expr_li.push(*expr);
          extra_ty_li.push(plan_ref.expr_ty(*expr).sql_type);
        }
      }
      let group_extra_cnt = extra_expr_li.len();
      let mut pos = child_width.saturating_add(group_extra_cnt);
      let mut push_extra = |pick: fn(&anydb_plan::AggItem) -> Option<ExprId>| {
        let mut out = Vec::with_capacity(agg_ref_li.len());
        for index in &agg_ref_li {
          let entry = plan_ref
            .agg_item_li
            .get(*index as usize)
            .and_then(pick)
            .filter(|expr| !self.correlated_subquery_li(from_ref(expr)).is_empty())
            .map(|expr| {
              let entry = (expr, pos);
              pos = pos.saturating_add(1);
              entry
            });
          out.push(entry);
        }
        out
      };
      for index in &agg_ref_li {
        if plan_ref.agg_item_li.get(*index as usize).is_none() {
          return Err(Error::Invalid("aggregate item is out of range"));
        }
      }
      let arg_extra_li = push_extra(|item| item.arg);
      let delim_extra_li = push_extra(|item| item.delim);
      let filter_extra_li = push_extra(|item| item.filter);
      (
        group_expr_li,
        extra_expr_li,
        extra_ty_li,
        arg_extra_li,
        delim_extra_li,
        filter_extra_li,
      )
    };
    let mut group_col_li = Vec::with_capacity(group_expr_li.len());
    let mut extra_pos = 0;
    for expr in &group_expr_li {
      if let Some(col) = column_of(&PlanIr::as_ref(&self.plan), *expr) {
        group_col_li.push(col);
      } else {
        group_col_li.push(child_width.saturating_add(extra_pos));
        extra_pos = extra_pos.saturating_add(1);
      }
    }
    // A non-column grouping expression or an aggregate operand carrying a
    // correlated subquery is evaluated once and appended as a new column.
    let extra_operand_li: Vec<ExprId> = arg_extra_li
      .iter()
      .chain(&delim_extra_li)
      .chain(&filter_extra_li)
      .flatten()
      .map(|&(expr, _)| expr)
      .collect();
    let append_cnt = extra_expr_li.len().saturating_add(extra_operand_li.len());
    if append_cnt > 0 {
      let mut item_li: Vec<ScalarExpr> = (0..child_width).map(ScalarExpr::Col).collect();
      let mut out_ty = child.schema().to_vec();
      out_ty.extend(extra_ty_li);
      let mut corr_li = Vec::new();
      for &expr in extra_expr_li.iter().chain(&extra_operand_li) {
        item_li.push(self.expr(expr));
        corr_li.extend(self.correlated_subquery_li(from_ref(&expr)));
      }
      for &expr in &extra_operand_li {
        out_ty.push(PlanIr::as_ref(&self.plan).expr_ty(expr).sql_type);
      }
      if corr_li.is_empty() {
        child = PhysExec::<B>::Project(ProjectExec::new(Box::new(child), item_li, out_ty));
      } else {
        let (plan_li, outer) = self.build_correlated_plan_li(&dedupe_subquery_li(corr_li))?;
        child = PhysExec::<B>::CorrelatedSubquery(Box::new(CorrelatedSubqueryExec::new(
          CorrelatedSubquerySpec {
            out_ty,
            input: Box::new(child),
            mode: CorrelatedMode::Project(item_li),
            plan_li,
            outer,
            parent_outer: self.outer_shared.clone(),
            subquery: Rc::clone(&self.subquery_shared),
          },
        )));
      }
    }
    let mut out_ty: Vec<SqlType> = group_col_li
      .iter()
      .map(|col| {
        child
          .schema()
          .get(*col)
          .copied()
          .unwrap_or(SqlType::Unknown)
      })
      .collect();
    let (agg_ref_li, mut spec_li, agg_ty_li) = self.compile_agg_spec(&agg)?;
    for (pos, spec) in spec_li.iter_mut().enumerate() {
      if let Some(Some((_, col))) = arg_extra_li.get(pos) {
        spec.arg = Some(ScalarExpr::Col(*col));
      }
      if let Some(Some((_, col))) = delim_extra_li.get(pos) {
        spec.delim = Some(ScalarExpr::Col(*col));
      }
      if let Some(Some((_, col))) = filter_extra_li.get(pos) {
        spec.filter = Some(Predicate::Bound(ScalarExpr::Col(*col)));
      }
    }
    out_ty.extend(agg_ty_li);
    let grouping_set_li: Vec<Vec<usize>> = agg
      .grouping_set_li
      .iter()
      .map(|set| {
        set
          .iter()
          .filter_map(|pos| group_col_li.get(*pos as usize).copied())
          .collect()
      })
      .collect();
    let group_cnt = group_col_li.len();
    let exec = PhysExec::<B>::Aggregate(Box::new(
      AggregateExec::new(
        Box::new(child),
        group_col_li,
        grouping_set_li,
        spec_li,
        out_ty,
      )
      .with_work_mem(self.spill_budget(AGG_WORK_MEM))
      .with_spill(self.spill_manager(AGG_WORK_MEM)),
    ));
    self.attach_aggregate_having(&agg, group_cnt, agg_ref_li, exec)
  }

  /// Finds a pushed partial aggregate under `input`.
  ///
  /// Every `Filter` and at most one direct `Project` between the aggregate and
  /// its scan were already pushed into the DAG before the partial aggregate.
  /// The local scan now returns partial rows, so those operators must not run
  /// again on the partial layout.
  fn partial_aggregate_input(&self, input: PlanId) -> Option<(PlanId, PartialAggLayout)> {
    let plan_ref = PlanIr::as_ref(&self.plan);
    let mut current = input;
    let mut saw_project = false;
    loop {
      let layout = self.leaf.borrow().partial_agg_layout(current);
      if let Some(layout) = layout {
        return Some((current, layout));
      }
      match plan_ref.node(current) {
        Some(PlanNode::Filter { input, .. }) => current = *input,
        Some(PlanNode::Project { input, .. }) if !saw_project => {
          saw_project = true;
          current = *input;
        }
        _ => return None,
      }
    }
  }

  /// Extracts the inlined `Project` expressions sitting between `input` and a
  /// pushed partial aggregate leaf, if any.
  fn partial_aggregate_project(&self, input: PlanId) -> Option<Vec<ExprId>> {
    let plan_ref = PlanIr::as_ref(&self.plan);
    let mut current = input;
    loop {
      if self.leaf.borrow().partial_agg_layout(current).is_some() {
        return None;
      }
      match plan_ref.node(current) {
        Some(PlanNode::Filter { input, .. }) => current = *input,
        Some(PlanNode::Project { item_li, .. }) => {
          return plan_ref
            .project_item_li
            .get(item_li.start as usize..item_li.end as usize)
            .map(|slice| slice.iter().map(|item| item.expr).collect());
        }
        _ => return None,
      }
    }
  }

  /// Lowers an aggregate whose input leaf already returned partial states.
  fn build_partial_aggregate(
    &mut self,
    agg: AggregateNode,
    child: PhysExec<B>,
    layout: PartialAggLayout,
    proj_li: Option<Vec<ExprId>>,
  ) -> Result<PhysExec<B>> {
    if child.schema() != layout.out_ty.as_slice() {
      return Err(Error::Invalid(
        "partial aggregate leaf schema does not match the layout",
      ));
    }
    if !agg.grouping_set_li.is_empty() {
      return Err(Error::Invalid(
        "partial aggregate cannot carry grouping sets",
      ));
    }
    let (raw_group_li, resolved_group_li, agg_ref_li, mut spec_li, agg_ty_li, distinct_arg) = {
      let plan_ref = PlanIr::as_ref(&self.plan);
      let raw_group_li = plan_ref
        .expr_ref_li
        .get(agg.group_li.start as usize..agg.group_li.end as usize)
        .ok_or(Error::Invalid("grouping range is out of range"))?
        .to_vec();
      let resolved_group_li = match proj_li.as_deref() {
        Some(proj_li) => raw_group_li
          .iter()
          .map(|&expr| resolve_project_expr_exec(&plan_ref, expr, proj_li).unwrap_or(expr))
          .collect(),
        None => raw_group_li.clone(),
      };
      let (agg_ref_li, spec_li, agg_ty_li) = self.compile_agg_spec(&agg)?;
      let mut distinct_arg: Option<ExprId> = None;
      for &agg_ref in &agg_ref_li {
        let item = plan_ref
          .agg_item_li
          .get(agg_ref as usize)
          .ok_or(Error::Invalid("aggregate item is out of range"))?;
        if !item.distinct {
          continue;
        }
        if item.func != AggFunc::Count || item.filter.is_some() || !item.order_li.is_empty() {
          return Err(Error::Invalid(
            "partial aggregate only supports plain COUNT(DISTINCT)",
          ));
        }
        let raw_arg = item.arg.ok_or(Error::Invalid(
          "COUNT(DISTINCT) requires an argument expression",
        ))?;
        let arg = proj_li
          .as_deref()
          .and_then(|proj_li| resolve_project_expr_exec(&plan_ref, raw_arg, proj_li))
          .unwrap_or(raw_arg);
        match distinct_arg {
          Some(prev) if !expr_eq_plan(&plan_ref, prev, arg) => {
            return Err(Error::Invalid(
              "partial aggregate supports at most one DISTINCT expression",
            ));
          }
          Some(_) => {}
          None => distinct_arg = Some(arg),
        }
      }
      (
        raw_group_li,
        resolved_group_li,
        agg_ref_li,
        spec_li,
        agg_ty_li,
        distinct_arg,
      )
    };
    let (group_col_li, distinct_col, reduced_pushed_li) = {
      let plan_ref = PlanIr::as_ref(&self.plan);
      resolve_partial_group_layout(&plan_ref, &resolved_group_li, distinct_arg, &layout)?
    };
    let non_distinct_cnt = spec_li.iter().filter(|spec| !spec.distinct).count();
    if non_distinct_cnt != layout.agg_state_li.len() {
      return Err(Error::Invalid(
        "partial aggregate item layout does not match the plan",
      ));
    }
    let agg_group_li = reduced_pushed_li.as_deref().unwrap_or(&raw_group_li);
    let mut agg_out_ty = Vec::with_capacity(agg_group_li.len().saturating_add(agg_ty_li.len()));
    {
      let plan_ref = PlanIr::as_ref(&self.plan);
      for expr in agg_group_li {
        agg_out_ty.push(plan_ref.expr_ty(*expr).sql_type);
      }
    }
    agg_out_ty.extend_from_slice(&agg_ty_li);
    let mut state_iter = layout.agg_state_li.into_iter();
    for spec in &mut spec_li {
      if spec.distinct {
        let Some(distinct_slot) = distinct_col else {
          return Err(Error::Invalid(
            "partial aggregate distinct slot is missing from the layout",
          ));
        };
        spec.arg = Some(ScalarExpr::Col(distinct_slot));
        spec.delim = None;
        spec.order_li.clear();
        spec.distinct = true;
        spec.filter = None;
        spec.partial = None;
      } else {
        let Some(state) = state_iter.next() else {
          return Err(Error::Invalid(
            "partial aggregate state layout is missing an entry",
          ));
        };
        spec.arg = None;
        spec.delim = None;
        spec.order_li.clear();
        spec.distinct = false;
        spec.filter = None;
        spec.partial = Some(state);
      }
    }
    let mut exec = PhysExec::<B>::Aggregate(Box::new(
      AggregateExec::new(
        Box::new(child),
        group_col_li,
        Vec::new(),
        spec_li,
        agg_out_ty,
      )
      .with_work_mem(self.spill_budget(AGG_WORK_MEM))
      .with_spill(self.spill_manager(AGG_WORK_MEM)),
    ));
    if let Some(pushed_li) = &reduced_pushed_li {
      exec = self.wrap_reduced_group_project(
        &raw_group_li,
        &resolved_group_li,
        pushed_li,
        &agg_ty_li,
        exec,
      )?;
    }
    self.attach_aggregate_having(&agg, raw_group_li.len(), agg_ref_li, exec)
  }

  /// Restores derived grouping expressions above a reduced partial merge so
  /// output columns match `raw_group_li` and overflow errors trigger before `HAVING`.
  fn wrap_reduced_group_project(
    &self,
    raw_group_li: &[ExprId],
    resolved_group_li: &[ExprId],
    pushed_li: &[ExprId],
    agg_ty_li: &[SqlType],
    child: PhysExec<B>,
  ) -> Result<PhysExec<B>> {
    let plan_ref = PlanIr::as_ref(&self.plan);
    let mut slot_kind_li = Vec::with_capacity(resolved_group_li.len());
    let mut need_remap = false;
    for &expr in resolved_group_li {
      if let Some(pos) = pushed_li
        .iter()
        .position(|&kept| expr_eq_plan(&plan_ref, kept, expr))
      {
        slot_kind_li.push(Ok(pos));
      } else {
        need_remap = true;
        slot_kind_li.push(Err(expr));
      }
    }
    let remapped = if need_remap {
      let mut scan_to_out: HashMap<u32, u32> = HashMap::default();
      for (out_pos, &expr) in pushed_li.iter().enumerate() {
        if let Some(ExprNode::Column(scan_slot)) = plan_ref.expr.node(expr) {
          let out_slot = u32::try_from(out_pos)
            .map_err(|_| Error::Invalid("pushed group column index overflows u32"))?;
          scan_to_out.insert(*scan_slot, out_slot);
        }
      }
      let mut remapped_plan = self.plan.as_ref().clone();
      let mut visited = HashSet::default();
      for entry in &slot_kind_li {
        if let Err(expr) = *entry {
          remap_expr_col_li(&mut remapped_plan, expr, &scan_to_out, &mut visited)?;
        }
      }
      let remapped_rc = Rc::new(remapped_plan);
      let (scratch, plan_seq) = scratch_of(&remapped_rc);
      let slot = Rc::new(SlotValue {
        param_li: self.param_li.clone(),
        scratch: Some(scratch),
        plan_seq,
        subquery_shared: None,
        outer_shared: self.outer_shared.clone(),
        ..SlotValue::default()
      });
      Some((remapped_rc, slot))
    } else {
      None
    };
    let mut item_li = Vec::with_capacity(raw_group_li.len().saturating_add(agg_ty_li.len()));
    for entry in slot_kind_li {
      match entry {
        Ok(pos) => item_li.push(ScalarExpr::Col(pos)),
        Err(expr) => {
          let Some((rc, slot)) = &remapped else {
            return Err(Error::Invalid("missing remapped expression plan"));
          };
          item_li.push(ScalarExpr::Bound(Box::new(BoundScalar {
            plan: Rc::clone(rc),
            expr,
            slot: Rc::clone(slot),
          })));
        }
      }
    }
    let agg_base = pushed_li.len();
    for agg_pos in 0..agg_ty_li.len() {
      item_li.push(ScalarExpr::Col(agg_base.saturating_add(agg_pos)));
    }
    let mut final_out_ty = Vec::with_capacity(raw_group_li.len().saturating_add(agg_ty_li.len()));
    for &expr in raw_group_li {
      final_out_ty.push(plan_ref.expr_ty(expr).sql_type);
    }
    final_out_ty.extend_from_slice(agg_ty_li);
    Ok(PhysExec::<B>::Project(ProjectExec::new(
      Box::new(child),
      item_li,
      final_out_ty,
    )))
  }

  /// Attaches the optional `HAVING` filter above one aggregate operator.
  fn attach_aggregate_having(
    &mut self,
    agg: &AggregateNode,
    group_cnt: usize,
    agg_ref_li: Vec<u32>,
    mut exec: PhysExec<B>,
  ) -> Result<PhysExec<B>> {
    if let Some(having) = agg.having {
      let pred = self.lane_pred(having, SlotLane::Aggregate, group_cnt, agg_ref_li);
      let corr_li = self.correlated_subquery_li(from_ref(&having));
      if corr_li.is_empty() {
        let out_ty = exec.schema().to_vec();
        exec = PhysExec::<B>::Filter(FilterExec::new(Box::new(exec), pred, out_ty));
      } else {
        exec = self.wrap_correlated_filter(exec, pred, corr_li)?;
      }
    }
    Ok(exec)
  }
}

type PartialGroupMatch = (Vec<usize>, Option<usize>);
type ResolvedGroupLayout = (Vec<usize>, Option<usize>, Option<Vec<ExprId>>);

/// Matches `resolved_group_li` and optional `distinct_arg` against the wire
/// layout, falling back to functional-dependency reduction when derived keys
/// were omitted from the pushed `PartialAgg`.
fn resolve_partial_group_layout(
  plan: &PlanRef<'_>,
  resolved_group_li: &[ExprId],
  distinct_arg: Option<ExprId>,
  layout: &PartialAggLayout,
) -> Result<ResolvedGroupLayout> {
  if let Some((group_col_li, distinct_col)) =
    match_group_layout(plan, resolved_group_li, distinct_arg, &layout.group_col_li)
  {
    return Ok((group_col_li, distinct_col, None));
  }
  let pushed_li = reconstruct_pushed_group_li(plan, resolved_group_li)?;
  let Some((group_col_li, distinct_col)) =
    match_group_layout(plan, &pushed_li, distinct_arg, &layout.group_col_li)
  else {
    return Err(Error::Invalid(if distinct_arg.is_some() {
      "partial aggregate distinct group layout does not match the plan"
    } else {
      "partial aggregate group layout does not match the plan"
    }));
  };
  if !pushed_li
    .iter()
    .zip(&group_col_li)
    .all(|(&expr, &slot)| layout.out_ty.get(slot).copied() == Some(plan.expr_ty(expr).sql_type))
  {
    return Err(Error::Invalid("partial aggregate reduced group column type mismatch"));
  }
  Ok((group_col_li, distinct_col, Some(pushed_li)))
}

fn match_group_layout(
  plan: &PlanRef<'_>,
  group_li: &[ExprId],
  distinct_arg: Option<ExprId>,
  wire_li: &[usize],
) -> Option<PartialGroupMatch> {
  let Some(distinct_expr) = distinct_arg else {
    return (group_li.len() == wire_li.len()).then(|| (wire_li.to_vec(), None));
  };
  if let Some(pos) = group_li.iter().position(|&e| expr_eq_plan(plan, e, distinct_expr)) {
    return (group_li.len() == wire_li.len()).then(|| (wire_li.to_vec(), Some(wire_li[pos])));
  }
  (group_li.len().saturating_add(1) == wire_li.len())
    .then(|| (wire_li[..group_li.len()].to_vec(), Some(wire_li[group_li.len()])))
}

/// Reconstructs the exact deduplicated `pushed_group_li` produced by the
/// splitter's functional-dependency reduction rule.
fn reconstruct_pushed_group_li(
  plan: &PlanRef<'_>,
  resolved_group_li: &[ExprId],
) -> Result<Vec<ExprId>> {
  let mut base_col_set = HashSet::default();
  for &expr in resolved_group_li {
    if let Some(ExprNode::Column(col)) = plan.expr.node(expr) {
      base_col_set.insert(*col);
    }
  }
  if base_col_set.is_empty() {
    return Err(Error::Invalid(
      "partial aggregate group layout does not match the plan",
    ));
  }
  let mut pushed_li = Vec::with_capacity(base_col_set.len());
  let mut seen_col_set = HashSet::default();
  for &expr in resolved_group_li {
    if let Some(ExprNode::Column(col)) = plan.expr.node(expr) {
      if seen_col_set.insert(*col) {
        pushed_li.push(expr);
      }
    } else if !is_func_dep_on_cols_plan(plan, expr, &base_col_set)
      && !pushed_li.iter().any(|&kept| expr_eq_plan(plan, kept, expr))
    {
      pushed_li.push(expr);
    }
  }
  Ok(pushed_li)
}

/// Resolves an expression over a direct `Project`'s output slots into raw scan slots.
fn resolve_project_expr_exec(
  plan: &PlanRef<'_>,
  expr: ExprId,
  proj_li: &[ExprId],
) -> Option<ExprId> {
  match plan.expr.node(expr)? {
    ExprNode::Column(slot) => proj_li.get(*slot as usize).copied(),
    _ if expr_identity_on_project_exec(plan, expr, proj_li) => Some(expr),
    _ => None,
  }
}

fn expr_identity_on_project_exec(
  plan: &PlanRef<'_>,
  root: ExprId,
  proj_li: &[ExprId],
) -> bool {
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    let Some(node) = plan.expr.node(id) else {
      return false;
    };
    if let ExprNode::Column(slot) = node {
      let same = proj_li
        .get(*slot as usize)
        .and_then(|item| plan.expr.node(*item))
        .is_some_and(|item_node| matches!(item_node, ExprNode::Column(src) if *src == *slot));
      if !same {
        return false;
      }
      continue;
    }
    push_child_expr_li(plan, node, &mut stack);
  }
  true
}

fn is_func_dep_on_cols_plan(
  plan: &PlanRef<'_>,
  root: ExprId,
  base_col_set: &HashSet<u32>,
) -> bool {
  let mut stack = vec![root];
  let mut saw_col = false;
  while let Some(id) = stack.pop() {
    if plan.is_set_returning(id) {
      return false;
    }
    let Some(node) = plan.expr.node(id) else {
      return false;
    };
    match node {
      ExprNode::Column(slot) => {
        if !base_col_set.contains(slot) {
          return false;
        }
        saw_col = true;
      }
      ExprNode::Param(slot)
        if !matches!(
          plan.slot_li.get(*slot as usize),
          Some(Slot::Literal(_) | Slot::Param(_))
        ) =>
      {
        return false;
      }
      ExprNode::FuncCall { id: func_id, .. }
        if func_id.is_volatile()
          || *func_id == FuncId::ExtFunc
          || matches!(func_id, FuncId::SqlUdf(_)) =>
      {
        return false;
      }
      ExprNode::SqlUdf(_) => return false,
      _ => {}
    }
    push_child_expr_li(plan, node, &mut stack);
  }
  saw_col
}

/// Rewrites every reachable `ExprNode::Column(scan_slot)` in `plan` to its
/// corresponding `HashAggExec` output slot, visiting each `ExprId` at most once.
fn remap_expr_col_li(
  plan: &mut PlanIr,
  root: ExprId,
  scan_to_out: &HashMap<u32, u32>,
  visited: &mut HashSet<ExprId>,
) -> Result<()> {
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    if !visited.insert(id) {
      continue;
    }
    let Some(node) = plan.expr_node_li.get(id.index()).cloned() else {
      return Err(Error::Invalid("expression node is out of range"));
    };
    if let ExprNode::Column(slot) = node {
      let Some(&out_slot) = scan_to_out.get(&slot) else {
        return Err(Error::Invalid(
          "derived grouping expression references unpushed column",
        ));
      };
      if let Some(target) = plan.expr_node_li.get_mut(id.index()) {
        *target = ExprNode::Column(out_slot);
      }
      continue;
    }
    let plan_ref = PlanIr::as_ref(plan);
    push_child_expr_li(&plan_ref, &node, &mut stack);
  }
  Ok(())
}

fn push_child_expr_li(plan: &PlanRef<'_>, node: &ExprNode, stack: &mut Vec<ExprId>) {
  match node {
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
      if let Some(slice) = plan.expr.arg_slice(when_li.clone()) {
        stack.extend(slice.iter().copied());
      }
    }
    ExprNode::Coalesce(range) | ExprNode::FuncCall { arg_li: range, .. } => {
      if let Some(slice) = plan.expr.arg_slice(range.clone()) {
        stack.extend(slice.iter().copied());
      }
    }
    _ => {}
  }
}

/// Iterative structural equality check between two expressions in the same plan.
fn expr_eq_plan(plan: &PlanRef<'_>, left: ExprId, right: ExprId) -> bool {
  let mut stack = vec![(left, right)];
  while let Some((a, b)) = stack.pop() {
    if a == b {
      continue;
    }
    let (Some(na), Some(nb)) = (plan.expr.node(a), plan.expr.node(b)) else {
      return false;
    };
    match (na, nb) {
      (ExprNode::Null, ExprNode::Null) => {}
      (ExprNode::Bool(x), ExprNode::Bool(y)) if x == y => {}
      (ExprNode::Int1(x), ExprNode::Int1(y)) if x == y => {}
      (ExprNode::Uint1(x), ExprNode::Uint1(y)) if x == y => {}
      (ExprNode::Int2(x), ExprNode::Int2(y)) if x == y => {}
      (ExprNode::Uint2(x), ExprNode::Uint2(y)) if x == y => {}
      (ExprNode::Int4(x), ExprNode::Int4(y)) if x == y => {}
      (ExprNode::Uint4(x), ExprNode::Uint4(y)) if x == y => {}
      (ExprNode::Int8(x), ExprNode::Int8(y)) if x == y => {}
      (ExprNode::Uint8(x), ExprNode::Uint8(y)) if x == y => {}
      (ExprNode::Int128(x), ExprNode::Int128(y)) if x == y => {}
      (ExprNode::Uint128(x), ExprNode::Uint128(y)) if x == y => {}
      (ExprNode::Float4(x), ExprNode::Float4(y)) if x.to_bits() == y.to_bits() => {}
      (ExprNode::Float8(x), ExprNode::Float8(y)) if x.to_bits() == y.to_bits() => {}
      (ExprNode::Text(x), ExprNode::Text(y)) if x == y => {}
      (ExprNode::Bytea(x), ExprNode::Bytea(y)) if x == y => {}
      (ExprNode::Uuid(x), ExprNode::Uuid(y)) if x == y => {}
      (ExprNode::Column(x), ExprNode::Column(y)) if x == y => {}
      (ExprNode::Param(x), ExprNode::Param(y)) if x == y => {}
      (ExprNode::Unary { op: oa, arg: aa }, ExprNode::Unary { op: ob, arg: ab }) if oa == ob => {
        stack.push((*aa, *ab));
      }
      (
        ExprNode::Binary { op: oa, left: la, right: ra },
        ExprNode::Binary { op: ob, left: lb, right: rb },
      ) if oa == ob => stack.extend([(*la, *lb), (*ra, *rb)]),
      (ExprNode::And(la, ra), ExprNode::And(lb, rb))
      | (ExprNode::Or(la, ra), ExprNode::Or(lb, rb))
      | (ExprNode::NullIf(la, ra), ExprNode::NullIf(lb, rb)) => {
        stack.extend([(*la, *lb), (*ra, *rb)]);
      }
      (ExprNode::Not(xa), ExprNode::Not(xb)) => stack.push((*xa, *xb)),
      (
        ExprNode::IsDistinct { left: la, right: ra, negated: na },
        ExprNode::IsDistinct { left: lb, right: rb, negated: nb },
      ) if na == nb => stack.extend([(*la, *lb), (*ra, *rb)]),
      (
        ExprNode::Cast { arg: aa, to: ta, type_mod: ma },
        ExprNode::Cast { arg: ab, to: tb, type_mod: mb },
      ) if ta == tb && ma == mb => stack.push((*aa, *ab)),
      (ExprNode::FuncCall { id: fa, arg_li: ra }, ExprNode::FuncCall { id: fb, arg_li: rb })
        if fa == fb =>
      {
        if !push_eq_arg_li(
          plan.expr.arg_slice(ra.clone()),
          plan.expr.arg_slice(rb.clone()),
          &mut stack,
        ) {
          return false;
        }
      }
      (ExprNode::Coalesce(ra), ExprNode::Coalesce(rb)) => {
        if !push_eq_arg_li(
          plan.expr.arg_slice(ra.clone()),
          plan.expr.arg_slice(rb.clone()),
          &mut stack,
        ) {
          return false;
        }
      }
      _ => return false,
    }
  }
  true
}

fn push_eq_arg_li(
  sa: Option<&[ExprId]>,
  sb: Option<&[ExprId]>,
  stack: &mut Vec<(ExprId, ExprId)>,
) -> bool {
  let (Some(sa), Some(sb)) = (sa, sb) else {
    return false;
  };
  if sa.len() != sb.len() {
    return false;
  }
  stack.extend(sa.iter().copied().zip(sb.iter().copied()));
  true
}
