// Aggregate lowering split out of the main plan walker.

impl<D: SqlDialect, P: SysViewHostSpi, L, B: KvClient> Compiler<D, P, L, B>
where
  L: LeafBuilder<B>,
{
  fn build_aggregate(&mut self, agg: AggregateNode) -> Result<PhysExec<B>> {
    if let Some((scan_id, layout)) = self.partial_aggregate_input(agg.input) {
      let child = self.build(scan_id)?;
      return self.build_partial_aggregate(agg, child, layout);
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
      let base = child_width.saturating_add(group_extra_cnt);
      let mut arg_extra_li = Vec::with_capacity(agg_ref_li.len());
      let mut delim_extra_li = Vec::with_capacity(agg_ref_li.len());
      let mut filter_extra_li = Vec::with_capacity(agg_ref_li.len());
      let mut pos = base;
      for index in &agg_ref_li {
        let item = plan_ref
          .agg_item_li
          .get(*index as usize)
          .ok_or(Error::Invalid("aggregate item is out of range"))?;
        let entry = item
          .arg
          .filter(|expr| !self.correlated_subquery_li(from_ref(expr)).is_empty())
          .map(|expr| {
            let entry = (expr, pos);
            pos = pos.saturating_add(1);
            entry
          });
        arg_extra_li.push(entry);
      }
      for index in &agg_ref_li {
        let item = plan_ref
          .agg_item_li
          .get(*index as usize)
          .ok_or(Error::Invalid("aggregate item is out of range"))?;
        let entry = item
          .delim
          .filter(|expr| !self.correlated_subquery_li(from_ref(expr)).is_empty())
          .map(|expr| {
            let entry = (expr, pos);
            pos = pos.saturating_add(1);
            entry
          });
        delim_extra_li.push(entry);
      }
      for index in &agg_ref_li {
        let item = plan_ref
          .agg_item_li
          .get(*index as usize)
          .ok_or(Error::Invalid("aggregate item is out of range"))?;
        let entry = item
          .filter
          .filter(|expr| !self.correlated_subquery_li(from_ref(expr)).is_empty())
          .map(|expr| {
            let entry = (expr, pos);
            pos = pos.saturating_add(1);
            entry
          });
        filter_extra_li.push(entry);
      }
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
    let append_cnt = extra_expr_li
      .len()
      .saturating_add(arg_extra_li.iter().filter(|entry| entry.is_some()).count())
      .saturating_add(
        delim_extra_li
          .iter()
          .filter(|entry| entry.is_some())
          .count(),
      )
      .saturating_add(
        filter_extra_li
          .iter()
          .filter(|entry| entry.is_some())
          .count(),
      );
    if append_cnt > 0 {
      let mut item_li = Vec::with_capacity(child_width.saturating_add(append_cnt));
      for col in 0..child_width {
        item_li.push(ScalarExpr::Col(col));
      }
      for expr in &extra_expr_li {
        item_li.push(self.expr(*expr));
      }
      for (expr, _) in arg_extra_li.iter().flatten() {
        item_li.push(self.expr(*expr));
      }
      for (expr, _) in delim_extra_li.iter().flatten() {
        item_li.push(self.expr(*expr));
      }
      for (expr, _) in filter_extra_li.iter().flatten() {
        item_li.push(self.expr(*expr));
      }
      let mut out_ty = child.schema().to_vec();
      out_ty.extend(extra_ty_li);
      for (expr, _) in arg_extra_li.iter().flatten() {
        out_ty.push(PlanIr::as_ref(&self.plan).expr_ty(*expr).sql_type);
      }
      for (expr, _) in delim_extra_li.iter().flatten() {
        out_ty.push(PlanIr::as_ref(&self.plan).expr_ty(*expr).sql_type);
      }
      for (expr, _) in filter_extra_li.iter().flatten() {
        out_ty.push(PlanIr::as_ref(&self.plan).expr_ty(*expr).sql_type);
      }
      let mut corr_li = Vec::new();
      for expr in &extra_expr_li {
        corr_li.extend(self.correlated_subquery_li(from_ref(expr)));
      }
      for (expr, _) in arg_extra_li.iter().flatten() {
        corr_li.extend(self.correlated_subquery_li(from_ref(expr)));
      }
      for (expr, _) in delim_extra_li.iter().flatten() {
        corr_li.extend(self.correlated_subquery_li(from_ref(expr)));
      }
      for (expr, _) in filter_extra_li.iter().flatten() {
        corr_li.extend(self.correlated_subquery_li(from_ref(expr)));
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

  /// Lowers an aggregate whose input leaf already returned partial states.
  fn build_partial_aggregate(
    &mut self,
    agg: AggregateNode,
    child: PhysExec<B>,
    layout: PartialAggLayout,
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
    let (group_expr_li, agg_ref_li, mut spec_li, agg_ty_li, distinct_arg) = {
      let plan_ref = PlanIr::as_ref(&self.plan);
      let group_expr_li = plan_ref
        .expr_ref_li
        .get(agg.group_li.start as usize..agg.group_li.end as usize)
        .ok_or(Error::Invalid("grouping range is out of range"))?
        .to_vec();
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
        let arg = item.arg.ok_or(Error::Invalid(
          "COUNT(DISTINCT) requires an argument expression",
        ))?;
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
      (group_expr_li, agg_ref_li, spec_li, agg_ty_li, distinct_arg)
    };
    let (group_col_li, distinct_col) = if let Some(distinct_expr) = distinct_arg {
      let plan_ref = PlanIr::as_ref(&self.plan);
      let existing_pos = group_expr_li
        .iter()
        .position(|&group_expr| expr_eq_plan(&plan_ref, group_expr, distinct_expr));
      if let Some(pos) = existing_pos {
        if group_expr_li.len() != layout.group_col_li.len() {
          return Err(Error::Invalid(
            "partial aggregate group layout does not match the plan",
          ));
        }
        (layout.group_col_li.clone(), Some(layout.group_col_li[pos]))
      } else {
        if group_expr_li.len().saturating_add(1) != layout.group_col_li.len() {
          return Err(Error::Invalid(
            "partial aggregate distinct group layout does not match the plan",
          ));
        }
        let distinct_slot = layout.group_col_li[group_expr_li.len()];
        (
          layout.group_col_li[..group_expr_li.len()].to_vec(),
          Some(distinct_slot),
        )
      }
    } else {
      if group_expr_li.len() != layout.group_col_li.len() {
        return Err(Error::Invalid(
          "partial aggregate group layout does not match the plan",
        ));
      }
      (layout.group_col_li, None)
    };
    let non_distinct_cnt = spec_li.iter().filter(|spec| !spec.distinct).count();
    if non_distinct_cnt != layout.agg_state_li.len() {
      return Err(Error::Invalid(
        "partial aggregate item layout does not match the plan",
      ));
    }
    let mut out_ty = Vec::with_capacity(group_expr_li.len().saturating_add(agg_ty_li.len()));
    {
      let plan_ref = PlanIr::as_ref(&self.plan);
      for expr in &group_expr_li {
        out_ty.push(plan_ref.expr_ty(*expr).sql_type);
      }
    }
    out_ty.extend(agg_ty_li);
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
    let group_cnt = group_expr_li.len();
    let exec = PhysExec::<B>::Aggregate(Box::new(
      AggregateExec::new(
        Box::new(child),
        group_col_li,
        Vec::new(),
        spec_li,
        out_ty,
      )
      .with_work_mem(self.spill_budget(AGG_WORK_MEM))
      .with_spill(self.spill_manager(AGG_WORK_MEM)),
    ));
    self.attach_aggregate_having(&agg, group_cnt, agg_ref_li, exec)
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
      (
        ExprNode::Unary { op: op_a, arg: arg_a },
        ExprNode::Unary { op: op_b, arg: arg_b },
      ) if op_a == op_b => stack.push((*arg_a, *arg_b)),
      (
        ExprNode::Binary {
          op: op_a,
          left: la,
          right: ra,
        },
        ExprNode::Binary {
          op: op_b,
          left: lb,
          right: rb,
        },
      ) if op_a == op_b => {
        stack.push((*la, *lb));
        stack.push((*ra, *rb));
      }
      (ExprNode::And(la, ra), ExprNode::And(lb, rb))
      | (ExprNode::Or(la, ra), ExprNode::Or(lb, rb)) => {
        stack.push((*la, *lb));
        stack.push((*ra, *rb));
      }
      (ExprNode::Not(xa), ExprNode::Not(xb)) => stack.push((*xa, *xb)),
      (
        ExprNode::IsDistinct {
          left: la,
          right: ra,
          negated: na,
        },
        ExprNode::IsDistinct {
          left: lb,
          right: rb,
          negated: nb,
        },
      ) if na == nb => {
        stack.push((*la, *lb));
        stack.push((*ra, *rb));
      }
      (
        ExprNode::Cast {
          arg: aa,
          to: ta,
          type_mod: ma,
        },
        ExprNode::Cast {
          arg: ab,
          to: tb,
          type_mod: mb,
        },
      ) if ta == tb && ma == mb => stack.push((*aa, *ab)),
      (
        ExprNode::FuncCall {
          id: fa,
          arg_li: ra,
        },
        ExprNode::FuncCall {
          id: fb,
          arg_li: rb,
        },
      ) if fa == fb => {
        let (Some(sa), Some(sb)) = (
          plan.expr.arg_slice(ra.clone()),
          plan.expr.arg_slice(rb.clone()),
        ) else {
          return false;
        };
        if sa.len() != sb.len() {
          return false;
        }
        for (&ca, &cb) in sa.iter().zip(sb.iter()) {
          stack.push((ca, cb));
        }
      }
      (ExprNode::Coalesce(ra), ExprNode::Coalesce(rb)) => {
        let (Some(sa), Some(sb)) = (
          plan.expr.arg_slice(ra.clone()),
          plan.expr.arg_slice(rb.clone()),
        ) else {
          return false;
        };
        if sa.len() != sb.len() {
          return false;
        }
        for (&ca, &cb) in sa.iter().zip(sb.iter()) {
          stack.push((ca, cb));
        }
      }
      (ExprNode::NullIf(la, ra), ExprNode::NullIf(lb, rb)) => {
        stack.push((*la, *lb));
        stack.push((*ra, *rb));
      }
      _ => return false,
    }
  }
  true
}
