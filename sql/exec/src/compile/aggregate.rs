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
  /// Every `Filter` between the aggregate and its scan was already pushed into
  /// the DAG selection before the partial aggregate. The local scan now returns
  /// partial rows, so those filters must not run again on the partial layout.
  fn partial_aggregate_input(&self, input: PlanId) -> Option<(PlanId, PartialAggLayout)> {
    let plan_ref = PlanIr::as_ref(&self.plan);
    let mut current = input;
    loop {
      let layout = self.leaf.borrow().partial_agg_layout(current);
      if let Some(layout) = layout {
        return Some((current, layout));
      }
      match plan_ref.node(current) {
        Some(PlanNode::Filter { input, .. }) => current = *input,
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
    let plan_ref = PlanIr::as_ref(&self.plan);
    let group_expr_li = plan_ref
      .expr_ref_li
      .get(agg.group_li.start as usize..agg.group_li.end as usize)
      .ok_or(Error::Invalid("grouping range is out of range"))?;
    let (agg_ref_li, mut spec_li, agg_ty_li) = self.compile_agg_spec(&agg)?;
    if group_expr_li.len() != layout.group_col_li.len() {
      return Err(Error::Invalid(
        "partial aggregate group layout does not match the plan",
      ));
    }
    if spec_li.len() != layout.agg_state_li.len() {
      return Err(Error::Invalid(
        "partial aggregate item layout does not match the plan",
      ));
    }
    let mut out_ty = Vec::with_capacity(group_expr_li.len().saturating_add(agg_ty_li.len()));
    for expr in group_expr_li {
      out_ty.push(plan_ref.expr_ty(*expr).sql_type);
    }
    out_ty.extend(agg_ty_li);
    for (spec, state) in spec_li.iter_mut().zip(layout.agg_state_li) {
      spec.arg = None;
      spec.delim = None;
      spec.order_li.clear();
      spec.distinct = false;
      spec.filter = None;
      spec.partial = Some(state);
    }
    let group_cnt = group_expr_li.len();
    let exec = PhysExec::<B>::Aggregate(Box::new(
      AggregateExec::new(
        Box::new(child),
        layout.group_col_li,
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
