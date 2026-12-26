// Aggregate lowering split out of the main plan walker.

/// Whether one aggregate function keeps `O(1)` state per group.
fn stream_agg_func_bounded(func: AggFunc) -> bool {
  !matches!(
    func,
    AggFunc::StringAgg
      | AggFunc::ArrayAgg
      | AggFunc::JsonbAgg
      | AggFunc::JsonbObjectAgg
      | AggFunc::JsonAgg
      | AggFunc::JsonObjectAgg
      | AggFunc::PercentileCont
      | AggFunc::PercentileDisc
  )
}

impl<D: SqlDialect, P: SysViewHostSpi, L, B: KvStore> Compiler<D, P, L, B>
where
  L: LeafBuilder<B>,
{
  fn build_aggregate(&mut self, agg: AggregateNode) -> Result<PhysExec<B>> {
    let streamed = self.aggregate_stream_eligible(&agg)?;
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
      .with_streamed(streamed)
      .with_work_mem(self.spill_budget(AGG_WORK_MEM))
      .with_spill(self.spill_manager(AGG_WORK_MEM)),
    ));
    self.attach_aggregate_having(&agg, group_cnt, agg_ref_li, exec)
  }

  /// Checks whether the aggregate input leaf physically guarantees contiguous
  /// grouping keys so `AggregateExec` can run in `O(1)` streaming mode.
  fn aggregate_stream_eligible(&mut self, agg: &AggregateNode) -> Result<bool> {
    if !agg.grouping_set_li.is_empty() {
      return Ok(false);
    }
    {
      let plan_ref = PlanIr::as_ref(&self.plan);
      let Some(agg_ref_li) = plan_ref
        .agg_ref_li
        .get(agg.agg_li.start as usize..agg.agg_li.end as usize)
      else {
        return Ok(false);
      };
      for &index in agg_ref_li {
        let Some(item) = plan_ref.agg_item_li.get(index as usize) else {
          return Ok(false);
        };
        if item.distinct || !stream_agg_func_bounded(item.func) {
          return Ok(false);
        }
      }
    }
    let contract = {
      let plan_ref = PlanIr::as_ref(&self.plan);
      let Some(group_expr_li) = plan_ref
        .expr_ref_li
        .get(agg.group_li.start as usize..agg.group_li.end as usize)
      else {
        return Ok(false);
      };
      if group_expr_li.is_empty() {
        return Ok(false);
      }
      if !group_expr_li
        .iter()
        .all(|&expr| stream_agg_key_ty_safe(plan_ref.expr_ty(expr).sql_type))
      {
        return Ok(false);
      }
      resolve_group_order(&plan_ref, agg.input, group_expr_li)
    };
    let Some(contract) = contract else {
      return Ok(false);
    };
    self.runtime_ordered_group_input(&contract)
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
