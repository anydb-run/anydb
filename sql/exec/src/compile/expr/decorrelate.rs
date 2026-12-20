use crate::operator::exists_int_key_kind;

/// Returns the slot form of a plan-bound direct column read.
fn direct_column_expr(expr: &ScalarExpr) -> Option<ScalarExpr> {
  let ScalarExpr::Bound(bound) = expr else {
    return None;
  };
  let plan_ref = PlanIr::as_ref(&bound.plan);
  let ExprNode::Column(col) = plan_ref.expr.node(bound.expr)? else {
    return None;
  };
  Some(ScalarExpr::Col(*col as usize))
}

/// Collapses a plan-bound direct column read into the slot form so
/// row-wise evaluation skips context setup for the common case.
fn simplify_column_expr(expr: ScalarExpr) -> ScalarExpr {
  direct_column_expr(&expr).unwrap_or(expr)
}

impl<D: SqlDialect, P: SysViewHostSpi, L, B: KvClient> Compiler<D, P, L, B>
where
  L: LeafBuilder<B>,
{
  fn expr_with_outer(&self, expr: ExprId, outer: &OuterRowCell) -> ScalarExpr {
    let plan_ref = PlanIr::as_ref(&self.plan);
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
    ScalarExpr::Bound(Box::new(BoundScalar {
      plan: Rc::clone(&self.plan),
      expr,
      slot: Rc::new(slot),
    }))
  }

  fn try_build_decorrelated(
    &mut self,
    reference: &SubqueryRef,
    outer: &OuterRowCell,
  ) -> Result<Option<CorrelatedExecMode<B>>> {
    if matches!(reference.kind, SubqueryKind::In | SubqueryKind::RowIn) {
      return self.build_decorrelated_in(reference, outer);
    }
    if let SubqueryKind::Quantified { op_code, all } = reference.kind {
      return self.build_decorrelated_quantified(reference, outer, op_code, all);
    }
    if !matches!(reference.kind, SubqueryKind::Exists | SubqueryKind::Scalar) {
      return Ok(None);
    }
    let plan_rc = Rc::clone(&self.plan);
    let plan_ref = PlanIr::as_ref(&plan_rc);
    if plan_has_deep_outer(&plan_ref, reference.plan) {
      return Ok(None);
    }

    let mut cur = reference.plan;
    if reference.kind == SubqueryKind::Scalar {
      loop {
        match plan_ref.node(cur) {
          Some(PlanNode::Limit {
            input,
            limit,
            offset,
            ties,
          }) => {
            if ties.is_some() || offset.is_some() {
              return Ok(None);
            }
            if let Some(expr) = limit
              && !self.int_const(*expr).is_ok_and(|val| val > 0)
            {
              return Ok(None);
            }
            cur = *input;
          }
          Some(PlanNode::Sort { input, key_li }) => {
            let Some(key_slice) = plan_ref
              .sort_key_li
              .get(key_li.start as usize..key_li.end as usize)
            else {
              return Ok(None);
            };
            if !key_slice
              .iter()
              .all(|key| column_of(&plan_ref, key.expr).is_some())
            {
              return Ok(None);
            }
            cur = *input;
          }
          _ => break,
        }
      }
    }

    let mut top_proj_expr: Option<TopProjExpr> = None;
    if let Some(PlanNode::Project { input, item_li }) = plan_ref.node(cur) {
      let Some(item_slice) = plan_ref
        .project_item_li
        .get(item_li.start as usize..item_li.end as usize)
      else {
        return Ok(None);
      };
      for item in item_slice {
        if !self.correlated_subquery_li(&[item.expr]).is_empty() {
          return Ok(None);
        }
        if expr_uses_outer(&plan_ref, item.expr) && reference.kind != SubqueryKind::Scalar {
          return Ok(None);
        }
      }
      if reference.kind == SubqueryKind::Scalar {
        let [single] = item_slice else {
          return Ok(None);
        };
        let uses_outer = expr_uses_outer(&plan_ref, single.expr);
        if uses_outer && expr_has_deep_outer(&plan_ref, single.expr) {
          return Ok(None);
        }
        top_proj_expr = Some(TopProjExpr {
          expr: single.expr,
          lane: self.lane_info(*input),
          uses_outer,
        });
      }
      cur = *input;
    }

    if reference.kind == SubqueryKind::Scalar {
      loop {
        match plan_ref.node(cur) {
          Some(PlanNode::Limit {
            input,
            limit,
            offset,
            ties,
          }) => {
            if ties.is_some() || offset.is_some() {
              return Ok(None);
            }
            if let Some(expr) = limit
              && !self.int_const(*expr).is_ok_and(|val| val > 0)
            {
              return Ok(None);
            }
            cur = *input;
          }
          Some(PlanNode::Sort { input, .. }) => {
            cur = *input;
          }
          _ => break,
        }
      }
    }

    if reference.kind == SubqueryKind::Exists {
      if let Some(PlanNode::Limit {
        input,
        limit,
        offset,
        ties,
      }) = plan_ref.node(cur)
      {
        if ties.is_some() || offset.is_some() {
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
      let Some((
        (inner, inner_key_li, outer_key_li, corr_ty_li, residual, prefix_probe, partial_agg),
        outer_corr_ty_li,
      )) = self.build_decorrelated_inner_full(cur, outer, true, true)?
      else {
        return Ok(None);
      };
      let int_key_kind = match (corr_ty_li.as_slice(), outer_corr_ty_li.as_slice()) {
        ([inner_ty], [outer_ty]) => exists_int_key_kind(*inner_ty, *outer_ty),
        _ => None,
      };
      let (payload_li, residual) = match residual {
        Some(residual) => (residual.payload_li, Some(residual.predicate)),
        None => (Vec::new(), None),
      };
      let prefix_probe = prefix_probe.map(Box::new);
      return Ok(Some(CorrelatedExecMode::HashExists(Box::new(
        DecorrelatedExists {
          inner: Some(inner),
          inner_key_li,
          outer_key_li,
          set: None,
          payload_li,
          residual,
          row_map: None,
          partial_agg,
          prefix_probe,
          int_key_kind,
          int_table: None,
          seen_prefix_key_cnt: 0,
          hash_fallback_disabled: false,
        },
      ))));
    }

    let Some(PlanNode::Aggregate(agg)) = plan_ref.node(cur).cloned() else {
      return Ok(None);
    };
    if agg.grouping_set_li.iter().any(|set| !set.is_empty()) {
      return Ok(None);
    }
    if let Some(having_expr) = agg.having
      && (expr_uses_outer(&plan_ref, having_expr)
        || !self.correlated_subquery_li(&[having_expr]).is_empty())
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
    let (agg_ref_li, mut agg_li, agg_out_ty) = self.compile_agg_spec(&agg)?;
    for spec in &mut agg_li {
      spec.arg = spec.arg.take().map(simplify_column_expr);
      spec.delim = spec.delim.take().map(simplify_column_expr);
      for key in &mut spec.order_li {
        if let Some(col) = direct_column_expr(&key.expr) {
          key.expr = col;
        }
      }
    }
    let (inner, inner_key_li, outer_key_li) =
      match self.build_decorrelated_inner(agg.input, outer)? {
        Some((inner, inner_key_li, outer_key_li)) => (
          inner,
          inner_key_li
            .into_iter()
            .map(simplify_column_expr)
            .collect::<Vec<_>>(),
          outer_key_li,
        ),
        None => return Ok(None),
      };
    let partial_layout = self
      .partial_aggregate_input(agg.input)
      .map(|(_, layout)| layout);

    let group_slice = plan_ref
      .expr_ref_li
      .get(agg.group_li.start as usize..agg.group_li.end as usize)
      .ok_or(Error::Invalid("group range is out of range"))?;
    let mut group_expr_li = Vec::with_capacity(group_slice.len());
    for &g_expr in group_slice {
      if expr_uses_outer(&plan_ref, g_expr) || !self.correlated_subquery_li(&[g_expr]).is_empty() {
        return Ok(None);
      }
      let Some(g_col) = column_of(&plan_ref, g_expr) else {
        return Ok(None);
      };
      // Every explicit GROUP BY column must match an inner equality correlation key
      // so each outer row maps to at most one group.
      if !inner_key_li.iter().any(|key| match key {
        ScalarExpr::Col(slot) => *slot == g_col,
        ScalarExpr::Bound(bound) => {
          column_of(&PlanIr::as_ref(&bound.plan), bound.expr) == Some(g_col)
        }
        _ => false,
      }) {
        return Ok(None);
      }
      group_expr_li.push(simplify_column_expr(self.expr(g_expr)));
    }

    let group_len = group_expr_li.len();
    let having = agg
      .having
      .map(|expr| self.lane_pred(expr, SlotLane::Aggregate, group_len, agg_ref_li.clone()));
    let (top_project, top_project_uses_outer) = match top_proj_expr {
      Some(TopProjExpr {
        expr,
        lane,
        uses_outer,
      }) => {
        let bound = if uses_outer {
          self.expr_with_outer(expr, outer)
        } else {
          self.expr(expr)
        };
        let wrapped = match lane {
          Some((lane, base, index_li)) => ScalarExpr::lane_bound(bound, lane, base, index_li),
          None => bound,
        };
        (Some(wrapped), uses_outer)
      }
      None => (None, false),
    };
    let fast_probe = !top_project_uses_outer
      && outer_key_li
        .iter()
        .all(|key| matches!(key, OuterKeyExpr::Col(_)));
    Ok(Some(CorrelatedExecMode::HashScalarAgg(Box::new(
      DecorrelatedScalarAgg {
        inner: Some(inner),
        inner_key_li,
        outer_key_li,
        group_expr_li,
        agg_li,
        agg_out_ty,
        having,
        top_project,
        top_project_uses_outer,
        result_map: None,
        result_agg_map: None,
        empty_value: OwnedDatum::Null,
        empty_agg_row: None,
        fast_probe,
        partial_layout,
      },
    ))))
  }
}
