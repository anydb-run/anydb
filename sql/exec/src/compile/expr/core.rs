use crate::dml::DmlCorrelatedSubquery;

/// Per-row correlated plans plus the outer-row cell they share.
type CorrelatedPlanBuild<B> = (Vec<CorrelatedSubqueryPlan<B>>, OuterRowCell);
type DecorrelatedInnerTyped<B> = (
  Box<PhysExec<B>>,
  Vec<ScalarExpr>,
  Vec<OuterKeyExpr>,
  Vec<SqlType>,
  Option<DecorrelatedResidual>,
  Option<PkExistsProbe<B>>,
  Option<ExistsPartialAgg>,
);

/// Residual predicate and compact inner payload for a decorrelated `EXISTS`.
struct DecorrelatedResidual {
  payload_li: Vec<ScalarExpr>,
  predicate: Predicate,
}

struct TopProjExpr {
  expr: ExprId,
  lane: Option<LaneInfo>,
  uses_outer: bool,
}

struct ProjectedValSpec {
  expr_li: Vec<ScalarExpr>,
  ty_li: Vec<SqlType>,
}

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
      && (arg_li.end == arg_li.start.saturating_add(1)
        || matches!(*id, FuncId::GenerateSubscripts | FuncId::GenerateSeries))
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
        | FuncId::GenerateSeries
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
          || (matches!(
            reference.kind,
            SubqueryKind::In | SubqueryKind::RowIn | SubqueryKind::Quantified { .. }
          ) && plan_ref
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
}
