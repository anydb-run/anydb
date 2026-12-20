// Partial aggregation lowering for decorrelated `EXISTS` inner base-table scans.

type BuiltExistsPartial<B> = (Box<PhysExec<B>>, ExistsPartialAgg);
type BuiltSemiPartial<B> = (Box<PhysExec<B>>, Vec<ScalarExpr>, Option<Predicate>);

impl<D: SqlDialect, P: SysViewHostSpi, L, B: KvClient> Compiler<D, P, L, B>
where
  L: LeafBuilder<B>,
{
  /// Replaces a `Semi`/`AntiSemi` join's base-table right scan with a TiKV
  /// `PartialAgg` leaf (`GROUP BY key` or `GROUP BY key, MIN/MAX(val)`).
  ///
  /// Because `EXISTS` over region partitions is a disjunction and `MIN`/`MAX`
  /// is a monoid homomorphism, evaluating the rewritten bound predicate on
  /// each partial aggregate row in the hash bucket preserves exact SQL 3VL.
  fn try_build_semi_partial_agg(
    &mut self,
    right_id: PlanId,
    left_schema: &[SqlType],
    right_schema: &[SqlType],
    build_key_li: &[ScalarExpr],
    residual_li: &[ExprId],
  ) -> Result<Option<BuiltSemiPartial<B>>> {
    if build_key_li.is_empty() || !matches!(self.plan.node(right_id), Some(PlanNode::Scan(_))) {
      return Ok(None);
    }
    let mut key_slot_li = Vec::with_capacity(build_key_li.len());
    for expr in build_key_li {
      let Some(slot) = direct_col_slot(expr) else {
        return Ok(None);
      };
      let Ok(slot_u32) = u32::try_from(slot) else {
        return Ok(None);
      };
      key_slot_li.push(slot_u32);
    }
    let left_len = left_schema.len();
    let bound_spec = match residual_li {
      [] => None,
      [expr_id] => {
        let Some(ExprNode::Binary { op, left, right }) =
          self.plan.expr_node_li.get(expr_id.index())
        else {
          return Ok(None);
        };
        let (
          Some(ExprNode::Column(lhs_col)),
          Some(ExprNode::Column(rhs_col)),
        ) = (
          self.plan.expr_node_li.get(left.index()),
          self.plan.expr_node_li.get(right.index()),
        ) else {
          return Ok(None);
        };
        let (l_idx, r_idx) = (*lhs_col as usize, *rhs_col as usize);
        let (outer_col, val_slot, canon_op) = if l_idx >= left_len && r_idx < left_len {
          (r_idx, l_idx - left_len, *op)
        } else if r_idx >= left_len && l_idx < left_len {
          let flipped = match op {
            BinaryOp::Lt => BinaryOp::Gt,
            BinaryOp::Le => BinaryOp::Ge,
            BinaryOp::Gt => BinaryOp::Lt,
            BinaryOp::Ge => BinaryOp::Le,
            BinaryOp::Ne => BinaryOp::Ne,
            _ => return Ok(None),
          };
          (l_idx, r_idx - left_len, flipped)
        } else {
          return Ok(None);
        };
        let bound_op = match canon_op {
          BinaryOp::Ne => ExistsBoundOp::MinMax,
          BinaryOp::Lt | BinaryOp::Le => ExistsBoundOp::Min,
          BinaryOp::Gt | BinaryOp::Ge => ExistsBoundOp::Max,
          _ => return Ok(None),
        };
        let Some(&val_ty) = right_schema.get(val_slot) else {
          return Ok(None);
        };
        if left_schema.get(outer_col) != Some(&val_ty) {
          return Ok(None);
        }
        let Ok(val_slot_u32) = u32::try_from(val_slot) else {
          return Ok(None);
        };
        Some((outer_col, canon_op, (val_slot_u32, val_ty, bound_op)))
      }
      _ => return Ok(None),
    };
    let raw_target_li: [(u32, SqlType, ExistsBoundOp); 1];
    let target_slice = match bound_spec {
      None => &[][..],
      Some((_, _, target)) => {
        raw_target_li = [target];
        &raw_target_li[..]
      }
    };
    let col_hint_li: Vec<ColumnHint> = right_schema
      .iter()
      .map(|&ty| ColumnHint::new(ty))
      .collect();
    let plan_ref = PlanIr::as_ref(&self.plan);
    let Some(spec) = ExistsPartialAggSpec::analyze_bounds(
      &plan_ref,
      right_id,
      &key_slot_li,
      target_slice,
      &col_hint_li,
    ) else {
      return Ok(None);
    };
    let Some((partial_exec, layout)) = self
      .leaf
      .borrow_mut()
      .build_exists_partial_agg_leaf(&plan_ref, right_id, &spec)?
    else {
      return Ok(None);
    };
    let Some(exists_partial) =
      validate_exists_partial_layout(&spec, partial_exec.schema(), &layout)
    else {
      return Ok(None);
    };
    let new_build_key_li = exists_partial
      .key_col_li
      .iter()
      .map(|&c| ScalarExpr::Col(c))
      .collect();
    let rewritten_pred = match bound_spec {
      None => None,
      Some((outer_col, canon_op, _)) => {
        let outer = ScalarExpr::Col(outer_col);
        match (canon_op, exists_partial.min_col, exists_partial.max_col) {
          (BinaryOp::Ne, Some(min_c), Some(max_c)) => Some(Predicate::Or(vec![
            Predicate::Ne(ScalarExpr::Col(left_len + min_c), outer.clone()),
            Predicate::Ne(ScalarExpr::Col(left_len + max_c), outer),
          ])),
          (BinaryOp::Lt, Some(min_c), _) => {
            Some(Predicate::Lt(ScalarExpr::Col(left_len + min_c), outer))
          }
          (BinaryOp::Le, Some(min_c), _) => {
            Some(Predicate::Le(ScalarExpr::Col(left_len + min_c), outer))
          }
          (BinaryOp::Gt, _, Some(max_c)) => {
            Some(Predicate::Gt(ScalarExpr::Col(left_len + max_c), outer))
          }
          (BinaryOp::Ge, _, Some(max_c)) => {
            Some(Predicate::Ge(ScalarExpr::Col(left_len + max_c), outer))
          }
          _ => return Ok(None),
        }
      }
    };
    Ok(Some((partial_exec, new_build_key_li, rewritten_pred)))
  }

  /// Attempts to replace a decorrelated `EXISTS` base-table scan with a
  /// pre-aggregated leaf (`GROUP BY key` or `GROUP BY key, MIN(val), MAX(val)`).
  ///
  /// Returns `Ok(None)` whenever the shape, types, or leaf builder do not
  /// support `PartialAgg` pushdown, preserving the existing raw scan path.
  fn try_build_exists_partial_agg(
    &mut self,
    clean_rc: &Rc<PlanIr>,
    scan_id: PlanId,
    inner_schema: &[SqlType],
    inner_key_li: &[ScalarExpr],
    residual: Option<&DecorrelatedResidual>,
  ) -> Result<Option<BuiltExistsPartial<B>>> {
    let mut key_slot_li = Vec::with_capacity(inner_key_li.len());
    for expr in inner_key_li {
      let Some(slot) = direct_col_slot(expr) else {
        return Ok(None);
      };
      let Ok(slot_u32) = u32::try_from(slot) else {
        return Ok(None);
      };
      key_slot_li.push(slot_u32);
    }
    let val_spec = match residual {
      None => None,
      Some(residual) => {
        let Some((_, val_ty)) =
          exists_ne_outer_col_ty(&residual.predicate, residual.payload_li.len())
        else {
          return Ok(None);
        };
        let Some(val_expr) = residual.payload_li.first() else {
          return Ok(None);
        };
        let Some(val_slot) = direct_col_slot(val_expr) else {
          return Ok(None);
        };
        let Ok(val_slot_u32) = u32::try_from(val_slot) else {
          return Ok(None);
        };
        Some((val_slot_u32, val_ty))
      }
    };
    let col_hint_li: Vec<ColumnHint> = inner_schema
      .iter()
      .map(|&ty| ColumnHint::new(ty))
      .collect();
    let clean_ref = PlanIr::as_ref(clean_rc);
    let Some(spec) =
      analyze_exists_partial_agg(&clean_ref, scan_id, &key_slot_li, val_spec, &col_hint_li)
    else {
      return Ok(None);
    };
    let extended = clean_rc.expr_node_li.len() > self.plan.expr_node_li.len();
    let built_opt = if extended {
      let orig = Rc::clone(&self.plan);
      let mut leaf = self.leaf.borrow_mut();
      leaf.sync_plan(clean_rc);
      let res = leaf.build_exists_partial_agg_leaf(&clean_ref, scan_id, &spec);
      leaf.sync_plan(&orig);
      res?
    } else {
      self
        .leaf
        .borrow_mut()
        .build_exists_partial_agg_leaf(&clean_ref, scan_id, &spec)?
    };
    let Some((partial_exec, layout)) = built_opt else {
      return Ok(None);
    };
    let Some(exists_partial) = validate_exists_partial_layout(&spec, partial_exec.schema(), &layout)
    else {
      return Ok(None);
    };
    Ok(Some((partial_exec, exists_partial)))
  }
}

/// Verifies that a leaf-provided `PartialAggLayout` matches the requested
/// `ExistsPartialAggSpec` and stays inside output column bounds.
fn validate_exists_partial_layout(
  spec: &ExistsPartialAggSpec,
  exec_schema: &[SqlType],
  layout: &PartialAggLayout,
) -> Option<ExistsPartialAgg> {
  if exec_schema != layout.out_ty.as_slice() {
    return None;
  }
  let width = layout.out_ty.len();
  if layout.group_col_li.len() != spec.key_slot_li.len()
    || layout.group_col_li.iter().any(|&col| col >= width)
  {
    return None;
  }
  match spec.kind {
    ExistsPartialAggKind::Dedupe => {
      if !layout.agg_state_li.is_empty() {
        return None;
      }
      Some(ExistsPartialAgg {
        key_col_li: layout.group_col_li.clone(),
        min_col: None,
        max_col: None,
      })
    }
    ExistsPartialAggKind::Min => {
      let [state] = layout.agg_state_li.as_slice() else {
        return None;
      };
      if state.sum >= width {
        return None;
      }
      Some(ExistsPartialAgg {
        key_col_li: layout.group_col_li.clone(),
        min_col: Some(state.sum),
        max_col: None,
      })
    }
    ExistsPartialAggKind::Max => {
      let [state] = layout.agg_state_li.as_slice() else {
        return None;
      };
      if state.sum >= width {
        return None;
      }
      Some(ExistsPartialAgg {
        key_col_li: layout.group_col_li.clone(),
        min_col: None,
        max_col: Some(state.sum),
      })
    }
    ExistsPartialAggKind::MinMax => {
      let [min_state, max_state] = layout.agg_state_li.as_slice() else {
        return None;
      };
      if min_state.sum >= width || max_state.sum >= width {
        return None;
      }
      Some(ExistsPartialAgg {
        key_col_li: layout.group_col_li.clone(),
        min_col: Some(min_state.sum),
        max_col: Some(max_state.sum),
      })
    }
    ExistsPartialAggKind::Multi => None,
  }
}
