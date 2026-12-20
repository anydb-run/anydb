// Partial aggregation lowering for decorrelated `EXISTS` inner base-table scans.

type BuiltExistsPartial<B> = (Box<PhysExec<B>>, ExistsPartialAgg);

impl<D: SqlDialect, P: SysViewHostSpi, L, B: KvClient> Compiler<D, P, L, B>
where
  L: LeafBuilder<B>,
{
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
  }
}
