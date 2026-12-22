impl<D: SqlDialect, P: SysViewHostSpi, L, B: KvStore> Compiler<D, P, L, B>
where
  L: LeafBuilder<B>,
{
  fn build_decorrelated_in(
    &mut self,
    reference: &SubqueryRef,
    outer: &OuterRowCell,
  ) -> Result<Option<CorrelatedExecMode<B>>> {
    let expected_width = if reference.kind == SubqueryKind::In {
      1
    } else {
      reference.left_li.len()
    };
    if expected_width == 0 || reference.left_li.len() != expected_width || expected_width > 64 {
      return Ok(None);
    }
    let plan_rc = Rc::clone(&self.plan);
    let plan_ref = PlanIr::as_ref(&plan_rc);

    if !plan_uses_outer(&plan_ref, reference.plan) {
      let mut compiler = Compiler::<D, P, L, B>::with_outer(
        Rc::clone(&self.plan),
        Rc::clone(&self.leaf),
        Rc::clone(outer),
        SharedCfg {
          param_li: self.param_li.clone(),
          sys_host: self.sys_host.clone(),
          effect: self.effect.clone(),
          cte_state: self.cte_state.clone(),
          spill: SpillCfg {
            dir: self.spill_dir.clone(),
            work_mem: self.spill_work_mem,
            scan_stat: self.scan_stat.clone(),
          },
          sequence_state: self.sequence_state.clone(),
          reorder_report: self.reorder_report.clone(),
        },
      );
      let child = compiler.build(reference.plan)?;
      let child = compiler.wrap_subquery(reference.plan, child)?;
      if child.schema().len() < expected_width {
        return Ok(None);
      }
      let inner_val_li = (0..expected_width).map(ScalarExpr::Col).collect();
      let spill_schema = child.schema()[..expected_width].to_vec();
      return Ok(Some(CorrelatedExecMode::HashIn(Box::new(DecorrelatedIn {
        inner: Some(Box::new(child)),
        inner_corr_key_li: Vec::new(),
        outer_corr_key_li: Vec::new(),
        inner_val_li,
        spill_schema,
        work_mem: self.spill_budget(IN_WORK_MEM),
        spill: Some(self.spill_manager(IN_WORK_MEM)),
        state: None,
      }))));
    }

    if plan_has_deep_outer(&plan_ref, reference.plan) {
      return Ok(None);
    }

    let mut cur = reference.plan;
    loop {
      match plan_ref.node(cur) {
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
        Some(PlanNode::Distinct { input, on_li }) if on_li.start == on_li.end => {
          cur = *input;
        }
        _ => break,
      }
    }

    let mut proj_vals: Option<ProjectedValSpec> = None;
    if let Some(PlanNode::Project { input, item_li }) = plan_ref.node(cur) {
      if self.lane_info(*input).is_some() {
        return Ok(None);
      }
      let Some(item_slice) = plan_ref
        .project_item_li
        .get(item_li.start as usize..item_li.end as usize)
      else {
        return Ok(None);
      };
      if item_slice.len() != expected_width {
        return Ok(None);
      }
      let mut val_expr_li = Vec::with_capacity(expected_width);
      let mut val_ty_li = Vec::with_capacity(expected_width);
      for item in item_slice {
        if expr_uses_outer(&plan_ref, item.expr)
          || !self.correlated_subquery_li(&[item.expr]).is_empty()
          || plan_ref.is_set_returning(item.expr)
        {
          return Ok(None);
        }
        let expr = self.project_expr(item.expr);
        if expr.unnest_arg().is_some() {
          return Ok(None);
        }
        val_expr_li.push(expr);
        val_ty_li.push(plan_ref.expr_ty(item.expr).sql_type);
      }
      proj_vals = Some(ProjectedValSpec {
        expr_li: val_expr_li,
        ty_li: val_ty_li,
      });
      cur = *input;
    }

    let Some((inner, inner_corr_key_li, outer_corr_key_li, mut spill_schema, ..)) =
      self.build_decorrelated_inner_with_ty(cur, outer, false, false)?
    else {
      return Ok(None);
    };
    let (inner_val_li, val_ty_li) = match proj_vals {
      Some(spec) => (spec.expr_li, spec.ty_li),
      None => {
        if inner.schema().len() < expected_width {
          return Ok(None);
        }
        (
          (0..expected_width).map(ScalarExpr::Col).collect(),
          inner.schema()[..expected_width].to_vec(),
        )
      }
    };
    spill_schema.extend(val_ty_li);
    Ok(Some(CorrelatedExecMode::HashIn(Box::new(DecorrelatedIn {
      inner: Some(inner),
      inner_corr_key_li,
      outer_corr_key_li,
      inner_val_li,
      spill_schema,
      work_mem: self.spill_budget(IN_WORK_MEM),
      spill: Some(self.spill_manager(IN_WORK_MEM)),
      state: None,
    }))))
  }

  fn build_decorrelated_quantified(
    &mut self,
    reference: &SubqueryRef,
    outer: &OuterRowCell,
    op_code: i32,
    all: bool,
  ) -> Result<Option<CorrelatedExecMode<B>>> {
    if reference
      .left_li
      .end
      .saturating_sub(reference.left_li.start)
      != 1
    {
      return Ok(None);
    }
    if (op_code == 0 && !all) || (op_code == 1 && all) {
      return self.build_decorrelated_in(reference, outer);
    }
    if !(0..=13).contains(&op_code) {
      return Ok(None);
    }
    let plan_rc = Rc::clone(&self.plan);
    let plan_ref = PlanIr::as_ref(&plan_rc);

    if !plan_uses_outer(&plan_ref, reference.plan) {
      let mut compiler = Compiler::<D, P, L, B>::with_outer(
        Rc::clone(&self.plan),
        Rc::clone(&self.leaf),
        Rc::clone(outer),
        SharedCfg {
          param_li: self.param_li.clone(),
          sys_host: self.sys_host.clone(),
          effect: self.effect.clone(),
          cte_state: self.cte_state.clone(),
          spill: SpillCfg {
            dir: self.spill_dir.clone(),
            work_mem: self.spill_work_mem,
            scan_stat: self.scan_stat.clone(),
          },
          sequence_state: self.sequence_state.clone(),
          reorder_report: self.reorder_report.clone(),
        },
      );
      let child = compiler.build(reference.plan)?;
      let child = compiler.wrap_subquery(reference.plan, child)?;
      if child.schema().is_empty() {
        return Ok(None);
      }
      return Ok(Some(CorrelatedExecMode::HashQuantified(Box::new(
        DecorrelatedQuantified {
          inner: Some(Box::new(child)),
          inner_corr_key_li: Vec::new(),
          outer_corr_key_li: Vec::new(),
          inner_val: ScalarExpr::Col(0),
          elem_ty: reference.elem_ty,
          op_code,
          all,
          work_mem: self.spill_budget(IN_WORK_MEM),
          state: None,
        },
      ))));
    }

    if plan_has_deep_outer(&plan_ref, reference.plan) {
      return Ok(None);
    }

    let mut cur = reference.plan;
    loop {
      match plan_ref.node(cur) {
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
        Some(PlanNode::Distinct { input, on_li }) if on_li.start == on_li.end => {
          cur = *input;
        }
        _ => break,
      }
    }

    let mut proj_val: Option<ScalarExpr> = None;
    if let Some(PlanNode::Project { input, item_li }) = plan_ref.node(cur) {
      if self.lane_info(*input).is_some() {
        return Ok(None);
      }
      let Some(item_slice) = plan_ref
        .project_item_li
        .get(item_li.start as usize..item_li.end as usize)
      else {
        return Ok(None);
      };
      let [item] = item_slice else {
        return Ok(None);
      };
      if expr_uses_outer(&plan_ref, item.expr)
        || !self.correlated_subquery_li(&[item.expr]).is_empty()
        || plan_ref.is_set_returning(item.expr)
      {
        return Ok(None);
      }
      let expr = self.project_expr(item.expr);
      if expr.unnest_arg().is_some() {
        return Ok(None);
      }
      proj_val = Some(expr);
      cur = *input;
    }

    let Some((inner, inner_corr_key_li, outer_corr_key_li, ..)) =
      self.build_decorrelated_inner_with_ty(cur, outer, false, false)?
    else {
      return Ok(None);
    };
    let inner_val = match proj_val {
      Some(expr) => expr,
      None => {
        if inner.schema().is_empty() {
          return Ok(None);
        }
        ScalarExpr::Col(0)
      }
    };
    Ok(Some(CorrelatedExecMode::HashQuantified(Box::new(
      DecorrelatedQuantified {
        inner: Some(inner),
        inner_corr_key_li,
        outer_corr_key_li,
        inner_val,
        elem_ty: reference.elem_ty,
        op_code,
        all,
        work_mem: self.spill_budget(IN_WORK_MEM),
        state: None,
      },
    ))))
  }
}
