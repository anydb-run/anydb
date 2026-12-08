//! Table-function, extended-function and subquery evaluation.

use super::*;

impl PlSessionHost {
  pub(crate) fn eval_table_func(
    &mut self,
    plan: &PlanRef<'_>,
    func: &anydb_plan::TableFuncNode,
    slot: &SlotValue,
  ) -> PlResult<(String, Vec<DataRow>)> {
    let expr_li = plan
      .expr_ref_li
      .get(func.arg_li.start as usize..func.arg_li.end as usize)
      .ok_or_else(|| PlError::raise("XX000", "table function argument range invalid"))?
      .to_vec();
    let mut eval_arg_li = Vec::with_capacity(expr_li.len());
    for expr in expr_li {
      eval_arg_li.push(self.eval_expr_in_host(plan, expr, &[], slot)?);
    }
    if func.func == TableFunc::ExtSrf {
      let fname = func.ext_func_name.as_ref().map_or("", LocalHipStr::as_str);
      let raw_row_li = self.eval_ext_srf(fname, &eval_arg_li)?;
      let base_col_li = func.col_len.max(1) as usize;
      let mut row_li = Vec::with_capacity(raw_row_li.len());
      for (row_idx, mut row) in raw_row_li.into_iter().enumerate() {
        while row.len() < base_col_li {
          row.push(OwnedDatum::Null);
        }
        if func.ordinality {
          row.truncate(base_col_li);
          row.push(OwnedDatum::Int8(
            i64::try_from(row_idx + 1).unwrap_or(i64::MAX),
          ));
        }
        row_li.push(row);
      }
      return Ok((format!("SELECT {}", row_li.len()), row_li));
    }
    let col_li: Vec<Vec<OwnedDatum>> = match func.func {
      TableFunc::GenerateSeries => {
        vec![generate_series(&eval_arg_li).map_err(pl_host_error)?]
      }
      TableFunc::Unnest | TableFunc::RowsFrom => eval_arg_li.iter().map(datum_element_li).collect(),
      TableFunc::JsonbEach | TableFunc::JsonbEachText => {
        jsonb_each_col_li(func.func, eval_arg_li.first().cloned()).map_err(pl_host_error)?
      }
      TableFunc::JsonbArrayElements | TableFunc::JsonbArrayElementsText => {
        vec![
          jsonb_array_element_li(func.func, eval_arg_li.first().cloned()).map_err(pl_host_error)?,
        ]
      }
      TableFunc::JsonbObjectKeys => {
        vec![jsonb_object_key_li(eval_arg_li.first().cloned()).map_err(pl_host_error)?]
      }
      TableFunc::ExtSrf => {
        return Err(PlError::raise(
          "0A000",
          "extended set-returning function reached generic table-function evaluation",
        ));
      }
    };
    let row_cnt = col_li.iter().map(Vec::len).max().unwrap_or(0);
    let col_cnt = (col_li.len() + usize::from(func.ordinality)).max(func.col_len as usize);
    let mut row_li = Vec::with_capacity(row_cnt);
    for row_idx in 0..row_cnt {
      let mut row = Vec::with_capacity(col_cnt);
      for col in &col_li {
        row.push(col.get(row_idx).cloned().unwrap_or(OwnedDatum::Null));
      }
      if func.ordinality {
        row.push(OwnedDatum::Int8(
          i64::try_from(row_idx + 1).unwrap_or(i64::MAX),
        ));
      }
      while row.len() < col_cnt {
        row.push(OwnedDatum::Null);
      }
      row_li.push(row);
    }
    Ok((format!("SELECT {}", row_li.len()), row_li))
  }

  pub(crate) fn slot_for_row<'a>(
    &mut self,
    plan: &PlanRef<'_>,
    expr: ExprId,
    row: &[OwnedDatum],
    slot: &'a SlotValue,
  ) -> PlResult<Cow<'a, SlotValue>> {
    if row.is_empty() || !expr_has_subquery(plan, expr) {
      return Ok(Cow::Borrowed(slot));
    }
    // Evaluate only the subqueries this expression actually references. The
    // old code re-ran every slot of the plan, which recursed forever on
    // mutually nested `EXISTS` chains and re-aligned `OuterRef` depths wrongly.
    let reference_li = anydb_exec::expr_subquery_li(plan, expr);
    if reference_li.is_empty() {
      return Ok(Cow::Borrowed(slot));
    }
    let subquery_li = self.eval_subquery_li_with_outer(plan, Some(row), slot, &reference_li)?;
    let mut updated = slot.clone();
    updated.subquery_li = subquery_li;
    Ok(Cow::Owned(updated))
  }

  pub(crate) fn predicate_holds_in_host(
    &mut self,
    plan: &PlanRef<'_>,
    expr: ExprId,
    row: &[OwnedDatum],
    slot: &SlotValue,
  ) -> PlResult<bool> {
    let slot = self.slot_for_row(plan, expr, row, slot)?;
    if !expr_has_ext_func(plan, expr) {
      return predicate_holds_env(plan, expr, row, &slot, self.eval_env()).map_err(pl_host_error);
    }
    let val = self.eval_expr_in_host(plan, expr, row, &slot)?;
    Ok(matches!(val, OwnedDatum::Bool(true)))
  }

  pub(crate) fn eval_expr_in_host(
    &mut self,
    plan: &PlanRef<'_>,
    expr: ExprId,
    row: &[OwnedDatum],
    slot: &SlotValue,
  ) -> PlResult<OwnedDatum> {
    let slot = self.slot_for_row(plan, expr, row, slot)?;
    let slot = slot.as_ref();
    if !expr_has_ext_func(plan, expr) {
      return eval_expr_env(plan, expr, row, slot, self.eval_env()).map_err(pl_host_error);
    }
    let Some(node) = plan.expr.node(expr).cloned() else {
      return Ok(OwnedDatum::Null);
    };
    match node {
      ExprNode::And(left, right) => {
        let lv = self.eval_expr_in_host(plan, left, row, slot)?;
        if matches!(lv, OwnedDatum::Bool(false)) {
          return Ok(OwnedDatum::Bool(false));
        }
        let rv = self.eval_expr_in_host(plan, right, row, slot)?;
        match (lv, rv) {
          (_, OwnedDatum::Bool(false)) => Ok(OwnedDatum::Bool(false)),
          (OwnedDatum::Bool(true), OwnedDatum::Bool(true)) => Ok(OwnedDatum::Bool(true)),
          _ => Ok(OwnedDatum::Null),
        }
      }
      ExprNode::Or(left, right) => {
        let lv = self.eval_expr_in_host(plan, left, row, slot)?;
        if matches!(lv, OwnedDatum::Bool(true)) {
          return Ok(OwnedDatum::Bool(true));
        }
        let rv = self.eval_expr_in_host(plan, right, row, slot)?;
        match (lv, rv) {
          (_, OwnedDatum::Bool(true)) => Ok(OwnedDatum::Bool(true)),
          (OwnedDatum::Bool(false), OwnedDatum::Bool(false)) => Ok(OwnedDatum::Bool(false)),
          _ => Ok(OwnedDatum::Null),
        }
      }
      ExprNode::Case { when_li, default } => {
        let range = plan.expr.arg_slice(when_li).unwrap_or(&[]).to_vec();
        for &[cond_expr, then_expr] in range.as_chunks::<2>().0 {
          let cond = self.eval_expr_in_host(plan, cond_expr, row, slot)?;
          if matches!(cond, OwnedDatum::Bool(true)) {
            return self.eval_expr_in_host(plan, then_expr, row, slot);
          }
        }
        self.eval_expr_in_host(plan, default, row, slot)
      }
      ExprNode::Coalesce(range) => {
        let item_li = plan.expr.arg_slice(range).unwrap_or(&[]).to_vec();
        for item in item_li {
          let val = self.eval_expr_in_host(plan, item, row, slot)?;
          if !val.is_null() {
            return Ok(val);
          }
        }
        Ok(OwnedDatum::Null)
      }
      ExprNode::FuncCall {
        id: FuncId::ExtFunc,
        arg_li,
      } => {
        let arg_id_li = plan.expr.arg_slice(arg_li).unwrap_or(&[]).to_vec();
        let mut arg_val_li = Vec::with_capacity(arg_id_li.len());
        for arg_id in arg_id_li {
          arg_val_li.push(self.eval_expr_in_host(plan, arg_id, row, slot)?);
        }
        let fname = plan.func_name(expr).unwrap_or("");
        self.eval_ext_scalar(fname, &arg_val_li)
      }
      ExprNode::Unary { op, arg } => {
        let val = self.eval_expr_in_host(plan, arg, row, slot)?;
        let ty = expr_ty_of(plan, expr);
        eval_synth_plan(ty, vec![val], self.stmt_now_micro, |_synth, p| {
          ExprNode::Unary { op, arg: p[0] }
        })
      }
      ExprNode::Not(arg) => {
        let val = self.eval_expr_in_host(plan, arg, row, slot)?;
        let ty = expr_ty_of(plan, expr);
        eval_synth_plan(ty, vec![val], self.stmt_now_micro, |_, p| {
          ExprNode::Not(p[0])
        })
      }
      ExprNode::Cast { arg, to, type_mod } => {
        let val = self.eval_expr_in_host(plan, arg, row, slot)?;
        if matches!(to, SqlType::Regclass | SqlType::Regnamespace) {
          let host = self
            .sys_host
            .as_ref()
            .ok_or_else(|| PlError::raise("0A000", "session context is missing for reg* cast"))?;
          return anydb_exec::eval_reg_oid_cast(val, to, host).map_err(pl_host_error);
        }
        let ty = expr_ty_of(plan, expr);
        eval_synth_plan(ty, vec![val], self.stmt_now_micro, |_, p| ExprNode::Cast {
          arg: p[0],
          to,
          type_mod,
        })
      }
      ExprNode::Binary { op, left, right } => {
        let lv = self.eval_expr_in_host(plan, left, row, slot)?;
        let rv = self.eval_expr_in_host(plan, right, row, slot)?;
        let ty = expr_ty_of(plan, expr);
        eval_synth_plan(ty, vec![lv, rv], self.stmt_now_micro, |_, p| {
          ExprNode::Binary {
            op,
            left: p[0],
            right: p[1],
          }
        })
      }
      ExprNode::IsDistinct {
        left,
        right,
        negated,
      } => {
        let lv = self.eval_expr_in_host(plan, left, row, slot)?;
        let rv = self.eval_expr_in_host(plan, right, row, slot)?;
        let ty = expr_ty_of(plan, expr);
        eval_synth_plan(ty, vec![lv, rv], self.stmt_now_micro, |_, p| {
          ExprNode::IsDistinct {
            left: p[0],
            right: p[1],
            negated,
          }
        })
      }
      ExprNode::NullIf(left, right) => {
        let lv = self.eval_expr_in_host(plan, left, row, slot)?;
        let rv = self.eval_expr_in_host(plan, right, row, slot)?;
        let ty = expr_ty_of(plan, expr);
        eval_synth_plan(ty, vec![lv, rv], self.stmt_now_micro, |_, p| {
          ExprNode::NullIf(p[0], p[1])
        })
      }
      ExprNode::FuncCall { id, arg_li } => {
        let arg_id_li = plan.expr.arg_slice(arg_li).unwrap_or(&[]).to_vec();
        let mut arg_val_li = Vec::with_capacity(arg_id_li.len());
        for arg_id in arg_id_li {
          arg_val_li.push(self.eval_expr_in_host(plan, arg_id, row, slot)?);
        }
        let ty = expr_ty_of(plan, expr);
        eval_synth_plan(ty, arg_val_li, self.stmt_now_micro, |synth, p| {
          let start = u32::try_from(synth.expr_arg_li.len()).unwrap_or(0);
          synth.expr_arg_li.extend_from_slice(p);
          let end = u32::try_from(synth.expr_arg_li.len()).unwrap_or(0);
          ExprNode::FuncCall {
            id,
            arg_li: start..end,
          }
        })
      }
      _ => eval_expr_env(plan, expr, row, slot, self.eval_env()).map_err(pl_host_error),
    }
  }

  /// Snapshot of the scoped extension GUCs visible to this PL session.
  fn plugin_guc_map(&self) -> Option<HashMap<String, String>> {
    let reg = self.catalog.plugin_reg.as_ref()?;
    let reg = reg.borrow();
    let mut map = HashMap::default();
    for def in reg.guc_def_iter() {
      if let Some(value) = reg.get_guc(&def.name) {
        map.insert(def.name.to_string(), value.to_owned());
      }
    }
    Some(map)
  }

  fn eval_ext_scalar(&mut self, fname: &str, arg_li: &[OwnedDatum]) -> PlResult<OwnedDatum> {
    // Dialect system functions are emitted as extension nodes by the binder;
    // they are evaluated by the session host rather than the routine catalog.
    if anydb_pg_binder::is_sys_func_name(fname) {
      let host = self.sys_host.as_ref().ok_or_else(|| {
        PlError::raise(
          "42883",
          format!("function \"{fname}\" requires session context"),
        )
      })?;
      return host.eval_builtin(fname, arg_li).map_err(pl_host_error);
    }
    if let Some(routine) = self
      .catalog
      .sql_func_li
      .iter()
      .find(|r| r.runtime_key() == fname || (r.name == fname && r.arg_ty_li.len() == arg_li.len()))
      .cloned()
    {
      if routine.strict && arg_li.iter().any(OwnedDatum::is_null) {
        return Ok(OwnedDatum::Null);
      }
      let row_li = self.run_nested_sql_routine(&routine.exec_body, arg_li)?;
      return Ok(
        row_li
          .into_iter()
          .next()
          .and_then(|mut cols| cols.drain(..).next())
          .unwrap_or(OwnedDatum::Null),
      );
    }
    let func_def = self
      .catalog
      .plugin_reg
      .as_ref()
      .and_then(|reg| reg.borrow().resolve_func(fname, arg_li.len()).cloned())
      .ok_or_else(|| PlError::raise("42883", format!("function \"{fname}\" does not exist")))?;
    let mut guc_map = self.plugin_guc_map();
    let mut call_ctx = LocalPluginCallCtx::new(guc_map.as_mut());
    func_def
      .eval_scalar(arg_li, &mut call_ctx)
      .map_err(|err| PlError::raise(err.sqlstate, err.message.clone()))
  }

  fn eval_ext_srf(&mut self, fname: &str, arg_li: &[OwnedDatum]) -> PlResult<Vec<DataRow>> {
    if let Some(routine) = self
      .catalog
      .sql_func_li
      .iter()
      .find(|r| r.runtime_key() == fname || (r.name == fname && r.arg_ty_li.len() == arg_li.len()))
      .cloned()
    {
      if routine.strict && arg_li.iter().any(OwnedDatum::is_null) {
        return Ok(Vec::new());
      }
      return self.run_nested_sql_routine(&routine.exec_body, arg_li);
    }
    let func_def = self
      .catalog
      .plugin_reg
      .as_ref()
      .and_then(|reg| reg.borrow().resolve_func(fname, arg_li.len()).cloned())
      .ok_or_else(|| PlError::raise("42883", format!("function \"{fname}\" does not exist")))?;
    let mut guc_map = self.plugin_guc_map();
    let mut call_ctx = LocalPluginCallCtx::new(guc_map.as_mut());
    func_def
      .eval_set(arg_li, &mut call_ctx)
      .map_err(|err| PlError::raise(err.sqlstate, err.message.clone()))
  }
}
