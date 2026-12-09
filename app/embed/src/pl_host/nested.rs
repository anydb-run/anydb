//! Nested SQL routine and subquery execution.

use anydb_base::SqlArray;

use super::*;

struct SubqueryScope<'a, 'p> {
  plan: &'a PlanRef<'p>,
  outer_row: Option<&'a [OwnedDatum]>,
  slot: &'a SlotValue,
}

impl PlSessionHost {
  pub(crate) fn run_nested_sql_routine(
    &mut self,
    body: &str,
    arg_li: &[OwnedDatum],
  ) -> PlResult<Vec<DataRow>> {
    if self.sql_call_depth >= 32 {
      return Err(PlError::raise(
        "54001",
        "LANGUAGE sql recursion exceeds the maximum depth",
      ));
    }
    self.sql_call_depth = self.sql_call_depth.saturating_add(1);
    let res = (|| {
      let mut last_row_li = Vec::new();
      for stmt in split_sql_stmt_li(body) {
        let trimmed = stmt.trim();
        if trimmed.is_empty() {
          continue;
        }
        let outcome = self.execute_sql(trimmed, arg_li)?;
        last_row_li = outcome.row_li;
      }
      Ok(last_row_li)
    })();
    self.sql_call_depth = self.sql_call_depth.saturating_sub(1);
    res
  }

  /// Evaluates every subquery slot referenced by the plan's leaf table.
  ///
  /// Only the top-level statement calls this; nested expression evaluation
  /// passes the exact references reachable from the current expression.
  pub(crate) fn eval_subquery_li(
    &mut self,
    plan: &PlanRef<'_>,
    slot: &SlotValue,
  ) -> PlResult<Vec<OwnedDatum>> {
    let reference_li = collect_subquery_ref_li(plan);
    self.eval_subquery_li_with_outer(plan, None, slot, &reference_li)
  }

  /// Evaluates only `reference_li`, prepending `outer_row` to `outer_li` when correlated.
  ///
  /// `out` is indexed by the subquery plan node id, so each entry is unique
  /// across the whole plan and siblings never misalign `OuterRef` depths.
  pub(crate) fn eval_subquery_li_with_outer(
    &mut self,
    plan: &PlanRef<'_>,
    outer_row: Option<&[OwnedDatum]>,
    slot: &SlotValue,
    reference_li: &[SubqueryRef],
  ) -> PlResult<Vec<OwnedDatum>> {
    self.eval_subquery_li_for_refs(
      SubqueryScope {
        plan,
        outer_row,
        slot,
      },
      slot.subquery_li.clone(),
      reference_li,
      |id| anydb_exec::plan_uses_outer(plan, id) || slot.subquery_li.len() <= id.index(),
    )
  }

  /// Evaluates non-DML-blocked subquery slots not yet in `evaluated` in dependency order.
  pub(crate) fn eval_ready_subquery_li(
    &mut self,
    plan: &PlanRef<'_>,
    slot: &mut SlotValue,
    evaluated: &mut HashSet<PlanId>,
    pending_dml_li: &[PlanId],
  ) -> PlResult<()> {
    let reference_li = collect_subquery_ref_li(plan);
    if reference_li.is_empty() {
      return Ok(());
    }
    let max_idx = reference_li
      .iter()
      .map(|r| r.plan.index())
      .max()
      .unwrap_or(0);
    let need = max_idx.saturating_add(1);
    if slot.subquery_li.len() < need {
      slot.subquery_li.resize(need, OwnedDatum::Null);
    }
    let ready_li: Vec<SubqueryRef> = reference_li
      .into_iter()
      .filter(|r| !evaluated.contains(&r.plan) && !subquery_depends_on_any(plan, r, pending_dml_li))
      .collect();
    if ready_li.is_empty() {
      return Ok(());
    }
    loop {
      let remaining_id_li: Vec<PlanId> = ready_li
        .iter()
        .filter(|r| !evaluated.contains(&r.plan))
        .map(|r| r.plan)
        .collect();
      if remaining_id_li.is_empty() {
        break;
      }
      let mut picked_idx_li = Vec::new();
      for (idx, reference) in ready_li.iter().enumerate() {
        if evaluated.contains(&reference.plan) {
          continue;
        }
        let other_li: Vec<PlanId> = remaining_id_li
          .iter()
          .copied()
          .filter(|&id| id != reference.plan)
          .collect();
        if !subquery_depends_on_any(plan, reference, &other_li) {
          picked_idx_li.push(idx);
        }
      }
      let batch: Vec<SubqueryRef> = if picked_idx_li.is_empty() {
        ready_li
          .iter()
          .filter(|r| !evaluated.contains(&r.plan))
          .cloned()
          .collect()
      } else {
        picked_idx_li
          .into_iter()
          .map(|idx| ready_li[idx].clone())
          .collect()
      };
      let updated = self.eval_subquery_li_for_refs(
        SubqueryScope {
          plan,
          outer_row: None,
          slot,
        },
        slot.subquery_li.clone(),
        &batch,
        |_| true,
      )?;
      slot.subquery_li = updated;
      for reference in batch {
        evaluated.insert(reference.plan);
      }
    }
    Ok(())
  }

  fn eval_subquery_li_for_refs(
    &mut self,
    scope: SubqueryScope<'_, '_>,
    mut out: Vec<OwnedDatum>,
    reference_li: &[SubqueryRef],
    include: impl Fn(PlanId) -> bool,
  ) -> PlResult<Vec<OwnedDatum>> {
    let SubqueryScope {
      plan,
      outer_row,
      slot,
    } = scope;
    if reference_li.is_empty() {
      return Ok(out);
    }
    let max_idx = reference_li
      .iter()
      .map(|r| r.plan.index())
      .max()
      .unwrap_or(0);
    let need = max_idx.saturating_add(1);
    if out.len() < need {
      out.resize(need, OwnedDatum::Null);
    }
    let mut outer_li = Vec::with_capacity(slot.outer_li.len() + usize::from(outer_row.is_some()));
    if let Some(row) = outer_row {
      outer_li.push(row.to_vec());
    }
    outer_li.extend(slot.outer_li.iter().cloned());
    let eval_row = outer_row.unwrap_or(&[]);

    for in_pass in [false, true] {
      for reference in reference_li {
        let is_in = matches!(reference.kind, SubqueryKind::In | SubqueryKind::RowIn);
        if is_in != in_pass || !include(reference.plan) {
          continue;
        }
        let sub_slot = SlotValue {
          param_li: slot.param_li.clone(),
          outer_li: outer_li.clone(),
          subquery_li: out.clone(),
          ..SlotValue::default()
        };
        let (_, row_li) = self.eval_node(plan, reference.plan, &sub_slot)?;
        let value = match reference.kind {
          SubqueryKind::Scalar => row_li
            .first()
            .and_then(|row| row.first())
            .cloned()
            .unwrap_or(OwnedDatum::Null),
          SubqueryKind::Exists => OwnedDatum::Bool(!row_li.is_empty()),
          SubqueryKind::Array => {
            let elem_ty = if reference.elem_ty == SqlType::Unknown {
              SqlType::Text
            } else {
              reference.elem_ty
            };
            let item_li: Vec<OwnedDatum> = row_li
              .into_iter()
              .filter_map(|mut row| (!row.is_empty()).then(|| row.remove(0)))
              .collect();
            SqlArray::from_owned_slice(elem_ty, &item_li)
              .map(OwnedDatum::Array)
              .map_err(|err| PlError::raise("22000", err.to_string()))?
          }
          SubqueryKind::In => {
            let left_expr = plan
              .expr
              .arg_slice(reference.left_li.clone())
              .and_then(|slice| slice.first().copied());
            match left_expr {
              None => OwnedDatum::Null,
              Some(expr_id) => {
                let left_val = self.eval_expr_in_host(plan, expr_id, eval_row, &sub_slot)?;
                eval_in_subquery(&left_val, &row_li)
              }
            }
          }
          SubqueryKind::RowIn => {
            let left_id_li = plan
              .expr
              .arg_slice(reference.left_li.clone())
              .map(<[_]>::to_vec)
              .unwrap_or_default();
            let mut left_li = Vec::with_capacity(left_id_li.len());
            for expr_id in left_id_li {
              left_li.push(self.eval_expr_in_host(plan, expr_id, eval_row, &sub_slot)?);
            }
            eval_row_in_subquery(&left_li, &row_li)
          }
        };
        if let Some(cell) = out.get_mut(reference.plan.index()) {
          *cell = value;
        }
      }
    }
    Ok(out)
  }
}

/// Collects deduplicated subquery references declared on `plan`.
fn collect_subquery_ref_li(plan: &PlanRef<'_>) -> Vec<SubqueryRef> {
  let mut reference_li: Vec<SubqueryRef> = Vec::new();
  for entry in plan.slot_li.iter() {
    if let Slot::Subquery(reference) = entry
      && !reference_li
        .iter()
        .any(|existing| existing.plan == reference.plan)
    {
      reference_li.push(reference.clone());
    }
  }
  reference_li
}

fn eval_in_subquery(left: &OwnedDatum, row_li: &[DataRow]) -> OwnedDatum {
  if row_li.is_empty() {
    return OwnedDatum::Bool(false);
  }
  if left.is_null() {
    return OwnedDatum::Null;
  }
  let mut saw_null = false;
  for row in row_li {
    let cell = row.first().unwrap_or(&OwnedDatum::Null);
    if cell.is_null() {
      saw_null = true;
    } else if cmp_datum(left, cell) == Ordering::Equal {
      return OwnedDatum::Bool(true);
    }
  }
  if saw_null {
    OwnedDatum::Null
  } else {
    OwnedDatum::Bool(false)
  }
}

fn eval_row_in_subquery(left_li: &[OwnedDatum], row_li: &[DataRow]) -> OwnedDatum {
  if row_li.is_empty() {
    return OwnedDatum::Bool(false);
  }
  let mut saw_null = false;
  for row in row_li {
    let mut row_null = false;
    let mut all_eq = true;
    for (idx, lv) in left_li.iter().enumerate() {
      let rv = row.get(idx).unwrap_or(&OwnedDatum::Null);
      if lv.is_null() || rv.is_null() {
        row_null = true;
        all_eq = false;
      } else if cmp_datum(lv, rv) != Ordering::Equal {
        all_eq = false;
        break;
      }
    }
    if all_eq {
      return OwnedDatum::Bool(true);
    }
    if row_null {
      saw_null = true;
    }
  }
  if saw_null {
    OwnedDatum::Null
  } else {
    OwnedDatum::Bool(false)
  }
}

fn subquery_depends_on_any(
  plan: &PlanRef<'_>,
  reference: &SubqueryRef,
  target_li: &[PlanId],
) -> bool {
  if target_li.is_empty() {
    return false;
  }
  let mut seen = HashSet::default();
  if plan_uses_any_id_seen(plan, reference.plan, target_li, &mut seen) {
    return true;
  }
  if let Some(left_slice) = plan.expr.arg_slice(reference.left_li.clone()) {
    let mut sub_li = Vec::new();
    for &expr in left_slice {
      push_expr_subqueries(plan, expr, &mut sub_li);
    }
    for sub in sub_li {
      if plan_uses_any_id_seen(plan, sub, target_li, &mut seen) {
        return true;
      }
    }
  }
  false
}

fn plan_uses_any_id_seen(
  plan: &PlanRef<'_>,
  root: PlanId,
  target_li: &[PlanId],
  seen: &mut HashSet<PlanId>,
) -> bool {
  if target_li.is_empty() {
    return false;
  }
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    if target_li.contains(&id) {
      return true;
    }
    if !seen.insert(id) {
      continue;
    }
    let Some(node) = plan.node(id) else {
      continue;
    };
    let mut expr_li = Vec::new();
    collect_node_child_and_expr(plan, id, node, &mut expr_li, &mut stack);
    for expr in expr_li {
      push_expr_subqueries(plan, expr, &mut stack);
    }
  }
  false
}

fn push_expr_subqueries(plan: &PlanRef<'_>, expr: ExprId, stack: &mut Vec<PlanId>) {
  for sub in anydb_exec::expr_subquery_li(plan, expr) {
    stack.push(sub.plan);
  }
}

fn collect_node_child_and_expr(
  plan: &PlanRef<'_>,
  id: PlanId,
  node: &PlanNode,
  expr_li: &mut Vec<ExprId>,
  stack: &mut Vec<PlanId>,
) {
  match node {
    PlanNode::Scan(scan) => expr_li.extend(scan.filter),
    PlanNode::IndexScan(scan) => expr_li.extend(scan.filter),
    PlanNode::ViewScan(scan) => expr_li.extend(scan.filter),
    PlanNode::SysViewScan(scan) => expr_li.extend(scan.filter),
    PlanNode::Values(values) => {
      if let Some(slice) = plan
        .expr_ref_li
        .get(values.item_li.start as usize..values.item_li.end as usize)
      {
        expr_li.extend_from_slice(slice);
      }
    }
    PlanNode::TableFunc(tf) => {
      if let Some(slice) = plan
        .expr_ref_li
        .get(tf.arg_li.start as usize..tf.arg_li.end as usize)
      {
        expr_li.extend_from_slice(slice);
      }
    }
    PlanNode::Filter { input, pred } => {
      expr_li.push(*pred);
      stack.push(*input);
    }
    PlanNode::Project { input, item_li } => {
      if let Some(slice) = plan
        .project_item_li
        .get(item_li.start as usize..item_li.end as usize)
      {
        expr_li.extend(slice.iter().map(|item| item.expr));
      }
      stack.push(*input);
    }
    PlanNode::Join(j) => {
      expr_li.extend(j.on);
      stack.push(j.left);
      stack.push(j.right);
    }
    PlanNode::Aggregate(agg) => {
      expr_li.extend(agg.having);
      if let Some(slice) = plan
        .expr_ref_li
        .get(agg.group_li.start as usize..agg.group_li.end as usize)
      {
        expr_li.extend_from_slice(slice);
      }
      if let Some(ref_slice) = plan
        .agg_ref_li
        .get(agg.agg_li.start as usize..agg.agg_li.end as usize)
      {
        for &idx in ref_slice {
          if let Some(item) = plan.agg_item_li.get(idx as usize) {
            expr_li.extend(item.arg);
            expr_li.extend(item.delim);
            expr_li.extend(item.filter);
          }
        }
      }
      stack.push(agg.input);
    }
    PlanNode::Window(win) => {
      expr_li.extend(win.qualify);
      if let Some(ref_slice) = plan
        .window_ref_li
        .get(win.window_li.start as usize..win.window_li.end as usize)
      {
        for &idx in ref_slice {
          if let Some(item) = plan.window_item_li.get(idx as usize) {
            expr_li.extend(item.arg);
            expr_li.extend(item.offset);
            expr_li.extend(item.default);
            if let Some(slice) = plan
              .expr_ref_li
              .get(item.partition_li.start as usize..item.partition_li.end as usize)
            {
              expr_li.extend_from_slice(slice);
            }
            if let Some(slice) = plan
              .sort_key_li
              .get(item.order_li.start as usize..item.order_li.end as usize)
            {
              expr_li.extend(slice.iter().map(|key| key.expr));
            }
          }
        }
      }
      stack.push(win.input);
    }
    PlanNode::Sort { input, key_li } => {
      if let Some(slice) = plan
        .sort_key_li
        .get(key_li.start as usize..key_li.end as usize)
      {
        expr_li.extend(slice.iter().map(|key| key.expr));
      }
      stack.push(*input);
    }
    PlanNode::Limit {
      input,
      limit,
      offset,
    } => {
      expr_li.extend(*limit);
      expr_li.extend(*offset);
      stack.push(*input);
    }
    PlanNode::Distinct { input, on_li } => {
      if let Some(slice) = plan
        .expr_ref_li
        .get(on_li.start as usize..on_li.end as usize)
      {
        expr_li.extend_from_slice(slice);
      }
      stack.push(*input);
    }
    PlanNode::Lateral { input, .. } => {
      if let Some(hierarchy) = plan.hierarchy_of(id) {
        expr_li.extend(hierarchy.start_with);
        expr_li.push(hierarchy.connect_by);
        expr_li.extend(hierarchy.sibling_key_li.iter().map(|key| key.expr));
      }
      stack.push(*input);
    }
    PlanNode::CteRef(input) => stack.push(*input),
    PlanNode::SetOp { left, right, .. } => {
      stack.push(*left);
      stack.push(*right);
    }
    PlanNode::Insert(insert) => {
      stack.extend(insert.source_plan);
      expr_li.extend(insert.check);
      if let Some(slice) = plan
        .expr_ref_li
        .get(insert.source_li.start as usize..insert.source_li.end as usize)
      {
        expr_li.extend_from_slice(slice);
      }
      if let Some(slice) = plan
        .expr_ref_li
        .get(insert.returning_li.start as usize..insert.returning_li.end as usize)
      {
        expr_li.extend_from_slice(slice);
      }
      if let Some(oc) = &insert.on_conflict {
        expr_li.extend(oc.where_clause);
        expr_li.extend(oc.using_filter);
        expr_li.extend(oc.check);
        match &oc.action {
          ConflictAction::Update {
            set_li,
            where_clause,
          } => {
            expr_li.extend(*where_clause);
            if let Some(slice) = plan
              .assignment_li
              .get(set_li.start as usize..set_li.end as usize)
            {
              expr_li.extend(slice.iter().map(|a| a.value));
            }
          }
          ConflictAction::Select { where_clause, .. } => expr_li.extend(*where_clause),
          ConflictAction::Nothing => {}
        }
      }
    }
    PlanNode::Update(update) => {
      if let Some(li) = plan
        .plan_ref_li
        .get(update.from_plan_li.start as usize..update.from_plan_li.end as usize)
      {
        stack.extend_from_slice(li);
      }
      expr_li.extend(update.filter);
      expr_li.extend(update.check);
      if let Some(slice) = plan
        .assignment_li
        .get(update.assignment_li.start as usize..update.assignment_li.end as usize)
      {
        expr_li.extend(slice.iter().map(|a| a.value));
      }
      if let Some(slice) = plan
        .expr_ref_li
        .get(update.returning_li.start as usize..update.returning_li.end as usize)
      {
        expr_li.extend_from_slice(slice);
      }
    }
    PlanNode::Delete(delete) => {
      if let Some(li) = plan
        .plan_ref_li
        .get(delete.using_plan_li.start as usize..delete.using_plan_li.end as usize)
      {
        stack.extend_from_slice(li);
      }
      expr_li.extend(delete.filter);
      if let Some(slice) = plan
        .expr_ref_li
        .get(delete.returning_li.start as usize..delete.returning_li.end as usize)
      {
        expr_li.extend_from_slice(slice);
      }
    }
    PlanNode::Merge(merge) => {
      stack.push(merge.source);
      expr_li.push(merge.on);
      expr_li.extend(merge.using_filter);
      if let Some(slice) = plan
        .expr_ref_li
        .get(merge.returning_li.start as usize..merge.returning_li.end as usize)
      {
        expr_li.extend_from_slice(slice);
      }
      if let Some(when_slice) = plan
        .merge_when_li
        .get(merge.when_li.start as usize..merge.when_li.end as usize)
      {
        for when in when_slice {
          expr_li.extend(when.condition);
          expr_li.extend(when.using_filter);
          expr_li.extend(when.check);
          match &when.action {
            MergeActionPlan::Update { assignment_li } => {
              if let Some(slice) = plan
                .assignment_li
                .get(assignment_li.start as usize..assignment_li.end as usize)
              {
                expr_li.extend(slice.iter().map(|a| a.value));
              }
            }
            MergeActionPlan::Insert { value_li, .. } => {
              if let Some(slice) = plan
                .expr_ref_li
                .get(value_li.start as usize..value_li.end as usize)
              {
                expr_li.extend_from_slice(slice);
              }
            }
            MergeActionPlan::Nothing | MergeActionPlan::Delete => {}
          }
        }
      }
    }
    PlanNode::Copy(copy) => stack.extend(copy.query),
    PlanNode::SingleRow | PlanNode::Ddl(_) | PlanNode::Explain(_) => {}
  }
}
