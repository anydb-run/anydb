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

  /// Evaluates subquery slots whose root plans match `include`, merging into `out`.
  pub(crate) fn eval_subquery_li_filtered(
    &mut self,
    plan: &PlanRef<'_>,
    outer_row: Option<&[OwnedDatum]>,
    slot: &SlotValue,
    out: Vec<OwnedDatum>,
    include: impl Fn(PlanId) -> bool,
  ) -> PlResult<Vec<OwnedDatum>> {
    let reference_li = collect_subquery_ref_li(plan);
    self.eval_subquery_li_for_refs(
      SubqueryScope {
        plan,
        outer_row,
        slot,
      },
      out,
      &reference_li,
      include,
    )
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

/// Whether `root` or any reachable child plan node is listed in `target_li`.
pub(crate) fn plan_uses_any_id(plan: &PlanRef<'_>, root: PlanId, target_li: &[PlanId]) -> bool {
  if target_li.is_empty() {
    return false;
  }
  let mut stack = vec![root];
  let mut seen = Vec::new();
  while let Some(id) = stack.pop() {
    if target_li.contains(&id) {
      return true;
    }
    if seen.contains(&id) {
      continue;
    }
    seen.push(id);
    let Some(node) = plan.node(id) else {
      continue;
    };
    match node {
      PlanNode::Filter { input, .. }
      | PlanNode::Project { input, .. }
      | PlanNode::Limit { input, .. }
      | PlanNode::Distinct { input, .. }
      | PlanNode::Sort { input, .. }
      | PlanNode::Lateral { input, .. }
      | PlanNode::CteRef(input)
      | PlanNode::Aggregate(AggregateNode { input, .. })
      | PlanNode::Window(WindowNode { input, .. }) => stack.push(*input),
      PlanNode::Join(j) => {
        stack.push(j.left);
        stack.push(j.right);
      }
      PlanNode::SetOp { left, right, .. } => {
        stack.push(*left);
        stack.push(*right);
      }
      PlanNode::Insert(insert) => {
        if let Some(src) = insert.source_plan {
          stack.push(src);
        }
      }
      PlanNode::Update(update) => {
        if let Some(li) = plan
          .plan_ref_li
          .get(update.from_plan_li.start as usize..update.from_plan_li.end as usize)
        {
          stack.extend_from_slice(li);
        }
      }
      PlanNode::Delete(delete) => {
        if let Some(li) = plan
          .plan_ref_li
          .get(delete.using_plan_li.start as usize..delete.using_plan_li.end as usize)
        {
          stack.extend_from_slice(li);
        }
      }
      _ => {}
    }
  }
  false
}
