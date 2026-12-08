//! Nested SQL routine and subquery execution.

use super::*;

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

  /// Evaluates every scalar subquery slot referenced by `plan`.
  ///
  /// The normal executor publishes scalar subquery results once per statement;
  /// the synchronous PL/pgSQL host evaluates them here so expressions such as
  /// `(SELECT to_regclass(...))` resolve instead of reading SQL `NULL`.
  pub(crate) fn eval_subquery_li(
    &mut self,
    plan: &PlanRef<'_>,
    slot: &SlotValue,
  ) -> PlResult<Vec<OwnedDatum>> {
    let reference_li: Vec<(usize, SubqueryRef)> = plan
      .slot_li
      .iter()
      .enumerate()
      .filter_map(|(index, entry)| match entry {
        Slot::Subquery(reference) => Some((index, reference.clone())),
        _ => None,
      })
      .collect();
    let mut out = Vec::new();
    for (index, reference) in reference_li {
      if out.len() <= index {
        out.resize(index.saturating_add(1), OwnedDatum::Null);
      }
      if reference.kind != SubqueryKind::Scalar {
        continue;
      }
      let sub_slot = SlotValue {
        param_li: slot.param_li.clone(),
        subquery_li: out.clone(),
        ..SlotValue::default()
      };
      let (_, row_li) = self.eval_node(plan, reference.plan, &sub_slot)?;
      out[index] = row_li
        .first()
        .and_then(|row| row.first())
        .cloned()
        .unwrap_or(OwnedDatum::Null);
    }
    Ok(out)
  }
}
