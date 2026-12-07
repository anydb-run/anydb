//! `RETURNING` projection evaluation and multi-relation row combination.

use super::*;

/// Inputs of one `RETURNING` row projection.
pub(super) struct ReturningReq<'a> {
  pub(super) plan_ref: &'a PlanRef<'a>,
  pub(super) slot: &'a SlotValue,
  pub(super) sys_host: Option<&'a PgHost>,
  pub(super) range: Range<u32>,
  pub(super) returning_old_new: Option<&'a ReturningOldNew>,
  pub(super) old_row: Option<&'a [(ColId, OwnedDatum)]>,
  pub(super) new_row: &'a [(ColId, OwnedDatum)],
  pub(super) default_to_old: bool,
  /// Statement timestamp shared by every row of one `RETURNING` projection.
  pub(super) now_micro: i64,
}

pub(super) fn returning_row(req: ReturningReq<'_>) -> PgResult<DataRow> {
  let ReturningReq {
    plan_ref,
    slot,
    sys_host,
    range,
    returning_old_new,
    old_row,
    new_row,
    default_to_old,
    now_micro,
  } = req;
  let expr_li = expr_ref_li(plan_ref, range)?;
  let explicit_old_new = returning_old_new.is_some_and(|cfg| cfg.explicit);
  let eval_row = if explicit_old_new {
    let mut combined = match old_row {
      Some(old) => row_value_li(old),
      None => vec![OwnedDatum::Null; new_row.len()],
    };
    combined.extend(row_value_li(new_row));
    combined
  } else if default_to_old && let Some(old) = old_row {
    row_value_li(old)
  } else {
    row_value_li(new_row)
  };
  let eval_env = EvalEnv {
    host: sys_host,
    policy: dialect_policy::<PgDialect>(),
    now_micro: Some(now_micro),
    effect: sys_host.and_then(|host| host.effect()),
  };
  let mut out = Vec::with_capacity(expr_li.len());
  for expr in expr_li {
    out.push(eval_expr_env(plan_ref, expr, &eval_row, slot, eval_env).map_err(exec_diag)?);
  }
  Ok(out)
}

/// Cartesian product of the extra relation rows feeding one DML statement.
pub(super) fn combine_extra_row_li(plan_row_li: &[Vec<DataRow>]) -> Vec<DataRow> {
  if plan_row_li.is_empty() {
    return vec![Vec::new()];
  }
  let mut acc = vec![Vec::new()];
  for table_row_li in plan_row_li {
    if table_row_li.is_empty() {
      return Vec::new();
    }
    let mut next = Vec::with_capacity(acc.len().saturating_mul(table_row_li.len()));
    for prefix in &acc {
      for extra in table_row_li {
        let mut combined = prefix.clone();
        combined.extend(extra.iter().cloned());
        next.push(combined);
      }
    }
    acc = next;
  }
  acc
}
