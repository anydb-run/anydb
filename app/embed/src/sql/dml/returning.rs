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
  /// Implicit system columns appended after the user columns.
  pub(super) sys_col_li: &'a [SystemColumn],
  /// `FROM`/`USING` columns appended after the system columns.
  pub(super) extra_row: &'a [OwnedDatum],
  pub(super) table_oid: u32,
  /// Writing transaction id of the returned row.
  pub(super) xmin: u32,
  /// Deleting or updating transaction id; zero for a fresh insert.
  pub(super) xmax: u32,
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
    sys_col_li,
    extra_row,
    table_oid,
    xmin,
    xmax,
    default_to_old,
    now_micro,
  } = req;
  let expr_li = expr_ref_li(plan_ref, range)?;
  let explicit_old_new = returning_old_new.is_some_and(|cfg| cfg.explicit);
  let mut eval_row = if explicit_old_new {
    let mut combined = match old_row {
      Some(old) => row_value_li(old),
      None => vec![OwnedDatum::Null; new_row.len()],
    };
    append_sys_col(&mut combined, sys_col_li, table_oid, xmin, xmax);
    let mut new_side = row_value_li(new_row);
    append_sys_col(&mut new_side, sys_col_li, table_oid, xmin, xmax);
    combined.extend(new_side);
    combined
  } else if default_to_old && let Some(old) = old_row {
    row_value_li(old)
  } else {
    row_value_li(new_row)
  };
  if !explicit_old_new {
    append_sys_col(&mut eval_row, sys_col_li, table_oid, xmin, xmax);
    eval_row.extend_from_slice(extra_row);
  }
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

/// Appends the implicit system columns of one returned row.
pub(crate) fn append_sys_col(
  row: &mut Vec<OwnedDatum>,
  sys_col_li: &[SystemColumn],
  table_oid: u32,
  xmin: u32,
  xmax: u32,
) {
  for sys in sys_col_li {
    row.push(match sys {
      SystemColumn::TableOid => OwnedDatum::Oid(table_oid),
      SystemColumn::Xmin => OwnedDatum::Uint4(xmin),
      SystemColumn::Xmax => OwnedDatum::Uint4(xmax),
      SystemColumn::Cmin | SystemColumn::Cmax => OwnedDatum::Uint4(0),
      SystemColumn::Ctid => OwnedDatum::Text("(0,0)".into()),
    });
  }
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
