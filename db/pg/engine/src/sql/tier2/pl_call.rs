//! PL/pgSQL `CALL` result encoding and Extended Query `SELECT` description.

use anydb_spi_tenant::TenantPlaneSpi;

use super::*;

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> EmbedSqlSession<B, P> {
  /// Encodes `OUT` / `INOUT` parameter rows produced by a `CALL` invocation.
  pub(super) fn encode_pl_call_result(
    &mut self,
    call_res: CallResult,
    result_fmt_li: &[FormatCode],
  ) -> PgResult<()> {
    let Some(first_row) = call_res.row_li.first() else {
      return Ok(());
    };
    let col_cnt = first_row.len();
    let col_name_li = if call_res.col_li.len() == col_cnt {
      call_res.col_li
    } else {
      (1..=col_cnt).map(|idx| format!("column{idx}")).collect()
    };
    let col_ty_li: Vec<SqlType> = first_row.iter().map(value_type).collect();
    let mut row_li = call_res.row_li;
    self.encode_flat_row_li(
      &mut row_li,
      Rc::new(col_name_li),
      Rc::new(col_ty_li),
      Rc::new(vec![-1; col_cnt]),
      result_fmt_li,
    )
  }

  /// Describes a top-level `SELECT pl_fn(...)` call for Extended Query `Parse`.
  pub(in crate::sql) fn pl_select_describe(&self, text: &str) -> Option<PlSelectDesc> {
    let (name, col_label, arg_li) = parse_routine_call_ast(text, true)?;
    let search_path = self.expanded_search_path();
    let max_slot = arg_li
      .iter()
      .filter_map(|arg| match arg {
        ParsedRoutineArg::Positional(ParsedArgValue::Param(slot, _)) => Some(*slot + 1),
        ParsedRoutineArg::Named {
          value: ParsedArgValue::Param(slot, _),
          ..
        } => Some(*slot + 1),
        _ => None,
      })
      .max()
      .unwrap_or(0);
    let (org_id, db_id) = self.scope_ids();
    let cand_li =
      self
        .engine
        .tier2
        .pl_call_candidate_li(org_id, db_id, &name, &search_path, arg_li.len());
    let sig_key = match cand_li.as_slice() {
      [(key, _)] => key.clone(),
      [] => return None,
      _ => {
        return Some((
          Rc::new(vec![0_u32; max_slot]),
          Rc::new(vec![col_label]),
          Rc::new(vec![SqlType::Unknown]),
        ));
      }
    };
    let mut inferred_param_li = vec![0_u32; max_slot];
    for (arg_idx, arg) in arg_li.iter().enumerate() {
      if let ParsedRoutineArg::Positional(ParsedArgValue::Param(slot, _)) = arg
        && let Some((ty, elem)) = sig_key.arg_ty_li.get(arg_idx)
      {
        inferred_param_li[*slot] = type_pg_oid(*ty, *elem);
      }
    }
    Some((
      Rc::new(inferred_param_li),
      Rc::new(vec![col_label]),
      Rc::new(vec![SqlType::Unknown]),
    ))
  }
}
