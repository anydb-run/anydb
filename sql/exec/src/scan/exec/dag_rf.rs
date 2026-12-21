/// Exact encoded wire byte length of one probe runtime filter predicate.
///
/// The column reference uses slot 0 because column slots encode as a fixed
/// 8-byte payload; the measured size therefore matches the expression built by
/// [`build_probe_filter_expr_li`] for the same type and value list. The
/// injection path still re-checks every encoded predicate against
/// [`RUNTIME_FILTER_MAX_BYTE`] as the final hard cap.
pub(crate) fn probe_filter_encoded_byte(pred: &ProbeFilterPred) -> usize {
  let sql_ty = match pred {
    ProbeFilterPred::AlwaysFalse => {
      return rf_scalar_expr(
        ScalarFuncSig::Eqint,
        vec![int_literal(0), int_literal(1)],
      )
      .encoded_len();
    }
    ProbeFilterPred::Eq { sql_ty, .. }
    | ProbeFilterPred::Range { sql_ty, .. }
    | ProbeFilterPred::InSet { sql_ty, .. } => *sql_ty,
  };
  let col = rf_column_ref(0, sql_ty);
  match pred {
    ProbeFilterPred::AlwaysFalse => 0,
    ProbeFilterPred::Eq { value, .. } => rf_scalar_expr(
      ScalarFuncSig::Eqint,
      vec![col, rf_literal_expr(*value, sql_ty)],
    )
    .encoded_len(),
    ProbeFilterPred::Range { min, max, .. } => {
      let ge = rf_scalar_expr(
        ScalarFuncSig::Geint,
        vec![col.clone(), rf_literal_expr(*min, sql_ty)],
      );
      let le = rf_scalar_expr(
        ScalarFuncSig::Leint,
        vec![col, rf_literal_expr(*max, sql_ty)],
      );
      ge.encoded_len().saturating_add(le.encoded_len())
    }
    ProbeFilterPred::InSet { value_li, .. } => {
      build_balanced_or(&col, sql_ty, value_li).map_or(
        RUNTIME_FILTER_MAX_BYTE.saturating_add(1),
        |expr| expr.encoded_len(),
      )
    }
  }
}
