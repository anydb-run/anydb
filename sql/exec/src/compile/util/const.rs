// Compiler constant evaluation helpers.

impl<D: SqlDialect, P: SysViewHostSpi, L: LeafBuilder<B>, B: KvClient> Compiler<D, P, L, B> {
  fn int_const(&self, expr: anydb_expr::ExprId) -> Result<i64> {
    self
      .int_const_opt(expr)?
      .ok_or(Error::Invalid("constant is not an integer"))
  }

  /// Evaluates one integer constant, treating SQL `NULL` as absent.
  ///
  /// `LIMIT NULL` means "no limit" and `OFFSET NULL` means zero, so callers
  /// distinguish a NULL constant from a non-constant expression.
  fn int_const_opt(&self, expr: ExprId) -> Result<Option<i64>> {
    let plan_ref = PlanIr::as_ref(&self.plan);
    let slot = SlotValue {
      param_li: self.param_li.clone(),
      ..SlotValue::default()
    };
    let value = eval_expr_env(&plan_ref, expr, &[], &slot, self.env())?;
    if value.is_null() {
      return Ok(None);
    }
    datum_to_i64(&value)
      .map(Some)
      .ok_or(Error::Invalid("constant is not an integer"))
  }
}

fn sample_datum_f64(value: &OwnedDatum) -> Option<f64> {
  match value {
    OwnedDatum::Float8(value) => Some(*value),
    OwnedDatum::Float4(value) => Some(f64::from(*value)),
    OwnedDatum::Int1(value) => Some(f64::from(*value)),
    OwnedDatum::Int2(value) => Some(f64::from(*value)),
    OwnedDatum::Int4(value) => Some(f64::from(*value)),
    OwnedDatum::Int8(value) => Some(*value as f64),
    OwnedDatum::Uint1(value) => Some(f64::from(*value)),
    OwnedDatum::Uint2(value) => Some(f64::from(*value)),
    OwnedDatum::Uint4(value) => Some(f64::from(*value)),
    OwnedDatum::Uint8(value) => Some(*value as f64),
    OwnedDatum::Numeric(value) => value.to_f64_lossy(),
    _ => None,
  }
}
