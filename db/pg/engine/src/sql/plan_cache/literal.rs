//! Auto-parameterized literal decoding and overload safety guards.

use anydb_base::OwnedDatum;
use anydb_pg_proto::DecodeBuf;
use anydb_plan::{PlanIr, plan_cache::NormalizedSql};
use anydb_spi_type::SqlType;

/// Decodes the extracted literal values of a normalized statement against the
/// plan's inferred parameter types.
///
/// Returns `None` when the plan cannot be executed from the literal values
/// alone, so the caller binds the original statement text instead.
pub(super) fn literal_param_li(
  normalized: &NormalizedSql,
  plan: &PlanIr,
) -> Option<Vec<OwnedDatum>> {
  if normalized.param_text_li.len() != plan.param_li().len() {
    return None;
  }
  if plan
    .output_li()
    .iter()
    .any(|output| output.sql_type == SqlType::Unknown)
  {
    return None;
  }
  let mut out = Vec::with_capacity(normalized.param_text_li.len());
  let mut buf = DecodeBuf::new();
  for (index, raw) in normalized.param_text_li.iter().enumerate() {
    let ty = plan.param_li().get(index)?.sql_type;
    let literal_ty = normalized
      .param_type_li
      .get(index)
      .copied()
      .unwrap_or(SqlType::Unknown);
    if !literal_param_type_allowed(literal_ty, ty) || !literal_float_in_range(ty, literal_ty, raw) {
      return None;
    }
    let datum = buf.decode_text(ty, raw.as_bytes()).ok()?;
    out.push(OwnedDatum::from(datum));
  }
  Some(out)
}

fn literal_float_in_range(ty: SqlType, literal_ty: SqlType, raw: &str) -> bool {
  let nz = |s: &str| {
    s.split_once(['e', 'E'])
      .map_or(s, |(head, _)| head)
      .bytes()
      .any(|b| matches!(b, b'1'..=b'9'))
  };
  let f64_ok = |s: &str| {
    s.parse::<f64>()
      .is_ok_and(|v| v.is_finite() && (v != 0.0 || !nz(s)))
  };
  let f32_ok = |s: &str| {
    s.parse::<f32>()
      .is_ok_and(|v| v.is_finite() && (v != 0.0 || !nz(s)))
  };
  match (ty, literal_ty) {
    (SqlType::Float8, SqlType::Int8 | SqlType::Float8) => f64_ok(raw),
    (SqlType::Float4, SqlType::Int8 | SqlType::Float8) => f32_ok(raw),
    (SqlType::Float8Array, SqlType::Int8Array | SqlType::Float8Array) => raw
      .strip_prefix('{')
      .and_then(|s| s.strip_suffix('}'))
      .is_some_and(|inner| inner.split(',').all(f64_ok)),
    _ => true,
  }
}

/// Whether `literal_ty` produced by `normalize_sql_key` can be safely decoded
/// as `inferred_ty` without changing comparison or overload semantics.
fn literal_param_type_allowed(literal_ty: SqlType, inferred_ty: SqlType) -> bool {
  use SqlType as T;
  if inferred_ty.is_array() {
    let (Some(lit_elem), Some(elem_ty)) = (literal_ty.array_element(), inferred_ty.array_element())
    else {
      return false;
    };
    return match lit_elem {
      T::Int8 => {
        matches!(
          elem_ty,
          T::Int1 | T::Uint1 | T::Int2 | T::Uint2 | T::Int4 | T::Uint4
        ) || matches!(
          elem_ty,
          T::Int8 | T::Uint8 | T::Oid | T::Float8 | T::Numeric
        )
      }
      T::Float8 => matches!(elem_ty, T::Float8 | T::Numeric),
      T::Text => elem_ty == T::Varchar || is_supported_literal_scalar(elem_ty),
      _ => false,
    };
  }
  if literal_ty.is_array() || !is_supported_literal_scalar(inferred_ty) {
    return false;
  }
  // A numeric literal bound to a `text` slot, or an int/float literal bound to
  // a `numeric` slot, changes overload or arithmetic typing; fall back to
  // binding the original SQL.
  if inferred_ty == T::Text
    && matches!(
      literal_ty,
      T::Int1
        | T::Int2
        | T::Int4
        | T::Int8
        | T::Int128
        | T::Uint8
        | T::Uint128
        | T::Float4
        | T::Float8
        | T::Numeric
    )
  {
    return false;
  }
  !(matches!(
    literal_ty,
    T::Int8 | T::Int128 | T::Uint8 | T::Uint128 | T::Float8
  ) && inferred_ty == T::Numeric)
}

fn is_supported_literal_scalar(ty: SqlType) -> bool {
  use SqlType as T;
  let int = matches!(
    ty,
    T::Bool | T::Int1 | T::Uint1 | T::Int2 | T::Uint2 | T::Int4 | T::Uint4 | T::Int8 | T::Uint8
  );
  let num_txt = matches!(ty, T::Float4 | T::Float8 | T::Numeric | T::Text | T::Oid);
  let dt_uuid = matches!(
    ty,
    T::Date | T::Timestamp | T::TimestampTz | T::Time | T::TimeTz | T::Uuid
  );
  int || num_txt || dt_uuid
}
