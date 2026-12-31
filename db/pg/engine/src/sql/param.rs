//! Bind parameter decoding and OID merging.

use anydb_pg_proto::ProtoError;
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::TenantPlaneSpi;

use super::*;

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> EmbedSqlSession<B, P> {
  /// Casts one owned parameter datum to the binder-inferred slot type.
  pub(super) fn cast_param_datum(value: &OwnedDatum, to: SqlType) -> Option<OwnedDatum> {
    let ctx = EvalCtx::new(&[], &[]);
    cast_datum(value.as_datum(), to, &ctx)
      .ok()
      .map(OwnedDatum::from)
  }

  /// Whether `oid` names a user-defined enum array type.
  fn enum_array_elem(catalog: &EmbedCatalog, oid: u32) -> Option<SqlType> {
    catalog
      .enum_li
      .iter()
      .any(|item| item.array_oid == oid)
      .then_some(SqlType::Text)
  }

  /// Whether `oid` names a user-defined enum scalar type.
  fn enum_scalar_ty(catalog: &EmbedCatalog, oid: u32) -> Option<SqlType> {
    catalog
      .enum_li
      .iter()
      .any(|item| item.pg_oid == oid)
      .then_some(SqlType::Text)
  }

  pub(super) fn decode_param_li(
    catalog: &EmbedCatalog,
    plan: &PlanIr,
    param_oid_li: &[u32],
    param_fmt_li: &[FormatCode],
    param_buf: &[u8],
    param_span_li: &[Option<(u32, u32)>],
  ) -> PgResult<Vec<OwnedDatum>> {
    Self::decode_param_inner(
      catalog,
      Some(plan),
      param_oid_li,
      param_fmt_li,
      param_buf,
      param_span_li,
    )
  }

  /// Decodes parameters from their declared OIDs when no plan is available.
  pub(super) fn decode_param_li_oid(
    catalog: &EmbedCatalog,
    param_oid_li: &[u32],
    param_fmt_li: &[FormatCode],
    param_buf: &[u8],
    param_span_li: &[Option<(u32, u32)>],
  ) -> PgResult<Vec<OwnedDatum>> {
    Self::decode_param_inner(
      catalog,
      None,
      param_oid_li,
      param_fmt_li,
      param_buf,
      param_span_li,
    )
  }

  fn decode_param_inner(
    catalog: &EmbedCatalog,
    plan: Option<&PlanIr>,
    param_oid_li: &[u32],
    param_fmt_li: &[FormatCode],
    param_buf: &[u8],
    param_span_li: &[Option<(u32, u32)>],
  ) -> PgResult<Vec<OwnedDatum>> {
    let mut numeric = NumericBudget::default();
    let mut out = Vec::with_capacity(param_span_li.len());
    let mut decode_buf = DecodeBuf::new();
    for (index, span) in param_span_li.iter().enumerate() {
      let Some((start, end)) = *span else {
        out.push(OwnedDatum::Null);
        continue;
      };
      let raw = &param_buf[start as usize..end as usize];
      let raw_oid = param_oid_li.get(index).copied().unwrap_or(0);
      let plan_ty = plan
        .and_then(|p| p.param_li().get(index))
        .map(|info| info.sql_type);
      let direct_ty = OidMap::from_oid(Oid::new(raw_oid));
      // A `_record` payload is an array of composite frames, not a packed
      // `SqlArray`, so it stays on the opaque scalar path.
      let array_elem = if matches!(direct_ty, Some(SqlType::RecordArray)) {
        None
      } else {
        OidMap::element_type(Oid::new(raw_oid)).or_else(|| Self::enum_array_elem(catalog, raw_oid))
      };
      let raw_ty = if array_elem.is_some() {
        SqlType::AnyArray
      } else {
        direct_ty
          .or_else(|| Self::enum_scalar_ty(catalog, raw_oid))
          .or(plan_ty)
          .unwrap_or(SqlType::Text)
      };
      let fmt = param_fmt_li.get(index).copied().unwrap_or(FormatCode::Text);
      let decoded = match (fmt, array_elem) {
        (FormatCode::Binary, _) => {
          binary_param(&mut decode_buf, &mut numeric, raw_ty, array_elem, raw).map_err(|err| {
            let code = if matches!(err, ProtoError::LengthLimit { .. }) {
              err.sqlstate()
            } else {
              SQLSTATE_INVALID_PARAMETER_VALUE
            };
            pg_error(code, err.to_string())
          })?
        }
        (FormatCode::Text, Some(elem_ty)) => decode_pg_array_text(elem_ty, raw)
          .map(OwnedDatum::Array)
          .map_err(|err| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, err.to_string()))?,
        (FormatCode::Text, None) => OwnedDatum::from(
          decode_buf
            .decode_text(raw_ty, raw)
            .map_err(|err| text_param_error(raw_ty, raw, err))?,
        ),
      };
      // A client-declared parameter type may differ from the type the binder
      // inferred for the same slot (psycopg declares `%s::int4` as `int2` when
      // the value is small). Apply the plan cast so the executor never sees a
      // datum of the wrong type.
      let decoded = match plan_ty {
        Some(to) if to != raw_ty && !matches!(to, SqlType::AnyArray | SqlType::Unknown) => {
          Self::cast_param_datum(&decoded, to).ok_or_else(|| {
            PgDiag::new(
              SQLSTATE_INVALID_PARAMETER_VALUE,
              format!("cannot cast parameter {} to {}", index + 1, to.name()),
            )
          })?
        }
        _ => decoded,
      };
      out.push(decoded);
    }
    Ok(out)
  }
}

/// Maps one text-format parameter decode failure to a database diagnostic.
fn text_param_error(ty: SqlType, raw: &[u8], err: ProtoError) -> Box<PgDiag> {
  match err {
    ProtoError::BadValue(_) => pg_error(
      SQLSTATE_INVALID_TEXT_REPRESENTATION,
      format!(
        "invalid input syntax for type {}: \"{}\"",
        param_type_name(ty),
        String::from_utf8_lossy(raw)
      ),
    ),
    ProtoError::OutOfRange(_) => pg_error(
      SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE,
      format!(
        "value \"{}\" is out of range for type {}",
        String::from_utf8_lossy(raw),
        param_type_name(ty)
      ),
    ),
    err => pg_error(err.sqlstate(), err.to_string()),
  }
}

/// PostgreSQL display name of one declared parameter type.
const fn param_type_name(ty: SqlType) -> &'static str {
  match ty {
    SqlType::Int2 => "smallint",
    SqlType::Int4 => "integer",
    SqlType::Int8 => "bigint",
    SqlType::Int128 => "numeric",
    _ => ty.name(),
  }
}

fn binary_param(
  buf: &mut DecodeBuf,
  numeric: &mut NumericBudget,
  ty: SqlType,
  array_elem: Option<SqlType>,
  raw: &[u8],
) -> Result<OwnedDatum, ProtoError> {
  if ty == SqlType::Numeric {
    return numeric.decode_scalar(raw).map(OwnedDatum::Numeric);
  }
  if ty == SqlType::AnyArray || (ty != SqlType::RecordArray && ty.is_array()) {
    let arr = numeric.decode_array(raw, |oid| OidMap::from_oid(Oid::new(oid)).or(array_elem))?;
    if let Some(expected) = ty.array_element()
      && arr.as_ref().elem_type() != expected
    {
      return Err(ProtoError::BadValue("array element type"));
    }
    return Ok(OwnedDatum::Array(arr));
  }
  buf.decode_binary(ty, raw).map(OwnedDatum::from)
}

pub(super) fn merge_param_oid_li(client_oid_li: &[u32], inferred: &Rc<Vec<u32>>) -> Rc<Vec<u32>> {
  if client_oid_li.iter().all(|oid| *oid == 0) && client_oid_li.len() <= inferred.len() {
    return Rc::clone(inferred);
  }
  let merged_len = client_oid_li.len().max(inferred.len());
  let mut merged = Vec::with_capacity(merged_len);
  for idx in 0..merged_len {
    let client_oid = client_oid_li.get(idx).copied().unwrap_or(0);
    let resolved = if client_oid != 0 {
      client_oid
    } else {
      inferred
        .get(idx)
        .copied()
        .unwrap_or(OidMap::oid(SqlType::Text).0)
    };
    merged.push(resolved);
  }
  Rc::new(merged)
}

pub(super) fn datum_from_text(ty: SqlType, raw: &[u8]) -> OwnedDatum {
  let mut buf = DecodeBuf::new();
  if let Ok(datum) = buf.decode_text(ty, raw) {
    return OwnedDatum::from(datum);
  }
  from_utf8(raw).map_or_else(
    |_| OwnedDatum::Bytea(raw.to_vec().into()),
    |text| OwnedDatum::Text(LocalHipStr::from(text)),
  )
}
