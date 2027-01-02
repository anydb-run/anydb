//! Bind parameter decoding and OID merging.

use anydb_pg_proto::ProtoError;
use anydb_plugin_core::LocalPluginCallCtx;
use anydb_spi_kv::KvStore;
use anydb_spi_plugin::PluginErr;
use anydb_spi_tenant::TenantPlaneSpi;
use anydb_spi_type::Datum as SpiDatum;
use hipstr::LocalHipByt;

use super::*;
use crate::static_rel::spi_to_base_datum;

/// Maximum byte length of PostgreSQL `name` (`NAMEDATALEN - 1`).
const PG_NAME_MAX_BYTES: usize = 63;

/// Stack capacity for parameter OID / type resolution without heap allocation.
pub(super) const STACK_OID_CAP: usize = 16;

/// Resolves one client-declared parameter OID against built-in and catalog enum types.
///
/// OID `0` means unspecified/inferable (`SqlType::Unknown`); any non-zero OID
/// outside the built-in and catalog enum tables fails closed with `42704`.
pub(super) fn resolve_param_type_oid(
  oid: u32,
  catalog: Option<&EmbedCatalog>,
) -> PgResult<SqlType> {
  if oid == 0 {
    return Ok(SqlType::Unknown);
  }
  if let Some(ty) = OidMap::from_oid(Oid::new(oid)) {
    return Ok(ty);
  }
  if let Some(cat) = catalog {
    if cat.enum_li.iter().any(|item| item.array_oid == oid) {
      return Ok(SqlType::AnyArray);
    }
    if cat.enum_li.iter().any(|item| item.pg_oid == oid) {
      return Ok(SqlType::Text);
    }
  }
  Err(pg_error(
    SQLSTATE_UNDEFINED_OBJECT,
    format!("type with OID {oid} does not exist"),
  ))
}

/// Resolves `param_oid_li` into `stack` when it fits, or `heap` otherwise.
pub(super) fn resolve_param_type_li_into<'a>(
  param_oid_li: &[u32],
  catalog: Option<&EmbedCatalog>,
  stack: &'a mut [SqlType; STACK_OID_CAP],
  heap: &'a mut Vec<SqlType>,
) -> PgResult<&'a [SqlType]> {
  if param_oid_li.is_empty() {
    return Ok(&[]);
  }
  if param_oid_li.len() <= stack.len() {
    for (dst, &oid) in stack.iter_mut().zip(param_oid_li) {
      *dst = resolve_param_type_oid(oid, catalog)?;
    }
    return Ok(&stack[..param_oid_li.len()]);
  }
  heap.clear();
  heap.reserve(param_oid_li.len());
  for &oid in param_oid_li {
    heap.push(resolve_param_type_oid(oid, catalog)?);
  }
  Ok(heap.as_slice())
}

/// Maps client-declared parameter OIDs into the plan cache's type list.
pub(super) fn param_type_li_from_oid_li(
  param_oid_li: &[u32],
  catalog: Option<&EmbedCatalog>,
) -> PgResult<Vec<SqlType>> {
  let mut out = Vec::with_capacity(param_oid_li.len());
  for &oid in param_oid_li {
    out.push(resolve_param_type_oid(oid, catalog)?);
  }
  Ok(out)
}

/// Wire parameter payload slices passed to [`EmbedSqlSession::decode_param_li_into`].
#[derive(Clone, Copy)]
pub(super) struct ParamWire<'a> {
  pub(super) buf: &'a [u8],
  pub(super) span_li: &'a [Option<(u32, u32)>],
}

/// Decoded parameter kept borrowed until optional type coercion finishes.
enum DecodedParam<'a> {
  Borrowed(Datum<'a>),
  Owned(OwnedDatum),
}

impl DecodedParam<'_> {
  #[inline]
  fn as_datum(&self) -> Datum<'_> {
    match self {
      Self::Borrowed(datum) => *datum,
      Self::Owned(owned) => owned.as_datum(),
    }
  }

  #[inline]
  fn into_owned(self) -> OwnedDatum {
    match self {
      Self::Borrowed(datum) => OwnedDatum::from(datum),
      Self::Owned(owned) => owned,
    }
  }
}

/// Whether `ty` decodes as raw UTF-8 text and casts across the family as a no-op.
#[inline]
const fn is_plain_text_ty(ty: SqlType) -> bool {
  matches!(ty, SqlType::Text | SqlType::Varchar)
}

/// Whether `ty` is unpacked via `SqlArray` rather than scalar opaque handling.
#[inline]
const fn is_unpacked_array_ty(ty: SqlType) -> bool {
  matches!(ty, SqlType::AnyArray)
    || (ty.is_array()
      && !matches!(
        ty,
        SqlType::RecordArray | SqlType::Int2Vector | SqlType::OidVector
      ))
}

/// Truncates a PostgreSQL `name` value to `NAMEDATALEN - 1` bytes on a UTF-8 boundary.
#[inline]
fn truncate_pg_name(text: &str) -> &str {
  if text.len() <= PG_NAME_MAX_BYTES {
    return text;
  }
  let mut end = PG_NAME_MAX_BYTES;
  while end > 0 && !text.is_char_boundary(end) {
    end -= 1;
  }
  &text[..end]
}

/// Rejects embedded NUL bytes in a PostgreSQL `cstring` parameter.
#[inline]
fn ensure_cstring_no_nul(text: &str) -> PgResult<()> {
  if text.as_bytes().contains(&0) {
    return Err(pg_error(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "C string contains a NUL byte",
    ));
  }
  Ok(())
}

fn plugin_err_to_pg(err: PluginErr) -> Box<PgDiag> {
  match err {
    PluginErr::Diag(diag) => pg_error(diag.sqlstate, diag.msg.as_ref()),
    other => pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, other.to_string()),
  }
}

/// Validates and canonicalizes an `hstore` parameter through the installed input routine.
fn invoke_hstore_in(catalog: &EmbedCatalog, raw_text: &str) -> PgResult<Option<OwnedDatum>> {
  let Some(reg_rc) = catalog.plugin_reg.as_ref() else {
    return Ok(None);
  };
  let (func_name, handler) = {
    let reg = reg_rc.borrow();
    let Some(input_name) = reg
      .resolve_type("hstore")
      .and_then(|ty| ty.input_func.as_deref())
    else {
      return Ok(None);
    };
    let Some(func) = reg.resolve_func_typed(input_name, &[SqlType::Text]) else {
      return Ok(None);
    };
    (func.meta.name.clone(), func.handler.clone())
  };
  let mut host = LocalPluginCallCtx::default();
  let out = handler
    .call_scalar(&func_name, &[SpiDatum::Text(raw_text)], &mut host)
    .map_err(plugin_err_to_pg)?;
  spi_to_base_datum(out)
    .map(Some)
    .map_err(|msg| pg_error("22000", msg))
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> EmbedSqlSession<B, P> {
  /// Casts one owned parameter datum to the binder-inferred slot type.
  pub(super) fn cast_param_datum(
    catalog: &EmbedCatalog,
    value: &OwnedDatum,
    to: SqlType,
  ) -> PgResult<Option<OwnedDatum>> {
    match value {
      OwnedDatum::Null => return Ok(Some(OwnedDatum::Null)),
      OwnedDatum::Text(text) if to == SqlType::Name => {
        let truncated = truncate_pg_name(text.as_str());
        return Ok(Some(if truncated.len() == text.len() {
          value.clone()
        } else {
          OwnedDatum::Text(LocalHipStr::from(truncated))
        }));
      }
      OwnedDatum::Text(text) if to == SqlType::Cstring => {
        return Ok((!text.as_bytes().contains(&0)).then(|| value.clone()));
      }
      OwnedDatum::Text(text) if to == SqlType::Hstore => {
        if let Some(canonical) = invoke_hstore_in(catalog, text.as_str())? {
          return Ok(Some(canonical));
        }
        return Ok(Some(value.clone()));
      }
      OwnedDatum::Text(_) if is_plain_text_ty(to) => return Ok(Some(value.clone())),
      OwnedDatum::Array(arr) => {
        if arr.as_ref().elem_type().array_of() == to {
          return Ok(Some(value.clone()));
        }
      }
      _ if value.sql_type() == Some(to) => return Ok(Some(value.clone())),
      _ => {}
    }
    let ctx = EvalCtx::new(&[], &[]);
    let Ok(casted) = cast_datum(value.as_datum(), to, &ctx) else {
      return Ok(None);
    };
    match (to, casted) {
      (SqlType::Name, Datum::Text(text)) => Ok(Some(OwnedDatum::Text(LocalHipStr::from(
        truncate_pg_name(text),
      )))),
      (SqlType::Cstring, Datum::Text(text)) => {
        Ok((!text.as_bytes().contains(&0)).then(|| OwnedDatum::Text(LocalHipStr::from(text))))
      }
      (SqlType::Hstore, Datum::Text(text)) => {
        if let Some(canonical) = invoke_hstore_in(catalog, text)? {
          Ok(Some(canonical))
        } else {
          Ok(Some(OwnedDatum::Text(LocalHipStr::from(text))))
        }
      }
      (_, other) => Ok(Some(OwnedDatum::from(other))),
    }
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
    if param_span_li.is_empty() {
      return Ok(Vec::new());
    }
    let mut out = Vec::with_capacity(param_span_li.len());
    Self::decode_param_li_into(
      catalog,
      Some(plan),
      param_oid_li,
      param_fmt_li,
      ParamWire {
        buf: param_buf,
        span_li: param_span_li,
      },
      &mut out,
    )?;
    Ok(out)
  }

  /// Decodes parameters from their declared OIDs when no plan is available.
  pub(super) fn decode_param_li_oid(
    catalog: &EmbedCatalog,
    param_oid_li: &[u32],
    param_fmt_li: &[FormatCode],
    param_buf: &[u8],
    param_span_li: &[Option<(u32, u32)>],
  ) -> PgResult<Vec<OwnedDatum>> {
    if param_span_li.is_empty() {
      return Ok(Vec::new());
    }
    let mut out = Vec::with_capacity(param_span_li.len());
    Self::decode_param_li_into(
      catalog,
      None,
      param_oid_li,
      param_fmt_li,
      ParamWire {
        buf: param_buf,
        span_li: param_span_li,
      },
      &mut out,
    )?;
    Ok(out)
  }

  /// Decodes wire bind parameters into a reusable caller-owned output buffer.
  pub(super) fn decode_param_li_into(
    catalog: &EmbedCatalog,
    plan: Option<&PlanIr>,
    param_oid_li: &[u32],
    param_fmt_li: &[FormatCode],
    wire: ParamWire<'_>,
    out: &mut Vec<OwnedDatum>,
  ) -> PgResult<()> {
    out.clear();
    if wire.span_li.is_empty() {
      return Ok(());
    }
    out.reserve(wire.span_li.len());
    let mut numeric = NumericBudget::default();
    let mut decode_buf = DecodeBuf::new();
    let plan_param_li = plan.map(PlanIr::param_li);
    for (index, span) in wire.span_li.iter().enumerate() {
      let Some((start, end)) = *span else {
        out.push(OwnedDatum::Null);
        continue;
      };
      let raw = &wire.buf[start as usize..end as usize];
      let raw_oid = param_oid_li.get(index).copied().unwrap_or(0);
      let plan_ty = plan_param_li
        .and_then(|li| li.get(index))
        .map(|info| info.sql_type);
      // OID `0` is an unspecified/inferable slot (`InvalidOid`). Any non-zero
      // OID must resolve to a built-in type or a catalog enum instead of
      // falling back silently to `Text`.
      let (raw_ty, enum_array_elem) = if raw_oid == 0 {
        (plan_ty.unwrap_or(SqlType::Text), None)
      } else if let Some(direct_ty) = OidMap::from_oid(Oid::new(raw_oid)) {
        (direct_ty, None)
      } else if let Some(elem_ty) = Self::enum_array_elem(catalog, raw_oid) {
        (SqlType::AnyArray, Some(elem_ty))
      } else if let Some(scalar_ty) = Self::enum_scalar_ty(catalog, raw_oid) {
        (scalar_ty, None)
      } else {
        return Err(pg_error(
          SQLSTATE_UNDEFINED_OBJECT,
          format!("type with OID {raw_oid} does not exist"),
        ));
      };
      let text_array_elem = enum_array_elem.or_else(|| {
        is_unpacked_array_ty(raw_ty)
          .then(|| raw_ty.array_element())
          .flatten()
      });
      let fmt = param_fmt_li.get(index).copied().unwrap_or(FormatCode::Text);
      let decoded = match (fmt, text_array_elem) {
        (FormatCode::Binary, _) => {
          decode_binary_param(&mut decode_buf, &mut numeric, raw_ty, enum_array_elem, raw)
            .map_err(binary_param_err)?
        }
        (FormatCode::Text, Some(elem_ty)) => DecodedParam::Owned(OwnedDatum::Array(
          decode_pg_array_text(elem_ty, raw)
            .map_err(|err| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, err.to_string()))?,
        )),
        (FormatCode::Text, None) => DecodedParam::Borrowed(
          decode_buf
            .decode_text(raw_ty, raw)
            .map_err(|err| text_param_error(raw_ty, raw, err))?,
        ),
      };
      let decoded = normalize_decoded_param(catalog, raw_ty, decoded)?;
      // A client-declared parameter type may differ from the type the binder
      // inferred for the same slot (psycopg declares `%s::int4` as `int2` when
      // the value is small). Cast borrowed scalars before owning them so
      // mismatched `Text`/`Varchar` or scalar inputs avoid an extra heap copy.
      let value = match plan_ty {
        Some(to) if needs_param_cast(&decoded, raw_ty, to) => {
          cast_decoded_param(catalog, &decoded, to, index)?
        }
        _ => decoded.into_owned(),
      };
      out.push(value);
    }
    Ok(())
  }
}

/// Applies per-type PostgreSQL parameter normalization/validation on decode.
fn normalize_decoded_param<'a>(
  catalog: &EmbedCatalog,
  raw_ty: SqlType,
  decoded: DecodedParam<'a>,
) -> PgResult<DecodedParam<'a>> {
  match (raw_ty, decoded) {
    (SqlType::Name, DecodedParam::Borrowed(Datum::Text(text))) => {
      Ok(DecodedParam::Borrowed(Datum::Text(truncate_pg_name(text))))
    }
    (SqlType::Cstring, DecodedParam::Borrowed(Datum::Text(text))) => {
      ensure_cstring_no_nul(text)?;
      Ok(DecodedParam::Borrowed(Datum::Text(text)))
    }
    (SqlType::Hstore, DecodedParam::Borrowed(Datum::Text(text))) => {
      if let Some(canonical) = invoke_hstore_in(catalog, text)? {
        Ok(DecodedParam::Owned(canonical))
      } else {
        Ok(DecodedParam::Borrowed(Datum::Text(text)))
      }
    }
    (_, other) => Ok(other),
  }
}

#[inline]
fn needs_param_cast(decoded: &DecodedParam<'_>, raw_ty: SqlType, to: SqlType) -> bool {
  if to == raw_ty || matches!(to, SqlType::AnyArray | SqlType::Unknown) {
    return false;
  }
  match decoded {
    DecodedParam::Borrowed(Datum::Text(_)) if is_plain_text_ty(raw_ty) && is_plain_text_ty(to) => {
      false
    }
    DecodedParam::Owned(OwnedDatum::Array(arr)) if arr.as_ref().elem_type().array_of() == to => {
      false
    }
    _ => true,
  }
}

fn cast_decoded_param(
  catalog: &EmbedCatalog,
  decoded: &DecodedParam<'_>,
  to: SqlType,
  index: usize,
) -> PgResult<OwnedDatum> {
  let ctx = EvalCtx::new(&[], &[]);
  let casted = cast_datum(decoded.as_datum(), to, &ctx).map_err(|_| {
    PgDiag::new(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      format!("cannot cast parameter {} to {}", index + 1, to.name()),
    )
  })?;
  match (to, casted) {
    (SqlType::Name, Datum::Text(text)) => {
      Ok(OwnedDatum::Text(LocalHipStr::from(truncate_pg_name(text))))
    }
    (SqlType::Cstring, Datum::Text(text)) => {
      ensure_cstring_no_nul(text)?;
      Ok(OwnedDatum::Text(LocalHipStr::from(text)))
    }
    (SqlType::Hstore, Datum::Text(text)) => {
      if let Some(canonical) = invoke_hstore_in(catalog, text)? {
        Ok(canonical)
      } else {
        Ok(OwnedDatum::Text(LocalHipStr::from(text)))
      }
    }
    (_, other) => Ok(OwnedDatum::from(other)),
  }
}

fn binary_param_err(err: ProtoError) -> Box<PgDiag> {
  let code = if matches!(err, ProtoError::LengthLimit { .. }) {
    err.sqlstate()
  } else {
    SQLSTATE_INVALID_PARAMETER_VALUE
  };
  pg_error(code, err.to_string())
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

fn decode_binary_param<'a>(
  buf: &'a mut DecodeBuf,
  numeric: &mut NumericBudget,
  ty: SqlType,
  enum_array_elem: Option<SqlType>,
  raw: &'a [u8],
) -> Result<DecodedParam<'a>, ProtoError> {
  if ty == SqlType::Numeric {
    return numeric
      .decode_scalar(raw)
      .map(OwnedDatum::Numeric)
      .map(DecodedParam::Owned);
  }
  if is_unpacked_array_ty(ty) {
    // Only fall back to `enum_array_elem` for catalog-resolved enum arrays;
    // built-in arrays must resolve their wire header element OID via `OidMap`.
    let arr = numeric.decode_array(raw, |oid| {
      OidMap::from_oid(Oid::new(oid)).or(enum_array_elem)
    })?;
    if let Some(expected) = ty.array_element()
      && arr.as_ref().elem_type() != expected
    {
      return Err(ProtoError::BadValue("array element type"));
    }
    return Ok(DecodedParam::Owned(OwnedDatum::Array(arr)));
  }
  buf.decode_binary(ty, raw).map(DecodedParam::Borrowed)
}

pub(super) fn merge_param_oid_li(client_oid_li: &[u32], inferred: &Rc<Vec<u32>>) -> Rc<Vec<u32>> {
  if client_oid_li.len() <= inferred.len()
    && client_oid_li
      .iter()
      .zip(inferred.iter())
      .all(|(&client, &inf)| client == 0 || client == inf)
  {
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
  if !is_plain_text_ty(ty)
    && !matches!(
      ty,
      SqlType::Unknown | SqlType::Record | SqlType::RecordArray
    )
  {
    let mut buf = DecodeBuf::new();
    if let Ok(datum) = buf.decode_text(ty, raw) {
      return match (ty, datum) {
        (SqlType::Name, Datum::Text(text)) => {
          OwnedDatum::Text(LocalHipStr::from(truncate_pg_name(text)))
        }
        (_, other) => OwnedDatum::from(other),
      };
    }
  }
  from_utf8(raw).map_or_else(
    |_| OwnedDatum::Bytea(LocalHipByt::from(raw)),
    |text| OwnedDatum::Text(LocalHipStr::from(text)),
  )
}
