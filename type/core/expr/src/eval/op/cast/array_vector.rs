//! Array and catalog-vector (`int2vector` / `oidvector`) cast helpers.

use anydb_base::{Datum, OwnedDatum, SqlArrayBuilder, parse_array_text};
use anydb_spi_type::SqlType;

use super::{super::super::EvalCtx, cast_value_mod, type_name};
use crate::{
  cast::{CastContext, cast_kind},
  error::{CastPairData, Error, Result},
  text,
};

/// Casts a catalog vector (`int2vector` or `oidvector`) into a typed SQL array.
///
/// Catalog vectors travel as space-separated text on the wire so `int2vector`
/// and `oidvector` preserve their zero-based subscript semantics when widened
/// explicitly or implicitly to an array type.
pub(crate) fn cast_catalog_vector_to_array<'a>(
  value: Datum<'a>,
  from_vec: SqlType,
  to: SqlType,
  type_mod: i32,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  if value.is_null() {
    return Ok(Datum::Null);
  }
  if !cast_kind(from_vec, to).allows(CastContext::Explicit) {
    return Err(Error::InvalidCast(Box::new(CastPairData {
      from: from_vec.name(),
      to: to.name(),
    })));
  }
  let vector = cast_to_catalog_vector(value, from_vec, ctx)?;
  cast_to_array(vector, to, type_mod, ctx)
}

/// Parses space-separated catalog vector tokens into typed integer datums.
fn parse_catalog_vector_tokens(text: &str, to: SqlType) -> Result<(SqlType, Vec<OwnedDatum>)> {
  let elem_ty = if to == SqlType::Int2Vector {
    SqlType::Int2
  } else {
    SqlType::Oid
  };
  let mut item_li = Vec::new();
  for token in text.split_ascii_whitespace() {
    let item = if elem_ty == SqlType::Int2 {
      token.parse::<i16>().map(OwnedDatum::Int2).map_err(|_| {
        Error::InvalidCast(Box::new(CastPairData {
          from: "text",
          to: to.name(),
        }))
      })?
    } else {
      token.parse::<u32>().map(OwnedDatum::Oid).map_err(|_| {
        Error::InvalidCast(Box::new(CastPairData {
          from: "text",
          to: to.name(),
        }))
      })?
    };
    item_li.push(item);
  }
  Ok((elem_ty, item_li))
}

/// Parses and normalizes space-separated catalog vector text into canonical single-space form.
fn normalize_catalog_vector_text<'a>(
  raw: &str,
  from: SqlType,
  to: SqlType,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  let (_, item_li) = parse_catalog_vector_tokens(raw, to)?;
  if item_li.is_empty() {
    return Ok(Datum::Text(""));
  }
  let mut out = String::new();
  let mut buf = itoa::Buffer::new();
  for (index, item) in item_li.iter().enumerate() {
    if index != 0 {
      out.push(' ');
    }
    match item {
      OwnedDatum::Int2(v) => out.push_str(buf.format(*v)),
      OwnedDatum::Oid(v) => out.push_str(buf.format(*v)),
      _ => {
        return Err(Error::InvalidCast(Box::new(CastPairData {
          from: from.name(),
          to: to.name(),
        })));
      }
    }
  }
  Ok(Datum::Text(ctx.alloc_text_owned(out)))
}

/// Validates or formats a value into canonical space-separated catalog vector text.
pub(super) fn cast_to_catalog_vector_text<'a>(
  value: Datum<'a>,
  from: SqlType,
  to: SqlType,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  let elem_ty = if to == SqlType::Int2Vector {
    SqlType::Int2
  } else {
    SqlType::Oid
  };
  match value {
    Datum::Text(raw) => normalize_catalog_vector_text(raw, from, to, ctx),
    Datum::Array(arr) => {
      if arr.ndim() > 1 || arr.has_null() {
        return Err(Error::InvalidCast(Box::new(CastPairData {
          from: from.name(),
          to: to.name(),
        })));
      }
      let mut out = String::new();
      for index in 0..arr.len() {
        if index != 0 {
          out.push(' ');
        }
        let rendered = if let Some(raw) = arr.get_str(index) {
          let elem = cast_value_mod(Datum::Text(raw), elem_ty, -1, ctx)?;
          text::datum_to_text(elem)
        } else {
          let owned = arr
            .get_owned(index)
            .ok_or(Error::InvalidCast(Box::new(CastPairData {
              from: from.name(),
              to: to.name(),
            })))?;
          let elem = cast_value_mod(owned.as_datum(), elem_ty, -1, ctx)?;
          text::datum_to_text(elem)
        }
        .ok_or(Error::InvalidCast(Box::new(CastPairData {
          from: from.name(),
          to: to.name(),
        })))?;
        out.push_str(&rendered);
      }
      Ok(Datum::Text(ctx.alloc_text_owned(out)))
    }
    other => {
      let rendered =
        text::datum_to_text(other).ok_or(Error::InvalidCast(Box::new(CastPairData {
          from: from.name(),
          to: to.name(),
        })))?;
      normalize_catalog_vector_text(&rendered, from, to, ctx)
    }
  }
}

/// Casts to one zero-based catalog vector (`int2vector` or `oidvector`).
///
/// An already materialized array is returned unchanged; the space-separated
/// text form that some catalog surfaces still emit is parsed into a real
/// zero-based array so `unnest` and `generate_subscripts` see the same shape
/// PostgreSQL exposes.
fn cast_to_catalog_vector<'a>(
  value: Datum<'a>,
  to: SqlType,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  let text = match value {
    Datum::Array(_) => return Ok(value),
    Datum::Text(raw) => raw,
    other => {
      return Err(Error::InvalidCast(Box::new(CastPairData {
        from: type_name(other),
        to: to.name(),
      })));
    }
  };
  let (elem_ty, item_li) = parse_catalog_vector_tokens(text, to)?;
  let len = i32::try_from(item_li.len()).map_err(|_| {
    Error::InvalidCast(Box::new(CastPairData {
      from: "text",
      to: to.name(),
    }))
  })?;
  let mut builder = SqlArrayBuilder::with_dim_li(elem_ty, &[len], &[0], false, 0)?;
  for item in item_li {
    builder.push_datum(item.as_datum())?;
  }
  store_array(builder, ctx)
}

/// Casts a PostgreSQL array text literal into a typed array.
///
/// Each element is decoded with the same cast rules as its scalar type, so
/// `'{1,2,3}'::int2[]` and `'{2018-01-01}'::date[]` share one implementation.
pub(super) fn cast_to_array<'a>(
  value: Datum<'a>,
  to: SqlType,
  type_mod: i32,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  let elem_ty = to
    .array_element()
    .ok_or(Error::InvalidCast(Box::new(CastPairData {
      from: type_name(value),
      to: to.name(),
    })))?;
  // A composite array keeps its opaque record payload in byte-string elements;
  // the wire encoder supplies the declared `record[]` element OID.
  let storage_ty = if elem_ty == SqlType::Record {
    SqlType::Bytea
  } else {
    elem_ty
  };
  let elem_mod = if matches!(elem_ty, SqlType::Varchar | SqlType::Bpchar) {
    type_mod
  } else {
    -1
  };
  match value {
    Datum::Array(arr) => {
      if arr.elem_type() == storage_ty && elem_mod < 0 {
        return Ok(value);
      }
      let ndim = arr.ndim();
      let mut dim_li = Vec::with_capacity(ndim);
      let mut lbound_li = Vec::with_capacity(ndim);
      for index in 0..ndim {
        dim_li.push(arr.dim_len(index).unwrap_or(0));
        lbound_li.push(arr.lbound(index).unwrap_or(1));
      }
      let mut builder =
        SqlArrayBuilder::with_dim_li(storage_ty, &dim_li, &lbound_li, arr.has_null(), 0)?;
      for index in 0..arr.len() {
        if arr.is_null(index) {
          builder.push_null()?;
          continue;
        }
        if let Some(raw) = arr.get_str(index) {
          let raw = if arr.elem_type() == SqlType::Bpchar && storage_ty != SqlType::Bpchar {
            raw.trim_end_matches(' ')
          } else {
            raw
          };
          builder.push_datum(cast_value_mod(Datum::Text(raw), storage_ty, elem_mod, ctx)?)?;
          continue;
        }
        let owned = arr
          .get_owned(index)
          .ok_or(Error::InvalidCast(Box::new(CastPairData {
            from: "anyarray",
            to: to.name(),
          })))?;
        let cast = cast_value_mod(owned.as_datum(), storage_ty, elem_mod, ctx)?;
        builder.push_datum(cast)?;
      }
      store_array(builder, ctx)
    }
    Datum::Text(raw) => {
      let trimmed = raw.trim_start();
      if matches!(elem_ty, SqlType::Int2 | SqlType::Oid)
        && !trimmed.starts_with('{')
        && !trimmed.starts_with('[')
      {
        let vec_ty = if elem_ty == SqlType::Int2 {
          SqlType::Int2Vector
        } else {
          SqlType::OidVector
        };
        return cast_catalog_vector_to_array(Datum::Text(raw), vec_ty, to, type_mod, ctx);
      }
      let parsed = parse_array_text(raw)?;
      let has_null = parsed.item_li.iter().any(Option::is_none);
      let mut builder =
        SqlArrayBuilder::with_dim_li(storage_ty, &parsed.dim_li, &parsed.lbound_li, has_null, 0)?;
      for item in parsed.item_li {
        match item {
          None => builder.push_null()?,
          Some(raw_elem) => {
            let cast = cast_value_mod(Datum::Text(raw_elem.as_str()), storage_ty, elem_mod, ctx)?;
            builder.push_datum(cast)?;
          }
        }
      }
      store_array(builder, ctx)
    }
    other => Err(Error::InvalidCast(Box::new(CastPairData {
      from: type_name(other),
      to: to.name(),
    }))),
  }
}

/// Copies a finished array builder into the expression arena.
pub(crate) fn store_array<'a>(builder: SqlArrayBuilder, ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  let built = builder.finish()?;
  let stored = ctx
    .alloc_array(built.as_bytes())
    .ok_or(Error::InvalidArgument("corrupt array literal"))?;
  Ok(Datum::Array(stored))
}
