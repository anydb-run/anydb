//! Built-in array operators backed by zero-copy [`SqlArrayRef`].

use core::iter::repeat_n;

use anydb_base::{Datum, OwnedDatum, SqlArray, SqlArrayBuilder, SqlArrayRef};
use anydb_spi_type::SqlType;

use super::{
  EvalCtx,
  func_call::arg,
  op::{as_i64, as_text, eval_binary, type_name, value_equal},
};
use crate::{
  error::{Error, Result, TypeMismatchData},
  func::FuncId,
  ir::BinaryOp,
  text::{self, datum_to_text},
};

/// Maximum elements materialized by scalar target-list `generate_series`.
const MAX_GENERATE_SERIES_LEN: usize = 1_000_000;

/// Dispatches one array built-in.
pub(crate) fn call<'a>(
  id: FuncId,
  arg_li: &[Datum<'a>],
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  match id {
    // A target-list `generate_series` call yields one row per integer in the
    // range; the projection executor expands the array this function returns.
    FuncId::GenerateSeries => {
      if arg_li.iter().any(|value| matches!(value, Datum::Null)) {
        return Ok(Datum::Null);
      }
      let to_i32 = |value: Datum<'_>| -> Result<i32> {
        i32::try_from(as_i64(value)?).map_err(|_| Error::NumericOutOfRange("generate_series"))
      };
      let start = to_i32(arg(arg_li, 0, id)?)?;
      let stop = to_i32(arg(arg_li, 1, id)?)?;
      let step = if arg_li.len() > 2 {
        to_i32(arg(arg_li, 2, id)?)?
      } else {
        1
      };
      if step == 0 {
        return Err(Error::InvalidArgument(
          "generate_series step size cannot equal zero",
        ));
      }
      let count = if (step > 0 && start > stop) || (step < 0 && start < stop) {
        0
      } else {
        let span = (i128::from(stop) - i128::from(start)).abs();
        let count_i128 = span / i128::from(step).abs() + 1;
        usize::try_from(count_i128)
          .ok()
          .filter(|&n| n <= MAX_GENERATE_SERIES_LEN)
          .ok_or(Error::NumericOutOfRange("generate_series"))?
      };
      let mut builder = SqlArrayBuilder::with_capacity(SqlType::Int4, count, false, 0)?;
      let step_i128 = i128::from(step);
      let mut value = i128::from(start);
      for _ in 0..count {
        let item = i32::try_from(value).map_err(|_| Error::NumericOutOfRange("generate_series"))?;
        builder.push_datum(Datum::Int4(item))?;
        value += step_i128;
      }
      let built = builder
        .finish()
        .map_err(|_| Error::InvalidArgument("invalid generate_series array shape"))?;
      store_array(ctx, built)
    }
    // A target-list `generate_subscripts` call yields one row per subscript;
    // the projection executor expands the array this function returns.
    FuncId::GenerateSubscripts => {
      let arr = as_array(arg(arg_li, 0, id)?)?;
      let dimension = as_i64(arg(arg_li, 1, id)?)?;
      let axis = if dimension >= 1 && dimension <= arr.ndim() as i64 {
        Some((dimension - 1) as usize)
      } else {
        None
      };
      let (len, base) = axis.map_or((0, 1), |axis| {
        (
          arr.dim_len(axis).unwrap_or(0) as usize,
          i64::from(arr.lbound(axis).unwrap_or(1)),
        )
      });
      let mut builder = SqlArrayBuilder::with_capacity(SqlType::Int4, len, false, 0)?;
      for offset in 0..len {
        let index = i64::try_from(offset)
          .ok()
          .and_then(|offset| base.checked_add(offset))
          .and_then(|index| i32::try_from(index).ok());
        let Some(value) = index else {
          return Err(Error::InvalidArgument(
            "generate_subscripts result exceeds int4",
          ));
        };
        builder.push_datum(Datum::Int4(value))?;
      }
      let built = builder
        .finish()
        .map_err(|_| Error::InvalidArgument("invalid subscript array shape"))?;
      store_array(ctx, built)
    }
    // Catalog vectors travel as their canonical space-separated text and are
    // addressed from subscript zero. The binder keeps `int2vector` and
    // `oidvector` distinct so an all-non-negative `int2vector` keeps its
    // `int2` width instead of being reported as an `oid`.
    FuncId::Int2VectorGet | FuncId::OidVectorGet => {
      let raw = as_text(arg(arg_li, 0, id)?)?;
      let idx = as_i64(arg(arg_li, 1, id)?)?;
      vector_get(raw, idx, id == FuncId::Int2VectorGet)
    }
    FuncId::ArrayGet => {
      let arr = as_array(arg(arg_li, 0, id)?)?;
      let idx = as_i64(arg(arg_li, 1, id)?)?;
      if arr.ndim() != 1 {
        return Ok(Datum::Null);
      }
      let lbound = i64::from(arr.lbound(0).unwrap_or(1));
      let Some(rel) = idx.checked_sub(lbound) else {
        return Ok(Datum::Null);
      };
      if rel < 0 || rel as usize >= arr.len() {
        return Ok(Datum::Null);
      }
      let pos = rel as usize;
      if arr.is_null(pos) {
        return Ok(Datum::Null);
      }
      if let Some(borrowed) = arr.get_datum(pos) {
        return Ok(borrowed);
      }
      match arr.get_owned(pos) {
        Some(OwnedDatum::Numeric(num)) => Ok(Datum::Numeric(ctx.alloc_numeric(num))),
        Some(OwnedDatum::Inet(net)) => Ok(Datum::Inet(net)),
        Some(OwnedDatum::MacAddr(mac)) => Ok(Datum::MacAddr(mac)),
        Some(OwnedDatum::MacAddr8(mac)) => Ok(Datum::MacAddr8(mac)),
        Some(OwnedDatum::Hash16(hash)) => Ok(Datum::Hash16(hash)),
        Some(OwnedDatum::Hash32(hash)) => ctx
          .alloc_raw(hash.as_slice())
          .try_into()
          .map(Datum::Hash32)
          .map_err(|_| Error::InvalidArgument("hash32 element must be 32 bytes")),
        Some(OwnedDatum::Bit(bit)) => Ok(Datum::Bit(ctx.alloc_bit(bit.as_bytes())?)),
        Some(OwnedDatum::TsVector(tsv)) => Ok(Datum::TsVector(ctx.alloc_tsvector(tsv.as_bytes())?)),
        Some(OwnedDatum::TsQuery(tsq)) => Ok(Datum::TsQuery(ctx.alloc_tsquery(tsq.as_bytes())?)),
        Some(OwnedDatum::Bytea(raw)) => Ok(Datum::Bytea(ctx.alloc_raw(raw.as_slice()))),
        Some(OwnedDatum::Vector(vec)) => Ok(Datum::Vector(ctx.alloc_vector_owned(vec))),
        Some(OwnedDatum::Jsonb(value)) => Ok(Datum::Jsonb(ctx.alloc_jsonb_owned(value)?)),
        Some(_) | None => Err(Error::InvalidArgument("unsupported array element value")),
      }
    }
    FuncId::ArrayLength => {
      let arr = as_array(arg(arg_li, 0, id)?)?;
      let dim = as_i64(arg(arg_li, 1, id)?)?;
      if dim < 1 {
        return Ok(Datum::Null);
      }
      let Ok(dim_idx) = usize::try_from(dim - 1) else {
        return Ok(Datum::Null);
      };
      Ok(match arr.dim_len(dim_idx) {
        Some(len) => Datum::Int4(len),
        None => Datum::Null,
      })
    }
    FuncId::Cardinality => {
      let arr = as_array(arg(arg_li, 0, id)?)?;
      let len = i32::try_from(arr.len()).map_err(|_| Error::NumericOutOfRange("cardinality"))?;
      Ok(Datum::Int4(len))
    }
    FuncId::ArrayAppend => {
      let first = arg(arg_li, 0, id)?;
      let value = arg(arg_li, 1, id)?;
      let arr = match first {
        Datum::Null => None,
        other => Some(as_array(other)?),
      };
      if let Some(arr) = arr {
        ensure_1d(arr)?;
      }
      let elem_ty = arr.map_or_else(
        || value.sql_type().unwrap_or(SqlType::Text),
        |arr| arr.elem_type(),
      );
      let old_len = arr.map_or(0, |arr| arr.len());
      let has_null = arr.is_some_and(|arr| arr.has_null()) || value.is_null();
      let mut builder = SqlArrayBuilder::with_capacity(elem_ty, old_len + 1, has_null, 0)?;
      if let Some(arr) = arr {
        for idx in 0..arr.len() {
          if arr.is_null(idx) {
            builder.push_null()?;
            continue;
          }
          if let Some(item) = arr.get_datum(idx) {
            builder.push_datum(item)?;
            continue;
          }
          let owned = arr
            .get_owned(idx)
            .ok_or(Error::InvalidArgument("unsupported array element value"))?;
          builder.push_datum(owned.as_datum())?;
        }
      }
      if value.is_null() {
        builder.push_null()?;
      } else {
        builder.push_datum(value)?;
      }
      let built = builder.finish()?;
      let stored = ctx
        .alloc_array(built.as_bytes())
        .ok_or(Error::InvalidArgument("corrupt array literal"))?;
      Ok(Datum::Array(stored))
    }
    FuncId::ArrayContains => {
      let left = as_array(arg(arg_li, 0, id)?)?;
      let right = as_array(arg(arg_li, 1, id)?)?;
      Ok(Datum::Bool(left.contains(right)))
    }
    FuncId::ArrayContained => {
      let left = as_array(arg(arg_li, 0, id)?)?;
      let right = as_array(arg(arg_li, 1, id)?)?;
      Ok(Datum::Bool(left.contained_by(right)))
    }
    FuncId::ArrayOverlap => {
      let left = as_array(arg(arg_li, 0, id)?)?;
      let right = as_array(arg(arg_li, 1, id)?)?;
      Ok(Datum::Bool(left.overlaps(right)))
    }
    FuncId::ArrayConcat => {
      let left = as_array(arg(arg_li, 0, id)?)?;
      let right = as_array(arg(arg_li, 1, id)?)?;
      let merged = left
        .concat(right)
        .map_err(|_| Error::InvalidArgument("incompatible array types for concatenation"))?;
      let stored = ctx
        .alloc_array(merged.as_bytes())
        .ok_or(Error::InvalidArgument("corrupt concatenated array"))?;
      Ok(Datum::Array(stored))
    }
    FuncId::ArrayAnyEq => {
      let needle = arg(arg_li, 0, id)?;
      let rhs = arg(arg_li, 1, id)?;
      if rhs.is_null() {
        return Ok(Datum::Null);
      }
      let arr = as_array(rhs)?;
      Ok(match arr.any_eq(needle) {
        Some(flag) => Datum::Bool(flag),
        None => Datum::Null,
      })
    }
    FuncId::ArrayAnyOp | FuncId::ArrayAllOp => array_quantified(id, arg_li, ctx),
    FuncId::ArrayPosition => {
      let lhs = arg(arg_li, 0, id)?;
      if lhs.is_null() {
        return Ok(Datum::Null);
      }
      let arr = as_array(lhs)?;
      ensure_1d(arr)?;
      let needle = arg(arg_li, 1, id)?;
      let lbound = i64::from(arr.lbound(0).unwrap_or(1));
      // PostgreSQL defaults the search start to the array lower bound. A start
      // below the bound is clamped by `saturating_sub`.
      let start = match arg_li.get(2).copied() {
        None | Some(Datum::Null) => lbound,
        Some(d) => {
          i64::from(i32::try_from(as_i64(d)?).map_err(|_| Error::NumericOutOfRange("start"))?)
        }
      };
      let start_idx = usize::try_from(start.saturating_sub(lbound).max(0)).unwrap_or(usize::MAX);
      for index in start_idx..arr.len() {
        if elem_equal(arr, index, needle, ctx)? {
          let pos = i32::try_from(lbound + i64::try_from(index).unwrap_or(0))
            .map_err(|_| Error::NumericOutOfRange("array position"))?;
          return Ok(Datum::Int4(pos));
        }
      }
      Ok(Datum::Null)
    }
    FuncId::ArrayMake => array_make(arg_li, ctx),
    FuncId::ArraySlice => {
      let lhs = arg(arg_li, 0, id)?;
      if lhs.is_null() {
        return Ok(Datum::Null);
      }
      let arr = as_array(lhs)?;
      ensure_1d(arr)?;
      if arr.ndim() == 0 {
        return build_array(ctx, arr.elem_type(), &[]);
      }
      let lbound = i64::from(arr.lbound(0).unwrap_or(1));
      let len = i64::try_from(arr.len()).map_err(|_| Error::NumericOutOfRange("array length"))?;
      let lower = bound_of(arg_li.get(1).copied(), lbound)?;
      let upper = bound_of(arg_li.get(2).copied(), lbound.saturating_add(len - 1))?;
      let start = lower.max(lbound);
      let end = upper.min(lbound.saturating_add(len - 1));
      if start > end {
        return build_array(ctx, arr.elem_type(), &[]);
      }
      let mut item_li = Vec::new();
      for index in start..=end {
        let pos =
          usize::try_from(index - lbound).map_err(|_| Error::NumericOutOfRange("array slice"))?;
        item_li.push(match arr.get_datum(pos) {
          Some(datum) => OwnedDatum::from(datum),
          None => arr.get_owned(pos).unwrap_or(OwnedDatum::Null),
        });
      }
      build_array(ctx, arr.elem_type(), &item_li)
    }
    FuncId::StringToArray => {
      let raw_text = arg(arg_li, 0, id)?;
      if raw_text.is_null() {
        return Ok(Datum::Null);
      }
      let text = as_text(raw_text)?;
      let raw_delim = arg(arg_li, 1, id)?;
      let null_text = match arg_li.get(2).copied() {
        None | Some(Datum::Null) => None,
        Some(datum) => Some(as_text(datum)?),
      };
      let mut item_li = Vec::new();
      if raw_delim.is_null() {
        for ch in text.chars() {
          let mut buf = [0_u8; 4];
          let piece: &str = ch.encode_utf8(&mut buf);
          if null_text == Some(piece) {
            item_li.push(OwnedDatum::Null);
          } else {
            item_li.push(OwnedDatum::Text(piece.into()));
          }
        }
      } else {
        let delim = as_text(raw_delim)?;
        if !text.is_empty() {
          if delim.is_empty() {
            if null_text == Some(text) {
              item_li.push(OwnedDatum::Null);
            } else {
              item_li.push(OwnedDatum::Text(text.into()));
            }
          } else {
            for part in text.split(delim) {
              if null_text == Some(part) {
                item_li.push(OwnedDatum::Null);
              } else {
                item_li.push(OwnedDatum::Text(part.into()));
              }
            }
          }
        }
      }
      build_array(ctx, SqlType::Text, &item_li)
    }
    FuncId::ArrayToString => {
      let lhs = arg(arg_li, 0, id)?;
      let raw_delim = arg(arg_li, 1, id)?;
      if lhs.is_null() || raw_delim.is_null() {
        return Ok(Datum::Null);
      }
      let arr = as_array(lhs)?;
      ensure_1d(arr)?;
      let delim = as_text(raw_delim)?;
      let null_text = match arg_li.get(2).copied() {
        None | Some(Datum::Null) => None,
        Some(datum) => Some(as_text(datum)?),
      };
      let mut out = String::new();
      let mut first = true;
      for index in 0..arr.len() {
        let text = if arr.is_null(index) {
          let Some(null_text) = null_text else {
            continue;
          };
          Some(String::from(null_text))
        } else {
          match arr.get_datum(index) {
            Some(datum) => datum_to_text(datum),
            None => arr
              .get_owned(index)
              .and_then(|owned| datum_to_text(owned.as_datum())),
          }
        };
        if let Some(text) = text {
          if !first {
            text::push_bounded(&mut out, delim)
              .map_err(|_| Error::InvalidArgument("array_to_string result is too large"))?;
          }
          text::push_bounded(&mut out, &text)
            .map_err(|_| Error::InvalidArgument("array_to_string result is too large"))?;
          first = false;
        }
      }
      Ok(Datum::Text(ctx.alloc_text_owned(out)))
    }
    FuncId::ArrayPositions => {
      let lhs = arg(arg_li, 0, id)?;
      if lhs.is_null() {
        return Ok(Datum::Null);
      }
      let arr = as_array(lhs)?;
      ensure_1d(arr)?;
      let needle = arg(arg_li, 1, id)?;
      let lbound = i64::from(arr.lbound(0).unwrap_or(1));
      let mut item_li = Vec::new();
      for index in 0..arr.len() {
        if elem_equal(arr, index, needle, ctx)? {
          let pos = i32::try_from(lbound + i64::try_from(index).unwrap_or(0))
            .map_err(|_| Error::NumericOutOfRange("array position"))?;
          item_li.push(OwnedDatum::Int4(pos));
        }
      }
      build_array(ctx, SqlType::Int4, &item_li)
    }
    FuncId::ArrayRemove => {
      let lhs = arg(arg_li, 0, id)?;
      if lhs.is_null() {
        return Ok(Datum::Null);
      }
      let arr = as_array(lhs)?;
      ensure_1d(arr)?;
      let needle = arg(arg_li, 1, id)?;
      let mut item_li = Vec::new();
      for index in 0..arr.len() {
        let item = match arr.get_datum(index) {
          Some(datum) => OwnedDatum::from(datum),
          None => arr.get_owned(index).unwrap_or(OwnedDatum::Null),
        };
        if value_equal(item.as_datum(), needle, ctx)? {
          continue;
        }
        item_li.push(item);
      }
      build_array(ctx, arr.elem_type(), &item_li)
    }
    _ => Err(Error::InvalidArgument("not an array function")),
  }
}

/// Compares one array element against `needle` with scalar equality rules.
///
/// Fixed-width elements compare zero-copy; varlen elements are decoded into an
/// owning value first. `NULL` matches `NULL`, as `IS NOT DISTINCT FROM`.
fn elem_equal<'a>(
  arr: SqlArrayRef<'a>,
  index: usize,
  needle: Datum<'a>,
  ctx: &'a EvalCtx<'a>,
) -> Result<bool> {
  match arr.get_datum(index) {
    Some(datum) => value_equal(datum, needle, ctx),
    None => {
      let owned = arr.get_owned(index).unwrap_or(OwnedDatum::Null);
      value_equal(owned.as_datum(), needle, ctx)
    }
  }
}

/// Reads one element of a canonical `int2vector` or `oidvector` literal.
///
/// Both vector types use space-separated decimal elements with a zero lower
/// bound. `int2` selects the signed 16-bit width of `int2vector`; otherwise the
/// element is reported as the unsigned `oid` of `oidvector`. An empty vector
/// and an out-of-range subscript both yield SQL `NULL`.
fn vector_get<'a>(raw: &str, index: i64, int2: bool) -> Result<Datum<'a>> {
  let malformed = || {
    Error::TypeMismatch(Box::new(TypeMismatchData {
      expected: "anyarray",
      actual: "text",
    }))
  };
  if raw.is_empty() {
    return Ok(Datum::Null);
  }
  let mut value_li: Vec<i64> = Vec::new();
  for token in raw.split(' ') {
    if token.is_empty() {
      return Err(malformed());
    }
    value_li.push(token.parse::<i64>().map_err(|_| malformed())?);
  }
  let Ok(position) = usize::try_from(index) else {
    return Ok(Datum::Null);
  };
  let Some(&value) = value_li.get(position) else {
    return Ok(Datum::Null);
  };
  if int2 {
    return i16::try_from(value)
      .map(Datum::Int2)
      .map_err(|_| malformed());
  }
  u32::try_from(value)
    .map(Datum::Oid)
    .map_err(|_| malformed())
}

fn bound_of(datum: Option<Datum<'_>>, default: i64) -> Result<i64> {
  match datum {
    None | Some(Datum::Null) => Ok(default),
    Some(datum) => as_i64(datum),
  }
}

fn build_array<'a>(
  ctx: &'a EvalCtx<'a>,
  elem_ty: SqlType,
  item_li: &[OwnedDatum],
) -> Result<Datum<'a>> {
  let built = SqlArray::from_owned_slice(elem_ty, item_li)
    .map_err(|_| Error::InvalidArgument("unsupported array element value"))?;
  let stored = ctx
    .alloc_array(built.as_bytes())
    .ok_or(Error::InvalidArgument("corrupt constructed array"))?;
  Ok(Datum::Array(stored))
}

/// Rejects a multidimensional array where only a flat sequence is defined.
fn ensure_1d(arr: SqlArrayRef<'_>) -> Result<()> {
  if arr.ndim() > 1 {
    return Err(Error::InvalidArgument(
      "multidimensional arrays are not supported",
    ));
  }
  Ok(())
}

/// Folds a quantified array comparison into three-valued logic.
///
/// `ANY` is true when one element satisfies the operator and `ALL` requires
/// every element to do so; a `NULL` element makes an otherwise undecided
/// result `NULL`, matching PostgreSQL.
fn array_quantified<'a>(
  id: FuncId,
  arg_li: &[Datum<'a>],
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  let left = arg(arg_li, 0, id)?;
  let rhs = arg(arg_li, 1, id)?;
  let Datum::Int4(code) = arg(arg_li, 2, id)? else {
    return Err(Error::TypeMismatch(Box::new(TypeMismatchData {
      expected: "int4",
      actual: type_name(arg(arg_li, 2, id)?),
    })));
  };
  let (op, negated) = code_to_binary(code)?;
  let arr = as_array(rhs)?;
  let all = id == FuncId::ArrayAllOp;
  let mut saw_null = false;
  for index in 0..arr.len() {
    let element = if arr.is_null(index) {
      Datum::Null
    } else {
      array_element(arr, index, ctx)?
    };
    let outcome = eval_binary(op, left, element, ctx)?;
    // `!~~` negates each element comparison, keeping NULL as NULL.
    let outcome = if negated {
      match outcome {
        Datum::Bool(value) => Datum::Bool(!value),
        Datum::Null => Datum::Null,
        other => {
          return Err(Error::TypeMismatch(Box::new(TypeMismatchData {
            expected: "bool",
            actual: type_name(other),
          })));
        }
      }
    } else {
      outcome
    };
    match outcome {
      Datum::Bool(true) if !all => return Ok(Datum::Bool(true)),
      Datum::Bool(false) if all => return Ok(Datum::Bool(false)),
      Datum::Bool(_) => {}
      Datum::Null => saw_null = true,
      other => {
        return Err(Error::TypeMismatch(Box::new(TypeMismatchData {
          expected: "bool",
          actual: type_name(other),
        })));
      }
    }
  }
  Ok(if saw_null {
    Datum::Null
  } else {
    Datum::Bool(all)
  })
}

/// Materializes one array element for comparison.
fn array_element<'a>(
  arr: SqlArrayRef<'a>,
  index: usize,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  if let Some(borrowed) = arr.get_datum(index) {
    return Ok(borrowed);
  }
  match arr.get_owned(index) {
    Some(OwnedDatum::Numeric(value)) => Ok(Datum::Numeric(ctx.alloc_numeric(value))),
    Some(OwnedDatum::Inet(value)) => Ok(Datum::Inet(value)),
    Some(OwnedDatum::MacAddr(value)) => Ok(Datum::MacAddr(value)),
    Some(OwnedDatum::MacAddr8(value)) => Ok(Datum::MacAddr8(value)),
    Some(OwnedDatum::Hash16(value)) => Ok(Datum::Hash16(value)),
    Some(OwnedDatum::Hash32(value)) => ctx
      .alloc_raw(value.as_slice())
      .try_into()
      .map(Datum::Hash32)
      .map_err(|_| Error::InvalidArgument("hash32 element must be 32 bytes")),
    Some(OwnedDatum::Bit(value)) => Ok(Datum::Bit(ctx.alloc_bit(value.as_bytes())?)),
    Some(OwnedDatum::TsVector(value)) => Ok(Datum::TsVector(ctx.alloc_tsvector(value.as_bytes())?)),
    Some(OwnedDatum::TsQuery(value)) => Ok(Datum::TsQuery(ctx.alloc_tsquery(value.as_bytes())?)),
    Some(OwnedDatum::Bytea(value)) => Ok(Datum::Bytea(ctx.alloc_raw(value.as_slice()))),
    Some(OwnedDatum::Vector(value)) => Ok(Datum::Vector(ctx.alloc_vector_owned(value))),
    Some(OwnedDatum::Jsonb(value)) => Ok(Datum::Jsonb(ctx.alloc_jsonb_owned(value)?)),
    Some(_) => Err(Error::InvalidArgument("unsupported array element value")),
    None => Ok(Datum::Null),
  }
}

/// Maps the wire operator code carried by [`FuncId::ArrayAnyOp`] together with
/// whether the pattern operator is negated (`!~~` / `!~~*`).
fn code_to_binary(code: i32) -> Result<(BinaryOp, bool)> {
  Ok(match code {
    0 => (BinaryOp::Eq, false),
    1 => (BinaryOp::Ne, false),
    2 => (BinaryOp::Lt, false),
    3 => (BinaryOp::Le, false),
    4 => (BinaryOp::Gt, false),
    5 => (BinaryOp::Ge, false),
    6 => (BinaryOp::Like, false),
    7 => (BinaryOp::LikeInsensitive, false),
    8 => (BinaryOp::Like, true),
    9 => (BinaryOp::LikeInsensitive, true),
    10 => (BinaryOp::RegexMatch, false),
    11 => (BinaryOp::RegexMatchInsensitive, false),
    12 => (BinaryOp::RegexMatch, true),
    13 => (BinaryOp::RegexMatchInsensitive, true),
    _ => return Err(Error::InvalidArgument("quantified operator")),
  })
}

/// Builds a one- or multi-dimensional array from `ARRAY[...]` elements.
///
/// Nested constructors pass inner arrays as parameters, so the element type and
/// inner dimensions are taken from the first non-NULL array and every sibling
/// must match, exactly as PostgreSQL validates a multidimensional literal.
fn array_make<'a>(arg_li: &[Datum<'a>], ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  if !arg_li.iter().any(|datum| matches!(datum, Datum::Array(_))) {
    let elem_ty = arg_li
      .iter()
      .find_map(|datum| datum.sql_type())
      .unwrap_or(SqlType::Text);
    let built = SqlArray::from_datum_slice(elem_ty, arg_li)
      .map_err(|_| Error::InvalidArgument("unsupported array element value"))?;
    return store_array(ctx, built);
  }
  let mut elem_ty = None;
  let mut inner_dim_li: Option<Vec<i32>> = None;
  let mut inner_lbound_li: Option<Vec<i32>> = None;
  for datum in arg_li {
    match datum {
      Datum::Array(arr) => {
        if elem_ty.is_none() {
          elem_ty = Some(arr.elem_type());
          inner_dim_li = Some(
            (0..arr.ndim())
              .map(|idx| arr.dim_len(idx).unwrap_or(0))
              .collect(),
          );
          inner_lbound_li = Some(
            (0..arr.ndim())
              .map(|idx| arr.lbound(idx).unwrap_or(1))
              .collect(),
          );
        } else if elem_ty != Some(arr.elem_type()) {
          return Err(Error::InvalidArgument(
            "multidimensional arrays must have array expressions with matching element types",
          ));
        } else {
          let dim_li: Vec<i32> = (0..arr.ndim())
            .map(|idx| arr.dim_len(idx).unwrap_or(0))
            .collect();
          if inner_dim_li.as_ref() != Some(&dim_li) {
            return Err(Error::InvalidArgument(
              "multidimensional arrays must have array expressions with matching dimensions",
            ));
          }
        }
      }
      Datum::Null => {}
      _ => {
        return Err(Error::InvalidArgument(
          "cannot mix array and non-array expressions in an ARRAY constructor",
        ));
      }
    }
  }
  let elem_ty = elem_ty.unwrap_or(SqlType::Text);
  let inner_dim_li = inner_dim_li.unwrap_or_default();
  let inner_lbound_li = inner_lbound_li.unwrap_or_default();
  // An all-empty inner constructor yields PostgreSQL's empty array instead of
  // an outer dimension with no payload.
  let (dim_li, lbound_li) = if inner_dim_li.is_empty() {
    (Vec::new(), Vec::new())
  } else {
    let outer = i32::try_from(arg_li.len())
      .map_err(|_| Error::InvalidArgument("array dimension overflow"))?;
    let mut dim_li = Vec::with_capacity(inner_dim_li.len() + 1);
    dim_li.push(outer);
    dim_li.extend(inner_dim_li);
    let mut lbound_li = Vec::with_capacity(inner_lbound_li.len() + 1);
    lbound_li.push(1);
    lbound_li.extend(inner_lbound_li);
    (dim_li, lbound_li)
  };
  let row_len = dim_li.get(1..).map_or(0_usize, |dims| {
    dims.iter().fold(1_usize, |acc, &dim| {
      acc.saturating_mul(usize::try_from(dim).unwrap_or(0))
    })
  });
  let mut flat_li: Vec<OwnedDatum> = Vec::new();
  for datum in arg_li {
    match datum {
      Datum::Array(arr) => {
        for idx in 0..arr.len() {
          flat_li.push(match arr.get_datum(idx) {
            Some(value) => OwnedDatum::from(value),
            None => arr.get_owned(idx).unwrap_or(OwnedDatum::Null),
          });
        }
      }
      _ => flat_li.extend(repeat_n(OwnedDatum::Null, row_len)),
    }
  }
  let has_null = flat_li.iter().any(OwnedDatum::is_null);
  let mut builder = SqlArrayBuilder::with_dim_li(elem_ty, &dim_li, &lbound_li, has_null, 0)
    .map_err(|_| Error::InvalidArgument("invalid multidimensional array shape"))?;
  for item in &flat_li {
    if item.is_null() {
      builder
        .push_null()
        .map_err(|_| Error::InvalidArgument("invalid multidimensional array shape"))?;
    } else {
      builder
        .push_datum(item.as_datum())
        .map_err(|_| Error::InvalidArgument("unsupported array element value"))?;
    }
  }
  let built = builder
    .finish()
    .map_err(|_| Error::InvalidArgument("invalid multidimensional array shape"))?;
  store_array(ctx, built)
}

/// Stores a constructed array in the evaluation context.
fn store_array<'a>(ctx: &'a EvalCtx<'a>, built: SqlArray) -> Result<Datum<'a>> {
  let stored = ctx
    .alloc_array(built.as_bytes())
    .ok_or(Error::InvalidArgument("corrupt constructed array"))?;
  Ok(Datum::Array(stored))
}

fn as_array(datum: Datum<'_>) -> Result<SqlArrayRef<'_>> {
  match datum {
    Datum::Array(arr) => Ok(arr),
    other => Err(Error::TypeMismatch(Box::new(TypeMismatchData {
      expected: "anyarray",
      actual: type_name(other),
    }))),
  }
}
