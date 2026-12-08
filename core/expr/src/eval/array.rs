//! Built-in array operators backed by zero-copy [`SqlArrayRef`].

use anydb_base::{Datum, OwnedDatum, SqlArray, SqlArrayBuilder, SqlArrayRef, SqlType};

use super::{
  EvalCtx,
  func_call::arg,
  op::{as_i64, as_text, eval_binary, type_name, value_equal},
};
use crate::{
  error::{Error, Result},
  func::FuncId,
  ir::BinaryOp,
  text::{self, datum_to_text},
};

/// Dispatches one array built-in.
pub(crate) fn call<'a>(
  id: FuncId,
  arg_li: &[Datum<'a>],
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  match id {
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
        Some(OwnedDatum::Bytea(raw)) => Ok(Datum::Bytea(ctx.alloc_raw(raw.as_slice()))),
        Some(OwnedDatum::Vector(vec)) => Ok(Datum::Vector(ctx.alloc_vector_owned(vec))),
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
    FuncId::ArrayMake => {
      let elem_ty = arg_li
        .iter()
        .find_map(|datum| datum.sql_type())
        .unwrap_or(SqlType::Text);
      let built = SqlArray::from_datum_slice(elem_ty, arg_li)
        .map_err(|_| Error::InvalidArgument("unsupported array element value"))?;
      let stored = ctx
        .alloc_array(built.as_bytes())
        .ok_or(Error::InvalidArgument("corrupt constructed array"))?;
      Ok(Datum::Array(stored))
    }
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
    return Err(Error::TypeMismatch {
      expected: "int4",
      actual: type_name(arg(arg_li, 2, id)?),
    });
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
          return Err(Error::TypeMismatch {
            expected: "bool",
            actual: type_name(other),
          });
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
        return Err(Error::TypeMismatch {
          expected: "bool",
          actual: type_name(other),
        });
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
    Some(OwnedDatum::Bytea(value)) => Ok(Datum::Bytea(ctx.alloc_raw(value.as_slice()))),
    Some(OwnedDatum::Vector(value)) => Ok(Datum::Vector(ctx.alloc_vector_owned(value))),
    Some(OwnedDatum::Jsonb(value)) => Ok(Datum::Jsonb(ctx.alloc_raw(value.as_slice()))),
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
    _ => return Err(Error::InvalidArgument("quantified operator")),
  })
}

fn as_array(datum: Datum<'_>) -> Result<SqlArrayRef<'_>> {
  match datum {
    Datum::Array(arr) => Ok(arr),
    other => Err(Error::TypeMismatch {
      expected: "anyarray",
      actual: type_name(other),
    }),
  }
}
