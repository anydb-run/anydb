//! Built-in array operators backed by zero-copy [`PgArrayRef`].

use anydb_base::{Datum, OwnedDatum, PgArray, PgArrayRef, SqlType};

use super::{
  EvalCtx,
  func_call::arg,
  ops::{as_i64, type_name},
};
use crate::{
  error::{Error, Result},
  func::FuncId,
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
        Some(OwnedDatum::Bytea(raw)) => Ok(Datum::Bytea(ctx.alloc_bytes(raw.as_slice()))),
        Some(OwnedDatum::Vector(vec)) => Ok(Datum::Vector(ctx.alloc_vector(&vec))),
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
    FuncId::ArrayPosition => {
      let lhs = arg(arg_li, 0, id)?;
      if lhs.is_null() {
        return Ok(Datum::Null);
      }
      let arr = as_array(lhs)?;
      let needle = arg(arg_li, 1, id)?;
      let start = match arg_li.get(2).copied() {
        None | Some(Datum::Null) => 1_i32,
        Some(d) => i32::try_from(as_i64(d)?).map_err(|_| Error::NumericOutOfRange("start"))?,
      };
      Ok(match arr.position(needle, start) {
        Some(pos) => Datum::Int4(pos),
        None => Datum::Null,
      })
    }
    FuncId::ArrayMake => {
      let elem_ty = arg_li
        .iter()
        .find_map(|datum| datum.sql_type())
        .unwrap_or(SqlType::Text);
      let built = PgArray::from_datum_slice(elem_ty, arg_li)
        .map_err(|_| Error::InvalidArgument("unsupported array element value"))?;
      let stored = ctx
        .alloc_array(built.as_bytes())
        .ok_or(Error::InvalidArgument("corrupt constructed array"))?;
      Ok(Datum::Array(stored))
    }
    _ => Err(Error::InvalidArgument("not an array function")),
  }
}

fn as_array(datum: Datum<'_>) -> Result<PgArrayRef<'_>> {
  match datum {
    Datum::Array(arr) => Ok(arr),
    other => Err(Error::TypeMismatch {
      expected: "anyarray",
      actual: type_name(other),
    }),
  }
}
