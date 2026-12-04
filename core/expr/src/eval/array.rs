//! Built-in array operators backed by zero-copy [`PgArrayRef`].

use anydb_base::{
  Datum, JsonbRef, OwnedDatum, PgArray, PgArrayRef, SqlType, write_date, write_time, write_time_tz,
};

use super::{
  EvalCtx,
  func_call::arg,
  ops::{as_i64, as_text, type_name, value_equal},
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
    FuncId::ArraySlice => {
      let arr = as_array(arg(arg_li, 0, id)?)?;
      if arr.ndim() != 1 {
        return Ok(Datum::Null);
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
        item_li.push(arr.get_owned(pos).unwrap_or(OwnedDatum::Null));
      }
      build_array(ctx, arr.elem_type(), &item_li)
    }
    FuncId::StringToArray => {
      let text = as_text(arg(arg_li, 0, id)?)?;
      let delim = as_text(arg(arg_li, 1, id)?)?;
      let null_text = match arg_li.get(2).copied() {
        None | Some(Datum::Null) => None,
        Some(datum) => Some(as_text(datum)?),
      };
      let mut item_li = Vec::new();
      if delim.is_empty() {
        for ch in text.chars() {
          item_li.push(OwnedDatum::Text(ch.to_string().into()));
        }
      } else {
        for part in text.split(delim) {
          item_li.push(OwnedDatum::Text(part.into()));
        }
      }
      if let Some(null_text) = null_text {
        for item in &mut item_li {
          if matches!(item, OwnedDatum::Text(text) if text.as_str() == null_text) {
            *item = OwnedDatum::Null;
          }
        }
      }
      build_array(ctx, SqlType::Text, &item_li)
    }
    FuncId::ArrayToString => {
      let arr = as_array(arg(arg_li, 0, id)?)?;
      let delim = as_text(arg(arg_li, 1, id)?)?;
      let null_text = match arg_li.get(2).copied() {
        None | Some(Datum::Null) => None,
        Some(datum) => Some(as_text(datum)?),
      };
      let mut out = String::new();
      let mut first = true;
      for index in 0..arr.len() {
        let item = arr.get_owned(index).unwrap_or(OwnedDatum::Null);
        if item.is_null() {
          let Some(text) = null_text else {
            continue;
          };
          if !first {
            out.push_str(delim);
          }
          out.push_str(text);
          first = false;
          continue;
        }
        let text = datum_text(item.as_datum())?;
        if !first {
          out.push_str(delim);
        }
        out.push_str(&text);
        first = false;
      }
      Ok(Datum::Text(ctx.alloc_text(&out)))
    }
    FuncId::ArrayPositions => {
      let arr = as_array(arg(arg_li, 0, id)?)?;
      let needle = arg(arg_li, 1, id)?;
      let lbound = i64::from(arr.lbound(0).unwrap_or(1));
      let mut item_li = Vec::new();
      for index in 0..arr.len() {
        let item = arr.get_owned(index).unwrap_or(OwnedDatum::Null);
        if !item.is_null() && value_equal(item.as_datum(), needle, ctx)? {
          let pos = i32::try_from(lbound + i64::try_from(index).unwrap_or(0))
            .map_err(|_| Error::NumericOutOfRange("array position"))?;
          item_li.push(OwnedDatum::Int4(pos));
        }
      }
      build_array(ctx, SqlType::Int4, &item_li)
    }
    FuncId::ArrayRemove => {
      let arr = as_array(arg(arg_li, 0, id)?)?;
      let needle = arg(arg_li, 1, id)?;
      let mut item_li = Vec::new();
      for index in 0..arr.len() {
        let item = arr.get_owned(index).unwrap_or(OwnedDatum::Null);
        if !item.is_null() && value_equal(item.as_datum(), needle, ctx)? {
          continue;
        }
        item_li.push(item);
      }
      build_array(ctx, arr.elem_type(), &item_li)
    }
    _ => Err(Error::InvalidArgument("not an array function")),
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
  let built = PgArray::from_owned_slice(elem_ty, item_li)
    .map_err(|_| Error::InvalidArgument("unsupported array element value"))?;
  let stored = ctx
    .alloc_array(built.as_bytes())
    .ok_or(Error::InvalidArgument("corrupt constructed array"))?;
  Ok(Datum::Array(stored))
}

fn datum_text(datum: Datum<'_>) -> Result<String> {
  let mut out = String::new();
  match datum {
    Datum::Null => return Ok(out),
    Datum::Bool(value) => out.push_str(if value { "t" } else { "f" }),
    Datum::Int1(value) => out.push_str(&value.to_string()),
    Datum::Uint1(value) => out.push_str(&value.to_string()),
    Datum::Int2(value) => out.push_str(&value.to_string()),
    Datum::Uint2(value) => out.push_str(&value.to_string()),
    Datum::Int4(value) => out.push_str(&value.to_string()),
    Datum::Uint4(value) => out.push_str(&value.to_string()),
    Datum::Int8(value) => out.push_str(&value.to_string()),
    Datum::Uint8(value) => out.push_str(&value.to_string()),
    Datum::Int128(value) => out.push_str(&value.to_string()),
    Datum::Uint128(value) => out.push_str(&value.to_string()),
    Datum::Float4(value) => out.push_str(&value.to_string()),
    Datum::Float8(value) => out.push_str(&value.to_string()),
    Datum::Text(value) => out.push_str(value),
    Datum::Bytea(raw) => {
      const HEX: &[u8; 16] = b"0123456789abcdef";
      out.push_str("\\x");
      for byte in raw {
        out.push(char::from(HEX[usize::from(byte >> 4)]));
        out.push(char::from(HEX[usize::from(byte & 0x0f)]));
      }
    }
    Datum::Uuid(value) => out.push_str(&value.to_string()),
    Datum::Timestamp(value) => out.push_str(&value.to_string()),
    Datum::Date(days) => {
      write_date(&mut out, days).map_err(|_| Error::InvalidArgument("date formatting failed"))?;
    }
    Datum::Time(micro) => {
      write_time(&mut out, micro).map_err(|_| Error::InvalidArgument("time formatting failed"))?;
    }
    Datum::TimeTz(micro, offset) => {
      write_time_tz(&mut out, micro, offset)
        .map_err(|_| Error::InvalidArgument("time formatting failed"))?;
    }
    Datum::Interval(value) => out.push_str(&value.to_string()),
    Datum::Vector(value_li) => {
      out.push('[');
      for (index, value) in value_li.iter().enumerate() {
        if index != 0 {
          out.push(',');
        }
        out.push_str(&value.to_string());
      }
      out.push(']');
    }
    Datum::Oid(value) => out.push_str(&value.to_string()),
    Datum::Jsonb(raw) => {
      let mut text = Vec::with_capacity(raw.len());
      if let Some(reader) = JsonbRef::from_bytes(raw) {
        reader.write_json(&mut text);
      } else {
        text.extend_from_slice(raw);
      }
      out.push_str(&String::from_utf8_lossy(&text));
    }
    Datum::Inet(value) => out.push_str(&value.to_string()),
    Datum::Numeric(value) => out.push_str(&value.to_string()),
    Datum::Array(array) => {
      let mut raw = Vec::new();
      array.write_pg_text(&mut raw);
      out.push_str(&String::from_utf8_lossy(&raw));
    }
  }
  Ok(out)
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
