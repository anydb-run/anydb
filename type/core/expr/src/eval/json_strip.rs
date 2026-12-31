//! `json_strip_nulls` for the textual `json` type.

use anydb_base::Datum;
use sonic_rs::{JsonType, JsonValueMutTrait, JsonValueTrait, Value};

use super::{
  EvalCtx,
  func_call::arg,
  json::{parse, to_json},
  op::type_name,
};
use crate::{
  error::{Error, Result, TypeMismatchData},
  func::FuncId,
};

/// Maximum JSON nesting accepted while stripping nulls.
const MAX_DEPTH: usize = 64;

/// Removes object members whose value is JSON `null`, recursively.
///
/// PostgreSQL 18 adds an optional `strip_in_arrays` flag that also removes
/// `null` array elements.
pub(super) fn call<'a>(arg_li: &[Datum<'a>], ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  let source = arg(arg_li, 0, FuncId::JsonStripNulls)?;
  if source.is_null() {
    return Ok(Datum::Null);
  }
  let strip_in_arrays = match arg_li.get(1).copied() {
    None => false,
    Some(Datum::Null) => return Ok(Datum::Null),
    Some(Datum::Bool(flag)) => flag,
    Some(other) => {
      return Err(Error::TypeMismatch(Box::new(TypeMismatchData {
        expected: "bool",
        actual: type_name(other),
      })));
    }
  };
  let mut value = parse(source)?;
  strip_nulls(&mut value, strip_in_arrays, 0)?;
  let text = to_json(&value)?;
  Ok(Datum::Text(ctx.alloc_text_owned(text)))
}

/// Array elements are kept unless `strip_in_arrays` is set; by default only
/// object fields are pruned.
fn strip_nulls(value: &mut Value, strip_in_arrays: bool, depth: usize) -> Result<()> {
  if depth > MAX_DEPTH {
    return Err(Error::Json("json nesting is too deep"));
  }
  if let Some(object) = value.as_object_mut() {
    for (_, child) in object.iter_mut() {
      strip_nulls(child, strip_in_arrays, depth + 1)?;
    }
    object.retain(|_, child| child.get_type() != JsonType::Null);
    return Ok(());
  }
  if let Some(array) = value.as_array_mut() {
    for child in array.iter_mut() {
      strip_nulls(child, strip_in_arrays, depth + 1)?;
    }
    if strip_in_arrays {
      array.retain(|child| child.get_type() != JsonType::Null);
    }
  }
  Ok(())
}
