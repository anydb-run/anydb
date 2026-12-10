//! `json_strip_nulls` for the textual `json` type.

use anydb_base::Datum;
use sonic_rs::{JsonType, JsonValueMutTrait, JsonValueTrait, Value};

use super::{
  EvalCtx,
  func_call::arg,
  json::{parse, to_json},
};
use crate::{error::Result, func::FuncId};

/// Removes object members whose value is JSON `null`, recursively.
pub(super) fn call<'a>(arg_li: &[Datum<'a>], ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  let mut value = parse(arg(arg_li, 0, FuncId::JsonStripNulls)?)?;
  strip_nulls(&mut value);
  let text = to_json(&value)?;
  Ok(Datum::Text(ctx.alloc_text_owned(text)))
}

/// Array elements are kept, matching PostgreSQL's rule that only object
/// fields are pruned.
fn strip_nulls(value: &mut Value) {
  if let Some(object) = value.as_object_mut() {
    for (_, child) in object.iter_mut() {
      strip_nulls(child);
    }
    object.retain(|_, child| child.get_type() != JsonType::Null);
    return;
  }
  if let Some(array) = value.as_array_mut() {
    for child in array.iter_mut() {
      strip_nulls(child);
    }
  }
}
