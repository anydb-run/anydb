//! `jsonb` deletion operators.

use std::borrow::Cow;

use anydb_base::{Datum, JsonbDoc};
use smallvec::SmallVec;
use sonic_rs::JsonValueMutTrait;

use super::{
  EvalCtx,
  func_call::arg,
  json::{parse, path_segment_li},
  op::{as_i64, as_text, type_name},
};
use crate::{
  error::{Error, Result, TypeMismatchData},
  func::FuncId,
};

/// Maximum navigation depth accepted by one deletion path.
const MAX_PATH_DEPTH: usize = 64;

/// Implements the `jsonb - key`, `jsonb - text[]`, `jsonb - int` and
/// `jsonb #- path` deletion operators.
pub(super) fn call_delete<'a>(
  id: FuncId,
  arg_li: &[Datum<'a>],
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  let target = arg(arg_li, 0, id)?;
  let key = arg(arg_li, 1, id)?;
  if target.is_null() || key.is_null() {
    return Ok(Datum::Null);
  }
  let mut value = parse(target)?;
  match id {
    FuncId::JsonbDelete => {
      let key = as_text(key)?;
      if let Some(object) = value.as_object_mut() {
        object.remove(&key);
      }
    }
    FuncId::JsonbDeleteKeys => {
      let Datum::Array(key_li) = key else {
        return Err(Error::TypeMismatch(Box::new(TypeMismatchData {
          expected: "text[]",
          actual: type_name(key),
        })));
      };
      if let Some(object) = value.as_object_mut() {
        for index in 0..key_li.len() {
          if let Some(key) = key_li.get_str(index) {
            object.remove(&key);
          }
        }
      }
    }
    FuncId::JsonbDeleteIndex => {
      let index = as_i64(key)?;
      if let Some(array) = value.as_array_mut() {
        let len = array.len() as i64;
        let index = if index < 0 { len + index } else { index };
        if let Ok(index) = usize::try_from(index)
          && index < array.len()
        {
          array.remove(index);
        }
      }
    }
    FuncId::JsonbDeletePath => {
      let seg_li = path_segment_li(key)?;
      if seg_li.len() > MAX_PATH_DEPTH {
        return Err(Error::InvalidArgument("jsonb path is too deep"));
      }
      let ref_li: SmallVec<[&str; 8]> = seg_li.iter().map(Cow::as_ref).collect();
      delete_path(&mut value, &ref_li);
    }
    _ => {}
  }
  let doc =
    JsonbDoc::from_value(&value).map_err(|_| Error::Json("cannot encode jsonb document"))?;
  Ok(Datum::Jsonb(ctx.alloc_jsonb_owned(doc)?))
}

/// Removes the value addressed by one navigation path.
fn delete_path(value: &mut sonic_rs::Value, seg_li: &[&str]) -> bool {
  let Some((head, tail)) = seg_li.split_first() else {
    return false;
  };
  if tail.is_empty() {
    if let Some(object) = value.as_object_mut() {
      return object.remove(head).is_some();
    }
    if let Some(array) = value.as_array_mut() {
      let Ok(index) = head.parse::<isize>() else {
        return false;
      };
      let index = if index < 0 {
        array.len() as isize + index
      } else {
        index
      };
      if let Ok(index) = usize::try_from(index)
        && index < array.len()
      {
        array.remove(index);
        return true;
      }
    }
    return false;
  }
  if let Some(object) = value.as_object_mut() {
    return object
      .get_mut(head)
      .is_some_and(|child| delete_path(child, tail));
  }
  let Some(array) = value.as_array_mut() else {
    return false;
  };
  let Ok(index) = head.parse::<isize>() else {
    return false;
  };
  let index = if index < 0 {
    array.len() as isize + index
  } else {
    index
  };
  usize::try_from(index)
    .ok()
    .and_then(|index| array.get_mut(index))
    .is_some_and(|child| delete_path(child, tail))
}
