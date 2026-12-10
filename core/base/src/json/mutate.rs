//! JSONB document mutation and null stripping.

use sonic_rs::{JsonType, JsonValueMutTrait, JsonValueTrait, Value};

use super::{JsonbDoc, JsonbRef, validate::MAX_JSON_DEPTH};
use crate::error::Error;

/// Removes object members whose value is JSON `null`, recursively.
///
/// When `strip_in_arrays` is set, `null` array elements are removed as well.
pub fn jsonb_strip_nulls(value: JsonbRef<'_>, strip_in_arrays: bool) -> Result<JsonbDoc, Error> {
  let mut parsed = to_value(value)?;
  strip_object_null(&mut parsed, 0, strip_in_arrays)?;
  JsonbDoc::from_value(&parsed)
}

/// Replaces the value addressed by `path_li`, optionally creating missing final keys/elements.
pub fn jsonb_set(
  target: JsonbRef<'_>,
  path_li: &[&str],
  value: JsonbRef<'_>,
  create_missing: bool,
) -> Result<JsonbDoc, Error> {
  let mut root = to_value(target)?;
  let patch = to_value(value)?;
  let Some((last, prefix)) = path_li.split_last() else {
    return JsonbDoc::from_value(&root);
  };
  if let Some(container) = navigate_mut(&mut root, prefix) {
    set_member(container, last, patch, create_missing);
  }
  JsonbDoc::from_value(&root)
}

/// Inserts `value` at `path_li` before or after an array element, or as a new object key.
pub fn jsonb_insert(
  target: JsonbRef<'_>,
  path_li: &[&str],
  value: JsonbRef<'_>,
  insert_after: bool,
) -> Result<JsonbDoc, Error> {
  let mut root = to_value(target)?;
  let patch = to_value(value)?;
  let Some((last, prefix)) = path_li.split_last() else {
    return JsonbDoc::from_value(&root);
  };
  if let Some(container) = navigate_mut(&mut root, prefix) {
    insert_member(container, last, patch, insert_after)?;
  }
  JsonbDoc::from_value(&root)
}

/// Parses one validated binary document into a mutable JSON value.
fn to_value(view: JsonbRef<'_>) -> Result<Value, Error> {
  let mut text = String::with_capacity(view.as_bytes().len());
  view.write_json_string(&mut text);
  sonic_rs::from_str(&text).map_err(|_| Error::InvalidText("invalid jsonb document"))
}

fn strip_object_null(value: &mut Value, depth: usize, strip_in_arrays: bool) -> Result<(), Error> {
  if depth > MAX_JSON_DEPTH {
    return Err(Error::LimitExceeded("jsonb nesting exceeds 64 levels"));
  }
  if value.get_type() == JsonType::Object {
    let Some(object) = value.as_object_mut() else {
      return Ok(());
    };
    let key_li: Vec<String> = object
      .iter()
      .filter(|(_, item)| item.get_type() == JsonType::Null)
      .map(|(key, _)| key.to_owned())
      .collect();
    for key in key_li {
      object.remove(&key);
    }
    for (_, item) in object.iter_mut() {
      strip_object_null(item, depth + 1, strip_in_arrays)?;
    }
  } else if value.get_type() == JsonType::Array {
    let Some(array) = value.as_array_mut() else {
      return Ok(());
    };
    for item in array.iter_mut() {
      strip_object_null(item, depth + 1, strip_in_arrays)?;
    }
    if strip_in_arrays {
      array.retain(|item| item.get_type() != JsonType::Null);
    }
  }
  Ok(())
}

fn navigate_mut<'a>(current: &'a mut Value, path_li: &[&str]) -> Option<&'a mut Value> {
  let mut cursor = current;
  for &segment in path_li {
    if cursor.get_type() == JsonType::Object {
      cursor = cursor.as_object_mut()?.get_mut(&segment)?;
    } else if cursor.get_type() == JsonType::Array {
      let array = cursor.as_array_mut()?;
      let index = resolve_index(segment, array.len())?;
      cursor = array.get_mut(index)?;
    } else {
      return None;
    }
  }
  Some(cursor)
}

fn set_member(current: &mut Value, segment: &str, value: Value, create_missing: bool) {
  if current.get_type() == JsonType::Object {
    let Some(object) = current.as_object_mut() else {
      return;
    };
    if object.contains_key(&segment) || create_missing {
      object.insert(segment, value);
    }
    return;
  }
  if current.get_type() == JsonType::Array {
    let Some(array) = current.as_array_mut() else {
      return;
    };
    let Ok(raw) = segment.parse::<isize>() else {
      return;
    };
    let len = array.len();
    if raw < 0 {
      let abs = raw.unsigned_abs();
      if abs > len {
        if create_missing {
          array.insert(0, value);
        }
        return;
      }
      if let Some(slot) = array.get_mut(len - abs) {
        *slot = value;
      }
    } else {
      let idx = raw as usize;
      if idx >= len {
        if create_missing {
          array.insert(len, value);
        }
        return;
      }
      if let Some(slot) = array.get_mut(idx) {
        *slot = value;
      }
    }
  }
}

fn insert_member(
  current: &mut Value,
  segment: &str,
  value: Value,
  insert_after: bool,
) -> Result<(), Error> {
  if current.get_type() == JsonType::Object {
    let Some(object) = current.as_object_mut() else {
      return Ok(());
    };
    if object.contains_key(&segment) {
      return Err(Error::InvalidParameter("cannot replace existing key"));
    }
    object.insert(segment, value);
    return Ok(());
  }
  if current.get_type() == JsonType::Array {
    let Some(array) = current.as_array_mut() else {
      return Ok(());
    };
    let Ok(raw) = segment.parse::<isize>() else {
      return Ok(());
    };
    let len = array.len();
    let at = if raw < 0 {
      let abs = raw.unsigned_abs();
      if abs > len {
        0
      } else {
        let pos = len - abs;
        if insert_after { pos + 1 } else { pos }
      }
    } else {
      let pos = raw as usize;
      if pos >= len {
        len
      } else if insert_after {
        pos + 1
      } else {
        pos
      }
    };
    array.insert(at, value);
  }
  Ok(())
}

fn resolve_index(segment: &str, len: usize) -> Option<usize> {
  let raw = segment.parse::<isize>().ok()?;
  let resolved = if raw < 0 {
    isize::try_from(len).ok()?.checked_add(raw)?
  } else {
    raw
  };
  usize::try_from(resolved).ok().filter(|index| *index < len)
}
