//! Mutable document editing replayed from evaluated locations.
//!
//! Read paths stay on the zero-copy JSONB view; a write converts the current
//! document once, replays the concrete locations selected by the JSONPath
//! engine and re-encodes the result. This keeps one path grammar while avoiding
//! a second, mutable evaluator.

use anydb_base::{JsonbDoc, JsonbRef, JsonbValRef};
use sonic_rs::{JsonContainerTrait, JsonType, JsonValueMutTrait, JsonValueTrait, Object, Value};

use crate::{
  error::{Error, Result},
  eval::LocSeg,
};

/// Parses JSON text into a mutable document value.
pub(crate) fn parse_text(raw: &[u8]) -> Result<Value> {
  sonic_rs::from_slice(raw).map_err(|err| Error::Text(err.to_string()))
}

/// Converts a stored document into a mutable value.
pub(crate) fn doc_value(doc: &JsonbDoc) -> Result<Value> {
  parse_text(doc.to_json_string().as_bytes())
}

/// Encodes a mutable value back into the stored binary form.
pub(crate) fn value_doc(value: &Value) -> Result<JsonbDoc> {
  Ok(JsonbDoc::from_value(value)?)
}

/// Navigates to one location, returning its mutable slot.
pub(crate) fn loc_value_mut<'a>(root: &'a mut Value, loc: &[LocSeg]) -> Option<&'a mut Value> {
  let mut cur = root;
  for seg in loc {
    cur = match seg {
      LocSeg::Key(key) => cur.as_object_mut()?.get_mut(key)?,
      LocSeg::Index(index) => cur.as_array_mut()?.get_mut(*index)?,
    };
  }
  Some(cur)
}

/// Replaces the value at one location; an empty location replaces the root.
pub(crate) fn set_loc(root: &mut Value, loc: &[LocSeg], value: Value) -> bool {
  if loc.is_empty() {
    *root = value;
    return true;
  }
  match loc_value_mut(root, loc) {
    Some(slot) => {
      *slot = value;
      true
    }
    None => false,
  }
}

/// Inserts one object member at a parent location.
pub(crate) fn insert_member(root: &mut Value, parent: &[LocSeg], key: &str, value: Value) -> bool {
  let Some(slot) = loc_value_mut(root, parent) else {
    return false;
  };
  let Some(object) = slot.as_object_mut() else {
    return false;
  };
  object.insert(key, value);
  true
}

/// Deletes the value at one non-root location.
pub(crate) fn delete_loc(root: &mut Value, loc: &[LocSeg]) -> bool {
  let Some((last, parent_loc)) = loc.split_last() else {
    return false;
  };
  let Some(parent) = loc_value_mut(root, parent_loc) else {
    return false;
  };
  match last {
    LocSeg::Key(key) => parent
      .as_object_mut()
      .is_some_and(|obj| obj.remove(key).is_some()),
    LocSeg::Index(index) => {
      let Some(array) = parent.as_array_mut() else {
        return false;
      };
      if *index >= array.len() {
        return false;
      }
      array.remove(*index);
      true
    }
  }
}

/// Applies an RFC 7396 merge patch.
pub(crate) fn merge_patch(target: &mut Value, patch: &Value) {
  if patch.get_type() != JsonType::Object {
    *target = patch.clone();
    return;
  }
  if target.get_type() != JsonType::Object {
    *target = Value::from(Object::new());
  }
  let Some(patch_obj) = patch.as_object() else {
    return;
  };
  let pair_li: Vec<(String, Value)> = patch_obj
    .iter()
    .map(|(key, value)| (key.to_owned(), value.clone()))
    .collect();
  let Some(target_obj) = target.as_object_mut() else {
    return;
  };
  for (key, value) in pair_li {
    if value.get_type() == JsonType::Null {
      target_obj.remove(&key);
    } else if let Some(slot) = target_obj.get_mut(&key) {
      merge_patch(slot, &value);
    } else {
      target_obj.insert(&key, value);
    }
  }
}

/// Clears one value, returning whether it changed.
pub(crate) fn clear_value(value: &mut Value) -> bool {
  match value.get_type() {
    JsonType::Object => {
      if value.as_object().is_some_and(|obj| obj.is_empty()) {
        return false;
      }
      *value = Value::from(Object::new());
      true
    }
    JsonType::Array => {
      if value.as_array().is_some_and(|array| array.is_empty()) {
        return false;
      }
      *value = Value::new_array();
      true
    }
    JsonType::Number => {
      if value.as_f64() == Some(0.0) {
        return false;
      }
      *value = Value::from(0_i64);
      true
    }
    JsonType::String => {
      if value.as_str() == Some("") {
        return false;
      }
      *value = Value::from("");
      true
    }
    _ => false,
  }
}

/// Structural equality of two borrowed JSON values.
pub(crate) fn value_eq(left: JsonbValRef<'_>, right: JsonbValRef<'_>) -> bool {
  let mut left_bin = Vec::new();
  let mut right_bin = Vec::new();
  left.write_root_bin(&mut left_bin);
  right.write_root_bin(&mut right_bin);
  match (
    JsonbRef::from_bytes(&left_bin),
    JsonbRef::from_bytes(&right_bin),
  ) {
    (Some(left), Some(right)) => left == right,
    _ => false,
  }
}
