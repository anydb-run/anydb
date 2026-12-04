//! JSONB built-ins with a zero-parse [`JsonbRef`] fast path and `sonic-rs` text fallback.

use core::str::from_utf8;

use anydb_base::{Datum, JsonbDoc, JsonbRef};
use sonic_rs::{JsonContainerTrait, JsonType, JsonValueTrait, Value};

use super::{EvalCtx, ops::as_text};
use crate::{
  error::{Error, Result},
  func::FuncId,
};

/// Dispatches one JSON built-in.
pub(crate) fn call<'a>(
  id: FuncId,
  arg_li: &[Datum<'a>],
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  let lhs = first(arg_li)?;
  if let Datum::Jsonb(raw) = lhs
    && let Some(jb) = JsonbRef::from_bytes(raw)
  {
    return call_binary(id, jb, arg_li, ctx);
  }
  call_text(id, lhs, arg_li, ctx)
}

fn call_binary<'a>(
  id: FuncId,
  jb: JsonbRef<'_>,
  arg_li: &[Datum<'a>],
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  match id {
    FuncId::JsonbGet => {
      let key = as_text(second(arg_li)?)?;
      let Some(val) = jb.navigate(key) else {
        return Ok(Datum::Null);
      };
      let mut out = Vec::new();
      val.write_root_bin(&mut out);
      Ok(Datum::Jsonb(ctx.alloc_bytes(&out)))
    }
    FuncId::JsonbGetText => {
      let key = as_text(second(arg_li)?)?;
      let Some(val) = jb.navigate(key) else {
        return Ok(Datum::Null);
      };
      let mut out = Vec::new();
      if !val.write_text(&mut out) {
        return Ok(Datum::Null);
      }
      let text = from_utf8(&out).map_err(|_| Error::Json("invalid utf-8 in jsonb"))?;
      Ok(Datum::Text(ctx.alloc_text(text)))
    }
    FuncId::JsonbPathGet => {
      let path = as_text(second(arg_li)?)?;
      let seg_li = split_json_path(path);
      let Some(val) = jb.navigate_path(&seg_li) else {
        return Ok(Datum::Null);
      };
      let mut out = Vec::new();
      val.write_root_bin(&mut out);
      Ok(Datum::Jsonb(ctx.alloc_bytes(&out)))
    }
    FuncId::JsonbPathGetText => {
      let path = as_text(second(arg_li)?)?;
      let seg_li = split_json_path(path);
      let Some(val) = jb.navigate_path(&seg_li) else {
        return Ok(Datum::Null);
      };
      let mut out = Vec::new();
      if !val.write_text(&mut out) {
        return Ok(Datum::Null);
      }
      let text = from_utf8(&out).map_err(|_| Error::Json("invalid utf-8 in jsonb"))?;
      Ok(Datum::Text(ctx.alloc_text(text)))
    }
    FuncId::JsonbContains => {
      let rhs = second(arg_li)?;
      match rhs {
        Datum::Jsonb(raw) => {
          if let Some(needle) = JsonbRef::from_bytes(raw) {
            return Ok(Datum::Bool(jb.contains(needle)));
          }
          let doc =
            JsonbDoc::from_json_bytes(raw).map_err(|_| Error::Json("malformed document"))?;
          Ok(Datum::Bool(jb.contains(doc.as_ref())))
        }
        _ => {
          let doc = JsonbDoc::from_json_str(as_text(rhs)?)
            .map_err(|_| Error::Json("malformed document"))?;
          Ok(Datum::Bool(jb.contains(doc.as_ref())))
        }
      }
    }
    FuncId::JsonbExists => {
      let key = as_text(second(arg_li)?)?;
      Ok(Datum::Bool(jb.exists_key(key)))
    }
    FuncId::JsonbTypeof => Ok(Datum::Text(jb.kind().pg_typeof())),
    FuncId::JsonbArrayLength => {
      let len = jb
        .array_len()
        .unwrap_or(0)
        .try_into()
        .map_err(|_| Error::NumericOutOfRange("array length"))?;
      Ok(Datum::Int4(len))
    }
    _ => Err(Error::InvalidArgument("not a json function")),
  }
}

fn split_json_path(path: &str) -> Vec<&str> {
  let trimmed = path.trim().trim_matches(|ch| ch == '{' || ch == '}').trim();
  if trimmed.is_empty() {
    return Vec::new();
  }
  trimmed
    .split(',')
    .map(|part| part.trim().trim_matches('"'))
    .collect()
}

fn call_text<'a>(
  id: FuncId,
  lhs: Datum<'a>,
  arg_li: &[Datum<'a>],
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  match id {
    FuncId::JsonbGet => {
      let value = parse(lhs)?;
      let key = as_text(second(arg_li)?)?;
      match navigate(&value, key) {
        Some(found) => Ok(Datum::Text(ctx.alloc_text(&to_json(found)?))),
        None => Ok(Datum::Null),
      }
    }
    FuncId::JsonbGetText => {
      let value = parse(lhs)?;
      let key = as_text(second(arg_li)?)?;
      match navigate(&value, key).and_then(scalar_text) {
        Some(found) => Ok(Datum::Text(ctx.alloc_text(&found))),
        None => Ok(Datum::Null),
      }
    }
    FuncId::JsonbPathGet => {
      let value = parse(lhs)?;
      match navigate_path(&value, as_text(second(arg_li)?)?) {
        Some(found) => Ok(Datum::Text(ctx.alloc_text(&to_json(found)?))),
        None => Ok(Datum::Null),
      }
    }
    FuncId::JsonbPathGetText => {
      let value = parse(lhs)?;
      match navigate_path(&value, as_text(second(arg_li)?)?).and_then(scalar_text) {
        Some(found) => Ok(Datum::Text(ctx.alloc_text(&found))),
        None => Ok(Datum::Null),
      }
    }
    FuncId::JsonbContains => {
      let left = parse(lhs)?;
      let right = parse(second(arg_li)?)?;
      Ok(Datum::Bool(contains(&left, &right)))
    }
    FuncId::JsonbExists => {
      let value = parse(lhs)?;
      Ok(Datum::Bool(exists(&value, as_text(second(arg_li)?)?)))
    }
    FuncId::JsonbTypeof => {
      let value = parse(lhs)?;
      Ok(Datum::Text(type_name_of(&value)))
    }
    FuncId::JsonbArrayLength => {
      let value = parse(lhs)?;
      let length = value
        .as_array()
        .map_or(0, |array| array.len())
        .try_into()
        .map_err(|_| Error::NumericOutOfRange("array length"))?;
      Ok(Datum::Int4(length))
    }
    _ => Err(Error::InvalidArgument("not a json function")),
  }
}

/// Parses a JSON document.
fn parse(datum: Datum<'_>) -> Result<Value> {
  if let Datum::Jsonb(raw) = datum {
    if let Some(jb) = JsonbRef::from_bytes(raw) {
      let mut buf = Vec::with_capacity(raw.len());
      jb.write_json(&mut buf);
      return sonic_rs::from_slice::<Value>(&buf).map_err(|_| Error::Json("malformed document"));
    }
    return sonic_rs::from_slice::<Value>(raw).map_err(|_| Error::Json("malformed document"));
  }
  let raw = as_text(datum)?;
  sonic_rs::from_str::<Value>(raw).map_err(|_| Error::Json("malformed document"))
}

/// Serialises a JSON fragment.
fn to_json(value: &Value) -> Result<String> {
  sonic_rs::to_string(value).map_err(|_| Error::Json("cannot render document"))
}

/// Renders one JSON value as SQL text; JSON `null` becomes SQL `NULL`.
fn scalar_text(value: &Value) -> Option<String> {
  match value.get_type() {
    JsonType::Null => None,
    JsonType::String => value.as_str().map(str::to_owned),
    _ => sonic_rs::to_string(value).ok(),
  }
}

/// Navigates one object key or array index.
fn navigate<'v>(value: &'v Value, key: &str) -> Option<&'v Value> {
  if value.as_object().is_some() {
    return value.get(key);
  }
  if let Some(array) = value.as_array() {
    let raw: isize = key.trim().parse().ok()?;
    let index = if raw < 0 {
      isize::try_from(array.len()).ok()? + raw
    } else {
      raw
    };
    let index = usize::try_from(index).ok()?;
    return value.get(index);
  }
  None
}

/// Navigates a comma-separated path.
fn navigate_path<'v>(value: &'v Value, path: &str) -> Option<&'v Value> {
  let path = path.trim().trim_matches(|ch| ch == '{' || ch == '}').trim();
  if path.is_empty() {
    return Some(value);
  }
  let mut current = value;
  for segment in path.split(',').map(|part| part.trim().trim_matches('"')) {
    current = navigate(current, segment)?;
  }
  Some(current)
}

/// Whether `outer` contains `inner` (`@>`).
fn contains(outer: &Value, inner: &Value) -> bool {
  if let Some(object) = inner.as_object() {
    let Some(outer_object) = outer.as_object() else {
      return false;
    };
    return object.iter().all(|(key, value)| {
      outer_object
        .get(&key)
        .is_some_and(|candidate| contains(candidate, value))
    });
  }
  if let Some(array) = inner.as_array() {
    let Some(outer_array) = outer.as_array() else {
      return false;
    };
    return array.into_iter().all(|value| {
      outer_array
        .into_iter()
        .any(|candidate| contains(candidate, value))
    });
  }
  outer == inner
}

/// Whether an object key or array string element exists (`?`).
fn exists(value: &Value, key: &str) -> bool {
  if let Some(object) = value.as_object() {
    return object.get(&key).is_some();
  }
  if let Some(array) = value.as_array() {
    return array.into_iter().any(|item| item.as_str() == Some(key));
  }
  false
}

/// PostgreSQL `jsonb_typeof` names.
fn type_name_of(value: &Value) -> &'static str {
  match value.get_type() {
    JsonType::Null => "null",
    JsonType::Boolean => "boolean",
    JsonType::Number => "number",
    JsonType::String => "string",
    JsonType::Object => "object",
    JsonType::Array => "array",
  }
}

/// First argument.
fn first<'a>(arg_li: &[Datum<'a>]) -> Result<Datum<'a>> {
  arg_li
    .first()
    .copied()
    .ok_or(Error::InvalidArgument("missing argument"))
}

/// Second argument.
fn second<'a>(arg_li: &[Datum<'a>]) -> Result<Datum<'a>> {
  arg_li
    .get(1)
    .copied()
    .ok_or(Error::InvalidArgument("missing argument"))
}
