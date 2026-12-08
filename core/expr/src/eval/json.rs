//! JSONB built-ins with a zero-parse [`JsonbRef`] fast path and `sonic-rs` text fallback.

use std::{borrow::Cow, str::from_utf8};

use anydb_base::{
  Datum, Error as AnydbBaseError, JsonbDoc, JsonbRef, SqlArrayBuilder, SqlType, jsonb_build_array,
  jsonb_build_object, jsonb_from_datum, jsonb_insert, jsonb_set, jsonb_strip_nulls,
  write_datum_json,
};
use smallvec::SmallVec;
use sonic_rs::{JsonContainerTrait, JsonType, JsonValueMutTrait, JsonValueTrait, Value};

use super::{
  EvalCtx,
  func_call::arg,
  op::{as_i64, as_text, type_name},
};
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
  if id == FuncId::JsonbConcat {
    let left = parse(arg(arg_li, 0, id)?)?;
    let right = parse(arg(arg_li, 1, id)?)?;
    return concat_doc(left, right, ctx);
  }
  if matches!(
    id,
    FuncId::JsonbBuildObject
      | FuncId::JsonBuildObject
      | FuncId::JsonbBuildArray
      | FuncId::JsonBuildArray
      | FuncId::JsonbSet
      | FuncId::JsonbInsert
      | FuncId::JsonbStripNulls
      | FuncId::ToJsonb
      | FuncId::ToJson
  ) {
    return call_construct(id, arg_li, ctx);
  }
  if matches!(
    id,
    FuncId::JsonbDelete
      | FuncId::JsonbDeleteKeys
      | FuncId::JsonbDeleteIndex
      | FuncId::JsonbDeletePath
  ) {
    return call_delete(id, arg_li, ctx);
  }
  if matches!(id, FuncId::JsonbExistsAny | FuncId::JsonbExistsAll) {
    return exists_any_all(id, arg_li);
  }
  if id == FuncId::ArrayToJson {
    let mut out = String::new();
    write_datum_json(arg(arg_li, 0, id)?, &mut out)
      .map_err(|_| Error::Json("array_to_json could not render the array"))?;
    return Ok(Datum::Text(ctx.alloc_text_owned(out)));
  }
  if matches!(
    id,
    FuncId::JsonbArrayElements | FuncId::JsonbArrayElementsText
  ) {
    return array_element_li(id, arg(arg_li, 0, id)?, ctx);
  }
  let lhs = arg(arg_li, 0, id)?;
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
      let key = as_text(arg(arg_li, 1, id)?)?;
      let Some(val) = jb.navigate(key) else {
        return Ok(Datum::Null);
      };
      let mut out = Vec::new();
      val.write_root_bin(&mut out);
      Ok(Datum::Jsonb(ctx.alloc_raw_owned(out)))
    }
    FuncId::JsonbGetText => {
      let key = as_text(arg(arg_li, 1, id)?)?;
      let Some(val) = jb.navigate(key) else {
        return Ok(Datum::Null);
      };
      let mut out = Vec::new();
      if !val.write_text(&mut out) {
        return Ok(Datum::Null);
      }
      let text = String::from_utf8(out).map_err(|_| Error::Json("invalid utf-8 in jsonb"))?;
      Ok(Datum::Text(ctx.alloc_text_owned(text)))
    }
    FuncId::JsonbPathGet => {
      let seg_li = path_segment_li(arg(arg_li, 1, id)?)?;
      let ref_li: SmallVec<[&str; 8]> = seg_li.iter().map(Cow::as_ref).collect();
      let Some(val) = jb.navigate_path(&ref_li) else {
        return Ok(Datum::Null);
      };
      let mut out = Vec::new();
      val.write_root_bin(&mut out);
      Ok(Datum::Jsonb(ctx.alloc_raw_owned(out)))
    }
    FuncId::JsonbPathGetText => {
      let seg_li = path_segment_li(arg(arg_li, 1, id)?)?;
      let ref_li: SmallVec<[&str; 8]> = seg_li.iter().map(Cow::as_ref).collect();
      let Some(val) = jb.navigate_path(&ref_li) else {
        return Ok(Datum::Null);
      };
      let mut out = Vec::new();
      if !val.write_text(&mut out) {
        return Ok(Datum::Null);
      }
      let text = String::from_utf8(out).map_err(|_| Error::Json("invalid utf-8 in jsonb"))?;
      Ok(Datum::Text(ctx.alloc_text_owned(text)))
    }
    FuncId::JsonbContains => eval_contains(jb, arg(arg_li, 1, id)?),
    FuncId::JsonbExists => {
      let key = as_text(arg(arg_li, 1, id)?)?;
      Ok(Datum::Bool(jb.exists_key(key)))
    }
    FuncId::JsonbTypeof => Ok(Datum::Text(jb.kind().type_name())),
    FuncId::JsonbArrayLength => {
      let Some(len) = jb.array_len() else {
        return Err(Error::InvalidArgument(
          "cannot get array length of a non-array",
        ));
      };
      let len = len
        .try_into()
        .map_err(|_| Error::NumericOutOfRange("array length"))?;
      Ok(Datum::Int4(len))
    }
    _ => Err(Error::InvalidArgument("not a json function")),
  }
}

/// Splits a textual JSON path such as `{a,"b,c"}` into navigation segments.
///
/// Commas and braces inside a double-quoted key never terminate a segment,
/// and a quoted key is unescaped (`\"`, `\\`) before navigation.
fn split_json_path(path: &str) -> SmallVec<[Cow<'_, str>; 8]> {
  let trimmed = path.trim();
  let body = trimmed
    .strip_prefix('{')
    .and_then(|rest| rest.strip_suffix('}'))
    .unwrap_or(trimmed);
  let body = body.trim();
  if body.is_empty() {
    return SmallVec::new();
  }
  let mut out = SmallVec::new();
  let mut start = 0_usize;
  let mut quoted = false;
  let mut escaped = false;
  for (index, byte) in body.bytes().enumerate() {
    if escaped {
      escaped = false;
      continue;
    }
    match byte {
      b'\\' if quoted => escaped = true,
      b'"' => quoted = !quoted,
      b',' if !quoted => {
        push_path_segment(body, start, index, &mut out);
        start = index + 1;
      }
      _ => {}
    }
  }
  push_path_segment(body, start, body.len(), &mut out);
  out
}

/// Trims and unquotes one path segment.
fn push_path_segment<'a>(
  body: &'a str,
  start: usize,
  end: usize,
  out: &mut SmallVec<[Cow<'a, str>; 8]>,
) {
  let segment = body[start..end].trim();
  let (segment, quoted) = segment
    .strip_prefix('"')
    .and_then(|rest| rest.strip_suffix('"'))
    .map_or((segment, false), |inner| (inner, true));
  if !quoted && segment.is_empty() {
    return;
  }
  if quoted && segment.contains('\\') {
    let mut unescaped = String::with_capacity(segment.len());
    let mut escaped = false;
    for ch in segment.chars() {
      if escaped {
        unescaped.push(ch);
        escaped = false;
      } else if ch == '\\' {
        escaped = true;
      } else {
        unescaped.push(ch);
      }
    }
    if escaped {
      unescaped.push('\\');
    }
    out.push(Cow::Owned(unescaped));
  } else {
    out.push(Cow::Borrowed(segment));
  }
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
      let key = as_text(arg(arg_li, 1, id)?)?;
      match navigate(&value, key) {
        Some(found) => Ok(Datum::Text(ctx.alloc_text_owned(to_json(found)?))),
        None => Ok(Datum::Null),
      }
    }
    FuncId::JsonbGetText => {
      let value = parse(lhs)?;
      let key = as_text(arg(arg_li, 1, id)?)?;
      match navigate(&value, key).and_then(scalar_text) {
        Some(found) => Ok(Datum::Text(ctx.alloc_text_owned(found))),
        None => Ok(Datum::Null),
      }
    }
    FuncId::JsonbPathGet => {
      let value = parse(lhs)?;
      let seg_li = path_segment_li(arg(arg_li, 1, id)?)?;
      let ref_li: SmallVec<[&str; 8]> = seg_li.iter().map(Cow::as_ref).collect();
      match navigate_path(&value, &ref_li) {
        Some(found) => Ok(Datum::Text(ctx.alloc_text_owned(to_json(found)?))),
        None => Ok(Datum::Null),
      }
    }
    FuncId::JsonbPathGetText => {
      let value = parse(lhs)?;
      let seg_li = path_segment_li(arg(arg_li, 1, id)?)?;
      let ref_li: SmallVec<[&str; 8]> = seg_li.iter().map(Cow::as_ref).collect();
      match navigate_path(&value, &ref_li).and_then(scalar_text) {
        Some(found) => Ok(Datum::Text(ctx.alloc_text_owned(found))),
        None => Ok(Datum::Null),
      }
    }
    FuncId::JsonbContains => {
      let left = parse_jsonb_doc(lhs)?;
      eval_contains(left.as_ref(), arg(arg_li, 1, id)?)
    }
    FuncId::JsonbExists => {
      let value = parse(lhs)?;
      Ok(Datum::Bool(exists(&value, as_text(arg(arg_li, 1, id)?)?)))
    }
    FuncId::JsonbTypeof => {
      let value = parse(lhs)?;
      Ok(Datum::Text(type_name_of(&value)))
    }
    FuncId::JsonbArrayLength => {
      let value = parse(lhs)?;
      let Some(array) = value.as_array() else {
        return Err(Error::InvalidArgument(
          "cannot get array length of a non-array",
        ));
      };
      let length = array
        .len()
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

/// Expands a `jsonb` array into a SQL array of elements; the projection
/// executor expands the returned array into one row per element.
fn array_element_li<'a>(id: FuncId, value: Datum<'a>, ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  let Datum::Jsonb(raw) = value else {
    return Ok(Datum::Null);
  };
  let reader = JsonbRef::from_bytes(raw).ok_or(Error::Json("malformed jsonb document"))?;
  let count = reader
    .array_len()
    .ok_or(Error::Json("jsonb_array_elements expects a jsonb array"))?;
  let text = id == FuncId::JsonbArrayElementsText;
  let elem_ty = if text { SqlType::Text } else { SqlType::Jsonb };
  let mut builder = SqlArrayBuilder::with_capacity(elem_ty, count, true, 0)
    .map_err(|_| Error::InvalidArgument("cannot build jsonb element array"))?;
  let mut buf = Vec::new(); // `push_datum` copies, so reuse one buffer per element.
  for index in 0..count {
    let element = reader
      .get_index_usize(index)
      .ok_or(Error::Json("corrupt jsonb array"))?;
    buf.clear();
    if text {
      if !element.write_text(&mut buf) {
        builder
          .push_null()
          .map_err(|_| Error::InvalidArgument("cannot append jsonb element"))?;
        continue;
      }
      let text = from_utf8(&buf).map_err(|_| Error::Json("jsonb text is not utf-8"))?;
      builder
        .push_datum(Datum::Text(text))
        .map_err(|_| Error::InvalidArgument("cannot append jsonb element"))?;
    } else {
      element.write_root_bin(&mut buf);
      builder
        .push_datum(Datum::Jsonb(&buf))
        .map_err(|_| Error::InvalidArgument("cannot append jsonb element"))?;
    }
  }
  let built = builder
    .finish()
    .map_err(|_| Error::InvalidArgument("cannot finish jsonb element array"))?;
  let stored = ctx
    .alloc_array(built.as_bytes())
    .ok_or(Error::InvalidArgument("corrupt jsonb element array"))?;
  Ok(Datum::Array(stored))
}

/// Encodes one JSON operand into an owned indexed document.
///
/// Binary payloads are borrowed by [`eval_contains`] before this fallback, so
/// this only receives textual JSON, including a `Jsonb` datum that carries raw
/// text instead of the binary container.
fn parse_jsonb_doc(datum: Datum<'_>) -> Result<JsonbDoc> {
  match datum {
    Datum::Jsonb(raw) => {
      JsonbDoc::from_json_bytes(raw).map_err(|_| Error::Json("malformed document"))
    }
    other => {
      JsonbDoc::from_json_str(as_text(other)?).map_err(|_| Error::Json("malformed document"))
    }
  }
}

/// Tests `left @> rhs` on the indexed `JsonbRef` containment path.
///
/// A binary right operand is borrowed in place; textual JSON is encoded once
/// and then evaluated by the same key-sorted/indexed routine.
fn eval_contains(left: JsonbRef<'_>, rhs: Datum<'_>) -> Result<Datum<'static>> {
  if let Datum::Jsonb(raw) = rhs
    && let Some(needle) = JsonbRef::from_bytes(raw)
  {
    return Ok(Datum::Bool(left.contains(needle)));
  }
  let doc = parse_jsonb_doc(rhs)?;
  Ok(Datum::Bool(left.contains(doc.as_ref())))
}

/// Implements PostgreSQL's `jsonb || jsonb` operator.
///
/// Objects merge right-to-left, arrays concatenate, and a non-array operand is
/// treated as a single-element array whose position follows the array side.
fn concat_doc<'a>(mut left: Value, mut right: Value, ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  let merged = match (left.get_type(), right.get_type()) {
    (JsonType::Object, JsonType::Object) => {
      let Some(target) = left.as_object_mut() else {
        return Err(Error::Json("malformed document"));
      };
      let Some(source) = right.as_object() else {
        return Err(Error::Json("malformed document"));
      };
      for (key, value) in source.iter() {
        target.insert(key, value.clone());
      }
      left
    }
    (JsonType::Array, JsonType::Array) => {
      let Some(target) = left.as_array_mut() else {
        return Err(Error::Json("malformed document"));
      };
      let Some(source) = right.as_array() else {
        return Err(Error::Json("malformed document"));
      };
      target.extend(source.iter());
      left
    }
    (JsonType::Array, _) => {
      let Some(target) = left.as_array_mut() else {
        return Err(Error::Json("malformed document"));
      };
      target.push(right);
      left
    }
    (_, JsonType::Array) => {
      let Some(target) = right.as_array_mut() else {
        return Err(Error::Json("malformed document"));
      };
      target.insert(0, left);
      right
    }
    _ => {
      let mut text = String::from("[");
      text.push_str(&to_json(&left)?);
      text.push(',');
      text.push_str(&to_json(&right)?);
      text.push(']');
      sonic_rs::from_str(&text).map_err(|_| Error::Json("malformed document"))?
    }
  };
  let doc =
    JsonbDoc::from_value(&merged).map_err(|_| Error::Json("cannot encode jsonb document"))?;
  Ok(Datum::Jsonb(ctx.alloc_raw_owned(doc.into_bytes().into())))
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

/// Navigates one parsed path.
fn navigate_path<'v>(value: &'v Value, seg_li: &[&str]) -> Option<&'v Value> {
  let mut current = value;
  for segment in seg_li {
    current = navigate(current, segment)?;
  }
  Some(current)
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

/// Tests `?&` (all keys) and `?|` (any key) membership.
fn exists_any_all<'a>(id: FuncId, arg_li: &[Datum<'a>]) -> Result<Datum<'a>> {
  let value = parse(arg(arg_li, 0, id)?)?;
  let key_arg = arg(arg_li, 1, id)?;
  let Datum::Array(keys) = key_arg else {
    return Err(Error::TypeMismatch {
      expected: "text[]",
      actual: type_name(key_arg),
    });
  };
  let all = id == FuncId::JsonbExistsAll;
  let mut result = all;
  for index in 0..keys.len() {
    let Some(key) = keys.get_str(index) else {
      // A NULL key can never be present; `?&` is an all-of test, so it fails
      // immediately, while `?|` keeps looking at the remaining keys.
      if all {
        return Ok(Datum::Bool(false));
      }
      continue;
    };
    let hit = exists(&value, key);
    if all {
      result &= hit;
      if !result {
        break;
      }
    } else {
      result |= hit;
      if result {
        break;
      }
    }
  }
  Ok(Datum::Bool(result))
}

/// Implements the `jsonb - key`, `jsonb - text[]`, `jsonb - int` and
/// `jsonb #- path` deletion operators.
fn call_delete<'a>(id: FuncId, arg_li: &[Datum<'a>], ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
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
        return Err(Error::TypeMismatch {
          expected: "text[]",
          actual: type_name(key),
        });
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
      let ref_li: SmallVec<[&str; 8]> = seg_li.iter().map(Cow::as_ref).collect();
      delete_path(&mut value, &ref_li);
    }
    _ => {}
  }
  let doc =
    JsonbDoc::from_value(&value).map_err(|_| Error::Json("cannot encode jsonb document"))?;
  Ok(Datum::Jsonb(ctx.alloc_raw_owned(doc.into_bytes().into())))
}

/// Removes the value addressed by one navigation path.
fn delete_path(value: &mut Value, seg_li: &[&str]) -> bool {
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

fn call_construct<'a>(id: FuncId, arg_li: &[Datum<'a>], ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  match id {
    FuncId::JsonbBuildArray => {
      let doc = jsonb_build_array(arg_li).map_err(|_| Error::Json("cannot build jsonb array"))?;
      Ok(Datum::Jsonb(ctx.alloc_raw_owned(doc.into_bytes().into())))
    }
    FuncId::JsonBuildArray => {
      // `json` keeps every element verbatim and renders SQL `NULL` as `null`.
      let mut out = String::from("[");
      for (index, value) in arg_li.iter().enumerate() {
        if index != 0 {
          out.push(',');
        }
        write_datum_json(*value, &mut out)
          .map_err(|_| Error::Json("cannot render json array element"))?;
      }
      out.push(']');
      Ok(Datum::Text(ctx.alloc_text_owned(out)))
    }
    FuncId::JsonbBuildObject => {
      if arg_li.len() % 2 != 0 {
        return Err(Error::InvalidArgument(
          "jsonb_build_object requires key/value pairs",
        ));
      }
      let pair_li = arg_li
        .as_chunks::<2>()
        .0
        .iter()
        .map(|pair| {
          if pair[0].is_null() {
            return Err(Error::InvalidArgument("jsonb build key must not be null"));
          }
          Ok((as_text(pair[0])?, pair[1]))
        })
        .collect::<Result<SmallVec<[(&str, Datum<'a>); 8]>>>()?;
      let doc =
        jsonb_build_object(&pair_li).map_err(|_| Error::Json("cannot build jsonb object"))?;
      Ok(Datum::Jsonb(ctx.alloc_raw_owned(doc.into_bytes().into())))
    }
    FuncId::JsonBuildObject => {
      if arg_li.len() % 2 != 0 {
        return Err(Error::InvalidArgument(
          "json_build_object requires key/value pairs",
        ));
      }
      // `json` keeps insertion order and duplicate keys, so the text form is
      // rendered directly instead of going through the sorted jsonb document.
      let mut out = String::from("{");
      for (index, pair) in arg_li.as_chunks::<2>().0.iter().enumerate() {
        if pair[0].is_null() {
          return Err(Error::InvalidArgument("json build key must not be null"));
        }
        if index != 0 {
          out.push(',');
        }
        let key = as_text(pair[0])?;
        write_datum_json(Datum::Text(key), &mut out)
          .map_err(|_| Error::Json("cannot render json key"))?;
        out.push(':');
        write_datum_json(pair[1], &mut out).map_err(|_| Error::Json("cannot render json value"))?;
      }
      out.push('}');
      Ok(Datum::Text(ctx.alloc_text_owned(out)))
    }
    FuncId::ToJson => {
      let value = arg(arg_li, 0, id)?;
      let mut out = String::new();
      write_datum_json(value, &mut out).map_err(|_| Error::Json("cannot render json"))?;
      Ok(Datum::Text(ctx.alloc_text_owned(out)))
    }
    FuncId::ToJsonb => {
      let value = arg(arg_li, 0, id)?;
      let doc = jsonb_from_datum(value).map_err(|_| Error::Json("cannot convert to jsonb"))?;
      Ok(Datum::Jsonb(ctx.alloc_raw_owned(doc.into_bytes().into())))
    }
    FuncId::JsonbStripNulls => {
      let raw = jsonb_raw(arg(arg_li, 0, id)?)?;
      let doc = jsonb_strip_nulls(raw).map_err(|_| Error::Json("cannot strip jsonb nulls"))?;
      Ok(Datum::Jsonb(ctx.alloc_raw_owned(doc.into_bytes().into())))
    }
    FuncId::JsonbSet | FuncId::JsonbInsert => {
      let target = arg(arg_li, 0, id)?;
      let path = arg(arg_li, 1, id)?;
      let value = arg_li
        .get(2)
        .copied()
        .ok_or(Error::InvalidArgument("missing jsonb payload"))?;
      if target.is_null() || path.is_null() || value.is_null() {
        return Ok(Datum::Null);
      }
      let raw = jsonb_raw(target)?;
      let patch = jsonb_raw(value)?;
      let path_li = path_segment_li(path)?;
      let ref_li: SmallVec<[&str; 8]> = path_li.iter().map(Cow::as_ref).collect();
      let flag = match arg_li.get(3).copied() {
        None => id == FuncId::JsonbSet,
        Some(Datum::Null) => return Ok(Datum::Null),
        Some(Datum::Bool(flag)) => flag,
        Some(other) => {
          return Err(Error::TypeMismatch {
            expected: "bool",
            actual: type_name(other),
          });
        }
      };
      let doc = if id == FuncId::JsonbSet {
        jsonb_set(raw, &ref_li, patch, flag)
      } else {
        jsonb_insert(raw, &ref_li, patch, flag)
      }
      .map_err(|err| match err {
        AnydbBaseError::KeyRange(msg)
        | AnydbBaseError::Scope(msg)
        | AnydbBaseError::InvalidParameter(msg) => Error::InvalidArgument(msg),
        _ => Error::Json("cannot mutate jsonb document"),
      })?;
      Ok(Datum::Jsonb(ctx.alloc_raw_owned(doc.into_bytes().into())))
    }
    _ => Err(Error::InvalidArgument("not a jsonb constructor")),
  }
}

fn jsonb_raw<'a>(datum: Datum<'a>) -> Result<&'a [u8]> {
  match datum {
    Datum::Jsonb(raw) => Ok(raw),
    other => Err(Error::TypeMismatch {
      expected: "jsonb",
      actual: type_name(other),
    }),
  }
}

fn path_segment_li<'a>(datum: Datum<'a>) -> Result<SmallVec<[Cow<'a, str>; 8]>> {
  if let Datum::Array(array) = datum {
    let mut out = SmallVec::with_capacity(array.len());
    for index in 0..array.len() {
      if array.is_null(index) {
        return Err(Error::InvalidArgument(
          "jsonb path element must not be null",
        ));
      }
      let text = array
        .get_str(index)
        .ok_or(Error::InvalidArgument("jsonb path element must be text"))?;
      out.push(Cow::Borrowed(text));
    }
    return Ok(out);
  }
  Ok(split_json_path(as_text(datum)?))
}
