//! JSONB built-ins with a zero-parse [`JsonbRef`] fast path and `sonic-rs` text fallback.

use std::{borrow::Cow, str::from_utf8};

use anydb_base::{
  Datum, Error as AnydbBaseError, JsonbDoc, JsonbRef, SqlArrayBuilder, jsonb_build_array,
  jsonb_build_object, jsonb_from_datum, jsonb_insert, jsonb_set, jsonb_strip_nulls,
  write_datum_json,
};
use anydb_spi_type::SqlType;
use smallvec::SmallVec;
use sonic_rs::{JsonContainerTrait, JsonType, JsonValueMutTrait, JsonValueTrait, Value};

use super::{
  EvalCtx,
  func_call::arg,
  op::{as_i64, as_text, type_name},
};
use crate::{
  error::{Error, Result, TypeMismatchData},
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
  if id == FuncId::JsonStripNulls {
    return super::json_strip::call(arg_li, ctx);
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
    return super::json_mutate::call_delete(id, arg_li, ctx);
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
    FuncId::JsonbArrayElements
      | FuncId::JsonbArrayElementsText
      | FuncId::JsonArrayElements
      | FuncId::JsonArrayElementsText
  ) {
    return array_element_li(id, arg(arg_li, 0, id)?, ctx);
  }
  if matches!(id, FuncId::JsonObjectKeys | FuncId::JsonbObjectKeys) {
    return object_key_li(arg(arg_li, 0, id)?, ctx);
  }
  let lhs = arg(arg_li, 0, id)?;
  if let Datum::Jsonb(view) = lhs {
    return call_binary(id, view, arg_li, ctx);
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
    FuncId::JsonbGet | FuncId::JsonbGetText | FuncId::JsonbGetIndex | FuncId::JsonbGetIndexText => {
      let key = arg(arg_li, 1, id)?;
      let found = if matches!(id, FuncId::JsonbGetIndex | FuncId::JsonbGetIndexText) {
        jb.get_index(as_i64(key)?)
      } else {
        jb.get_key(as_text(key)?)
      };
      let Some(val) = found else {
        return Ok(Datum::Null);
      };
      if matches!(id, FuncId::JsonbGet | FuncId::JsonbGetIndex) {
        return Ok(Datum::Jsonb(ctx.alloc_jsonb_owned(val.to_doc()?)?));
      }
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
      Ok(Datum::Jsonb(ctx.alloc_jsonb_owned(val.to_doc()?)?))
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
    FuncId::JsonbGet | FuncId::JsonbGetText | FuncId::JsonbGetIndex | FuncId::JsonbGetIndexText => {
      let value = parse(lhs)?;
      let key = arg(arg_li, 1, id)?;
      let found = if matches!(id, FuncId::JsonbGetIndex | FuncId::JsonbGetIndexText) {
        get_index(&value, as_i64(key)?)
      } else {
        value.get(as_text(key)?)
      };
      let Some(val) = found else {
        return Ok(Datum::Null);
      };
      let text = if matches!(id, FuncId::JsonbGet | FuncId::JsonbGetIndex) {
        to_json(val)?
      } else if let Some(text) = scalar_text(val) {
        text
      } else {
        return Ok(Datum::Null);
      };
      Ok(Datum::Text(ctx.alloc_text_owned(text)))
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
      let parsed;
      let reader = match lhs {
        Datum::Jsonb(reader) => reader,
        Datum::Text(text) => {
          parsed = JsonbDoc::from_json_str(text).map_err(|_| Error::Json("malformed document"))?;
          parsed.as_ref()
        }
        _ => return Ok(Datum::Null),
      };
      Ok(Datum::Bool(
        reader.exists_key(as_text(arg(arg_li, 1, id)?)?),
      ))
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
pub(super) fn parse(datum: Datum<'_>) -> Result<Value> {
  if let Datum::Jsonb(view) = datum {
    let mut text = String::with_capacity(view.as_bytes().len());
    view.try_write_json_string(&mut text)?;
    return sonic_rs::from_str::<Value>(&text).map_err(|_| Error::Json("malformed document"));
  }
  let raw = as_text(datum)?;
  sonic_rs::from_str::<Value>(raw).map_err(|_| Error::Json("malformed document"))
}

/// Expands a `jsonb` array into a SQL array of elements; the projection
/// executor expands the returned array into one row per element.
fn array_element_li<'a>(id: FuncId, value: Datum<'a>, ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  // The `json` variants arrive as their text document; parse them into the
  // shared indexed representation before walking the array.
  let parsed;
  let reader = match value {
    Datum::Jsonb(reader) => reader,
    Datum::Text(text) => {
      parsed = JsonbDoc::from_json_str(text).map_err(|_| Error::Json("malformed document"))?;
      parsed.as_ref()
    }
    _ => return Ok(Datum::Null),
  };
  let count = reader
    .array_len()
    .ok_or(Error::Json("jsonb_array_elements expects a jsonb array"))?;
  let text = matches!(
    id,
    FuncId::JsonbArrayElementsText | FuncId::JsonArrayElementsText
  );
  let json = id == FuncId::JsonArrayElements;
  let elem_ty = if text {
    SqlType::Text
  } else if json {
    SqlType::Json
  } else {
    SqlType::Jsonb
  };
  let mut builder = SqlArrayBuilder::with_capacity(elem_ty, count, true, 0)
    .map_err(|_| Error::InvalidArgument("cannot build jsonb element array"))?;
  let mut buf = Vec::new();
  for index in 0..count {
    let element = reader
      .get_index_usize(index)
      .ok_or(Error::Json("corrupt jsonb array"))?;
    if text {
      buf.clear();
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
    } else if json {
      // `json` keeps JSON `null` as the text `null`, unlike `->>` which maps it
      // to SQL `NULL`.
      buf.clear();
      element.write_json(&mut buf)?;
      let text = from_utf8(&buf).map_err(|_| Error::Json("jsonb text is not utf-8"))?;
      builder
        .push_datum(Datum::Text(text))
        .map_err(|_| Error::InvalidArgument("cannot append jsonb element"))?;
    } else {
      buf.clear();
      let view = element.write_root_bin_ref(&mut buf)?;
      builder
        .push_datum(Datum::Jsonb(view))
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

/// Expands a JSON object's keys into a SQL text array.
fn object_key_li<'a>(value: Datum<'a>, ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  let parsed;
  let reader = match value {
    Datum::Jsonb(reader) => reader,
    Datum::Text(text) => {
      parsed = JsonbDoc::from_json_str(text).map_err(|_| Error::Json("malformed document"))?;
      parsed.as_ref()
    }
    _ => return Ok(Datum::Null),
  };
  let count = reader
    .object_len()
    .ok_or(Error::Json("json_object_keys expects a jsonb object"))?;
  let mut builder = SqlArrayBuilder::with_capacity(SqlType::Text, count, false, 0)
    .map_err(|_| Error::InvalidArgument("cannot build object key array"))?;
  for index in 0..count {
    let (key, _) = reader
      .object_pair(index)
      .ok_or(Error::Json("corrupt jsonb object"))?;
    builder
      .push_datum(Datum::Text(key))
      .map_err(|_| Error::InvalidArgument("cannot append object key"))?;
  }
  let built = builder
    .finish()
    .map_err(|_| Error::InvalidArgument("cannot finish object key array"))?;
  let stored = ctx
    .alloc_array(built.as_bytes())
    .ok_or(Error::InvalidArgument("corrupt object key array"))?;
  Ok(Datum::Array(stored))
}

/// Encodes one textual JSON operand into an owned indexed document.
///
/// Binary payloads are handled by the zero-copy [`JsonbRef`] paths before this
/// fallback, so every operand reaching here is textual SQL text.
fn parse_jsonb_doc(datum: Datum<'_>) -> Result<JsonbDoc> {
  JsonbDoc::from_json_str(as_text(datum)?).map_err(|_| Error::Json("malformed document"))
}

/// Tests `left @> rhs` on the indexed `JsonbRef` containment path.
///
/// A binary right operand is borrowed in place; textual JSON is encoded once
/// and then evaluated by the same key-sorted/indexed routine.
fn eval_contains(left: JsonbRef<'_>, rhs: Datum<'_>) -> Result<Datum<'static>> {
  if let Datum::Jsonb(needle) = rhs {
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
  Ok(Datum::Jsonb(ctx.alloc_jsonb_owned(doc)?))
}

/// Serialises a JSON fragment.
pub(super) fn to_json(value: &Value) -> Result<String> {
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

/// Resolves a signed array index, counting negative offsets from the end.
fn get_index(value: &Value, raw: i64) -> Option<&Value> {
  let array = value.as_array()?;
  let index = if raw < 0 {
    i64::try_from(array.len()).ok()? + raw
  } else {
    raw
  };
  value.get(usize::try_from(index).ok()?)
}

/// Navigates one parsed path.
fn navigate_path<'v>(value: &'v Value, seg_li: &[&str]) -> Option<&'v Value> {
  let mut current = value;
  for segment in seg_li {
    // Only path operators interpret a numeric string according to its container.
    current = if current.is_array() {
      get_index(current, segment.trim().parse().ok()?)?
    } else {
      current.get(*segment)?
    };
  }
  Some(current)
}

/// Tests `?&` (all keys) and `?|` (any key) membership.
fn exists_any_all<'a>(id: FuncId, arg_li: &[Datum<'a>]) -> Result<Datum<'a>> {
  let value = arg(arg_li, 0, id)?;
  let key_arg = arg(arg_li, 1, id)?;
  let Datum::Array(keys) = key_arg else {
    return Err(Error::TypeMismatch(Box::new(TypeMismatchData {
      expected: "text[]",
      actual: type_name(key_arg),
    })));
  };
  // The verified binary view answers every key in `O(log K)` without a text
  // round trip; only a textual `json` argument is parsed once.
  let parsed;
  let reader = match value {
    Datum::Jsonb(reader) => reader,
    Datum::Text(text) => {
      parsed = JsonbDoc::from_json_str(text).map_err(|_| Error::Json("malformed document"))?;
      parsed.as_ref()
    }
    _ => return Ok(Datum::Null),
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
    let hit = reader.exists_key(key);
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
      Ok(Datum::Jsonb(ctx.alloc_jsonb_owned(doc)?))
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
      Ok(Datum::Jsonb(ctx.alloc_jsonb_owned(doc)?))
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
      Ok(Datum::Jsonb(ctx.alloc_jsonb_owned(doc)?))
    }
    FuncId::JsonbStripNulls => {
      let value = arg(arg_li, 0, id)?;
      if value.is_null() {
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
      let raw = jsonb_raw(value)?;
      let doc = jsonb_strip_nulls(raw, strip_in_arrays)
        .map_err(|_| Error::Json("cannot strip jsonb nulls"))?;
      Ok(Datum::Jsonb(ctx.alloc_jsonb_owned(doc)?))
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
          return Err(Error::TypeMismatch(Box::new(TypeMismatchData {
            expected: "bool",
            actual: type_name(other),
          })));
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
      Ok(Datum::Jsonb(ctx.alloc_jsonb_owned(doc)?))
    }
    _ => Err(Error::InvalidArgument("not a jsonb constructor")),
  }
}

fn jsonb_raw<'a>(datum: Datum<'a>) -> Result<JsonbRef<'a>> {
  match datum {
    Datum::Jsonb(view) => Ok(view),
    other => Err(Error::TypeMismatch(Box::new(TypeMismatchData {
      expected: "jsonb",
      actual: type_name(other),
    }))),
  }
}

pub(super) fn path_segment_li<'a>(datum: Datum<'a>) -> Result<SmallVec<[Cow<'a, str>; 8]>> {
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
