//! PostgreSQL `{...}` array literal parser for test fixtures and `hstore`.

use core::str::from_utf8;

use anydb_spi_plugin::PluginResult;
use anydb_spi_type::{OwnedArray, SqlType};

use super::{MAX_ARRAY_DIM, SqlArray, SqlArrayBuilder, is_text_elem};
use crate::{
  datum::plugin_err,
  sqlstate::{
    SQLSTATE_DATATYPE_MISMATCH, SQLSTATE_INVALID_TEXT_REPRESENTATION,
    SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
  },
};

/// Parses PostgreSQL `{...}` array text syntax for `elem_ty`.
pub(super) fn parse_pg_array_text(elem_ty: SqlType, raw: &str) -> PluginResult<OwnedArray> {
  let trimmed = raw.trim();
  if !trimmed.starts_with('{') || !trimmed.ends_with('}') {
    return Err(plugin_err(
      SQLSTATE_INVALID_TEXT_REPRESENTATION,
      "malformed array literal",
    ));
  }
  let mut pos = 0_usize;
  let bytes = trimmed.as_bytes();
  let mut dim_li = Vec::new();
  let mut elem_li: Vec<Option<String>> = Vec::new();
  parse_array_group(bytes, &mut pos, 0, &mut dim_li, &mut elem_li)?;
  if pos != bytes.len() {
    return Err(plugin_err(
      SQLSTATE_INVALID_TEXT_REPRESENTATION,
      "trailing characters after array literal",
    ));
  }
  if elem_li.is_empty() {
    return SqlArray::try_empty(elem_ty);
  }
  let lbound_li = vec![1_i32; dim_li.len()];
  let has_null = elem_li.iter().any(Option::is_none);
  let mut builder = SqlArrayBuilder::with_dim_li(elem_ty, &dim_li, &lbound_li, has_null, 0)?;
  for item in elem_li {
    match item {
      None => builder.push_null()?,
      Some(text) => push_parsed_elem(&mut builder, elem_ty, &text)?,
    }
  }
  builder.finish()
}

fn push_parsed_elem(
  builder: &mut SqlArrayBuilder,
  elem_ty: SqlType,
  text: &str,
) -> PluginResult<()> {
  match elem_ty {
    SqlType::Int4 => {
      let v = text.parse::<i32>().map_err(|_| {
        plugin_err(
          SQLSTATE_INVALID_TEXT_REPRESENTATION,
          format!("invalid int4 array element: {text}"),
        )
      })?;
      builder.push_fixed_bytes(&v.to_le_bytes())
    }
    SqlType::Int8 => {
      let v = text.parse::<i64>().map_err(|_| {
        plugin_err(
          SQLSTATE_INVALID_TEXT_REPRESENTATION,
          format!("invalid int8 array element: {text}"),
        )
      })?;
      builder.push_fixed_bytes(&v.to_le_bytes())
    }
    ty if is_text_elem(ty) => builder.push_varlen_bytes(text.as_bytes()),
    _ => Err(plugin_err(
      SQLSTATE_DATATYPE_MISMATCH,
      format!("unsupported array literal element type {}", elem_ty.name()),
    )),
  }
}

fn parse_array_group(
  bytes: &[u8],
  pos: &mut usize,
  depth: usize,
  dim_li: &mut Vec<i32>,
  out: &mut Vec<Option<String>>,
) -> PluginResult<usize> {
  if depth >= MAX_ARRAY_DIM {
    return Err(plugin_err(
      SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
      format!("number of array dimensions exceeds maximum allowed ({MAX_ARRAY_DIM})"),
    ));
  }
  if bytes.get(*pos) != Some(&b'{') {
    return Err(plugin_err(
      SQLSTATE_INVALID_TEXT_REPRESENTATION,
      "expected '{' in array literal",
    ));
  }
  *pos += 1;
  while *pos < bytes.len() && bytes[*pos].is_ascii_whitespace() {
    *pos += 1;
  }
  if bytes.get(*pos) == Some(&b'}') {
    *pos += 1;
    return Ok(0);
  }
  let mut count = 0_usize;
  let mut saw_subarray = false;
  let mut saw_scalar = false;
  loop {
    while *pos < bytes.len() && bytes[*pos].is_ascii_whitespace() {
      *pos += 1;
    }
    if bytes.get(*pos) == Some(&b'{') {
      if saw_scalar {
        return Err(plugin_err(
          SQLSTATE_INVALID_TEXT_REPRESENTATION,
          "malformed array literal: mixed array and scalar elements",
        ));
      }
      saw_subarray = true;
      if dim_li.len() <= depth {
        dim_li.push(0);
      }
      let _ = parse_array_group(bytes, pos, depth + 1, dim_li, out)?;
      count += 1;
    } else {
      if saw_subarray {
        return Err(plugin_err(
          SQLSTATE_INVALID_TEXT_REPRESENTATION,
          "malformed array literal: mixed array and scalar elements",
        ));
      }
      saw_scalar = true;
      let val = parse_array_scalar(bytes, pos)?;
      out.push(val);
      count += 1;
    }
    while *pos < bytes.len() && bytes[*pos].is_ascii_whitespace() {
      *pos += 1;
    }
    match bytes.get(*pos) {
      Some(b',') => *pos += 1,
      Some(b'}') => {
        *pos += 1;
        break;
      }
      _ => {
        return Err(plugin_err(
          SQLSTATE_INVALID_TEXT_REPRESENTATION,
          "malformed array literal delimiter",
        ));
      }
    }
  }
  if dim_li.len() <= depth {
    dim_li.resize(depth + 1, 0);
  }
  let dim_val = i32::try_from(count).map_err(|_| {
    plugin_err(
      SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
      "array dimension exceeds i32::MAX",
    )
  })?;
  if dim_li[depth] == 0 {
    dim_li[depth] = dim_val;
  } else if dim_li[depth] != dim_val {
    return Err(plugin_err(
      SQLSTATE_INVALID_TEXT_REPRESENTATION,
      "multidimensional arrays must have matching sub-array dimensions",
    ));
  }
  Ok(count)
}

fn parse_array_scalar(bytes: &[u8], pos: &mut usize) -> PluginResult<Option<String>> {
  if bytes.get(*pos) == Some(&b'"') {
    *pos += 1;
    let mut raw_buf = Vec::new();
    while *pos < bytes.len() {
      let byte = bytes[*pos];
      *pos += 1;
      if byte == b'"' {
        let text = String::from_utf8(raw_buf)
          .map_err(|_| plugin_err(SQLSTATE_INVALID_TEXT_REPRESENTATION, "invalid UTF-8"))?;
        return Ok(Some(text));
      }
      if byte == b'\\' {
        if *pos >= bytes.len() {
          return Err(plugin_err(
            SQLSTATE_INVALID_TEXT_REPRESENTATION,
            "unterminated escape in quoted array element",
          ));
        }
        raw_buf.push(bytes[*pos]);
        *pos += 1;
      } else {
        raw_buf.push(byte);
      }
    }
    return Err(plugin_err(
      SQLSTATE_INVALID_TEXT_REPRESENTATION,
      "unterminated quoted array element",
    ));
  }
  let start = *pos;
  while *pos < bytes.len() && bytes[*pos] != b',' && bytes[*pos] != b'}' {
    if bytes[*pos] == b'"' {
      return Err(plugin_err(
        SQLSTATE_INVALID_TEXT_REPRESENTATION,
        "unexpected quote in unquoted array element",
      ));
    }
    *pos += 1;
  }
  let raw = from_utf8(&bytes[start..*pos])
    .map_err(|_| plugin_err(SQLSTATE_INVALID_TEXT_REPRESENTATION, "invalid UTF-8"))?
    .trim();
  if raw.is_empty() {
    return Err(plugin_err(
      SQLSTATE_INVALID_TEXT_REPRESENTATION,
      "empty unquoted array element",
    ));
  }
  if raw.eq_ignore_ascii_case("NULL") {
    Ok(None)
  } else {
    Ok(Some(raw.to_owned()))
  }
}
