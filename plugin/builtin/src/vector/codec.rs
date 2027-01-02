//! Text codec and argument helpers shared by the vector functions.
//!
//! The parser mirrors pgvector's `vector_in` single-pass byte scanner: ASCII
//! whitespace may surround every token, an empty element or a missing number is
//! invalid syntax, an element overflow is `22003` carrying the token text, and
//! only whitespace may follow the closing bracket.

use anydb_plugin_core::{
  SQLSTATE_DATA_EXCEPTION, SQLSTATE_FEATURE_NOT_SUPPORTED, SQLSTATE_INVALID_TEXT_REPRESENTATION,
  SQLSTATE_NUMERIC_OUT_OF_RANGE, SQLSTATE_PROGRAM_LIMIT_EXCEEDED, VECTOR_MAX_DIM, args, plugin_err,
  text, type_err,
};
use anydb_spi_plugin::{PluginErr, PluginResult};
use anydb_spi_type::{Datum, OwnedDatum};
use anydb_tuple::{Error, VectorFloat32Ref};

/// Minimum accepted element count; pgvector rejects empty vectors.
const MIN_DIM: usize = 1;
/// Maximum accepted element count, matching pgvector's `vector` limit.
pub(super) const MAX_DIM: usize = VECTOR_MAX_DIM;

fn invalid_text(raw: &str) -> PluginErr {
  plugin_err(
    SQLSTATE_INVALID_TEXT_REPRESENTATION,
    format!("invalid input syntax for type vector: \"{raw}\""),
  )
}

pub(super) fn min_dim_err() -> PluginErr {
  plugin_err(
    SQLSTATE_DATA_EXCEPTION,
    "vector must have at least 1 dimension",
  )
}

pub(super) fn max_dim_err() -> PluginErr {
  plugin_err(
    SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
    format!("vector cannot have more than {MAX_DIM} dimensions"),
  )
}

pub(super) fn float_overflow() -> PluginErr {
  plugin_err(
    SQLSTATE_NUMERIC_OUT_OF_RANGE,
    "value out of range: overflow",
  )
}

pub(super) fn float_underflow() -> PluginErr {
  plugin_err(
    SQLSTATE_NUMERIC_OUT_OF_RANGE,
    "value out of range: underflow",
  )
}

/// Maps kernel failures onto pgvector diagnostics.
pub(super) fn tuple_err(error: Error) -> PluginErr {
  let sqlstate = match error {
    Error::VectorDimMismatch { left, right } => {
      return plugin_err(
        SQLSTATE_DATA_EXCEPTION,
        format!("different vector dimensions {left} and {right}"),
      );
    }
    Error::LittleEndianOnly => SQLSTATE_FEATURE_NOT_SUPPORTED,
    _ => SQLSTATE_DATA_EXCEPTION,
  };
  plugin_err(sqlstate, error.to_string())
}

/// Validates the pgvector dimension bounds in O(1).
fn check_dim(value: &[f32]) -> PluginResult<()> {
  if value.len() < MIN_DIM {
    Err(min_dim_err())
  } else if value.len() > MAX_DIM {
    Err(max_dim_err())
  } else {
    Ok(())
  }
}

/// Borrows a `vector` argument and enforces the dimension bounds.
pub(super) fn bounded_vec<'a>(datum: &Datum<'a>) -> PluginResult<&'a [f32]> {
  let Datum::Vector(value) = datum else {
    return Err(type_err("vector", datum));
  };
  check_dim(value)?;
  Ok(*value)
}

/// Enforces pgvector's `CheckDims` before a kernel runs.
pub(super) fn check_same_dim(left: &[f32], right: &[f32]) -> PluginResult<()> {
  if left.len() == right.len() {
    Ok(())
  } else {
    Err(plugin_err(
      SQLSTATE_DATA_EXCEPTION,
      format!(
        "different vector dimensions {} and {}",
        left.len(),
        right.len()
      ),
    ))
  }
}

pub(super) fn to_kernel(value: &[f32]) -> PluginResult<VectorFloat32Ref<'_>> {
  VectorFloat32Ref::from_f32(value).map_err(tuple_err)
}

/// ASCII whitespace only, matching pgvector's single-byte `isspace`.
const fn is_vec_space(byte: u8) -> bool {
  matches!(byte, b' ' | b'\t' | b'\n' | b'\r' | 0x0B | 0x0C)
}

/// Skips ASCII whitespace and returns the new position.
fn skip_space(bytes: &[u8], mut pos: usize) -> usize {
  while bytes.get(pos).is_some_and(|&byte| is_vec_space(byte)) {
    pos += 1;
  }
  pos
}

/// Counts consecutive ASCII digits from `pos`.
fn digit_cnt(bytes: &[u8], pos: usize) -> usize {
  let mut end = pos;
  while bytes.get(end).is_some_and(u8::is_ascii_digit) {
    end += 1;
  }
  end - pos
}

/// Scans the longest float token starting at `pos`, mirroring `strtof` for the
/// decimal, `inf`/`infinity` and `nan` spellings that Rust's parser accepts.
///
/// Returns the exclusive end offset of the token, or `None` when no token
/// starts at `pos`.
fn scan_float(bytes: &[u8], pos: usize) -> Option<usize> {
  let mut end = pos + usize::from(matches!(bytes.get(pos), Some(b'+' | b'-')));
  for (word, word_len) in [("infinity", 8), ("inf", 3), ("nan", 3)] {
    if bytes
      .get(end..end + word_len)
      .is_some_and(|rest| rest.eq_ignore_ascii_case(word.as_bytes()))
    {
      return Some(end + word_len);
    }
  }
  let int_cnt = digit_cnt(bytes, end);
  let mut has_digit = int_cnt > 0;
  end += int_cnt;
  if bytes.get(end) == Some(&b'.') {
    let frac_cnt = digit_cnt(bytes, end + 1);
    if !has_digit && frac_cnt == 0 {
      return None;
    }
    has_digit = true;
    end += 1 + frac_cnt;
  }
  if !has_digit {
    return None;
  }
  if matches!(bytes.get(end), Some(b'e' | b'E')) {
    let mut exp = end + 1;
    exp += usize::from(matches!(bytes.get(exp), Some(b'+' | b'-')));
    let exp_cnt = digit_cnt(bytes, exp);
    if exp_cnt > 0 {
      end = exp + exp_cnt;
    }
  }
  Some(end)
}

/// Rejects `NaN` and infinity like pgvector's `CheckElement` plus the float4in
/// range check: an overflowed token reports the token text under `22003`,
/// while a literal `inf` spelling reports the infinite-value error.
fn check_element(token: &str, value: f32) -> PluginResult<()> {
  if value.is_nan() {
    return Err(plugin_err(
      SQLSTATE_DATA_EXCEPTION,
      "NaN not allowed in vector",
    ));
  }
  if !value.is_infinite() {
    return Ok(());
  }
  let body = token.strip_prefix(['+', '-']).unwrap_or(token);
  if body.starts_with(['i', 'I']) {
    return Err(plugin_err(
      SQLSTATE_DATA_EXCEPTION,
      "infinite value not allowed in vector",
    ));
  }
  Err(plugin_err(
    SQLSTATE_NUMERIC_OUT_OF_RANGE,
    format!("\"{token}\" is out of range for type vector"),
  ))
}

/// Parses pgvector's `vector_in` text form: `[1.0, 2.5, -3]`.
///
/// Negative zero (`-0.0`) is normalized to `0.0` so text output, equality, and
/// hashing match `pgext` and `db/pg/proto`.
fn parse_vec_text(raw: &str) -> PluginResult<Vec<f32>> {
  let bytes = raw.as_bytes();
  let mut pos = skip_space(bytes, 0);
  if bytes.get(pos) != Some(&b'[') {
    return Err(invalid_text(raw));
  }
  pos = skip_space(bytes, pos + 1);
  if bytes.get(pos) == Some(&b']') {
    return Err(min_dim_err());
  }
  let mut value_li = Vec::new();
  loop {
    if value_li.len() >= MAX_DIM {
      return Err(max_dim_err());
    }
    pos = skip_space(bytes, pos);
    let Some(end) = scan_float(bytes, pos) else {
      return Err(invalid_text(raw));
    };
    let Some(token) = raw.get(pos..end) else {
      return Err(invalid_text(raw));
    };
    // The scanned token grammar is a subset of `f32::from_str`, so only an
    // overflow infinity can leak out of the parse as an error.
    let Ok(value) = token.parse::<f32>() else {
      return Err(invalid_text(raw));
    };
    check_element(token, value)?;
    value_li.push(if value == 0.0 { 0.0 } else { value });
    pos = skip_space(bytes, end);
    match bytes.get(pos) {
      Some(b',') => pos += 1,
      Some(b']') => {
        pos += 1;
        break;
      }
      _ => return Err(invalid_text(raw)),
    }
  }
  if skip_space(bytes, pos) != bytes.len() {
    return Err(invalid_text(raw));
  }
  Ok(value_li)
}

/// `vector_in`: parses `[1.0, 2.5, -3]` into a stored vector.
pub(super) fn fn_vector_in(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let [value] = args::<1>(arg_li)?;
  Ok(OwnedDatum::Vector(parse_vec_text(text(value)?)?.into()))
}

/// `vector_out`: renders a stored vector as `[1,2.5,-3]`.
pub(super) fn fn_vector_out(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let [value] = args::<1>(arg_li)?;
  let value = bounded_vec(value)?;
  let mut out = String::with_capacity(value.len().saturating_mul(4).saturating_add(2));
  out.push('[');
  for (index, &element) in value.iter().enumerate() {
    if index != 0 {
      out.push(',');
    }
    out.push_str(&element.to_string());
  }
  out.push(']');
  Ok(OwnedDatum::Text(out.into()))
}
