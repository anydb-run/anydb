//! MariaDB JSON scalar helpers.
//!
//! These cover the validation and inspection functions that do not need a path
//! expression: `JSON_VALID`, `JSON_TYPE` and `JSON_UNQUOTE`.

use anydb_base::Datum;
use sonic_rs::{JsonType, JsonValueTrait, Value, from_str as parse_json, to_string as render_json};

use crate::{
  error::{ArgLenData, Error, Result, TypeMismatchData},
  eval::EvalCtx,
  func::FuncId,
};

/// Whether `raw` is a well-formed JSON document.
pub fn is_valid(raw: &str) -> bool {
  parse_json::<Value>(raw).is_ok()
}

/// MariaDB `JSON_TYPE` name of a JSON document.
pub fn type_name(raw: &str) -> Result<&'static str> {
  let value = parse_json::<Value>(raw).map_err(|_| Error::Json("malformed document"))?;
  Ok(match value.get_type() {
    JsonType::Null => "NULL",
    JsonType::Boolean => "BOOLEAN",
    JsonType::Number => {
      if value.is_i64() || value.is_u64() {
        "INTEGER"
      } else {
        "DOUBLE"
      }
    }
    JsonType::String => "STRING",
    JsonType::Object => "OBJECT",
    JsonType::Array => "ARRAY",
  })
}

/// `JSON_UNQUOTE` result for a JSON document text.
///
/// A JSON string is returned without its quotes and escapes; any other document
/// is returned in its canonical JSON text form.
pub fn unquote(raw: &str) -> Result<String> {
  let value = parse_json::<Value>(raw).map_err(|_| Error::Json("malformed document"))?;
  if let Some(text) = value.as_str() {
    return Ok(String::from(text));
  }
  render_json(&value).map_err(|_| Error::Json("cannot render document"))
}

/// Dispatches one MariaDB JSON helper.
pub(crate) fn call<'a>(
  id: FuncId,
  arg_li: &[Datum<'a>],
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  let raw = match arg_li.first().copied() {
    Some(Datum::Text(raw)) => raw,
    Some(other) => {
      return Err(Error::TypeMismatch(Box::new(TypeMismatchData {
        expected: "text",
        actual: other.sql_type().map_or("null", |kind| kind.name()),
      })));
    }
    None => {
      return Err(Error::ArgLen(Box::new(ArgLenData {
        name: id.sql_name(),
        expected: 1,
        actual: 0,
      })));
    }
  };
  match id {
    FuncId::JsonValid => Ok(Datum::Bool(is_valid(raw))),
    FuncId::JsonType => Ok(Datum::Text(
      ctx.alloc_text_owned(String::from(type_name(raw)?)),
    )),
    FuncId::JsonUnquote => Ok(Datum::Text(ctx.alloc_text_owned(unquote(raw)?))),
    _ => Err(Error::InvalidArgument("not a JSON helper")),
  }
}
