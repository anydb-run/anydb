//! JSON and JSONB set-returning helpers and the literal JSON text parser.

use anydb_base::{Datum, JsonbContainer, JsonbDoc, JsonbValRef, OwnedDatum, json_object_member_li};
use anydb_expr::{EvalCtx, cast_datum_mod};
use anydb_plan::TableFunc;
use anydb_spi_type::SqlType;

use crate::{
  checkpoint::checkpoint_tick,
  error::{Error, Result},
};

/// Bounded tick driver shared by every materialization loop.
struct JsonTick<'a> {
  step: usize,
  tick: &'a mut dyn FnMut(usize) -> Result<()>,
}

impl<'a> JsonTick<'a> {
  fn new(tick: &'a mut impl FnMut(usize) -> Result<()>) -> Self {
    Self { step: 0, tick }
  }

  fn advance(&mut self) -> Result<()> {
    let step = self.step;
    self.step = self.step.wrapping_add(1);
    (self.tick)(step)
  }
}

/// Parses one JSON or JSONB value into a document.
pub fn jsonb_doc(value: Option<OwnedDatum>) -> Result<Option<JsonbDoc>> {
  match value {
    None | Some(OwnedDatum::Null) => Ok(None),
    Some(OwnedDatum::Jsonb(doc)) => Ok(Some(doc)),
    Some(OwnedDatum::Text(text)) => JsonbDoc::from_json_str(text.as_str())
      .map(Some)
      .map_err(|_| Error::Invalid("malformed jsonb text value")),
    Some(_) => Err(Error::Invalid(
      "jsonb set-returning function expects a jsonb argument",
    )),
  }
}

/// Evaluates `jsonb_each[_text]`.
pub fn jsonb_each_col_li(
  func: TableFunc,
  value: Option<OwnedDatum>,
) -> Result<Vec<Vec<OwnedDatum>>> {
  jsonb_each_col_li_tick(func, value, &mut |step| checkpoint_tick(step))
}

/// Evaluates `jsonb_each[_text]` while polling `tick` on bounded steps.
pub fn jsonb_each_col_li_tick(
  func: TableFunc,
  value: Option<OwnedDatum>,
  tick: &mut impl FnMut(usize) -> Result<()>,
) -> Result<Vec<Vec<OwnedDatum>>> {
  let Some(doc) = jsonb_doc(value)? else {
    return Ok(vec![Vec::new(), Vec::new()]);
  };
  let reader = doc.as_ref();
  let count = reader
    .object_len()
    .ok_or(Error::Invalid("jsonb_each expects a jsonb object"))?;
  let mut ticker = JsonTick::new(tick);
  let mut key_li = Vec::with_capacity(count);
  let mut value_li = Vec::with_capacity(count);
  for index in 0..count {
    ticker.advance()?;
    let (key, val) = reader
      .object_pair(index)
      .ok_or(Error::Invalid("corrupt jsonb object"))?;
    key_li.push(OwnedDatum::Text(key.into()));
    value_li.push(if func == TableFunc::JsonbEachText {
      jsonb_val_text(val)
    } else {
      jsonb_val_owned(val)?
    });
  }
  Ok(vec![key_li, value_li])
}

/// Evaluates `jsonb_array_elements[_text]`.
pub fn jsonb_array_element_li(
  func: TableFunc,
  value: Option<OwnedDatum>,
) -> Result<Vec<OwnedDatum>> {
  jsonb_array_element_li_tick(func, value, &mut |step| checkpoint_tick(step))
}

/// Evaluates `jsonb_array_elements[_text]` while polling `tick` on bounded steps.
pub fn jsonb_array_element_li_tick(
  func: TableFunc,
  value: Option<OwnedDatum>,
  tick: &mut impl FnMut(usize) -> Result<()>,
) -> Result<Vec<OwnedDatum>> {
  let Some(doc) = jsonb_doc(value)? else {
    return Ok(Vec::new());
  };
  let reader = doc.as_ref();
  let count = reader
    .array_len()
    .ok_or(Error::Invalid("jsonb_array_elements expects a jsonb array"))?;
  let mut ticker = JsonTick::new(tick);
  let mut out = Vec::with_capacity(count);
  for index in 0..count {
    ticker.advance()?;
    let val = reader
      .get_index_usize(index)
      .ok_or(Error::Invalid("corrupt jsonb array"))?;
    out.push(if func == TableFunc::JsonbArrayElementsText {
      jsonb_val_text(val)
    } else {
      jsonb_val_owned(val)?
    });
  }
  Ok(out)
}

/// Evaluates `jsonb_object_keys`.
pub fn jsonb_object_key_li(value: Option<OwnedDatum>) -> Result<Vec<OwnedDatum>> {
  jsonb_object_key_li_tick(value, &mut |step| checkpoint_tick(step))
}

/// Evaluates `jsonb_object_keys` while polling `tick` on bounded steps.
pub fn jsonb_object_key_li_tick(
  value: Option<OwnedDatum>,
  tick: &mut impl FnMut(usize) -> Result<()>,
) -> Result<Vec<OwnedDatum>> {
  let Some(doc) = jsonb_doc(value)? else {
    return Ok(Vec::new());
  };
  let reader = doc.as_ref();
  let count = reader
    .object_len()
    .ok_or(Error::Invalid("jsonb_object_keys expects a jsonb object"))?;
  let mut ticker = JsonTick::new(tick);
  let mut out = Vec::with_capacity(count);
  for index in 0..count {
    ticker.advance()?;
    let (key, _) = reader
      .object_pair(index)
      .ok_or(Error::Invalid("corrupt jsonb object"))?;
    out.push(OwnedDatum::Text(key.into()));
  }
  Ok(out)
}

/// Converts one JSONB value into its owned document form.
pub fn jsonb_val_owned(value: JsonbValRef<'_>) -> Result<OwnedDatum> {
  Ok(OwnedDatum::Jsonb(value.to_doc()?))
}

/// Converts one JSONB value into its text form.
pub fn jsonb_val_text(value: JsonbValRef<'_>) -> OwnedDatum {
  let mut raw = Vec::new();
  if value.write_text(&mut raw) {
    OwnedDatum::Text(String::from_utf8_lossy(&raw).into_owned().into())
  } else {
    OwnedDatum::Null
  }
}

/// Evaluates `json_each` over the original JSON text.
///
/// Unlike `jsonb_each`, this keeps the object key order and the literal text
/// of every value.
pub fn json_each_col_li(value: Option<OwnedDatum>) -> Result<Vec<Vec<OwnedDatum>>> {
  json_each_col_li_tick(value, &mut |step| checkpoint_tick(step))
}

/// Evaluates `json_each` while polling `tick` on bounded steps.
pub fn json_each_col_li_tick(
  value: Option<OwnedDatum>,
  tick: &mut impl FnMut(usize) -> Result<()>,
) -> Result<Vec<Vec<OwnedDatum>>> {
  let Some(OwnedDatum::Text(text)) = value else {
    return Ok(vec![Vec::new(), Vec::new()]);
  };
  let mut ticker = JsonTick::new(tick);
  let member_li =
    json_object_member_li(text.as_str()).map_err(|_| Error::Invalid("malformed JSON object"))?;
  let mut key_li = Vec::with_capacity(member_li.len());
  let mut value_li = Vec::with_capacity(member_li.len());
  for (key, literal) in member_li {
    ticker.advance()?;
    key_li.push(OwnedDatum::Text(key.into()));
    value_li.push(OwnedDatum::Text(literal.into()));
  }
  Ok(vec![key_li, value_li])
}

/// Evaluates `json[b]_to_record[set]` against a column definition list.
pub fn json_record_col_li(
  func: TableFunc,
  value: Option<OwnedDatum>,
  col_def_li: &[(String, SqlType)],
) -> Result<Vec<Vec<OwnedDatum>>> {
  json_record_col_li_tick(func, value, col_def_li, &mut |step| checkpoint_tick(step))
}

/// Evaluates `json[b]_to_record[set]` while polling `tick` on bounded steps.
pub fn json_record_col_li_tick(
  func: TableFunc,
  value: Option<OwnedDatum>,
  col_def_li: &[(String, SqlType)],
  tick: &mut impl FnMut(usize) -> Result<()>,
) -> Result<Vec<Vec<OwnedDatum>>> {
  let set = matches!(
    func,
    TableFunc::JsonToRecordset | TableFunc::JsonbToRecordset
  );
  let Some(doc) = jsonb_doc(value)? else {
    return if set {
      Ok(vec![Vec::new(); col_def_li.len()])
    } else {
      Ok(vec![vec![OwnedDatum::Null]; col_def_li.len()])
    };
  };
  let mut ticker = JsonTick::new(tick);
  let reader = doc.as_ref();
  if set {
    let count = reader
      .array_len()
      .ok_or(Error::Invalid("json_to_recordset expects a JSON array"))?;
    let mut col_li = vec![Vec::with_capacity(count); col_def_li.len()];
    for index in 0..count {
      ticker.advance()?;
      let element = reader
        .get_index_usize(index)
        .ok_or(Error::Invalid("corrupt JSON array"))?;
      let container = element
        .as_container()
        .ok_or(Error::Invalid("json_to_recordset element is not an object"))?;
      if container.object_len().is_none() {
        return Err(Error::Invalid("json_to_recordset element is not an object"));
      }
      for (slot, (name, sql_type)) in col_def_li.iter().enumerate() {
        ticker.advance()?;
        col_li[slot].push(json_record_field(&container, name, *sql_type)?);
      }
    }
    Ok(col_li)
  } else {
    if reader.object_len().is_none() {
      return Err(Error::Invalid("json_to_record expects a JSON object"));
    }
    let mut col_li = Vec::with_capacity(col_def_li.len());
    for (name, sql_type) in col_def_li {
      ticker.advance()?;
      col_li.push(vec![json_record_field(
        &reader.container(),
        name,
        *sql_type,
      )?]);
    }
    Ok(col_li)
  }
}

/// Extracts one record field and converts it to its declared column type.
fn json_record_field(
  object: &JsonbContainer<'_>,
  name: &str,
  sql_type: SqlType,
) -> Result<OwnedDatum> {
  let Some(value) = object.get_key(name) else {
    return Ok(OwnedDatum::Null);
  };
  match jsonb_val_text(value) {
    OwnedDatum::Null => Ok(OwnedDatum::Null),
    OwnedDatum::Text(text) => {
      let ctx = EvalCtx::new(&[], &[]);
      cast_datum_mod(Datum::Text(text.as_str()), sql_type, -1, &ctx)
        .map(OwnedDatum::from)
        .map_err(|_| Error::Invalid("cannot convert a JSON field to its column type"))
    }
    _ => Ok(OwnedDatum::Null),
  }
}
