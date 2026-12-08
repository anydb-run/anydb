//! Zero-copy JSON field extraction for `ON JSON` indexes.
//!
//! Client text and already encoded binary JSONB are both accepted. The reader
//! never copies the document buffer: every selected value stays a
//! `JsonbValRef` borrowed from the validated container.

use core::str;

use anydb_base::{JsonbDoc, JsonbRef, JsonbValRef};
use ihash::hash64;

use crate::{
  document::{Document, FieldValue},
  error::{Error, Result},
  index::SearchIndex,
  schema::{FieldKind, FieldSource, JsonStep},
};

/// Parses one JSON payload in either text or binary JSONB form.
pub(crate) fn json_doc_from_bytes(raw: &[u8]) -> Result<JsonbDoc> {
  if raw.first() == Some(&1) {
    JsonbDoc::from_vec(raw.to_vec()).ok_or_else(|| Error::InvalidParam(Box::from("jsonb")))
  } else {
    JsonbDoc::from_json_bytes(raw).map_err(|_| Error::InvalidParam(Box::from("json text")))
  }
}

/// Projects one JSON document onto the declared schema.
pub(crate) fn json_document(
  index: &SearchIndex,
  key: &[u8],
  doc: JsonbRef<'_>,
) -> Result<Document> {
  let mut document = Document::new_bytes(hash64(key), key.to_vec());
  for spec in &index.schema().field_li {
    let value = match &spec.source {
      FieldSource::Whole => doc.get_key(&spec.name),
      FieldSource::Json(step_li) => navigate(doc.as_value(), step_li),
    };
    if let Some(value) = value
      && let Some(field_value) = json_field_value(value, &spec.kind)
    {
      document.field_map.insert(spec.name.clone(), field_value);
    }
  }
  Ok(document)
}

fn navigate<'a>(mut value: JsonbValRef<'a>, step_li: &[JsonStep]) -> Option<JsonbValRef<'a>> {
  for step in step_li {
    let container = value.as_container()?;
    value = match step {
      JsonStep::Key(key) => container.get_key(key)?,
      JsonStep::Index(index) => container.get_index_usize(*index)?,
    };
  }
  Some(value)
}

fn json_field_value(value: JsonbValRef<'_>, kind: &FieldKind) -> Option<FieldValue> {
  match kind {
    FieldKind::Text { .. } => json_text(value).map(FieldValue::Text),
    FieldKind::Tag { separator, .. } => {
      if let Some(container) = value.as_container()
        && let Some(cnt) = container.array_len()
      {
        let mut tag_li = Vec::with_capacity(cnt);
        for index in 0..cnt {
          if let Some(item) = container.get_index_usize(index)
            && let Some(text) = json_text(item)
          {
            tag_li.push(text);
          }
        }
        return Some(FieldValue::Tag(Box::from(tag_li.join(separator))));
      }
      json_text(value).map(FieldValue::Tag)
    }
    FieldKind::Numeric => json_number(value).map(FieldValue::Number),
    FieldKind::Vector { dim, .. } => json_vector(value, *dim).map(FieldValue::Vector),
  }
}

fn json_text(value: JsonbValRef<'_>) -> Option<Box<str>> {
  if let Some(text) = value.as_str() {
    return Some(Box::from(text));
  }
  let mut out = Vec::new();
  if value.write_text(&mut out) {
    str::from_utf8(&out).ok().map(Box::from)
  } else {
    None
  }
}

fn json_number(value: JsonbValRef<'_>) -> Option<f64> {
  if let Some(value) = value.as_i64() {
    return Some(value as f64);
  }
  let mut out = Vec::new();
  value.write_text(&mut out);
  str::from_utf8(&out).ok()?.parse::<f64>().ok()
}

fn json_vector(value: JsonbValRef<'_>, dim: usize) -> Option<Box<[f32]>> {
  let container = value.as_container()?;
  let cnt = container.array_len()?;
  if cnt != dim {
    return None;
  }
  let mut out = Vec::with_capacity(dim);
  for index in 0..cnt {
    out.push(container.get_index_usize(index).and_then(json_number)? as f32);
  }
  Some(out.into_boxed_slice())
}
