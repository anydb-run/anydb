//! Document values delivered to the index and returned by `FT.SEARCH`.

use std::collections::BTreeMap;

/// One typed field value of a document.
#[derive(Debug, Clone, PartialEq)]
pub enum FieldValue {
  /// Raw stored text, also tokenized into the field's `TsVector`.
  Text(Box<str>),
  /// Raw tag list joined by the schema separator.
  Tag(Box<str>),
  /// Finite numeric value validated at index time.
  Number(f64),
  /// Dense vector validated against the schema dimension at index time.
  Vector(Box<[f32]>),
}

impl FieldValue {
  /// Schema type name used in diagnostics.
  #[must_use]
  pub const fn name(&self) -> &'static str {
    match self {
      Self::Text(_) => "TEXT",
      Self::Tag(_) => "TAG",
      Self::Number(_) => "NUMERIC",
      Self::Vector(_) => "VECTOR",
    }
  }

  /// Borrows the value as text.
  #[must_use]
  pub fn as_text(&self) -> Option<&str> {
    match self {
      Self::Text(value) | Self::Tag(value) => Some(value),
      _ => None,
    }
  }

  /// Borrows the value as a finite number.
  #[must_use]
  pub const fn as_number(&self) -> Option<f64> {
    match self {
      Self::Number(value) => Some(*value),
      _ => None,
    }
  }

  /// Borrows the value as a dense vector.
  #[must_use]
  pub fn as_vector(&self) -> Option<&[f32]> {
    match self {
      Self::Vector(value) => Some(value),
      _ => None,
    }
  }
}

/// One document row indexed under a registered index.
#[derive(Debug, Clone, PartialEq)]
pub struct Document {
  /// Stable document number inside the index.
  pub doc_id: u64,
  /// User-facing document key returned by search.
  pub key: Box<str>,
  /// Stored field values; fields absent from the schema stay for `RETURN`.
  pub field_map: BTreeMap<Box<str>, FieldValue>,
}

impl Document {
  /// Starts an empty document.
  #[must_use]
  pub fn new(doc_id: u64, key: &str) -> Self {
    Self {
      doc_id,
      key: Box::from(key),
      field_map: BTreeMap::new(),
    }
  }

  /// Inserts one already typed field value.
  #[must_use]
  pub fn set(mut self, name: &str, value: FieldValue) -> Self {
    self.field_map.insert(Box::from(name), value);
    self
  }

  /// Inserts one text field.
  #[must_use]
  pub fn text(self, name: &str, value: &str) -> Self {
    self.set(name, FieldValue::Text(Box::from(value)))
  }

  /// Inserts one tag list.
  #[must_use]
  pub fn tag(self, name: &str, value: &str) -> Self {
    self.set(name, FieldValue::Tag(Box::from(value)))
  }

  /// Inserts one numeric field.
  #[must_use]
  pub fn number(self, name: &str, value: f64) -> Self {
    self.set(name, FieldValue::Number(value))
  }

  /// Inserts one dense vector.
  #[must_use]
  pub fn vector(self, name: &str, value: Vec<f32>) -> Self {
    self.set(name, FieldValue::Vector(value.into_boxed_slice()))
  }

  /// One stored field.
  #[must_use]
  pub fn get(&self, name: &str) -> Option<&FieldValue> {
    self.field_map.get(name)
  }
}
