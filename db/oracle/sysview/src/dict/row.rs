//! Allocation-light dictionary row values.

use std::{borrow::Cow, collections::BTreeMap};

/// One cell of a synthesized Oracle dictionary row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DictValue<'a> {
  /// SQL `NULL`.
  Null,
  /// Character data, borrowed from the catalog snapshot when possible.
  Text(Cow<'a, str>),
  /// Exact numeric data.
  Int(i64),
}

impl<'a> DictValue<'a> {
  /// Borrowed text value.
  #[inline]
  #[must_use]
  pub fn text(value: &'a str) -> Self {
    Self::Text(Cow::Borrowed(value))
  }

  /// Owned text value.
  #[inline]
  #[must_use]
  pub fn owned(value: String) -> Self {
    Self::Text(Cow::Owned(value))
  }

  /// Text payload when the cell holds character data.
  #[inline]
  #[must_use]
  pub fn as_text(&self) -> Option<&str> {
    match self {
      Self::Text(value) => Some(value),
      Self::Null | Self::Int(_) => None,
    }
  }

  /// Numeric payload when the cell holds an exact number.
  #[inline]
  #[must_use]
  pub fn as_int(&self) -> Option<i64> {
    match self {
      Self::Int(value) => Some(*value),
      Self::Null | Self::Text(_) => None,
    }
  }

  /// Whether this cell is SQL `NULL`.
  #[inline]
  #[must_use]
  pub fn is_null(&self) -> bool {
    matches!(self, Self::Null)
  }
}

/// One synthesized dictionary row keyed by its uppercase column name.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DictRow<'a> {
  col: BTreeMap<&'static str, DictValue<'a>>,
}

impl<'a> DictRow<'a> {
  /// Creates an empty row.
  #[inline]
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  /// Writes a borrowed text cell, replacing any previous value.
  #[inline]
  #[must_use]
  pub fn text(mut self, name: &'static str, value: &'a str) -> Self {
    self.col.insert(name, DictValue::text(value));
    self
  }

  /// Writes an owned text cell, replacing any previous value.
  #[inline]
  #[must_use]
  pub fn owned(mut self, name: &'static str, value: String) -> Self {
    self.col.insert(name, DictValue::owned(value));
    self
  }

  /// Writes a borrowed text cell or `NULL`.
  #[inline]
  #[must_use]
  pub fn text_opt(mut self, name: &'static str, value: Option<&'a str>) -> Self {
    let cell = value.map_or(DictValue::Null, DictValue::text);
    self.col.insert(name, cell);
    self
  }

  /// Writes an exact numeric cell, replacing any previous value.
  #[inline]
  #[must_use]
  pub fn int(mut self, name: &'static str, value: i64) -> Self {
    self.col.insert(name, DictValue::Int(value));
    self
  }

  /// Writes an exact numeric cell or `NULL`.
  #[inline]
  #[must_use]
  pub fn int_opt(mut self, name: &'static str, value: Option<i64>) -> Self {
    let cell = value.map_or(DictValue::Null, DictValue::Int);
    self.col.insert(name, cell);
    self
  }

  /// Writes `NULL` for one column.
  #[inline]
  #[must_use]
  pub fn null(mut self, name: &'static str) -> Self {
    self.col.insert(name, DictValue::Null);
    self
  }

  /// Pre-fills every column of a relation with `NULL`.
  ///
  /// Later writes override the placeholder, so every synthesized row carries
  /// the complete Oracle column set even when most values are `NULL`.
  #[must_use]
  pub fn null_li(mut self, name_li: &'static [&'static str]) -> Self {
    for name in name_li {
      self.col.insert(name, DictValue::Null);
    }
    self
  }

  /// Returns one cell.
  #[inline]
  #[must_use]
  pub fn value(&self, name: &str) -> Option<&DictValue<'a>> {
    self.col.get(name)
  }

  /// Returns one text cell.
  #[inline]
  #[must_use]
  pub fn text_value(&self, name: &str) -> Option<&str> {
    self.value(name).and_then(DictValue::as_text)
  }

  /// Returns one numeric cell.
  #[inline]
  #[must_use]
  pub fn int_value(&self, name: &str) -> Option<i64> {
    self.value(name).and_then(DictValue::as_int)
  }

  /// Whether one cell is absent or `NULL`.
  #[inline]
  #[must_use]
  pub fn is_null(&self, name: &str) -> bool {
    self.value(name).is_none_or(DictValue::is_null)
  }

  /// Number of materialized columns.
  #[inline]
  #[must_use]
  pub fn len(&self) -> usize {
    self.col.len()
  }

  /// Whether the row carries no column.
  #[inline]
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.col.is_empty()
  }

  /// Iterates cells in uppercase column-name order.
  pub fn col_iter(&self) -> impl Iterator<Item = (&'static str, &DictValue<'a>)> {
    self.col.iter().map(|(name, value)| (*name, value))
  }
}

/// Rows synthesized for one dictionary view.
pub type DictRowList<'a> = Vec<DictRow<'a>>;
