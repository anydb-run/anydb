//! Result-set formatting for the table, CSV and JSON layouts.

use core::fmt::Write as _;
use std::io::Write;

use anydb_base::{Oid, SqlType};
use anydb_pg_proto::FormatCode;

use crate::{cfg::OutputFormat, error::Result};

/// One decoded column description.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Column {
  /// Column name.
  pub name: String,
  /// Data type OID.
  pub type_oid: u32,
  /// Wire format of the values.
  pub format: FormatCode,
}

/// One result row; `None` is SQL NULL.
pub type Row = Vec<Option<Vec<u8>>>;

/// One fully collected result set.
#[derive(Debug, Clone, Default)]
pub struct ResultSet {
  /// Column metadata in wire order.
  pub column_li: Vec<Column>,
  /// Result rows.
  pub row_li: Vec<Row>,
  /// `CommandComplete` tag, when the server sent one.
  pub tag: Option<String>,
  /// Non-fatal notices collected while the statement ran.
  pub notice_li: Vec<String>,
}

impl ResultSet {
  /// Number of rows.
  #[inline]
  pub fn row_cnt(&self) -> usize {
    self.row_li.len()
  }

  /// Builds a one-column result set from already formatted text values.
  pub fn text(name: &str, value_li: Vec<String>) -> Self {
    let column = Column {
      name: String::from(name),
      type_oid: SqlType::Text.oid().get(),
      format: FormatCode::Text,
    };
    let row_li = value_li
      .into_iter()
      .map(|value| vec![Some(value.into_bytes())])
      .collect();
    Self {
      column_li: vec![column],
      row_li,
      tag: None,
      notice_li: Vec::new(),
    }
  }

  /// Builds a result set from string cells.
  pub fn from_text(column_li: &[&str], row_li: Vec<Vec<Option<String>>>) -> Self {
    let spec_li = column_li
      .iter()
      .map(|name| (*name, SqlType::Text))
      .collect::<Vec<_>>();
    Self::from_typed(&spec_li, row_li)
  }

  /// Builds a typed result set from string cells.
  pub fn from_typed(spec_li: &[(&str, SqlType)], row_li: Vec<Vec<Option<String>>>) -> Self {
    let column_li = spec_li
      .iter()
      .map(|(name, sql_type)| Column {
        name: String::from(*name),
        type_oid: sql_type.oid().get(),
        format: FormatCode::Text,
      })
      .collect();
    let row_li = row_li
      .into_iter()
      .map(|row| {
        row
          .into_iter()
          .map(|cell| cell.map(String::into_bytes))
          .collect()
      })
      .collect();
    Self {
      column_li,
      row_li,
      tag: None,
      notice_li: Vec::new(),
    }
  }
}

/// Writes one result set in the requested layout.
pub fn write_result(out: &mut dyn Write, set: &ResultSet, format: OutputFormat) -> Result<()> {
  if set.column_li.is_empty() && format != OutputFormat::Table {
    return write_empty(out, set, format);
  }
  match format {
    OutputFormat::Table => write_table(out, set)?,
    OutputFormat::Csv => write_csv(out, set)?,
    OutputFormat::Json => write_json(out, set)?,
  }
  Ok(())
}

fn write_empty(out: &mut dyn Write, set: &ResultSet, format: OutputFormat) -> Result<()> {
  let tag = set.tag.as_deref().unwrap_or("OK");
  match format {
    OutputFormat::Csv => {
      writeln!(out, "tag")?;
      writeln!(out, "{}", csv_field(tag))?;
    }
    OutputFormat::Json => {
      let value = sonic_rs::to_string(tag)?;
      writeln!(out, "{{\"tag\":{value}}}")?;
    }
    OutputFormat::Table => write_tag(out, set)?,
  }
  Ok(())
}

/// Converts one cell into display text.
pub fn cell_text(column: &Column, raw: &[u8]) -> String {
  if column.format.is_binary() {
    let mut out = String::with_capacity(raw.len() * 2);
    for byte in raw {
      // Writing into a String cannot fail.
      let _ = write!(out, "{byte:02x}");
    }
    out
  } else {
    String::from_utf8_lossy(raw).into_owned()
  }
}

fn write_table(out: &mut dyn Write, set: &ResultSet) -> Result<()> {
  if set.column_li.is_empty() {
    return write_tag(out, set);
  }
  let text_li: Vec<Vec<String>> = set
    .row_li
    .iter()
    .map(|row| {
      row
        .iter()
        .enumerate()
        .map(|(index, cell)| match cell {
          Some(raw) => set
            .column_li
            .get(index)
            .map_or_else(String::new, |column| cell_text(column, raw)),
          None => String::new(),
        })
        .collect()
    })
    .collect();

  let mut width_li: Vec<usize> = set
    .column_li
    .iter()
    .map(|column| display_width(&column.name))
    .collect();
  for row in &text_li {
    for (index, text) in row.iter().enumerate() {
      if let Some(width) = width_li.get_mut(index) {
        *width = (*width).max(display_width(text));
      }
    }
  }

  write_aligned(out, &set.column_li, &text_li, &width_li)?;
  writeln!(out, "({} rows)", set.row_cnt())?;
  for notice in &set.notice_li {
    writeln!(out, "NOTICE: {notice}")?;
  }
  Ok(())
}

fn write_aligned(
  out: &mut dyn Write,
  column_li: &[Column],
  text_li: &[Vec<String>],
  width_li: &[usize],
) -> Result<()> {
  write_padded_row(
    out,
    &column_li
      .iter()
      .map(|column| column.name.as_str())
      .collect::<Vec<_>>(),
    width_li,
  )?;
  let mut separator = String::new();
  for (index, width) in width_li.iter().enumerate() {
    if index > 0 {
      separator.push_str("-+-");
    }
    for _ in 0..*width {
      separator.push('-');
    }
  }
  writeln!(out, "{separator}")?;
  for row in text_li {
    let cell_li = row.iter().map(String::as_str).collect::<Vec<_>>();
    write_padded_row(out, &cell_li, width_li)?;
  }
  Ok(())
}

fn write_padded_row(out: &mut dyn Write, cell_li: &[&str], width_li: &[usize]) -> Result<()> {
  for (index, width) in width_li.iter().enumerate() {
    if index > 0 {
      out.write_all(b" | ")?;
    }
    let cell = cell_li.get(index).copied().unwrap_or("");
    out.write_all(cell.as_bytes())?;
    let pad = width.saturating_sub(display_width(cell));
    for _ in 0..pad {
      out.write_all(b" ")?;
    }
  }
  out.write_all(b"\n")?;
  Ok(())
}

fn write_csv(out: &mut dyn Write, set: &ResultSet) -> Result<()> {
  if set.column_li.is_empty() {
    return write_tag(out, set);
  }
  let head_li = set
    .column_li
    .iter()
    .map(|column| csv_field(&column.name))
    .collect::<Vec<_>>();
  writeln!(out, "{}", head_li.join(","))?;
  for row in &set.row_li {
    let mut field_li = Vec::with_capacity(row.len());
    for (index, cell) in row.iter().enumerate() {
      let text = match cell {
        Some(raw) => set
          .column_li
          .get(index)
          .map_or_else(String::new, |column| cell_text(column, raw)),
        None => String::new(),
      };
      field_li.push(csv_field(&text));
    }
    writeln!(out, "{}", field_li.join(","))?;
  }
  Ok(())
}

fn write_json(out: &mut dyn Write, set: &ResultSet) -> Result<()> {
  if set.column_li.is_empty() {
    return write_tag(out, set);
  }
  out.write_all(b"[\n")?;
  for (row_index, row) in set.row_li.iter().enumerate() {
    out.write_all(b"  {")?;
    for (index, column) in set.column_li.iter().enumerate() {
      if index > 0 {
        out.write_all(b",")?;
      }
      let key = sonic_rs::to_string(&column.name)?;
      out.write_all(key.as_bytes())?;
      out.write_all(b":")?;
      let value = json_value(column, row.get(index).and_then(Option::as_deref))?;
      out.write_all(value.as_bytes())?;
    }
    out.write_all(b"}")?;
    if row_index + 1 < set.row_li.len() {
      out.write_all(b",")?;
    }
    out.write_all(b"\n")?;
  }
  out.write_all(b"]\n")?;
  Ok(())
}

fn json_value(column: &Column, raw: Option<&[u8]>) -> Result<String> {
  let Some(raw) = raw else {
    return Ok(String::from("null"));
  };
  if column.format.is_binary() {
    return Ok(sonic_rs::to_string(&cell_text(column, raw))?);
  }
  let text = String::from_utf8_lossy(raw);
  let sql_type = SqlType::from_oid(Oid::new(column.type_oid));
  let raw_json = match sql_type {
    Some(SqlType::Bool) => {
      if matches!(text.as_ref(), "t" | "true" | "TRUE" | "on" | "yes") {
        String::from("true")
      } else {
        String::from("false")
      }
    }
    Some(kind) if kind.is_integer() => {
      if json_integer(text.as_ref()) {
        text.into_owned()
      } else {
        sonic_rs::to_string(text.as_ref())?
      }
    }
    Some(SqlType::Float4 | SqlType::Float8 | SqlType::Numeric) => {
      if json_number(text.as_ref()) {
        text.into_owned()
      } else {
        sonic_rs::to_string(text.as_ref())?
      }
    }
    _ => sonic_rs::to_string(text.as_ref())?,
  };
  Ok(raw_json)
}

/// Validates a JSON integer literal by hand, avoiding a float round trip.
fn json_integer(text: &str) -> bool {
  let raw = text.as_bytes();
  let mut index = usize::from(raw.first() == Some(&b'-'));
  let start = index;
  while matches!(raw.get(index), Some(b'0'..=b'9')) {
    index += 1;
  }
  if index == start {
    return false;
  }
  if raw.get(start) == Some(&b'0') && index - start > 1 {
    return false;
  }
  index == raw.len()
}

/// Validates a JSON number literal by hand.
fn json_number(text: &str) -> bool {
  let raw = text.as_bytes();
  let mut index = usize::from(raw.first() == Some(&b'-'));
  match raw.get(index) {
    Some(b'0') => {
      index += 1;
      if matches!(raw.get(index), Some(b'0'..=b'9')) {
        return false;
      }
    }
    Some(b'1'..=b'9') => {
      index += 1;
      while matches!(raw.get(index), Some(b'0'..=b'9')) {
        index += 1;
      }
    }
    _ => return false,
  }
  if raw.get(index) == Some(&b'.') {
    index += 1;
    let start = index;
    while matches!(raw.get(index), Some(b'0'..=b'9')) {
      index += 1;
    }
    if index == start {
      return false;
    }
  }
  if matches!(raw.get(index), Some(b'e' | b'E')) {
    index += 1;
    if matches!(raw.get(index), Some(b'+' | b'-')) {
      index += 1;
    }
    let start = index;
    while matches!(raw.get(index), Some(b'0'..=b'9')) {
      index += 1;
    }
    if index == start {
      return false;
    }
  }
  index == raw.len()
}

fn write_tag(out: &mut dyn Write, set: &ResultSet) -> Result<()> {
  if let Some(tag) = &set.tag {
    writeln!(out, "{tag}")?;
  } else {
    out.write_all(b"OK\n")?;
  }
  Ok(())
}

fn csv_field(value: &str) -> String {
  let needs_quote = value
    .bytes()
    .any(|byte| matches!(byte, b',' | b'"' | b'\n' | b'\r'));
  if !needs_quote {
    return String::from(value);
  }
  let mut out = String::with_capacity(value.len() + 2);
  out.push('"');
  for ch in value.chars() {
    if ch == '"' {
      out.push('"');
    }
    out.push(ch);
  }
  out.push('"');
  out
}

fn display_width(value: &str) -> usize {
  value.chars().count()
}
