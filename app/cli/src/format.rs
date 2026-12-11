//! Result-set formatting for the table, CSV and JSON layouts.

use core::{fmt::Write as _, result::Result as CoreResult};
use std::io::Write;

use anydb_base::{Oid, SqlType};
use anydb_pg_proto::{FormatCode, type_from_oid, type_oid};

use crate::{
  cfg::OutputFormat,
  error::{Error, Result},
};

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
      type_oid: type_oid(SqlType::Text).get(),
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
        type_oid: type_oid(*sql_type).get(),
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
pub fn write_result<W: Write + ?Sized>(
  out: &mut W,
  set: &ResultSet,
  format: OutputFormat,
) -> Result<()> {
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

fn write_empty<W: Write + ?Sized>(
  out: &mut W,
  set: &ResultSet,
  format: OutputFormat,
) -> Result<()> {
  let tag = set
    .tag
    .as_deref()
    .ok_or_else(|| Error::Wire(String::from("result set has no completion tag")))?;
  match format {
    OutputFormat::Csv => {
      writeln!(out, "tag")?;
      write_csv_field(out, tag)?;
      out.write_all(b"\n")?;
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
      let _ = write!(out, "{byte:02x}");
    }
    out
  } else {
    String::from_utf8_lossy(raw).into_owned()
  }
}

fn write_table<W: Write + ?Sized>(out: &mut W, set: &ResultSet) -> Result<()> {
  if set.column_li.is_empty() {
    return write_tag(out, set);
  }
  let mut width_li: Vec<usize> = set
    .column_li
    .iter()
    .map(|column| display_width(&column.name))
    .collect();
  for row in &set.row_li {
    for (index, cell) in row.iter().enumerate() {
      if let Some(width) = width_li.get_mut(index) {
        *width = (*width).max(cell_width(set.column_li.get(index), cell.as_deref()));
      }
    }
  }
  for (index, column) in set.column_li.iter().enumerate() {
    if index > 0 {
      out.write_all(b" | ")?;
    }
    out.write_all(column.name.as_bytes())?;
    write_pad(
      out,
      width_li[index].saturating_sub(display_width(&column.name)),
    )?;
  }
  out.write_all(b"\n")?;
  let mut separator = String::with_capacity(width_li.iter().sum::<usize>() + width_li.len() * 3);
  for (index, width) in width_li.iter().enumerate() {
    if index > 0 {
      separator.push_str("-+-");
    }
    for _ in 0..*width {
      separator.push('-');
    }
  }
  writeln!(out, "{separator}")?;
  for row in &set.row_li {
    for (index, width) in width_li.iter().enumerate() {
      if index > 0 {
        out.write_all(b" | ")?;
      }
      let column = set.column_li.get(index);
      let raw = row.get(index).and_then(Option::as_deref);
      write_cell(out, column, raw)?;
      write_pad(out, width.saturating_sub(cell_width(column, raw)))?;
    }
    out.write_all(b"\n")?;
  }
  writeln!(out, "({} rows)", set.row_cnt())?;
  for notice in &set.notice_li {
    writeln!(out, "NOTICE: {notice}")?;
  }
  Ok(())
}

/// Writes one cell without allocating its display text.
fn write_cell<W: Write + ?Sized>(
  out: &mut W,
  column: Option<&Column>,
  raw: Option<&[u8]>,
) -> Result<()> {
  let Some(raw) = raw else {
    return Ok(());
  };
  match column {
    Some(column) if column.format.is_binary() => {
      let mut pair = [0_u8; 2];
      for byte in raw {
        pair[0] = hex_digit(byte >> 4);
        pair[1] = hex_digit(byte & 0x0f);
        out.write_all(&pair)?;
      }
    }
    _ => out.write_all(String::from_utf8_lossy(raw).as_bytes())?,
  }
  Ok(())
}

/// Display width of one cell, computed without allocating its text.
fn cell_width(column: Option<&Column>, raw: Option<&[u8]>) -> usize {
  let Some(raw) = raw else {
    return 0;
  };
  match column {
    Some(column) if column.format.is_binary() => raw.len() * 2,
    _ => String::from_utf8_lossy(raw).chars().count(),
  }
}

/// Writes spaces from a static block instead of one byte at a time.
fn write_pad<W: Write + ?Sized>(out: &mut W, mut pad: usize) -> Result<()> {
  const SPACE: &[u8; 64] = &[b' '; 64];
  while pad > 0 {
    let take = pad.min(SPACE.len());
    out.write_all(&SPACE[..take])?;
    pad -= take;
  }
  Ok(())
}

fn write_csv<W: Write + ?Sized>(out: &mut W, set: &ResultSet) -> Result<()> {
  if set.column_li.is_empty() {
    return write_tag(out, set);
  }
  for (index, column) in set.column_li.iter().enumerate() {
    if index > 0 {
      out.write_all(b",")?;
    }
    write_csv_field(out, &column.name)?;
  }
  out.write_all(b"\n")?;
  for row in &set.row_li {
    for (index, column) in set.column_li.iter().enumerate() {
      if index > 0 {
        out.write_all(b",")?;
      }
      if let Some(raw) = row.get(index).and_then(Option::as_deref) {
        write_csv_cell(out, column, raw)?;
      }
    }
    out.write_all(b"\n")?;
  }
  Ok(())
}

/// Writes one CSV cell, quoting it only when the text requires it.
fn write_csv_cell<W: Write + ?Sized>(out: &mut W, column: &Column, raw: &[u8]) -> Result<()> {
  if column.format.is_binary() {
    let mut pair = [0_u8; 2];
    for byte in raw {
      pair[0] = hex_digit(byte >> 4);
      pair[1] = hex_digit(byte & 0x0f);
      out.write_all(&pair)?;
    }
    return Ok(());
  }
  write_csv_field(out, &String::from_utf8_lossy(raw))
}

/// Writes one CSV field without an intermediate String when quoting is unnecessary.
fn write_csv_field<W: Write + ?Sized>(out: &mut W, value: &str) -> Result<()> {
  let needs_quote = value
    .bytes()
    .any(|byte| matches!(byte, b',' | b'"' | b'\n' | b'\r'));
  if !needs_quote {
    out.write_all(value.as_bytes())?;
    return Ok(());
  }
  out.write_all(b"\"")?;
  for byte in value.bytes() {
    if byte == b'"' {
      out.write_all(b"\"")?;
    }
    out.write_all(&[byte])?;
  }
  out.write_all(b"\"")?;
  Ok(())
}

fn write_json<W: Write + ?Sized>(out: &mut W, set: &ResultSet) -> Result<()> {
  if set.column_li.is_empty() {
    return write_tag(out, set);
  }
  // Column keys and SQL types are identical on every row, so encode them once.
  let key_li: Vec<String> = set
    .column_li
    .iter()
    .map(|column| sonic_rs::to_string(&column.name))
    .collect::<CoreResult<_, _>>()?;
  let type_li: Vec<Option<SqlType>> = set
    .column_li
    .iter()
    .map(|column| type_from_oid(Oid::new(column.type_oid)))
    .collect();
  out.write_all(b"[\n")?;
  for (row_index, row) in set.row_li.iter().enumerate() {
    out.write_all(b"  {")?;
    for (index, column) in set.column_li.iter().enumerate() {
      if index > 0 {
        out.write_all(b",")?;
      }
      out.write_all(key_li[index].as_bytes())?;
      out.write_all(b":")?;
      let value = json_value(
        column,
        type_li[index],
        row.get(index).and_then(Option::as_deref),
      )?;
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

fn json_value(column: &Column, sql_type: Option<SqlType>, raw: Option<&[u8]>) -> Result<String> {
  let Some(raw) = raw else {
    return Ok(String::from("null"));
  };
  if column.format.is_binary() {
    return Ok(sonic_rs::to_string(&cell_text(column, raw))?);
  }
  let text = String::from_utf8_lossy(raw);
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

fn write_tag<W: Write + ?Sized>(out: &mut W, set: &ResultSet) -> Result<()> {
  if let Some(tag) = &set.tag {
    writeln!(out, "{tag}")?;
  } else {
    out.write_all(b"OK\n")?;
  }
  Ok(())
}

fn hex_digit(value: u8) -> u8 {
  match value & 0x0f {
    digit @ 0..=9 => b'0' + digit,
    digit => b'a' + digit - 10,
  }
}

fn display_width(value: &str) -> usize {
  value.chars().count()
}
