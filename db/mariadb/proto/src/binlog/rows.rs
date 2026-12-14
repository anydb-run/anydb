//! Row-based v2 write, update and delete payloads.

use super::{
  DELETE_ROWS_EVENT_V2, UPDATE_ROWS_EVENT_V2, WRITE_ROWS_EVENT_V2, read_lenenc,
  table_map::{ColumnMeta, TableMapEvent},
  write_lenenc,
};
use crate::{
  buf::{Reader, write_u16_le},
  error::{Error, Result},
  type_code::{
    MYSQL_TYPE_DATE, MYSQL_TYPE_DATETIME, MYSQL_TYPE_DOUBLE, MYSQL_TYPE_FLOAT, MYSQL_TYPE_INT24,
    MYSQL_TYPE_LONG, MYSQL_TYPE_LONGLONG, MYSQL_TYPE_NEWDECIMAL, MYSQL_TYPE_NULL, MYSQL_TYPE_SHORT,
    MYSQL_TYPE_TIME, MYSQL_TYPE_TIMESTAMP, MYSQL_TYPE_TINY, MYSQL_TYPE_VAR_STRING,
    MYSQL_TYPE_VARCHAR, MYSQL_TYPE_YEAR,
  },
};

/// Kind of one row event.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowsKind {
  /// Rows inserted by the transaction.
  Write,
  /// Rows changed by the transaction.
  Update,
  /// Rows removed by the transaction.
  Delete,
}

impl RowsKind {
  /// Wire type code of this row event kind.
  pub const fn type_code(self) -> u8 {
    match self {
      Self::Write => WRITE_ROWS_EVENT_V2,
      Self::Update => UPDATE_ROWS_EVENT_V2,
      Self::Delete => DELETE_ROWS_EVENT_V2,
    }
  }

  fn from_code(type_code: u8) -> Result<Self> {
    match type_code {
      WRITE_ROWS_EVENT_V2 => Ok(Self::Write),
      UPDATE_ROWS_EVENT_V2 => Ok(Self::Update),
      DELETE_ROWS_EVENT_V2 => Ok(Self::Delete),
      other => Err(Error::UnknownEvent(other)),
    }
  }
}

/// One column value as its exact on-wire bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RowValue {
  /// SQL `NULL`.
  Null,
  /// Encoded value bytes, including any per-type length prefix.
  Bytes(Vec<u8>),
}

/// Values of one row image in table-map column order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowImage {
  /// One value per column that the event carries.
  pub value_li: Vec<RowValue>,
}

/// Before and after images of one changed row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowChange {
  /// Complete before image of an update.
  pub before: Option<RowImage>,
  /// Inserted, updated or deleted row image.
  pub after: RowImage,
}

/// `WRITE_ROWS_EVENT_V2`, `UPDATE_ROWS_EVENT_V2` or `DELETE_ROWS_EVENT_V2`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowsEvent {
  /// Row event kind.
  pub kind: RowsKind,
  /// Six-byte table id matching the preceding table map.
  pub table_id: u64,
  /// Row event flags.
  pub flags: u16,
  /// Column count declared by the event.
  pub column_count: u64,
  /// Columns present in the first image.
  pub present_li: Vec<u8>,
  /// Columns present in the update after-image.
  pub present2_li: Option<Vec<u8>>,
  /// Changed rows in source order.
  pub change_li: Vec<RowChange>,
}

impl RowsEvent {
  /// Decodes one row event using `map` for column widths.
  pub fn decode(type_code: u8, payload: &[u8], map: &TableMapEvent) -> Result<Self> {
    let kind = RowsKind::from_code(type_code)?;
    let mut r = Reader::new(payload);
    let table_id = read_table_id(&mut r)?;
    let flags = r.u16_le()?;
    let extra_len = usize::from(r.u16_le()?);
    let extra = r.take(extra_len)?;
    let mut e = Reader::new(extra);
    let column_count = read_lenenc(&mut e)?;
    let present_li = read_bitmap(&mut e)?;
    let present2_li = if kind == RowsKind::Update {
      Some(read_bitmap(&mut e)?)
    } else {
      None
    };
    e.finish()?;
    if usize::try_from(column_count).ok() != Some(map.column_count()) {
      return Err(Error::BadValue(
        "row event column count differs from table map",
      ));
    }
    let mut change_li = Vec::new();
    while r.remaining() > 0 {
      let before = if kind == RowsKind::Update {
        Some(read_image(&mut r, map, &present_li)?)
      } else {
        None
      };
      let after_bitmap = present2_li.as_deref().unwrap_or(&present_li);
      let after = read_image(&mut r, map, after_bitmap)?;
      change_li.push(RowChange { before, after });
    }
    Ok(Self {
      kind,
      table_id,
      flags,
      column_count,
      present_li,
      present2_li,
      change_li,
    })
  }

  /// Encodes the payload; values must already be in on-wire form.
  ///
  /// # Errors
  ///
  /// Returns an error when the table id does not fit 48 bits, the column
  /// count does not fit the length-encoded field or a bitmap is too short.
  pub fn encode(&self, out: &mut Vec<u8>) -> Result<()> {
    write_table_id(out, self.table_id)?;
    write_u16_le(out, self.flags);
    let mut extra = Vec::new();
    write_lenenc(&mut extra, self.column_count);
    write_bitmap(&mut extra, &self.present_li)?;
    if let Some(present2) = &self.present2_li {
      write_bitmap(&mut extra, present2)?;
    }
    write_u16_le(
      out,
      u16::try_from(extra.len()).map_err(|_| Error::BadValue("row event extra data"))?,
    );
    out.extend_from_slice(&extra);
    for change in &self.change_li {
      if let Some(before) = &change.before {
        write_image(out, before)?;
      }
      write_image(out, &change.after)?;
    }
    Ok(())
  }
}

fn read_image(r: &mut Reader<'_>, map: &TableMapEvent, present: &[u8]) -> Result<RowImage> {
  let present_cnt = bit_count(present);
  let null_len = present_cnt.div_ceil(8);
  let null_bitmap = r.take(null_len)?;
  let mut value_li = Vec::with_capacity(present_cnt);
  let mut present_index = 0;
  for (column, &type_code) in map.column_type_li.iter().enumerate() {
    if !bit_get(present, column) {
      continue;
    }
    let meta = map.meta_li[column];
    let is_null = bit_get(null_bitmap, present_index);
    present_index += 1;
    value_li.push(if is_null {
      RowValue::Null
    } else {
      RowValue::Bytes(read_value(r, type_code, meta)?)
    });
  }
  Ok(RowImage { value_li })
}

fn write_image(out: &mut Vec<u8>, image: &RowImage) -> Result<()> {
  let null_len = image.value_li.len().div_ceil(8);
  let mut null_bitmap = vec![0_u8; null_len];
  for (index, value) in image.value_li.iter().enumerate() {
    if matches!(value, RowValue::Null) {
      bit_set(&mut null_bitmap, index);
    }
  }
  out.extend_from_slice(&null_bitmap);
  for value in &image.value_li {
    if let RowValue::Bytes(raw) = value {
      out.extend_from_slice(raw);
    }
  }
  Ok(())
}

fn read_value(r: &mut Reader<'_>, type_code: u8, meta: ColumnMeta) -> Result<Vec<u8>> {
  let len = match type_code {
    MYSQL_TYPE_TINY | MYSQL_TYPE_YEAR => 1,
    MYSQL_TYPE_SHORT => 2,
    MYSQL_TYPE_INT24 | MYSQL_TYPE_DATE | MYSQL_TYPE_TIME => 3,
    MYSQL_TYPE_LONG | MYSQL_TYPE_FLOAT | MYSQL_TYPE_TIMESTAMP => 4,
    MYSQL_TYPE_LONGLONG | MYSQL_TYPE_DOUBLE | MYSQL_TYPE_DATETIME => 8,
    MYSQL_TYPE_NULL => 0,
    MYSQL_TYPE_VARCHAR | MYSQL_TYPE_VAR_STRING => {
      let width = if meta.max_len < 256 { 1 } else { 2 };
      let prefix = r.take(width)?;
      let payload_len = if width == 1 {
        usize::from(prefix[0])
      } else {
        usize::from(u16::from_le_bytes([prefix[0], prefix[1]]))
      };
      let mut raw = prefix.to_vec();
      raw.extend_from_slice(r.take(payload_len)?);
      return Ok(raw);
    }
    MYSQL_TYPE_NEWDECIMAL => {
      let payload_len =
        usize::try_from(read_lenenc(r)?).map_err(|_| Error::BadValue("decimal payload length"))?;
      let mut raw = Vec::with_capacity(payload_len + 2);
      write_lenenc(&mut raw, payload_len as u64);
      raw.extend_from_slice(r.take(payload_len)?);
      return Ok(raw);
    }
    other => return Err(Error::UnsupportedType(other)),
  };
  Ok(r.take(len)?.to_vec())
}

fn read_bitmap(r: &mut Reader<'_>) -> Result<Vec<u8>> {
  let len = usize::try_from(read_lenenc(r)?).map_err(|_| Error::BadValue("row bitmap length"))?;
  Ok(r.take(len)?.to_vec())
}

fn write_bitmap(out: &mut Vec<u8>, bitmap: &[u8]) -> Result<()> {
  write_lenenc(
    out,
    u64::try_from(bitmap.len()).map_err(|_| Error::BadValue("row bitmap length"))?,
  );
  out.extend_from_slice(bitmap);
  Ok(())
}

fn bit_get(bitmap: &[u8], index: usize) -> bool {
  bitmap
    .get(index / 8)
    .is_some_and(|byte| byte & (1 << (index % 8)) != 0)
}

fn bit_set(bitmap: &mut [u8], index: usize) {
  if let Some(byte) = bitmap.get_mut(index / 8) {
    *byte |= 1 << (index % 8);
  }
}

fn bit_count(bitmap: &[u8]) -> usize {
  bitmap.iter().map(|byte| byte.count_ones() as usize).sum()
}

fn read_table_id(r: &mut Reader<'_>) -> Result<u64> {
  let raw = r.take(6)?;
  Ok(
    u64::from(raw[0])
      | (u64::from(raw[1]) << 8)
      | (u64::from(raw[2]) << 16)
      | (u64::from(raw[3]) << 24)
      | (u64::from(raw[4]) << 32)
      | (u64::from(raw[5]) << 40),
  )
}

fn write_table_id(out: &mut Vec<u8>, table_id: u64) -> Result<()> {
  if table_id > 0x0000_ffff_ffff_ffff {
    return Err(Error::BadValue("table id exceeds 48 bits"));
  }
  let raw = table_id.to_le_bytes();
  out.extend_from_slice(&raw[..6]);
  Ok(())
}
