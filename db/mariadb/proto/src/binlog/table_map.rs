//! `TABLE_MAP_EVENT` payload, the schema snapshot used by row events.

use core::str::from_utf8;

use super::{read_lenenc, write_lenenc};
use crate::{
  buf::{Reader, write_u16_le},
  error::{Error, Result},
  type_code::{
    MYSQL_TYPE_BIT, MYSQL_TYPE_BLOB, MYSQL_TYPE_GEOMETRY, MYSQL_TYPE_JSON, MYSQL_TYPE_NEWDECIMAL,
    MYSQL_TYPE_STRING, MYSQL_TYPE_VAR_STRING, MYSQL_TYPE_VARCHAR,
  },
};

/// Parsed metadata of one mapped column.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ColumnMeta {
  /// Maximum byte length of a variable-width string column.
  pub max_len: u32,
  /// Byte width of a `BIT` value.
  pub bit_bytes: u8,
}

/// `TABLE_MAP_EVENT` payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableMapEvent {
  /// Six-byte table id.
  pub table_id: u64,
  /// Table flags.
  pub flags: u16,
  /// Default database of the table.
  pub db_name: String,
  /// Table name.
  pub table_name: String,
  /// Wire type code of every column, in order.
  pub column_type_li: Vec<u8>,
  /// Raw per-column metadata blob.
  pub metadata: Vec<u8>,
  /// Parsed metadata aligned with `column_type_li`.
  pub meta_li: Vec<ColumnMeta>,
  /// Nullability bitmap, one bit per column.
  pub null_bitmap: Vec<u8>,
  /// Optional table metadata appended by MariaDB.
  pub optional_metadata: Vec<u8>,
}

impl TableMapEvent {
  /// Decodes one table-map payload.
  pub fn decode(payload: &[u8]) -> Result<Self> {
    let mut r = Reader::new(payload);
    let table_id = read_table_id(&mut r)?;
    let flags = r.u16_le()?;
    let db_name = read_short_string(&mut r)?;
    let table_name = read_short_string(&mut r)?;
    let column_count = usize::try_from(read_lenenc(&mut r)?)
      .map_err(|_| Error::BadValue("table map column count"))?;
    let column_type_li = r.take(column_count)?.to_vec();
    let metadata_len = usize::try_from(read_lenenc(&mut r)?)
      .map_err(|_| Error::BadValue("table map metadata length"))?;
    let metadata = r.take(metadata_len)?.to_vec();
    let null_len = column_count.div_ceil(8);
    let null_bitmap = r.take(null_len)?.to_vec();
    let optional_metadata = r.take(r.remaining())?.to_vec();
    let meta_li = parse_meta(&column_type_li, &metadata)?;
    Ok(Self {
      table_id,
      flags,
      db_name,
      table_name,
      column_type_li,
      metadata,
      meta_li,
      null_bitmap,
      optional_metadata,
    })
  }

  /// Encodes the payload.
  ///
  /// # Errors
  ///
  /// Returns an error when a name or count exceeds its one-byte or
  /// length-encoded field.
  pub fn encode(&self, out: &mut Vec<u8>) -> Result<()> {
    write_table_id(out, self.table_id)?;
    write_u16_le(out, self.flags);
    write_short_string(out, self.db_name.as_bytes())?;
    write_short_string(out, self.table_name.as_bytes())?;
    write_lenenc(
      out,
      u64::try_from(self.column_type_li.len())
        .map_err(|_| Error::BadValue("table map column count"))?,
    );
    out.extend_from_slice(&self.column_type_li);
    write_lenenc(
      out,
      u64::try_from(self.metadata.len()).map_err(|_| Error::BadValue("table map metadata"))?,
    );
    out.extend_from_slice(&self.metadata);
    out.extend_from_slice(&self.null_bitmap);
    out.extend_from_slice(&self.optional_metadata);
    Ok(())
  }

  /// Number of mapped columns.
  pub fn column_count(&self) -> usize {
    self.column_type_li.len()
  }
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

fn read_short_string(r: &mut Reader<'_>) -> Result<String> {
  let len = usize::from(r.u8()?);
  Ok(from_utf8(r.take(len)?)?.to_owned())
}

fn write_short_string(out: &mut Vec<u8>, raw: &[u8]) -> Result<()> {
  out.push(u8::try_from(raw.len()).map_err(|_| Error::BadValue("table map name length"))?);
  out.extend_from_slice(raw);
  Ok(())
}

fn parse_meta(column_type_li: &[u8], metadata: &[u8]) -> Result<Vec<ColumnMeta>> {
  let mut r = Reader::new(metadata);
  let mut meta_li = Vec::with_capacity(column_type_li.len());
  for &type_code in column_type_li {
    let mut meta = ColumnMeta::default();
    match type_code {
      MYSQL_TYPE_VARCHAR | MYSQL_TYPE_VAR_STRING | MYSQL_TYPE_STRING => {
        meta.max_len = u32::from(r.u16_le()?);
      }
      MYSQL_TYPE_NEWDECIMAL => {
        // Precision and scale do not affect value width.
        let _ = r.take(2)?;
      }
      MYSQL_TYPE_BIT => {
        let _bits = r.u8()?;
        meta.bit_bytes = r.u8()?;
      }
      MYSQL_TYPE_BLOB | MYSQL_TYPE_GEOMETRY | MYSQL_TYPE_JSON => {
        let _pack_length = r.u8()?;
      }
      _ => {}
    }
    meta_li.push(meta);
  }
  r.finish()?;
  Ok(meta_li)
}
