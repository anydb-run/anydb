//! `ColumnDefinition41` metadata for result sets.

use crate::{
  buf::{
    Reader, read_lenenc_int, read_lenenc_value, write_lenenc_int, write_lenenc_str, write_u16_le,
    write_u32_le,
  },
  error::{Error, Result},
  type_code::{MYSQL_TYPE_VAR_STRING, is_string_type},
};

/// Fixed length marker every `ColumnDefinition41` carries.
pub const COLUMN_DEFINITION_NEXT_LENGTH: u64 = 0x0c;

/// Column is part of the primary key and cannot be NULL.
pub const COLUMN_FLAG_NOT_NULL: u16 = 0x0001;
/// Column is part of the primary key.
pub const COLUMN_FLAG_PRIMARY_KEY: u16 = 0x0002;
/// Column is part of a unique key.
pub const COLUMN_FLAG_UNIQUE_KEY: u16 = 0x0004;
/// Column is part of a non-unique key.
pub const COLUMN_FLAG_MULTIPLE_KEY: u16 = 0x0008;
/// Column holds a binary large object.
pub const COLUMN_FLAG_BLOB: u16 = 0x0010;
/// Integer column is unsigned.
pub const COLUMN_FLAG_UNSIGNED: u16 = 0x0020;
/// Numeric column is zero filled.
pub const COLUMN_FLAG_ZEROFILL: u16 = 0x0040;
/// Column has the binary collation.
pub const COLUMN_FLAG_BINARY: u16 = 0x0080;
/// Column is an enum.
pub const COLUMN_FLAG_ENUM: u16 = 0x0100;
/// Column auto increments.
pub const COLUMN_FLAG_AUTO_INCREMENT: u16 = 0x0200;
/// Column is a timestamp.
pub const COLUMN_FLAG_TIMESTAMP: u16 = 0x0400;
/// Column is a set.
pub const COLUMN_FLAG_SET: u16 = 0x0800;
/// Column has no default value.
pub const COLUMN_FLAG_NO_DEFAULT_VALUE: u16 = 0x1000;
/// Column updates to the current time on write.
pub const COLUMN_FLAG_ON_UPDATE_NOW: u16 = 0x2000;
/// Column is numeric.
pub const COLUMN_FLAG_NUM: u16 = 0x8000;

/// One result set column description.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ColumnDefinition41<'a> {
  /// Catalog name, normally `def`.
  pub catalog: &'a [u8],
  /// Schema name.
  pub schema: &'a [u8],
  /// Table alias.
  pub table: &'a [u8],
  /// Original table name.
  pub org_table: &'a [u8],
  /// Column alias.
  pub name: &'a [u8],
  /// Original column name.
  pub org_name: &'a [u8],
  /// Column collation id.
  pub character_set: u16,
  /// Maximum display width.
  pub column_length: u32,
  /// Column type code.
  pub column_type: u8,
  /// Column flag bits.
  pub flag: u16,
  /// Decimal precision.
  pub decimal: u8,
}

impl<'a> ColumnDefinition41<'a> {
  /// Decodes one column definition packet body.
  ///
  /// # Errors
  ///
  /// Returns an error for a truncated body, a NULL name, or a wrong
  /// `next_length` marker.
  pub fn decode(buf: &'a [u8]) -> Result<Self> {
    let mut r = Reader::new(buf);
    let catalog = read_lenenc_value(&mut r)?;
    let schema = read_lenenc_value(&mut r)?;
    let table = read_lenenc_value(&mut r)?;
    let org_table = read_lenenc_value(&mut r)?;
    let name = read_lenenc_value(&mut r)?;
    let org_name = read_lenenc_value(&mut r)?;
    if read_lenenc_int(&mut r)? != COLUMN_DEFINITION_NEXT_LENGTH {
      return Err(Error::BadValue("column definition next length"));
    }
    let character_set = r.u16_le()?;
    let column_length = r.u32_le()?;
    let column_type = r.u8()?;
    let flag = r.u16_le()?;
    let decimal = r.u8()?;
    r.skip(2)?;
    r.finish()?;
    Ok(Self {
      catalog,
      schema,
      table,
      org_table,
      name,
      org_name,
      character_set,
      column_length,
      column_type,
      flag,
      decimal,
    })
  }

  /// Encodes the packet body.
  ///
  /// # Errors
  ///
  /// The encoder never fails for a value built by [`Self::decode`].
  pub fn encode(&self, out: &mut Vec<u8>) -> Result<()> {
    for field in [
      self.catalog,
      self.schema,
      self.table,
      self.org_table,
      self.name,
      self.org_name,
    ] {
      write_lenenc_str(out, field);
    }
    write_lenenc_int(out, COLUMN_DEFINITION_NEXT_LENGTH);
    write_u16_le(out, self.character_set);
    write_u32_le(out, self.column_length);
    out.push(self.column_type);
    write_u16_le(out, self.flag);
    out.push(self.decimal);
    out.extend_from_slice(&[0_u8; 2]);
    Ok(())
  }

  /// Whether the column has a flag bit.
  #[must_use]
  pub fn has_flag(&self, flag: u16) -> bool {
    self.flag & flag == flag
  }

  /// Whether an integer column is unsigned.
  #[must_use]
  pub fn is_unsigned(&self) -> bool {
    self.has_flag(COLUMN_FLAG_UNSIGNED)
  }

  /// Whether the column is part of the primary key.
  #[must_use]
  pub fn is_primary_key(&self) -> bool {
    self.has_flag(COLUMN_FLAG_PRIMARY_KEY)
  }

  /// Whether the column may contain NULL.
  #[must_use]
  pub fn is_nullable(&self) -> bool {
    !self.has_flag(COLUMN_FLAG_NOT_NULL)
  }
}

/// Builds a minimal `ColumnDefinition41` for text columns.
#[must_use]
pub fn text_column<'a>(
  name: &'a [u8],
  schema: &'a [u8],
  table: &'a [u8],
) -> ColumnDefinition41<'a> {
  ColumnDefinition41 {
    catalog: b"def",
    schema,
    table,
    org_table: table,
    name,
    org_name: name,
    character_set: 0x002d,
    column_length: 1024,
    column_type: MYSQL_TYPE_VAR_STRING,
    flag: 0,
    decimal: 0,
  }
}

/// Builds one result column with an explicit type code and flag bits.
///
/// String types keep the connection collation, while numeric and temporal
/// columns carry the binary collation (`63`) like a native server.
#[must_use]
pub fn typed_column(name: &[u8], column_type: u8, flag: u16) -> ColumnDefinition41<'_> {
  ColumnDefinition41 {
    catalog: b"def",
    schema: b"",
    table: b"",
    org_table: b"",
    name,
    org_name: name,
    character_set: if is_string_type(column_type) {
      0x002d
    } else {
      0x003f
    },
    column_length: 1024,
    column_type,
    flag,
    decimal: 0,
  }
}
