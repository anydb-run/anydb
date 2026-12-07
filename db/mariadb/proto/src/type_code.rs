//! MySQL / MariaDB column type codes and parameter type flags.

/// Fixed-point decimal.
pub const MYSQL_TYPE_DECIMAL: u8 = 0;
/// One-byte integer.
pub const MYSQL_TYPE_TINY: u8 = 1;
/// Two-byte integer.
pub const MYSQL_TYPE_SHORT: u8 = 2;
/// Four-byte integer.
pub const MYSQL_TYPE_LONG: u8 = 3;
/// Single precision float.
pub const MYSQL_TYPE_FLOAT: u8 = 4;
/// Double precision float.
pub const MYSQL_TYPE_DOUBLE: u8 = 5;
/// SQL NULL.
pub const MYSQL_TYPE_NULL: u8 = 6;
/// Timestamp.
pub const MYSQL_TYPE_TIMESTAMP: u8 = 7;
/// Eight-byte integer.
pub const MYSQL_TYPE_LONGLONG: u8 = 8;
/// Three-byte integer carried in four bytes on the binary protocol.
pub const MYSQL_TYPE_INT24: u8 = 9;
/// Calendar date.
pub const MYSQL_TYPE_DATE: u8 = 10;
/// Time of day or interval.
pub const MYSQL_TYPE_TIME: u8 = 11;
/// Date and time.
pub const MYSQL_TYPE_DATETIME: u8 = 12;
/// Four-digit year.
pub const MYSQL_TYPE_YEAR: u8 = 13;
/// Legacy date.
pub const MYSQL_TYPE_NEWDATE: u8 = 14;
/// Variable length string.
pub const MYSQL_TYPE_VARCHAR: u8 = 15;
/// Bit field.
pub const MYSQL_TYPE_BIT: u8 = 16;
/// JSON document.
pub const MYSQL_TYPE_JSON: u8 = 245;
/// Binary decimal.
pub const MYSQL_TYPE_NEWDECIMAL: u8 = 246;
/// Enumeration member.
pub const MYSQL_TYPE_ENUM: u8 = 247;
/// Set member.
pub const MYSQL_TYPE_SET: u8 = 248;
/// Tiny binary large object.
pub const MYSQL_TYPE_TINY_BLOB: u8 = 249;
/// Medium binary large object.
pub const MYSQL_TYPE_MEDIUM_BLOB: u8 = 250;
/// Long binary large object.
pub const MYSQL_TYPE_LONG_BLOB: u8 = 251;
/// Binary large object.
pub const MYSQL_TYPE_BLOB: u8 = 252;
/// Variable length string, alias of [`MYSQL_TYPE_VARCHAR`].
pub const MYSQL_TYPE_VAR_STRING: u8 = 253;
/// Fixed length string.
pub const MYSQL_TYPE_STRING: u8 = 254;
/// Geometry value.
pub const MYSQL_TYPE_GEOMETRY: u8 = 255;

/// Parameter type flag marking an unsigned integer.
pub const PARAM_UNSIGNED: u8 = 0x80;

/// Whether a parameter type entry declares an unsigned value.
#[must_use]
pub const fn param_is_unsigned(flag: u8) -> bool {
  flag & PARAM_UNSIGNED != 0
}

/// Whether the type carries a length-encoded byte string.
#[must_use]
pub const fn is_string_type(code: u8) -> bool {
  matches!(
    code,
    MYSQL_TYPE_DECIMAL
      | MYSQL_TYPE_NEWDECIMAL
      | MYSQL_TYPE_VARCHAR
      | MYSQL_TYPE_VAR_STRING
      | MYSQL_TYPE_STRING
      | MYSQL_TYPE_ENUM
      | MYSQL_TYPE_SET
      | MYSQL_TYPE_TINY_BLOB
      | MYSQL_TYPE_MEDIUM_BLOB
      | MYSQL_TYPE_LONG_BLOB
      | MYSQL_TYPE_BLOB
      | MYSQL_TYPE_JSON
      | MYSQL_TYPE_BIT
      | MYSQL_TYPE_GEOMETRY
  )
}

/// Whether the type is a fixed-width integer.
#[must_use]
pub const fn is_integer_type(code: u8) -> bool {
  matches!(
    code,
    MYSQL_TYPE_TINY
      | MYSQL_TYPE_SHORT
      | MYSQL_TYPE_LONG
      | MYSQL_TYPE_INT24
      | MYSQL_TYPE_LONGLONG
      | MYSQL_TYPE_YEAR
  )
}

/// Whether the type is a binary date or time value.
#[must_use]
pub const fn is_temporal_type(code: u8) -> bool {
  matches!(
    code,
    MYSQL_TYPE_TIMESTAMP | MYSQL_TYPE_DATE | MYSQL_TYPE_TIME | MYSQL_TYPE_DATETIME
  )
}
