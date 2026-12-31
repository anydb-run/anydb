//! Scalar text parsing helpers for coercions that canonicalize input.

use core::str::FromStr;

use anydb_base::{OwnedDatum, OwnedTsQuery, OwnedTsVector, PgDiag, SqlDecimal};
use anydb_pg_err::SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE;
use anydb_pg_proto::{PgResult, pg_error};
use anydb_spi_type::SqlType;
use fts_kernel::{TsQuery, TsVector};
use zmij::Buffer as ZmijBuffer;

/// Syntax diagnostic reporting the target SQL type name instead of column name.
pub(super) fn syntax_err(sqlstate: &'static str, ty_name: &str, raw: &str) -> Box<PgDiag> {
  pg_error(
    sqlstate,
    format!("invalid input syntax for type {ty_name}: \"{raw}\""),
  )
}

/// Range diagnostic for an out-of-range register or transaction id.
pub(super) fn reg_range_error(ty: SqlType) -> Box<PgDiag> {
  pg_error(
    SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE,
    format!("value is out of range for type {}", ty.name()),
  )
}

/// Converts one finite float into a numeric, rejecting non-finite values.
pub(super) fn numeric_from_float(value: f64) -> PgResult<OwnedDatum> {
  let mut buf = ZmijBuffer::new();
  match SqlDecimal::from_str(buf.format(value)) {
    Ok(numeric) => Ok(OwnedDatum::Numeric(numeric)),
    Err(_) => Err(pg_error(
      SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE,
      format!("numeric value {value} is out of range"),
    )),
  }
}

/// Validates and parses `macaddr`, `macaddr8`, `tsvector` and `tsquery` text inputs
/// into their compact binary datums.
pub(super) fn coerce_mac_or_ts(ty: SqlType, raw: &str) -> PgResult<OwnedDatum> {
  let datum = match ty {
    SqlType::MacAddr => parse_mac::<6>(raw).map(OwnedDatum::MacAddr),
    SqlType::MacAddr8 => parse_mac::<8>(raw)
      .or_else(|| parse_mac::<6>(raw).map(|[a, b, c, d, e, f]| [a, b, c, 0xff, 0xfe, d, e, f]))
      .map(OwnedDatum::MacAddr8),
    SqlType::TsVector => TsVector::parse(raw)
      .ok()
      .and_then(|vec| vec.encode().ok())
      .and_then(|bytes| OwnedTsVector::from_wire(bytes.into_boxed_slice()).ok())
      .map(OwnedDatum::TsVector),
    SqlType::TsQuery => TsQuery::parse(raw)
      .ok()
      .map(|query| query.encode())
      .and_then(|bytes| OwnedTsQuery::from_wire(bytes.into_boxed_slice()).ok())
      .map(OwnedDatum::TsQuery),
    _ => None,
  };
  datum.ok_or_else(|| syntax_err("22P02", ty.name(), raw))
}

/// Parses one PostgreSQL MAC-48 (`N = 6`) or EUI-64 (`N = 8`) address literal.
fn parse_mac<const N: usize>(raw: &str) -> Option<[u8; N]> {
  let s = raw.trim_ascii().as_bytes();
  let sep = s.iter().copied().find(|b| matches!(b, b':' | b'-' | b'.'));
  if let Some(sep) = sep {
    let first = s.split(|b| *b == sep).next()?.len();
    let ok = match sep {
      b':' => first == 2 || first == N,
      b'-' => first == 2 || first == 4 || first == N,
      b'.' => first == 4,
      _ => false,
    };
    if !ok || !s.split(|b| *b == sep).all(|part| part.len() == first) {
      return None;
    }
  }
  let mut out = [0_u8; N];
  let mut hex = s.iter().copied().filter(|b| Some(*b) != sep);
  for byte in &mut out {
    let hi = u8::try_from(char::from(hex.next()?).to_digit(16)?).ok()?;
    let lo = u8::try_from(char::from(hex.next()?).to_digit(16)?).ok()?;
    *byte = (hi << 4) | lo;
  }
  hex.next().is_none().then_some(out)
}
