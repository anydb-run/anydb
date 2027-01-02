//! PostgreSQL SPI text formatting for [`OwnedDatum`].

use core::{fmt::Write as _, result::Result as StdResult};
use std::net::{Ipv4Addr, Ipv6Addr};

use anydb_base::{
  MICRO_PER_DAY, SqlInterval as BaseInterval, write_date, write_mac, write_time, write_time_tz,
  write_timestamp,
};
use anydb_plugin_core::try_jsonb_to_string;
use anydb_spi_type::{InetAddr, OwnedDatum, SqlType};

use crate::error::AbiError;

/// Formats one SPI column [`OwnedDatum`] into PostgreSQL text (`None` for `NULL`),
/// propagating binary JSONB decoding errors or unsupported type errors to the caller.
pub fn datum_to_spi_text(val: &OwnedDatum) -> StdResult<Option<String>, AbiError> {
  Ok(Some(match val {
    OwnedDatum::Null => return Ok(None),
    OwnedDatum::Bool(b) => String::from(if *b { "t" } else { "f" }),
    OwnedDatum::Int1(n) => n.to_string(),
    OwnedDatum::Uint1(n) => n.to_string(),
    OwnedDatum::Int2(n) => n.to_string(),
    OwnedDatum::Uint2(n) => n.to_string(),
    OwnedDatum::Int4(n) => n.to_string(),
    OwnedDatum::Uint4(n) | OwnedDatum::Oid(n) => n.to_string(),
    OwnedDatum::Int8(n) => n.to_string(),
    OwnedDatum::Uint8(n) => n.to_string(),
    OwnedDatum::Int128(n) => n.to_string(),
    OwnedDatum::Uint128(n) => n.to_string(),
    OwnedDatum::Float4(f) => f.to_string(),
    OwnedDatum::Float8(f) => f.to_string(),
    OwnedDatum::Text(s) => s.to_string(),
    OwnedDatum::Bytea(b) => pg_bytea::encode(b.as_ref()),
    OwnedDatum::Jsonb(doc) => try_jsonb_to_string(doc.as_view())?,
    OwnedDatum::Uuid(uuid) => format_spi_uuid(&uuid.0),
    OwnedDatum::Date(day) => {
      let mut out = String::new();
      write_date(&mut out, *day)
        .map_err(|_| AbiError::UnsupportedType(String::from("date out of range")))?;
      out
    }
    OwnedDatum::Time(micro) => {
      let mut out = String::new();
      let norm = micro.rem_euclid(MICRO_PER_DAY);
      write_time(&mut out, norm)
        .map_err(|_| AbiError::UnsupportedType(String::from("time format failed")))?;
      out
    }
    OwnedDatum::TimeTz(micro, offset) => {
      let mut out = String::new();
      let norm = micro.rem_euclid(MICRO_PER_DAY);
      write_time_tz(&mut out, norm, *offset)
        .map_err(|_| AbiError::UnsupportedType(String::from("timetz format failed")))?;
      out
    }
    OwnedDatum::Timestamp(micro) => {
      let mut out = String::new();
      write_timestamp(&mut out, *micro)
        .map_err(|_| AbiError::UnsupportedType(String::from("timestamp out of range")))?;
      out
    }
    OwnedDatum::Interval(iv) => BaseInterval {
      month: iv.month,
      day: iv.day,
      micro: iv.micro,
    }
    .to_string(),
    OwnedDatum::Inet(inet) => format_spi_inet(*inet),
    OwnedDatum::Vector(vec_li) => {
      let mut out = String::with_capacity(vec_li.len().saturating_mul(4).saturating_add(2));
      out.push('[');
      for (idx, v) in vec_li.iter().enumerate() {
        if idx > 0 {
          out.push(',');
        }
        if write!(&mut out, "{v}").is_err() {
          return Err(AbiError::UnsupportedType(String::from(
            "vector format failed",
          )));
        }
      }
      out.push(']');
      out
    }
    OwnedDatum::MacAddr(bytes) => {
      let mut out = String::new();
      if write_mac(&mut out, bytes).is_err() {
        return Err(AbiError::UnsupportedType(String::from(
          "macaddr format failed",
        )));
      }
      out
    }
    OwnedDatum::MacAddr8(bytes) => {
      let mut out = String::new();
      if write_mac(&mut out, bytes).is_err() {
        return Err(AbiError::UnsupportedType(String::from(
          "macaddr8 format failed",
        )));
      }
      out
    }
    OwnedDatum::Hash16(hash) => pg_bytea::encode(hash.as_slice()),
    OwnedDatum::Hash32(hash) => pg_bytea::encode(hash.as_slice()),
    OwnedDatum::Bit(bit) => {
      let mut out = String::new();
      if bit.as_view().write_text(&mut out).is_err() {
        return Err(AbiError::UnsupportedType(String::from("bit format failed")));
      }
      out
    }
    OwnedDatum::TsVector(value) => pg_bytea::encode(value.as_bytes()),
    OwnedDatum::TsQuery(value) => pg_bytea::encode(value.as_bytes()),
    OwnedDatum::Numeric(_) | OwnedDatum::Array(_) => {
      return Err(AbiError::UnsupportedType(format!(
        "SPI_getvalue: unsupported {} value without type formatter",
        val.as_datum().sql_type().map_or("unknown", SqlType::name)
      )));
    }
  }))
}

fn format_spi_uuid(bytes: &[u8; 16]) -> String {
  let mut out = String::with_capacity(36);
  for (idx, byte) in bytes.iter().enumerate() {
    if matches!(idx, 4 | 6 | 8 | 10) {
      out.push('-');
    }
    // reason: writing hex bytes into `String` is infallible.
    let _ = write!(&mut out, "{byte:02x}");
  }
  out
}

fn format_spi_inet(inet: InetAddr) -> String {
  match inet {
    InetAddr::V4 { addr, prefix } => format!("{}/{prefix}", Ipv4Addr::from(addr)),
    InetAddr::V6 { addr, prefix } => format!("{}/{prefix}", Ipv6Addr::from(addr)),
  }
}
