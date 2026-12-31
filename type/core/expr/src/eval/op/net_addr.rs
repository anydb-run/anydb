//! PostgreSQL `macaddr`, `macaddr8`, and `pg_lsn` text parsing and casting helpers.

use anydb_base::Datum;
use anydb_spi_type::SqlType;

use super::type_name;
use crate::{
  error::{CastPairData, Error, InvalidTextData, Result},
  ir::BinaryOp,
};

fn invalid_text(ty: &'static str, raw: &str) -> Error {
  Error::InvalidText(Box::new(InvalidTextData {
    ty,
    value: String::from(raw.trim()),
  }))
}

fn decode_hex_pair(pair: &[u8]) -> Option<u8> {
  let &[a, b] = pair else {
    return None;
  };
  let hi = pg_bytea::hex_digit(a)?;
  let lo = pg_bytea::hex_digit(b)?;
  Some((hi << 4) | lo)
}

fn parse_separated_hex<const N: usize>(
  bytes: &[u8],
  group_len: usize,
  allowed_seps: &[u8],
) -> Option<[u8; N]> {
  let hex_len = N * 2;
  if !hex_len.is_multiple_of(group_len) {
    return None;
  }
  let groups = hex_len / group_len;
  let expected_len = hex_len + groups.saturating_sub(1);
  if bytes.len() != expected_len {
    return None;
  }

  let mut sep: Option<u8> = None;
  let mut hex = [0_u8; 16];
  if hex_len > hex.len() {
    return None;
  }
  let mut pos = 0_usize;
  let mut hpos = 0_usize;
  for g in 0..groups {
    for _ in 0..group_len {
      let b = *bytes.get(pos)?;
      if !b.is_ascii_hexdigit() {
        return None;
      }
      hex[hpos] = b;
      pos += 1;
      hpos += 1;
    }
    if g + 1 < groups {
      let s = *bytes.get(pos)?;
      if !allowed_seps.contains(&s) {
        return None;
      }
      match sep {
        Some(prev) if prev != s => return None,
        None => sep = Some(s),
        _ => {}
      }
      pos += 1;
    }
  }

  let mut out = [0_u8; N];
  for (idx, dst) in out.iter_mut().enumerate() {
    *dst = decode_hex_pair(&hex[idx * 2..idx * 2 + 2])?;
  }
  Some(out)
}

fn parse_mac6(raw: &str) -> Option<[u8; 6]> {
  let b = raw.trim().as_bytes();
  parse_separated_hex::<6>(b, 2, b":-")
    .or_else(|| parse_separated_hex::<6>(b, 4, b".-:"))
    .or_else(|| parse_separated_hex::<6>(b, 6, b"-:"))
    .or_else(|| parse_separated_hex::<6>(b, 12, b""))
}

fn parse_mac8(raw: &str) -> Option<[u8; 8]> {
  let b = raw.trim().as_bytes();
  if let Some(mac8) = parse_separated_hex::<8>(b, 2, b":-")
    .or_else(|| parse_separated_hex::<8>(b, 4, b".-:"))
    .or_else(|| parse_separated_hex::<8>(b, 8, b"-:"))
    .or_else(|| parse_separated_hex::<8>(b, 16, b""))
  {
    return Some(mac8);
  }
  let mac6 = parse_mac6(raw)?;
  Some([
    mac6[0], mac6[1], mac6[2], 0xff, 0xfe, mac6[3], mac6[4], mac6[5],
  ])
}

fn parse_pg_lsn_text(raw: &str) -> Option<u64> {
  let trimmed = raw.trim();
  let (hi_raw, lo_raw) = trimmed.split_once('/')?;
  if hi_raw.is_empty()
    || hi_raw.len() > 8
    || lo_raw.is_empty()
    || lo_raw.len() > 8
    || !hi_raw.bytes().all(|b| b.is_ascii_hexdigit())
    || !lo_raw.bytes().all(|b| b.is_ascii_hexdigit())
  {
    return None;
  }
  let hi = u32::from_str_radix(hi_raw, 16).ok()?;
  let lo = u32::from_str_radix(lo_raw, 16).ok()?;
  Some((u64::from(hi) << 32) | u64::from(lo))
}

/// Casts a datum to `macaddr` (6-byte IEEE 802 MAC address).
pub(crate) fn cast_to_macaddr(value: Datum<'_>) -> Result<Datum<'static>> {
  match value {
    Datum::MacAddr(mac) => Ok(Datum::MacAddr(mac)),
    Datum::MacAddr8(mac8) => {
      if mac8[3] != 0xff || mac8[4] != 0xfe {
        return Err(Error::NumericOutOfRange(
          "macaddr8 data out of range to convert to macaddr",
        ));
      }
      Ok(Datum::MacAddr([
        mac8[0], mac8[1], mac8[2], mac8[5], mac8[6], mac8[7],
      ]))
    }
    Datum::Text(raw) => parse_mac6(raw)
      .map(Datum::MacAddr)
      .ok_or_else(|| invalid_text("macaddr", raw)),
    other => Err(Error::InvalidCast(Box::new(CastPairData {
      from: type_name(other),
      to: SqlType::MacAddr.name(),
    }))),
  }
}

/// Casts a datum to `macaddr8` (8-byte EUI-64 address).
pub(crate) fn cast_to_macaddr8(value: Datum<'_>) -> Result<Datum<'static>> {
  match value {
    Datum::MacAddr8(mac) => Ok(Datum::MacAddr8(mac)),
    Datum::MacAddr(mac6) => Ok(Datum::MacAddr8([
      mac6[0], mac6[1], mac6[2], 0xff, 0xfe, mac6[3], mac6[4], mac6[5],
    ])),
    Datum::Text(raw) => parse_mac8(raw)
      .map(Datum::MacAddr8)
      .ok_or_else(|| invalid_text("macaddr8", raw)),
    other => Err(Error::InvalidCast(Box::new(CastPairData {
      from: type_name(other),
      to: SqlType::MacAddr8.name(),
    }))),
  }
}

/// Evaluates native bitwise `&` and `|` on `macaddr` / `macaddr8` operands.
pub(crate) fn mac_binary(
  op: BinaryOp,
  left: Datum<'_>,
  right: Datum<'_>,
) -> Result<Option<Datum<'static>>> {
  match (op, left, right) {
    (BinaryOp::BitAnd, Datum::MacAddr(l), Datum::MacAddr(r)) => {
      let mut out = [0_u8; 6];
      for idx in 0..6 {
        out[idx] = l[idx] & r[idx];
      }
      Ok(Some(Datum::MacAddr(out)))
    }
    (BinaryOp::BitOr, Datum::MacAddr(l), Datum::MacAddr(r)) => {
      let mut out = [0_u8; 6];
      for idx in 0..6 {
        out[idx] = l[idx] | r[idx];
      }
      Ok(Some(Datum::MacAddr(out)))
    }
    (BinaryOp::BitAnd, Datum::MacAddr8(l), Datum::MacAddr8(r)) => {
      let mut out = [0_u8; 8];
      for idx in 0..8 {
        out[idx] = l[idx] & r[idx];
      }
      Ok(Some(Datum::MacAddr8(out)))
    }
    (BinaryOp::BitOr, Datum::MacAddr8(l), Datum::MacAddr8(r)) => {
      let mut out = [0_u8; 8];
      for idx in 0..8 {
        out[idx] = l[idx] | r[idx];
      }
      Ok(Some(Datum::MacAddr8(out)))
    }
    _ => Ok(None),
  }
}

/// Casts a datum to `pg_lsn` (`X/Y` hexadecimal WAL location stored in `Datum::Uint8`).
pub(crate) fn cast_to_pg_lsn(value: Datum<'_>) -> Result<Datum<'static>> {
  match value {
    Datum::Uint8(lsn) => Ok(Datum::Uint8(lsn)),
    Datum::Text(raw) => parse_pg_lsn_text(raw)
      .map(Datum::Uint8)
      .ok_or_else(|| invalid_text("pg_lsn", raw)),
    other => Err(Error::InvalidCast(Box::new(CastPairData {
      from: type_name(other),
      to: SqlType::PgLsn.name(),
    }))),
  }
}
