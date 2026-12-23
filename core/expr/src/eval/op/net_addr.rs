//! PostgreSQL `macaddr`, `macaddr8`, and `pg_lsn` text parsing and casting helpers.

use core::{fmt::Write, str::from_utf8};

use anydb_base::{Datum, SqlType};

use super::super::EvalCtx;
use crate::error::{CastPairData, Error, InvalidTextData, Result};

use super::type_name;

fn invalid_text(ty: &'static str, raw: &str) -> Error {
  Error::InvalidText(Box::new(InvalidTextData {
    ty,
    value: String::from(raw.trim()),
  }))
}

fn decode_hex_pair(pair: &[u8]) -> Option<u8> {
  if pair.len() != 2 || !pair[0].is_ascii_hexdigit() || !pair[1].is_ascii_hexdigit() {
    return None;
  }
  let s = from_utf8(pair).ok()?;
  u8::from_str_radix(s, 16).ok()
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

fn format_mac(bytes: &[u8]) -> String {
  let mut out = String::with_capacity(bytes.len() * 3);
  for (idx, b) in bytes.iter().enumerate() {
    if idx > 0 {
      out.push(':');
    }
    let _ = write!(&mut out, "{b:02x}");
  }
  out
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

/// Casts a datum to `macaddr` (6-byte IEEE 802 MAC address stored in canonical lowercase text).
pub(crate) fn cast_to_macaddr<'a>(
  value: Datum<'a>,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  let Datum::Text(raw) = value else {
    return Err(Error::InvalidCast(Box::new(CastPairData {
      from: type_name(value),
      to: SqlType::MacAddr.name(),
    })));
  };
  let mac = parse_mac6(raw).ok_or_else(|| invalid_text("macaddr", raw))?;
  Ok(Datum::Text(ctx.alloc_text_owned(format_mac(&mac))))
}

/// Casts a datum to `macaddr8` (8-byte EUI-64 address stored in canonical lowercase text).
pub(crate) fn cast_to_macaddr8<'a>(
  value: Datum<'a>,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  let Datum::Text(raw) = value else {
    return Err(Error::InvalidCast(Box::new(CastPairData {
      from: type_name(value),
      to: SqlType::MacAddr8.name(),
    })));
  };
  let mac = parse_mac8(raw).ok_or_else(|| invalid_text("macaddr8", raw))?;
  Ok(Datum::Text(ctx.alloc_text_owned(format_mac(&mac))))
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
