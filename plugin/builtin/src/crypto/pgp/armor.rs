//! ASCII armor (RFC 4880 §6.2) behind `armor`, `dearmor` and
//! `pgp_armor_headers`, byte-compatible with `pgp-armor.c`.

use core::str;

use super::super::error::CryptoErr;

const ARMOR_BEGIN: &str = "-----BEGIN PGP MESSAGE-----\n";
const ARMOR_END: &str = "\n-----END PGP MESSAGE-----\n";

/// RFC 2440 CRC-24 checksum.
fn crc24(data: &[u8]) -> u32 {
  let mut crc = 0x00b7_04ce_u32;
  for &byte in data {
    crc ^= u32::from(byte) << 16;
    for _ in 0..8 {
      crc <<= 1;
      if crc & 0x0100_0000 != 0 {
        crc ^= 0x0186_4cfb;
      }
    }
  }
  crc & 0xff_ffff
}

/// Armors binary PGP data with `key: value` headers.
pub(super) fn armor(data: &[u8], header_li: &[(&str, &str)]) -> String {
  let mut out = String::with_capacity(data.len().div_ceil(57) * 77 + 64);
  out.push_str(ARMOR_BEGIN);
  for (key, value) in header_li {
    out.push_str(key);
    out.push_str(": ");
    out.push_str(value);
    out.push('\n');
  }
  out.push('\n');
  let body_start = out.len();
  byte_b64::append_folded(data, &mut out, 76, 76, "\n");
  if out.len() > body_start {
    out.push('\n');
  }
  let crc = crc24(data);
  let crc_bytes = crc.to_be_bytes();
  out.push('=');
  byte_b64::append(&crc_bytes[1..], &mut out);
  out.push_str(ARMOR_END);
  out
}

/// Locates the `-----BEGIN`/`-----END` line that starts at a line break
/// from `from`, returning the offsets of the line start and of the byte just
/// past its line break.
fn find_header(data: &[u8], from: usize, sep: &[u8]) -> Option<(usize, usize)> {
  let mut pos = from;
  loop {
    let at = pos
      + data[pos..]
        .windows(sep.len())
        .position(|window| window == sep)?;
    if at != from && data[at - 1] != b'\n' {
      pos = at + sep.len();
      continue;
    }
    // Any printable text may follow, but no line break before the closing dashes.
    let mut end = at + sep.len();
    while end < data.len() && data[end] >= b' ' && data[end] != b'-' {
      end += 1;
    }
    if data.get(end..end + 5)? != &sep[..5] {
      return None;
    }
    end += 5;
    return match data.get(end) {
      None => Some((at, end)),
      Some(b'\n') => Some((at, end + 1)),
      Some(b'\r') => Some((at, end + 1 + usize::from(data.get(end + 1) == Some(&b'\n')))),
      Some(_) => None,
    };
  }
}

/// Splits armored text into the offsets just past its `-----BEGIN` line, of
/// the empty line ending the headers and of its `-----END` line.
fn split_armor(data: &[u8]) -> Result<(usize, usize, usize), CryptoErr> {
  let corrupt = CryptoErr::CorruptArmor;
  let (_, mut pos) = find_header(data, 0, b"-----BEGIN").ok_or(corrupt)?;
  let header_end = pos;
  let (end, _) = find_header(data, pos, b"-----END").ok_or(corrupt)?;
  while pos < end && !matches!(data[pos], b'\n' | b'\r') {
    // Skip one comment or header line.
    let nl = data[pos..end]
      .iter()
      .position(|&byte| byte == b'\n')
      .ok_or(corrupt)?;
    pos += nl + 1;
  }
  Ok((header_end, pos, end))
}

/// Decodes armored text into its binary payload, verifying the CRC-24.
pub(super) fn dearmor(text: &str) -> Result<Vec<u8>, CryptoErr> {
  let data = text.as_bytes();
  let (_, body_start, end) = split_armor(data)?;
  let body = &data[body_start..end];
  // The CRC-24 follows the last `=` of the body.
  let corrupt = CryptoErr::CorruptArmor;
  let crc_at = body.iter().rposition(|&byte| byte == b'=').ok_or(corrupt)?;
  let payload = byte_b64::decode_fws(&body[..crc_at]).map_err(|_| corrupt)?;
  let crc = byte_b64::decode_fws(&body[crc_at + 1..]).map_err(|_| corrupt)?;
  let expected = crc24(&payload).to_be_bytes();
  if crc.as_slice() != &expected[1..] {
    return Err(corrupt);
  }
  Ok(payload)
}

/// Lists every `key: value` header of armored text.
pub(super) fn armor_headers(text: &str) -> Result<Vec<(String, String)>, CryptoErr> {
  let data = text.as_bytes();
  let (header_start, blank, _) = split_armor(data)?;
  let region = &data[header_start..blank];
  let Some(region) = region
    .strip_suffix(b"\n")
    .filter(|region| !region.is_empty())
  else {
    return Ok(Vec::new());
  };
  region
    .split(|&byte| byte == b'\n')
    .map(|line| {
      let line = str::from_utf8(line).map_err(|_| CryptoErr::CorruptArmor)?;
      let (key, value) = line
        .trim_end_matches('\r')
        .split_once(": ")
        .ok_or(CryptoErr::CorruptArmor)?;
      Ok((key.to_owned(), value.to_owned()))
    })
    .collect()
}
