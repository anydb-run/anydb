use alloc::vec::Vec;

use crate::error::{Error, Result};

/// Maximum length of a single `<character-string>` segment in DNS wire format.
const MAX_CHUNK_LEN: usize = u8::MAX as usize;

/// Encodes arbitrary TXT bytes as length-prefixed character strings (each <= 255 bytes).
///
/// Empty input encodes as a single zero-length segment `[0]`.
pub fn encode_txt(data: &[u8], out: &mut Vec<u8>) -> Result<()> {
  let start_len = out.len();
  if data.is_empty() {
    out.push(0);
    return Ok(());
  }

  let chunk_count = data.len().div_ceil(MAX_CHUNK_LEN);
  let wire_len = data
    .len()
    .checked_add(chunk_count)
    .ok_or(Error::RDataTooLong)?;
  if wire_len > u16::MAX as usize {
    return Err(Error::RDataTooLong);
  }

  out.reserve(wire_len);
  for chunk in data.chunks(MAX_CHUNK_LEN) {
    out.push(chunk.len() as u8);
    out.extend_from_slice(chunk);
  }
  debug_assert_eq!(out.len() - start_len, wire_len);
  Ok(())
}

/// Decodes one or more `<character-string>` segments from TXT RDATA and concatenates them.
pub fn decode_txt(raw: &[u8]) -> Result<Vec<u8>> {
  if raw.is_empty() {
    return Err(Error::InvalidTxt);
  }

  let mut out = Vec::with_capacity(raw.len());
  let mut pos: usize = 0;
  while pos < raw.len() {
    let len = raw[pos] as usize;
    pos += 1;
    let end = pos.checked_add(len).ok_or(Error::Truncated)?;
    let chunk = raw.get(pos..end).ok_or(Error::Truncated)?;
    out.extend_from_slice(chunk);
    pos = end;
  }
  Ok(out)
}

/// Encodes a single `<character-string>` (length byte followed by up to 255 bytes).
pub(crate) fn encode_char_str(data: &[u8], out: &mut Vec<u8>) -> Result<()> {
  if data.len() > MAX_CHUNK_LEN {
    return Err(Error::InvalidCharString);
  }
  out.push(data.len() as u8);
  out.extend_from_slice(data);
  Ok(())
}

/// Decodes a single `<character-string>` within `raw[pos..end]`, returning `(slice, next_pos)`.
pub(crate) fn decode_char_str(raw: &[u8], pos: usize, end: usize) -> Result<(&[u8], usize)> {
  if pos >= end {
    return Err(Error::Truncated);
  }
  let len = raw[pos] as usize;
  let start = pos + 1;
  let next = start.checked_add(len).ok_or(Error::Truncated)?;
  if next > end {
    return Err(Error::Truncated);
  }
  Ok((&raw[start..next], next))
}
