//! Word-at-a-time (SWAR) byte and CRLF scanning helpers.

const LO_BYTES: u64 = 0x0101_0101_0101_0101;
const HI_BYTES: u64 = 0x8080_8080_8080_8080;
const CR_MASK: u64 = (b'\r' as u64).wrapping_mul(LO_BYTES);
const LF_MASK: u64 = (b'\n' as u64).wrapping_mul(LO_BYTES);

#[inline]
fn first_zero_byte_idx(word: u64) -> Option<usize> {
  let hits = word.wrapping_sub(LO_BYTES) & !word & HI_BYTES;
  if hits == 0 {
    None
  } else {
    Some(usize::from(hits.trailing_zeros().to_le_bytes()[0] >> 3))
  }
}

/// Returns the index of the first occurrence of `needle` in `raw`.
#[inline]
#[must_use]
pub fn find_byte(raw: &[u8], needle: u8) -> Option<usize> {
  let mask = u64::from(needle).wrapping_mul(LO_BYTES);
  let mut offset = 0_usize;
  let (chunks, tail) = raw.as_chunks::<8>();
  for chunk in chunks {
    let word = u64::from_le_bytes(*chunk) ^ mask;
    if let Some(in_word) = first_zero_byte_idx(word) {
      return Some(offset + in_word);
    }
    offset += 8;
  }
  for (idx, &byte) in tail.iter().enumerate() {
    if byte == needle {
      return Some(offset + idx);
    }
  }
  None
}

/// Returns the index of the first `b'\r'` or `b'\n'` in `raw`.
#[inline]
#[must_use]
pub fn find_cr_or_lf(raw: &[u8]) -> Option<usize> {
  let mut offset = 0_usize;
  let (chunks, tail) = raw.as_chunks::<8>();
  for chunk in chunks {
    let word = u64::from_le_bytes(*chunk);
    let cr_word = word ^ CR_MASK;
    let lf_word = word ^ LF_MASK;
    let cr_hits = cr_word.wrapping_sub(LO_BYTES) & !cr_word & HI_BYTES;
    let lf_hits = lf_word.wrapping_sub(LO_BYTES) & !lf_word & HI_BYTES;
    let hits = cr_hits | lf_hits;
    if hits != 0 {
      let in_word = usize::from(hits.trailing_zeros().to_le_bytes()[0] >> 3);
      return Some(offset + in_word);
    }
    offset += 8;
  }
  for (idx, &byte) in tail.iter().enumerate() {
    if byte == b'\r' || byte == b'\n' {
      return Some(offset + idx);
    }
  }
  None
}

/// Returns the byte offset of the first `b"\r\n"` pair in `raw`.
#[inline]
#[must_use]
pub fn find_crlf(raw: &[u8]) -> Option<usize> {
  let mut pos = 1_usize;
  while pos < raw.len() {
    let rel = find_byte(&raw[pos..], b'\n')?;
    let lf = pos + rel;
    if raw[lf - 1] == b'\r' {
      return Some(lf - 1);
    }
    pos = lf + 1;
  }
  None
}
