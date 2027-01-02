//! Bijective, prefix-free, order-preserving 8B/9B grouped byte encoding.
//!
//! Bounds worst-case payload expansion on zero-dense inputs (such as zero
//! vectors, bit strings, or big-endian zero-padded integers) to `<= 12.5% + 9B`
//! instead of the `100%` blowup of per-byte `0x00 -> 0x00 0xFF` escaping.
//!
//! Ascending format:
//! - Input is split into 8-byte groups; the final group is padded with `0x00`
//!   (if `len % 8 == 0`, an empty trailing 8-byte zero group is appended).
//! - Each 8-byte group is followed by `marker = 0xFF - pad_count` (`247..=255`).
//!
//! Descending format is the exact bitwise complement (`^ 0xFF`).

use alloc::vec::Vec;

use crate::{error::Error, sink::KeySink};

const GROUP_SIZE: usize = 8;
const STRIDE: usize = GROUP_SIZE + 1;
const ASC_MARKER_FULL: u8 = 0xFF;
const DESC_MARKER_FULL: u8 = 0x00;

/// Returns the exact encoded byte length of `encode_bytes_grouped` for `raw_len` input bytes.
#[inline]
#[must_use]
pub const fn encoded_bytes_grouped_len(raw_len: usize) -> usize {
  (raw_len / GROUP_SIZE + 1) * STRIDE
}

/// Streaming single-pass 8B/9B grouped encoder writing directly into a [`KeySink`].
#[derive(Debug)]
pub struct GroupedBytesEncoder<'a, S: KeySink> {
  out: &'a mut S,
  buf: [u8; GROUP_SIZE],
  buf_len: usize,
  desc: bool,
}

impl<'a, S: KeySink> GroupedBytesEncoder<'a, S> {
  /// Starts an ascending streaming grouped encoder.
  #[inline]
  pub fn new(out: &'a mut S) -> Self {
    Self {
      out,
      buf: [0_u8; GROUP_SIZE],
      buf_len: 0,
      desc: false,
    }
  }

  /// Starts a descending streaming grouped encoder.
  #[inline]
  pub fn new_desc(out: &'a mut S) -> Self {
    Self {
      out,
      buf: [0_u8; GROUP_SIZE],
      buf_len: 0,
      desc: true,
    }
  }

  #[inline]
  fn emit_full(&mut self, group: &[u8; GROUP_SIZE]) {
    if self.desc {
      let inv = group.map(|b| !b);
      self.out.extend_from_slice(&inv);
      self.out.push(DESC_MARKER_FULL);
    } else {
      self.out.extend_from_slice(group);
      self.out.push(ASC_MARKER_FULL);
    }
  }

  /// Feeds arbitrary-length bytes in a single pass.
  pub fn write(&mut self, mut src: &[u8]) {
    if src.is_empty() {
      return;
    }
    if self.buf_len > 0 {
      let take = (GROUP_SIZE - self.buf_len).min(src.len());
      self.buf[self.buf_len..self.buf_len + take].copy_from_slice(&src[..take]);
      self.buf_len += take;
      src = &src[take..];
      if self.buf_len == GROUP_SIZE {
        let full = self.buf;
        self.buf_len = 0;
        self.emit_full(&full);
      }
    }
    let (chunks, rem) = src.as_chunks::<GROUP_SIZE>();
    for chunk in chunks {
      self.emit_full(chunk);
    }
    if !rem.is_empty() {
      self.buf[..rem.len()].copy_from_slice(rem);
      self.buf_len = rem.len();
    }
  }

  /// Flushes the final padded group and marker byte, completing the frame.
  pub fn finish(self) {
    let pad_count = (GROUP_SIZE - self.buf_len) as u8;
    let mut group = [0_u8; GROUP_SIZE];
    group[..self.buf_len].copy_from_slice(&self.buf[..self.buf_len]);
    if self.desc {
      let inv = group.map(|b| !b);
      self.out.extend_from_slice(&inv);
      self.out.push(pad_count);
    } else {
      self.out.extend_from_slice(&group);
      self.out.push(ASC_MARKER_FULL - pad_count);
    }
  }
}

/// Appends a terminated, prefix-free, ascending 8B/9B grouped encoding of `src`.
pub fn encode_bytes_grouped(src: &[u8], out: &mut impl KeySink) {
  out.reserve(encoded_bytes_grouped_len(src.len()));
  let mut enc = GroupedBytesEncoder::new(out);
  enc.write(src);
  enc.finish();
}

/// Appends a terminated, prefix-free, descending 8B/9B grouped encoding of `src`.
pub fn encode_bytes_grouped_desc(src: &[u8], out: &mut impl KeySink) {
  out.reserve(encoded_bytes_grouped_len(src.len()));
  let mut enc = GroupedBytesEncoder::new_desc(out);
  enc.write(src);
  enc.finish();
}

#[inline]
fn decode_grouped_impl(
  raw: &[u8],
  desc: bool,
  mut out: Option<&mut Vec<u8>>,
) -> Result<(usize, usize), Error> {
  let mut offset = 0_usize;
  let mut decoded_len = 0_usize;
  loop {
    let chunk = raw.get(offset..offset + STRIDE).ok_or(Error::Truncated)?;
    let marker = chunk[GROUP_SIZE];
    let pad_count = if desc {
      marker
    } else {
      ASC_MARKER_FULL - marker
    };
    if pad_count as usize > GROUP_SIZE {
      return Err(Error::InvalidEscape);
    }
    let real_len = GROUP_SIZE - usize::from(pad_count);
    let expected_pad = if desc { 0xFF } else { 0x00 };
    if chunk[real_len..GROUP_SIZE]
      .iter()
      .any(|&b| b != expected_pad)
    {
      return Err(Error::InvalidEscape);
    }
    if let Some(dst) = out.as_deref_mut() {
      if desc {
        for &b in &chunk[..real_len] {
          dst.push(!b);
        }
      } else {
        dst.extend_from_slice(&chunk[..real_len]);
      }
    }
    decoded_len = decoded_len.checked_add(real_len).ok_or(Error::Truncated)?;
    offset += STRIDE;
    if pad_count != 0 {
      return Ok((decoded_len, offset));
    }
  }
}

/// Validates one ascending 8B/9B grouped byte frame without allocating, returning `(decoded_len, consumed)`.
pub fn scan_bytes_grouped_len(raw: &[u8]) -> Result<(usize, usize), Error> {
  decode_grouped_impl(raw, false, None)
}

/// Strictly decodes one ascending 8B/9B grouped byte field into `out`, clearing `out` first.
pub fn decode_bytes_grouped_into(raw: &[u8], out: &mut Vec<u8>) -> Result<usize, Error> {
  out.clear();
  match decode_grouped_impl(raw, false, Some(out)) {
    Ok((_, consumed)) => Ok(consumed),
    Err(err) => {
      out.clear();
      Err(err)
    }
  }
}

/// Strictly decodes one ascending 8B/9B grouped byte field, returning `(bytes, consumed)`.
pub fn decode_bytes_grouped(raw: &[u8]) -> Result<(Vec<u8>, usize), Error> {
  let mut out = Vec::new();
  let consumed = decode_bytes_grouped_into(raw, &mut out)?;
  Ok((out, consumed))
}

/// Strictly decodes one descending 8B/9B grouped byte field into `out`, clearing `out` first.
pub fn decode_bytes_grouped_desc_into(raw: &[u8], out: &mut Vec<u8>) -> Result<usize, Error> {
  out.clear();
  match decode_grouped_impl(raw, true, Some(out)) {
    Ok((_, consumed)) => Ok(consumed),
    Err(err) => {
      out.clear();
      Err(err)
    }
  }
}

/// Strictly decodes one descending 8B/9B grouped byte field, returning `(bytes, consumed)`.
pub fn decode_bytes_grouped_desc(raw: &[u8]) -> Result<(Vec<u8>, usize), Error> {
  let mut out = Vec::new();
  let consumed = decode_bytes_grouped_desc_into(raw, &mut out)?;
  Ok((out, consumed))
}
