//! Compact `bit` / `varbit` wire views and PostgreSQL ordering helpers.
//!
//! The wire layout is `[bit_cnt: canonical LEB128 var_u64] ||
//! [MSB-first packed ceil(bit_cnt / 8) bytes]`. Constructors reject
//! non-canonical varints, wrong payload lengths, and non-zero trailing
//! padding bits so every bit string has exactly one encoding.

use core::{cmp::Ordering, fmt, mem::size_of};

use crate::error::{TypeErr, TypeResult};

/// Maximum encoded byte length of a canonical unsigned 64-bit LEB128 varint.
const MAX_VARINT_LEN: usize = 10;

/// Splits a wire buffer into `(bit_cnt, header_len)`, validating canonical LEB128.
fn parse_header(raw: &[u8]) -> TypeResult<(u64, usize)> {
  let mut value = 0_u64;
  let mut shift = 0_u32;
  for idx in 0..MAX_VARINT_LEN {
    let byte = *raw.get(idx).ok_or(TypeErr::Truncated)?;
    if shift != 0 && byte == 0 {
      return Err(TypeErr::InvalidValue("non-canonical bit varint"));
    }
    if shift == 63 && byte > 1 {
      return Err(TypeErr::Overflow);
    }
    value |= u64::from(byte & 0x7f) << shift;
    if byte & 0x80 == 0 {
      return Ok((value, idx + 1));
    }
    shift += 7;
  }
  Err(TypeErr::Overflow)
}

/// Appends `value` as a canonical unsigned LEB128 varint.
fn push_var_u64(out: &mut Vec<u8>, mut value: u64) {
  while value > 0x7f {
    out.push(((value as u8) & 0x7f) | 0x80);
    value >>= 7;
  }
  out.push(value as u8);
}

/// Payload byte count required by `bit_cnt` bits.
#[inline]
fn payload_byte_len(bit_cnt: u64) -> TypeResult<usize> {
  usize::try_from(bit_cnt.div_ceil(8)).map_err(|_| TypeErr::Overflow)
}

/// Low-bit mask covering the unused padding bits of the last payload byte.
#[inline]
const fn trailing_pad_mask(bit_cnt: u64) -> u8 {
  let rem = (bit_cnt % 8) as u32;
  if rem == 0 { 0 } else { (1_u8 << (8 - rem)) - 1 }
}

/// Validates the unused trailing padding bits of the last payload byte.
#[inline]
fn validate_padding(bit_cnt: u64, packed: &[u8]) -> TypeResult<()> {
  let mask = trailing_pad_mask(bit_cnt);
  if mask == 0 {
    return Ok(());
  }
  let last = *packed.last().ok_or(TypeErr::Truncated)?;
  if last & mask != 0 {
    return Err(TypeErr::InvalidValue("non-zero trailing bit padding"));
  }
  Ok(())
}

/// Borrowed zero-copy view over a validated `bit` / `varbit` wire buffer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct BitRef<'a>(&'a [u8]);

impl<'a> BitRef<'a> {
  /// Validates `raw` and wraps it as a bit view.
  pub fn from_wire(raw: &'a [u8]) -> TypeResult<Self> {
    let (bit_cnt, head_len) = parse_header(raw)?;
    let byte_cnt = payload_byte_len(bit_cnt)?;
    let payload = raw.get(head_len..).ok_or(TypeErr::Truncated)?;
    if payload.len() < byte_cnt {
      return Err(TypeErr::Truncated);
    }
    if payload.len() > byte_cnt {
      return Err(TypeErr::InvalidLen(raw.len()));
    }
    validate_padding(bit_cnt, payload)?;
    Ok(Self(raw))
  }

  /// Borrows the raw wire bytes.
  #[inline]
  pub const fn as_bytes(self) -> &'a [u8] {
    self.0
  }

  /// Raw wire byte length.
  #[inline]
  pub const fn len(self) -> usize {
    self.0.len()
  }

  /// Whether the raw wire buffer is empty.
  #[inline]
  pub const fn is_empty(self) -> bool {
    self.0.is_empty()
  }

  /// Declared bit count from the wire header.
  #[inline]
  pub fn bit_len(&self) -> u64 {
    parse_header(self.0).map_or(0, |(bit_cnt, _)| bit_cnt)
  }

  /// Borrows the MSB-first packed payload bytes without the header.
  #[inline]
  pub fn payload(&self) -> &'a [u8] {
    match parse_header(self.0) {
      Ok((_, head_len)) => self.0.get(head_len..).unwrap_or(&[]),
      Err(_) => &[],
    }
  }

  /// Returns the bit at `idx`, counting from the most significant bit.
  #[inline]
  pub fn bit_at(&self, idx: u64) -> Option<bool> {
    if idx >= self.bit_len() {
      return None;
    }
    let byte_idx = usize::try_from(idx / 8).ok()?;
    let byte = *self.payload().get(byte_idx)?;
    let shift = 7 - (idx % 8) as u32;
    Some((byte >> shift) & 1 == 1)
  }

  /// Writes this bit string in PostgreSQL text (`'0'`/`'1'`) form without allocation.
  pub fn write_text(self, out: &mut impl fmt::Write) -> fmt::Result {
    let bit_cnt = self.bit_len();
    let payload = self.payload();
    for (idx, &byte) in payload.iter().enumerate() {
      let rem = bit_cnt.saturating_sub((idx as u64) * 8);
      let used = rem.min(8) as u32;
      for shift in (8 - used..8).rev() {
        let digit = if (byte & (1 << shift)) == 0 { '0' } else { '1' };
        out.write_char(digit)?;
      }
    }
    Ok(())
  }

  /// Compares two bit strings in PostgreSQL `bitcmp` order.
  ///
  /// Common bits compare MSB-first; when all common bits tie, the shorter
  /// bit string sorts first.
  pub fn cmp_pg(self, other: Self) -> Ordering {
    let left_len = self.bit_len();
    let right_len = other.bit_len();
    let common = left_len.min(right_len);
    let full = usize::try_from(common / 8).unwrap_or(usize::MAX);
    let left_payload = self.payload();
    let right_payload = other.payload();
    let left_full = left_payload.get(..full).unwrap_or(left_payload);
    let right_full = right_payload.get(..full).unwrap_or(right_payload);
    let ord = left_full.cmp(right_full);
    if ord != Ordering::Equal {
      return ord;
    }
    let tail = (common % 8) as u32;
    if tail != 0 {
      let shift = 8 - tail;
      let left_bits = left_payload.get(full).map_or(0, |byte| byte >> shift);
      let right_bits = right_payload.get(full).map_or(0, |byte| byte >> shift);
      let ord = left_bits.cmp(&right_bits);
      if ord != Ordering::Equal {
        return ord;
      }
    }
    left_len.cmp(&right_len)
  }

  /// Copies the wire bytes into an owned bit value.
  #[inline]
  pub fn to_owned_buf(self) -> OwnedBit {
    OwnedBit(self.0.into())
  }
}

impl PartialOrd for BitRef<'_> {
  #[inline]
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

impl Ord for BitRef<'_> {
  #[inline]
  fn cmp(&self, other: &Self) -> Ordering {
    self.cmp_pg(*other)
  }
}

impl<'a> TryFrom<&'a [u8]> for BitRef<'a> {
  type Error = TypeErr;

  #[inline]
  fn try_from(raw: &'a [u8]) -> TypeResult<Self> {
    Self::from_wire(raw)
  }
}

/// Owned validated `bit` / `varbit` wire buffer.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct OwnedBit(Box<[u8]>);

impl OwnedBit {
  /// Validates an owned wire buffer.
  pub fn from_wire(raw: Box<[u8]>) -> TypeResult<Self> {
    BitRef::from_wire(&raw)?;
    Ok(Self(raw))
  }

  /// Encodes `bit_cnt` bits from `packed` into an owned wire buffer.
  pub fn from_bits(bit_cnt: u64, packed: &[u8]) -> TypeResult<Self> {
    Ok(Self(encode_bit_wire(bit_cnt, packed)?.into_boxed_slice()))
  }

  /// Borrows as the corresponding zero-copy view.
  #[inline]
  pub fn as_view(&self) -> BitRef<'_> {
    BitRef(&self.0)
  }

  /// Borrows the raw wire bytes.
  #[inline]
  pub fn as_bytes(&self) -> &[u8] {
    &self.0
  }

  /// Declared bit count from the wire header.
  #[inline]
  pub fn bit_len(&self) -> u64 {
    self.as_view().bit_len()
  }

  /// Borrows the MSB-first packed payload bytes without the header.
  #[inline]
  pub fn payload(&self) -> &[u8] {
    self.as_view().payload()
  }

  /// Raw wire byte length.
  #[inline]
  pub fn len(&self) -> usize {
    self.0.len()
  }

  /// Whether the raw wire buffer is empty.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.0.is_empty()
  }
}

impl PartialOrd for OwnedBit {
  #[inline]
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

impl Ord for OwnedBit {
  #[inline]
  fn cmp(&self, other: &Self) -> Ordering {
    self.as_view().cmp_pg(other.as_view())
  }
}

impl TryFrom<Box<[u8]>> for OwnedBit {
  type Error = TypeErr;

  #[inline]
  fn try_from(raw: Box<[u8]>) -> TypeResult<Self> {
    Self::from_wire(raw)
  }
}

impl TryFrom<Vec<u8>> for OwnedBit {
  type Error = TypeErr;

  #[inline]
  fn try_from(raw: Vec<u8>) -> TypeResult<Self> {
    Self::from_wire(raw.into_boxed_slice())
  }
}

/// Encodes `bit_cnt` bits with MSB-first `packed` payload into wire bytes.
///
/// Rejects payload length mismatches and non-zero trailing padding bits.
pub fn encode_bit_wire(bit_cnt: u64, packed: &[u8]) -> TypeResult<Vec<u8>> {
  let byte_cnt = payload_byte_len(bit_cnt)?;
  if packed.len() != byte_cnt {
    return Err(TypeErr::InvalidLen(packed.len()));
  }
  validate_padding(bit_cnt, packed)?;
  let mut out = Vec::with_capacity(MAX_VARINT_LEN + byte_cnt);
  push_var_u64(&mut out, bit_cnt);
  out.extend_from_slice(packed);
  Ok(out)
}

/// Compares two bit views in PostgreSQL `bitcmp` order.
#[inline]
pub fn bit_cmp(left: BitRef<'_>, right: BitRef<'_>) -> Ordering {
  left.cmp_pg(right)
}

const _: () = assert!(size_of::<BitRef<'_>>() <= 24);
const _: () = assert!(size_of::<OwnedBit>() <= 24);
