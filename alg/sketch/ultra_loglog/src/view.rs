use crate::{Error, HEADER_LEN, MAGIC, MAX_PRECISION, MIN_PRECISION, fgra};

/// Validates serialized header and register slice, returning `(precision, reg_li)`.
pub(crate) fn parse_bytes(buf: &[u8]) -> Result<(u8, &[u8]), Error> {
  if buf.len() < HEADER_LEN {
    return Err(Error::InvalidBytes);
  }
  if buf[..4] != MAGIC {
    return Err(Error::InvalidBytes);
  }
  let p = buf[4];
  if !(MIN_PRECISION..=MAX_PRECISION).contains(&p) {
    return Err(Error::InvalidBytes);
  }
  if buf[5..8] != [0, 0, 0] {
    return Err(Error::InvalidBytes);
  }
  let reg_li = &buf[HEADER_LEN..];
  let expected_len = 1usize << p;
  if reg_li.len() != expected_len {
    return Err(Error::InvalidBytes);
  }
  let max_rank = 65 - p;
  for &r in reg_li {
    if r == 0 {
      continue;
    }
    let rank = r >> 2;
    let hist = r & 3;
    if rank == 0 || rank > max_rank {
      return Err(Error::InvalidBytes);
    }
    // Ranks 1 and 2 cannot observe non-existent rank 0 (or -1).
    if (rank == 1 && hist != 0) || (rank == 2 && (hist & 1) != 0) {
      return Err(Error::InvalidBytes);
    }
  }
  Ok((p, reg_li))
}

/// Zero-copy read-only view over a serialized UltraLogLog sketch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UltraLogLogRef<'a> {
  p: u8,
  reg_li: &'a [u8],
}

impl<'a> UltraLogLogRef<'a> {
  /// Constructs a read-only view from an existing precision and validated register slice.
  #[inline]
  pub(crate) fn new_unchecked(p: u8, reg_li: &'a [u8]) -> Self {
    Self { p, reg_li }
  }

  /// Validates a serialized buffer and returns a zero-copy view.
  pub fn from_bytes(buf: &'a [u8]) -> Result<Self, Error> {
    let (p, reg_li) = parse_bytes(buf)?;
    Ok(Self { p, reg_li })
  }

  /// Returns the precision parameter `p` (`4..=20`).
  #[inline]
  pub fn precision(&self) -> u8 {
    self.p
  }

  /// Returns the estimated number of distinct elements using the FGRA estimator.
  #[inline]
  pub fn estimate(&self) -> f64 {
    fgra::estimate(self.reg_li, self.p)
  }

  /// Returns the raw register bytes of length `2^p`.
  #[inline]
  pub fn as_bytes(&self) -> &'a [u8] {
    self.reg_li
  }

  /// Returns `true` if all registers are empty (`0`).
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.reg_li.iter().all(|&b| b == 0)
  }
}
