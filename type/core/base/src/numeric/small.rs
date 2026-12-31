//! Inline decimal representation and zero-allocation arithmetic helpers.

use core::{cmp::Ordering, fmt, str::from_utf8};

use bigdecimal::{BigDecimal, num_bigint::BigInt};

use super::SqlDecimal;

/// Maximum fractional scale stored inline in [`SqlDecimal::Small`].
pub const MAX_SMALL_SCALE: i16 = 38;

/// Powers of ten `10^0..=10^38` that fit in `i128`.
pub(super) const POW10: [i128; 39] = build_pow10();

/// Validated inline finite decimal representing `coef * 10^(-scale)`.
///
/// The private fields keep every `scale` inside `0..=MAX_SMALL_SCALE`, so
/// downstream crates cannot construct an out-of-range inline value.
#[derive(Debug, Clone, Copy)]
pub struct SmallDecimal {
  coef: CompactI128,
  scale: i16,
}

impl SmallDecimal {
  /// Zero with scale `0`.
  pub(super) const ZERO: Self = Self {
    coef: CompactI128::ZERO,
    scale: 0,
  };

  /// Builds an inline decimal, or `None` when `scale` is outside `0..=38`.
  #[inline]
  pub(super) const fn new(coef: i128, scale: i16) -> Option<Self> {
    if scale >= 0 && scale <= MAX_SMALL_SCALE {
      Some(Self {
        coef: CompactI128::new(coef),
        scale,
      })
    } else {
      None
    }
  }

  /// Builds a value whose scale the caller already validated.
  #[inline]
  pub(super) const fn from_validated(coef: i128, scale: i16) -> Self {
    Self {
      coef: CompactI128::new(coef),
      scale,
    }
  }

  /// Signed unscaled coefficient.
  #[inline]
  pub const fn coef(&self) -> i128 {
    self.coef.get()
  }

  /// Non-negative fractional scale in `0..=MAX_SMALL_SCALE`.
  #[inline]
  pub const fn scale(&self) -> i16 {
    self.scale
  }
}

const fn build_pow10() -> [i128; 39] {
  let mut table = [1_i128; 39];
  let mut idx = 1;
  while idx < 39 {
    table[idx] = table[idx - 1] * 10;
    idx += 1;
  }
  table
}

/// 8-byte-aligned 128-bit signed integer so [`SqlDecimal`] fits in 24 bytes
/// and keeps [`OwnedDatum`](crate::OwnedDatum) compact.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
#[repr(transparent)]
pub struct CompactI128([u64; 2]);

impl CompactI128 {
  /// Zero.
  pub(super) const ZERO: Self = Self([0, 0]);

  /// Packs an `i128` without 16-byte alignment padding.
  #[inline]
  pub const fn new(value: i128) -> Self {
    Self([value as u64, (value >> 64) as u64])
  }

  /// Unpacks back into a native `i128`.
  #[inline]
  pub const fn get(self) -> i128 {
    ((self.0[1] as i64 as i128) << 64) | (self.0[0] as u128 as i128)
  }
}

impl From<i128> for CompactI128 {
  #[inline]
  fn from(value: i128) -> Self {
    Self::new(value)
  }
}

impl fmt::Debug for CompactI128 {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    fmt::Debug::fmt(&self.get(), f)
  }
}

impl fmt::Display for CompactI128 {
  #[inline]
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    fmt::Display::fmt(&self.get(), f)
  }
}

impl PartialOrd for CompactI128 {
  #[inline]
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

impl Ord for CompactI128 {
  #[inline]
  fn cmp(&self, other: &Self) -> Ordering {
    self.get().cmp(&other.get())
  }
}

/// 8-byte-aligned 128-bit unsigned integer without 16-byte alignment padding.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
#[repr(transparent)]
pub struct CompactU128([u64; 2]);

impl CompactU128 {
  /// Packs a `u128` without 16-byte alignment padding.
  #[inline]
  pub const fn new(value: u128) -> Self {
    Self([value as u64, (value >> 64) as u64])
  }

  /// Unpacks back into a native `u128`.
  #[inline]
  pub const fn get(self) -> u128 {
    (self.0[1] as u128) << 64 | self.0[0] as u128
  }
}

impl From<u128> for CompactU128 {
  #[inline]
  fn from(value: u128) -> Self {
    Self::new(value)
  }
}

impl fmt::Debug for CompactU128 {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    fmt::Debug::fmt(&self.get(), f)
  }
}

impl fmt::Display for CompactU128 {
  #[inline]
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    fmt::Display::fmt(&self.get(), f)
  }
}

impl PartialOrd for CompactU128 {
  #[inline]
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

impl Ord for CompactU128 {
  #[inline]
  fn cmp(&self, other: &Self) -> Ordering {
    self.get().cmp(&other.get())
  }
}

/// Compares two inline decimals in O(1) without multiplying past `i128`.
#[inline]
pub(super) fn cmp_small(lc: i128, ls: i16, rc: i128, rs: i16) -> Ordering {
  if ls == rs {
    return lc.cmp(&rc);
  }
  if ls > rs {
    let Some(&divisor) = POW10.get((ls - rs) as usize) else {
      // A wider gap cannot come from a validated inline value; compare the
      // mathematical quotient zero and the remainder without multiplying.
      return 0_i128.cmp(&rc).then_with(|| lc.cmp(&0));
    };
    match (lc / divisor).cmp(&rc) {
      Ordering::Equal => (lc % divisor).cmp(&0),
      ordering => ordering,
    }
  } else {
    let Some(&divisor) = POW10.get((rs - ls) as usize) else {
      return lc.cmp(&0).then_with(|| 0_i128.cmp(&rc));
    };
    match lc.cmp(&(rc / divisor)) {
      Ordering::Equal => 0.cmp(&(rc % divisor)),
      ordering => ordering,
    }
  }
}

#[inline]
pub(super) fn align_small(
  lc: i128,
  ls: i16,
  rc: i128,
  rs: i16,
) -> (i16, Option<i128>, Option<i128>) {
  if ls == rs {
    (ls, Some(lc), Some(rc))
  } else if ls > rs {
    let diff = (ls - rs) as usize;
    (
      ls,
      Some(lc),
      POW10.get(diff).and_then(|&divisor| rc.checked_mul(divisor)),
    )
  } else {
    let diff = (rs - ls) as usize;
    (
      rs,
      POW10.get(diff).and_then(|&divisor| lc.checked_mul(divisor)),
      Some(rc),
    )
  }
}

#[inline]
pub(super) fn round_half_away(coef: i128, divisor: i128) -> i128 {
  let quot = coef / divisor;
  let rem = (coef % divisor).abs();
  let half = divisor / 2;
  if rem >= half && divisor > 1 {
    if coef >= 0 { quot + 1 } else { quot - 1 }
  } else {
    quot
  }
}

/// Attempts exact zero-allocation division for `Small` operands.
pub(super) fn try_small_exact_div(lc: i128, ls: i16, rc: i128, rs: i16) -> Option<SqlDecimal> {
  let base_diff = i32::from(ls) - i32::from(rs);
  for extra in 0_i32..=18 {
    let res_scale = base_diff + extra;
    if res_scale < 0 {
      continue;
    }
    if res_scale > i32::from(MAX_SMALL_SCALE) {
      break;
    }
    let Some(&multiplier) = POW10.get(extra as usize) else {
      break;
    };
    let Some(num) = lc.checked_mul(multiplier) else {
      break;
    };
    // `checked_rem` keeps `i128::MIN % -1` from trapping; an overflow falls
    // back to the `BigDecimal` path.
    if num.checked_rem(rc) == Some(0)
      && let Some(coef) = num.checked_div(rc)
    {
      return Some(SqlDecimal::Small(SmallDecimal::from_validated(
        coef,
        res_scale as i16,
      )));
    }
  }
  None
}

/// Formats `coef * 10^(-scale)` into a stack buffer `[u8; 84]` and passes it to `sink`.
#[inline]
pub(super) fn format_small_stack<R>(coef: i128, scale: i16, sink: impl FnOnce(&[u8]) -> R) -> R {
  if !(0..=MAX_SMALL_SCALE).contains(&scale) {
    let text = BigDecimal::new(BigInt::from(coef), i64::from(scale)).to_plain_string();
    return sink(text.as_bytes());
  }
  let mut buf = [0_u8; 84];
  let mut len = 0_usize;
  if coef < 0 {
    buf[len] = b'-';
    len += 1;
  }
  let mut abs_val = coef.unsigned_abs();
  let mut rev_buf = [0_u8; 40];
  let mut digit_len = 0_usize;
  if abs_val == 0 {
    rev_buf[0] = b'0';
    digit_len = 1;
  } else {
    while abs_val > 0 {
      rev_buf[digit_len] = b'0' + (abs_val % 10) as u8;
      abs_val /= 10;
      digit_len += 1;
    }
  }
  let scale = scale.max(0) as usize;
  if scale == 0 {
    for idx in (0..digit_len).rev() {
      buf[len] = rev_buf[idx];
      len += 1;
    }
    return sink(&buf[..len]);
  }
  if digit_len <= scale {
    buf[len..len + 2].copy_from_slice(b"0.");
    len += 2;
    let lead_zero = scale - digit_len;
    buf[len..len + lead_zero].fill(b'0');
    len += lead_zero;
    for idx in (0..digit_len).rev() {
      buf[len] = rev_buf[idx];
      len += 1;
    }
  } else {
    for idx in (scale..digit_len).rev() {
      buf[len] = rev_buf[idx];
      len += 1;
    }
    buf[len] = b'.';
    len += 1;
    for idx in (0..scale).rev() {
      buf[len] = rev_buf[idx];
      len += 1;
    }
  }
  sink(&buf[..len])
}

/// Formats `coef * 10^(-scale)` into `out` using stack storage only.
#[inline]
pub(super) fn write_small_text(out: &mut Vec<u8>, coef: i128, scale: i16) {
  format_small_stack(coef, scale, |slice| out.extend_from_slice(slice));
}

/// Adapts a `Vec<u8>` to `fmt::Write` for plain decimal output.
pub(super) struct VecTextSink<'a>(pub &'a mut Vec<u8>);

impl fmt::Write for VecTextSink<'_> {
  #[inline]
  fn write_str(&mut self, text: &str) -> fmt::Result {
    self.0.extend_from_slice(text.as_bytes());
    Ok(())
  }
}

#[inline]
pub(super) fn fmt_small_text(f: &mut fmt::Formatter<'_>, coef: i128, scale: i16) -> fmt::Result {
  format_small_stack(coef, scale, |slice| {
    let text = from_utf8(slice).map_err(|_| fmt::Error)?;
    f.write_str(text)
  })
}
