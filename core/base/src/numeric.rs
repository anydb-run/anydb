//! PostgreSQL `numeric`: an arbitrary-precision decimal plus `NaN` and both
//! infinities, with an inline 38-digit fast path for OLTP/OLAP hot paths.

use core::{
  cmp::Ordering,
  fmt,
  str::{FromStr, from_utf8},
};

use anydb_int::{Int128, Uint128};
use bigdecimal::{BigDecimal, RoundingMode, Signed, ToPrimitive, Zero, num_bigint::BigInt};

use crate::error::Error;

/// Maximum fractional scale stored inline in [`PgNumeric::Small`].
pub const MAX_SMALL_SCALE: i16 = 38;

/// PostgreSQL maximum number of digits before the decimal point.
const MAX_INTEGER_DIGIT_LEN: usize = 131_072;

/// PostgreSQL maximum number of digits after the decimal point.
const MAX_FRACTION_DIGIT_LEN: usize = 16_383;

/// Powers of ten `10^0..=10^38` that fit in `i128`.
const POW10: [i128; 39] = build_pow10();

const fn build_pow10() -> [i128; 39] {
  let mut table = [1_i128; 39];
  let mut idx = 1;
  while idx < 39 {
    table[idx] = table[idx - 1] * 10;
    idx += 1;
  }
  table
}

/// 8-byte-aligned 128-bit signed integer so [`PgNumeric`] fits in 24 bytes
/// and keeps [`OwnedDatum`](crate::OwnedDatum) compact (32 bytes).
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
#[repr(transparent)]
pub struct CompactI128([u64; 2]);

impl CompactI128 {
  /// Zero.
  pub const ZERO: Self = Self([0, 0]);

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

/// A PostgreSQL `numeric` value.
///
/// Ordering follows PostgreSQL: `-Infinity < finite < Infinity < NaN`, and
/// `NaN` compares equal to itself.
///
/// Finite values up to 38 decimal digits and scale `0..=38` live inline in
/// [`Self::Small`] without heap allocation. Larger values spill to [`Self::Big`].
#[derive(Debug, Clone)]
pub enum PgNumeric {
  /// Not a number.
  NaN,
  /// Positive infinity.
  Infinity,
  /// Negative infinity.
  NegInfinity,
  /// Inline finite decimal representing `coef * 10^(-scale)` with `0 <= scale <= 38`.
  Small {
    /// Signed unscaled coefficient stored 8-byte aligned.
    coef: CompactI128,
    /// Non-negative fractional scale in `0..=38`.
    scale: i16,
  },
  /// Heap-backed arbitrary-precision decimal outside the [`Self::Small`] range.
  Big(Box<BigDecimal>),
}

impl PgNumeric {
  /// Builds an inline finite decimal when `(coef, scale)` fits `Small`, or spills to `Big`.
  #[inline]
  pub fn small(coef: i128, scale: i16) -> Self {
    if (0..=MAX_SMALL_SCALE).contains(&scale) {
      Self::Small {
        coef: CompactI128::new(coef),
        scale,
      }
    } else if scale < 0
      && (-MAX_SMALL_SCALE..0).contains(&scale)
      && let Some(scaled) = coef.checked_mul(POW10[(-scale) as usize])
    {
      Self::Small {
        coef: CompactI128::new(scaled),
        scale: 0,
      }
    } else {
      Self::Big(Box::new(BigDecimal::new(
        BigInt::from(coef),
        i64::from(scale),
      )))
    }
  }

  /// Wraps a finite `BigDecimal`, storing it inline in [`Self::Small`] when it fits.
  #[inline]
  pub fn finite(value: BigDecimal) -> Self {
    let (bigint, exp) = value.as_bigint_and_exponent();
    if let Ok(coef) = i128::try_from(&bigint) {
      if (0..=i64::from(MAX_SMALL_SCALE)).contains(&exp) {
        return Self::Small {
          coef: CompactI128::new(coef),
          scale: exp as i16,
        };
      }
      if (-i64::from(MAX_SMALL_SCALE)..0).contains(&exp)
        && let Some(scaled) = coef.checked_mul(POW10[(-exp) as usize])
      {
        return Self::Small {
          coef: CompactI128::new(scaled),
          scale: 0,
        };
      }
    }
    Self::Big(Box::new(value))
  }

  /// Whether the value is finite.
  #[inline]
  pub const fn is_finite(&self) -> bool {
    matches!(self, Self::Small { .. } | Self::Big(_))
  }

  /// Whether the value is `NaN`.
  #[inline]
  pub const fn is_nan(&self) -> bool {
    matches!(self, Self::NaN)
  }

  /// Whether the value is either infinity.
  #[inline]
  pub const fn is_infinite(&self) -> bool {
    matches!(self, Self::Infinity | Self::NegInfinity)
  }

  /// Whether the value uses the inline zero-allocation representation.
  #[inline]
  pub const fn is_small(&self) -> bool {
    matches!(self, Self::Small { .. })
  }

  /// Whether the finite value is numerically zero.
  #[inline]
  pub fn is_zero(&self) -> bool {
    match self {
      Self::Small { coef, .. } => coef.get() == 0,
      Self::Big(value) => value.is_zero(),
      _ => false,
    }
  }

  /// Whether the finite value is strictly negative.
  #[inline]
  pub fn is_negative(&self) -> bool {
    match self {
      Self::Small { coef, .. } => coef.get() < 0,
      Self::Big(value) => value.is_negative(),
      Self::NegInfinity => true,
      Self::Infinity | Self::NaN => false,
    }
  }

  /// Converts a finite value into an owned `BigDecimal`.
  ///
  /// Returns `None` for `NaN` and infinities.
  pub fn to_big_decimal(&self) -> Option<BigDecimal> {
    match self {
      Self::Small { coef, scale } => {
        Some(BigDecimal::new(BigInt::from(coef.get()), i64::from(*scale)))
      }
      Self::Big(value) => Some((**value).clone()),
      _ => None,
    }
  }

  /// Unscaled integer and decimal exponent of a finite value.
  ///
  /// The represented value is `unscaled * 10^(-exponent)`.
  pub fn unscaled(&self) -> Option<(BigInt, i64)> {
    match self {
      Self::Small { coef, scale } => Some((BigInt::from(coef.get()), i64::from(*scale))),
      Self::Big(value) => Some(value.as_bigint_and_exponent()),
      _ => None,
    }
  }

  /// Converts to `i128`, truncating fractional digits toward zero.
  pub fn to_i128_trunc(&self) -> Option<i128> {
    match self {
      Self::Small { coef, scale } => {
        let coef = coef.get();
        if *scale == 0 {
          Some(coef)
        } else if let Ok(s) = usize::try_from(*scale)
          && let Some(&div) = POW10.get(s)
        {
          Some(coef / div)
        } else {
          self.to_big_decimal().and_then(|d| d.to_i128())
        }
      }
      Self::Big(value) => value.to_i128(),
      _ => None,
    }
  }

  /// Truncates a non-negative finite value toward zero into `u128`, returning `None` if negative or overflowing.
  pub fn to_u128_trunc(&self) -> Option<u128> {
    match self {
      Self::Small { coef, scale } => {
        let coef = coef.get();
        if coef < 0 {
          return None;
        }
        if *scale == 0 {
          u128::try_from(coef).ok()
        } else if let Ok(s) = usize::try_from(*scale)
          && let Some(&div) = POW10.get(s)
        {
          u128::try_from(coef / div).ok()
        } else {
          self.to_big_decimal().and_then(|d| d.to_u128())
        }
      }
      Self::Big(value) => value.to_u128(),
      _ => None,
    }
  }

  /// Converts a finite value to `f64`, or maps special values to float equivalents.
  pub fn to_f64_lossy(&self) -> Option<f64> {
    match self {
      Self::Small { coef, scale } => {
        let coef = coef.get();
        if *scale == 0 {
          Some(coef as f64)
        } else if let Ok(s) = usize::try_from(*scale)
          && let Some(&div) = POW10.get(s)
        {
          Some((coef as f64) / (div as f64))
        } else {
          self.to_big_decimal().and_then(|d| d.to_f64())
        }
      }
      Self::Big(value) => value.to_f64(),
      Self::NaN => Some(f64::NAN),
      Self::Infinity => Some(f64::INFINITY),
      Self::NegInfinity => Some(f64::NEG_INFINITY),
    }
  }

  /// Rounds a finite value to `scale` fractional digits, half away from zero.
  ///
  /// This matches PostgreSQL `round(numeric, scale)`. `NaN` and infinities are
  /// returned unchanged.
  pub fn round(&self, scale: i64) -> Self {
    self.with_scale(scale)
  }

  /// Rescales a finite value to `scale` fractional digits.
  ///
  /// Digits are zero-padded on the right and rounded half away from zero when
  /// the scale shrinks. `NaN` and infinities are returned unchanged.
  pub fn with_scale(&self, scale: i64) -> Self {
    match self {
      Self::Small {
        coef,
        scale: cur_scale,
      } => {
        let coef = coef.get();
        if let Ok(target) = i16::try_from(scale)
          && (0..=MAX_SMALL_SCALE).contains(&target)
        {
          if target == *cur_scale {
            return Self::Small {
              coef: CompactI128::new(coef),
              scale: target,
            };
          }
          if target > *cur_scale {
            let diff = (target - *cur_scale) as usize;
            if let Some(scaled) = coef.checked_mul(POW10[diff]) {
              return Self::Small {
                coef: CompactI128::new(scaled),
                scale: target,
              };
            }
          } else {
            let diff = (*cur_scale - target) as usize;
            let divisor = POW10[diff];
            let rounded = round_half_away(coef, divisor);
            return Self::Small {
              coef: CompactI128::new(rounded),
              scale: target,
            };
          }
        }
        let big = BigDecimal::new(BigInt::from(coef), i64::from(*cur_scale));
        Self::finite(big.with_scale_round(scale, RoundingMode::HalfUp))
      }
      Self::Big(value) => Self::finite(value.with_scale_round(scale, RoundingMode::HalfUp)),
      other => other.clone(),
    }
  }

  /// Unary negation preserving PostgreSQL special values.
  #[inline]
  pub fn neg_val(&self) -> Self {
    match self {
      Self::NaN => Self::NaN,
      Self::Infinity => Self::NegInfinity,
      Self::NegInfinity => Self::Infinity,
      Self::Small { coef, scale } => {
        let coef = coef.get();
        match coef.checked_neg() {
          Some(neg) => Self::Small {
            coef: CompactI128::new(neg),
            scale: *scale,
          },
          None => Self::Big(Box::new(-BigDecimal::new(
            BigInt::from(coef),
            i64::from(*scale),
          ))),
        }
      }
      Self::Big(value) => Self::finite(-(value.as_ref().clone())),
    }
  }

  /// Absolute value preserving PostgreSQL special values.
  #[inline]
  pub fn abs_val(&self) -> Self {
    match self {
      Self::NaN => Self::NaN,
      Self::Infinity | Self::NegInfinity => Self::Infinity,
      Self::Small { coef, scale } => {
        let coef_val = coef.get();
        if coef_val >= 0 {
          Self::Small {
            coef: *coef,
            scale: *scale,
          }
        } else {
          match coef_val.checked_neg() {
            Some(pos) => Self::Small {
              coef: CompactI128::new(pos),
              scale: *scale,
            },
            None => Self::Big(Box::new(-BigDecimal::new(
              BigInt::from(coef_val),
              i64::from(*scale),
            ))),
          }
        }
      }
      Self::Big(value) => {
        if value.is_negative() {
          Self::finite(-(value.as_ref().clone()))
        } else {
          Self::Big(value.clone())
        }
      }
    }
  }

  /// Exact finite addition with zero allocation on `Small`.
  pub fn add_ref(&self, rhs: &Self) -> Self {
    match (self, rhs) {
      (
        Self::Small {
          coef: lc,
          scale: ls,
        },
        Self::Small {
          coef: rc,
          scale: rs,
        },
      ) => {
        let (lc, rc) = (lc.get(), rc.get());
        let (target_scale, scaled_l, scaled_r) = align_small(lc, *ls, rc, *rs);
        if let (Some(l), Some(r)) = (scaled_l, scaled_r)
          && let Some(sum) = l.checked_add(r)
        {
          return Self::Small {
            coef: CompactI128::new(sum),
            scale: target_scale,
          };
        }
        Self::finite(
          BigDecimal::new(BigInt::from(lc), i64::from(*ls))
            + BigDecimal::new(BigInt::from(rc), i64::from(*rs)),
        )
      }
      (Self::Big(l), Self::Big(r)) => Self::finite(l.as_ref() + r.as_ref().clone()),
      (l, r) if l.is_finite() && r.is_finite() => {
        let (Some(lb), Some(rb)) = (l.to_big_decimal(), r.to_big_decimal()) else {
          return Self::NaN;
        };
        Self::finite(lb + rb)
      }
      _ => special_add(self, rhs),
    }
  }

  /// Exact finite subtraction with zero allocation on `Small`.
  pub fn sub_ref(&self, rhs: &Self) -> Self {
    match (self, rhs) {
      (
        Self::Small {
          coef: lc,
          scale: ls,
        },
        Self::Small {
          coef: rc,
          scale: rs,
        },
      ) => {
        let (lc, rc) = (lc.get(), rc.get());
        let (target_scale, scaled_l, scaled_r) = align_small(lc, *ls, rc, *rs);
        if let (Some(l), Some(r)) = (scaled_l, scaled_r)
          && let Some(diff) = l.checked_sub(r)
        {
          return Self::Small {
            coef: CompactI128::new(diff),
            scale: target_scale,
          };
        }
        Self::finite(
          BigDecimal::new(BigInt::from(lc), i64::from(*ls))
            - BigDecimal::new(BigInt::from(rc), i64::from(*rs)),
        )
      }
      (Self::Big(l), Self::Big(r)) => Self::finite(l.as_ref() - r.as_ref().clone()),
      (l, r) if l.is_finite() && r.is_finite() => {
        let (Some(lb), Some(rb)) = (l.to_big_decimal(), r.to_big_decimal()) else {
          return Self::NaN;
        };
        Self::finite(lb - rb)
      }
      _ => special_sub(self, rhs),
    }
  }

  /// Exact finite multiplication with zero allocation on `Small`.
  pub fn mul_ref(&self, rhs: &Self) -> Self {
    match (self, rhs) {
      (
        Self::Small {
          coef: lc,
          scale: ls,
        },
        Self::Small {
          coef: rc,
          scale: rs,
        },
      ) => {
        let (lc, rc) = (lc.get(), rc.get());
        let target_scale = ls + rs;
        if target_scale <= MAX_SMALL_SCALE
          && let Some(prod) = lc.checked_mul(rc)
        {
          return Self::Small {
            coef: CompactI128::new(prod),
            scale: target_scale,
          };
        }
        Self::finite(
          BigDecimal::new(BigInt::from(lc), i64::from(*ls))
            * BigDecimal::new(BigInt::from(rc), i64::from(*rs)),
        )
      }
      (Self::Big(l), Self::Big(r)) => Self::finite(l.as_ref() * r.as_ref()),
      (l, r) if l.is_finite() && r.is_finite() => {
        let (Some(lb), Some(rb)) = (l.to_big_decimal(), r.to_big_decimal()) else {
          return Self::NaN;
        };
        Self::finite(lb * rb)
      }
      _ => special_mul(self, rhs),
    }
  }

  /// Finite or special division. Returns `None` on division by zero of finite operands.
  pub fn div_ref(&self, rhs: &Self) -> Option<Self> {
    if self.is_nan() || rhs.is_nan() {
      return Some(Self::NaN);
    }
    if !self.is_finite() || !rhs.is_finite() {
      if matches!(rhs, Self::Infinity | Self::NegInfinity) {
        if !self.is_finite() {
          return Some(Self::NaN);
        }
        return Some(Self::Small {
          coef: CompactI128::ZERO,
          scale: 0,
        });
      }
      if rhs.is_zero() {
        return None;
      }
      return Some(sign_product(self, rhs));
    }
    if rhs.is_zero() {
      return None;
    }
    if let (Self::Big(l), Self::Big(r)) = (self, rhs) {
      return Some(Self::finite(l.as_ref() / r.as_ref()));
    }
    if let (
      Self::Small {
        coef: lc,
        scale: ls,
      },
      Self::Small {
        coef: rc,
        scale: rs,
      },
    ) = (self, rhs)
    {
      let (lc, rc) = (lc.get(), rc.get());
      if lc == 0 {
        return Some(Self::Small {
          coef: CompactI128::ZERO,
          scale: 0,
        });
      }
      // Fast terminating decimal path: compute `(lc * 10^extra) / rc` when exact.
      if let Some(fast) = try_small_exact_div(lc, *ls, rc, *rs) {
        return Some(fast);
      }
    }
    let lb = self.to_big_decimal()?;
    let rb = rhs.to_big_decimal()?;
    Some(Self::finite(lb / rb))
  }

  /// PostgreSQL `numeric_mod_safe` semantics.
  ///
  /// `NaN` poisons the result, a finite value modulo an infinity is that
  /// finite value, an infinity modulo anything is `NaN`, and only a finite
  /// divisor that is exactly zero reports division by zero through `None`.
  pub fn rem_ref(&self, rhs: &Self) -> Option<Self> {
    if self.is_nan() || rhs.is_nan() {
      return Some(Self::NaN);
    }
    if rhs.is_infinite() {
      return Some(if self.is_infinite() {
        Self::NaN
      } else {
        self.clone()
      });
    }
    if self.is_infinite() {
      return Some(Self::NaN);
    }
    if rhs.is_zero() {
      return None;
    }
    if let (
      Self::Small {
        coef: lc,
        scale: ls,
      },
      Self::Small {
        coef: rc,
        scale: rs,
      },
    ) = (self, rhs)
    {
      let (lc, rc) = (lc.get(), rc.get());
      let (target_scale, scaled_l, scaled_r) = align_small(lc, *ls, rc, *rs);
      if let (Some(l), Some(r)) = (scaled_l, scaled_r)
        && let Some(rem) = l.checked_rem(r)
      {
        return Some(Self::Small {
          coef: CompactI128::new(rem),
          scale: target_scale,
        });
      }
    }
    let lb = self.to_big_decimal()?;
    let rb = rhs.to_big_decimal()?;
    Some(Self::finite(lb % rb))
  }

  /// Appends PostgreSQL canonical text into `out` without intermediate heap strings on `Small`.
  pub fn write_text_bytes(&self, out: &mut Vec<u8>) {
    match self {
      Self::NaN => out.extend_from_slice(b"NaN"),
      Self::Infinity => out.extend_from_slice(b"Infinity"),
      Self::NegInfinity => out.extend_from_slice(b"-Infinity"),
      Self::Small { coef, scale } => write_small_text(out, coef.get(), *scale),
      Self::Big(value) => {
        // Plain decimal output with no temporary `String`, matching
        // PostgreSQL `numeric_out` for values such as `1e-40` and `1e50`.
        let mut sink = VecTextSink(out);
        let _ = value.write_plain_string(&mut sink);
      }
    }
  }

  /// Ordering rank used after the finite branch.
  const fn rank(&self) -> u8 {
    match self {
      Self::NegInfinity => 0,
      Self::Small { .. } | Self::Big(_) => 1,
      Self::Infinity => 2,
      Self::NaN => 3,
    }
  }
}

/// Compares two inline decimals in O(1) without multiplying past `i128`.
///
/// Splitting the wider coefficient by the scale gap keeps the fractional part
/// strictly smaller than `10^38`, so no allocation or overflow check is
/// needed.
#[inline]
fn cmp_small(lc: i128, ls: i16, rc: i128, rs: i16) -> Ordering {
  if ls == rs {
    return lc.cmp(&rc);
  }
  if ls > rs {
    let divisor = POW10[(ls - rs) as usize];
    match (lc / divisor).cmp(&rc) {
      Ordering::Equal => (lc % divisor).cmp(&0),
      ordering => ordering,
    }
  } else {
    let divisor = POW10[(rs - ls) as usize];
    match lc.cmp(&(rc / divisor)) {
      Ordering::Equal => 0.cmp(&(rc % divisor)),
      ordering => ordering,
    }
  }
}

#[inline]
fn align_small(lc: i128, ls: i16, rc: i128, rs: i16) -> (i16, Option<i128>, Option<i128>) {
  if ls == rs {
    (ls, Some(lc), Some(rc))
  } else if ls > rs {
    let diff = (ls - rs) as usize;
    (ls, Some(lc), rc.checked_mul(POW10[diff]))
  } else {
    let diff = (rs - ls) as usize;
    (rs, lc.checked_mul(POW10[diff]), Some(rc))
  }
}

#[inline]
fn round_half_away(coef: i128, divisor: i128) -> i128 {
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
fn try_small_exact_div(lc: i128, ls: i16, rc: i128, rs: i16) -> Option<PgNumeric> {
  // Base-10 scaling delta needed just to shift `ls - rs`.
  // Search minimal `extra_scale >= 0` up to 16 so terminating decimals like `3/2`, `1/8`, `1/100`
  // finish without allocating `BigDecimal`.
  let base_diff = i32::from(ls) - i32::from(rs);
  for extra in 0_i32..=18 {
    let res_scale = base_diff + extra;
    if res_scale < 0 {
      continue;
    }
    if res_scale > i32::from(MAX_SMALL_SCALE) {
      break;
    }
    let Some(num) = lc.checked_mul(POW10[extra as usize]) else {
      break;
    };
    // `checked_rem` keeps `i128::MIN % -1` from trapping; an overflow falls
    // back to the `BigDecimal` path.
    if num.checked_rem(rc) == Some(0)
      && let Some(coef) = num.checked_div(rc)
    {
      return Some(PgNumeric::Small {
        coef: CompactI128::new(coef),
        scale: res_scale as i16,
      });
    }
  }
  None
}

fn sign_product(left: &PgNumeric, right: &PgNumeric) -> PgNumeric {
  let neg_left = left.is_negative();
  let neg_right = right.is_negative();
  if neg_left ^ neg_right {
    PgNumeric::NegInfinity
  } else {
    PgNumeric::Infinity
  }
}

fn special_add(left: &PgNumeric, right: &PgNumeric) -> PgNumeric {
  if left.is_nan() || right.is_nan() {
    return PgNumeric::NaN;
  }
  match (left, right) {
    (PgNumeric::Infinity, PgNumeric::NegInfinity)
    | (PgNumeric::NegInfinity, PgNumeric::Infinity) => PgNumeric::NaN,
    (PgNumeric::NegInfinity, _) | (_, PgNumeric::NegInfinity) => PgNumeric::NegInfinity,
    _ => PgNumeric::Infinity,
  }
}

fn special_sub(left: &PgNumeric, right: &PgNumeric) -> PgNumeric {
  if left.is_nan() || right.is_nan() {
    return PgNumeric::NaN;
  }
  match (left, right) {
    (PgNumeric::Infinity, PgNumeric::Infinity)
    | (PgNumeric::NegInfinity, PgNumeric::NegInfinity) => PgNumeric::NaN,
    (PgNumeric::NegInfinity, _) | (_, PgNumeric::Infinity) => PgNumeric::NegInfinity,
    _ => PgNumeric::Infinity,
  }
}

fn special_mul(left: &PgNumeric, right: &PgNumeric) -> PgNumeric {
  if left.is_nan() || right.is_nan() || left.is_zero() || right.is_zero() {
    PgNumeric::NaN
  } else {
    sign_product(left, right)
  }
}

/// Formats `coef * 10^(-scale)` into a stack buffer `[u8; 84]` and passes it to `sink`.
#[inline]
fn format_small_stack<R>(coef: i128, scale: i16, sink: impl FnOnce(&[u8]) -> R) -> R {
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
fn write_small_text(out: &mut Vec<u8>, coef: i128, scale: i16) {
  format_small_stack(coef, scale, |slice| out.extend_from_slice(slice));
}

/// Adapts a `Vec<u8>` to `fmt::Write` for plain decimal output.
struct VecTextSink<'a>(&'a mut Vec<u8>);

impl fmt::Write for VecTextSink<'_> {
  #[inline]
  fn write_str(&mut self, text: &str) -> fmt::Result {
    self.0.extend_from_slice(text.as_bytes());
    Ok(())
  }
}

#[inline]
fn fmt_small_text(f: &mut fmt::Formatter<'_>, coef: i128, scale: i16) -> fmt::Result {
  format_small_stack(coef, scale, |slice| {
    let text = from_utf8(slice).map_err(|_| fmt::Error)?;
    f.write_str(text)
  })
}

/// Fast zero-allocation parser for decimal literals up to 38 digits.
fn parse_small_ascii(raw: &[u8]) -> Option<PgNumeric> {
  if raw.is_empty() || raw.len() > 64 {
    return None;
  }
  let mut idx = 0_usize;
  let negative = match raw[idx] {
    b'-' => {
      idx += 1;
      true
    }
    b'+' => {
      idx += 1;
      false
    }
    _ => false,
  };
  let mut coef: u128 = 0;
  let mut frac_digit_cnt: i32 = 0;
  let mut seen_dot = false;
  let mut seen_digit = false;
  while idx < raw.len() {
    let byte = raw[idx];
    if byte == b'_' {
      return None;
    }
    if byte.is_ascii_digit() {
      seen_digit = true;
      coef = coef.checked_mul(10)?.checked_add(u128::from(byte - b'0'))?;
      if seen_dot {
        frac_digit_cnt += 1;
      }
      idx += 1;
    } else if byte == b'.' && !seen_dot {
      seen_dot = true;
      idx += 1;
    } else if byte == b'e' || byte == b'E' {
      break;
    } else {
      return None;
    }
  }
  if !seen_digit {
    return None;
  }
  let mut exp_adjust: i32 = 0;
  if idx < raw.len() {
    idx += 1; // skip e/E
    if idx >= raw.len() {
      return None;
    }
    let exp_neg = match raw[idx] {
      b'-' => {
        idx += 1;
        true
      }
      b'+' => {
        idx += 1;
        false
      }
      _ => false,
    };
    if idx >= raw.len() {
      return None;
    }
    let mut exp_val: i32 = 0;
    while idx < raw.len() {
      let byte = raw[idx];
      if !byte.is_ascii_digit() {
        return None;
      }
      exp_val = exp_val
        .checked_mul(10)?
        .checked_add(i32::from(byte - b'0'))?;
      if exp_val > 100 {
        return None;
      }
      idx += 1;
    }
    exp_adjust = if exp_neg { -exp_val } else { exp_val };
  }
  let mut scale = frac_digit_cnt - exp_adjust;
  if scale < 0 {
    let shift = (-scale) as usize;
    if shift > MAX_SMALL_SCALE as usize {
      return None;
    }
    coef = coef.checked_mul(POW10[shift] as u128)?;
    scale = 0;
  }
  if scale > i32::from(MAX_SMALL_SCALE) {
    return None;
  }
  let signed = if negative {
    let mag = i128::try_from(coef).ok()?;
    mag.checked_neg()?
  } else {
    i128::try_from(coef).ok()?
  };
  Some(PgNumeric::Small {
    coef: CompactI128::new(signed),
    scale: scale as i16,
  })
}

impl From<BigDecimal> for PgNumeric {
  #[inline]
  fn from(value: BigDecimal) -> Self {
    Self::finite(value)
  }
}

impl From<i8> for PgNumeric {
  #[inline]
  fn from(value: i8) -> Self {
    Self::Small {
      coef: CompactI128::new(i128::from(value)),
      scale: 0,
    }
  }
}

impl From<i16> for PgNumeric {
  #[inline]
  fn from(value: i16) -> Self {
    Self::Small {
      coef: CompactI128::new(i128::from(value)),
      scale: 0,
    }
  }
}

impl From<i32> for PgNumeric {
  #[inline]
  fn from(value: i32) -> Self {
    Self::Small {
      coef: CompactI128::new(i128::from(value)),
      scale: 0,
    }
  }
}

impl From<i64> for PgNumeric {
  #[inline]
  fn from(value: i64) -> Self {
    Self::Small {
      coef: CompactI128::new(i128::from(value)),
      scale: 0,
    }
  }
}

impl From<u8> for PgNumeric {
  #[inline]
  fn from(value: u8) -> Self {
    Self::Small {
      coef: CompactI128::new(i128::from(value)),
      scale: 0,
    }
  }
}

impl From<u16> for PgNumeric {
  #[inline]
  fn from(value: u16) -> Self {
    Self::Small {
      coef: CompactI128::new(i128::from(value)),
      scale: 0,
    }
  }
}

impl From<u32> for PgNumeric {
  #[inline]
  fn from(value: u32) -> Self {
    Self::Small {
      coef: CompactI128::new(i128::from(value)),
      scale: 0,
    }
  }
}

impl From<u64> for PgNumeric {
  #[inline]
  fn from(value: u64) -> Self {
    Self::Small {
      coef: CompactI128::new(i128::from(value)),
      scale: 0,
    }
  }
}

impl From<i128> for PgNumeric {
  #[inline]
  fn from(value: i128) -> Self {
    Self::Small {
      coef: CompactI128::new(value),
      scale: 0,
    }
  }
}

impl From<u128> for PgNumeric {
  #[inline]
  fn from(value: u128) -> Self {
    match i128::try_from(value) {
      Ok(signed) => Self::Small {
        coef: CompactI128::new(signed),
        scale: 0,
      },
      Err(_) => Self::Big(Box::new(BigDecimal::from(value))),
    }
  }
}

impl From<Int128> for PgNumeric {
  #[inline]
  fn from(value: Int128) -> Self {
    Self::Small {
      coef: CompactI128::new(value.get()),
      scale: 0,
    }
  }
}

impl From<Uint128> for PgNumeric {
  #[inline]
  fn from(value: Uint128) -> Self {
    Self::from(value.get())
  }
}

/// Validates a literal that fell back to arbitrary precision.
///
/// Rejects underscores, which `BigDecimal::from_str` would accept, and bounds
/// the exponent so a later formatting or arithmetic pass cannot allocate
/// gigabytes from a literal such as `1e1000000000`.
fn validate_wide_literal(raw: &str) -> bool {
  let bytes = raw.as_bytes();
  let mut idx = usize::from(matches!(bytes.first(), Some(b'+' | b'-')));
  let mut int_len = 0_usize;
  let mut frac_len = 0_usize;
  let mut seen_digit = false;
  while idx < bytes.len() && bytes[idx].is_ascii_digit() {
    seen_digit = true;
    int_len += 1;
    idx += 1;
  }
  if bytes.get(idx) == Some(&b'.') {
    idx += 1;
    while idx < bytes.len() && bytes[idx].is_ascii_digit() {
      seen_digit = true;
      frac_len += 1;
      idx += 1;
    }
  }
  if !seen_digit {
    return false;
  }
  let mut exp = 0_i64;
  if idx < bytes.len() {
    if !matches!(bytes[idx], b'e' | b'E') {
      return false;
    }
    idx += 1;
    let exp_negative = match bytes.get(idx) {
      Some(b'-') => {
        idx += 1;
        true
      }
      Some(b'+') => {
        idx += 1;
        false
      }
      _ => false,
    };
    let exp_start = idx;
    while idx < bytes.len() {
      let byte = bytes[idx];
      if !byte.is_ascii_digit() {
        return false;
      }
      exp = match exp
        .checked_mul(10)
        .and_then(|value| value.checked_add(i64::from(byte - b'0')))
      {
        Some(value) => value,
        None => return false,
      };
      if exp > (MAX_INTEGER_DIGIT_LEN + MAX_FRACTION_DIGIT_LEN) as i64 {
        return false;
      }
      idx += 1;
    }
    if idx == exp_start {
      return false;
    }
    if exp_negative {
      exp = -exp;
    }
  }
  let scale = i64::try_from(frac_len).unwrap_or(i64::MAX) - exp;
  let int_digits = i64::try_from(int_len).unwrap_or(i64::MAX) + exp;
  scale <= MAX_FRACTION_DIGIT_LEN as i64 && int_digits <= MAX_INTEGER_DIGIT_LEN as i64
}

impl FromStr for PgNumeric {
  type Err = Error;

  fn from_str(text: &str) -> Result<Self, Self::Err> {
    let trimmed = text.trim_ascii();
    if trimmed.eq_ignore_ascii_case("nan") {
      return Ok(Self::NaN);
    }
    if trimmed.eq_ignore_ascii_case("infinity")
      || trimmed.eq_ignore_ascii_case("+infinity")
      || trimmed.eq_ignore_ascii_case("inf")
      || trimmed.eq_ignore_ascii_case("+inf")
    {
      return Ok(Self::Infinity);
    }
    if trimmed.eq_ignore_ascii_case("-infinity") || trimmed.eq_ignore_ascii_case("-inf") {
      return Ok(Self::NegInfinity);
    }
    if let Some(small) = parse_small_ascii(trimmed.as_bytes()) {
      return Ok(small);
    }
    if trimmed.contains('_') || !validate_wide_literal(trimmed) {
      return Err(Error::NumericInvalid("invalid numeric literal"));
    }
    BigDecimal::from_str(trimmed)
      .map(Self::finite)
      .map_err(|_| Error::NumericInvalid("invalid numeric literal"))
  }
}

impl fmt::Display for PgNumeric {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::NaN => f.write_str("NaN"),
      Self::Infinity => f.write_str("Infinity"),
      Self::NegInfinity => f.write_str("-Infinity"),
      Self::Small { coef, scale } => fmt_small_text(f, coef.get(), *scale),
      Self::Big(value) => value.write_plain_string(f),
    }
  }
}

impl PartialEq for PgNumeric {
  fn eq(&self, other: &Self) -> bool {
    self.cmp(other) == Ordering::Equal
  }
}

impl Eq for PgNumeric {}

impl Ord for PgNumeric {
  fn cmp(&self, other: &Self) -> Ordering {
    match (self, other) {
      (
        Self::Small {
          coef: lc,
          scale: ls,
        },
        Self::Small {
          coef: rc,
          scale: rs,
        },
      ) => cmp_small(lc.get(), *ls, rc.get(), *rs),
      (Self::Big(l), Self::Big(r)) => l.cmp(r),
      (Self::Big(l), r) if r.is_finite() => match r.to_big_decimal() {
        Some(r) => l.as_ref().cmp(&r),
        None => Ordering::Equal,
      },
      (l, Self::Big(r)) if l.is_finite() => match l.to_big_decimal() {
        Some(l) => l.cmp(r),
        None => Ordering::Equal,
      },
      _ => self.rank().cmp(&other.rank()),
    }
  }
}

impl PartialOrd for PgNumeric {
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}
