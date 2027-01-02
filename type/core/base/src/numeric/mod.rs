//! PostgreSQL `numeric`: an arbitrary-precision decimal plus `NaN` and both
//! infinities, with an inline 38-digit fast path for OLTP/OLAP hot paths.

use itoa::Buffer;

use crate::OwnedDatum;
mod arith;
mod parse;
mod small;

use core::{cmp::Ordering, fmt, mem::size_of};

use arith::{special_add, special_mul, special_sub};
use bigdecimal::{
  BigDecimal, RoundingMode, Signed, ToPrimitive, Zero,
  num_bigint::{BigInt, BigUint, Sign},
  num_traits::Euclid,
};
pub use small::{CompactI128, CompactU128, MAX_SMALL_SCALE, SmallDecimal};
use small::{
  POW10, VecTextSink, align_small, cmp_small, fmt_small_text, round_half_away, try_small_exact_div,
  write_small_text,
};

/// PostgreSQL maximum number of digits before the decimal point.
pub(crate) const MAX_INTEGER_DIGIT_LEN: usize = 131_072;

/// PostgreSQL maximum number of digits after the decimal point.
pub(crate) const MAX_FRACTION_DIGIT_LEN: usize = 16_383;

/// Lowest scale PostgreSQL accepts for an explicit numeric typmod.
const MIN_NUMERIC_SCALE: i64 = -1000;

/// Restores a declared scale on one decoded `numeric` datum.
///
/// Non-numeric values and values that already carry the requested scale are
/// returned unchanged, so callers can apply this on every projected column
/// without paying for an unnecessary decimal rewrite.
pub fn apply_numeric_scale(datum: crate::OwnedDatum, scale: Option<u16>) -> crate::OwnedDatum {
  match (datum, scale) {
    (OwnedDatum::Numeric(value), Some(scale)) if value.scale() != Some(i64::from(scale)) => {
      OwnedDatum::Numeric(value.round(i64::from(scale)))
    }
    (datum, _) => datum,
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
pub enum SqlDecimal {
  /// Not a number.
  NaN,
  /// Positive infinity.
  Infinity,
  /// Negative infinity.
  NegInfinity,
  /// Inline finite decimal representing `coef * 10^(-scale)` with `0 <= scale <= 38`.
  Small(SmallDecimal),
  /// Heap-backed arbitrary-precision decimal outside the [`Self::Small`] range.
  Big(Box<BigDecimal>),
}

/// Converts `unscaled * 10^(-scale)` to `f64` with a single correctly rounded
/// step, avoiding the double rounding of float division.
fn decimal_to_f64(unscaled: &BigInt, scale: i64) -> f64 {
  let sign = unscaled.sign();
  if sign == Sign::NoSign {
    return 0.0;
  }
  let sign_bits = if sign == Sign::Minus { 1u64 << 63 } else { 0 };
  let mut numer = unscaled.magnitude().clone();
  let mut denom = BigUint::from(1u8);
  if scale > 0 {
    let Ok(exp) = u32::try_from(scale) else {
      return f64::from_bits(sign_bits);
    };
    denom = ten_pow(exp);
  } else if scale < 0 {
    let Ok(exp) = u32::try_from(scale.unsigned_abs()) else {
      return f64::from_bits(sign_bits | 0x7ff0_0000_0000_0000);
    };
    numer *= ten_pow(exp);
  }

  let exponent = floor_log2_ratio(&numer, &denom);
  if exponent > 1023 {
    return f64::from_bits(sign_bits | 0x7ff0_0000_0000_0000);
  }
  if exponent < -1075 {
    return f64::from_bits(sign_bits);
  }

  let quantum = (exponent - 52).max(-1074);
  let mut mantissa = if quantum >= 0 {
    round_div_even(&numer, &(denom << (quantum as usize)))
  } else {
    round_div_even(&(numer << ((-quantum) as usize)), &denom)
  };

  let bits = if exponent < -1022 {
    // Subnormal values share the fixed 2^-1074 quantum.
    mantissa
  } else {
    let mut exp = exponent;
    if mantissa == 1u64 << 53 {
      mantissa >>= 1;
      exp += 1;
    }
    if exp > 1023 {
      return f64::from_bits(sign_bits | 0x7ff0_0000_0000_0000);
    }
    let exp_field = (exp + 1023) as u64;
    (exp_field << 52) | (mantissa & ((1u64 << 52) - 1))
  };
  f64::from_bits(sign_bits | bits)
}

fn ten_pow(exp: u32) -> BigUint {
  if let Ok(idx) = usize::try_from(exp)
    && let Some(&value) = POW10.get(idx)
  {
    return BigUint::from(value.unsigned_abs());
  }
  BigUint::from(10u8).pow(exp)
}

fn floor_log2_ratio(numer: &BigUint, denom: &BigUint) -> i64 {
  let mut exp = numer.bits() as i64 - denom.bits() as i64;
  let ge = if exp >= 0 {
    numer >= &(denom << (exp as usize))
  } else {
    &(numer << ((-exp) as usize)) >= denom
  };
  if !ge {
    exp -= 1;
  }
  exp
}

/// Rounds `numer / denom` to the nearest integer, ties to even.
///
/// Callers bound the shift so `0 <= floor(numer / denom) < 2^53`; the quotient
/// fits in its lowest 64-bit digit (`0` when the digit iterator is empty).
fn round_div_even(numer: &BigUint, denom: &BigUint) -> u64 {
  let (quotient, remainder) = numer.div_rem_euclid(denom);
  let mut rounded = quotient.iter_u64_digits().next().unwrap_or(0);
  let twice = remainder << 1u8;
  match twice.cmp(denom) {
    Ordering::Greater => rounded += 1,
    Ordering::Equal if rounded & 1 == 1 => rounded += 1,
    _ => {}
  }
  rounded
}

impl SqlDecimal {
  /// Builds an inline finite decimal when `(coef, scale)` fits `Small`, or spills to `Big`.
  #[inline]
  pub fn small(coef: i128, scale: i16) -> Self {
    if let Some(small) = SmallDecimal::new(coef, scale) {
      Self::Small(small)
    } else if scale < 0
      && (-MAX_SMALL_SCALE..0).contains(&scale)
      && let Some(scaled) = coef.checked_mul(POW10[(-scale) as usize])
    {
      Self::Small(SmallDecimal::from_validated(scaled, 0))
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
        return Self::Small(SmallDecimal::from_validated(coef, exp as i16));
      }
      if (-i64::from(MAX_SMALL_SCALE)..0).contains(&exp)
        && let Some(scaled) = coef.checked_mul(POW10[(-exp) as usize])
      {
        return Self::Small(SmallDecimal::from_validated(scaled, 0));
      }
    }
    Self::Big(Box::new(value))
  }

  /// Whether the value is finite.
  #[inline]
  pub const fn is_finite(&self) -> bool {
    matches!(self, Self::Small(_) | Self::Big(_))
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
    matches!(self, Self::Small(_))
  }

  /// Decimal scale of a finite value, or `None` for `NaN` and infinities.
  #[inline]
  pub fn scale(&self) -> Option<i64> {
    match self {
      Self::Small(small) => Some(i64::from(small.scale())),
      Self::Big(value) => Some(value.as_bigint_and_exponent().1),
      _ => None,
    }
  }

  /// Whether the finite value is numerically zero.
  #[inline]
  pub fn is_zero(&self) -> bool {
    match self {
      Self::Small(small) => small.coef() == 0,
      Self::Big(value) => value.is_zero(),
      _ => false,
    }
  }

  /// Whether the finite value is strictly negative.
  #[inline]
  pub fn is_negative(&self) -> bool {
    match self {
      Self::Small(small) => small.coef() < 0,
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
      Self::Small(small) => Some(BigDecimal::new(
        BigInt::from(small.coef()),
        i64::from(small.scale()),
      )),
      Self::Big(value) => Some((**value).clone()),
      _ => None,
    }
  }

  /// Unscaled integer and decimal exponent of a finite value.
  ///
  /// The represented value is `unscaled * 10^(-exponent)`.
  pub fn unscaled(&self) -> Option<(BigInt, i64)> {
    match self {
      Self::Small(small) => Some((BigInt::from(small.coef()), i64::from(small.scale()))),
      Self::Big(value) => Some(value.as_bigint_and_exponent()),
      _ => None,
    }
  }

  /// Converts to `i128`, truncating fractional digits toward zero.
  pub fn to_i128_trunc(&self) -> Option<i128> {
    match self {
      Self::Small(small) => {
        let coef = small.coef();
        let scale = small.scale();
        if scale == 0 {
          Some(coef)
        } else if let Ok(s) = usize::try_from(scale)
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

  /// Truncates a finite value toward zero into `u128`, returning `None` when
  /// the truncated magnitude is negative or does not fit.
  ///
  /// `-0.5` and `Big(-0.5)` both truncate to `0`, matching `to_i128_trunc`
  /// followed by a checked cast.
  pub fn to_u128_trunc(&self) -> Option<u128> {
    match self {
      Self::Small(small) => {
        let coef = small.coef();
        let scale = small.scale();
        let trunc = if scale == 0 {
          coef
        } else if let Ok(s) = usize::try_from(scale)
          && let Some(&div) = POW10.get(s)
        {
          coef / div
        } else {
          self.to_big_decimal().and_then(|d| d.to_i128())?
        };
        u128::try_from(trunc).ok()
      }
      Self::Big(value) => {
        if value.is_negative() {
          if value.as_ref() > &BigDecimal::from(-1) {
            Some(0)
          } else {
            None
          }
        } else {
          value.to_u128()
        }
      }
      _ => None,
    }
  }

  /// Converts a finite value to `f64`, or maps special values to float equivalents.
  pub fn to_f64_lossy(&self) -> Option<f64> {
    match self {
      Self::Small(small) => {
        let coef = small.coef();
        let scale = small.scale();
        if scale == 0 {
          // Integer to float conversion is already correctly rounded.
          Some(coef as f64)
        } else {
          Some(decimal_to_f64(&BigInt::from(coef), i64::from(scale)))
        }
      }
      Self::Big(value) => {
        let (unscaled, scale) = value.as_bigint_and_exponent();
        Some(decimal_to_f64(&unscaled, scale))
      }
      Self::NaN => Some(f64::NAN),
      Self::Infinity => Some(f64::INFINITY),
      Self::NegInfinity => Some(f64::NEG_INFINITY),
    }
  }

  /// Rounds a finite value to `scale` fractional digits, half away from zero.
  ///
  /// This matches PostgreSQL `round(numeric, scale)`. Digits are zero-padded
  /// on the right and rounded half away from zero when the scale shrinks.
  /// `NaN` and infinities are returned unchanged. `scale` is clamped to
  /// PostgreSQL's legal range so an untrusted value cannot force a
  /// multi-gigabyte allocation.
  pub fn round(&self, scale: i64) -> Self {
    let scale = scale.clamp(MIN_NUMERIC_SCALE, MAX_FRACTION_DIGIT_LEN as i64);
    match self {
      Self::Small(small) => {
        let coef = small.coef();
        let cur_scale = small.scale();
        if let Ok(target) = i16::try_from(scale)
          && (0..=MAX_SMALL_SCALE).contains(&target)
        {
          if target == cur_scale {
            return Self::Small(SmallDecimal::from_validated(coef, target));
          }
          if target > cur_scale {
            let diff = (target - cur_scale) as usize;
            if let Some(&multiplier) = POW10.get(diff)
              && let Some(scaled) = coef.checked_mul(multiplier)
            {
              return Self::Small(SmallDecimal::from_validated(scaled, target));
            }
          } else {
            let diff = (cur_scale - target) as usize;
            if let Some(&divisor) = POW10.get(diff) {
              let rounded = round_half_away(coef, divisor);
              return Self::Small(SmallDecimal::from_validated(rounded, target));
            }
          }
        }
        let big = BigDecimal::new(BigInt::from(coef), i64::from(cur_scale));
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
      Self::Small(small) => {
        let coef = small.coef();
        match coef.checked_neg() {
          Some(neg) => Self::Small(SmallDecimal::from_validated(neg, small.scale())),
          None => Self::Big(Box::new(-BigDecimal::new(
            BigInt::from(coef),
            i64::from(small.scale()),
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
      Self::Small(small) => {
        let coef_val = small.coef();
        if coef_val >= 0 {
          Self::Small(*small)
        } else {
          match coef_val.checked_neg() {
            Some(pos) => Self::Small(SmallDecimal::from_validated(pos, small.scale())),
            None => Self::Big(Box::new(-BigDecimal::new(
              BigInt::from(coef_val),
              i64::from(small.scale()),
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
      (Self::Small(l), Self::Small(r)) => {
        let (lc, rc) = (l.coef(), r.coef());
        let (target_scale, scaled_l, scaled_r) = align_small(lc, l.scale(), rc, r.scale());
        if let (Some(l), Some(r)) = (scaled_l, scaled_r)
          && let Some(sum) = l.checked_add(r)
        {
          return Self::Small(SmallDecimal::from_validated(sum, target_scale));
        }
        Self::finite(
          BigDecimal::new(BigInt::from(lc), i64::from(l.scale()))
            + BigDecimal::new(BigInt::from(rc), i64::from(r.scale())),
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
      (Self::Small(l), Self::Small(r)) => {
        let (lc, rc) = (l.coef(), r.coef());
        let (target_scale, scaled_l, scaled_r) = align_small(lc, l.scale(), rc, r.scale());
        if let (Some(l), Some(r)) = (scaled_l, scaled_r)
          && let Some(diff) = l.checked_sub(r)
        {
          return Self::Small(SmallDecimal::from_validated(diff, target_scale));
        }
        Self::finite(
          BigDecimal::new(BigInt::from(lc), i64::from(l.scale()))
            - BigDecimal::new(BigInt::from(rc), i64::from(r.scale())),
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
      (Self::Small(l), Self::Small(r)) => {
        let (lc, rc) = (l.coef(), r.coef());
        if let Some(target_scale) = l.scale().checked_add(r.scale())
          && target_scale <= MAX_SMALL_SCALE
          && let Some(prod) = lc.checked_mul(rc)
        {
          return Self::Small(SmallDecimal::from_validated(prod, target_scale));
        }
        Self::finite(
          BigDecimal::new(BigInt::from(lc), i64::from(l.scale()))
            * BigDecimal::new(BigInt::from(rc), i64::from(r.scale())),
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
        return Some(Self::Small(SmallDecimal::ZERO));
      }
      if rhs.is_zero() {
        return None;
      }
      return Some(arith::sign_product(self, rhs));
    }
    if rhs.is_zero() {
      return None;
    }
    if let (Self::Big(l), Self::Big(r)) = (self, rhs) {
      return Some(Self::finite(l.as_ref() / r.as_ref()));
    }
    if let (Self::Small(l), Self::Small(r)) = (self, rhs) {
      let (lc, rc) = (l.coef(), r.coef());
      if lc == 0 {
        return Some(Self::Small(SmallDecimal::ZERO));
      }
      if let Some(fast) = try_small_exact_div(lc, l.scale(), rc, r.scale()) {
        return Some(fast);
      }
    }
    let lb = self.to_big_decimal()?;
    let rb = rhs.to_big_decimal()?;
    Some(Self::finite(lb / rb))
  }

  /// PostgreSQL `numeric_mod_safe` semantics.
  pub fn rem_ref(&self, rhs: &Self) -> Option<Self> {
    if self.is_nan() || rhs.is_nan() {
      return Some(Self::NaN);
    }
    // A zero divisor is an error for every non-NaN dividend, including
    // infinities; this matches PostgreSQL `numeric_mod_safe` and `div_ref`.
    if rhs.is_zero() {
      return None;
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
    if let (Self::Small(l), Self::Small(r)) = (self, rhs) {
      let (lc, rc) = (l.coef(), r.coef());
      let (target_scale, scaled_l, scaled_r) = align_small(lc, l.scale(), rc, r.scale());
      if let (Some(l), Some(r)) = (scaled_l, scaled_r)
        && let Some(rem) = l.checked_rem(r)
      {
        return Some(Self::Small(SmallDecimal::from_validated(rem, target_scale)));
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
      Self::Small(small) => write_small_text(out, small.coef(), small.scale()),
      Self::Big(value) => {
        let mut sink = VecTextSink(out);
        let _ = value.write_plain_string(&mut sink);
      }
    }
  }

  /// Appends a normalized byte key whose equality matches [`Ord`].
  ///
  /// Trailing fractional zeros are stripped so `1`, `1.0` and `1.00` share one
  /// key, which lets array containment use a hash set.
  pub(crate) fn canonical_key(&self) -> Vec<u8> {
    let mut out = Vec::with_capacity(24);
    self.write_canonical_bytes(&mut out);
    out
  }

  /// Appends the normalized equality key form into `out`.
  pub(crate) fn write_canonical_bytes(&self, out: &mut Vec<u8>) {
    match self {
      Self::NaN => out.extend_from_slice(b"NaN"),
      Self::Infinity => out.extend_from_slice(b"Inf"),
      Self::NegInfinity => out.extend_from_slice(b"-Inf"),
      Self::Small(small) => {
        let mut coef = small.coef();
        // Every zero representation collapses to one key regardless of scale.
        if coef == 0 {
          out.extend_from_slice(b"0e0");
          return;
        }
        let mut exp = -i64::from(small.scale());
        while coef % 10 == 0 {
          coef /= 10;
          exp += 1;
        }
        out.extend_from_slice(Buffer::new().format(coef).as_bytes());
        out.push(b'e');
        out.extend_from_slice(Buffer::new().format(exp).as_bytes());
      }
      Self::Big(value) => {
        if value.is_zero() {
          out.extend_from_slice(b"0e0");
          return;
        }
        let (bigint, exp) = value.as_bigint_and_exponent();
        let (mut digit_text, mut exp) = (bigint.to_str_radix(10), exp);
        let trimmed = digit_text.trim_end_matches('0').len();
        if trimmed < digit_text.len() {
          let removed = (digit_text.len() - trimmed) as i64;
          digit_text.truncate(trimmed);
          exp -= removed;
        }
        out.extend_from_slice(digit_text.as_bytes());
        out.push(b'e');
        out.extend_from_slice(Buffer::new().format(-exp).as_bytes());
      }
    }
  }

  /// Ordering rank used after the finite branch.
  const fn rank(&self) -> u8 {
    match self {
      Self::NegInfinity => 0,
      Self::Small(_) | Self::Big(_) => 1,
      Self::Infinity => 2,
      Self::NaN => 3,
    }
  }
}

impl fmt::Display for SqlDecimal {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::NaN => f.write_str("NaN"),
      Self::Infinity => f.write_str("Infinity"),
      Self::NegInfinity => f.write_str("-Infinity"),
      Self::Small(small) => fmt_small_text(f, small.coef(), small.scale()),
      Self::Big(value) => value.write_plain_string(f),
    }
  }
}

impl PartialEq for SqlDecimal {
  fn eq(&self, other: &Self) -> bool {
    self.cmp(other) == Ordering::Equal
  }
}

impl Eq for SqlDecimal {}

impl Ord for SqlDecimal {
  fn cmp(&self, other: &Self) -> Ordering {
    match (self, other) {
      (Self::Small(l), Self::Small(r)) => cmp_small(l.coef(), l.scale(), r.coef(), r.scale()),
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

impl PartialOrd for SqlDecimal {
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

const _: () = assert!(size_of::<SqlDecimal>() <= 32);
