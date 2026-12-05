//! PostgreSQL `numeric`: an arbitrary-precision decimal plus `NaN` and both
//! infinities, with an inline 38-digit fast path for OLTP/OLAP hot paths.

use itoa::Buffer;
mod arith;
mod parse;
mod small;

use core::{cmp::Ordering, fmt};

use arith::{special_add, special_mul, special_sub};
use bigdecimal::{BigDecimal, RoundingMode, Signed, ToPrimitive, Zero, num_bigint::BigInt};
pub use small::{CompactI128, CompactU128, MAX_SMALL_SCALE};
use small::{
  POW10, VecTextSink, align_small, cmp_small, fmt_small_text, round_half_away, try_small_exact_div,
  write_small_text,
};

/// PostgreSQL maximum number of digits after the decimal point.
const MAX_FRACTION_DIGIT_LEN: usize = 16_383;

/// Lowest scale PostgreSQL accepts for an explicit numeric typmod.
const MIN_NUMERIC_SCALE: i64 = -1000;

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
  Small {
    /// Signed unscaled coefficient stored 8-byte aligned.
    coef: CompactI128,
    /// Non-negative fractional scale in `0..=38`.
    scale: i16,
  },
  /// Heap-backed arbitrary-precision decimal outside the [`Self::Small`] range.
  Big(Box<BigDecimal>),
}

impl SqlDecimal {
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

  /// Truncates a finite value toward zero into `u128`, returning `None` when
  /// the truncated magnitude is negative or does not fit.
  ///
  /// `-0.5` and `Big(-0.5)` both truncate to `0`, matching `to_i128_trunc`
  /// followed by a checked cast.
  pub fn to_u128_trunc(&self) -> Option<u128> {
    match self {
      Self::Small { coef, scale } => {
        let coef = coef.get();
        let trunc = if *scale == 0 {
          coef
        } else if let Ok(s) = usize::try_from(*scale)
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
  /// the scale shrinks. `NaN` and infinities are returned unchanged. `scale`
  /// is clamped to PostgreSQL's legal range so an untrusted value cannot force
  /// a multi-gigabyte allocation.
  pub fn with_scale(&self, scale: i64) -> Self {
    let scale = scale.clamp(MIN_NUMERIC_SCALE, MAX_FRACTION_DIGIT_LEN as i64);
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
      return Some(arith::sign_product(self, rhs));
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
      if let Some(fast) = try_small_exact_div(lc, *ls, rc, *rs) {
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
        let mut sink = VecTextSink(out);
        let _ = value.write_plain_string(&mut sink);
      }
    }
  }

  /// Appends a normalized byte key whose equality matches [`Ord`].
  ///
  /// Trailing fractional zeros are stripped so `1`, `1.0` and `1.00` share one
  /// key, which lets array containment use a hash set.
  pub fn canonical_key(&self) -> Vec<u8> {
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
      Self::Small { coef, scale } => {
        let mut coef = coef.get();
        // Every zero representation collapses to one key regardless of scale.
        if coef == 0 {
          out.extend_from_slice(b"0e0");
          return;
        }
        let mut exp = -i64::from(*scale);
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
      Self::Small { .. } | Self::Big(_) => 1,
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
      Self::Small { coef, scale } => fmt_small_text(f, coef.get(), *scale),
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

impl PartialOrd for SqlDecimal {
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}
