//! Canonical PostgreSQL `numeric` partition keys supporting arbitrary precision
//! and non-finite values (`-Infinity`, `Infinity`, `NaN`).

use core::{
  cmp::Ordering,
  hash::{Hash, Hasher},
  str::FromStr,
};

use anydb_base::SqlDecimal;
use anydb_hash::SipHash24;
use anydb_tuple::{KeyBuf, encode_numeric_key_into, encode_small_numeric_key_into};

use crate::{
  error::{Error, Result},
  value::usize_to_u64_sat,
};

/// Canonical PostgreSQL `numeric` partition key supporting arbitrary precision
/// and non-finite values (`-Infinity`, `Infinity`, `NaN`).
///
/// Finite values that fit `(i128, u32)` after trailing-zero normalization stay
/// inline without heap allocation; wider values keep their normalized
/// [`SqlDecimal`] and order-preserving byte key.
#[derive(Debug, Clone)]
pub struct DecimalKey(DecimalRepr);

#[derive(Debug, Clone)]
enum DecimalRepr {
  NegInfinity,
  Small {
    mantissa: i128,
    scale: u32,
  },
  Big {
    canonical_key: Vec<u8>,
    sql: SqlDecimal,
  },
  Infinity,
  NaN,
}

impl DecimalRepr {
  const fn tag(&self) -> u8 {
    match self {
      Self::NegInfinity => 0,
      Self::Small { .. } => 1,
      Self::Big { .. } => 2,
      Self::Infinity => 3,
      Self::NaN => 4,
    }
  }
}

impl DecimalKey {
  /// Builds one finite decimal value with trailing fractional zeros removed.
  ///
  /// Normalizing here keeps `PartialEq`, `Eq`, and `Hash` canonical, so `1.50`
  /// and `1.5` are one value with one hash. Zero always becomes `(0, 0)`.
  pub const fn new(mut mantissa: i128, mut scale: u32) -> Self {
    if mantissa == 0 {
      return Self(DecimalRepr::Small {
        mantissa: 0,
        scale: 0,
      });
    }
    while scale > 0 && mantissa % 10 == 0 {
      mantissa /= 10;
      scale -= 1;
    }
    Self(DecimalRepr::Small { mantissa, scale })
  }

  /// Negative infinity sentinel (`-Infinity`).
  pub const fn neg_infinity() -> Self {
    Self(DecimalRepr::NegInfinity)
  }

  /// Positive infinity sentinel (`Infinity`).
  pub const fn infinity() -> Self {
    Self(DecimalRepr::Infinity)
  }

  /// Not-a-number sentinel (`NaN`).
  pub const fn nan() -> Self {
    Self(DecimalRepr::NaN)
  }

  /// Converts a [`SqlDecimal`] into a normalized [`DecimalKey`].
  pub fn try_from_sql_decimal(value: &SqlDecimal) -> Result<Self> {
    match value {
      SqlDecimal::NegInfinity => Ok(Self::neg_infinity()),
      SqlDecimal::Infinity => Ok(Self::infinity()),
      SqlDecimal::NaN => Ok(Self::nan()),
      _ if value.is_zero() => Ok(Self::new(0, 0)),
      SqlDecimal::Small(small) => {
        if let Ok(scale) = u32::try_from(small.scale()) {
          Ok(Self::new(small.coef(), scale))
        } else {
          Self::build_big(value.clone())
        }
      }
      SqlDecimal::Big(big) => {
        let (bigint, exp) = big.normalized().as_bigint_and_exponent();
        if let Ok(mut mantissa) = i128::try_from(&bigint) {
          if let Ok(scale) = u32::try_from(exp) {
            return Ok(Self::new(mantissa, scale));
          }
          if exp < 0 {
            let mut remaining = exp;
            let mut fits = true;
            while remaining < 0 {
              if let Some(next) = mantissa.checked_mul(10) {
                mantissa = next;
                remaining += 1;
              } else {
                fits = false;
                break;
              }
            }
            if fits {
              return Ok(Self::new(mantissa, 0));
            }
          }
        }
        Self::build_big(SqlDecimal::Big(Box::new(big.normalized())))
      }
    }
  }

  fn build_big(sql: SqlDecimal) -> Result<Self> {
    let mut canonical_key = Vec::new();
    encode_numeric_key_into(&sql, &mut canonical_key)
      .map_err(|_| Error::InvalidBound("numeric partition key exponent out of range"))?;
    Ok(Self(DecimalRepr::Big { canonical_key, sql }))
  }

  /// Converts this key back to a [`SqlDecimal`], failing explicitly when a
  /// normalized `u32` scale exceeds `i16::MAX`.
  pub fn try_to_sql_decimal(&self) -> Result<SqlDecimal> {
    match &self.0 {
      DecimalRepr::NegInfinity => Ok(SqlDecimal::NegInfinity),
      DecimalRepr::Infinity => Ok(SqlDecimal::Infinity),
      DecimalRepr::NaN => Ok(SqlDecimal::NaN),
      DecimalRepr::Small { mantissa, scale } => {
        let Ok(scale_i16) = i16::try_from(*scale) else {
          return Err(Error::InvalidBound(
            "numeric partition key scale exceeds SqlDecimal range",
          ));
        };
        Ok(SqlDecimal::small(*mantissa, scale_i16))
      }
      DecimalRepr::Big { sql, .. } => Ok(sql.clone()),
    }
  }

  /// Whether this decimal is finite.
  pub const fn is_finite(&self) -> bool {
    matches!(self.0, DecimalRepr::Small { .. } | DecimalRepr::Big { .. })
  }

  /// Whether this decimal is `NaN`.
  pub const fn is_nan(&self) -> bool {
    matches!(self.0, DecimalRepr::NaN)
  }

  /// Whether this decimal is positive or negative infinity.
  pub const fn is_infinite(&self) -> bool {
    matches!(self.0, DecimalRepr::NegInfinity | DecimalRepr::Infinity)
  }

  /// Signed inline mantissa (`0` for non-finite or wider than 128-bit decimals).
  ///
  /// Retained temporarily for `db/pg/engine/src/catalog_store/tier2_codec.rs`.
  pub const fn mantissa(&self) -> i128 {
    match self.0 {
      DecimalRepr::Small { mantissa, .. } => mantissa,
      _ => 0,
    }
  }

  /// Fractional scale (`0` for non-finite or wider than 128-bit decimals).
  ///
  /// Retained temporarily for `db/pg/engine/src/catalog_store/tier2_codec.rs`.
  pub const fn scale(&self) -> u32 {
    match self.0 {
      DecimalRepr::Small { scale, .. } => scale,
      _ => 0,
    }
  }

  pub(crate) fn write_hash_preimage(&self, hasher: &mut SipHash24) {
    match &self.0 {
      DecimalRepr::NegInfinity => hasher.write(&[0x00]),
      DecimalRepr::Small { mantissa, scale } => {
        hasher.write(&mantissa.to_be_bytes());
        hasher.write(&scale.to_be_bytes());
      }
      DecimalRepr::Infinity => hasher.write(&[0x02]),
      DecimalRepr::NaN => hasher.write(&[0x03]),
      DecimalRepr::Big { canonical_key, .. } => {
        hasher.write(&[0x04]);
        let len = usize_to_u64_sat(canonical_key.len());
        hasher.write(&len.to_be_bytes());
        hasher.write(canonical_key);
      }
    }
  }
}

impl FromStr for DecimalKey {
  type Err = Error;

  fn from_str(s: &str) -> Result<Self> {
    let dec = s
      .parse::<SqlDecimal>()
      .map_err(|_| Error::InvalidBound("invalid numeric partition key"))?;
    Self::try_from_sql_decimal(&dec)
  }
}

impl PartialEq for DecimalKey {
  fn eq(&self, other: &Self) -> bool {
    self.cmp(other) == Ordering::Equal
  }
}

impl Eq for DecimalKey {}

impl Hash for DecimalKey {
  fn hash<H: Hasher>(&self, state: &mut H) {
    state.write_u8(self.0.tag());
    match &self.0 {
      DecimalRepr::Small { mantissa, scale } => {
        mantissa.hash(state);
        scale.hash(state);
      }
      DecimalRepr::Big { canonical_key, .. } => canonical_key.hash(state),
      DecimalRepr::NegInfinity | DecimalRepr::Infinity | DecimalRepr::NaN => {}
    }
  }
}

impl PartialOrd for DecimalKey {
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

impl Ord for DecimalKey {
  fn cmp(&self, other: &Self) -> Ordering {
    match (&self.0, &other.0) {
      (
        DecimalRepr::Small {
          mantissa: l_m,
          scale: l_s,
        },
        DecimalRepr::Small {
          mantissa: r_m,
          scale: r_s,
        },
      ) => match l_s.cmp(r_s) {
        Ordering::Equal => l_m.cmp(r_m),
        // Only the coarser scale is widened; dividing the finer one would
        // truncate and break `Ord` transitivity.
        Ordering::Less => compare_scaled(*l_m, *r_m, *r_s - *l_s),
        Ordering::Greater => compare_scaled(*r_m, *l_m, *l_s - *r_s).reverse(),
      },
      (
        DecimalRepr::Big {
          canonical_key: l, ..
        },
        DecimalRepr::Big {
          canonical_key: r, ..
        },
      ) => l.cmp(r),
      (
        DecimalRepr::Small {
          mantissa: l_m,
          scale: l_s,
        },
        DecimalRepr::Big {
          canonical_key: r, ..
        },
      ) => cmp_small_against_big_key(*l_m, *l_s, r.as_slice()),
      (
        DecimalRepr::Big {
          canonical_key: l, ..
        },
        DecimalRepr::Small {
          mantissa: r_m,
          scale: r_s,
        },
      ) => cmp_small_against_big_key(*r_m, *r_s, l.as_slice()).reverse(),
      _ => self.0.tag().cmp(&other.0.tag()),
    }
  }
}

/// Compares one inline `(mantissa, scale)` against an already Base-100 BCD
/// encoded `Big` key without heap allocation (`KeyBuf` inline capacity 64 > max
/// 30-byte `i128` Base-100 key).
fn cmp_small_against_big_key(mantissa: i128, scale: u32, big_key: &[u8]) -> Ordering {
  let mut buf = KeyBuf::new();
  match encode_small_numeric_key_into(mantissa, scale, &mut buf) {
    Ok(()) => buf.as_slice().cmp(big_key),
    // Unreachable for `(i128, u32)`: scale fits in `u32` and pairs <= 20.
    Err(_err) => {
      if mantissa < 0 {
        Ordering::Less
      } else {
        Ordering::Greater
      }
    }
  }
}

/// Largest power of ten whose value still fits in `i128`.
const MAX_SAFE_POW10: u32 = 38;

/// Compares `left * 10^diff` against `right` without overflowing.
///
/// The exponent is widened in safe chunks. Once a chunk overflows, the product
/// magnitude already exceeds every `i128`, so the sign of `left` decides
/// against the bounded `right`.
fn compare_scaled(left: i128, right: i128, diff: u32) -> Ordering {
  if left == 0 {
    return 0_i128.cmp(&right);
  }
  let mut value = left;
  let mut remaining = diff;
  while remaining > 0 {
    let step = remaining.min(MAX_SAFE_POW10);
    match 10_i128
      .checked_pow(step)
      .and_then(|factor| value.checked_mul(factor))
    {
      Some(next) => {
        value = next;
        remaining -= step;
      }
      None => {
        return if value > 0 {
          Ordering::Greater
        } else {
          Ordering::Less
        };
      }
    }
  }
  value.cmp(&right)
}
