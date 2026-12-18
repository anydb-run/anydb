//! Decimal comparison fallback for numbers outside the `SqlDecimal` range.

use core::cmp::Ordering;

use itoa::Buffer;

/// Compares two decimal tokens exactly when [`SqlDecimal`](crate::numeric::SqlDecimal)
/// cannot represent them.
///
/// Both sides come from validated JSON number tokens or from
/// `SqlDecimal::write_canonical_bytes`, so the parse never fails and no raw
/// byte fallback is needed.
pub(super) fn cmp_decimal_text(left: &[u8], right: &[u8]) -> Ordering {
  DecKey::parse(left).cmp(&DecKey::parse(right))
}

/// Appends the canonical equality key of a JSON number token that
/// [`SqlDecimal`](crate::numeric::SqlDecimal) cannot represent.
///
/// The `[-]<trimmed_sig>e<exp>` form matches
/// [`SqlDecimal::write_canonical_bytes`](crate::numeric::SqlDecimal::write_canonical_bytes),
/// so a value with a huge exponent keys the same as its normalized finite
/// equivalent.
pub(super) fn write_canonical_decimal_text(raw: &[u8], out: &mut Vec<u8>) {
  let key = DecKey::parse(raw);
  let DecKey {
    negative,
    zero,
    point,
    digit,
  } = key;
  if zero {
    out.extend_from_slice(b"0e0");
    return;
  }
  let trim_len = digit.iter().rposition(|&d| d != 0).map_or(0, |idx| idx + 1);
  let exp = point.add_delta(-(trim_len as i128));
  if negative {
    out.push(b'-');
  }
  out.extend(digit[..trim_len].iter().map(|&d| b'0' + d));
  out.push(b'e');
  write_dec_exp(&exp, out);
}

/// Appends an exact decimal exponent without allocating a string.
fn write_dec_exp(exp: &DecExp, out: &mut Vec<u8>) {
  match exp {
    DecExp::Small(value) => out.extend_from_slice(Buffer::new().format(*value).as_bytes()),
    DecExp::Big { neg, digit } => {
      if *neg {
        out.push(b'-');
      }
      out.extend(digit.iter().map(|&d| b'0' + d));
    }
  }
}

/// Largest decimal digit count whose value still fits below `10^37`.
const SMALL_DIGIT_MAX: usize = 37;
/// Exclusive upper bound of the exact `i128` representation.
const SMALL_LIMIT: u128 = 10_u128.pow(SMALL_DIGIT_MAX as u32);

/// Exact decimal exponent.
///
/// A value below `10^37` uses at most 37 decimal digits and fits in `i128`.
/// Larger magnitudes keep their canonical big-endian decimal digits so the
/// comparison never saturates at `i64::MAX` or `i128::MAX`.
#[derive(PartialEq, Eq)]
enum DecExp {
  Small(i128),
  Big { neg: bool, digit: Vec<u8> },
}

impl DecExp {
  /// Normalizes `value` into the smallest exact representation.
  fn from_i128(value: i128) -> Self {
    // The magnitude comparison decides `Small` before any decimal digit is
    // materialized, so the common path performs no heap allocation.
    if value.unsigned_abs() < SMALL_LIMIT {
      return Self::Small(value);
    }
    let (neg, mut mag) = if value < 0 {
      (true, value.unsigned_abs())
    } else {
      (false, value as u128)
    };
    let mut digit = Vec::new();
    loop {
      digit.push((mag % 10) as u8);
      mag /= 10;
      if mag == 0 {
        break;
      }
    }
    digit.reverse();
    Self::Big { neg, digit }
  }

  /// Normalizes an unsigned decimal magnitude with a sign.
  fn canonical(neg: bool, digit: Vec<u8>) -> Self {
    if digit.len() <= SMALL_DIGIT_MAX {
      let mut value = 0_i128;
      for &d in &digit {
        value = value * 10 + i128::from(d);
      }
      Self::Small(if neg { -value } else { value })
    } else {
      Self::Big { neg, digit }
    }
  }

  /// Adds the small mantissa adjustment `int_digit - leading`.
  fn add_delta(self, delta: i128) -> Self {
    if delta == 0 {
      return self;
    }
    match self {
      Self::Small(value) => Self::from_i128(value + delta),
      Self::Big { neg, digit } => {
        let delta_neg = delta < 0;
        let delta_digit = decimal_digit(delta.unsigned_abs());
        if neg == delta_neg {
          Self::canonical(neg, dec_add(&digit, &delta_digit))
        } else {
          match cmp_magnitude(&digit, &delta_digit) {
            Ordering::Equal => Self::Small(0),
            Ordering::Greater => Self::canonical(neg, dec_sub(&digit, &delta_digit)),
            Ordering::Less => Self::canonical(delta_neg, dec_sub(&delta_digit, &digit)),
          }
        }
      }
    }
  }
}

impl Ord for DecExp {
  fn cmp(&self, other: &Self) -> Ordering {
    match (self, other) {
      (Self::Small(left), Self::Small(right)) => left.cmp(right),
      // `Small` stays inside `(-10^37, 10^37)`, so the sign of a `Big` peer
      // decides the order without inspecting its digits.
      (Self::Small(_), Self::Big { neg, .. }) => {
        if *neg {
          Ordering::Greater
        } else {
          Ordering::Less
        }
      }
      (Self::Big { neg, .. }, Self::Small(_)) => {
        if *neg {
          Ordering::Less
        } else {
          Ordering::Greater
        }
      }
      (
        Self::Big {
          neg: left_neg,
          digit: left_digit,
        },
        Self::Big {
          neg: right_neg,
          digit: right_digit,
        },
      ) => {
        if left_neg != right_neg {
          return if *left_neg {
            Ordering::Less
          } else {
            Ordering::Greater
          };
        }
        let magnitude = cmp_magnitude(left_digit, right_digit);
        if *left_neg {
          magnitude.reverse()
        } else {
          magnitude
        }
      }
    }
  }
}

impl PartialOrd for DecExp {
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

/// Canonical big-endian decimal digits of a non-negative integer.
fn decimal_digit(mut value: u128) -> Vec<u8> {
  let mut digit = Vec::new();
  loop {
    digit.push((value % 10) as u8);
    value /= 10;
    if value == 0 {
      break;
    }
  }
  digit.reverse();
  digit
}

/// Compares two canonical big-endian magnitudes.
fn cmp_magnitude(left: &[u8], right: &[u8]) -> Ordering {
  left.len().cmp(&right.len()).then_with(|| left.cmp(right))
}

/// Adds two canonical big-endian magnitudes.
fn dec_add(left: &[u8], right: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(left.len().max(right.len()) + 1);
  let mut carry = 0_u8;
  let mut left_idx = left.len();
  let mut right_idx = right.len();
  while left_idx > 0 || right_idx > 0 || carry > 0 {
    let mut sum = carry;
    if left_idx > 0 {
      left_idx -= 1;
      sum += left[left_idx];
    }
    if right_idx > 0 {
      right_idx -= 1;
      sum += right[right_idx];
    }
    carry = sum / 10;
    out.push(sum % 10);
  }
  out.reverse();
  out
}

/// Subtracts `right` from `left`, which must not be smaller.
fn dec_sub(left: &[u8], right: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(left.len());
  let mut borrow = 0_i8;
  let mut left_idx = left.len();
  let mut right_idx = right.len();
  while left_idx > 0 {
    left_idx -= 1;
    // Every stored digit is in `0..=9`, so the narrowing conversion is exact.
    let mut diff = left[left_idx] as i8 - borrow;
    if right_idx > 0 {
      right_idx -= 1;
      diff -= right[right_idx] as i8;
    }
    if diff < 0 {
      diff += 10;
      borrow = 1;
    } else {
      borrow = 0;
    }
    out.push(diff as u8);
  }
  out.reverse();
  let leading = out.iter().position(|&d| d != 0).unwrap_or(out.len());
  out.drain(..leading);
  out
}

#[derive(PartialEq, Eq)]
struct DecKey {
  negative: bool,
  zero: bool,
  point: DecExp,
  digit: Vec<u8>,
}

impl DecKey {
  /// Parses one validated JSON number token or canonical decimal key.
  fn parse(raw: &[u8]) -> Self {
    let mut idx = 0_usize;
    let negative = match raw.first() {
      Some(b'-') => {
        idx = 1;
        true
      }
      Some(b'+') => {
        idx = 1;
        false
      }
      _ => false,
    };
    let mut digit = Vec::with_capacity(raw.len());
    let mut int_digit = 0_usize;
    let mut seen_dot = false;
    while idx < raw.len() {
      let byte = raw[idx];
      if byte.is_ascii_digit() {
        if !seen_dot {
          int_digit += 1;
        }
        digit.push(byte - b'0');
        idx += 1;
      } else if byte == b'.' && !seen_dot {
        seen_dot = true;
        idx += 1;
      } else {
        break;
      }
    }
    let mut exp_neg = false;
    let mut exp_digit: Vec<u8> = Vec::new();
    if idx < raw.len() && matches!(raw[idx], b'e' | b'E') {
      idx += 1;
      match raw.get(idx) {
        Some(b'-') => {
          exp_neg = true;
          idx += 1;
        }
        Some(b'+') => idx += 1,
        _ => {}
      }
      let mut significant = false;
      while idx < raw.len() && raw[idx].is_ascii_digit() {
        let digit = raw[idx] - b'0';
        if significant || digit != 0 {
          significant = true;
          exp_digit.push(digit);
        }
        idx += 1;
      }
    }
    let leading = digit.iter().position(|&d| d != 0).unwrap_or(digit.len());
    let zero = leading == digit.len();
    if !zero {
      digit.drain(..leading);
    }
    let exp = if exp_digit.len() <= SMALL_DIGIT_MAX {
      let mut value = 0_i128;
      for &d in &exp_digit {
        value = value * 10 + i128::from(d);
      }
      DecExp::Small(if exp_neg { -value } else { value })
    } else {
      DecExp::Big {
        neg: exp_neg,
        digit: exp_digit,
      }
    };
    // `int_digit` and `leading` never exceed the token length, so the
    // adjustment cannot overflow `i128`.
    let delta = int_digit as i128 - leading as i128;
    Self {
      negative: negative && !zero,
      zero,
      point: exp.add_delta(delta),
      digit,
    }
  }
}

impl Ord for DecKey {
  fn cmp(&self, other: &Self) -> Ordering {
    if self.zero && other.zero {
      return Ordering::Equal;
    }
    // Zero is above every negative value and below every positive one.
    if self.zero {
      return if other.negative {
        Ordering::Greater
      } else {
        Ordering::Less
      };
    }
    if other.zero {
      return if self.negative {
        Ordering::Less
      } else {
        Ordering::Greater
      };
    }
    if self.negative != other.negative {
      return if self.negative {
        Ordering::Less
      } else {
        Ordering::Greater
      };
    }
    let magnitude = self.point.cmp(&other.point).then_with(|| {
      let common = self.digit.len().min(other.digit.len());
      for idx in 0..common {
        let ord = self.digit[idx].cmp(&other.digit[idx]);
        if ord != Ordering::Equal {
          return ord;
        }
      }
      let tail = |digit: &[u8]| -> Ordering {
        if digit.iter().any(|&d| d != 0) {
          Ordering::Greater
        } else {
          Ordering::Equal
        }
      };
      // The longer mantissa has extra digits past the common prefix; a zero
      // tail keeps both magnitudes equal.
      match self.digit.len().cmp(&other.digit.len()) {
        Ordering::Less => tail(&other.digit[common..]).reverse(),
        Ordering::Greater => tail(&self.digit[common..]),
        Ordering::Equal => Ordering::Equal,
      }
    });
    if self.negative {
      magnitude.reverse()
    } else {
      magnitude
    }
  }
}

impl PartialOrd for DecKey {
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}
