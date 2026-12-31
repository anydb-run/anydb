//! Exact arbitrary-precision ASCII decimal comparison and canonical equality key generation.

use core::cmp::Ordering;

use itoa::Buffer;

/// Compares two validated JSON decimal number tokens by exact numeric value.
///
/// Handles arbitrary mantissa lengths and arbitrarily large exponents without
/// floating-point rounding or exponent saturation. Uses a stack fast path for
/// numbers up to 64 significant digits and exponents below `10^37`.
pub fn cmp_decimal_text(left: &[u8], right: &[u8]) -> Ordering {
  DecKey::parse(left).cmp(&DecKey::parse(right))
}

/// Appends the canonical equality key (`[-]<trimmed_sig>e<exp>`, or `0e0`) of a
/// validated JSON number token into `out`.
///
/// Numerically equivalent forms such as `1`, `1.0`, `-0`, `0.00`, `1e999999`,
/// and `10e999998` produce identical canonical bytes.
pub fn write_canonical_decimal_text(raw: &[u8], out: &mut Vec<u8>) {
  let key = DecKey::parse(raw);
  if key.zero {
    out.extend_from_slice(b"0e0");
    return;
  }
  let digits = key.digit.as_slice();
  let exp = key.point.add_delta(-(digits.len() as i128));
  if key.negative {
    out.push(b'-');
  }
  out.extend(digits.iter().map(|&d| b'0' + d));
  out.push(b'e');
  write_dec_exp(&exp, out);
}

/// Appends an exact decimal exponent without allocating a temporary string.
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

/// Stack capacity for significant mantissa digits before spilling to `Vec`.
const INLINE_DIGIT_CAP: usize = 64;

/// Significant mantissa digits with trailing zeros already trimmed.
#[derive(PartialEq, Eq)]
enum DecDigits {
  Inline {
    len: u8,
    buf: [u8; INLINE_DIGIT_CAP],
  },
  Heap(Vec<u8>),
}

impl DecDigits {
  const fn empty() -> Self {
    Self::Inline {
      len: 0,
      buf: [0; INLINE_DIGIT_CAP],
    }
  }

  #[inline]
  fn as_slice(&self) -> &[u8] {
    match self {
      Self::Inline { len, buf } => &buf[..usize::from(*len)],
      Self::Heap(vec) => vec.as_slice(),
    }
  }

  #[inline]
  fn push(&mut self, digit: u8) {
    match self {
      Self::Inline { len, buf } => {
        let idx = usize::from(*len);
        if idx < INLINE_DIGIT_CAP {
          buf[idx] = digit;
          *len += 1;
        } else {
          let mut vec = Vec::with_capacity(INLINE_DIGIT_CAP * 2);
          vec.extend_from_slice(&buf[..idx]);
          vec.push(digit);
          *self = Self::Heap(vec);
        }
      }
      Self::Heap(vec) => vec.push(digit),
    }
  }

  #[inline]
  fn trim_trailing_zeros(&mut self) {
    match self {
      Self::Inline { len, buf } => {
        let mut n = usize::from(*len);
        while n > 0 && buf[n - 1] == 0 {
          n -= 1;
        }
        *len = n as u8;
      }
      Self::Heap(vec) => {
        while vec.last() == Some(&0) {
          vec.pop();
        }
      }
    }
  }
}

/// Largest decimal digit count whose value still fits below `10^37`.
const SMALL_DIGIT_MAX: usize = 37;
/// Exclusive upper bound of the exact `i128` representation.
const SMALL_LIMIT: u128 = 10_u128.pow(37);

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

  /// Adds the small mantissa adjustment `int_digit - leading_zeros`.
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
  while out.last() == Some(&0) {
    out.pop();
  }
  out.reverse();
  out
}

#[derive(PartialEq, Eq)]
struct DecKey {
  negative: bool,
  zero: bool,
  point: DecExp,
  digit: DecDigits,
}

impl DecKey {
  /// Parses one validated JSON number token or canonical decimal key.
  fn parse(raw: &[u8]) -> Self {
    let mut idx = 0_usize;
    let negative = if raw.first() == Some(&b'-') {
      idx = 1;
      true
    } else {
      false
    };
    let mut digit = DecDigits::empty();
    let mut int_digit = 0_usize;
    let mut leading_zeros = 0_usize;
    let mut seen_nonzero = false;
    let mut seen_dot = false;
    while idx < raw.len() {
      let byte = raw[idx];
      if byte.is_ascii_digit() {
        if !seen_dot {
          int_digit += 1;
        }
        let d = byte - b'0';
        if seen_nonzero {
          digit.push(d);
        } else if d == 0 {
          leading_zeros += 1;
        } else {
          seen_nonzero = true;
          digit.push(d);
        }
        idx += 1;
      } else if byte == b'.' && !seen_dot {
        seen_dot = true;
        idx += 1;
      } else {
        break;
      }
    }
    // Zero stays zero under any exponent, so return immediately without
    // scanning or allocating large exponent strings.
    if !seen_nonzero {
      return Self {
        negative: false,
        zero: true,
        point: DecExp::Small(0),
        digit,
      };
    }
    digit.trim_trailing_zeros();

    let mut exp_neg = false;
    let mut exp_inline = 0_i128;
    let mut exp_len = 0_usize;
    let mut exp_big: Option<Vec<u8>> = None;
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
      let mut exp_nonzero = false;
      while idx < raw.len() && raw[idx].is_ascii_digit() {
        let d = raw[idx] - b'0';
        if exp_nonzero || d != 0 {
          exp_nonzero = true;
          if let Some(vec) = exp_big.as_mut() {
            vec.push(d);
          } else if exp_len < SMALL_DIGIT_MAX {
            exp_inline = exp_inline * 10 + i128::from(d);
            exp_len += 1;
          } else {
            let mut vec = decimal_digit(exp_inline as u128);
            vec.push(d);
            exp_big = Some(vec);
          }
        }
        idx += 1;
      }
    }
    let exp = match exp_big {
      Some(vec) => DecExp::Big {
        neg: exp_neg,
        digit: vec,
      },
      None => DecExp::Small(if exp_neg { -exp_inline } else { exp_inline }),
    };
    let delta = int_digit as i128 - leading_zeros as i128;
    Self {
      negative,
      zero: false,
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
    let magnitude = self
      .point
      .cmp(&other.point)
      .then_with(|| self.digit.as_slice().cmp(other.digit.as_slice()));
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
