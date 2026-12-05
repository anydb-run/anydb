//! Decimal comparison fallback for numbers outside the `SqlDecimal` range.

use core::cmp::Ordering;

/// Canonical decimal comparison used when a number exponent is too large for
/// [`SqlDecimal`].
pub(super) fn cmp_decimal_text(left: &[u8], right: &[u8]) -> Ordering {
  match (DecKey::parse(left), DecKey::parse(right)) {
    (Some(left), Some(right)) => left.cmp(&right),
    _ => left.cmp(right),
  }
}

#[derive(PartialEq, Eq)]
struct DecKey {
  negative: bool,
  zero: bool,
  point: i64,
  digit: Vec<u8>,
}

impl DecKey {
  fn parse(raw: &[u8]) -> Option<Self> {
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
    let mut int_digit = 0_i64;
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
    let mut exp = 0_i64;
    if idx < raw.len() && matches!(raw[idx], b'e' | b'E') {
      idx += 1;
      let exp_negative = match raw.get(idx) {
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
      while idx < raw.len() && raw[idx].is_ascii_digit() {
        exp = exp
          .saturating_mul(10)
          .saturating_add(i64::from(raw[idx] - b'0'));
        idx += 1;
      }
      if exp_negative {
        exp = -exp;
      }
    }
    // A trailing sign, unit or fraction means the token is not one number.
    if digit.is_empty() || idx != raw.len() {
      return None;
    }
    let leading = digit.iter().position(|&d| d != 0).unwrap_or(digit.len());
    let zero = leading == digit.len();
    if !zero {
      digit.drain(..leading);
    }
    Some(Self {
      negative: negative && !zero,
      zero,
      point: int_digit.saturating_sub(leading as i64).saturating_add(exp),
      digit,
    })
  }
}

impl Ord for DecKey {
  fn cmp(&self, other: &Self) -> Ordering {
    if self.zero && other.zero {
      return Ordering::Equal;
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
