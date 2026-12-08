//! Byte-oriented glob matching for opaque keys and ACL patterns.
//!
//! A single forward scan with one backtracking point keeps the hot path
//! allocation-free: `*` remembers the last split, `?` consumes one byte and
//! bracket classes are parsed in place. Patterns operate on raw bytes, so a
//! non-UTF-8 key matches exactly like the engine stores it.

/// Matches one glob pattern against raw bytes.
///
/// `*` matches any run, `?` matches one byte, `[a-z]` matches one byte from a
/// class (`^` negates the first position), and `\` escapes the next byte.
pub fn glob_match(pattern: &[u8], text: &[u8]) -> bool {
  let (mut p, mut t) = (0, 0);
  let mut star: Option<(usize, usize)> = None;
  while t < text.len() {
    if p < pattern.len() {
      match pattern[p] {
        b'*' => {
          star = Some((p, t));
          p += 1;
          continue;
        }
        b'?' => {
          p += 1;
          t += 1;
          continue;
        }
        b'[' => {
          if let Some((hit, next)) = class_match(pattern, p, text[t]) {
            if hit {
              p = next;
              t += 1;
              continue;
            }
          } else if pattern[p] == text[t] {
            // An unterminated class is a literal opening bracket.
            p += 1;
            t += 1;
            continue;
          }
        }
        b'\\' if p + 1 < pattern.len() => {
          if pattern[p + 1] == text[t] {
            p += 2;
            t += 1;
            continue;
          }
        }
        byte => {
          if byte == text[t] {
            p += 1;
            t += 1;
            continue;
          }
        }
      }
    }
    let Some((star_p, star_t)) = star else {
      return false;
    };
    star = Some((star_p, star_t + 1));
    p = star_p + 1;
    t = star_t + 1;
  }
  while p < pattern.len() && pattern[p] == b'*' {
    p += 1;
  }
  p == pattern.len()
}

/// Parses one bracket class starting at `open`.
///
/// Returns the match result and the index just after `]`, or `None` when the
/// class has no closing bracket and must be treated as a literal `[`.
fn class_match(pattern: &[u8], open: usize, byte: u8) -> Option<(bool, usize)> {
  let mut idx = open + 1;
  let negate = pattern.get(idx) == Some(&b'^');
  if negate {
    idx += 1;
  }
  let mut hit = false;
  let mut first = true;
  while idx < pattern.len() {
    if pattern[idx] == b']' && !first {
      return Some((hit != negate, idx + 1));
    }
    first = false;
    let (low, next) = class_byte(pattern, idx)?;
    idx = next;
    if idx < pattern.len()
      && pattern[idx] == b'-'
      && idx + 1 < pattern.len()
      && pattern[idx + 1] != b']'
    {
      let (high, after) = class_byte(pattern, idx + 1)?;
      idx = after;
      let (low, high) = if low <= high {
        (low, high)
      } else {
        (high, low)
      };
      if low <= byte && byte <= high {
        hit = true;
      }
    } else if low == byte {
      hit = true;
    }
  }
  None
}

/// Reads one literal or escaped byte of a bracket class.
fn class_byte(pattern: &[u8], idx: usize) -> Option<(u8, usize)> {
  let byte = *pattern.get(idx)?;
  if byte == b'\\' {
    let escaped = *pattern.get(idx + 1)?;
    Some((escaped, idx + 2))
  } else {
    Some((byte, idx + 1))
  }
}
