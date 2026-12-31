//! PostgreSQL-compatible Soundex and `difference`.

/// Soundex digit table indexed by `A`-`Z`.
const SOUNDEX_TABLE: &[u8; 26] = b"01230120022455012623010202";

fn soundex_code(byte: u8) -> u8 {
  let upper = byte.to_ascii_uppercase();
  if upper.is_ascii_alphabetic() {
    SOUNDEX_TABLE[(upper - b'A') as usize]
  } else {
    upper
  }
}

/// Computes the four-byte Soundex code; an input without ASCII letters yields
/// four NUL bytes, matching PostgreSQL.
pub fn soundex(input: &str) -> [u8; 4] {
  let raw = input.as_bytes();
  let mut idx = 0;
  while idx < raw.len() && !raw[idx].is_ascii_alphabetic() {
    idx += 1;
  }
  if idx == raw.len() {
    return [0_u8; 4];
  }
  let mut out = [0_u8; 4];
  out[0] = raw[idx].to_ascii_uppercase();
  let mut prev_code = soundex_code(raw[idx]);
  let mut count = 1;
  idx += 1;
  while idx < raw.len() && count < out.len() {
    let current = raw[idx];
    prev_code = if current.is_ascii_alphabetic() {
      let code = soundex_code(current);
      if code != prev_code && code != b'0' {
        out[count] = code;
        count += 1;
      }
      code
    } else {
      current.to_ascii_uppercase()
    };
    idx += 1;
  }
  while count < out.len() {
    out[count] = b'0';
    count += 1;
  }
  out
}

/// Counts matching positions (`0..=4`) between the Soundex codes of `left` and
/// `right`, matching PostgreSQL `difference`.
pub fn soundex_difference(left: &str, right: &str) -> u8 {
  let left = soundex(left);
  let right = soundex(right);
  left
    .iter()
    .zip(right.iter())
    .filter(|(a, b)| a == b)
    .count() as u8
}
