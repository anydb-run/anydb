//! PostgreSQL-compatible single Metaphone (`_metaphone`).
//!
//! The implementation follows `contrib/fuzzystrmatch/fuzzystrmatch.c` rule for
//! rule and writes into a fixed `[u8; 255]` stack buffer.

use core::str::from_utf8;

use anydb_plugin_core::{
  arity_err,
  datum_i32,
  datum_str,
  plugin_err,
  sqlstate::SQLSTATE_INVALID_PARAMETER_VALUE,
};
use anydb_spi_plugin::{PluginHost, PluginResult};
use anydb_spi_type::{Datum, OwnedDatum};

/// PostgreSQL's hard limit for both input and requested output length.
const MAX_METAPHONE_STRLEN: usize = 255;
/// `SQLSTATE_ZERO_LENGTH_CHARACTER_STRING`.
const SQLSTATE_2200F: &str = "2200F";

/// Metaphone bit flags indexed by `A`-`Z`.
const CODE_TABLE: [u8; 26] = [
  1, 16, 4, 16, 9, 2, 4, 16, 9, 2, 0, 2, 2, 2, 1, 4, 0, 2, 4, 4, 1, 0, 0, 0, 8, 0,
];

fn getcode(byte: u8) -> u8 {
  let upper = byte.to_ascii_uppercase();
  if upper.is_ascii_uppercase() {
    CODE_TABLE[(upper - b'A') as usize]
  } else {
    0
  }
}

fn is_vowel(byte: u8) -> bool {
  getcode(byte) & 1 != 0
}

fn affect_h(byte: u8) -> bool {
  getcode(byte) & 4 != 0
}

fn makes_soft(byte: u8) -> bool {
  getcode(byte) & 8 != 0
}

fn nogh_tof(byte: u8) -> bool {
  getcode(byte) & 16 != 0
}

fn ascii_alpha(byte: u8) -> bool {
  byte.is_ascii_alphabetic()
}

fn letter(raw: &[u8], idx: usize) -> u8 {
  raw.get(idx).map_or(0, |byte| byte.to_ascii_uppercase())
}

fn prev_letter(raw: &[u8], idx: usize) -> u8 {
  idx.checked_sub(1).map_or(0, |pos| letter(raw, pos))
}

fn look_back(raw: &[u8], idx: usize, count: usize) -> u8 {
  idx.checked_sub(count).map_or(0, |pos| letter(raw, pos))
}

fn after_next(raw: &[u8], idx: usize) -> u8 {
  if raw.get(idx + 1).is_some_and(|byte| *byte != 0) {
    letter(raw, idx + 2)
  } else {
    0
  }
}

fn look_ahead(raw: &[u8], idx: usize, count: usize) -> u8 {
  let Some(byte) = raw.get(idx + count) else {
    return 0;
  };
  if *byte == 0 {
    0
  } else {
    byte.to_ascii_uppercase()
  }
}

fn push(out: &mut [u8; MAX_METAPHONE_STRLEN], len: &mut usize, byte: u8, max_len: usize) {
  if *len < max_len && *len < out.len() {
    out[*len] = byte;
    *len += 1;
  }
}

/// Computes the Metaphone code into a stack buffer; returns its valid length.
fn metaphone_encode(input: &str, max_len: usize) -> ([u8; MAX_METAPHONE_STRLEN], usize) {
  let raw = input.as_bytes();
  let mut out = [0_u8; MAX_METAPHONE_STRLEN];
  let mut out_len = 0;
  let mut idx = 0;

  while idx < raw.len() && !ascii_alpha(letter(raw, idx)) {
    idx += 1;
  }
  if idx >= raw.len() {
    return (out, 0);
  }

  let first = letter(raw, idx);
  let next = letter(raw, idx + 1);
  match first {
    b'A' => {
      if next == b'E' {
        push(&mut out, &mut out_len, b'E', max_len);
        idx += 2;
      } else {
        push(&mut out, &mut out_len, b'A', max_len);
        idx += 1;
      }
    }
    b'G' | b'K' | b'P' => {
      if next == b'N' {
        push(&mut out, &mut out_len, b'N', max_len);
        idx += 2;
      }
    }
    b'W' => {
      if next == b'H' || next == b'R' {
        push(&mut out, &mut out_len, next, max_len);
        idx += 2;
      } else if is_vowel(next) {
        push(&mut out, &mut out_len, b'W', max_len);
        idx += 2;
      }
    }
    b'X' => {
      push(&mut out, &mut out_len, b'S', max_len);
      idx += 1;
    }
    b'E' | b'I' | b'O' | b'U' => {
      push(&mut out, &mut out_len, first, max_len);
      idx += 1;
    }
    _ => {}
  }

  while idx < raw.len() && out_len < max_len {
    let curr = letter(raw, idx);
    if curr == 0 {
      break;
    }
    if !ascii_alpha(curr) {
      idx += 1;
      continue;
    }
    let prev = prev_letter(raw, idx);
    if curr == prev && curr != b'C' {
      idx += 1;
      continue;
    }
    let next = letter(raw, idx + 1);
    let mut skip = 0_usize;

    match curr {
      b'B' => {
        if prev != b'M' {
          push(&mut out, &mut out_len, b'B', max_len);
        }
      }
      b'C' => {
        if makes_soft(next) {
          if after_next(raw, idx) == b'A' && next == b'I' {
            push(&mut out, &mut out_len, b'X', max_len);
          } else if prev != b'S' {
            push(&mut out, &mut out_len, b'S', max_len);
          }
        } else if next == b'H' {
          if after_next(raw, idx) == b'R' || prev == b'S' {
            push(&mut out, &mut out_len, b'K', max_len);
          } else {
            push(&mut out, &mut out_len, b'X', max_len);
          }
          skip += 1;
        } else {
          push(&mut out, &mut out_len, b'K', max_len);
        }
      }
      b'D' => {
        if next == b'G' && makes_soft(letter(raw, idx + 2)) {
          push(&mut out, &mut out_len, b'J', max_len);
          skip += 1;
        } else {
          push(&mut out, &mut out_len, b'T', max_len);
        }
      }
      b'G' => {
        if next == b'H' {
          if !(nogh_tof(look_back(raw, idx, 3)) || look_back(raw, idx, 4) == b'H') {
            push(&mut out, &mut out_len, b'F', max_len);
            skip += 1;
          }
        } else if next == b'N' {
          if !(after_next(raw, idx).is_ascii_alphabetic()
            || (after_next(raw, idx) == b'E' && look_ahead(raw, idx, 3) == b'D'))
          {
            push(&mut out, &mut out_len, b'K', max_len);
          }
        } else if makes_soft(next) && prev != b'G' {
          push(&mut out, &mut out_len, b'J', max_len);
        } else {
          push(&mut out, &mut out_len, b'K', max_len);
        }
      }
      b'H' => {
        if is_vowel(next) && !affect_h(prev) {
          push(&mut out, &mut out_len, b'H', max_len);
        }
      }
      b'K' => {
        if prev != b'C' {
          push(&mut out, &mut out_len, b'K', max_len);
        }
      }
      b'P' => {
        if next == b'H' {
          push(&mut out, &mut out_len, b'F', max_len);
        } else {
          push(&mut out, &mut out_len, b'P', max_len);
        }
      }
      b'Q' => push(&mut out, &mut out_len, b'K', max_len),
      b'S' => {
        if next == b'I' && (after_next(raw, idx) == b'O' || after_next(raw, idx) == b'A') {
          push(&mut out, &mut out_len, b'X', max_len);
        } else if next == b'H' {
          push(&mut out, &mut out_len, b'X', max_len);
          skip += 1;
        } else if next == b'C' && look_ahead(raw, idx, 2) == b'H' && look_ahead(raw, idx, 3) == b'W'
        {
          push(&mut out, &mut out_len, b'X', max_len);
          skip += 2;
        } else {
          push(&mut out, &mut out_len, b'S', max_len);
        }
      }
      b'T' => {
        if next == b'I' && (after_next(raw, idx) == b'O' || after_next(raw, idx) == b'A') {
          push(&mut out, &mut out_len, b'X', max_len);
        } else if next == b'H' {
          push(&mut out, &mut out_len, b'0', max_len);
          skip += 1;
        } else {
          push(&mut out, &mut out_len, b'T', max_len);
        }
      }
      b'V' => push(&mut out, &mut out_len, b'F', max_len),
      b'W' => {
        if is_vowel(next) {
          push(&mut out, &mut out_len, b'W', max_len);
        }
      }
      b'X' => {
        push(&mut out, &mut out_len, b'K', max_len);
        if out_len < max_len {
          push(&mut out, &mut out_len, b'S', max_len);
        }
      }
      b'Y' => {
        if is_vowel(next) {
          push(&mut out, &mut out_len, b'Y', max_len);
        }
      }
      b'Z' => push(&mut out, &mut out_len, b'S', max_len),
      b'F' | b'J' | b'L' | b'M' | b'N' | b'R' => {
        push(&mut out, &mut out_len, curr, max_len);
      }
      _ => {}
    }
    idx += skip;
    idx += 1;
  }
  (out, out_len)
}

pub fn fn_metaphone(arg_li: &[Datum<'_>], _host: &mut dyn PluginHost) -> PluginResult<OwnedDatum> {
  let [input, max_len] = arg_li else {
    return Err(arity_err("metaphone", arg_li.len()));
  };
  let input = datum_str(input)?;
  if input.is_empty() {
    return Ok(OwnedDatum::Text("".into()));
  }
  if input.len() > MAX_METAPHONE_STRLEN {
    return Err(plugin_err(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      format!("argument exceeds the maximum length of {MAX_METAPHONE_STRLEN} bytes"),
    ));
  }
  let max_len = datum_i32(max_len)?;
  if max_len > MAX_METAPHONE_STRLEN as i32 {
    return Err(plugin_err(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      format!("output exceeds the maximum length of {MAX_METAPHONE_STRLEN} bytes"),
    ));
  }
  if max_len <= 0 {
    return Err(plugin_err(SQLSTATE_2200F, "output cannot be empty string"));
  }
  let (out, len) = metaphone_encode(input, max_len as usize);
  // The buffer holds ASCII only.
  let text = from_utf8(&out[..len]).unwrap_or("");
  Ok(OwnedDatum::Text(text.into()))
}
