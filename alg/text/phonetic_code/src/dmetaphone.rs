//! PostgreSQL-compatible Double Metaphone (`contrib/fuzzystrmatch/dmetaphone.c`).
//!
//! The original perl-derived implementation is ported rule for rule. Codes are
//! capped at four ASCII bytes, matching `dmetaphone()`/`dmetaphone_alt()`.

use alloc::string::String;

use crate::{
  dmetaphone_meta::{CHAR_C_CEDILLA, CHAR_N_TILDE, CODE_LEN, MetaString},
  dmetaphone_rules::Encoder,
};

/// Computes the primary and optional distinct alternate Double Metaphone codes.
///
/// Returns `(primary, Some(alternate))` when `alternate` differs from
/// `primary`, or `(primary, None)` when both codes are identical.
pub fn double_metaphone(input: &str) -> (String, Option<String>) {
  let original = MetaString::new(input);
  let mut enc = Encoder::new(&original);

  if original.string_at(0, 2, &[b"GN", b"KN", b"PN", b"WR", b"PS"]) {
    enc.current += 1;
  }
  if original.get(0) == b'X' {
    enc.both(b'S');
    enc.current += 1;
  }

  while enc.primary.len() < CODE_LEN || enc.secondary.len() < CODE_LEN {
    if enc.current >= enc.length {
      break;
    }
    let cur = enc.current;
    match original.get(cur) {
      b'A' | b'E' | b'I' | b'O' | b'U' | b'Y' => {
        if cur == 0 {
          enc.both(b'A');
        }
        enc.current += 1;
      }
      b'B' => {
        enc.both(b'P');
        enc.current += if original.get(cur + 1) == b'B' { 2 } else { 1 };
      }
      CHAR_C_CEDILLA => {
        enc.both(b'S');
        enc.current += 1;
      }
      b'C' => enc.step_c(),
      b'D' => enc.step_d(),
      b'F' => {
        enc.current += if original.get(cur + 1) == b'F' { 2 } else { 1 };
        enc.both(b'F');
      }
      b'G' => enc.step_g(),
      b'H' => {
        if (cur == 0 || original.is_vowel(cur - 1)) && original.is_vowel(cur + 1) {
          enc.both(b'H');
          enc.current += 2;
        } else {
          enc.current += 1;
        }
      }
      b'J' => enc.step_j(),
      b'K' => {
        enc.current += if original.get(cur + 1) == b'K' { 2 } else { 1 };
        enc.both(b'K');
      }
      b'L' => enc.step_l(),
      b'M' => {
        let umb_tail = original.string_at(cur - 1, 3, &[b"UMB"])
          && (cur + 1 == enc.last || original.string_at(cur + 2, 2, &[b"ER"]));
        enc.current += if umb_tail || original.get(cur + 1) == b'M' {
          2
        } else {
          1
        };
        enc.both(b'M');
      }
      b'N' => {
        enc.current += if original.get(cur + 1) == b'N' { 2 } else { 1 };
        enc.both(b'N');
      }
      CHAR_N_TILDE => {
        enc.current += 1;
        enc.both(b'N');
      }
      b'P' => {
        if original.get(cur + 1) == b'H' {
          enc.both(b'F');
          enc.current += 2;
        } else {
          enc.current += if original.string_at(cur + 1, 1, &[b"P", b"B"]) {
            2
          } else {
            1
          };
          enc.both(b'P');
        }
      }
      b'Q' => {
        enc.current += if original.get(cur + 1) == b'Q' { 2 } else { 1 };
        enc.both(b'K');
      }
      b'R' => enc.step_r(),
      b'S' => enc.step_s(),
      b'T' => enc.step_t(),
      b'V' => {
        enc.current += if original.get(cur + 1) == b'V' { 2 } else { 1 };
        enc.both(b'F');
      }
      b'W' => enc.step_w(),
      b'X' => enc.step_x(),
      b'Z' => enc.step_z(),
      _ => enc.current += 1,
    }
  }

  let alt =
    (enc.secondary.as_bytes() != enc.primary.as_bytes()).then(|| enc.secondary.into_string());
  (enc.primary.into_string(), alt)
}
