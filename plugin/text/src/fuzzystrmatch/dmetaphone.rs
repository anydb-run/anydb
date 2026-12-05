//! PostgreSQL-compatible Double Metaphone (`contrib/fuzzystrmatch/dmetaphone.c`).
//!
//! The original perl-derived implementation is ported rule for rule. Codes are
//! capped at four ASCII bytes, matching `dmetaphone()`/`dmetaphone_alt()`.

use anydb_base::OwnedDatum;
use anydb_plugin_spi::{PluginHost, Result};

use crate::datum::{arity_err, datum_str};

/// Output buffer length (the algorithm truncates both codes to four bytes).
const CODE_LEN: usize = 4;

struct MetaString {
  bytes: Vec<u8>,
  len: usize,
}

impl MetaString {
  fn new(input: &[u8]) -> Self {
    let mut bytes = Vec::with_capacity(input.len() + 6);
    for &byte in input {
      bytes.push(byte.to_ascii_uppercase());
    }
    let len = bytes.len();
    bytes.extend_from_slice(b"     ");
    Self { bytes, len }
  }

  fn len(&self) -> usize {
    self.len
  }

  fn get(&self, pos: i64) -> u8 {
    if pos < 0 || pos as usize >= self.len {
      return 0;
    }
    self.bytes[pos as usize]
  }

  fn is_vowel(&self, pos: i64) -> bool {
    matches!(self.get(pos), b'A' | b'E' | b'I' | b'O' | b'U' | b'Y')
  }

  fn slavo_germanic(&self) -> bool {
    self.bytes[..self.len]
      .windows(1)
      .any(|window| window == b"W" || window == b"K")
      || self.bytes[..self.len]
        .windows(2)
        .any(|window| window == b"CZ")
      || self.bytes[..self.len]
        .windows(4)
        .any(|window| window == b"WITZ")
  }

  fn string_at(&self, start: i64, length: usize, list: &[&[u8]]) -> bool {
    if start < 0 || start as usize >= self.len {
      return false;
    }
    let begin = start as usize;
    let Some(end) = begin.checked_add(length) else {
      return false;
    };
    if end > self.bytes.len() {
      return false;
    }
    list
      .iter()
      .any(|test| test.len() == length && &self.bytes[begin..end] == *test)
  }
}

struct CodePair {
  primary: [u8; CODE_LEN],
  primary_len: usize,
  secondary: [u8; CODE_LEN],
  secondary_len: usize,
}

fn push_code(code: &mut [u8; CODE_LEN], len: &mut usize, text: &[u8]) {
  for &byte in text {
    if *len < CODE_LEN {
      code[*len] = byte;
      *len += 1;
    }
  }
}

fn double_metaphone(input: &str) -> CodePair {
  let original = MetaString::new(input.as_bytes());
  let length = original.len() as i64;
  let last = length - 1;
  let mut current: i64 = 0;
  let mut primary: Vec<u8> = Vec::new();
  let mut secondary: Vec<u8> = Vec::new();

  if original.string_at(0, 2, &[b"GN", b"KN", b"PN", b"WR", b"PS"]) {
    current += 1;
  }
  if original.get(0) == b'X' {
    primary.push(b'S');
    secondary.push(b'S');
    current += 1;
  }

  while primary.len() < CODE_LEN || secondary.len() < CODE_LEN {
    if current >= length {
      break;
    }
    match original.get(current) {
      b'A' | b'E' | b'I' | b'O' | b'U' | b'Y' => {
        if current == 0 {
          primary.push(b'A');
          secondary.push(b'A');
        }
        current += 1;
      }
      b'B' => {
        primary.push(b'P');
        secondary.push(b'P');
        if original.get(current + 1) == b'B' {
          current += 2;
        } else {
          current += 1;
        }
      }
      0xc7 => {
        primary.push(b'S');
        secondary.push(b'S');
        current += 1;
      }
      b'C' => {
        if current > 1
          && !original.is_vowel(current - 2)
          && original.string_at(current - 1, 3, &[b"ACH"])
          && original.get(current + 2) != b'I'
          && (original.get(current + 2) != b'E'
            || original.string_at(current - 2, 6, &[b"BACHER", b"MACHER"]))
        {
          primary.push(b'K');
          secondary.push(b'K');
          current += 2;
          continue;
        }
        if current == 0 && original.string_at(current, 6, &[b"CAESAR"]) {
          primary.push(b'S');
          secondary.push(b'S');
          current += 2;
          continue;
        }
        if original.string_at(current, 4, &[b"CHIA"]) {
          primary.push(b'K');
          secondary.push(b'K');
          current += 2;
          continue;
        }
        if original.string_at(current, 2, &[b"CH"]) {
          if current > 0 && original.string_at(current, 4, &[b"CHAE"]) {
            primary.push(b'K');
            secondary.push(b'X');
            current += 2;
            continue;
          }
          if current == 0
            && (original.string_at(current + 1, 5, &[b"HARAC", b"HARIS"])
              || original.string_at(current + 1, 3, &[b"HOR", b"HYM", b"HIA", b"HEM"]))
            && !original.string_at(0, 5, &[b"CHORE"])
          {
            primary.push(b'K');
            secondary.push(b'K');
            current += 2;
            continue;
          }
          if original.string_at(0, 4, &[b"VAN ", b"VON "])
            || original.string_at(0, 3, &[b"SCH"])
            || original.string_at(current - 2, 6, &[b"ORCHES", b"ARCHIT", b"ORCHID"])
            || original.string_at(current + 2, 1, &[b"T", b"S"])
            || ((original.string_at(current - 1, 1, &[b"A", b"O", b"U", b"E"]) || current == 0)
              && original.string_at(
                current + 2,
                1,
                &[b"L", b"R", b"N", b"M", b"B", b"H", b"F", b"V", b"W", b" "],
              ))
          {
            primary.push(b'K');
            secondary.push(b'K');
          } else if current > 0 {
            if original.string_at(0, 2, &[b"MC"]) {
              primary.push(b'K');
              secondary.push(b'K');
            } else {
              primary.push(b'X');
              secondary.push(b'K');
            }
          } else {
            primary.push(b'X');
            secondary.push(b'X');
          }
          current += 2;
          continue;
        }
        if original.string_at(current, 2, &[b"CZ"])
          && !original.string_at(current - 2, 4, &[b"WICZ"])
        {
          primary.push(b'S');
          secondary.push(b'X');
          current += 2;
          continue;
        }
        if original.string_at(current + 1, 3, &[b"CIA"]) {
          primary.push(b'X');
          secondary.push(b'X');
          current += 3;
          continue;
        }
        if original.string_at(current, 2, &[b"CC"]) && !(current == 1 && original.get(0) == b'M') {
          if original.string_at(current + 2, 1, &[b"I", b"E", b"H"])
            && !original.string_at(current + 2, 2, &[b"HU"])
          {
            if (current == 1 && original.get(current - 1) == b'A')
              || original.string_at(current - 1, 5, &[b"UCCEE", b"UCCES"])
            {
              primary.push(b'K');
              secondary.push(b'K');
              primary.push(b'S');
              secondary.push(b'S');
            } else {
              primary.push(b'X');
              secondary.push(b'X');
            }
            current += 3;
            continue;
          }
          primary.push(b'K');
          secondary.push(b'K');
          current += 2;
          continue;
        }
        if original.string_at(current, 2, &[b"CK", b"CG", b"CQ"]) {
          primary.push(b'K');
          secondary.push(b'K');
          current += 2;
          continue;
        }
        if original.string_at(current, 2, &[b"CI", b"CE", b"CY"]) {
          if original.string_at(current, 3, &[b"CIO", b"CIE", b"CIA"]) {
            primary.push(b'S');
            secondary.push(b'X');
          } else {
            primary.push(b'S');
            secondary.push(b'S');
          }
          current += 2;
          continue;
        }
        primary.push(b'K');
        secondary.push(b'K');
        if original.string_at(current + 1, 2, &[b" C", b" Q", b" G"]) {
          current += 3;
        } else if original.string_at(current + 1, 1, &[b"C", b"K", b"Q"])
          && !original.string_at(current + 1, 2, &[b"CE", b"CI"])
        {
          current += 2;
        } else {
          current += 1;
        }
      }
      b'D' => {
        if original.string_at(current, 2, &[b"DG"]) {
          if original.string_at(current + 2, 1, &[b"I", b"E", b"Y"]) {
            primary.push(b'J');
            secondary.push(b'J');
            current += 3;
          } else {
            primary.push(b'T');
            secondary.push(b'T');
            primary.push(b'K');
            secondary.push(b'K');
            current += 2;
          }
          continue;
        }
        if original.string_at(current, 2, &[b"DT", b"DD"]) {
          primary.push(b'T');
          secondary.push(b'T');
          current += 2;
          continue;
        }
        primary.push(b'T');
        secondary.push(b'T');
        current += 1;
      }
      b'F' => {
        if original.get(current + 1) == b'F' {
          current += 2;
        } else {
          current += 1;
        }
        primary.push(b'F');
        secondary.push(b'F');
      }
      b'G' => {
        if original.get(current + 1) == b'H' {
          if current > 0 && !original.is_vowel(current - 1) {
            primary.push(b'K');
            secondary.push(b'K');
            current += 2;
            continue;
          }
          if current < 3 && current == 0 {
            if original.get(current + 2) == b'I' {
              primary.push(b'J');
              secondary.push(b'J');
            } else {
              primary.push(b'K');
              secondary.push(b'K');
            }
            current += 2;
            continue;
          }
          if (current > 1 && original.string_at(current - 2, 1, &[b"B", b"H", b"D"]))
            || (current > 2 && original.string_at(current - 3, 1, &[b"B", b"H", b"D"]))
            || (current > 3 && original.string_at(current - 4, 1, &[b"B", b"H"]))
          {
            current += 2;
            continue;
          }
          if current > 2
            && original.get(current - 1) == b'U'
            && original.string_at(current - 3, 1, &[b"C", b"G", b"L", b"R", b"T"])
          {
            primary.push(b'F');
            secondary.push(b'F');
          } else if current > 0 && original.get(current - 1) != b'I' {
            primary.push(b'K');
            secondary.push(b'K');
          }
          current += 2;
          continue;
        }
        if original.get(current + 1) == b'N' {
          if current == 1 && original.is_vowel(0) && !original.slavo_germanic() {
            primary.push(b'K');
            secondary.push(b'N');
          } else if !original.string_at(current + 2, 2, &[b"EY"])
            && original.get(current + 1) != b'Y'
            && !original.slavo_germanic()
          {
            primary.push(b'N');
            secondary.push(b'K');
            secondary.push(b'N');
          } else {
            primary.push(b'K');
            secondary.push(b'K');
            primary.push(b'N');
            secondary.push(b'N');
          }
          current += 2;
          continue;
        }
        if original.string_at(current + 1, 2, &[b"LI"]) && !original.slavo_germanic() {
          primary.push(b'K');
          primary.push(b'L');
          secondary.push(b'L');
          current += 2;
          continue;
        }
        if current == 0
          && (original.get(current + 1) == b'Y'
            || original.string_at(
              current + 1,
              2,
              &[
                b"ES", b"EP", b"EB", b"EL", b"EY", b"IB", b"IL", b"IN", b"IE", b"EI", b"ER",
              ],
            ))
        {
          primary.push(b'K');
          secondary.push(b'J');
          current += 2;
          continue;
        }
        if (original.string_at(current + 1, 2, &[b"ER"]) || original.get(current + 1) == b'Y')
          && !original.string_at(0, 6, &[b"DANGER", b"RANGER", b"MANGER"])
          && !original.string_at(current - 1, 1, &[b"E", b"I"])
          && !original.string_at(current - 1, 3, &[b"RGY", b"OGY"])
        {
          primary.push(b'K');
          secondary.push(b'J');
          current += 2;
          continue;
        }
        if original.string_at(current + 1, 1, &[b"E", b"I", b"Y"])
          || original.string_at(current - 1, 4, &[b"AGGI", b"OGGI"])
        {
          if original.string_at(0, 4, &[b"VAN ", b"VON "])
            || original.string_at(0, 3, &[b"SCH"])
            || original.string_at(current + 1, 2, &[b"ET"])
          {
            primary.push(b'K');
            secondary.push(b'K');
          } else if original.string_at(current + 1, 4, &[b"IER "]) {
            primary.push(b'J');
            secondary.push(b'J');
          } else {
            primary.push(b'J');
            secondary.push(b'K');
          }
          current += 2;
          continue;
        }
        if original.get(current + 1) == b'G' {
          current += 2;
        } else {
          current += 1;
        }
        primary.push(b'K');
        secondary.push(b'K');
      }
      b'H' => {
        if (current == 0 || original.is_vowel(current - 1)) && original.is_vowel(current + 1) {
          primary.push(b'H');
          secondary.push(b'H');
          current += 2;
        } else {
          current += 1;
        }
      }
      b'J' => {
        if original.string_at(current, 4, &[b"JOSE"]) || original.string_at(0, 4, &[b"SAN "]) {
          if (current == 0 && original.get(current + 4) == b' ')
            || original.string_at(0, 4, &[b"SAN "])
          {
            primary.push(b'H');
            secondary.push(b'H');
          } else {
            primary.push(b'J');
            secondary.push(b'H');
          }
          current += 1;
          continue;
        }
        if current == 0 && !original.string_at(current, 4, &[b"JOSE"]) {
          primary.push(b'J');
          secondary.push(b'A');
        } else if original.is_vowel(current - 1)
          && !original.slavo_germanic()
          && (original.get(current + 1) == b'A' || original.get(current + 1) == b'O')
        {
          primary.push(b'J');
          secondary.push(b'H');
        } else if current == last {
          primary.push(b'J');
        } else if !original.string_at(
          current + 1,
          1,
          &[b"L", b"T", b"K", b"S", b"N", b"M", b"B", b"Z"],
        ) && !original.string_at(current - 1, 1, &[b"S", b"K", b"L"])
        {
          primary.push(b'J');
          secondary.push(b'J');
        }
        if original.get(current + 1) == b'J' {
          current += 2;
        } else {
          current += 1;
        }
      }
      b'K' => {
        if original.get(current + 1) == b'K' {
          current += 2;
        } else {
          current += 1;
        }
        primary.push(b'K');
        secondary.push(b'K');
      }
      b'L' => {
        if original.get(current + 1) == b'L' {
          if (current == length - 3
            && original.string_at(current - 1, 4, &[b"ILLO", b"ILLA", b"ALLE"]))
            || ((original.string_at(last - 1, 2, &[b"AS", b"OS"])
              || original.string_at(last, 1, &[b"A", b"O"]))
              && original.string_at(current - 1, 4, &[b"ALLE"]))
          {
            primary.push(b'L');
            current += 2;
            continue;
          }
          current += 2;
        } else {
          current += 1;
        }
        primary.push(b'L');
        secondary.push(b'L');
      }
      b'M' => {
        if (original.string_at(current - 1, 3, &[b"UMB"])
          && (current + 1 == last || original.string_at(current + 2, 2, &[b"ER"])))
          || original.get(current + 1) == b'M'
        {
          current += 2;
        } else {
          current += 1;
        }
        primary.push(b'M');
        secondary.push(b'M');
      }
      b'N' => {
        if original.get(current + 1) == b'N' {
          current += 2;
        } else {
          current += 1;
        }
        primary.push(b'N');
        secondary.push(b'N');
      }
      0xd1 => {
        current += 1;
        primary.push(b'N');
        secondary.push(b'N');
      }
      b'P' => {
        if original.get(current + 1) == b'H' {
          primary.push(b'F');
          secondary.push(b'F');
          current += 2;
          continue;
        }
        if original.string_at(current + 1, 1, &[b"P", b"B"]) {
          current += 2;
        } else {
          current += 1;
        }
        primary.push(b'P');
        secondary.push(b'P');
      }
      b'Q' => {
        if original.get(current + 1) == b'Q' {
          current += 2;
        } else {
          current += 1;
        }
        primary.push(b'K');
        secondary.push(b'K');
      }
      b'R' => {
        if current == last
          && !original.slavo_germanic()
          && original.string_at(current - 2, 2, &[b"IE"])
          && !original.string_at(current - 4, 2, &[b"ME", b"MA"])
        {
          secondary.push(b'R');
        } else {
          primary.push(b'R');
          secondary.push(b'R');
        }
        if original.get(current + 1) == b'R' {
          current += 2;
        } else {
          current += 1;
        }
      }
      b'S' => {
        if original.string_at(current - 1, 3, &[b"ISL", b"YSL"]) {
          current += 1;
          continue;
        }
        if current == 0 && original.string_at(current, 5, &[b"SUGAR"]) {
          primary.push(b'X');
          secondary.push(b'S');
          current += 1;
          continue;
        }
        if original.string_at(current, 2, &[b"SH"]) {
          if original.string_at(current + 1, 4, &[b"HEIM", b"HOEK", b"HOLM", b"HOLZ"]) {
            primary.push(b'S');
            secondary.push(b'S');
          } else {
            primary.push(b'X');
            secondary.push(b'X');
          }
          current += 2;
          continue;
        }
        if original.string_at(current, 3, &[b"SIO", b"SIA"])
          || original.string_at(current, 4, &[b"SIAN"])
        {
          if !original.slavo_germanic() {
            primary.push(b'S');
            secondary.push(b'X');
          } else {
            primary.push(b'S');
            secondary.push(b'S');
          }
          current += 3;
          continue;
        }
        if (current == 0 && original.string_at(current + 1, 1, &[b"M", b"N", b"L", b"W"]))
          || original.string_at(current + 1, 1, &[b"Z"])
        {
          primary.push(b'S');
          secondary.push(b'X');
          if original.string_at(current + 1, 1, &[b"Z"]) {
            current += 2;
          } else {
            current += 1;
          }
          continue;
        }
        if original.string_at(current, 2, &[b"SC"]) {
          if original.get(current + 2) == b'H' {
            if original.string_at(current + 3, 2, &[b"OO", b"ER", b"EN", b"UY", b"ED", b"EM"]) {
              if original.string_at(current + 3, 2, &[b"ER", b"EN"]) {
                primary.push(b'X');
                secondary.push(b'S');
                secondary.push(b'K');
              } else {
                primary.push(b'S');
                secondary.push(b'S');
                primary.push(b'K');
                secondary.push(b'K');
              }
              current += 3;
              continue;
            }
            if current == 0 && !original.is_vowel(3) && original.get(3) != b'W' {
              primary.push(b'X');
              secondary.push(b'S');
            } else {
              primary.push(b'X');
              secondary.push(b'X');
            }
            current += 3;
            continue;
          }
          if original.string_at(current + 2, 1, &[b"I", b"E", b"Y"]) {
            primary.push(b'S');
            secondary.push(b'S');
            current += 3;
            continue;
          }
          primary.push(b'S');
          secondary.push(b'S');
          primary.push(b'K');
          secondary.push(b'K');
          current += 3;
          continue;
        }
        if current == last && original.string_at(current - 2, 2, &[b"AI", b"OI"]) {
          secondary.push(b'S');
        } else {
          primary.push(b'S');
          secondary.push(b'S');
        }
        if original.string_at(current + 1, 1, &[b"S", b"Z"]) {
          current += 2;
        } else {
          current += 1;
        }
      }
      b'T' => {
        if original.string_at(current, 4, &[b"TION"]) {
          primary.push(b'X');
          secondary.push(b'X');
          current += 3;
          continue;
        }
        if original.string_at(current, 3, &[b"TIA", b"TCH"]) {
          primary.push(b'X');
          secondary.push(b'X');
          current += 3;
          continue;
        }
        if original.string_at(current, 2, &[b"TH"]) || original.string_at(current, 3, &[b"TTH"]) {
          if original.string_at(current + 2, 2, &[b"OM", b"AM"])
            || original.string_at(0, 4, &[b"VAN ", b"VON "])
            || original.string_at(0, 3, &[b"SCH"])
          {
            primary.push(b'T');
            secondary.push(b'T');
          } else {
            primary.push(b'0');
            secondary.push(b'T');
          }
          current += 2;
          continue;
        }
        if original.string_at(current + 1, 1, &[b"T", b"D"]) {
          current += 2;
        } else {
          current += 1;
        }
        primary.push(b'T');
        secondary.push(b'T');
      }
      b'V' => {
        if original.get(current + 1) == b'V' {
          current += 2;
        } else {
          current += 1;
        }
        primary.push(b'F');
        secondary.push(b'F');
      }
      b'W' => {
        if original.string_at(current, 2, &[b"WR"]) {
          primary.push(b'R');
          secondary.push(b'R');
          current += 2;
          continue;
        }
        if current == 0
          && (original.is_vowel(current + 1) || original.string_at(current, 2, &[b"WH"]))
        {
          if original.is_vowel(current + 1) {
            primary.push(b'A');
            secondary.push(b'F');
          } else {
            primary.push(b'A');
            secondary.push(b'A');
          }
        }
        if (current == last && original.is_vowel(current - 1))
          || original.string_at(current - 1, 5, &[b"EWSKI", b"EWSKY", b"OWSKI", b"OWSKY"])
          || original.string_at(0, 3, &[b"SCH"])
        {
          secondary.push(b'F');
          current += 1;
          continue;
        }
        if original.string_at(current, 4, &[b"WICZ", b"WITZ"]) {
          primary.push(b'T');
          secondary.push(b'F');
          primary.push(b'S');
          secondary.push(b'X');
          current += 4;
          continue;
        }
        current += 1;
      }
      b'X' => {
        if !(current == last
          && (original.string_at(current - 3, 3, &[b"IAU", b"EAU"])
            || original.string_at(current - 2, 2, &[b"AU", b"OU"])))
        {
          primary.push(b'K');
          secondary.push(b'K');
          primary.push(b'S');
          secondary.push(b'S');
        }
        if original.string_at(current + 1, 1, &[b"C", b"X"]) {
          current += 2;
        } else {
          current += 1;
        }
      }
      b'Z' => {
        if original.get(current + 1) == b'H' {
          primary.push(b'J');
          secondary.push(b'J');
          current += 2;
          continue;
        }
        if original.string_at(current + 1, 2, &[b"ZO", b"ZI", b"ZA"])
          || (original.slavo_germanic() && current > 0 && original.get(current - 1) != b'T')
        {
          primary.push(b'S');
          secondary.push(b'T');
          secondary.push(b'S');
        } else {
          primary.push(b'S');
          secondary.push(b'S');
        }
        if original.get(current + 1) == b'Z' {
          current += 2;
        } else {
          current += 1;
        }
      }
      _ => current += 1,
    }
  }

  let mut code_pair = CodePair {
    primary: [0; CODE_LEN],
    primary_len: 0,
    secondary: [0; CODE_LEN],
    secondary_len: 0,
  };
  push_code(&mut code_pair.primary, &mut code_pair.primary_len, &primary);
  push_code(
    &mut code_pair.secondary,
    &mut code_pair.secondary_len,
    &secondary,
  );
  code_pair
}

/// Returns the primary and alternate codes as ASCII strings.
pub fn dmetaphone_encode(input: &str) -> (String, String) {
  let code_pair = double_metaphone(input);
  (
    code_string(&code_pair.primary, code_pair.primary_len),
    code_string(&code_pair.secondary, code_pair.secondary_len),
  )
}

fn code_string(code: &[u8; CODE_LEN], len: usize) -> String {
  code[..len].iter().map(|byte| char::from(*byte)).collect()
}

fn handler(arg_li: &[OwnedDatum], alt: bool, name: &str) -> Result<OwnedDatum> {
  let [input] = arg_li else {
    return Err(arity_err(name, arg_li.len()));
  };
  let (primary, secondary) = dmetaphone_encode(datum_str(input)?);
  Ok(OwnedDatum::Text(
    if alt { secondary } else { primary }.into(),
  ))
}

pub fn fn_dmetaphone(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<OwnedDatum> {
  handler(arg_li, false, "dmetaphone")
}

pub fn fn_dmetaphone_alt(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<OwnedDatum> {
  handler(arg_li, true, "dmetaphone_alt")
}
