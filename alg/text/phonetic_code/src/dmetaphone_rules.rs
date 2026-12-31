//! Consonant rule helpers for Double Metaphone (`contrib/fuzzystrmatch/dmetaphone.c`).

use crate::dmetaphone_meta::{CodeBuf, MetaString};

/// Mutable encoding cursor passed across letter-specific Double Metaphone rules.
pub(crate) struct Encoder<'a> {
  pub(crate) orig: &'a MetaString,
  pub(crate) primary: CodeBuf,
  pub(crate) secondary: CodeBuf,
  pub(crate) current: i64,
  pub(crate) length: i64,
  pub(crate) last: i64,
  pub(crate) is_slavo_germanic: bool,
}

impl<'a> Encoder<'a> {
  pub(crate) fn new(orig: &'a MetaString) -> Self {
    let length = orig.len() as i64;
    Self {
      orig,
      primary: CodeBuf::new(),
      secondary: CodeBuf::new(),
      current: 0,
      length,
      last: length - 1,
      is_slavo_germanic: orig.slavo_germanic(),
    }
  }

  #[inline]
  pub(crate) fn both(&mut self, byte: u8) {
    self.primary.push(byte);
    self.secondary.push(byte);
  }

  #[inline]
  pub(crate) fn emit(&mut self, primary: u8, secondary: u8) {
    self.primary.push(primary);
    self.secondary.push(secondary);
  }

  pub(crate) fn step_c(&mut self) {
    let cur = self.current;
    if cur > 1
      && !self.orig.is_vowel(cur - 2)
      && self.orig.string_at(cur - 1, 3, &[b"ACH"])
      && self.orig.get(cur + 2) != b'I'
      && (self.orig.get(cur + 2) != b'E'
        || self.orig.string_at(cur - 2, 6, &[b"BACHER", b"MACHER"]))
    {
      self.both(b'K');
      self.current += 2;
      return;
    }
    if cur == 0 && self.orig.string_at(cur, 6, &[b"CAESAR"]) {
      self.both(b'S');
      self.current += 2;
      return;
    }
    if self.orig.string_at(cur, 4, &[b"CHIA"]) {
      self.both(b'K');
      self.current += 2;
      return;
    }
    if self.orig.string_at(cur, 2, &[b"CH"]) {
      self.step_ch();
      return;
    }
    if self.orig.string_at(cur, 2, &[b"CZ"]) && !self.orig.string_at(cur - 2, 4, &[b"WICZ"]) {
      self.emit(b'S', b'X');
      self.current += 2;
      return;
    }
    if self.orig.string_at(cur + 1, 3, &[b"CIA"]) {
      self.both(b'X');
      self.current += 3;
      return;
    }
    if self.orig.string_at(cur, 2, &[b"CC"]) && !(cur == 1 && self.orig.get(0) == b'M') {
      if self.orig.string_at(cur + 2, 1, &[b"I", b"E", b"H"])
        && !self.orig.string_at(cur + 2, 2, &[b"HU"])
      {
        if (cur == 1 && self.orig.get(cur - 1) == b'A')
          || self.orig.string_at(cur - 1, 5, &[b"UCCEE", b"UCCES"])
        {
          self.both(b'K');
          self.both(b'S');
        } else {
          self.both(b'X');
        }
        self.current += 3;
        return;
      }
      self.both(b'K');
      self.current += 2;
      return;
    }
    if self.orig.string_at(cur, 2, &[b"CK", b"CG", b"CQ"]) {
      self.both(b'K');
      self.current += 2;
      return;
    }
    if self.orig.string_at(cur, 2, &[b"CI", b"CE", b"CY"]) {
      if self.orig.string_at(cur, 3, &[b"CIO", b"CIE", b"CIA"]) {
        self.emit(b'S', b'X');
      } else {
        self.both(b'S');
      }
      self.current += 2;
      return;
    }
    self.both(b'K');
    if self.orig.string_at(cur + 1, 2, &[b" C", b" Q", b" G"]) {
      self.current += 3;
    } else if self.orig.string_at(cur + 1, 1, &[b"C", b"K", b"Q"])
      && !self.orig.string_at(cur + 1, 2, &[b"CE", b"CI"])
    {
      self.current += 2;
    } else {
      self.current += 1;
    }
  }

  fn step_ch(&mut self) {
    let cur = self.current;
    if cur > 0 && self.orig.string_at(cur, 4, &[b"CHAE"]) {
      self.emit(b'K', b'X');
      self.current += 2;
      return;
    }
    if cur == 0
      && (self.orig.string_at(cur + 1, 5, &[b"HARAC", b"HARIS"])
        || self
          .orig
          .string_at(cur + 1, 3, &[b"HOR", b"HYM", b"HIA", b"HEM"]))
      && !self.orig.string_at(0, 5, &[b"CHORE"])
    {
      self.both(b'K');
      self.current += 2;
      return;
    }
    if self.orig.string_at(0, 4, &[b"VAN ", b"VON "])
      || self.orig.string_at(0, 3, &[b"SCH"])
      || self
        .orig
        .string_at(cur - 2, 6, &[b"ORCHES", b"ARCHIT", b"ORCHID"])
      || self.orig.string_at(cur + 2, 1, &[b"T", b"S"])
      || ((self.orig.string_at(cur - 1, 1, &[b"A", b"O", b"U", b"E"]) || cur == 0)
        && self.orig.string_at(
          cur + 2,
          1,
          &[b"L", b"R", b"N", b"M", b"B", b"H", b"F", b"V", b"W", b" "],
        ))
    {
      self.both(b'K');
    } else if cur > 0 {
      if self.orig.string_at(0, 2, &[b"MC"]) {
        self.both(b'K');
      } else {
        self.emit(b'X', b'K');
      }
    } else {
      self.both(b'X');
    }
    self.current += 2;
  }

  pub(crate) fn step_d(&mut self) {
    let cur = self.current;
    if self.orig.string_at(cur, 2, &[b"DG"]) {
      if self.orig.string_at(cur + 2, 1, &[b"I", b"E", b"Y"]) {
        self.both(b'J');
        self.current += 3;
      } else {
        self.both(b'T');
        self.both(b'K');
        self.current += 2;
      }
      return;
    }
    if self.orig.string_at(cur, 2, &[b"DT", b"DD"]) {
      self.both(b'T');
      self.current += 2;
      return;
    }
    self.both(b'T');
    self.current += 1;
  }

  pub(crate) fn step_g(&mut self) {
    let cur = self.current;
    if self.orig.get(cur + 1) == b'H' {
      self.step_gh();
      return;
    }
    if self.orig.get(cur + 1) == b'N' {
      if cur == 1 && self.orig.is_vowel(0) && !self.is_slavo_germanic {
        self.emit(b'K', b'N');
      } else if !self.orig.string_at(cur + 2, 2, &[b"EY"])
        // Preserved verbatim from PostgreSQL `dmetaphone.c` (`current + 1 != 'Y'`
        // is an upstream historical redundancy kept for exact compatibility).
        && self.orig.get(cur + 1) != b'Y'
        && !self.is_slavo_germanic
      {
        self.primary.push(b'N');
        self.secondary.push(b'K');
        self.secondary.push(b'N');
      } else {
        self.both(b'K');
        self.both(b'N');
      }
      self.current += 2;
      return;
    }
    if self.orig.string_at(cur + 1, 2, &[b"LI"]) && !self.is_slavo_germanic {
      self.primary.push(b'K');
      self.both(b'L');
      self.current += 2;
      return;
    }
    if cur == 0
      && (self.orig.get(cur + 1) == b'Y'
        || self.orig.string_at(
          cur + 1,
          2,
          &[
            b"ES", b"EP", b"EB", b"EL", b"EY", b"IB", b"IL", b"IN", b"IE", b"EI", b"ER",
          ],
        ))
    {
      self.emit(b'K', b'J');
      self.current += 2;
      return;
    }
    if (self.orig.string_at(cur + 1, 2, &[b"ER"]) || self.orig.get(cur + 1) == b'Y')
      && !self
        .orig
        .string_at(0, 6, &[b"DANGER", b"RANGER", b"MANGER"])
      && !self.orig.string_at(cur - 1, 1, &[b"E", b"I"])
      && !self.orig.string_at(cur - 1, 3, &[b"RGY", b"OGY"])
    {
      self.emit(b'K', b'J');
      self.current += 2;
      return;
    }
    if self.orig.string_at(cur + 1, 1, &[b"E", b"I", b"Y"])
      || self.orig.string_at(cur - 1, 4, &[b"AGGI", b"OGGI"])
    {
      if self.orig.string_at(0, 4, &[b"VAN ", b"VON "])
        || self.orig.string_at(0, 3, &[b"SCH"])
        || self.orig.string_at(cur + 1, 2, &[b"ET"])
      {
        self.both(b'K');
      } else if self.orig.string_at(cur + 1, 4, &[b"IER "]) {
        self.both(b'J');
      } else {
        self.emit(b'J', b'K');
      }
      self.current += 2;
      return;
    }
    if self.orig.get(cur + 1) == b'G' {
      self.current += 2;
    } else {
      self.current += 1;
    }
    self.both(b'K');
  }

  fn step_gh(&mut self) {
    let cur = self.current;
    if cur > 0 && !self.orig.is_vowel(cur - 1) {
      self.both(b'K');
      self.current += 2;
      return;
    }
    if cur == 0 {
      if self.orig.get(cur + 2) == b'I' {
        self.both(b'J');
      } else {
        self.both(b'K');
      }
      self.current += 2;
      return;
    }
    if (cur > 1 && self.orig.string_at(cur - 2, 1, &[b"B", b"H", b"D"]))
      || (cur > 2 && self.orig.string_at(cur - 3, 1, &[b"B", b"H", b"D"]))
      || (cur > 3 && self.orig.string_at(cur - 4, 1, &[b"B", b"H"]))
    {
      self.current += 2;
      return;
    }
    if cur > 2
      && self.orig.get(cur - 1) == b'U'
      && self
        .orig
        .string_at(cur - 3, 1, &[b"C", b"G", b"L", b"R", b"T"])
    {
      self.both(b'F');
    } else if cur > 0 && self.orig.get(cur - 1) != b'I' {
      self.both(b'K');
    }
    self.current += 2;
  }

  pub(crate) fn step_j(&mut self) {
    let cur = self.current;
    if self.orig.string_at(cur, 4, &[b"JOSE"]) || self.orig.string_at(0, 4, &[b"SAN "]) {
      if (cur == 0 && self.orig.get(cur + 4) == b' ') || self.orig.string_at(0, 4, &[b"SAN "]) {
        self.both(b'H');
      } else {
        self.emit(b'J', b'H');
      }
      self.current += 1;
      return;
    }
    if cur == 0 && !self.orig.string_at(cur, 4, &[b"JOSE"]) {
      self.emit(b'J', b'A');
    } else if self.orig.is_vowel(cur - 1)
      && !self.is_slavo_germanic
      && (self.orig.get(cur + 1) == b'A' || self.orig.get(cur + 1) == b'O')
    {
      self.emit(b'J', b'H');
    } else if cur == self.last {
      self.primary.push(b'J');
    } else if !self.orig.string_at(
      cur + 1,
      1,
      &[b"L", b"T", b"K", b"S", b"N", b"M", b"B", b"Z"],
    ) && !self.orig.string_at(cur - 1, 1, &[b"S", b"K", b"L"])
    {
      self.both(b'J');
    }
    if self.orig.get(cur + 1) == b'J' {
      self.current += 2;
    } else {
      self.current += 1;
    }
  }

  pub(crate) fn step_l(&mut self) {
    let cur = self.current;
    if self.orig.get(cur + 1) == b'L' {
      if (cur == self.length - 3
        && self
          .orig
          .string_at(cur - 1, 4, &[b"ILLO", b"ILLA", b"ALLE"]))
        || ((self.orig.string_at(self.last - 1, 2, &[b"AS", b"OS"])
          || self.orig.string_at(self.last, 1, &[b"A", b"O"]))
          && self.orig.string_at(cur - 1, 4, &[b"ALLE"]))
      {
        self.primary.push(b'L');
        self.current += 2;
        return;
      }
      self.current += 2;
    } else {
      self.current += 1;
    }
    self.both(b'L');
  }

  pub(crate) fn step_r(&mut self) {
    let cur = self.current;
    if cur == self.last
      && !self.is_slavo_germanic
      && self.orig.string_at(cur - 2, 2, &[b"IE"])
      && !self.orig.string_at(cur - 4, 2, &[b"ME", b"MA"])
    {
      self.secondary.push(b'R');
    } else {
      self.both(b'R');
    }
    if self.orig.get(cur + 1) == b'R' {
      self.current += 2;
    } else {
      self.current += 1;
    }
  }

  pub(crate) fn step_s(&mut self) {
    let cur = self.current;
    if self.orig.string_at(cur - 1, 3, &[b"ISL", b"YSL"]) {
      self.current += 1;
      return;
    }
    if cur == 0 && self.orig.string_at(cur, 5, &[b"SUGAR"]) {
      self.emit(b'X', b'S');
      self.current += 1;
      return;
    }
    if self.orig.string_at(cur, 2, &[b"SH"]) {
      if self
        .orig
        .string_at(cur + 1, 4, &[b"HEIM", b"HOEK", b"HOLM", b"HOLZ"])
      {
        self.both(b'S');
      } else {
        self.both(b'X');
      }
      self.current += 2;
      return;
    }
    if self.orig.string_at(cur, 3, &[b"SIO", b"SIA"]) || self.orig.string_at(cur, 4, &[b"SIAN"]) {
      if !self.is_slavo_germanic {
        self.emit(b'S', b'X');
      } else {
        self.both(b'S');
      }
      self.current += 3;
      return;
    }
    if (cur == 0 && self.orig.string_at(cur + 1, 1, &[b"M", b"N", b"L", b"W"]))
      || self.orig.string_at(cur + 1, 1, &[b"Z"])
    {
      self.emit(b'S', b'X');
      if self.orig.string_at(cur + 1, 1, &[b"Z"]) {
        self.current += 2;
      } else {
        self.current += 1;
      }
      return;
    }
    if self.orig.string_at(cur, 2, &[b"SC"]) {
      self.step_sc();
      return;
    }
    if cur == self.last && self.orig.string_at(cur - 2, 2, &[b"AI", b"OI"]) {
      self.secondary.push(b'S');
    } else {
      self.both(b'S');
    }
    if self.orig.string_at(cur + 1, 1, &[b"S", b"Z"]) {
      self.current += 2;
    } else {
      self.current += 1;
    }
  }

  fn step_sc(&mut self) {
    let cur = self.current;
    if self.orig.get(cur + 2) == b'H' {
      if self
        .orig
        .string_at(cur + 3, 2, &[b"OO", b"ER", b"EN", b"UY", b"ED", b"EM"])
      {
        if self.orig.string_at(cur + 3, 2, &[b"ER", b"EN"]) {
          self.emit(b'X', b'S');
          self.secondary.push(b'K');
        } else {
          self.both(b'S');
          self.both(b'K');
        }
        self.current += 3;
        return;
      }
      if cur == 0 && !self.orig.is_vowel(3) && self.orig.get(3) != b'W' {
        self.emit(b'X', b'S');
      } else {
        self.both(b'X');
      }
      self.current += 3;
      return;
    }
    if self.orig.string_at(cur + 2, 1, &[b"I", b"E", b"Y"]) {
      self.both(b'S');
      self.current += 3;
      return;
    }
    self.both(b'S');
    self.both(b'K');
    self.current += 3;
  }

  pub(crate) fn step_t(&mut self) {
    let cur = self.current;
    if self.orig.string_at(cur, 4, &[b"TION"]) {
      self.both(b'X');
      self.current += 3;
      return;
    }
    if self.orig.string_at(cur, 3, &[b"TIA", b"TCH"]) {
      self.both(b'X');
      self.current += 3;
      return;
    }
    if self.orig.string_at(cur, 2, &[b"TH"]) || self.orig.string_at(cur, 3, &[b"TTH"]) {
      if self.orig.string_at(cur + 2, 2, &[b"OM", b"AM"])
        || self.orig.string_at(0, 4, &[b"VAN ", b"VON "])
        || self.orig.string_at(0, 3, &[b"SCH"])
      {
        self.both(b'T');
      } else {
        self.emit(b'0', b'T');
      }
      self.current += 2;
      return;
    }
    if self.orig.string_at(cur + 1, 1, &[b"T", b"D"]) {
      self.current += 2;
    } else {
      self.current += 1;
    }
    self.both(b'T');
  }

  pub(crate) fn step_w(&mut self) {
    let cur = self.current;
    if self.orig.string_at(cur, 2, &[b"WR"]) {
      self.both(b'R');
      self.current += 2;
      return;
    }
    if cur == 0 && (self.orig.is_vowel(cur + 1) || self.orig.string_at(cur, 2, &[b"WH"])) {
      if self.orig.is_vowel(cur + 1) {
        self.emit(b'A', b'F');
      } else {
        self.both(b'A');
      }
    }
    if (cur == self.last && self.orig.is_vowel(cur - 1))
      || self
        .orig
        .string_at(cur - 1, 5, &[b"EWSKI", b"EWSKY", b"OWSKI", b"OWSKY"])
      || self.orig.string_at(0, 3, &[b"SCH"])
    {
      self.secondary.push(b'F');
      self.current += 1;
      return;
    }
    if self.orig.string_at(cur, 4, &[b"WICZ", b"WITZ"]) {
      self.emit(b'T', b'F');
      self.emit(b'S', b'X');
      self.current += 4;
      return;
    }
    self.current += 1;
  }

  pub(crate) fn step_x(&mut self) {
    let cur = self.current;
    if !(cur == self.last
      && (self.orig.string_at(cur - 3, 3, &[b"IAU", b"EAU"])
        || self.orig.string_at(cur - 2, 2, &[b"AU", b"OU"])))
    {
      self.both(b'K');
      self.both(b'S');
    }
    if self.orig.string_at(cur + 1, 1, &[b"C", b"X"]) {
      self.current += 2;
    } else {
      self.current += 1;
    }
  }

  pub(crate) fn step_z(&mut self) {
    let cur = self.current;
    if self.orig.get(cur + 1) == b'H' {
      self.both(b'J');
      self.current += 2;
      return;
    }
    if self.orig.string_at(cur + 1, 2, &[b"ZO", b"ZI", b"ZA"])
      || (self.is_slavo_germanic && cur > 0 && self.orig.get(cur - 1) != b'T')
    {
      self.primary.push(b'S');
      self.secondary.push(b'T');
      self.secondary.push(b'S');
    } else {
      self.both(b'S');
    }
    if self.orig.get(cur + 1) == b'Z' {
      self.current += 2;
    } else {
      self.current += 1;
    }
  }
}
