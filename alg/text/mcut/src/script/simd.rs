use fearless_simd::{Level, Simd, SimdBase, SimdMask, dispatch, u8x16};

/// Returns the inclusive end byte of the first sentence in `byte_li`, scanning 16 bytes
/// per SIMD step for `'\n'`, `'\r'`, `'!'`, `'?'`, `'。'`, `'！'`, or `'？'`.
#[inline]
pub(crate) fn find_sentence_end(byte_li: &[u8]) -> usize {
  dispatch!(Level::baseline(), simd => find_sentence_end_impl(simd, byte_li))
}

#[inline]
fn find_sentence_end_impl<S: Simd>(simd: S, byte_li: &[u8]) -> usize {
  let mut idx = 0usize;
  let len = byte_li.len();
  let v_nl = u8x16::splat(simd, b'\n');
  let v_cr = u8x16::splat(simd, b'\r');
  let v_bang = u8x16::splat(simd, b'!');
  let v_q = u8x16::splat(simd, b'?');
  let v_e3 = u8x16::splat(simd, 0xE3);
  let v_ef = u8x16::splat(simd, 0xEF);

  while idx + 16 <= len {
    let v = u8x16::from_slice(simd, &byte_li[idx..idx + 16]);
    let cand = v.simd_eq(v_nl)
      | v.simd_eq(v_cr)
      | v.simd_eq(v_bang)
      | v.simd_eq(v_q)
      | v.simd_eq(v_e3)
      | v.simd_eq(v_ef);
    if cand.any_true() {
      let mut mask = cand.to_bitmask();
      while mask != 0 {
        let rel = mask.trailing_zeros() as usize;
        mask &= mask - 1;
        let pos = idx + rel;
        if let Some(end) = match_sentence_delim(byte_li, pos) {
          return end;
        }
      }
    }
    idx += 16;
  }

  while idx < len {
    if let Some(end) = match_sentence_delim(byte_li, idx) {
      return end;
    }
    idx += 1;
  }
  len
}

#[inline]
fn match_sentence_delim(byte_li: &[u8], pos: usize) -> Option<usize> {
  match byte_li[pos] {
    b'\n' | b'\r' | b'!' | b'?' => Some(pos + 1),
    0xE3 => {
      let tri = byte_li.get(pos..pos + 3)?;
      (tri == [0xE3, 0x80, 0x82]).then_some(pos + 3)
    }
    0xEF => {
      let tri = byte_li.get(pos..pos + 3)?;
      (tri == [0xEF, 0xBC, 0x81] || tri == [0xEF, 0xBC, 0x9F]).then_some(pos + 3)
    }
    _ => None,
  }
}

/// Returns `true` if `byte_li` contains any UTF-8 Hiragana or Katakana character.
#[inline]
pub(crate) fn has_kana_byte(byte_li: &[u8]) -> bool {
  dispatch!(Level::baseline(), simd => has_kana_byte_impl(simd, byte_li))
}

#[inline]
fn has_kana_byte_impl<S: Simd>(simd: S, byte_li: &[u8]) -> bool {
  let mut idx = 0usize;
  let len = byte_li.len();
  let v_e3 = u8x16::splat(simd, 0xE3);
  let v_ef = u8x16::splat(simd, 0xEF);

  while idx + 16 <= len {
    let v = u8x16::from_slice(simd, &byte_li[idx..idx + 16]);
    let cand = v.simd_eq(v_e3) | v.simd_eq(v_ef);
    if cand.any_true() {
      let mut mask = cand.to_bitmask();
      while mask != 0 {
        let rel = mask.trailing_zeros() as usize;
        mask &= mask - 1;
        if match_kana_at(byte_li, idx + rel) {
          return true;
        }
      }
    }
    idx += 16;
  }

  while idx < len {
    if match_kana_at(byte_li, idx) {
      return true;
    }
    idx += 1;
  }
  false
}

#[inline]
fn match_kana_at(byte_li: &[u8], pos: usize) -> bool {
  match byte_li[pos] {
    0xE3 => {
      let Some(&[_, b1, b2]) = byte_li.get(pos..pos + 3) else {
        return false;
      };
      matches!(b1, 0x81..=0x83) || (b1 == 0x87 && b2 >= 0xB0)
    }
    0xEF => {
      let Some(&[_, b1, b2]) = byte_li.get(pos..pos + 3) else {
        return false;
      };
      (b1 == 0xBD && b2 >= 0xA6) || (b1 == 0xBE && b2 <= 0x9F)
    }
    _ => false,
  }
}
