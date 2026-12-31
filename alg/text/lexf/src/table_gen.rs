//! Keep the generated ranges in key order and join them once at compile time.
//! Callers still binary-search one contiguous slice per lookup.

mod cue_a;
mod cue_k;
mod fold;
mod tc_0000;
mod tc_6500;
mod tc_7d00;
mod tc_8b00;
mod tc_9600;

use crate::lang::LangHint;

const TC: &[&[(char, char)]] = &[
  tc_0000::ROWS,
  tc_6500::ROWS,
  tc_7d00::ROWS,
  tc_8b00::ROWS,
  tc_9600::ROWS,
];
const CUES: &[&[(&str, LangHint)]] = &[cue_a::ROWS, cue_k::ROWS];

/// Traditional-to-Simplified Chinese character pairs sorted by source code point.
pub(crate) const TC_TO_SC: &[(char, char)] = &join::<_, { count(TC) }>(TC);
/// Canonical single-char diacritic/special Latin/Greek fold pairs sorted by source char.
pub(crate) const FOLD_CHAR: &[(char, char)] = fold::ROWS;
/// Exclusive Snowball function-word cues for Latin language auto-detection.
pub(crate) const LATIN_CUE: &[(&str, LangHint)] = &join::<_, { count(CUES) }>(CUES);

const fn count<T>(mut parts: &[&[T]]) -> usize {
  let mut len = 0;
  while let [part, rest @ ..] = parts {
    len += part.len();
    parts = rest;
  }
  len
}

const fn join<T: Copy, const N: usize>(mut parts: &[&[T]]) -> [T; N] {
  let mut rows = [parts[0][0]; N];
  let mut remaining = rows.as_mut_slice();
  while let [part, rest @ ..] = parts {
    let (head, tail) = remaining.split_at_mut(part.len());
    head.copy_from_slice(part);
    remaining = tail;
    parts = rest;
  }
  rows
}
