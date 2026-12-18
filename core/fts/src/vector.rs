//! Sorted `tsvector` storage, text/binary codecs and streaming tokenization.

use core::{
  fmt::{self, Write},
  str::from_utf8,
};
use std::borrow::Cow;

use anydb_base::WireReader;
use hipstr::LocalHipStr;
use ihash::{HashMap, HashMapExt};
use itoa::Buffer as ItoaBuffer;
use lexf::{LangHint, LexConfig, Mode, Scratch, expand_each};
use smallvec::{SmallVec, smallvec};

use crate::{config::lexf_each, error::TsError, query::WeightMask};

/// Highest relevance weight (`'A'`).
pub(crate) const WEIGHT_A: u8 = b'A';
/// Second relevance weight (`'B'`).
pub(crate) const WEIGHT_B: u8 = b'B';
/// Lowest relevance weight (`'D'`).
pub(crate) const WEIGHT_D: u8 = b'D';
/// Default weight assigned by [`TsVector::from_text`].
const WEIGHT_DEFAULT: u8 = WEIGHT_D;
/// Maximum 1-based token position PostgreSQL stores in a `tsvector`.
pub(crate) const POSITION_MAX: u16 = 16_383;
/// Wire format version encoding per-position weights cleanly.
const TS_VECTOR_VERSION: u8 = 2;
/// Shift storing the 2-bit weight tag inside a packed position word.
const PACK_WEIGHT_SHIFT: u32 = 14;
/// Mask extracting the 14-bit 1-based position from a packed word.
const PACK_POS_MASK: u16 = POSITION_MAX;
/// Mask extracting the 2-bit weight tag from a packed word.
const PACK_WEIGHT_MASK: u16 = 0b11;
/// Error raised when a caller supplies a weight outside `'A'..='D'`.
const INVALID_WEIGHT_ERR: &str = "invalid tsvector weight";

/// Normalizes a weight letter to `'A'..='D'`, falling back to `'D'`.
#[inline]
pub(crate) const fn normalize_weight(weight: u8) -> u8 {
  let upper = weight.to_ascii_uppercase();
  if matches!(upper, WEIGHT_A..=WEIGHT_D) {
    upper
  } else {
    WEIGHT_DEFAULT
  }
}

/// Validates a caller-supplied weight letter, normalizing its case.
#[inline]
fn checked_weight(weight: u8) -> Result<u8, TsError> {
  let upper = weight.to_ascii_uppercase();
  if matches!(upper, WEIGHT_A..=WEIGHT_D) {
    Ok(upper)
  } else {
    Err(TsError::Syntax(INVALID_WEIGHT_ERR))
  }
}

/// Packs a position and weight letter into one 16-bit word.
#[inline]
const fn pack_pos(position: u16, weight: u8) -> u16 {
  let tag = WEIGHT_D.saturating_sub(normalize_weight(weight)) & 0b11;
  (position & PACK_POS_MASK) | ((tag as u16) << PACK_WEIGHT_SHIFT)
}

/// Extracts the 1-based position from a packed word.
#[inline]
const fn unpack_pos(word: u16) -> u16 {
  word & PACK_POS_MASK
}

/// Extracts the weight letter from a packed word.
#[inline]
const fn unpack_weight(word: u16) -> u8 {
  WEIGHT_D.saturating_sub(((word >> PACK_WEIGHT_SHIFT) & PACK_WEIGHT_MASK) as u8)
}

/// One normalized lexeme entry inside a [`TsVector`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TsLexeme {
  /// Normalized lexeme text.
  text: LocalHipStr<'static>,
  /// Sorted, deduplicated positions with their 2-bit weight tag.
  pos_word_li: SmallVec<[u16; 8]>,
  /// Highest-priority weight letter across the positions.
  weight: u8,
  /// Cached set of weights present, filling the struct's alignment padding.
  weight_mask: WeightMask,
}

impl TsLexeme {
  /// Builds one lexeme, sorting and deduplicating its positions with uniform `weight`.
  pub(crate) fn new(
    text: impl Into<LocalHipStr<'static>>,
    mut position_li: SmallVec<[u16; 4]>,
    weight: u8,
  ) -> Self {
    position_li.retain(|position| *position != 0);
    for position in &mut position_li {
      *position = (*position).min(POSITION_MAX);
    }
    position_li.sort_unstable();
    position_li.dedup();
    let weight = normalize_weight(weight);
    let pos_word_li = position_li
      .iter()
      .map(|&position| pack_pos(position, weight))
      .collect();
    Self {
      text: text.into(),
      pos_word_li,
      weight,
      weight_mask: WeightMask::from_weight(weight),
    }
  }

  /// Builds one lexeme from per-position `(position, weight)` pairs, keeping the
  /// highest priority weight per position.
  pub(crate) fn with_pos_weight_li(
    text: impl Into<LocalHipStr<'static>>,
    pair_li: impl IntoIterator<Item = (u16, u8)>,
  ) -> Self {
    let mut lexeme = Self {
      text: text.into(),
      pos_word_li: SmallVec::new(),
      weight: WEIGHT_DEFAULT,
      weight_mask: WeightMask::from_weight(WEIGHT_DEFAULT),
    };
    fill_pos_pair(&mut lexeme, pair_li);
    lexeme
  }

  /// Normalized lexeme text.
  #[inline]
  pub fn text(&self) -> &str {
    self.text.as_str()
  }

  /// Highest-priority weight letter across the lexeme.
  #[inline]
  pub const fn weight(&self) -> u8 {
    self.weight
  }

  /// Iterates over every 1-based position in ascending order.
  #[inline]
  pub(crate) fn position_li(&self) -> impl Iterator<Item = u16> + '_ {
    self.pos_weight_li().map(|(position, _)| position)
  }

  /// Iterates over every `(position, weight)` pair in ascending position order.
  #[inline]
  pub(crate) fn pos_weight_li(&self) -> impl Iterator<Item = (u16, u8)> + '_ {
    self
      .pos_word_li
      .iter()
      .map(|&word| (unpack_pos(word), unpack_weight(word)))
  }

  /// Number of stored positions.
  #[inline]
  pub fn position_cnt(&self) -> usize {
    self.pos_word_li.len()
  }

  /// Set of weights present on this lexeme.
  #[inline]
  pub(crate) fn weight_mask(&self) -> WeightMask {
    self.weight_mask
  }

  /// Rewrites every position weight to `weight`.
  fn set_weight_all(&mut self, weight: u8) {
    let weight = normalize_weight(weight);
    self.weight = weight;
    self.weight_mask = WeightMask::from_weight(weight);
    for word in &mut self.pos_word_li {
      *word = pack_pos(unpack_pos(*word), weight);
    }
  }

  /// Drops every position and resets the weight.
  fn strip_position(&mut self) {
    self.pos_word_li.clear();
    self.weight = WEIGHT_DEFAULT;
    self.weight_mask = WeightMask::from_weight(WEIGHT_DEFAULT);
  }
}

/// Replaces a lexeme's positions and weights from a reusable pair buffer.
///
/// Drops zero positions, clamps to [`POSITION_MAX`], normalizes weights, sorts
/// by position then weight, and keeps the highest-priority weight per position.
/// The lexeme's own weight becomes the highest priority seen, matching
/// PostgreSQL `setweight` merging.
fn fill_pos_slice(lexeme: &mut TsLexeme, pair_li: &mut SmallVec<[(u16, u8); 8]>) {
  pair_li.retain(|(position, _)| *position != 0);
  for (position, weight) in pair_li.iter_mut() {
    *position = (*position).min(POSITION_MAX);
    *weight = normalize_weight(*weight);
  }
  pair_li.sort_unstable_by(|left, right| left.0.cmp(&right.0).then(left.1.cmp(&right.1)));
  pair_li.dedup_by_key(|pair| pair.0);
  lexeme.pos_word_li.clear();
  let mut best_weight = WEIGHT_DEFAULT;
  let mut weight_mask = WeightMask::NONE;
  for &(position, weight) in pair_li.iter() {
    lexeme.pos_word_li.push(pack_pos(position, weight));
    best_weight = best_weight.min(weight);
    weight_mask = weight_mask | WeightMask::from_weight(weight);
  }
  lexeme.weight = best_weight;
  lexeme.weight_mask = if lexeme.pos_word_li.is_empty() {
    WeightMask::from_weight(best_weight)
  } else {
    weight_mask
  };
}

/// Replaces a lexeme's positions and weights from `(position, weight)` pairs.
fn fill_pos_pair(lexeme: &mut TsLexeme, pair_li: impl IntoIterator<Item = (u16, u8)>) {
  let mut pair_li: SmallVec<[(u16, u8); 8]> = pair_li.into_iter().collect();
  fill_pos_slice(lexeme, &mut pair_li);
}

/// Parsed `tsvector`: lexemes sorted lexicographically by text.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TsVector {
  /// Sorted lexemes.
  lexeme_li: Vec<TsLexeme>,
}

impl TsVector {
  /// Tokenizes `text` under `cfg` and builds a `TsVector`.
  ///
  /// Under [`crate::TsConfig::Simple`], `mcut::CutMode::Precise` keeps canonical
  /// lowercased surface tokens with no stemming or stop-word filtering. Under
  /// `Auto` or language-specific configs, `mcut::CutMode::Search` plus
  /// `lexf::expand_each` emit both surface and root forms sharing the parent
  /// token's 1-based ordinal.
  pub fn from_text(text: &str, cfg: crate::TsConfig) -> Self {
    // Positions arrive in non-decreasing order, so each form's packed words are
    // already ordered and only adjacent duplicates need skipping.
    let mut map: HashMap<LocalHipStr<'static>, SmallVec<[u16; 8]>> = HashMap::new();
    lexf_each(text, cfg, |form, position| {
      let word = pack_pos(position, WEIGHT_DEFAULT);
      match map.get_mut(form) {
        Some(pos_word_li) => {
          if pos_word_li.last() != Some(&word) {
            pos_word_li.push(word);
          }
        }
        None => {
          map.insert(LocalHipStr::from(form), smallvec![word]);
        }
      }
    });
    let mut lexeme_li: Vec<TsLexeme> = map
      .into_iter()
      .map(|(text, pos_word_li)| TsLexeme {
        text,
        pos_word_li,
        weight: WEIGHT_DEFAULT,
        weight_mask: WeightMask::from_weight(WEIGHT_DEFAULT),
      })
      .collect();
    lexeme_li.sort_unstable_by(|left, right| left.text.cmp(&right.text));
    Self { lexeme_li }
  }

  /// Builds a vector from explicit lexemes, merging duplicates and keeping the
  /// highest weight per position.
  ///
  /// After sorting, equal texts form contiguous runs. One linear pass collapses
  /// each run in place, so the whole merge stays `O(N log N)` even when a single
  /// text repeats many times.
  pub(crate) fn from_lexeme_li(mut lexeme_li: Vec<TsLexeme>) -> Self {
    lexeme_li.sort_unstable_by(|left, right| left.text.cmp(&right.text));
    let mut pair_li: SmallVec<[(u16, u8); 8]> = SmallVec::new();
    let mut write = 0;
    let mut read = 0;
    while read < lexeme_li.len() {
      let mut end = read + 1;
      while end < lexeme_li.len() && lexeme_li[end].text == lexeme_li[read].text {
        end += 1;
      }
      if end - read > 1 {
        pair_li.clear();
        let mut best_weight = WEIGHT_DEFAULT;
        for item in &lexeme_li[read..end] {
          pair_li.extend(item.pos_weight_li());
          best_weight = best_weight.min(normalize_weight(item.weight));
        }
        if write != read {
          lexeme_li.swap(write, read);
        }
        if pair_li.is_empty() {
          // Every duplicate was stripped: keep the highest-priority weight.
          lexeme_li[write].weight = best_weight;
          lexeme_li[write].weight_mask = WeightMask::from_weight(best_weight);
        } else {
          fill_pos_slice(&mut lexeme_li[write], &mut pair_li);
        }
      } else if write != read {
        lexeme_li.swap(write, read);
      }
      write += 1;
      read = end;
    }
    lexeme_li.truncate(write);
    Self { lexeme_li }
  }

  /// Parses the PostgreSQL text form `'lex':1,2A 'other':3`.
  pub fn parse(input: &str) -> Result<Self, TsError> {
    let mut out = Vec::new();
    let mut scratch = Scratch::new();
    let raw = input.as_bytes();
    let mut index = 0;
    while index < raw.len() {
      while index < raw.len() && raw[index].is_ascii_whitespace() {
        index += 1;
      }
      if index == raw.len() {
        break;
      }
      let (text, next) = parse_vector_lexeme(input, index)?;
      index = next;
      let mut pair_li: SmallVec<[(u16, u8); 8]> = SmallVec::new();
      if raw.get(index) == Some(&b':') {
        index += 1;
        loop {
          while index < raw.len() && raw[index].is_ascii_whitespace() {
            index += 1;
          }
          let start = index;
          while index < raw.len() && raw[index].is_ascii_digit() {
            index += 1;
          }
          if start == index {
            return Err(TsError::Syntax("missing position"));
          }
          let position: u16 = input[start..index]
            .parse()
            .map_err(|_| TsError::Syntax("position out of range"))?;
          if position == 0 || position > POSITION_MAX {
            return Err(TsError::Syntax("position out of range"));
          }
          let mut pos_weight = WEIGHT_DEFAULT;
          if index < raw.len() && matches!(raw[index].to_ascii_uppercase(), WEIGHT_A..=WEIGHT_D) {
            pos_weight = raw[index].to_ascii_uppercase();
            index += 1;
          }
          pair_li.push((position, pos_weight));
          match raw.get(index) {
            Some(b',') => index += 1,
            None => break,
            Some(byte) if byte.is_ascii_whitespace() => break,
            Some(_) => {
              return Err(TsError::Syntax("unexpected byte after tsvector position"));
            }
          }
        }
      }
      // `expand_each` always yields the normalized surface first; keep only
      // that form, written straight into its final storage.
      let mut norm = LocalHipStr::from("");
      expand_each(
        text.trim(),
        LexConfig {
          lang: LangHint::Auto,
          max_form: 1,
          mode: Mode::Norm,
        },
        &mut scratch,
        |form| {
          if norm.is_empty() {
            norm = LocalHipStr::from(form);
          }
        },
      );
      if !norm.is_empty() {
        out.push(TsLexeme::with_pos_weight_li(norm, pair_li));
      }
    }
    Ok(Self::from_lexeme_li(out))
  }

  /// Sorted lexemes, exposed read-only so ordering invariant holds.
  #[inline]
  pub fn lexeme_li(&self) -> &[TsLexeme] {
    &self.lexeme_li
  }

  /// Finds one lexeme by normalized text.
  #[inline]
  pub fn find(&self, text: &str) -> Option<&TsLexeme> {
    self
      .lexeme_li
      .binary_search_by(|lexeme| lexeme.text.as_str().cmp(text))
      .ok()
      .and_then(|index| self.lexeme_li.get(index))
  }

  /// Iterates over every lexeme starting with `prefix`.
  pub(crate) fn prefix_slice(&self, prefix: &str) -> &[TsLexeme] {
    if prefix.is_empty() {
      return &[];
    }
    let start = self
      .lexeme_li
      .partition_point(|lexeme| lexeme.text.as_str() < prefix);
    let end =
      start + self.lexeme_li[start..].partition_point(|lexeme| lexeme.text.starts_with(prefix));
    &self.lexeme_li[start..end]
  }

  /// Iterates over the positions of one lexeme, or yields nothing when absent.
  #[inline]
  pub fn position_li(&self, text: &str) -> impl Iterator<Item = u16> + '_ {
    self
      .find(text)
      .into_iter()
      .flat_map(|lexeme| lexeme.position_li())
  }

  /// Whether the vector contains `text`.
  #[inline]
  pub fn contains(&self, text: &str) -> bool {
    self.find(text).is_some()
  }

  /// Assigns `weight` (`'A'..='D'`, case-insensitive) to every lexeme.
  ///
  /// A weight outside the PostgreSQL set is rejected instead of silently
  /// collapsing to `'D'`.
  pub fn setweight(mut self, weight: u8) -> Result<Self, TsError> {
    let weight = checked_weight(weight)?;
    for lexeme in &mut self.lexeme_li {
      lexeme.set_weight_all(weight);
    }
    Ok(self)
  }

  /// Removes all position and weight information cleanly.
  #[must_use]
  pub fn strip(mut self) -> Self {
    for lexeme in &mut self.lexeme_li {
      lexeme.strip_position();
    }
    self
  }

  /// Concatenates `other` after shifting its positions past the maximum position of `self`.
  #[must_use]
  pub fn concat(self, mut other: Self) -> Self {
    // Each lexeme stores positions in ascending order, so its last word holds
    // the largest position and the scan stays O(lexeme count).
    let shift = self
      .lexeme_li
      .iter()
      .filter_map(|lexeme| lexeme.pos_word_li.last().copied().map(unpack_pos))
      .max()
      .unwrap_or(0);
    if shift > 0 {
      let mut pair_li: SmallVec<[(u16, u8); 8]> = SmallVec::new();
      for lexeme in &mut other.lexeme_li {
        if lexeme.position_cnt() == 0 {
          continue;
        }
        pair_li.clear();
        for (position, weight) in lexeme.pos_weight_li() {
          pair_li.push((position.saturating_add(shift).min(POSITION_MAX), weight));
        }
        // Clamping can collapse several positions onto `POSITION_MAX`.
        fill_pos_slice(lexeme, &mut pair_li);
      }
    }
    let mut merged = self.lexeme_li;
    merged.extend(other.lexeme_li);
    Self::from_lexeme_li(merged)
  }

  /// Encodes the vector into its compact stored form.
  ///
  /// Counts that cannot be represented without truncation are rejected instead
  /// of silently clamped.
  pub fn encode(&self) -> Result<Vec<u8>, TsError> {
    let lexeme_cnt =
      u32::try_from(self.lexeme_li.len()).map_err(|_| TsError::Overflow("lexeme count"))?;
    let mut out = Vec::with_capacity(1 + 4 + self.lexeme_li.len() * 8);
    out.push(TS_VECTOR_VERSION);
    out.extend_from_slice(&lexeme_cnt.to_be_bytes());
    for lexeme in &self.lexeme_li {
      let text = lexeme.text.as_str();
      if text.is_empty() {
        return Err(TsError::Corrupt("empty tsvector lexeme"));
      }
      let text_len = u32::try_from(text.len()).map_err(|_| TsError::Overflow("lexeme length"))?;
      out.extend_from_slice(&text_len.to_be_bytes());
      out.extend_from_slice(text.as_bytes());
      out.push(lexeme.weight);
      let position_cnt =
        u16::try_from(lexeme.position_cnt()).map_err(|_| TsError::Overflow("position count"))?;
      out.extend_from_slice(&position_cnt.to_be_bytes());
      for &word in &lexeme.pos_word_li {
        out.extend_from_slice(&word.to_be_bytes());
      }
    }
    Ok(out)
  }

  /// Decodes the compact stored form.
  ///
  /// The shared [`WireReader`] owns the bounds checks, so a truncated or
  /// oversized field is rejected before any allocation or slice access.
  pub fn decode(raw: &[u8]) -> Result<Self, TsError> {
    let mut reader = WireReader::new(raw);
    let version = reader
      .u8()
      .map_err(|_| TsError::Corrupt("empty tsvector"))?;
    if version != TS_VECTOR_VERSION {
      return Err(TsError::Corrupt("unsupported tsvector version"));
    }
    let lexeme_cnt = reader
      .u32()
      .map_err(|_| TsError::Corrupt("tsvector count"))? as usize;
    let mut lexeme_li: Vec<TsLexeme> = Vec::with_capacity(lexeme_cnt.min(reader.remaining() / 7));
    let mut sorted = true;
    for _ in 0..lexeme_cnt {
      let text_len = reader
        .u32()
        .map_err(|_| TsError::Corrupt("tsvector lexeme length"))? as usize;
      let text_raw = reader
        .take(text_len)
        .map_err(|_| TsError::Corrupt("tsvector lexeme body"))?;
      let text = from_utf8(text_raw).map_err(|_| TsError::Corrupt("tsvector text"))?;
      if text.is_empty() {
        return Err(TsError::Corrupt("empty tsvector lexeme"));
      }
      let weight = reader
        .u8()
        .map_err(|_| TsError::Corrupt("tsvector weight"))?;
      if !matches!(weight, WEIGHT_A..=WEIGHT_D) {
        return Err(TsError::Corrupt("invalid tsvector weight"));
      }
      let position_cnt = reader
        .u16()
        .map_err(|_| TsError::Corrupt("tsvector position count"))?
        as usize;
      let position_raw = reader
        .take(position_cnt * 2)
        .map_err(|_| TsError::Corrupt("tsvector positions"))?;
      let lexeme = if position_cnt == 0 {
        TsLexeme::new(LocalHipStr::from(text), SmallVec::new(), weight)
      } else {
        let mut pos_word_li: SmallVec<[u16; 8]> = SmallVec::with_capacity(position_cnt);
        let mut ordered = true;
        let mut prev = 0_u16;
        let mut best_weight = WEIGHT_DEFAULT;
        let mut weight_mask = WeightMask::NONE;
        for chunk in position_raw.as_chunks::<2>().0 {
          let word = u16::from_be_bytes(*chunk);
          let position = unpack_pos(word);
          if position == 0 {
            return Err(TsError::Corrupt("tsvector position out of range"));
          }
          ordered &= position > prev;
          prev = position;
          let weight = unpack_weight(word);
          best_weight = best_weight.min(weight);
          weight_mask = weight_mask | WeightMask::from_weight(weight);
          pos_word_li.push(word);
        }
        if ordered {
          // The encoder stores sorted, deduplicated packed positions, so the
          // words can be kept verbatim without a second sort.
          TsLexeme {
            text: LocalHipStr::from(text),
            pos_word_li,
            weight: best_weight,
            weight_mask,
          }
        } else {
          TsLexeme::with_pos_weight_li(
            LocalHipStr::from(text),
            pos_word_li
              .iter()
              .map(|&word| (unpack_pos(word), unpack_weight(word))),
          )
        }
      };
      if sorted && let Some(prev) = lexeme_li.last() {
        sorted = prev.text < lexeme.text;
      }
      lexeme_li.push(lexeme);
    }
    if reader.remaining() != 0 {
      return Err(TsError::Corrupt("trailing tsvector bytes"));
    }
    if sorted {
      Ok(Self { lexeme_li })
    } else {
      Ok(Self::from_lexeme_li(lexeme_li))
    }
  }
}

/// Parses one single-quoted lexeme starting at the quote at `start`.
///
/// Returns the unescaped text and the index just past the closing quote.
/// `\'` and `''` both denote a literal quote. A body without escapes or
/// doubled quotes is returned as a borrowed slice; otherwise it is rebuilt
/// into an owned string. `unclosed_err` names the caller's literal kind.
pub(crate) fn parse_quoted_lexeme<'a>(
  input: &'a str,
  start: usize,
  unclosed_err: &'static str,
) -> Result<(Cow<'a, str>, usize), TsError> {
  let raw = input.as_bytes();
  let body_start = start + 1;
  let mut index = body_start;
  // Fast path: scan for an escape or doubled quote before the closing quote.
  while let Some(&byte) = raw.get(index) {
    match byte {
      b'\'' if raw.get(index + 1) == Some(&b'\'') => break,
      b'\'' => return Ok((Cow::Borrowed(&input[body_start..index]), index + 1)),
      b'\\' => break,
      _ => {
        let ch = input[index..]
          .chars()
          .next()
          .ok_or(TsError::Syntax(unclosed_err))?;
        index += ch.len_utf8();
      }
    }
  }
  // Slow path: rebuild the body, resolving escapes and doubled quotes.
  let mut out = String::new();
  let mut index = body_start;
  while let Some(&byte) = raw.get(index) {
    match byte {
      b'\'' if raw.get(index + 1) == Some(&b'\'') => {
        out.push('\'');
        index += 2;
      }
      b'\'' => return Ok((Cow::Owned(out), index + 1)),
      b'\\' => {
        let next = index + 1;
        let escaped = input[next..]
          .chars()
          .next()
          .ok_or(TsError::Syntax(unclosed_err))?;
        out.push(escaped);
        index = next + escaped.len_utf8();
      }
      _ => {
        let ch = input[index..]
          .chars()
          .next()
          .ok_or(TsError::Syntax(unclosed_err))?;
        out.push(ch);
        index += ch.len_utf8();
      }
    }
  }
  Err(TsError::Syntax(unclosed_err))
}

/// Parses one vector lexeme, returning its unescaped text and the next input index.
fn parse_vector_lexeme<'a>(input: &'a str, start: usize) -> Result<(Cow<'a, str>, usize), TsError> {
  if input.as_bytes().get(start) != Some(&b'\'') {
    return parse_bare_lexeme(input, start);
  }
  parse_quoted_lexeme(input, start, "unterminated tsvector lexeme")
}

/// Parses one unquoted vector lexeme, honouring backslash escapes.
fn parse_bare_lexeme(input: &str, start: usize) -> Result<(Cow<'_, str>, usize), TsError> {
  let raw = input.as_bytes();
  let mut end = start;
  let mut escaped = false;
  while end < raw.len() {
    match raw[end] {
      b'\\' => {
        escaped = true;
        end += 1;
        let ch = input[end..]
          .chars()
          .next()
          .ok_or(TsError::Syntax("tsvector escape"))?;
        end += ch.len_utf8();
      }
      byte if byte.is_ascii_whitespace() || byte == b':' => break,
      _ => {
        let ch = input[end..]
          .chars()
          .next()
          .ok_or(TsError::Syntax("tsvector utf8"))?;
        end += ch.len_utf8();
      }
    }
  }
  if end == start {
    return Err(TsError::Syntax("empty tsvector lexeme"));
  }
  if !escaped {
    return Ok((Cow::Borrowed(&input[start..end]), end));
  }
  let mut out = String::with_capacity(end - start);
  let mut index = start;
  while index < end {
    let ch = input[index..]
      .chars()
      .next()
      .ok_or(TsError::Syntax("tsvector utf8"))?;
    if ch == '\\' {
      let next = index + 1;
      let escaped = input[next..]
        .chars()
        .next()
        .ok_or(TsError::Syntax("tsvector escape"))?;
      out.push(escaped);
      index = next + escaped.len_utf8();
    } else {
      out.push(ch);
      index += ch.len_utf8();
    }
  }
  Ok((Cow::Owned(out), end))
}

impl fmt::Display for TsVector {
  fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
    let mut itoa = ItoaBuffer::new();
    for (idx, lexeme) in self.lexeme_li.iter().enumerate() {
      if idx != 0 {
        out.write_char(' ')?;
      }
      write_quoted(out, lexeme.text.as_str())?;
      if lexeme.position_cnt() != 0 {
        out.write_char(':')?;
        for (offset, (position, weight)) in lexeme.pos_weight_li().enumerate() {
          if offset != 0 {
            out.write_char(',')?;
          }
          out.write_str(itoa.format(position))?;
          if weight != WEIGHT_DEFAULT {
            out.write_char(char::from(weight))?;
          }
        }
      }
    }
    Ok(())
  }
}

/// Writes one single-quoted, backslash-escaped lexeme.
pub(crate) fn write_quoted(out: &mut impl fmt::Write, text: &str) -> fmt::Result {
  out.write_char('\'')?;
  let mut start = 0_usize;
  for (index, ch) in text.char_indices() {
    if matches!(ch, '\'' | '\\') {
      if index > start {
        out.write_str(&text[start..index])?;
      }
      out.write_char('\\')?;
      out.write_char(ch)?;
      start = index + ch.len_utf8();
    }
  }
  if start < text.len() {
    out.write_str(&text[start..])?;
  }
  out.write_char('\'')
}
