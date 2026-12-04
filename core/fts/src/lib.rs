//! Multilingual full-text search kernel backed by `mcut` and `lexf`.
//!
//! Combines `mcut::MCUT` (`CutMode::Search`) segmentation with `lexf`
//! morphological expansion and query normalization so documents in any language
//! index both their canonical surface form and algorithmic roots at the exact
//! same 1-based token position (`<->` / `<N>` phrase distance stays intact).

use core::{
  fmt,
  mem::take,
  ops::{BitAnd, BitOr, Not},
  str::from_utf8,
};

use hipstr::LocalHipStr;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};
use lexf::{DEFAULT_MAX_FORM, LangHint, LexConfig, Mode, Scratch, detect_lang, expand_each};
use mcut::{Cut, CutMode, MCUT, TokenKind};
use smallvec::{SmallVec, smallvec};
use thiserror::Error;

/// Highest relevance weight (`'A'`).
pub const WEIGHT_A: u8 = b'A';
/// Second relevance weight (`'B'`).
pub const WEIGHT_B: u8 = b'B';
/// Third relevance weight (`'C'`).
pub const WEIGHT_C: u8 = b'C';
/// Lowest relevance weight (`'D'`).
pub const WEIGHT_D: u8 = b'D';
/// Default weight assigned by [`TsVector::from_text`].
pub const WEIGHT_DEFAULT: u8 = WEIGHT_D;
/// Bitmask matching every `A..=D` weight.
pub const WEIGHT_MASK_ALL: u8 = 0b1111;
/// Maximum 1-based token position PostgreSQL stores in a `tsvector`.
pub const POSITION_MAX: u16 = 16_383;
/// Legacy wire format version for binary `tsvector` encoding.
const TS_VECTOR_VERSION_V1: u8 = 1;
/// Wire format version encoding per-position weights cleanly.
const TS_VECTOR_VERSION: u8 = 2;
/// Shift storing the 2-bit weight tag inside a packed v2 position word.
const PACK_WEIGHT_SHIFT: u32 = 14;
/// Mask extracting the 14-bit 1-based position from a packed v2 word.
const PACK_POS_MASK: u16 = POSITION_MAX;

/// Sorted PostgreSQL English stop words skipped when `TsConfig::English`
/// or auto-detected English runs.
const ENGLISH_STOPWORD: &[&str] = &[
  "a",
  "about",
  "above",
  "after",
  "again",
  "against",
  "all",
  "am",
  "an",
  "and",
  "any",
  "are",
  "aren't",
  "as",
  "at",
  "be",
  "because",
  "been",
  "before",
  "being",
  "below",
  "between",
  "both",
  "but",
  "by",
  "can't",
  "cannot",
  "could",
  "couldn't",
  "did",
  "didn't",
  "do",
  "does",
  "doesn't",
  "doing",
  "don't",
  "down",
  "during",
  "each",
  "few",
  "for",
  "from",
  "further",
  "had",
  "hadn't",
  "has",
  "hasn't",
  "have",
  "haven't",
  "having",
  "he",
  "he'd",
  "he'll",
  "he's",
  "her",
  "here",
  "here's",
  "hers",
  "herself",
  "him",
  "himself",
  "his",
  "how",
  "how's",
  "i",
  "i'd",
  "i'll",
  "i'm",
  "i've",
  "if",
  "in",
  "into",
  "is",
  "isn't",
  "it",
  "it's",
  "its",
  "itself",
  "let's",
  "me",
  "more",
  "most",
  "mustn't",
  "my",
  "myself",
  "no",
  "nor",
  "not",
  "of",
  "off",
  "on",
  "once",
  "only",
  "or",
  "other",
  "ought",
  "our",
  "ours",
  "ourselves",
  "out",
  "over",
  "own",
  "same",
  "shan't",
  "she",
  "she'd",
  "she'll",
  "she's",
  "should",
  "shouldn't",
  "so",
  "some",
  "such",
  "than",
  "that",
  "that's",
  "the",
  "their",
  "theirs",
  "them",
  "themselves",
  "then",
  "there",
  "there's",
  "these",
  "they",
  "they'd",
  "they'll",
  "they're",
  "they've",
  "this",
  "those",
  "through",
  "to",
  "too",
  "under",
  "until",
  "up",
  "very",
  "was",
  "wasn't",
  "we",
  "we'd",
  "we'll",
  "we're",
  "we've",
  "were",
  "weren't",
  "what",
  "what's",
  "when",
  "when's",
  "where",
  "where's",
  "which",
  "while",
  "who",
  "who's",
  "whom",
  "why",
  "why's",
  "with",
  "won't",
  "would",
  "wouldn't",
  "you",
  "you'd",
  "you'll",
  "you're",
  "you've",
  "your",
  "yours",
  "yourself",
  "yourselves",
];

/// Full-text parsing or codec failure.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum TsError {
  /// Malformed `tsvector` or `tsquery` text literal.
  #[error("full-text syntax error: {0}")]
  Syntax(&'static str),
  /// Corrupt binary `tsvector` payload.
  #[error("corrupt full-text row: {0}")]
  Corrupt(&'static str),
}

/// Text search configuration selecting segmentation and morphological rules.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum TsConfig {
  /// Automatic language detection + `mcut` search segmentation + `lexf` multi-form stemming.
  #[default]
  Auto,
  /// Every token keeps only its canonical lowercased surface form without stemming or stop-word removal.
  Simple,
  /// English search configuration with PostgreSQL stop-word position gaps and multi-form stemming.
  English,
  /// German search configuration.
  German,
  /// French search configuration.
  French,
  /// Spanish search configuration.
  Spanish,
  /// Portuguese search configuration.
  Portuguese,
  /// Italian search configuration.
  Italian,
  /// Dutch search configuration.
  Dutch,
  /// Swedish search configuration.
  Swedish,
  /// Turkish search configuration.
  Turkish,
  /// Chinese (Simplified <-> Traditional) search configuration.
  Chinese,
  /// Japanese search configuration.
  Japanese,
  /// Korean search configuration.
  Korean,
  /// Russian search configuration.
  Russian,
  /// Arabic search configuration.
  Arabic,
  /// Greek search configuration.
  Greek,
}

impl TsConfig {
  /// Parses a PostgreSQL `regconfig` or ISO language name.
  pub fn from_name(raw: &str) -> Option<Self> {
    let name = raw.trim();
    if name.eq_ignore_ascii_case("auto")
      || name.eq_ignore_ascii_case("multilingual")
      || name.eq_ignore_ascii_case("pg_catalog.auto")
    {
      return Some(Self::Auto);
    }
    if name.eq_ignore_ascii_case("simple") || name.eq_ignore_ascii_case("pg_catalog.simple") {
      return Some(Self::Simple);
    }
    let bare = if name
      .as_bytes()
      .get(..11)
      .is_some_and(|p| p.eq_ignore_ascii_case(b"pg_catalog."))
    {
      &name[11..]
    } else {
      name
    };
    match LangHint::from_code(bare)? {
      LangHint::Auto | LangHint::Other => Some(Self::Auto),
      LangHint::En => Some(Self::English),
      LangHint::De => Some(Self::German),
      LangHint::Fr => Some(Self::French),
      LangHint::Es => Some(Self::Spanish),
      LangHint::Pt => Some(Self::Portuguese),
      LangHint::It => Some(Self::Italian),
      LangHint::Nl => Some(Self::Dutch),
      LangHint::Sv => Some(Self::Swedish),
      LangHint::Tr => Some(Self::Turkish),
      LangHint::Zh => Some(Self::Chinese),
      LangHint::Ja => Some(Self::Japanese),
      LangHint::Ko => Some(Self::Korean),
      LangHint::Ru => Some(Self::Russian),
      LangHint::Ar => Some(Self::Arabic),
      LangHint::El => Some(Self::Greek),
    }
  }

  /// Whether a GIN index tokenized with `self` reproduces
  /// `to_tsvector(vector_cfg, text)` for every row exactly.
  ///
  /// Segmentation and `lexf` expansion are deterministic per configuration, so
  /// an index answers the expression only when it indexes with the same config.
  #[inline]
  pub const fn covers_vector(self, vector_cfg: Self) -> bool {
    self as u8 == vector_cfg as u8
  }

  /// Maps configuration to `lexf` language hint.
  #[inline]
  pub const fn lang_hint(self) -> LangHint {
    match self {
      Self::Auto | Self::Simple => LangHint::Auto,
      Self::English => LangHint::En,
      Self::German => LangHint::De,
      Self::French => LangHint::Fr,
      Self::Spanish => LangHint::Es,
      Self::Portuguese => LangHint::Pt,
      Self::Italian => LangHint::It,
      Self::Dutch => LangHint::Nl,
      Self::Swedish => LangHint::Sv,
      Self::Turkish => LangHint::Tr,
      Self::Chinese => LangHint::Zh,
      Self::Japanese => LangHint::Ja,
      Self::Korean => LangHint::Ko,
      Self::Russian => LangHint::Ru,
      Self::Arabic => LangHint::Ar,
      Self::Greek => LangHint::El,
    }
  }

  /// Resolves the concrete language for indexing or querying `text`.
  fn resolve_lang(self, text: &str) -> LangHint {
    if self == Self::Auto {
      detect_lang(text)
    } else {
      self.lang_hint()
    }
  }
}

/// Returns whether lowercase normalized `word` is a PostgreSQL English stop word.
#[inline]
fn is_stopword(word: &str) -> bool {
  ENGLISH_STOPWORD.binary_search(&word).is_ok()
}

/// Returns whether English stop-word filtering applies under `(cfg, lang)`.
#[inline]
fn is_cfg_stopword(cfg: TsConfig, lang: LangHint, word: &str) -> bool {
  (cfg == TsConfig::English || (cfg != TsConfig::Simple && lang == LangHint::En))
    && is_stopword(word)
}

fn normalize_surface_into(input: &str, scratch: &mut Scratch, out: &mut String) {
  out.clear();
  let cfg = LexConfig {
    lang: LangHint::Auto,
    max_form: 1,
    mode: Mode::Norm,
  };
  expand_each(input, cfg, scratch, |form| {
    if out.is_empty() {
      out.push_str(form);
    }
  });
}

/// Normalizes a standalone lexeme into its canonical surface form.
fn normalize_lexeme(raw: &str) -> Box<str> {
  let mut buf = String::new();
  let mut scratch = Scratch::new();
  normalize_surface_into(raw.trim(), &mut scratch, &mut buf);
  buf.into_boxed_str()
}

/// One normalized lexeme entry inside a [`TsVector`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TsLexeme {
  /// Normalized lexeme text.
  pub text: LocalHipStr<'static>,
  /// Sorted, deduplicated 1-based token positions.
  pub position_li: SmallVec<[u16; 4]>,
  /// Per-position weight letter (`'A'..='D'`), aligned with `position_li`.
  pub pos_weight_li: SmallVec<[u8; 4]>,
  /// Highest-priority weight letter across `pos_weight_li`, `'A'` through `'D'`.
  pub weight: u8,
}

impl TsLexeme {
  /// Builds one lexeme, sorting and deduplicating its positions with uniform `weight`.
  pub fn new(
    text: impl Into<LocalHipStr<'static>>,
    mut position_li: SmallVec<[u16; 4]>,
    weight: u8,
  ) -> Self {
    position_li.sort_unstable();
    position_li.dedup();
    let w = normalize_weight(weight);
    let pos_weight_li = smallvec![w; position_li.len()];
    Self {
      text: text.into(),
      position_li,
      pos_weight_li,
      weight: w,
    }
  }

  /// Builds one lexeme from per-position `(position, weight)` pairs, keeping highest priority weight per position.
  pub fn with_pos_weight_li(
    text: impl Into<LocalHipStr<'static>>,
    mut pair_li: Vec<(u16, u8)>,
  ) -> Self {
    for (_, w) in &mut pair_li {
      *w = normalize_weight(*w);
    }
    pair_li.sort_unstable_by(|left, right| left.0.cmp(&right.0).then(left.1.cmp(&right.1)));
    pair_li.dedup_by_key(|pair| pair.0);
    let mut position_li = SmallVec::with_capacity(pair_li.len());
    let mut pos_weight_li = SmallVec::with_capacity(pair_li.len());
    let mut best_weight = WEIGHT_DEFAULT;
    for (pos, w) in pair_li {
      position_li.push(pos);
      pos_weight_li.push(w);
      best_weight = best_weight.min(w);
    }
    Self {
      text: text.into(),
      position_li,
      pos_weight_li,
      weight: best_weight,
    }
  }

  /// Effective weight at position index `idx`.
  #[inline]
  pub fn pos_weight(&self, idx: usize) -> u8 {
    self
      .pos_weight_li
      .get(idx)
      .copied()
      .map_or(self.weight, normalize_weight)
  }

  /// Bitmask of all weights present on this lexeme.
  #[inline]
  pub fn weight_mask(&self) -> u8 {
    if self.pos_weight_li.is_empty() {
      return weight_bit(self.weight);
    }
    self
      .pos_weight_li
      .iter()
      .fold(0_u8, |mask, w| mask | weight_bit(*w))
  }

  /// Number of occurrences inside the document.
  #[inline]
  pub fn occurrence_cnt(&self) -> usize {
    self.position_li.len()
  }
}

#[inline]
const fn normalize_weight(weight: u8) -> u8 {
  let upper = weight.to_ascii_uppercase();
  if matches!(upper, b'A'..=b'D') {
    upper
  } else {
    WEIGHT_DEFAULT
  }
}

#[inline]
const fn weight_bit(weight: u8) -> u8 {
  match normalize_weight(weight) {
    WEIGHT_A => 0b1000,
    WEIGHT_B => 0b0100,
    WEIGHT_C => 0b0010,
    _ => 0b0001,
  }
}

/// Parsed `tsvector`: lexemes sorted lexicographically by text.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TsVector {
  /// Sorted lexemes.
  lexeme_li: Vec<TsLexeme>,
}

impl TsVector {
  /// Creates an empty vector.
  #[inline]
  pub const fn new() -> Self {
    Self {
      lexeme_li: Vec::new(),
    }
  }

  /// Tokenizes `text` under `cfg` and builds a `TsVector`.
  ///
  /// Under `TsConfig::Simple`, `mcut::CutMode::Precise` keeps canonical lowercased
  /// surface tokens with no stemming or stop-word filtering. Under `Auto` or
  /// language-specific configs, `mcut::CutMode::Search` plus `lexf::expand_each`
  /// emit both surface and root forms sharing the parent token's 1-based ordinal.
  pub fn from_text(text: &str, cfg: TsConfig) -> Self {
    let mut map: HashMap<LocalHipStr<'static>, SmallVec<[u16; 4]>> = HashMap::new();
    let mut scratch = Scratch::new();
    let mut surface = String::new();
    let cut_mode = if cfg == TsConfig::Simple {
      CutMode::Precise
    } else {
      CutMode::Search
    };
    let lang = cfg.resolve_lang(text);
    let lex_cfg = LexConfig {
      lang,
      max_form: DEFAULT_MAX_FORM,
      mode: Mode::NormAndStem,
    };

    let mut parent_end = 0_usize;
    let mut position = 0_u16;
    let mut tok_li = MCUT.cut(text, cut_mode);
    tok_li.retain(|t| t.kind != TokenKind::Punct);
    if cut_mode == CutMode::Search {
      // CJK/Thai dictionary segmentation emits subwords before their parent compound;
      // sort by `(start, Reverse(end))` so parent spans always advance position first.
      tok_li.sort_unstable_by(|a, b| a.start.cmp(&b.start).then_with(|| b.end.cmp(&a.end)));
    }
    for tok in tok_li {
      let is_primary = tok.start >= parent_end;
      if is_primary {
        if position == POSITION_MAX {
          break;
        }
        position += 1;
        parent_end = tok.end;
      }

      if cfg == TsConfig::Simple {
        normalize_surface_into(tok.text, &mut scratch, &mut surface);
        insert_pos(&mut map, &surface, position);
        continue;
      }

      normalize_surface_into(tok.text, &mut scratch, &mut surface);
      if is_cfg_stopword(cfg, lang, &surface) {
        continue;
      }

      expand_each(tok.text, lex_cfg, &mut scratch, |form| {
        insert_pos(&mut map, form, position);
      });
    }

    let mut lexeme_li: Vec<TsLexeme> = map
      .into_iter()
      .map(|(word, pos_li)| TsLexeme::new(word, pos_li, WEIGHT_DEFAULT))
      .collect();
    lexeme_li.sort_unstable_by(|left, right| left.text.cmp(&right.text));
    Self { lexeme_li }
  }

  /// Builds a vector from explicit lexemes, merging duplicates and keeping highest weight per position.
  pub fn from_lexeme_li(mut lexeme_li: Vec<TsLexeme>) -> Self {
    lexeme_li.sort_unstable_by(|left, right| left.text.cmp(&right.text));
    lexeme_li.dedup_by(|later, kept| {
      if later.text != kept.text {
        return false;
      }
      let mut pair_li = Vec::with_capacity(kept.position_li.len() + later.position_li.len());
      for (idx, &pos) in kept.position_li.iter().enumerate() {
        pair_li.push((pos, kept.pos_weight(idx)));
      }
      for (idx, &pos) in later.position_li.iter().enumerate() {
        pair_li.push((pos, later.pos_weight(idx)));
      }
      let merged_weight = kept.weight.min(later.weight);
      if pair_li.is_empty() {
        kept.weight = normalize_weight(merged_weight);
      } else {
        let merged = Self::merge_pairs(kept.text.clone(), pair_li);
        kept.position_li = merged.position_li;
        kept.pos_weight_li = merged.pos_weight_li;
        kept.weight = merged.weight.min(normalize_weight(merged_weight));
      }
      true
    });
    Self { lexeme_li }
  }

  fn merge_pairs(text: LocalHipStr<'static>, pair_li: Vec<(u16, u8)>) -> TsLexeme {
    TsLexeme::with_pos_weight_li(text, pair_li)
  }

  /// Parses the PostgreSQL text form `'lex':1,2A 'other':3`.
  pub fn parse(input: &str) -> Result<Self, TsError> {
    let mut out = Vec::new();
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
      let mut pair_li = Vec::new();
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
          if index < raw.len() && matches!(raw[index].to_ascii_uppercase(), b'A'..=b'D') {
            pos_weight = raw[index].to_ascii_uppercase();
            index += 1;
          }
          pair_li.push((position, pos_weight));
          match raw.get(index) {
            Some(b',') => index += 1,
            _ => break,
          }
        }
      }
      let norm = normalize_lexeme(&text);
      if !norm.is_empty() {
        out.push(TsLexeme::with_pos_weight_li(norm.as_ref(), pair_li));
      }
    }
    Ok(Self::from_lexeme_li(out))
  }

  /// Sorted lexemes, exposed read-only so ordering invariant holds.
  #[inline]
  pub fn lexeme_li(&self) -> &[TsLexeme] {
    &self.lexeme_li
  }

  /// Number of distinct lexemes.
  #[inline]
  pub fn len(&self) -> usize {
    self.lexeme_li.len()
  }

  /// Whether the vector has no lexeme.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.lexeme_li.is_empty()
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
  pub fn prefix_slice(&self, prefix: &str) -> &[TsLexeme] {
    if prefix.is_empty() {
      return &[];
    }
    let start = self
      .lexeme_li
      .partition_point(|lexeme| lexeme.text.as_str() < prefix);
    let mut end = start;
    while end < self.lexeme_li.len() && self.lexeme_li[end].text.starts_with(prefix) {
      end += 1;
    }
    &self.lexeme_li[start..end]
  }

  /// Position list of one lexeme, or an empty slice.
  #[inline]
  pub fn position_li(&self, text: &str) -> &[u16] {
    self
      .find(text)
      .map_or(&[], |lexeme| lexeme.position_li.as_slice())
  }

  /// Whether the vector contains `text`.
  #[inline]
  pub fn contains(&self, text: &str) -> bool {
    self.find(text).is_some()
  }

  /// Assigns `weight` (`'A'..='D'`) to every lexeme in the vector.
  #[must_use]
  pub fn setweight(mut self, weight: u8) -> Self {
    let w = normalize_weight(weight);
    for lexeme in &mut self.lexeme_li {
      lexeme.weight = w;
      lexeme.pos_weight_li.fill(w);
    }
    self
  }

  /// Removes all position and weight information cleanly.
  #[must_use]
  pub fn strip(mut self) -> Self {
    for lexeme in &mut self.lexeme_li {
      lexeme.position_li.clear();
      lexeme.pos_weight_li.clear();
      lexeme.weight = WEIGHT_DEFAULT;
    }
    self
  }

  /// Concatenates `other` after shifting its positions past the maximum position of `self`.
  #[must_use]
  pub fn concat(self, mut other: Self) -> Self {
    let shift = self
      .lexeme_li
      .iter()
      .flat_map(|l| l.position_li.iter().copied())
      .max()
      .unwrap_or(0);
    for lexeme in &mut other.lexeme_li {
      for pos in &mut lexeme.position_li {
        *pos = pos.saturating_add(shift).min(POSITION_MAX);
      }
    }
    let mut merged = self.lexeme_li;
    merged.extend(other.lexeme_li);
    Self::from_lexeme_li(merged)
  }

  /// Encodes the vector into its compact stored form.
  pub fn encode(&self) -> Vec<u8> {
    let lexeme_cnt = u32::try_from(self.lexeme_li.len()).unwrap_or(u32::MAX);
    let mut out = Vec::with_capacity(1 + 4 + self.lexeme_li.len() * 8);
    out.push(TS_VECTOR_VERSION);
    out.extend_from_slice(&lexeme_cnt.to_be_bytes());
    for lexeme in &self.lexeme_li {
      let text_len = u32::try_from(lexeme.text.len()).unwrap_or(u32::MAX);
      let text = lexeme
        .text
        .get(..usize::try_from(text_len).unwrap_or(usize::MAX))
        .unwrap_or("");
      out.extend_from_slice(&text_len.to_be_bytes());
      out.extend_from_slice(text.as_bytes());
      out.push(lexeme.weight);
      let position_cnt = u16::try_from(lexeme.position_li.len()).unwrap_or(u16::MAX);
      out.extend_from_slice(&position_cnt.to_be_bytes());
      for (idx, position) in lexeme
        .position_li
        .iter()
        .take(usize::from(position_cnt))
        .enumerate()
      {
        let w_tag = u16::from(WEIGHT_D.saturating_sub(lexeme.pos_weight(idx)) & 0b11);
        let packed = (*position & PACK_POS_MASK) | (w_tag << PACK_WEIGHT_SHIFT);
        out.extend_from_slice(&packed.to_be_bytes());
      }
    }
    out
  }

  /// Decodes the compact stored form.
  pub fn decode(raw: &[u8]) -> Result<Self, TsError> {
    let Some((&version, rest)) = raw.split_first() else {
      return Err(TsError::Corrupt("empty tsvector"));
    };
    if version != TS_VECTOR_VERSION && version != TS_VECTOR_VERSION_V1 {
      return Err(TsError::Corrupt("unsupported tsvector version"));
    }
    let (cnt_raw, mut data) = rest
      .split_at_checked(4)
      .ok_or(TsError::Corrupt("tsvector count"))?;
    let lexeme_cnt = u32::from_be_bytes(
      cnt_raw
        .try_into()
        .map_err(|_| TsError::Corrupt("tsvector count"))?,
    ) as usize;
    let mut lexeme_li: Vec<TsLexeme> = Vec::with_capacity(lexeme_cnt.min(data.len() / 7));
    let mut sorted = true;
    for _ in 0..lexeme_cnt {
      let (text_len_raw, tail) = data
        .split_at_checked(4)
        .ok_or(TsError::Corrupt("tsvector lexeme length"))?;
      let text_len = u32::from_be_bytes(
        text_len_raw
          .try_into()
          .map_err(|_| TsError::Corrupt("tsvector lexeme length"))?,
      ) as usize;
      let (text_raw, tail) = tail
        .split_at_checked(text_len)
        .ok_or(TsError::Corrupt("tsvector lexeme body"))?;
      let text = from_utf8(text_raw).map_err(|_| TsError::Corrupt("tsvector text"))?;
      let (&weight, tail) = tail
        .split_first()
        .ok_or(TsError::Corrupt("tsvector weight"))?;
      let (position_cnt_raw, tail) = tail
        .split_at_checked(2)
        .ok_or(TsError::Corrupt("tsvector position count"))?;
      let position_cnt = u16::from_be_bytes(
        position_cnt_raw
          .try_into()
          .map_err(|_| TsError::Corrupt("tsvector position count"))?,
      ) as usize;
      let (position_raw, tail) = tail
        .split_at_checked(position_cnt * 2)
        .ok_or(TsError::Corrupt("tsvector positions"))?;
      let lexeme = if version == TS_VECTOR_VERSION_V1 {
        let position_li: SmallVec<[u16; 4]> = position_raw
          .as_chunks::<2>()
          .0
          .iter()
          .map(|chunk| u16::from_be_bytes(*chunk))
          .collect();
        TsLexeme::new(LocalHipStr::from(text), position_li, weight)
      } else {
        let pair_li: Vec<(u16, u8)> = position_raw
          .as_chunks::<2>()
          .0
          .iter()
          .map(|chunk| {
            let packed = u16::from_be_bytes(*chunk);
            let pos = packed & PACK_POS_MASK;
            let tag = ((packed >> PACK_WEIGHT_SHIFT) & 0b11) as u8;
            (pos, WEIGHT_D.saturating_sub(tag))
          })
          .collect();
        if pair_li.is_empty() {
          TsLexeme::new(LocalHipStr::from(text), SmallVec::new(), weight)
        } else {
          TsLexeme::with_pos_weight_li(LocalHipStr::from(text), pair_li)
        }
      };
      if sorted && let Some(prev) = lexeme_li.last() {
        sorted = prev.text < lexeme.text;
      }
      lexeme_li.push(lexeme);
      data = tail;
    }
    if !data.is_empty() {
      return Err(TsError::Corrupt("trailing tsvector bytes"));
    }
    if sorted {
      Ok(Self { lexeme_li })
    } else {
      Ok(Self::from_lexeme_li(lexeme_li))
    }
  }
}

fn insert_pos(
  map: &mut HashMap<LocalHipStr<'static>, SmallVec<[u16; 4]>>,
  lexeme: &str,
  position: u16,
) {
  if lexeme.is_empty() {
    return;
  }
  match map.get_mut(lexeme) {
    Some(pos_li) => pos_li.push(position),
    None => {
      map.insert(LocalHipStr::from(lexeme), smallvec![position]);
    }
  }
}

/// Parses one vector lexeme, returning its text and the next input index.
fn parse_vector_lexeme(input: &str, start: usize) -> Result<(String, usize), TsError> {
  let raw = input.as_bytes();
  if raw.get(start) != Some(&b'\'') {
    let mut end = start;
    while end < raw.len() && !raw[end].is_ascii_whitespace() && raw[end] != b':' {
      end += 1;
    }
    if end == start {
      return Err(TsError::Syntax("empty tsvector lexeme"));
    }
    return Ok((input[start..end].to_owned(), end));
  }
  let mut out = String::new();
  let mut index = start + 1;
  while index < raw.len() {
    match raw[index] {
      b'\'' if raw.get(index + 1) == Some(&b'\'') => {
        out.push('\'');
        index += 2;
      }
      b'\'' => return Ok((out, index + 1)),
      b'\\' if index + 1 < raw.len() => {
        let ch = input[index + 1..]
          .chars()
          .next()
          .ok_or(TsError::Syntax("escape"))?;
        out.push(ch);
        index += 1 + ch.len_utf8();
      }
      _ => {
        let ch = input[index..]
          .chars()
          .next()
          .ok_or(TsError::Syntax("utf8"))?;
        out.push(ch);
        index += ch.len_utf8();
      }
    }
  }
  Err(TsError::Syntax("unterminated tsvector lexeme"))
}

impl fmt::Display for TsVector {
  fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
    for (idx, lexeme) in self.lexeme_li.iter().enumerate() {
      if idx != 0 {
        out.write_str(" ")?;
      }
      out.write_str("'")?;
      for ch in lexeme.text.chars() {
        if matches!(ch, '\'' | '\\') {
          out.write_str("\\")?;
        }
        write!(out, "{ch}")?;
      }
      out.write_str("'")?;
      if !lexeme.position_li.is_empty() {
        out.write_str(":")?;
        for (offset, position) in lexeme.position_li.iter().enumerate() {
          if offset != 0 {
            out.write_str(",")?;
          }
          write!(out, "{position}")?;
          let pos_weight = lexeme.pos_weight(offset);
          if pos_weight != WEIGHT_DEFAULT {
            write!(out, "{}", pos_weight as char)?;
          }
        }
      }
    }
    Ok(())
  }
}

/// Parsed `tsquery` expression tree.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TsQuery {
  /// Exact normalized lexeme.
  Lexeme(Box<str>),
  /// Prefix match (`'term':*`).
  Prefix(Box<str>),
  /// Weight-scoped match (`'term':A`, `'term':AB`, `'term':*A`).
  Weighted {
    /// Underlying query operand.
    query: Box<Self>,
    /// Allowed weight bitmask (`8 = A, 4 = B, 2 = C, 1 = D`).
    weight_mask: u8,
  },
  /// All operands must match.
  And(Vec<Self>),
  /// At least one operand must match (`item_li[0]` holds the primary surface when expanded).
  Or(Vec<Self>),
  /// Operand must not match.
  Not(Box<Self>),
  /// `left` is followed by `right` exactly `distance` positions later.
  Phrase {
    /// First operand.
    left: Box<Self>,
    /// Second operand.
    right: Box<Self>,
    /// Required position gap; `<->` uses `1`.
    distance: u16,
  },
}

impl TsQuery {
  /// Builds one normalized lexeme query.
  pub fn lexeme(text: &str) -> Self {
    Self::Lexeme(normalize_lexeme(text))
  }

  /// Builds one normalized prefix (`:*`) query.
  pub fn prefix(text: &str) -> Self {
    Self::Prefix(normalize_lexeme(text))
  }

  /// Combines operands with `AND`, flattening and collapsing trivial shapes.
  pub fn and_li(mut item_li: Vec<Self>) -> Self {
    let mut out = Vec::with_capacity(item_li.len());
    for item in item_li.drain(..) {
      match item {
        Self::And(inner) => out.extend(inner),
        other => out.push(other),
      }
    }
    match out.len() {
      0 => Self::And(out),
      1 => out.pop().unwrap_or(Self::And(Vec::new())),
      _ => Self::And(out),
    }
  }

  /// Combines operands with `OR`, flattening and collapsing trivial shapes.
  pub fn or_li(mut item_li: Vec<Self>) -> Self {
    let mut out = Vec::with_capacity(item_li.len());
    for item in item_li.drain(..) {
      match item {
        Self::Or(inner) => out.extend(inner),
        other => out.push(other),
      }
    }
    match out.len() {
      0 => Self::Or(out),
      1 => out.pop().unwrap_or(Self::Or(Vec::new())),
      _ => Self::Or(out),
    }
  }

  /// Requires `right` to start exactly `distance` positions after `left` ends.
  pub fn followed_by(self, right: Self, distance: u16) -> Self {
    Self::Phrase {
      left: Box::new(self),
      right: Box::new(right),
      distance,
    }
  }

  /// Whether the query needs a stored `tsvector` recheck (phrases, prefix, or weight filters).
  pub fn needs_recheck(&self) -> bool {
    match self {
      Self::Lexeme(_) => false,
      Self::Prefix(_) | Self::Weighted { .. } | Self::Phrase { .. } => true,
      Self::And(inner) | Self::Or(inner) => inner.iter().any(Self::needs_recheck),
      Self::Not(inner) => inner.needs_recheck(),
    }
  }

  /// Collects every distinct exact lexeme leaf in query order.
  pub fn lexeme_li(&self) -> Vec<&str> {
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    self.collect_lexeme(&mut seen, &mut out);
    out
  }

  fn collect_lexeme<'a>(&'a self, seen: &mut HashSet<&'a str>, out: &mut Vec<&'a str>) {
    match self {
      Self::Lexeme(text) => {
        if seen.insert(text) {
          out.push(text);
        }
      }
      Self::Prefix(_) => {}
      Self::Weighted { query, .. } | Self::Not(query) => query.collect_lexeme(seen, out),
      Self::And(inner) | Self::Or(inner) => {
        for item in inner {
          item.collect_lexeme(seen, out);
        }
      }
      Self::Phrase { left, right, .. } => {
        left.collect_lexeme(seen, out);
        right.collect_lexeme(seen, out);
      }
    }
  }

  /// Evaluates the query against a stored vector.
  pub fn matches(&self, vector: &TsVector) -> bool {
    self.matches_with_mask(vector, WEIGHT_MASK_ALL)
  }

  fn matches_with_mask(&self, vector: &TsVector, mask: u8) -> bool {
    if mask == 0 {
      return false;
    }
    match self {
      Self::Lexeme(text) => vector
        .find(text)
        .is_some_and(|lexeme| lexeme.weight_mask() & mask != 0),
      Self::Prefix(pref) => vector
        .prefix_slice(pref)
        .iter()
        .any(|lexeme| lexeme.weight_mask() & mask != 0),
      Self::Weighted { query, weight_mask } => query.matches_with_mask(vector, mask & *weight_mask),
      Self::And(inner) => {
        !inner.is_empty()
          && inner
            .iter()
            .all(|item| item.matches_with_mask(vector, mask))
      }
      Self::Or(inner) => inner
        .iter()
        .any(|item| item.matches_with_mask(vector, mask)),
      Self::Not(inner) => !inner.matches_with_mask(vector, mask),
      Self::Phrase { .. } => !self.span_li_with_mask(vector, mask).is_empty(),
    }
  }

  /// Position spans matched by this operand, supporting `Or` morphological alternatives and weights.
  fn span_li_with_mask(&self, vector: &TsVector, mask: u8) -> Vec<(u16, u16)> {
    if mask == 0 {
      return Vec::new();
    }
    match self {
      Self::Lexeme(text) => vector
        .find(text)
        .map_or_else(Vec::new, |lexeme| matching_pos_spans(lexeme, mask)),
      Self::Prefix(pref) => vector
        .prefix_slice(pref)
        .iter()
        .flat_map(|lexeme| matching_pos_spans(lexeme, mask))
        .collect(),
      Self::Weighted { query, weight_mask } => query.span_li_with_mask(vector, mask & *weight_mask),
      Self::Or(item_li) => {
        let mut out = Vec::new();
        for item in item_li {
          out.extend(item.span_li_with_mask(vector, mask));
        }
        out
      }
      Self::Phrase {
        left,
        right,
        distance,
      } => {
        let left_li = left.span_li_with_mask(vector, mask);
        let right_li = right.span_li_with_mask(vector, mask);
        let mut out = Vec::new();
        for (left_start, left_end) in left_li {
          let want = left_end.saturating_add(*distance);
          for (right_start, right_end) in &right_li {
            if *right_start == want {
              out.push((left_start, *right_end));
            }
          }
        }
        out
      }
      Self::And(item_li) => {
        let Some((first, rest)) = item_li.split_first() else {
          return Vec::new();
        };
        let mut out = first.span_li_with_mask(vector, mask);
        for item in rest {
          let other = item.span_li_with_mask(vector, mask);
          out.retain(|span| other.contains(span));
          if out.is_empty() {
            break;
          }
        }
        out
      }
      Self::Not(inner) => {
        let excluded = inner.span_li_with_mask(vector, mask);
        let mut all: Vec<u16> = vector
          .lexeme_li
          .iter()
          .flat_map(|lexeme| lexeme.position_li.iter().copied())
          .collect();
        all.sort_unstable();
        all.dedup();
        all
          .into_iter()
          .map(|p| (p, p))
          .filter(|span| !excluded.contains(span))
          .collect()
      }
    }
  }

  /// Parses PostgreSQL `tsquery` text with `TsConfig::Simple` (no stem expansion on parse).
  pub fn parse(input: &str) -> Result<Self, TsError> {
    to_tsquery(input, TsConfig::Simple)
  }
}

impl fmt::Display for TsQuery {
  fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Lexeme(text) => write_quoted(out, text),
      Self::Prefix(text) => {
        write_quoted(out, text)?;
        out.write_str(":*")
      }
      Self::Weighted { query, weight_mask } => {
        let needs_prefix_star = matches!(query.as_ref(), Self::Prefix(_));
        if matches!(
          query.as_ref(),
          Self::And(_) | Self::Or(_) | Self::Phrase { .. } | Self::Not(_)
        ) {
          write!(out, "({query})")?;
        } else {
          fmt::Display::fmt(query, out)?;
        }
        if !needs_prefix_star {
          out.write_str(":")?;
        }
        write_weight_mask(out, *weight_mask)
      }
      Self::And(item_li) => write_joined(out, item_li, " & "),
      Self::Or(item_li) => write_joined(out, item_li, " | "),
      Self::Not(inner) => {
        out.write_str("!")?;
        match inner.as_ref() {
          Self::And(_) | Self::Or(_) | Self::Phrase { .. } => write!(out, "({inner})"),
          _ => fmt::Display::fmt(inner, out),
        }
      }
      Self::Phrase {
        left,
        right,
        distance,
      } => {
        if matches!(left.as_ref(), Self::And(_) | Self::Or(_)) {
          write!(out, "({left})")?;
        } else {
          fmt::Display::fmt(left, out)?;
        }
        if *distance == 1 {
          out.write_str(" <-> ")?;
        } else {
          write!(out, " <{distance}> ")?;
        }
        if matches!(
          right.as_ref(),
          Self::And(_) | Self::Or(_) | Self::Phrase { .. }
        ) {
          write!(out, "({right})")
        } else {
          fmt::Display::fmt(right, out)
        }
      }
    }
  }
}

fn matching_pos_spans(lexeme: &TsLexeme, mask: u8) -> Vec<(u16, u16)> {
  lexeme
    .position_li
    .iter()
    .enumerate()
    .filter(|(idx, _)| weight_bit(lexeme.pos_weight(*idx)) & mask != 0)
    .map(|(_, pos)| (*pos, *pos))
    .collect()
}

fn write_weight_mask(out: &mut fmt::Formatter<'_>, mask: u8) -> fmt::Result {
  for (bit, ch) in [(0b1000, 'A'), (0b0100, 'B'), (0b0010, 'C'), (0b0001, 'D')] {
    if mask & bit != 0 {
      write!(out, "{ch}")?;
    }
  }
  Ok(())
}

fn write_quoted(out: &mut fmt::Formatter<'_>, text: &str) -> fmt::Result {
  out.write_str("'")?;
  for ch in text.chars() {
    if matches!(ch, '\'' | '\\') {
      out.write_str("\\")?;
    }
    write!(out, "{ch}")?;
  }
  out.write_str("'")
}

fn write_joined(out: &mut fmt::Formatter<'_>, item_li: &[TsQuery], sep: &str) -> fmt::Result {
  for (idx, item) in item_li.iter().enumerate() {
    if idx != 0 {
      out.write_str(sep)?;
    }
    let wrap = matches!(item, TsQuery::Or(_)) && sep == " & ";
    if wrap {
      write!(out, "({item})")?;
    } else {
      fmt::Display::fmt(item, out)?;
    }
  }
  Ok(())
}

impl BitAnd for TsQuery {
  type Output = Self;

  fn bitand(self, rhs: Self) -> Self::Output {
    Self::and_li(vec![self, rhs])
  }
}

impl BitOr for TsQuery {
  type Output = Self;

  fn bitor(self, rhs: Self) -> Self::Output {
    Self::or_li(vec![self, rhs])
  }
}

impl Not for TsQuery {
  type Output = Self;

  fn not(self) -> Self::Output {
    match self {
      Self::Not(inner) => *inner,
      other => Self::Not(Box::new(other)),
    }
  }
}

/// Tokenizes `text` under `cfg` into a multilingual [`TsVector`].
pub fn to_tsvector(text: &str, cfg: TsConfig) -> TsVector {
  TsVector::from_text(text, cfg)
}

/// Parses a boolean/phrase `tsquery` string under `cfg`, expanding non-prefix terms cleanly.
pub fn to_tsquery(input: &str, cfg: TsConfig) -> Result<TsQuery, TsError> {
  let lang = cfg.resolve_lang(input);
  let mut parser = QueryParser {
    input,
    byte_li: input.as_bytes(),
    index: 0,
    cfg,
    lex_cfg: LexConfig {
      lang,
      max_form: DEFAULT_MAX_FORM,
      mode: Mode::NormAndStem,
    },
    scratch: Scratch::new(),
  };
  let query = parser
    .parse_or()?
    .unwrap_or_else(|| TsQuery::And(Vec::new()));
  parser.skip_space();
  if parser.index != parser.byte_li.len() {
    return Err(TsError::Syntax("trailing tsquery input"));
  }
  Ok(query)
}

/// Converts plain unformatted search text into an `AND` query across segmented tokens.
pub fn plainto_tsquery(text: &str, cfg: TsConfig) -> TsQuery {
  let lang = cfg.resolve_lang(text);
  let lex_cfg = LexConfig {
    lang,
    max_form: DEFAULT_MAX_FORM,
    mode: Mode::NormAndStem,
  };
  let mut scratch = Scratch::new();
  let mut surface = String::new();
  let mut part_li = Vec::new();
  let mut parent_end = 0_usize;

  for tok in MCUT.cut(text, CutMode::Precise) {
    if tok.kind == TokenKind::Punct {
      continue;
    }
    if tok.start < parent_end {
      continue;
    }
    parent_end = tok.end;
    normalize_surface_into(tok.text, &mut scratch, &mut surface);
    if is_cfg_stopword(cfg, lang, &surface) {
      continue;
    }
    if let Some(node) = expand_query_term(tok.text, cfg, lex_cfg, false, &mut scratch) {
      part_li.push(node);
    }
  }
  TsQuery::and_li(part_li)
}

/// Converts plain text into a `<->` / `<N>` phrase query preserving stop-word gaps.
pub fn phraseto_tsquery(text: &str, cfg: TsConfig) -> TsQuery {
  let lang = cfg.resolve_lang(text);
  let lex_cfg = LexConfig {
    lang,
    max_form: DEFAULT_MAX_FORM,
    mode: Mode::NormAndStem,
  };
  let mut scratch = Scratch::new();
  let mut surface = String::new();
  let mut chain: Option<(TsQuery, u16)> = None;
  let mut parent_end = 0_usize;
  let mut gap = 1_u16;

  for tok in MCUT.cut(text, CutMode::Precise) {
    if tok.kind == TokenKind::Punct {
      continue;
    }
    if tok.start < parent_end {
      continue;
    }
    parent_end = tok.end;
    normalize_surface_into(tok.text, &mut scratch, &mut surface);
    if is_cfg_stopword(cfg, lang, &surface) {
      if chain.is_some() {
        gap = gap.saturating_add(1);
      }
      continue;
    }
    let Some(term) = expand_query_term(tok.text, cfg, lex_cfg, false, &mut scratch) else {
      continue;
    };
    chain = match chain {
      None => Some((term, 1)),
      Some((prev, _)) => Some((prev.followed_by(term, gap), 1)),
    };
    gap = 1;
  }
  chain.map_or_else(|| TsQuery::And(Vec::new()), |(q, _)| q)
}

/// Parses Google-style websearch query syntax (`"quoted phrases"`, `OR`, `-negation`).
pub fn websearch_to_tsquery(text: &str, cfg: TsConfig) -> TsQuery {
  let mut or_branch_li = Vec::new();
  let mut and_item_li = Vec::new();
  let raw = text.as_bytes();
  let mut idx = 0_usize;

  while idx < raw.len() {
    while idx < raw.len() && raw[idx].is_ascii_whitespace() {
      idx += 1;
    }
    if idx >= raw.len() {
      break;
    }
    let negated = if raw[idx] == b'-' {
      idx += 1;
      true
    } else {
      false
    };
    if idx >= raw.len() {
      break;
    }
    if raw[idx] == b'"' {
      idx += 1;
      let start = idx;
      while idx < raw.len() && raw[idx] != b'"' {
        idx += 1;
      }
      let inner = &text[start..idx];
      if idx < raw.len() && raw[idx] == b'"' {
        idx += 1;
      }
      let phrase = phraseto_tsquery(inner, cfg);
      let is_empty = matches!(&phrase, TsQuery::And(li) if li.is_empty());
      if !is_empty {
        and_item_li.push(if negated { !phrase } else { phrase });
      }
      continue;
    }
    let start = idx;
    while idx < raw.len() && !raw[idx].is_ascii_whitespace() {
      idx += 1;
    }
    let word = &text[start..idx];
    if !negated && word == "OR" {
      if !and_item_li.is_empty() {
        or_branch_li.push(TsQuery::and_li(take(&mut and_item_li)));
      }
      continue;
    }
    // Feed multi-script chunks (e.g. CJK run in websearch query) through mcut cleanly.
    let sub = plainto_tsquery(word, cfg);
    let is_empty = matches!(&sub, TsQuery::And(li) if li.is_empty());
    if !is_empty {
      let node = if negated { !sub } else { sub };
      and_item_li.push(node);
    } else if negated {
      let mut norm = String::new();
      let mut scratch = Scratch::new();
      normalize_surface_into(word, &mut scratch, &mut norm);
      if !norm.is_empty() {
        and_item_li.push(!TsQuery::Lexeme(norm.into_boxed_str()));
      }
    }
  }
  if !and_item_li.is_empty() {
    or_branch_li.push(TsQuery::and_li(and_item_li));
  }
  TsQuery::or_li(or_branch_li)
}

fn expand_query_term(
  term: &str,
  cfg: TsConfig,
  lex_cfg: LexConfig,
  prefix_only: bool,
  scratch: &mut Scratch,
) -> Option<TsQuery> {
  if prefix_only {
    if cfg == TsConfig::Simple {
      let norm = normalize_lexeme(term);
      return (!norm.is_empty()).then_some(TsQuery::Prefix(norm));
    }
    let mut form_li = Vec::new();
    expand_each(
      term,
      LexConfig {
        mode: Mode::Norm,
        ..lex_cfg
      },
      scratch,
      |f| {
        if !f.is_empty() {
          form_li.push(TsQuery::Prefix(f.into()));
        }
      },
    );
    return (!form_li.is_empty()).then(|| TsQuery::or_li(form_li));
  }
  if cfg == TsConfig::Simple {
    let norm = normalize_lexeme(term);
    return (!norm.is_empty()).then_some(TsQuery::Lexeme(norm));
  }
  let mut surface = String::new();
  normalize_surface_into(term, scratch, &mut surface);
  if surface.is_empty() || is_cfg_stopword(cfg, lex_cfg.lang, &surface) {
    return None;
  }
  let mut alt_li = Vec::new();
  expand_each(
    term,
    LexConfig {
      mode: Mode::NormAndStem,
      ..lex_cfg
    },
    scratch,
    |form| {
      alt_li.push(TsQuery::Lexeme(form.into()));
    },
  );
  (!alt_li.is_empty()).then(|| TsQuery::or_li(alt_li))
}

struct QueryParser<'a> {
  input: &'a str,
  byte_li: &'a [u8],
  index: usize,
  cfg: TsConfig,
  lex_cfg: LexConfig,
  scratch: Scratch,
}

impl QueryParser<'_> {
  fn skip_space(&mut self) {
    while self
      .byte_li
      .get(self.index)
      .is_some_and(u8::is_ascii_whitespace)
    {
      self.index += 1;
    }
  }

  fn parse_or(&mut self) -> Result<Option<TsQuery>, TsError> {
    let mut item_li = Vec::new();
    if let Some(first) = self.parse_and()? {
      item_li.push(first);
    }
    loop {
      self.skip_space();
      if self.byte_li.get(self.index) != Some(&b'|') {
        break;
      }
      self.index += 1;
      if let Some(next) = self.parse_and()? {
        item_li.push(next);
      }
    }
    Ok((!item_li.is_empty()).then(|| TsQuery::or_li(item_li)))
  }

  fn parse_and(&mut self) -> Result<Option<TsQuery>, TsError> {
    let mut item_li = Vec::new();
    if let Some(first) = self.parse_phrase()? {
      item_li.push(first);
    }
    loop {
      self.skip_space();
      match self.byte_li.get(self.index) {
        Some(b'&') => self.index += 1,
        Some(b')') | None | Some(b'|') => break,
        Some(_) if self.starts_primary() => {}
        Some(_) => break,
      }
      if let Some(next) = self.parse_phrase()? {
        item_li.push(next);
      }
    }
    Ok((!item_li.is_empty()).then(|| TsQuery::and_li(item_li)))
  }

  fn starts_primary(&self) -> bool {
    matches!(self.byte_li.get(self.index), Some(b'(' | b'!' | b'\''))
      || self
        .byte_li
        .get(self.index)
        .is_some_and(|byte| is_bare_query_byte(*byte))
  }

  fn parse_phrase(&mut self) -> Result<Option<TsQuery>, TsError> {
    let mut left = self.parse_unary()?;
    loop {
      self.skip_space();
      let Some(distance) = self.parse_phrase_op()? else {
        break;
      };
      let right = self.parse_unary()?;
      left = match (left, right) {
        (Some(l), Some(r)) => Some(l.followed_by(r, distance)),
        (Some(l), None) => Some(l),
        (None, Some(r)) => Some(r),
        (None, None) => None,
      };
    }
    Ok(left)
  }

  fn parse_phrase_op(&mut self) -> Result<Option<u16>, TsError> {
    if self.byte_li.get(self.index) != Some(&b'<') {
      return Ok(None);
    }
    let mut cursor = self.index + 1;
    if self.byte_li.get(cursor) == Some(&b'-') {
      cursor += 1;
      if self.byte_li.get(cursor) != Some(&b'>') {
        return Err(TsError::Syntax("malformed <-> operator"));
      }
      self.index = cursor + 1;
      return Ok(Some(1));
    }
    let start = cursor;
    while self.byte_li.get(cursor).is_some_and(u8::is_ascii_digit) {
      cursor += 1;
    }
    if start == cursor || self.byte_li.get(cursor) != Some(&b'>') {
      return Err(TsError::Syntax("malformed phrase distance"));
    }
    let distance: u16 = self.input[start..cursor]
      .parse()
      .map_err(|_| TsError::Syntax("phrase distance out of range"))?;
    if distance == 0 {
      return Err(TsError::Syntax("phrase distance must be positive"));
    }
    self.index = cursor + 1;
    Ok(Some(distance))
  }

  fn parse_unary(&mut self) -> Result<Option<TsQuery>, TsError> {
    self.skip_space();
    if self.byte_li.get(self.index) == Some(&b'!') {
      self.index += 1;
      return Ok(
        self
          .parse_unary()?
          .map(|inner| TsQuery::Not(Box::new(inner))),
      );
    }
    self.parse_primary()
  }

  fn parse_primary(&mut self) -> Result<Option<TsQuery>, TsError> {
    self.skip_space();
    match self.byte_li.get(self.index) {
      Some(b'(') => {
        self.index += 1;
        let query = self.parse_or()?;
        self.skip_space();
        if self.byte_li.get(self.index) != Some(&b')') {
          return Err(TsError::Syntax("missing closing parenthesis"));
        }
        self.index += 1;
        Ok(query)
      }
      Some(b'\'') => {
        let text = self.parse_quoted()?;
        let (is_prefix, weight_mask) = self.parse_term_modifier();
        Ok(wrap_weight_mask(
          expand_query_term(&text, self.cfg, self.lex_cfg, is_prefix, &mut self.scratch),
          weight_mask,
        ))
      }
      Some(byte) if is_bare_query_byte(*byte) => {
        let start = self.index;
        while self
          .byte_li
          .get(self.index)
          .is_some_and(|b| is_bare_query_byte(*b))
        {
          self.index += 1;
        }
        let text = &self.input[start..self.index];
        let (is_prefix, weight_mask) = self.parse_term_modifier();
        Ok(wrap_weight_mask(
          expand_query_term(text, self.cfg, self.lex_cfg, is_prefix, &mut self.scratch),
          weight_mask,
        ))
      }
      _ => Err(TsError::Syntax("expected a tsquery operand")),
    }
  }

  fn parse_term_modifier(&mut self) -> (bool, u8) {
    if self.byte_li.get(self.index) != Some(&b':') {
      return (false, 0);
    }
    self.index += 1;
    let mut prefix = false;
    let mut weight_mask = 0_u8;
    while let Some(&b) = self.byte_li.get(self.index) {
      if b == b'*' {
        prefix = true;
        self.index += 1;
      } else if matches!(b.to_ascii_uppercase(), b'A'..=b'D') {
        weight_mask |= weight_bit(b);
        self.index += 1;
      } else {
        break;
      }
    }
    (prefix, weight_mask)
  }

  fn parse_quoted(&mut self) -> Result<String, TsError> {
    self.index += 1;
    let mut out = String::new();
    while let Some(&byte) = self.byte_li.get(self.index) {
      if byte == b'\\' {
        self.index += 1;
        let escaped = self.input[self.index..]
          .chars()
          .next()
          .ok_or(TsError::Syntax("unterminated quoted lexeme escape"))?;
        out.push(escaped);
        self.index += escaped.len_utf8();
        continue;
      }
      if byte == b'\'' {
        if self.byte_li.get(self.index + 1) == Some(&b'\'') {
          out.push('\'');
          self.index += 2;
          continue;
        }
        self.index += 1;
        return Ok(out);
      }
      let ch = self.input[self.index..]
        .chars()
        .next()
        .ok_or(TsError::Syntax("utf-8"))?;
      out.push(ch);
      self.index += ch.len_utf8();
    }
    Err(TsError::Syntax("unterminated quoted lexeme"))
  }
}

#[inline]
const fn is_bare_query_byte(byte: u8) -> bool {
  byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.' | b',' | b'\'' | 0x80..=0xFF)
}

#[inline]
const fn weight_factor(weight: u8) -> f32 {
  match weight {
    WEIGHT_A => 1.0,
    WEIGHT_B => 0.4,
    WEIGHT_C => 0.2,
    _ => 0.1,
  }
}

/// PostgreSQL-style `ts_rank`: term frequency weighted by lexeme weight,
/// rewarding exact-surface hits over stem-only hits and exact phrases.
pub fn ts_rank(query: &TsQuery, vector: &TsVector) -> f32 {
  let mut score = rank_node(query, vector, 1.0);
  if score > 0.0 && query.needs_recheck() && query.matches(vector) {
    score = score.mul_add(1.5, 0.5);
  }
  score
}

/// PostgreSQL-style cover-density `ts_rank_cd`.
pub fn ts_rank_cd(query: &TsQuery, vector: &TsVector) -> f32 {
  let base = ts_rank(query, vector);
  let mut pos_li: Vec<u16> = query
    .lexeme_li()
    .into_iter()
    .flat_map(|lex| vector.position_li(lex).iter().copied())
    .collect();
  if pos_li.len() < 2 {
    return base;
  }
  pos_li.sort_unstable();
  pos_li.dedup();
  let cover = pos_li
    .last()
    .and_then(|end| {
      pos_li
        .first()
        .map(|start| end.saturating_sub(*start).max(1))
    })
    .unwrap_or(1) as f32;
  base + (pos_li.len() as f32) / cover
}

fn wrap_weight_mask(query: Option<TsQuery>, weight_mask: u8) -> Option<TsQuery> {
  query.map(|q| {
    if weight_mask != 0 {
      TsQuery::Weighted {
        query: Box::new(q),
        weight_mask,
      }
    } else {
      q
    }
  })
}

fn rank_node(query: &TsQuery, vector: &TsVector, surface_boost: f32) -> f32 {
  match query {
    TsQuery::Lexeme(text) => vector.find(text).map_or(0.0, |lex| {
      let tf = (lex.occurrence_cnt().max(1)) as f32;
      surface_boost * weight_factor(lex.weight) * (1.0 + (1.0 + tf).ln())
    }),
    TsQuery::Prefix(pref) => vector
      .prefix_slice(pref)
      .iter()
      .map(|lex| {
        let tf = (lex.occurrence_cnt().max(1)) as f32;
        weight_factor(lex.weight) * (1.0 + (1.0 + tf).ln())
      })
      .fold(0.0_f32, f32::max),
    TsQuery::Weighted { query, weight_mask } => {
      if query.matches_with_mask(vector, *weight_mask) {
        rank_node(query, vector, surface_boost)
      } else {
        0.0
      }
    }
    TsQuery::And(item_li) => item_li
      .iter()
      .map(|item| rank_node(item, vector, surface_boost))
      .sum(),
    TsQuery::Or(item_li) => {
      // `Or([surface, stem1, ...])` from query normalization places exact surface first.
      let mut total = 0.0_f32;
      for (idx, item) in item_li.iter().enumerate() {
        let mult = if idx == 0 { 1.5 } else { 0.85 };
        total += rank_node(item, vector, surface_boost * mult);
      }
      total
    }
    TsQuery::Not(_) => 0.0,
    TsQuery::Phrase { left, right, .. } => {
      rank_node(left, vector, surface_boost) + rank_node(right, vector, surface_boost)
    }
  }
}

/// Evaluates `vector @@ query` from raw SQL text values (parsing serialized `tsvector`
/// when formatted with `'lex':pos`, otherwise normalizing raw text under `TsConfig::Auto`).
pub fn eval_tsvector_match(left: &str, right: &str) -> Result<bool, TsError> {
  if right.trim().is_empty() {
    return Ok(false);
  }
  let vector = parse_or_tokenize_vector(left, TsConfig::Auto);
  let query = parse_or_build_query(right, TsConfig::Auto)?;
  Ok(query.matches(&vector))
}

/// Parses a serialized `tsvector` string if valid and positioned, or tokenizes plain text.
pub fn parse_or_tokenize_vector(raw: &str, cfg: TsConfig) -> TsVector {
  let trimmed = raw.trim();
  if trimmed.starts_with('\'')
    && let Ok(parsed) = TsVector::parse(trimmed)
    && parsed
      .lexeme_li
      .iter()
      .any(|lexeme| !lexeme.position_li.is_empty())
  {
    return parsed;
  }
  TsVector::from_text(raw, cfg)
}

/// Returns whether the first query operand begins with a quoted lexeme literal.
fn first_operand_is_quoted(raw: &str) -> bool {
  let mut rest = raw.trim_start();
  loop {
    rest = rest.trim_start();
    if let Some(next) = rest.strip_prefix('(').or_else(|| rest.strip_prefix('!')) {
      rest = next;
    } else {
      break;
    }
  }
  rest.starts_with('\'')
}

/// Parses a `tsquery` string cleanly using `cfg` (preserving already-quoted serialized queries).
pub fn parse_or_build_query(raw: &str, cfg: TsConfig) -> Result<TsQuery, TsError> {
  let trimmed = raw.trim();
  if first_operand_is_quoted(trimmed) {
    return TsQuery::parse(trimmed);
  }
  to_tsquery(trimmed, cfg)
}
