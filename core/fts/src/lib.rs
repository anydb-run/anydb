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
use itoa::Buffer as ItoaBuffer;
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
const WEIGHT_MASK_ALL: u8 = 0b1111;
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

/// Maximum operator nesting accepted from untrusted `tsquery` text.
const MAX_QUERY_DEPTH: usize = 256;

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
    // Strip the schema qualifier once for every configuration name.
    let bare = if name
      .as_bytes()
      .get(..11)
      .is_some_and(|prefix| prefix.eq_ignore_ascii_case(b"pg_catalog."))
    {
      &name[11..]
    } else {
      name
    };
    if bare.eq_ignore_ascii_case("auto") || bare.eq_ignore_ascii_case("multilingual") {
      return Some(Self::Auto);
    }
    if bare.eq_ignore_ascii_case("simple") {
      return Some(Self::Simple);
    }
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
  normalize_lexeme_with(raw, &mut Scratch::new())
}

/// Normalizes a lexeme while reusing the caller's scratch buffers.
fn normalize_lexeme_with(raw: &str, scratch: &mut Scratch) -> Box<str> {
  let mut buf = String::new();
  normalize_surface_into(raw.trim(), scratch, &mut buf);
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
    position_li.retain(|position| *position != 0);
    for position in &mut position_li {
      *position = (*position).min(POSITION_MAX);
    }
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
    pair_li: Vec<(u16, u8)>,
  ) -> Self {
    let mut lexeme = Self {
      text: text.into(),
      position_li: SmallVec::new(),
      pos_weight_li: SmallVec::new(),
      weight: WEIGHT_DEFAULT,
    };
    fill_pos_pair(&mut lexeme, pair_li);
    lexeme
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

/// Replaces a lexeme's positions and weights from `(position, weight)` pairs.
///
/// The highest-priority weight of a position wins, matching PostgreSQL
/// `setweight` merging.
fn fill_pos_pair(lexeme: &mut TsLexeme, mut pair_li: Vec<(u16, u8)>) {
  pair_li.retain(|(position, _)| *position != 0);
  for (position, weight) in &mut pair_li {
    *position = (*position).min(POSITION_MAX);
    *weight = normalize_weight(*weight);
  }
  pair_li.sort_unstable_by(|left, right| left.0.cmp(&right.0).then(left.1.cmp(&right.1)));
  pair_li.dedup_by_key(|pair| pair.0);
  lexeme.position_li.clear();
  lexeme.pos_weight_li.clear();
  let mut best_weight = WEIGHT_DEFAULT;
  for (position, weight) in pair_li {
    lexeme.position_li.push(position);
    lexeme.pos_weight_li.push(weight);
    best_weight = best_weight.min(weight);
  }
  lexeme.weight = best_weight;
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
    let mut parent_skipped = false;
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
        // Long documents saturate at PostgreSQL `MAXENTRYPOS` instead of
        // dropping every later lexeme.
        position = position.saturating_add(1).min(POSITION_MAX);
        parent_end = tok.end;
        parent_skipped = false;
      }

      if cfg == TsConfig::Simple {
        normalize_surface_into(tok.text, &mut scratch, &mut surface);
        insert_pos(&mut map, &surface, position);
        continue;
      }

      normalize_surface_into(tok.text, &mut scratch, &mut surface);
      let stopword = is_cfg_stopword(cfg, lang, &surface);
      if is_primary && stopword {
        parent_skipped = true;
      }
      // Subwords of a contraction stopword such as `don't` must not leak.
      if stopword || parent_skipped {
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
      if pair_li.is_empty() {
        // Both operands were stripped: keep the highest-priority normalized
        // weight.
        kept.weight = normalize_weight(kept.weight).min(normalize_weight(later.weight));
      } else {
        fill_pos_pair(kept, pair_li);
      }
      true
    });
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
            None => break,
            Some(byte) if byte.is_ascii_whitespace() => break,
            Some(_) => {
              return Err(TsError::Syntax("unexpected byte after tsvector position"));
            }
          }
        }
      }
      let norm = normalize_lexeme_with(&text, &mut scratch);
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
      let mut pair_li = Vec::with_capacity(lexeme.position_li.len());
      for (idx, &position) in lexeme.position_li.iter().enumerate() {
        pair_li.push((
          position.saturating_add(shift).min(POSITION_MAX),
          lexeme.pos_weight(idx),
        ));
      }
      if !pair_li.is_empty() {
        // Clamping can collapse several positions onto `POSITION_MAX`.
        fill_pos_pair(lexeme, pair_li);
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
        let clamped = (*position).clamp(1, POSITION_MAX);
        let packed = clamped | (w_tag << PACK_WEIGHT_SHIFT);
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
        let mut position_li: SmallVec<[u16; 4]> = SmallVec::with_capacity(position_cnt);
        for chunk in position_raw.as_chunks::<2>().0 {
          let position = u16::from_be_bytes(*chunk);
          if position == 0 || position > POSITION_MAX {
            return Err(TsError::Corrupt("tsvector position out of range"));
          }
          position_li.push(position);
        }
        TsLexeme::new(LocalHipStr::from(text), position_li, weight)
      } else {
        let mut pair_li: Vec<(u16, u8)> = Vec::with_capacity(position_cnt);
        for chunk in position_raw.as_chunks::<2>().0 {
          let packed = u16::from_be_bytes(*chunk);
          let position = packed & PACK_POS_MASK;
          if position == 0 || position > POSITION_MAX {
            return Err(TsError::Corrupt("tsvector position out of range"));
          }
          let tag = ((packed >> PACK_WEIGHT_SHIFT) & 0b11) as u8;
          pair_li.push((position, WEIGHT_D.saturating_sub(tag)));
        }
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
    Some(pos_li) => {
      if pos_li.last() != Some(&position) {
        pos_li.push(position);
      }
    }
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
      write_quoted(out, lexeme.text.as_str())?;
      if !lexeme.position_li.is_empty() {
        out.write_str(":")?;
        for (offset, position) in lexeme.position_li.iter().enumerate() {
          if offset != 0 {
            out.write_str(",")?;
          }
          out.write_str(ItoaBuffer::new().format(*position))?;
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
      Self::Phrase { .. } => !self.span_set_with_mask(vector, mask).pos_li.is_empty(),
    }
  }

  /// Position set matched by this operand with its phrase width.
  ///
  /// Every combination sorts and deduplicates, so the cardinality stays bounded
  /// by the number of document positions instead of growing geometrically
  /// across a long phrase.
  fn span_set_with_mask(&self, vector: &TsVector, mask: u8) -> SpanSet {
    if mask == 0 {
      return SpanSet::default();
    }
    match self {
      Self::Lexeme(text) => vector.find(text).map_or_else(SpanSet::default, |lexeme| {
        matching_pos_span_li(lexeme, mask)
      }),
      Self::Prefix(pref) => {
        let mut out = SpanSet::default();
        for lexeme in vector.prefix_slice(pref) {
          out.merge(&matching_pos_span_li(lexeme, mask));
        }
        out
      }
      Self::Weighted { query, weight_mask } => {
        query.span_set_with_mask(vector, mask & *weight_mask)
      }
      Self::Or(item_li) => {
        let mut out = SpanSet::default();
        for item in item_li {
          let set = item.span_set_with_mask(vector, mask);
          if set.negate {
            // A negated alternative matches every position its inner operand
            // does not start at.
            let mut complement = vector_position_li(vector);
            complement.retain(|position| set.pos_li.binary_search(position).is_err());
            out.merge(&SpanSet::new(complement, set.width, false));
          } else {
            out.merge(&set);
          }
        }
        out
      }
      Self::Phrase {
        left,
        right,
        distance,
      } => {
        let left_set = left.span_set_with_mask(vector, mask);
        let right_set = right.span_set_with_mask(vector, mask);
        let width = left_set
          .width
          .saturating_add(*distance)
          .saturating_add(right_set.width);
        let mut pos_li = Vec::new();
        for &start in &left_set.pos_li {
          let want = start
            .saturating_add(left_set.width)
            .saturating_add(*distance);
          let found = right_set.pos_li.binary_search(&want).is_ok();
          if found != right_set.negate {
            pos_li.push(start);
          }
        }
        SpanSet::new(pos_li, width, left_set.negate)
      }
      Self::And(item_li) => {
        let Some((first, rest)) = item_li.split_first() else {
          return SpanSet::default();
        };
        let mut acc = first.span_set_with_mask(vector, mask);
        for item in rest {
          acc = and_span(acc, item.span_set_with_mask(vector, mask));
          if acc.pos_li.is_empty() {
            break;
          }
        }
        acc
      }
      Self::Not(inner) => {
        let mut set = inner.span_set_with_mask(vector, mask);
        set.negate = !set.negate;
        set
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
        if *weight_mask == 0 {
          return fmt::Display::fmt(query, out);
        }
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

/// Sorted positions covered by one phrase operand plus its width.
///
/// `width` counts the positions the operand spans after its start, so a
/// single lexeme has width `0` and a two-word phrase has width `1`. `negate`
/// flips the meaning for `Not` without enumerating every document position.
#[derive(Debug, Clone, Default)]
struct SpanSet {
  pos_li: Vec<u16>,
  width: u16,
  negate: bool,
}

impl SpanSet {
  fn new(mut pos_li: Vec<u16>, width: u16, negate: bool) -> Self {
    sort_dedup(&mut pos_li);
    Self {
      pos_li,
      width,
      negate,
    }
  }

  fn merge(&mut self, other: &Self) {
    self.pos_li.extend_from_slice(&other.pos_li);
    sort_dedup(&mut self.pos_li);
    self.width = self.width.max(other.width);
    self.negate = false;
  }

  /// Whether this interval covers `position`.
  #[inline]
  fn covers(&self, position: u16) -> bool {
    self.pos_li.iter().any(|&start| {
      let end = start.saturating_add(self.width);
      start <= position && position <= end
    })
  }
}

#[inline]
fn sort_dedup(position_li: &mut Vec<u16>) {
  position_li.sort_unstable();
  position_li.dedup();
}

/// Intersects two phrase operands, honouring negation and different widths.
fn and_span(left: SpanSet, right: SpanSet) -> SpanSet {
  match (left.negate, right.negate) {
    (false, false) => {
      let mut pos_li = Vec::new();
      for &left_start in &left.pos_li {
        for &right_start in &right.pos_li {
          let left_end = left_start.saturating_add(left.width);
          let right_end = right_start.saturating_add(right.width);
          if left_start <= right_end && right_start <= left_end {
            pos_li.push(left_start.min(right_start));
          }
        }
      }
      SpanSet::new(pos_li, left.width.max(right.width), false)
    }
    (true, false) => {
      let pos_li = right
        .pos_li
        .iter()
        .copied()
        .filter(|&start| !left.covers(start))
        .collect();
      SpanSet::new(pos_li, right.width, false)
    }
    (false, true) => {
      let pos_li = left
        .pos_li
        .iter()
        .copied()
        .filter(|&start| !right.covers(start))
        .collect();
      SpanSet::new(pos_li, left.width, false)
    }
    (true, true) => {
      let mut pos_li = left.pos_li;
      pos_li.extend_from_slice(&right.pos_li);
      SpanSet::new(pos_li, left.width.max(right.width), true)
    }
  }
}

/// Every position present in the document.
fn vector_position_li(vector: &TsVector) -> Vec<u16> {
  let mut pos_li: Vec<u16> = vector
    .lexeme_li
    .iter()
    .flat_map(|lexeme| lexeme.position_li.iter().copied())
    .collect();
  sort_dedup(&mut pos_li);
  pos_li
}

/// Positions of `lexeme` whose weight matches `mask`.
fn matching_pos_span_li(lexeme: &TsLexeme, mask: u8) -> SpanSet {
  let pos_li = lexeme
    .position_li
    .iter()
    .enumerate()
    .filter(|(idx, _)| weight_bit(lexeme.pos_weight(*idx)) & mask != 0)
    .map(|(_, position)| *position)
    .collect();
  SpanSet::new(pos_li, 0, false)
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
  let mut start = 0_usize;
  for (index, ch) in text.char_indices() {
    if matches!(ch, '\'' | '\\') {
      if index > start {
        out.write_str(&text[start..index])?;
      }
      out.write_str("\\")?;
      out.write_str(&text[index..index + ch.len_utf8()])?;
      start = index + ch.len_utf8();
    }
  }
  if start < text.len() {
    out.write_str(&text[start..])?;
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

/// Streams every normalized form and its 1-based position without building a
/// [`TsVector`].
///
/// Engine frontends such as Valkey `FT.*` can reuse `mcut` segmentation and
/// `lexf` expansion while writing their own index format. The callback runs
/// once per emitted form; subwords of an English stop-word contraction are
/// skipped exactly as in [`TsVector::from_text`].
pub fn tokenize_each(text: &str, cfg: TsConfig, mut emit: impl FnMut(&str, u16)) {
  let lang = cfg.resolve_lang(text);
  let cut_mode = if cfg == TsConfig::Simple {
    CutMode::Precise
  } else {
    CutMode::Search
  };
  let lex_cfg = LexConfig {
    lang,
    max_form: DEFAULT_MAX_FORM,
    mode: Mode::NormAndStem,
  };
  let mut scratch = Scratch::new();
  let mut surface = String::new();
  let mut parent_end = 0_usize;
  let mut position = 0_u16;
  let mut parent_skipped = false;
  let mut tok_li = MCUT.cut(text, cut_mode);
  tok_li.retain(|token| token.kind != TokenKind::Punct);
  if cut_mode == CutMode::Search {
    tok_li.sort_unstable_by(|a, b| a.start.cmp(&b.start).then_with(|| b.end.cmp(&a.end)));
  }
  for tok in tok_li {
    let is_primary = tok.start >= parent_end;
    if is_primary {
      position = position.saturating_add(1).min(POSITION_MAX);
      parent_end = tok.end;
      parent_skipped = false;
    }
    if cfg == TsConfig::Simple {
      normalize_surface_into(tok.text, &mut scratch, &mut surface);
      if !surface.is_empty() {
        emit(&surface, position);
      }
      continue;
    }
    normalize_surface_into(tok.text, &mut scratch, &mut surface);
    let stopword = is_cfg_stopword(cfg, lang, &surface);
    if is_primary && stopword {
      parent_skipped = true;
    }
    if stopword || parent_skipped {
      continue;
    }
    expand_each(tok.text, lex_cfg, &mut scratch, |form| {
      if !form.is_empty() {
        emit(form, position);
      }
    });
  }
}

/// Parses a boolean/phrase `tsquery` string under `cfg`, expanding non-prefix terms cleanly.
pub fn to_tsquery(input: &str, cfg: TsConfig) -> Result<TsQuery, TsError> {
  if input.trim().is_empty() {
    return Ok(TsQuery::And(Vec::new()));
  }
  let lang = cfg.resolve_lang(input);
  let mut parser = QueryParser {
    input,
    byte_li: input.as_bytes(),
    index: 0,
    depth: 0,
    phrase_term_cnt: 0,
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
  plain_to_query_lang(text, cfg, lang, &mut Scratch::new())
}

fn plain_to_query_lang(
  text: &str,
  cfg: TsConfig,
  lang: LangHint,
  scratch: &mut Scratch,
) -> TsQuery {
  let lex_cfg = LexConfig {
    lang,
    max_form: DEFAULT_MAX_FORM,
    mode: Mode::NormAndStem,
  };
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
    normalize_surface_into(tok.text, scratch, &mut surface);
    if is_cfg_stopword(cfg, lang, &surface) {
      continue;
    }
    if let Some(node) = expand_query_term(tok.text, cfg, lex_cfg, false, scratch) {
      part_li.push(node);
    }
  }
  TsQuery::and_li(part_li)
}

/// Converts plain text into a `<->` / `<N>` phrase query preserving stop-word gaps.
pub fn phraseto_tsquery(text: &str, cfg: TsConfig) -> TsQuery {
  let lang = cfg.resolve_lang(text);
  phrase_to_query_lang(text, cfg, lang, &mut Scratch::new())
}

fn phrase_to_query_lang(
  text: &str,
  cfg: TsConfig,
  lang: LangHint,
  scratch: &mut Scratch,
) -> TsQuery {
  let lex_cfg = LexConfig {
    lang,
    max_form: DEFAULT_MAX_FORM,
    mode: Mode::NormAndStem,
  };
  let mut surface = String::new();
  let mut chain: Option<(TsQuery, u16)> = None;
  let mut parent_end = 0_usize;
  let mut gap = 1_u16;
  let mut term_cnt = 0_usize;

  for tok in MCUT.cut(text, CutMode::Precise) {
    if tok.kind == TokenKind::Punct {
      continue;
    }
    if tok.start < parent_end {
      continue;
    }
    parent_end = tok.end;
    normalize_surface_into(tok.text, scratch, &mut surface);
    if is_cfg_stopword(cfg, lang, &surface) {
      if chain.is_some() {
        gap = gap.saturating_add(1);
      }
      continue;
    }
    let Some(term) = expand_query_term(tok.text, cfg, lex_cfg, false, scratch) else {
      continue;
    };
    term_cnt += 1;
    if term_cnt > MAX_QUERY_DEPTH {
      return TsQuery::And(Vec::new());
    }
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
  // Resolve language once over the whole query and reuse one scratch, so a
  // word such as German `in` is not misread as an English stop word.
  let lang = cfg.resolve_lang(text);
  let mut scratch = Scratch::new();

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
      let phrase = phrase_to_query_lang(inner, cfg, lang, &mut scratch);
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
    if !negated && word.eq_ignore_ascii_case("or") {
      if !and_item_li.is_empty() {
        or_branch_li.push(TsQuery::and_li(take(&mut and_item_li)));
      }
      continue;
    }
    // Feed multi-script chunks (e.g. CJK run in websearch query) through mcut cleanly.
    let sub = plain_to_query_lang(word, cfg, lang, &mut scratch);
    let is_empty = matches!(&sub, TsQuery::And(li) if li.is_empty());
    // A negated stop word or punctuation contributes nothing; emitting
    // `!'the'` would force a full GIN scan.
    if !is_empty {
      let node = if negated { !sub } else { sub };
      and_item_li.push(node);
    }
  }
  if !and_item_li.is_empty() {
    or_branch_li.push(TsQuery::and_li(and_item_li));
  }
  if or_branch_li.is_empty() {
    TsQuery::And(Vec::new())
  } else {
    TsQuery::or_li(or_branch_li)
  }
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
      let norm = normalize_lexeme_with(term, scratch);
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
    let norm = normalize_lexeme_with(term, scratch);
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
  depth: usize,
  phrase_term_cnt: usize,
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
      // Only an explicit `&` continues an AND; a bare operand is a syntax
      // error in PostgreSQL `tsquery`.
      match self.byte_li.get(self.index) {
        Some(b'&') => self.index += 1,
        _ => break,
      }
      if let Some(next) = self.parse_phrase()? {
        item_li.push(next);
      }
    }
    Ok((!item_li.is_empty()).then(|| TsQuery::and_li(item_li)))
  }

  fn parse_phrase(&mut self) -> Result<Option<TsQuery>, TsError> {
    let mut left = self.parse_unary()?;
    let mut pending = 0_u16;
    if left.is_some() {
      self.phrase_term_cnt = 1;
    }
    loop {
      self.skip_space();
      let Some(distance) = self.parse_phrase_op()? else {
        break;
      };
      let right = self.parse_unary()?;
      match right {
        Some(right) => {
          if left.is_some() {
            if self.phrase_term_cnt >= MAX_QUERY_DEPTH {
              return Err(TsError::Syntax("phrase exceeds maximum length"));
            }
            self.phrase_term_cnt += 1;
          } else {
            self.phrase_term_cnt = 1;
          }
          let gap = pending.saturating_add(distance);
          left = match left {
            Some(left) => Some(left.followed_by(right, gap)),
            None => Some(right),
          };
          pending = 0;
        }
        // A skipped stopword keeps the distance for the next real operand.
        None => pending = pending.saturating_add(distance),
      }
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
    if distance > POSITION_MAX {
      return Err(TsError::Syntax("phrase distance out of range"));
    }
    self.index = cursor + 1;
    Ok(Some(distance))
  }

  fn parse_unary(&mut self) -> Result<Option<TsQuery>, TsError> {
    self.skip_space();
    if self.byte_li.get(self.index) == Some(&b'!') {
      self.index += 1;
      self.depth += 1;
      if self.depth > MAX_QUERY_DEPTH {
        self.depth -= 1;
        return Err(TsError::Syntax("tsquery nesting too deep"));
      }
      let inner = self.parse_unary();
      self.depth -= 1;
      return Ok(inner?.map(|inner| TsQuery::Not(Box::new(inner))));
    }
    self.parse_primary()
  }

  fn parse_primary(&mut self) -> Result<Option<TsQuery>, TsError> {
    self.skip_space();
    match self.byte_li.get(self.index) {
      Some(b'(') => {
        self.index += 1;
        self.depth += 1;
        if self.depth > MAX_QUERY_DEPTH {
          self.depth -= 1;
          return Err(TsError::Syntax("tsquery nesting too deep"));
        }
        let query = self.parse_or();
        self.depth -= 1;
        let query = query?;
        self.skip_space();
        if self.byte_li.get(self.index) != Some(&b')') {
          return Err(TsError::Syntax("missing closing parenthesis"));
        }
        self.index += 1;
        // A parenthesized group may carry weights, as `Display` emits.
        let (is_prefix, weight_mask) = self.parse_term_modifier()?;
        if is_prefix {
          return Err(TsError::Syntax("prefix modifier needs a lexeme"));
        }
        Ok(wrap_weight_mask(query, weight_mask))
      }
      Some(b'\'') => {
        let text = self.parse_quoted()?;
        let (is_prefix, weight_mask) = self.parse_term_modifier()?;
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
        let (is_prefix, weight_mask) = self.parse_term_modifier()?;
        Ok(wrap_weight_mask(
          expand_query_term(text, self.cfg, self.lex_cfg, is_prefix, &mut self.scratch),
          weight_mask,
        ))
      }
      _ => Err(TsError::Syntax("expected a tsquery operand")),
    }
  }

  fn parse_term_modifier(&mut self) -> Result<(bool, u8), TsError> {
    if self.byte_li.get(self.index) != Some(&b':') {
      return Ok((false, 0));
    }
    self.index += 1;
    let mut prefix = false;
    let mut weight_mask = 0_u8;
    let mut saw_modifier = false;
    while let Some(&byte) = self.byte_li.get(self.index) {
      if byte == b'*' {
        prefix = true;
        saw_modifier = true;
        self.index += 1;
      } else if matches!(byte.to_ascii_uppercase(), b'A'..=b'D') {
        weight_mask |= weight_bit(byte);
        saw_modifier = true;
        self.index += 1;
      } else {
        break;
      }
    }
    if !saw_modifier {
      return Err(TsError::Syntax("empty tsquery modifier"));
    }
    match self.byte_li.get(self.index).copied() {
      None => {}
      Some(byte) if byte.is_ascii_whitespace() || matches!(byte, b'&' | b'|' | b')' | b'<') => {}
      Some(_) => return Err(TsError::Syntax("invalid tsquery modifier")),
    }
    Ok((prefix, weight_mask))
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
  if !query.matches(vector) {
    return 0.0;
  }
  let mut score = rank_node(query, vector, 1.0, WEIGHT_MASK_ALL);
  // A vacuously true query such as `!(a <-> b)` matches but carries no
  // positive lexeme, so PostgreSQL ranks it as zero instead of boosting it.
  if score == 0.0 {
    return 0.0;
  }
  if query.needs_recheck() {
    score = score.mul_add(1.5, 0.5);
  }
  score
}

/// PostgreSQL-style cover-density `ts_rank_cd`.
pub fn ts_rank_cd(query: &TsQuery, vector: &TsVector) -> f32 {
  let base = ts_rank(query, vector);
  if base == 0.0 {
    return 0.0;
  }
  let mut pos_li = Vec::new();
  collect_rank_position_li(query, vector, WEIGHT_MASK_ALL, &mut pos_li);
  pos_li.sort_unstable();
  pos_li.dedup();
  if pos_li.len() < 2 {
    return base;
  }
  let cover = pos_li
    .last()
    .zip(pos_li.first())
    .map(|(end, start)| end.saturating_sub(*start).max(1))
    .unwrap_or(1) as f32;
  base + (pos_li.len() as f32) / cover
}

/// Collects only positive (non-`Not`) lexeme and prefix positions for `ts_rank_cd`.
fn collect_rank_position_li(query: &TsQuery, vector: &TsVector, mask: u8, out: &mut Vec<u16>) {
  match query {
    TsQuery::Lexeme(text) => {
      if let Some(lexeme) = vector.find(text) {
        push_masked_position(lexeme, mask, out);
      }
    }
    TsQuery::Prefix(prefix) => {
      for lexeme in vector.prefix_slice(prefix) {
        push_masked_position(lexeme, mask, out);
      }
    }
    TsQuery::Weighted { query, weight_mask } => {
      collect_rank_position_li(query, vector, mask & *weight_mask, out)
    }
    TsQuery::And(item_li) | TsQuery::Or(item_li) => {
      for item in item_li {
        collect_rank_position_li(item, vector, mask, out);
      }
    }
    TsQuery::Phrase { left, right, .. } => {
      collect_rank_position_li(left, vector, mask, out);
      collect_rank_position_li(right, vector, mask, out);
    }
    // A negated operand must never contribute cover density.
    TsQuery::Not(_) => {}
  }
}

fn push_masked_position(lexeme: &TsLexeme, mask: u8, out: &mut Vec<u16>) {
  for (idx, &position) in lexeme.position_li.iter().enumerate() {
    if weight_bit(lexeme.pos_weight(idx)) & mask != 0 {
      out.push(position);
    }
  }
}

fn wrap_weight_mask(query: Option<TsQuery>, weight_mask: u8) -> Option<TsQuery> {
  if weight_mask == 0 {
    return query;
  }
  query.map(|query| apply_weight(query, weight_mask))
}

/// Pushes a weight mask down to the leaves so the text form round-trips
/// through the PostgreSQL parser: `'cutting':A | 'cut':A` rather than
/// `('cutting' | 'cut'):A`.
fn apply_weight(query: TsQuery, mask: u8) -> TsQuery {
  match query {
    TsQuery::Lexeme(text) => TsQuery::Weighted {
      query: Box::new(TsQuery::Lexeme(text)),
      weight_mask: mask,
    },
    TsQuery::Prefix(text) => TsQuery::Weighted {
      query: Box::new(TsQuery::Prefix(text)),
      weight_mask: mask,
    },
    TsQuery::Weighted { query, weight_mask } => TsQuery::Weighted {
      query,
      weight_mask: weight_mask & mask,
    },
    TsQuery::And(item_li) => TsQuery::And(
      item_li
        .into_iter()
        .map(|item| apply_weight(item, mask))
        .collect(),
    ),
    TsQuery::Or(item_li) => TsQuery::Or(
      item_li
        .into_iter()
        .map(|item| apply_weight(item, mask))
        .collect(),
    ),
    TsQuery::Not(inner) => TsQuery::Not(Box::new(apply_weight(*inner, mask))),
    TsQuery::Phrase { .. } => TsQuery::Weighted {
      query: Box::new(query),
      weight_mask: mask,
    },
  }
}

fn rank_node(query: &TsQuery, vector: &TsVector, surface_boost: f32, mask: u8) -> f32 {
  if !query.matches_with_mask(vector, mask) {
    return 0.0;
  }
  match query {
    TsQuery::Lexeme(text) => vector
      .find(text)
      .map_or(0.0, |lexeme| score_lexeme(lexeme, mask, surface_boost)),
    TsQuery::Prefix(prefix) => vector
      .prefix_slice(prefix)
      .iter()
      .map(|lexeme| score_lexeme(lexeme, mask, surface_boost))
      .fold(0.0_f32, f32::max),
    TsQuery::Weighted { query, weight_mask } => {
      rank_node(query, vector, surface_boost, mask & *weight_mask)
    }
    TsQuery::And(item_li) => item_li
      .iter()
      .map(|item| rank_node(item, vector, surface_boost, mask))
      .sum(),
    TsQuery::Or(item_li) => {
      // Boolean `OR` is commutative: every alternative carries the same
      // surface boost instead of the previous position-dependent weights.
      item_li
        .iter()
        .map(|item| rank_node(item, vector, surface_boost, mask))
        .sum()
    }
    TsQuery::Not(_) => 0.0,
    TsQuery::Phrase { left, right, .. } => {
      rank_node(left, vector, surface_boost, mask) + rank_node(right, vector, surface_boost, mask)
    }
  }
}

/// Score of one lexeme, counting only positions whose weight matches `mask`.
fn score_lexeme(lexeme: &TsLexeme, mask: u8, surface_boost: f32) -> f32 {
  if lexeme.position_li.is_empty() {
    return if weight_bit(lexeme.weight) & mask != 0 {
      surface_boost * weight_factor(lexeme.weight) * (1.0 + 2.0_f32.ln())
    } else {
      0.0
    };
  }
  let mut term_freq = 0_usize;
  let mut best_weight = WEIGHT_DEFAULT;
  for (idx, _) in lexeme.position_li.iter().enumerate() {
    let weight = lexeme.pos_weight(idx);
    if weight_bit(weight) & mask != 0 {
      term_freq += 1;
      best_weight = best_weight.min(weight);
    }
  }
  if term_freq == 0 {
    return 0.0;
  }
  let tf = term_freq as f32;
  surface_boost * weight_factor(best_weight) * (1.0 + (1.0 + tf).ln())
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
  // A serialized (possibly stripped) tsvector literal must never be
  // re-tokenized as plain text, which would fabricate positions and re-stem.
  if trimmed.starts_with('\'')
    && let Ok(parsed) = TsVector::parse(trimmed)
  {
    return parsed;
  }
  TsVector::from_text(raw, cfg)
}

/// Parses a `tsquery` string using `cfg`, including quoted operands.
///
/// The configured language folding always applies; a quoted first operand no
/// longer downgrades parsing to [`TsConfig::Simple`].
pub fn parse_or_build_query(raw: &str, cfg: TsConfig) -> Result<TsQuery, TsError> {
  to_tsquery(raw.trim(), cfg)
}
