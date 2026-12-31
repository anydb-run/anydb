//! Search configuration, multilingual stop words and the shared `lexf` pipeline.

use hipstr::LocalHipStr;
use lexf::{DEFAULT_MAX_FORM, LangHint, LexConfig, Mode, Scratch, detect_lang, expand_each};
use mcut::{Cut, CutMode, MCUT, Token, TokenKind};

use crate::vector::POSITION_MAX;

/// Sorted PostgreSQL English stop words skipped when [`TsConfig::English`]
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
  ///
  /// Callers that accept a schema-qualified PostgreSQL name strip the schema
  /// qualifier before calling this engine-neutral parser.
  pub fn from_name(raw: &str) -> Option<Self> {
    let name = raw.trim();
    if name.eq_ignore_ascii_case("auto") || name.eq_ignore_ascii_case("multilingual") {
      return Some(Self::Auto);
    }
    if name.eq_ignore_ascii_case("simple") {
      return Some(Self::Simple);
    }
    match LangHint::from_code(name)? {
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

  /// Whether an inverted index tokenized with `self` reproduces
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
  const fn lang_hint(self) -> LangHint {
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
  pub(crate) fn resolve_lang(self, text: &str) -> LangHint {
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
pub(crate) fn is_cfg_stopword(cfg: TsConfig, lang: LangHint, word: &str) -> bool {
  (cfg == TsConfig::English || (cfg != TsConfig::Simple && lang == LangHint::En))
    && is_stopword(word)
}

/// Normalizes a standalone lexeme into its canonical surface form.
///
/// Short lexemes stay inline in [`LocalHipStr`], so the query hot path avoids
/// one heap allocation per term.
pub(crate) fn normalize_lexeme(raw: &str) -> LocalHipStr<'static> {
  normalize_lexeme_with(raw, &mut Scratch::new())
}

/// Normalizes a lexeme while reusing the caller's scratch buffers.
pub(crate) fn normalize_lexeme_with(raw: &str, scratch: &mut Scratch) -> LocalHipStr<'static> {
  let cfg = LexConfig {
    lang: LangHint::Auto,
    max_form: 1,
    mode: Mode::Norm,
  };
  // `expand_each` always emits the normalized surface first; keep only that form.
  let mut out = LocalHipStr::from("");
  expand_each(raw.trim(), cfg, scratch, |form| {
    if out.is_empty() {
      out = LocalHipStr::from(form);
    }
  });
  out
}

/// Single-pass `mcut` + `lexf` pipeline shared by vector building and streaming.
///
/// The callback receives every emitted surface or stem form with its 1-based
/// document position. Subwords of a stop-word contraction are skipped exactly
/// as in [`crate::TsVector::from_text`], and one reused surface buffer keeps the
/// loop free of per-token heap allocation.
pub(crate) fn lexf_each(text: &str, cfg: TsConfig, mut emit: impl FnMut(&str, u16)) {
  let lang = cfg.resolve_lang(text);
  let cut_mode = if cfg == TsConfig::Simple {
    CutMode::Precise
  } else {
    CutMode::Search
  };
  // `expand_each` always yields the normalized lowercase surface first, so the
  // stop-word check runs on that first form instead of a separate normalization.
  let lex_cfg = if cfg == TsConfig::Simple {
    LexConfig {
      lang,
      max_form: 1,
      mode: Mode::Norm,
    }
  } else {
    LexConfig {
      lang,
      max_form: DEFAULT_MAX_FORM,
      mode: Mode::NormAndStem,
    }
  };
  let mut scratch = Scratch::new();
  let mut parent_end = 0_usize;
  let mut position = 0_u16;
  let mut parent_skipped = false;
  let mut handle = |tok: Token<'_>| {
    if tok.kind == TokenKind::Punct {
      return;
    }
    let is_primary = tok.start >= parent_end;
    if is_primary {
      // Long documents saturate at PostgreSQL `MAXENTRYPOS` instead of
      // dropping every later lexeme.
      position = position.saturating_add(1).min(POSITION_MAX);
      parent_end = tok.end;
      parent_skipped = false;
    }
    let mut first = true;
    let mut keep = true;
    expand_each(tok.text, lex_cfg, &mut scratch, |form| {
      if first {
        first = false;
        let stopword = is_cfg_stopword(cfg, lang, form);
        if is_primary && stopword {
          parent_skipped = true;
        }
        // Subwords of a contraction stopword such as `don't` must not leak.
        keep = !(stopword || parent_skipped);
      }
      if keep && !form.is_empty() {
        emit(form, position);
      }
    });
  };
  if cut_mode == CutMode::Search {
    // Search mode needs the full token list: CJK/Thai dictionary segmentation
    // emits subwords before their parent compound, so sort by
    // `(start, Reverse(end))` to make parent spans advance position first.
    // Note: this buffers O(tokens) in memory; indexing multi-megabyte documents
    // should stream bounded parent-span windows from `mcut` in a dedicated change.
    let mut tok_li = MCUT.cut(text, cut_mode);
    tok_li.sort_unstable_by(|left, right| {
      left
        .start
        .cmp(&right.start)
        .then_with(|| right.end.cmp(&left.end))
    });
    for tok in tok_li {
      handle(tok);
    }
  } else {
    MCUT.cut_each(text, cut_mode, handle);
  }
}
