//! Lightweight multilingual script and Latin-language detection.

use core::{ops::RangeInclusive, str};

use crate::{
  script::{SCRIPT_N, Script},
  table_gen::LATIN_CUE,
};

/// Language hint used by `lexf` to select morphological and query-folding rules.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum LangHint {
  /// Detect automatically per document or token.
  #[default]
  Auto,
  /// English.
  En,
  /// German.
  De,
  /// French.
  Fr,
  /// Spanish.
  Es,
  /// Portuguese.
  Pt,
  /// Italian.
  It,
  /// Dutch.
  Nl,
  /// Swedish.
  Sv,
  /// Turkish.
  Tr,
  /// Chinese (Simplified or Traditional).
  Zh,
  /// Japanese.
  Ja,
  /// Korean.
  Ko,
  /// Russian / Cyrillic.
  Ru,
  /// Arabic.
  Ar,
  /// Greek.
  El,
  /// Fallback for other scripts.
  Other,
}

/// Number of [`LangHint`] variants.
const LANG_N: usize = LangHint::Other as usize + 1;

/// Latin-script languages ranked by tie-break priority.
const LATIN: [LangHint; 9] = [
  LangHint::En,
  LangHint::De,
  LangHint::Fr,
  LangHint::Es,
  LangHint::Pt,
  LangHint::It,
  LangHint::Nl,
  LangHint::Sv,
  LangHint::Tr,
];

/// `(ISO code, PostgreSQL config name, hint)`.
const CODE: [(&str, &str, LangHint); 16] = [
  ("auto", "auto", LangHint::Auto),
  ("en", "english", LangHint::En),
  ("de", "german", LangHint::De),
  ("fr", "french", LangHint::Fr),
  ("es", "spanish", LangHint::Es),
  ("pt", "portuguese", LangHint::Pt),
  ("it", "italian", LangHint::It),
  ("nl", "dutch", LangHint::Nl),
  ("sv", "swedish", LangHint::Sv),
  ("tr", "turkish", LangHint::Tr),
  ("zh", "chinese", LangHint::Zh),
  ("ja", "japanese", LangHint::Ja),
  ("ko", "korean", LangHint::Ko),
  ("ru", "russian", LangHint::Ru),
  ("ar", "arabic", LangHint::Ar),
  ("el", "greek", LangHint::El),
];

/// Byte-length bounds of words looked up in [`LATIN_CUE`].
const CUE_MAX_BYTE: usize = 24;
const CUE_LEN: RangeInclusive<usize> = 2..=CUE_MAX_BYTE;
/// Score added per function-word cue hit.
const CUE_WORD: u32 = 3;
/// Score added per inverted Spanish punctuation mark.
const CUE_ES_MARK: u32 = 2;
/// Diacritic cue weights.
const CUE_DIACRITIC: u32 = 2;
const CUE_DIACRITIC_MED: u32 = 4;
const CUE_DIACRITIC_HIGH: u32 = 5;
/// Kana-to-Han ratio above which Han characters count toward Japanese.
const JA_HAN_RATIO: u32 = 8;

impl LangHint {
  /// Parses an ISO code or PostgreSQL configuration name (case-insensitive).
  pub fn from_code(code: &str) -> Option<Self> {
    let code = code.trim();
    CODE
      .iter()
      .find(|(iso, name, _)| code.eq_ignore_ascii_case(iso) || code.eq_ignore_ascii_case(name))
      .map(|&(_, _, lang)| lang)
  }
}

/// Per-language Latin cue scores indexed by `LangHint as usize`.
#[derive(Default)]
struct Score([u32; LANG_N]);

impl Score {
  fn add(&mut self, lang: LangHint, weight: u32) {
    self.0[lang as usize] += weight;
  }

  /// Scores distinctive per-language Latin diacritics and letters.
  fn diacritic(&mut self, ch: char) {
    let (lang, weight) = match ch {
      'ß' | 'ẞ' | 'ä' | 'Ä' | 'ö' | 'Ö' | 'ü' | 'Ü' => (LangHint::De, CUE_DIACRITIC),
      'é' | 'É' | 'è' | 'È' | 'ê' | 'Ê' | 'ë' | 'Ë' | 'à' | 'À' | 'ç' | 'Ç' | 'œ' | 'Œ' | 'ù'
      | 'Ù' => (LangHint::Fr, CUE_DIACRITIC),
      'ñ' | 'Ñ' | 'á' | 'Á' | 'í' | 'Í' | 'ó' | 'Ó' | 'ú' | 'Ú' => {
        (LangHint::Es, CUE_DIACRITIC)
      }
      'ã' | 'Ã' | 'õ' | 'Õ' => (LangHint::Pt, CUE_DIACRITIC_MED),
      'ì' | 'Ì' | 'ò' | 'Ò' => (LangHint::It, CUE_DIACRITIC),
      'å' | 'Å' => (LangHint::Sv, CUE_DIACRITIC_MED),
      'ğ' | 'Ğ' | 'ş' | 'Ş' | 'ı' | 'İ' => (LangHint::Tr, CUE_DIACRITIC_HIGH),
      _ => return,
    };
    self.add(lang, weight);
  }

  /// Highest-scoring Latin language (earliest in [`LATIN`] on ties), English if none scored.
  fn best(&self) -> LangHint {
    LATIN
      .into_iter()
      .rev()
      .filter(|&lang| self.0[lang as usize] > 0)
      .max_by_key(|&lang| self.0[lang as usize])
      .unwrap_or(LangHint::En)
  }
}

/// Guesses a single lowercased Latin token's language from its diacritics alone.
pub(crate) fn token_lang(surface: &str) -> LangHint {
  let mut score = Score::default();
  surface.chars().for_each(|ch| score.diacritic(ch));
  score.best()
}

/// Looks up `word` in [`LATIN_CUE`], lowercasing into a stack buffer only when needed.
fn lookup_cue(word: &str) -> Option<LangHint> {
  if !CUE_LEN.contains(&word.len()) {
    return None;
  }
  if word.bytes().all(|b| b.is_ascii_lowercase()) {
    return LATIN_CUE
      .binary_search_by_key(&word, |&(k, _)| k)
      .ok()
      .map(|i| LATIN_CUE[i].1);
  }
  let mut buf = [0_u8; CUE_MAX_BYTE];
  let mut n = 0_usize;
  for ch in word.chars() {
    // Drop combining dot above (`U+0307`) produced by Turkish `İ` lowercasing.
    for low in ch.to_lowercase().filter(|&c| c != '\u{0307}') {
      let len = low.len_utf8();
      if n + len > CUE_MAX_BYTE {
        return None;
      }
      low.encode_utf8(&mut buf[n..]);
      n += len;
    }
  }
  let lower = str::from_utf8(&buf[..n]).ok()?;
  LATIN_CUE
    .binary_search_by_key(&lower, |&(k, _)| k)
    .ok()
    .map(|i| LATIN_CUE[i].1)
}

/// Detects the dominant script or European language of arbitrary input text.
///
/// Uses Unicode block tallies for non-Latin scripts, high-precision Latin
/// diacritic cues, and top Snowball stopword/function-word markers so mixed or
/// short multi-word queries resolve deterministically without external models.
pub fn detect_lang(text: &str) -> LangHint {
  let mut cnt = [0_u32; SCRIPT_N];
  let mut score = Score::default();
  for ch in text.chars() {
    let script = Script::of(ch);
    cnt[script as usize] += 1;
    match script {
      Script::Latin => score.diacritic(ch),
      Script::Other if matches!(ch, '¿' | '¡') => score.add(LangHint::Es, CUE_ES_MARK),
      _ => {}
    }
  }

  let [kana, hangul, han, cyrillic, arabic, greek, latin, other] = [
    Script::Kana,
    Script::Hangul,
    Script::Han,
    Script::Cyrillic,
    Script::Arabic,
    Script::Greek,
    Script::Latin,
    Script::OtherLetter,
  ]
  .map(|s| cnt[s as usize]);
  let ja = if kana > 0 && kana.saturating_mul(JA_HAN_RATIO) >= han {
    kana + han
  } else {
    kana
  };
  let zh = if ja > han { 0 } else { han };
  if let Some((n, lang)) = [
    (ja, LangHint::Ja),
    (hangul, LangHint::Ko),
    (zh, LangHint::Zh),
    (cyrillic, LangHint::Ru),
    (arabic, LangHint::Ar),
    (greek, LangHint::El),
    (other, LangHint::Other),
  ]
  .into_iter()
  .rev()
  .max_by_key(|&(n, _)| n)
    && n > latin
  {
    return lang;
  }
  if latin == 0 {
    return LangHint::Other;
  }

  for word in text.split(|ch: char| !ch.is_alphabetic()) {
    if let Some(lang) = lookup_cue(word) {
      score.add(lang, CUE_WORD);
    }
  }
  score.best()
}
