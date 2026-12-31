//! Tests for static Unicode accent lookup and `Cow` string normalization.
//!
//! `unaccent.rules` in this directory is the upstream PostgreSQL 19 rules
//! file; the comparison test walks every rule line and checks the generated
//! table against it.

#[cfg(feature = "alloc")]
use std::borrow::Cow;

use unaccent_rule::lookup;
#[cfg(feature = "alloc")]
use unaccent_rule::strip_accent;

/// Upstream rules fixture shipped next to this test.
const RULES_TEXT: &str = include_str!("unaccent.rules");

/// Parses one rule line into `(source, target)` the way `unaccent_lexize`
/// does: tab-separated, optional quoted target with `""` unescaping, and an
/// omitted target meaning deletion.
fn parse_rule(line: &str) -> Option<(char, &'static str)> {
  let trimmed = line.trim();
  if trimmed.is_empty() || trimmed.starts_with('#') {
    return None;
  }
  // `lookup` returns `&'static str`, so each parsed replacement needs a
  // static home; leaking once per test process keeps the comparison simple.
  let (src, target) = trimmed.split_once('\t').unwrap_or((trimmed, ""));
  let src = src.trim();
  let target = target.trim();
  let target = if target.len() >= 2 && target.starts_with('"') && target.ends_with('"') {
    Box::leak(
      target[1..target.len() - 1]
        .replace("\"\"", "\"")
        .into_boxed_str(),
    )
  } else {
    Box::leak(target.to_string().into_boxed_str())
  };
  let mut chars = src.chars();
  let ch = chars.next()?;
  assert!(
    chars.next().is_none(),
    "rule source {src:?} is not one code point"
  );
  Some((ch, target))
}

#[test]
fn ascii_lookup_returns_none() {
  for code in 0_u8..=0x7f {
    let ch = char::from(code);
    assert_eq!(lookup(ch), None, "ASCII code {code:#x} should map to None");
  }
}

#[cfg(feature = "alloc")]
#[test]
fn ascii_input_borrows_without_allocation() {
  let empty = "";
  let out_empty = strip_accent(empty);
  assert!(matches!(out_empty, Cow::Borrowed("")));
  assert_eq!(out_empty.as_ptr(), empty.as_ptr());

  let ascii = "The quick brown fox jumps over 123 lazy dogs!";
  let out = strip_accent(ascii);
  assert!(matches!(out, Cow::Borrowed(_)));
  assert_eq!(out.as_ptr(), ascii.as_ptr());
  assert_eq!(out.len(), ascii.len());
}

#[cfg(feature = "alloc")]
#[test]
fn unmapped_scripts_borrow_without_allocation() {
  let untouched_li = [
    "한글 테스트",
    "대한민국",
    "がっこう カタカナ",
    "й Привет мир",
    "नमस्ते दुनिया",
    "中文测试",
    "🚀🦀🎉",
  ];
  for input in untouched_li {
    let out = strip_accent(input);
    assert!(
      matches!(out, Cow::Borrowed(_)),
      "{input:?} should stay borrowed"
    );
    assert_eq!(out.as_ptr(), input.as_ptr());
    assert_eq!(out.as_ref(), input);
  }
}

#[cfg(feature = "alloc")]
#[test]
fn latin_and_special_characters_are_replaced() {
  let case_li = [
    ("Éléphant", "Elephant"),
    ("crème brûlée", "creme brulee"),
    ("Straße", "Strasse"),
    ("Æther œuf", "AEther oeuf"),
    ("℃", "°C"),
    ("1½", "1 1/2"),
    ("ħ ŧ ı", "h t i"),
    ("ﬁancée", "fiancee"),
    ("ＡＢＣ１２３", "ABC123"),
    ("𝐇𝐞𝐥𝐥𝐨", "Hello"),
    ("⑴ ⒜ 🄐", "(1) (a) (A)"),
    ("Ёжик", "Ежик"),
    ("中文É", "中文E"),
    ("한글é가", "한글e가"),
  ];
  for (input, expected) in case_li {
    let out = strip_accent(input);
    assert!(
      matches!(out, Cow::Owned(_)),
      "{input:?} should allocate only when replaced"
    );
    assert_eq!(out.as_ref(), expected, "{input:?}");
  }
}

#[cfg(feature = "alloc")]
#[test]
fn combining_marks_are_deleted() {
  // The rules map combining diacritics to the empty string, so stripping
  // decomposed input drops the marks instead of keeping them.
  let case_li = [
    ("e\u{301}", "e"),
    ("a\u{308}", "a"),
    ("o\u{302}\u{303}", "o"),
    ("\u{345}\u{300}", ""),
    ("\u{20e3}x", "x"),
  ];
  for (input, expected) in case_li {
    let out = strip_accent(input);
    assert_eq!(out.as_ref(), expected, "{input:?}");
    assert!(matches!(out, Cow::Owned(_)), "{input:?} should allocate");
  }
  for cp in [0x300_u32, 0x301, 0x313, 0x362, 0x20dd, 0x20e4] {
    let ch = char::from_u32(cp).expect("valid combining mark");
    assert_eq!(lookup(ch), Some(""), "U+{cp:04X} should map to deletion");
  }
}

#[test]
fn four_block_boundaries_match_exact() {
  let hit_li = [
    ('\u{a1}', "!"),
    ('\u{1e49}', "n"),
    ('\u{1e4a}', "N"),
    ('\u{2c6c}', "z"),
    ('\u{2c6e}', "M"),
    ('\u{1d537}', "z"),
    ('\u{1d538}', "A"),
    ('\u{1f129}', "(Z)"),
  ];
  for (ch, expected) in hit_li {
    assert_eq!(lookup(ch), Some(expected), "{ch:?}");
  }

  let miss_li = ['\u{a0}', '\u{2c6d}', '\u{1f12a}', char::MAX];
  for ch in miss_li {
    assert_eq!(lookup(ch), None, "{ch:?}");
  }
}

#[test]
fn cjk_hangul_emoji_fast_skip_boundaries() {
  // Edges right outside the three large empty Unicode intervals still hit.
  let edge_hit_li = [
    ('\u{33df}', "A/m"),
    ('\u{a730}', "F"),
    ('\u{a7f4}', "Q"),
    ('\u{fb00}', "ff"),
    ('\u{107a5}', "q"),
    ('\u{1d400}', "A"),
  ];
  for (ch, expected) in edge_hit_li {
    assert_eq!(lookup(ch), Some(expected), "{ch:?}");
  }

  // Samples across every fast-skipped blank region (CJK, Hangul, Emoji, tail).
  let skip_li = [
    '\u{33e0}',
    '\u{3400}',
    '一',
    '中',
    '文',
    '\u{9fa5}',
    '\u{a72f}',
    '\u{a7f5}',
    '가',
    '한',
    '글',
    '힣',
    '\u{faff}',
    '\u{107a6}',
    '\u{13000}',
    '\u{1d3ff}',
    '\u{1f12a}',
    '😀',
    '🚀',
    '🦀',
    char::MAX,
  ];
  for ch in skip_li {
    assert_eq!(lookup(ch), None, "{ch:?} should fast-skip to None");
  }
}

/// Every rule in the upstream file must be reproduced by the generated table,
/// and every mapped code point must come from the file.
#[test]
fn table_matches_upstream_rules_exactly() {
  let mut expected = 0_usize;
  for line in RULES_TEXT.lines() {
    let Some((ch, target)) = parse_rule(line) else {
      continue;
    };
    assert!(
      !ch.is_ascii(),
      "rule source U+{code:04X} is ASCII",
      code = ch as u32
    );
    assert_eq!(
      lookup(ch),
      Some(target),
      "rule for U+{code:04X}",
      code = ch as u32
    );
    expected += 1;
  }
  assert_eq!(expected, 2662, "upstream rule count");

  let mut mapped = 0_usize;
  for cp in (0_u32..=char::MAX as u32).filter(|cp| char::from_u32(*cp).is_some()) {
    if lookup(char::from_u32(cp).expect("valid scalar")).is_some() {
      mapped += 1;
    }
  }
  assert_eq!(mapped, expected, "table must not invent or drop rules");
}
