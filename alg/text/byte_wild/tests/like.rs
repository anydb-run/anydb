//! SQL `LIKE` matching checked against an exhaustive reference matcher.

use byte_wild::{Fold, LikeErr, like_match, like_match_ci, like_match_with};

fn eq(left: char, right: char, fold: bool) -> bool {
  left == right || (fold && left.eq_ignore_ascii_case(&right))
}

/// Recursive reference matcher without any retry position.
fn reference(
  pattern: &[char],
  text: &[char],
  escape: Option<char>,
  fold: bool,
) -> Result<bool, ()> {
  // The dangling escape is rejected before any text is examined.
  let mut idx = 0;
  while idx < pattern.len() {
    if escape == Some(pattern[idx]) {
      if idx + 1 == pattern.len() {
        return Err(());
      }
      idx += 2;
    } else {
      idx += 1;
    }
  }
  let Some(&first) = pattern.first() else {
    return Ok(text.is_empty());
  };
  if escape == Some(first) {
    let [_, literal, pattern_rest @ ..] = pattern else {
      return Err(());
    };
    let [found, text_rest @ ..] = text else {
      return Ok(false);
    };
    return if eq(*literal, *found, fold) {
      reference(pattern_rest, text_rest, escape, fold)
    } else {
      Ok(false)
    };
  }
  match first {
    '%' => {
      for split in 0..=text.len() {
        if reference(&pattern[1..], &text[split..], escape, fold)? {
          return Ok(true);
        }
      }
      Ok(false)
    }
    '_' => match text {
      [_, text_rest @ ..] => reference(&pattern[1..], text_rest, escape, fold),
      [] => Ok(false),
    },
    literal => {
      let [found, text_rest @ ..] = text else {
        return Ok(false);
      };
      if eq(literal, *found, fold) {
        reference(&pattern[1..], text_rest, escape, fold)
      } else {
        Ok(false)
      }
    }
  }
}

fn check(pattern: &str, text: &str, escape: Option<char>, fold: bool) {
  let fold = if fold { Fold::Ascii } else { Fold::None };
  let got = like_match_with(pattern, text, escape, fold);
  let want = reference(
    &pattern.chars().collect::<Vec<_>>(),
    &text.chars().collect::<Vec<_>>(),
    escape,
    fold == Fold::Ascii,
  )
  .map_err(|()| LikeErr::DanglingEscape);
  assert_eq!(
    got, want,
    "pattern {pattern:?} text {text:?} escape {escape:?} fold {fold:?}"
  );
}

/// Appends every alphabet character to every prefix.
fn expand(prefix_li: &[String], alphabet: &[char]) -> Vec<String> {
  prefix_li
    .iter()
    .flat_map(|prefix| {
      alphabet
        .iter()
        .map(move |ch| format!("{prefix}{ch}"))
        .collect::<Vec<_>>()
    })
    .collect()
}

#[test]
fn every_short_pattern_agrees_with_the_reference_matcher() {
  // Two- and three-byte characters sit next to the wildcards and the escape.
  const PATTERN_LI: [char; 6] = ['a', 'A', '%', '_', '\\', 'é'];
  const TEXT_LI: [char; 5] = ['a', 'A', '\\', 'é', '中'];

  let mut level = vec![String::new()];
  let mut pattern_li = Vec::new();
  for _ in 0..4 {
    pattern_li.extend(level.iter().cloned());
    level = expand(&level, &PATTERN_LI);
  }
  pattern_li.extend(level);

  let mut level = vec![String::new()];
  let mut text_li = Vec::new();
  for _ in 0..3 {
    text_li.extend(level.iter().cloned());
    level = expand(&level, &TEXT_LI);
  }
  text_li.extend(level);

  for pattern in &pattern_li {
    for text in &text_li {
      for escape in [None, Some('\\'), Some('a')] {
        for fold in [false, true] {
          check(pattern, text, escape, fold);
        }
      }
    }
  }
}

#[test]
fn wildcards_cover_the_whole_text() {
  assert!(like_match("abc", "abc").unwrap());
  assert!(!like_match("abc", "abd").unwrap());
  assert!(!like_match("abc", "xabc").unwrap());
  assert!(!like_match("abc", "abcx").unwrap());
  assert!(like_match("a%", "abc").unwrap());
  assert!(like_match("%c", "abc").unwrap());
  assert!(like_match("%b%", "abc").unwrap());
  assert!(like_match("", "").unwrap());
  assert!(!like_match("", "a").unwrap());
  assert!(like_match("%", "").unwrap());
  assert!(like_match("%%", "").unwrap());
  assert!(like_match("___", "abc").unwrap());
  assert!(!like_match("____", "abc").unwrap());
}

#[test]
fn underscore_matches_one_character_not_one_byte() {
  assert!(like_match("_", "中").unwrap());
  assert!(!like_match("__", "中").unwrap());
  assert!(like_match("a_c", "a中c").unwrap());
  assert!(!like_match("a_c", "a中文c").unwrap());
  // A 4-byte scalar value is still one character.
  assert!(like_match("_", "😀").unwrap());
  assert!(like_match("%文%", "中文本").unwrap());
  assert!(!like_match("%文%", "中本").unwrap());
  assert!(like_match("中_", "中文").unwrap());
}

#[test]
fn backtracking_finds_the_last_viable_split() {
  assert!(like_match("a%b%c", "axxbyyc").unwrap());
  assert!(like_match("%aab", "aaab").unwrap());
  assert!(like_match("a%ab", "aaab").unwrap());
  assert!(!like_match("%a%a%b", "a").unwrap());
  let run = "a".repeat(4096);
  assert!(!like_match("%a%a%a%b", &run).unwrap());
  assert!(like_match("%a%a%a%%a", &run).unwrap());
  // The retry only moves forward, so each text byte is visited a bounded number of times.
  let text = "ab".repeat(8192);
  assert!(like_match("%ab%ab%ab", &text).unwrap());
}

#[test]
fn escape_quotes_the_next_character() {
  assert!(like_match(r"a\_c", "a_c").unwrap());
  assert!(!like_match(r"a\_c", "abc").unwrap());
  assert!(like_match(r"a\%c", "a%c").unwrap());
  assert!(!like_match(r"a\%c", "abc").unwrap());
  assert!(like_match(r"a\\", "a\\").unwrap());
  // The escaped literal sits in the head before the first wildcard.
  assert!(like_match(r"10\%0%", "10%0 units").unwrap());
  assert!(!like_match(r"10\%0%", "10x0 units").unwrap());
  // `ESCAPE '%'` tests the escape before the wildcards.
  assert!(like_match_with("10%%x", "10%x", Some('%'), Fold::None).unwrap());
  assert!(!like_match_with("10%%x", "10x", Some('%'), Fold::None).unwrap());
  assert!(like_match_with("a%%_b", "a%_b", Some('%'), Fold::None).unwrap());
  // Without an escape every character is literal.
  assert!(like_match_with(r"a\_b", r"a\_b", None, Fold::None).unwrap());
  assert!(!like_match_with(r"a\_b", "a_b", None, Fold::None).unwrap());
}

#[test]
fn dangling_escape_is_an_error() {
  assert_eq!(like_match("abc\\", "abc"), Err(LikeErr::DanglingEscape));
  // Rejected before any text is examined, wherever the escape sits in the pattern.
  assert_eq!(like_match("\\", ""), Err(LikeErr::DanglingEscape));
  assert_eq!(like_match("zz%q\\", "abc"), Err(LikeErr::DanglingEscape));
  assert_eq!(like_match("%zz\\", "abc"), Err(LikeErr::DanglingEscape));
  assert_eq!(like_match_ci("a\\", "A"), Err(LikeErr::DanglingEscape));
  // A quoted escape is a literal and stays valid.
  assert_eq!(like_match("a\\\\", "a\\"), Ok(true));
  assert_eq!(
    like_match_with("a%b\\", "a", None, Fold::None),
    Ok(false),
    "without an escape the backslash is literal"
  );
  assert_eq!(
    like_match_with("%x", "x", Some('x'), Fold::None),
    Err(LikeErr::DanglingEscape)
  );
  assert_eq!(
    LikeErr::DanglingEscape.to_string(),
    "LIKE pattern must not end with escape character"
  );
}

#[test]
fn case_insensitive_like_folds_only_ascii_letters() {
  assert!(like_match_ci("LOCAL%", "localhost").unwrap());
  assert!(like_match_ci("%Host", "LOCALHOST").unwrap());
  assert!(like_match_ci("_bc", "Abc").unwrap());
  assert!(like_match_ci(r"a\_c", "A_C").unwrap());
  assert!(!like_match_ci("abc", "abd").unwrap());
  // Non-ASCII characters keep their case.
  assert!(!like_match_ci("é", "É").unwrap());
  assert!(like_match_ci("É%", "École").unwrap());
  assert!(!like_match("LOCAL%", "localhost").unwrap());
}
