use std::error::Error as StdError;

use combining_diacritical::{COMBINING_DIACRITICAL_RANGES, is_combining_diacritical};

#[test]
fn table_is_sorted_disjoint_and_matches_predicate() -> Result<(), Box<dyn StdError>> {
  for pair in COMBINING_DIACRITICAL_RANGES.windows(2) {
    assert!(pair[0].0 <= pair[0].1);
    assert!(pair[0].1 < pair[1].0);
  }
  for &(lo, hi) in COMBINING_DIACRITICAL_RANGES {
    let before = char::from_u32(lo - 1).ok_or("invalid scalar before range")?;
    let start = char::from_u32(lo).ok_or("invalid scalar at range start")?;
    let end = char::from_u32(hi).ok_or("invalid scalar at range end")?;
    let after = char::from_u32(hi + 1).ok_or("invalid scalar after range")?;
    assert!(!is_combining_diacritical(before));
    assert!(is_combining_diacritical(start));
    assert!(is_combining_diacritical(end));
    assert!(!is_combining_diacritical(after));
  }
  Ok(())
}

#[test]
fn non_marking_characters_are_rejected() {
  for ch in ['a', 'Z', '0', ' ', '\u{4E2D}', '\u{20AC}', '\u{0600}'] {
    assert!(!is_combining_diacritical(ch));
  }
  for ch in [
    '\u{0300}', '\u{0308}', '\u{1AB0}', '\u{1DC0}', '\u{20D0}', '\u{FE2F}',
  ] {
    assert!(is_combining_diacritical(ch));
  }
}
