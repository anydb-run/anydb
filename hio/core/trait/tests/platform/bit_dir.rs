//! Two-level bitmap directory: inline word, overflow words and bulk clears.

use hio_trait::BitDir;

#[test]
fn lowest_tracks_inline_and_overflow_words() {
  let mut bits = BitDir::new();
  assert!(bits.is_empty());
  assert_eq!(bits.lowest(), None);
  bits.set(63);
  assert_eq!(bits.lowest(), Some(63));
  bits.set(0);
  assert_eq!(bits.lowest(), Some(0));
  bits.set(64);
  bits.set(130);
  assert_eq!(bits.lowest(), Some(0));
  bits.clear(0);
  assert_eq!(bits.lowest(), Some(63));
  bits.clear(63);
  assert_eq!(bits.lowest(), Some(64));
  bits.clear(64);
  assert_eq!(bits.lowest(), Some(130));
  assert!(bits.contains(130));
  assert_eq!(bits.count(), 1);
}

#[test]
fn far_bits_beyond_the_summary_word_still_resolve() {
  let mut bits = BitDir::new();
  bits.set(4096);
  bits.set(5000);
  assert_eq!(bits.lowest(), Some(4096));
  bits.clear(4096);
  assert_eq!(bits.lowest(), Some(5000));
  bits.clear_from(0);
  assert!(bits.is_empty());
}

#[test]
fn clearing_the_highest_bit_leaves_an_equal_directory() {
  let mut inline = BitDir::new();
  inline.set(64);
  inline.clear(64);
  assert_eq!(inline, BitDir::new());
  assert!(inline.is_empty());
  assert_eq!(inline.count(), 0);

  let mut far = BitDir::new();
  far.set(5000);
  assert_ne!(far, BitDir::new());
  far.clear(5000);
  assert_eq!(far, BitDir::new());
  assert!(far.is_empty());
  assert_eq!(far.count(), 0);

  let mut via_clear_from = BitDir::new();
  via_clear_from.set(5000);
  via_clear_from.clear_from(64);
  assert_eq!(far, via_clear_from);

  let mut set = BitDir::new();
  set.set(64);
  assert_ne!(set, BitDir::new());
}

#[test]
fn trailing_zero_words_do_not_affect_equality() {
  let mut padded = BitDir::new();
  padded.set(64);
  padded.set(5000);
  padded.clear(5000);
  let mut plain = BitDir::new();
  plain.set(64);
  assert_eq!(padded, plain);

  let mut full_summary = BitDir::new();
  full_summary.set(4096);
  full_summary.clear(4096);
  assert!(full_summary.is_empty());
  assert_eq!(full_summary, BitDir::new());
}

#[test]
fn summary_names_the_last_direct_overflow_word() {
  let mut bits = BitDir::new();
  bits.set(4160);
  bits.set(4096);
  assert_eq!(bits.lowest(), Some(4096));
  bits.clear(4096);
  assert_eq!(bits.lowest(), Some(4160));
  assert!(!bits.is_empty());
}

#[test]
fn clear_from_drops_the_tail_and_trims_overflow() {
  let mut bits = BitDir::new();
  for idx in [1usize, 63, 64, 100, 4096] {
    bits.set(idx);
  }
  bits.clear_from(64);
  assert_eq!(bits.lowest(), Some(1));
  assert!(bits.contains(63));
  assert!(!bits.contains(64));
  assert!(!bits.contains(100));
  assert!(!bits.contains(4096));
  assert_eq!(bits.word_cnt(), 1);
  bits.clear_from(0);
  assert!(bits.is_empty());
  assert_eq!(bits.word_cnt(), 1);
}

#[test]
fn clear_from_below_the_inline_word_drops_every_overflow_bit() {
  let mut bits = BitDir::new();
  bits.set(1);
  bits.set(70);
  bits.set(4000);
  bits.clear_from(10);
  assert_eq!(bits.lowest(), Some(1));
  assert!(!bits.contains(70));
  assert!(!bits.contains(4000));
  assert_eq!(bits.word_cnt(), 1);
  bits.clear_from(1);
  assert!(bits.is_empty());
}
