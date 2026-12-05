use anydb_base::{KeyBound, KeyRange, strinc};

#[test]
fn prefix_range_stops_at_the_successor() {
  let range = KeyRange::prefix_range(b"abc");
  assert_eq!(range.begin, KeyBound::Included(b"abc".to_vec()));
  assert_eq!(range.end, KeyBound::Excluded(b"abd".to_vec()));
  assert!(range.contains(b"abc"));
  assert!(range.contains(b"abcd"));
  assert!(!range.contains(b"ab"));
  assert!(!range.contains(b"abd"));
}

#[test]
fn all_ff_prefix_reaches_the_keyspace_edge() {
  let range = KeyRange::prefix_range(&[0xFF, 0xFF]);
  assert!(matches!(range.end, KeyBound::Unbounded));
  assert!(range.contains(&[0xFF, 0xFF, 0x01]));
  assert!(!range.contains(&[0xFE, 0xFF, 0xFF]));
  assert_eq!(strinc(&[0xFF, 0xFF]), None);
}

#[test]
fn empty_prefix_spans_everything() {
  let range = KeyRange::prefix_range(b"");
  assert!(matches!(range.end, KeyBound::Unbounded));
  assert!(range.contains(b""));
  assert!(range.contains(b"any key"));
}

#[test]
fn strinc_increments_the_last_non_ff_byte() {
  assert_eq!(strinc(&[0x01, 0xFF]), Some(vec![0x02]));
  assert_eq!(strinc(&[]), None);
  assert_eq!(strinc(&[0xFF]), None);
}

#[test]
fn empty_and_invalid_range_is_detected() {
  assert!(KeyRange::new(b"a", b"a").is_empty());
  assert!(KeyRange::new(b"b", b"a").is_empty());
  assert!(!KeyRange::new(b"a", b"b").is_empty());
  assert!(KeyRange::checked(b"b", b"a").is_err());
  assert!(KeyRange::checked(b"a", b"b").is_ok());
  assert!(KeyRange::all().is_all());
  assert!(!KeyRange::prefix_range(b"a").is_all());
}

#[test]
fn fingerprint_is_stable_and_distinguishes_bound() {
  let left = KeyRange::prefix_range(b"abc");
  let right = KeyRange::prefix_range(b"abc");
  assert_eq!(left.fingerprint(), right.fingerprint());
  assert_ne!(
    left.fingerprint(),
    KeyRange::prefix_range(b"abd").fingerprint()
  );
  assert_ne!(
    KeyRange::new(b"a", b"b").fingerprint(),
    KeyRange::new(b"a", b"c").fingerprint()
  );
  // Without a length prefix both ranges feed `01 61 02 02 62` into the
  // hasher; the length prefix must keep them apart.
  assert_ne!(
    KeyRange::new(b"a", [0x02_u8, b'b']).fingerprint(),
    KeyRange::new([b'a', 0x02], b"b").fingerprint()
  );
}

#[test]
fn adjacent_excluded_bound_enclosing_no_key_are_empty() {
  let empty = KeyRange::with_bound(
    KeyBound::Excluded(b"a".to_vec()),
    KeyBound::Excluded(b"a\0".to_vec()),
  );
  assert!(empty.is_empty());
  assert!(!empty.contains(b"a"));
  assert!(!empty.contains(b"a\0"));

  let nonempty = KeyRange::with_bound(
    KeyBound::Excluded(b"a".to_vec()),
    KeyBound::Included(b"a\0".to_vec()),
  );
  assert!(!nonempty.is_empty());
}
