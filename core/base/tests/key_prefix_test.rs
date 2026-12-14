//! Safe prefix ranges, immediate successors and keyspace-edge handling.

use anydb_base::{KeyBound, KeyRange, PrefixRange, next_key, prefix_end_or_empty, strinc};

#[test]
fn prefix_bounds_stop_before_the_next_prefix() {
  assert_eq!(prefix_end_or_empty(b"ab"), b"ac".to_vec());
  assert_eq!(prefix_end_or_empty(b"a\xff"), b"b".to_vec());
  assert_eq!(prefix_end_or_empty(b"\xff\xff"), Vec::<u8>::new());
  assert_eq!(prefix_end_or_empty(b""), Vec::<u8>::new());
  assert_eq!(strinc(b"\xff"), None);
}

#[test]
fn next_key_always_advances_even_at_the_edge() {
  assert_eq!(next_key(b"k"), b"k\0".to_vec());
  assert_eq!(next_key(b"\xff\xff"), b"\xff\xff\0".to_vec());
  assert!(next_key(b"\xff") > b"\xff".to_vec());
}

#[test]
fn prefix_range_never_collapses_at_the_edge() {
  let range = PrefixRange::new(b"user:");
  assert!(range.contains(b"user:1"));
  assert!(!range.contains(b"role:1"));
  assert_eq!(range.begin(), b"user:");
  assert_eq!(range.end(), Some(b"user;".as_slice()));
  assert_eq!(
    range.to_key_range(),
    KeyRange::new(b"user:".as_slice(), b"user;".as_slice())
  );

  let edge = PrefixRange::new(b"\xff\xff");
  assert_eq!(edge.end(), None);
  assert_eq!(edge.to_key_range().end, KeyBound::Unbounded);
  assert_eq!(edge.into_bound().1, None);

  let whole = PrefixRange::new(b"");
  assert!(whole.contains(b"anything"));
  assert_eq!(whole.end(), None);
}
