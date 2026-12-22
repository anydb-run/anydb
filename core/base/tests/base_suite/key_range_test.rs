use anydb_base::{KeyBound, KeyRange};
use ordkey::prefix_end;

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
  assert_eq!(prefix_end(&[0xFF, 0xFF]), None);
}

#[test]
fn empty_prefix_spans_everything() {
  let range = KeyRange::prefix_range(b"");
  assert!(matches!(range.end, KeyBound::Unbounded));
  assert!(range.contains(b""));
  assert!(range.contains(b"any key"));
}

#[test]
fn prefix_end_increments_the_last_non_ff_byte() {
  assert_eq!(prefix_end(&[0x01, 0xFF]), Some(vec![0x02]));
  assert_eq!(prefix_end(&[]), None);
  assert_eq!(prefix_end(&[0xFF]), None);
}

#[test]
fn empty_and_invalid_range_is_detected() {
  assert!(KeyRange::new(b"a", b"a").is_empty());
  assert!(KeyRange::new(b"b", b"a").is_empty());
  assert!(!KeyRange::new(b"a", b"b").is_empty());
  let all = KeyRange::all();
  assert!(matches!(all.begin, KeyBound::Unbounded));
  assert!(matches!(all.end, KeyBound::Unbounded));
  assert!(!matches!(
    KeyRange::prefix_range(b"a").end,
    KeyBound::Unbounded
  ));
}

#[test]
fn to_kv_bounds_advances_exclusive_endpoints() {
  let range = KeyRange::new(b"b", b"d");
  assert_eq!(range.to_kv_bounds(), (b"b".to_vec(), b"d".to_vec()));

  let excluded = KeyRange::with_bound(
    KeyBound::Excluded(b"a".to_vec()),
    KeyBound::Included(b"c".to_vec()),
  );
  assert_eq!(excluded.to_kv_bounds(), (b"a\0".to_vec(), b"c\0".to_vec()));

  let unbounded = KeyRange::with_bound(KeyBound::Unbounded, KeyBound::Unbounded);
  assert_eq!(unbounded.to_kv_bounds(), (Vec::new(), Vec::new()));

  let edge = KeyRange::with_bound(
    KeyBound::Excluded(vec![0xFF, 0xFF]),
    KeyBound::Included(vec![0xFF, 0xFF]),
  );
  assert_eq!(
    edge.to_kv_bounds(),
    (vec![0xFF, 0xFF, 0], vec![0xFF, 0xFF, 0])
  );
}

#[test]
fn try_to_kv_bounds_rejects_empty_ranges() {
  let closed = KeyRange::with_bound(
    KeyBound::Included(b"k".to_vec()),
    KeyBound::Included(b"k".to_vec()),
  );
  assert_eq!(
    closed.try_to_kv_bounds(),
    Some((b"k".to_vec(), b"k\0".to_vec()))
  );

  let excluded = KeyRange::with_bound(
    KeyBound::Excluded(b"a".to_vec()),
    KeyBound::Included(b"c".to_vec()),
  );
  assert_eq!(
    excluded.try_to_kv_bounds(),
    Some((b"a\0".to_vec(), b"c\0".to_vec()))
  );

  let empty_excluded_end = KeyRange::with_bound(
    KeyBound::Included(b"k".to_vec()),
    KeyBound::Excluded(Vec::new()),
  );
  assert!(empty_excluded_end.is_empty());
  assert_eq!(empty_excluded_end.try_to_kv_bounds(), None);

  let empty_equal = KeyRange::with_bound(
    KeyBound::Excluded(b"k".to_vec()),
    KeyBound::Excluded(b"k".to_vec()),
  );
  assert!(empty_equal.is_empty());
  assert_eq!(empty_equal.try_to_kv_bounds(), None);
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

#[test]
fn r36b16_merge_li_orders_mixed_bounds_by_key_then_inclusivity() {
  let left = KeyRange::with_bound(
    KeyBound::Included(b"c".to_vec()),
    KeyBound::Included(b"d".to_vec()),
  );
  let right = KeyRange::with_bound(
    KeyBound::Excluded(b"a".to_vec()),
    KeyBound::Included(b"b".to_vec()),
  );
  let merged = KeyRange::merge_li(vec![left.clone(), right.clone()]);
  assert_eq!(merged, vec![right, left]);

  let closed_end = KeyRange::with_bound(
    KeyBound::Included(b"x".to_vec()),
    KeyBound::Included(b"a".to_vec()),
  );
  let open_end = KeyRange::with_bound(
    KeyBound::Included(b"x".to_vec()),
    KeyBound::Excluded(b"z".to_vec()),
  );
  let merged = KeyRange::merge_li(vec![
    KeyRange::with_bound(
      KeyBound::Included(b"a".to_vec()),
      KeyBound::Included(b"c".to_vec()),
    ),
    KeyRange::with_bound(
      KeyBound::Included(b"a".to_vec()),
      KeyBound::Excluded(b"z".to_vec()),
    ),
  ]);
  assert_eq!(
    merged,
    vec![KeyRange::with_bound(
      KeyBound::Included(b"a".to_vec()),
      KeyBound::Excluded(b"z".to_vec()),
    )]
  );
  assert!(closed_end.is_empty());
  assert!(!open_end.is_empty());
}
