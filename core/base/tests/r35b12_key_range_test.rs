//! Key range merge and cursor regression tests migrated from inline module.

use anydb_base::KeyRange;

#[test]
fn merge_li_joins_overlapping_and_adjacent_ranges() {
  let range_li = vec![
    KeyRange::new(b"m", b"p"),
    KeyRange::new(b"a", b"b"),
    KeyRange::new(b"b", b"d"),
    KeyRange::new(b"c", b"e"),
    KeyRange::new(b"x", b"x"),
  ];
  assert_eq!(
    KeyRange::merge_li(range_li),
    vec![KeyRange::new(b"a", b"e"), KeyRange::new(b"m", b"p")]
  );
}

#[test]
fn next_page_cursor_continues_after_short_page() {
  let range = KeyRange::new(b"pa", b"pz");
  let cursor = b"pa".to_vec();
  assert_eq!(
    range.next_page_cursor(&cursor, b"pa"),
    Some(b"pa\0".to_vec()),
    "a short non-empty page must still advance the cursor"
  );
  assert_eq!(
    range.next_page_cursor(&cursor, b"pz"),
    None,
    "the successor at the range end terminates the scan"
  );
}
