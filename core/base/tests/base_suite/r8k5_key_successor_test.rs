//! r8k5 regressions: shared strict prefix successor, in-place carry and paging.

use anydb_base::{KeyBound, KeyRange, next_key, prefix_end_or_empty, strinc, strinc_in_place};

fn small_keys() -> Vec<Vec<u8>> {
  let mut key_li = vec![Vec::new()];
  let mut layer = vec![Vec::new()];
  for _ in 0..3 {
    layer = layer
      .into_iter()
      .flat_map(|prefix| {
        [0x00_u8, 0x01, 0xfe, 0xff].map(move |byte| {
          let mut next = prefix.clone();
          next.push(byte);
          next
        })
      })
      .collect();
    key_li.extend(layer.iter().cloned());
  }
  key_li
}

#[test]
fn r8k5_exhaustive_prefix_coverage_matches_starts_with() {
  let key_li = small_keys();
  for prefix in &key_li {
    let range = KeyRange::prefix_range(prefix);
    let expected_end = strinc(prefix);
    assert_eq!(
      range.end,
      expected_end
        .clone()
        .map_or(KeyBound::Unbounded, KeyBound::Excluded),
      "prefix={prefix:?}"
    );
    assert_eq!(
      prefix_end_or_empty(prefix),
      expected_end.clone().unwrap_or_default(),
      "prefix={prefix:?}"
    );
    for key in &key_li {
      assert_eq!(
        range.contains(key),
        key.starts_with(prefix),
        "prefix={prefix:?} key={key:?}"
      );
    }
  }
}

#[test]
fn r8k5_in_place_successor_matches_borrowed_without_allocation() {
  for prefix in small_keys() {
    let expected = strinc(&prefix);
    let mut in_place = prefix.clone();
    let capacity = in_place.capacity();
    let changed = strinc_in_place(&mut in_place);
    assert_eq!(changed, expected.is_some(), "prefix={prefix:?}");
    assert_eq!(
      in_place,
      expected.unwrap_or_else(|| prefix.clone()),
      "prefix={prefix:?}"
    );
    assert_eq!(in_place.capacity(), capacity, "prefix={prefix:?}");
  }

  let mut reserved = Vec::with_capacity(32);
  reserved.extend_from_slice(&[0x61, 0xff, 0xff]);
  assert!(strinc_in_place(&mut reserved));
  assert_eq!(reserved, vec![0x62]);
  assert_eq!(reserved.capacity(), 32);
}

#[test]
fn r8k5_single_key_successor_pages_without_gaps_or_duplicates() {
  let key_li: Vec<Vec<u8>> = vec![
    b"a".to_vec(),
    b"a\0".to_vec(),
    b"a\0\0".to_vec(),
    b"a\0b".to_vec(),
    b"a1".to_vec(),
    b"b".to_vec(),
    b"b\0".to_vec(),
  ];
  let prefix = b"a".as_slice();
  let end = strinc(prefix).expect("prefix successor");
  assert_eq!(end, b"b".to_vec());
  assert_eq!(next_key(b"a"), b"a\0".to_vec());
  assert!(next_key(b"a") > b"a".to_vec());

  let in_prefix: Vec<Vec<u8>> = key_li
    .iter()
    .filter(|key| key.starts_with(prefix))
    .cloned()
    .collect();
  assert_eq!(in_prefix[0], b"a".to_vec());
  assert_eq!(in_prefix[1], b"a\0".to_vec());

  // Resuming after page key `a` must include the longer key `a\0`.
  let resume = next_key(prefix);
  assert_eq!(resume, b"a\0".to_vec());
  assert_eq!(
    in_prefix
      .iter()
      .find(|key| key.as_slice() >= resume.as_slice()),
    Some(&b"a\0".to_vec())
  );

  // Leaving the prefix starts at the strict prefix successor `b`.
  assert_eq!(
    key_li
      .iter()
      .find(|key| key.as_slice() >= end.as_slice())
      .map(Vec::as_slice),
    Some(b"b".as_slice())
  );

  let mut forward = Vec::new();
  let mut cursor = Some(prefix.to_vec());
  while let Some(start) = cursor {
    let page: Vec<Vec<u8>> = in_prefix
      .iter()
      .filter(|key| key.as_slice() >= start.as_slice())
      .take(2)
      .cloned()
      .collect();
    let Some(last) = page.last() else {
      break;
    };
    cursor = Some(next_key(last));
    forward.extend(page);
  }
  assert_eq!(forward, in_prefix);

  let mut backward = Vec::new();
  let mut end_cursor = end;
  loop {
    let page: Vec<Vec<u8>> = in_prefix
      .iter()
      .rev()
      .filter(|key| key.as_slice() < end_cursor.as_slice())
      .take(2)
      .cloned()
      .collect();
    let Some(first) = page.last() else {
      break;
    };
    end_cursor = first.clone();
    backward.extend(page);
  }
  let expected_reverse: Vec<Vec<u8>> = in_prefix.iter().rev().cloned().collect();
  assert_eq!(backward, expected_reverse);
}
