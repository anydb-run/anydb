//! r8k5a regressions: scope datum codec, adjacent scope boundaries and paging.

use anydb_base::KeyBound;
use anydb_tuple::{
  ID_LEN, SCOPE_UPPER_TAG, UINT_TAG, decode_scope_datum, encode_scope_datum, push_index_prefix,
  push_record_prefix, scope_index_range, scope_prefix_range, scope_range,
};

use super::TestResult;

const SCOPE_LEN: usize = 1 + ID_LEN;

fn short_bytes() -> Vec<Vec<u8>> {
  let mut out = vec![Vec::new()];
  let mut layer = vec![Vec::new()];
  for _ in 0..3 {
    layer = layer
      .into_iter()
      .flat_map(|prefix| {
        [0x00_u8, 0x01, 0xFE, 0xFF].map(move |byte| {
          let mut next = prefix.clone();
          next.push(byte);
          next
        })
      })
      .collect();
    out.extend(layer.iter().cloned());
  }
  out
}

fn boundary_scopes() -> Vec<u64> {
  vec![
    0,
    1,
    0xFF,
    0x100,
    0x0100_0000_0000_00FF,
    0x0100_0000_0000_0100,
    0xFFFF_FFFF_FFFF_FFFE,
    u64::MAX,
  ]
}

fn scope_end(scope_id: u64) -> Vec<u8> {
  if scope_id == u64::MAX {
    vec![SCOPE_UPPER_TAG]
  } else {
    encode_scope_datum(scope_id + 1).to_vec()
  }
}

#[test]
fn r8k5a_scope_datum_round_trip_and_malformed_rejection() -> TestResult {
  for scope_id in boundary_scopes() {
    let encoded = encode_scope_datum(scope_id);
    assert_eq!(encoded[0], UINT_TAG);
    assert_eq!(encoded.len(), SCOPE_LEN);
    assert_eq!(decode_scope_datum(&encoded), Some(scope_id));
  }

  assert_eq!(decode_scope_datum(&[]), None);
  assert_eq!(decode_scope_datum(&[UINT_TAG]), None);
  assert_eq!(decode_scope_datum(&[UINT_TAG; SCOPE_LEN - 1]), None);
  assert_eq!(decode_scope_datum(&[UINT_TAG; SCOPE_LEN + 1]), None);
  let mut wrong_tag = encode_scope_datum(7);
  wrong_tag[0] = SCOPE_UPPER_TAG;
  assert_eq!(decode_scope_datum(&wrong_tag), None);
  Ok(())
}

#[test]
fn r8k5a_scope_prefix_range_covers_short_tails_and_excludes_adjacent_scopes() -> TestResult {
  let tails = short_bytes();
  let scopes = boundary_scopes();
  for &scope in &scopes {
    let prefix = encode_scope_datum(scope);
    let range = scope_prefix_range(scope);
    let expected_end = scope_end(scope);
    assert_eq!(range.begin, KeyBound::Included(prefix.to_vec()));
    assert_eq!(range.end, KeyBound::Excluded(expected_end.clone()));
    assert!(!range.is_empty(), "scope={scope}");
    assert!(
      matches!(&range.end, KeyBound::Excluded(key) if !key.is_empty()),
      "scope={scope} must keep a non-empty exclusive end"
    );

    let row_range = scope_range(42, scope);
    let mut row_begin = Vec::new();
    push_record_prefix(&mut row_begin, 42);
    row_begin.extend_from_slice(&prefix);
    let mut row_end = Vec::new();
    push_record_prefix(&mut row_end, 42);
    row_end.extend_from_slice(&expected_end);
    assert_eq!(row_range.begin, KeyBound::Included(row_begin));
    assert_eq!(row_range.end, KeyBound::Excluded(row_end));

    let index_range = scope_index_range(42, 9, scope);
    let mut index_begin = Vec::new();
    push_index_prefix(&mut index_begin, 42, 9);
    index_begin.extend_from_slice(&prefix);
    let mut index_end = Vec::new();
    push_index_prefix(&mut index_end, 42, 9);
    index_end.extend_from_slice(&expected_end);
    assert_eq!(index_range.begin, KeyBound::Included(index_begin));
    assert_eq!(index_range.end, KeyBound::Excluded(index_end));

    for tail in &tails {
      let mut key = prefix.to_vec();
      key.extend_from_slice(tail);
      assert!(range.contains(&key), "scope={scope} tail={tail:?}");
      assert_eq!(
        decode_scope_datum(key.get(..SCOPE_LEN).expect("scope prefix")),
        Some(scope)
      );

      let mut row_key = Vec::new();
      push_record_prefix(&mut row_key, 42);
      row_key.extend_from_slice(&key);
      assert!(
        row_range.contains(&row_key),
        "row scope={scope} tail={tail:?}"
      );

      let mut index_key = Vec::new();
      push_index_prefix(&mut index_key, 42, 9);
      index_key.extend_from_slice(&key);
      assert!(
        index_range.contains(&index_key),
        "index scope={scope} tail={tail:?}"
      );

      if scope != u64::MAX {
        let mut next_key = encode_scope_datum(scope + 1).to_vec();
        next_key.extend_from_slice(tail);
        assert!(
          !range.contains(&next_key),
          "scope={scope} must not admit next scope tail={tail:?}"
        );
      }
    }

    assert!(!range.contains(&expected_end));
    if scope == u64::MAX {
      assert!(!range.contains(&[SCOPE_UPPER_TAG]));
      assert!(!range.contains(&[SCOPE_UPPER_TAG, 0x00]));
      for tail in &tails {
        let mut key = prefix.to_vec();
        key.extend_from_slice(tail);
        assert!(key.as_slice() < [SCOPE_UPPER_TAG].as_slice());
      }
    }
  }

  for window in scopes.windows(2) {
    let [left, right] = window else {
      continue;
    };
    if *right != left.wrapping_add(1) {
      continue;
    }
    let left_range = scope_prefix_range(*left);
    let right_range = scope_prefix_range(*right);
    assert_eq!(
      left_range.end.as_key(),
      right_range.begin.as_key(),
      "adjacent scopes {left} and {right} must meet exactly"
    );
    assert!(matches!(left_range.end, KeyBound::Excluded(_)));
    assert!(matches!(right_range.begin, KeyBound::Included(_)));
  }

  // The empty key is below every scope prefix and never enters a scope range.
  for &scope in &scopes {
    assert!(!scope_prefix_range(scope).contains(&[]));
  }
  Ok(())
}

#[test]
fn r8k5a_forward_and_reverse_scope_paging_has_no_gap_or_duplicate() -> TestResult {
  let scopes = [7_u64, 8, 0xFF, 0x100, u64::MAX];
  let tails: Vec<Vec<u8>> = vec![
    Vec::new(),
    vec![0x00],
    vec![0x00, 0x00],
    vec![0x00, 0x01],
    vec![0x01],
    vec![0x01, 0x00],
    vec![0xFF],
    vec![0xFF, 0x00],
    vec![0xFF, 0xFF],
  ];
  let mut keys = Vec::new();
  for &scope in &scopes {
    for tail in &tails {
      let mut key = encode_scope_datum(scope).to_vec();
      key.extend_from_slice(tail);
      keys.push(key);
    }
  }
  keys.sort();
  keys.dedup();

  let mut covered = Vec::new();
  for &scope in &scopes {
    let range = scope_prefix_range(scope);
    let scoped: Vec<Vec<u8>> = keys
      .iter()
      .filter(|key| range.contains(key))
      .cloned()
      .collect();
    assert_eq!(scoped.len(), tails.len(), "scope={scope}");
    covered.extend(scoped.clone());

    let page = 4;
    let mut forward = Vec::new();
    let mut begin = range.begin.clone();
    loop {
      let window = anydb_base::KeyRange::with_bound(begin.clone(), range.end.clone());
      let batch: Vec<Vec<u8>> = scoped
        .iter()
        .filter(|key| window.contains(key))
        .take(page)
        .cloned()
        .collect();
      let Some(last) = batch.last() else {
        break;
      };
      begin = KeyBound::Excluded(last.clone());
      forward.extend(batch);
    }
    assert_eq!(forward, scoped, "forward scope={scope}");

    let mut reverse = Vec::new();
    let mut end = range.end.clone();
    loop {
      let window = anydb_base::KeyRange::with_bound(range.begin.clone(), end.clone());
      let batch: Vec<Vec<u8>> = scoped
        .iter()
        .rev()
        .filter(|key| window.contains(key))
        .take(page)
        .cloned()
        .collect();
      let Some(first) = batch.last() else {
        break;
      };
      end = KeyBound::Excluded(first.clone());
      reverse.extend(batch);
    }
    reverse.reverse();
    assert_eq!(reverse, scoped, "reverse scope={scope}");
  }

  covered.sort();
  assert_eq!(covered, keys);
  Ok(())
}
