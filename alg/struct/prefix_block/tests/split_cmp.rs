//! Regression tests for comparator-aware `prefix_block` encoding and lookups under
//! zero-escape 13-byte MVCC Split key ordering.

use core::{cmp::Ordering, error::Error};

use prefix_block::{Block, BlockBuilder, BlockRef, Error as BlockError};

type TestResult = Result<(), Box<dyn Error>>;

fn mvcc_split(k: &[u8]) -> usize {
  k.len().saturating_sub(13)
}

fn split_mvcc_cmp(a: &[u8], b: &[u8]) -> Ordering {
  let sa = mvcc_split(a);
  let sb = mvcc_split(b);
  a[..sa].cmp(&b[..sb]).then_with(|| a[sa..].cmp(&b[sb..]))
}

fn mvcc_key(user_key: &[u8], ts: u64) -> Vec<u8> {
  let mut out = Vec::with_capacity(user_key.len() + 13);
  out.extend_from_slice(user_key);
  out.extend_from_slice(&(!ts).to_be_bytes());
  out.extend_from_slice(&(!0_u32).to_be_bytes());
  out.push(0x01);
  out
}

#[test]
fn split_cmp_handles_prefix_keys_a_and_ab_across_restarts() -> TestResult {
  let mut builder = BlockBuilder::with_restart_interval(4);
  let mut expected: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();

  // Mix `b"a"`, `b"a\x00"`, `b"a\x00\x01"`, and `b"ab"` across >16 entries (4+ restart groups).
  for ver in (10_u64..=16).rev() {
    let k = mvcc_key(b"a", ver);
    let v = format!("a@{ver}").into_bytes();
    builder.push_with_cmp(&k, &v, split_mvcc_cmp)?;
    expected.push((k, v));
  }
  for ver in (10_u64..=15).rev() {
    let k = mvcc_key(b"a\x00", ver);
    let v = format!("a0@{ver}").into_bytes();
    builder.push_with_cmp(&k, &v, split_mvcc_cmp)?;
    expected.push((k, v));
  }
  for ver in (12_u64..=14).rev() {
    let k = mvcc_key(b"a\x00\x01", ver);
    let v = format!("a01@{ver}").into_bytes();
    builder.push_with_cmp(&k, &v, split_mvcc_cmp)?;
    expected.push((k, v));
  }
  for ver in (10_u64..=15).rev() {
    let k = mvcc_key(b"ab", ver);
    let v = format!("ab@{ver}").into_bytes();
    builder.push_with_cmp(&k, &v, split_mvcc_cmp)?;
    expected.push((k, v));
  }

  // Pushing an out-of-order or equal key under Split comparator must fail with `NotSorted`.
  assert!(matches!(
    builder.push_with_cmp(&mvcc_key(b"a", 99), b"bad", split_mvcc_cmp),
    Err(BlockError::NotSorted)
  ));
  assert!(matches!(
    builder.push_with_cmp(&mvcc_key(b"ab", 10), b"dup", split_mvcc_cmp),
    Err(BlockError::NotSorted)
  ));

  let raw = builder.finish().expect("valid restart layout");
  let block = Block::from_bytes(raw.clone().into_boxed_slice())?;
  let view = BlockRef::from_bytes(&raw)?;

  for (k, v) in &expected {
    assert_eq!(block.get_with_cmp(k, split_mvcc_cmp), Some(v.as_slice()));
    assert_eq!(view.get_with_cmp(k, split_mvcc_cmp), Some(v.as_slice()));
    let mut cur = block.seek_with_cmp(k, split_mvcc_cmp);
    assert!(cur.valid());
    assert_eq!(cur.key(), Some(k.as_slice()));
    assert_eq!(cur.val(), Some(v.as_slice()));
    assert!(cur.advance() || k == &expected[expected.len() - 1].0);
  }

  // Seek just past `b"a"` must land on `b"a\x00@15"` via `lower_bound_with_cmp` and `seek_with_cmp`.
  let after_a = mvcc_key(b"a", 0);
  let first_a0 = &expected[7];
  assert_eq!(
    view.lower_bound_with_cmp(&after_a, split_mvcc_cmp),
    Some(first_a0.1.as_slice())
  );
  let cur_after_a = view.seek_with_cmp(&after_a, split_mvcc_cmp);
  assert_eq!(cur_after_a.key(), Some(first_a0.0.as_slice()));

  // Seek before first key lands on first entry; seek past last key yields None/invalid.
  let before_first = mvcc_key(b"", 1);
  assert_eq!(view.get_with_cmp(&before_first, split_mvcc_cmp), None);
  assert_eq!(
    view.lower_bound_with_cmp(&before_first, split_mvcc_cmp),
    Some(expected[0].1.as_slice())
  );
  assert_eq!(
    view.seek_with_cmp(&before_first, split_mvcc_cmp).key(),
    Some(expected[0].0.as_slice())
  );
  let after_last = mvcc_key(b"ac", 1);
  assert_eq!(view.get_with_cmp(&after_last, split_mvcc_cmp), None);
  assert_eq!(view.lower_bound_with_cmp(&after_last, split_mvcc_cmp), None);
  assert!(!view.seek_with_cmp(&after_last, split_mvcc_cmp).valid());

  // Gap between restart groups (group 3 tail `expected[15]` -> group 4 head `expected[16]`).
  let gap_between_groups = mvcc_key(b"a\x01", 10);
  assert_eq!(view.get_with_cmp(&gap_between_groups, split_mvcc_cmp), None);
  assert_eq!(
    view.lower_bound_with_cmp(&gap_between_groups, split_mvcc_cmp),
    Some(expected[16].1.as_slice())
  );
  Ok(())
}

#[test]
fn split_cmp_handles_long_keys_stack_to_heap_empty_user_and_short_keys() -> TestResult {
  // Exercise `< 13B` boundary keys, empty user key (13B), `<= 128B` -> `> 128B` mid-group
  // stack-to-heap growth, and `> 128B` restart group heads (`on_heap == true`).
  let mut builder = BlockBuilder::with_restart_interval(4);
  let short_a = b"short".to_vec();
  let short_b = b"short-2".to_vec();
  let empty_user_old = mvcc_key(b"", 20);
  let empty_user_new = mvcc_key(b"", 10);

  let mut pfx_100 = vec![b'x'; 100];
  let k_stack = mvcc_key(&pfx_100, 10); // 113B (fits 128B stack buffer)
  pfx_100.extend_from_slice(&[b'y'; 40]);
  let k_grow = mvcc_key(&pfx_100, 10); // 153B (crosses <=128B -> >128B mid-group)
  pfx_100.push(b'z');
  let k_grow_next = mvcc_key(&pfx_100, 10); // 154B (continues on_heap == true)
  let long_head_1 = mvcc_key(&[b'z'; 160], 20); // 173B (new restart group head > 128B)
  let long_head_2 = mvcc_key(&[b'z'; 160], 10); // 173B (follows on_heap restart head)

  let entries: Vec<(Vec<u8>, &'static [u8])> = vec![
    (short_a.clone(), b"v-short-a"),
    (short_b.clone(), b"v-short-b"),
    (empty_user_old.clone(), b"v-empty-20"),
    (empty_user_new.clone(), b"v-empty-10"),
    (k_stack.clone(), b"v-stack"),
    (k_grow.clone(), b"v-grow"),
    (k_grow_next.clone(), b"v-grow-next"),
    (long_head_1.clone(), b"v-long-head-1"),
    (long_head_2.clone(), b"v-long-head-2"),
  ];
  for (k, v) in &entries {
    builder.push_with_cmp(k, v, split_mvcc_cmp)?;
  }
  let raw = builder.finish().expect("valid restart layout");
  let view = BlockRef::from_bytes(&raw)?;

  for (k, v) in &entries {
    assert_eq!(view.get_with_cmp(k, split_mvcc_cmp), Some(*v));
    assert_eq!(view.lower_bound_with_cmp(k, split_mvcc_cmp), Some(*v));
    let cur = view.seek_with_cmp(k, split_mvcc_cmp);
    assert_eq!(cur.key(), Some(k.as_slice()));
    assert_eq!(cur.val(), Some(*v));
  }

  // Probe between `k_stack` and `k_grow` and between `long_head_1` and `long_head_2`.
  let mid_grow = mvcc_key(&[b'x'; 118], 10);
  assert_eq!(view.get_with_cmp(&mid_grow, split_mvcc_cmp), None);
  assert_eq!(
    view.lower_bound_with_cmp(&mid_grow, split_mvcc_cmp),
    Some(b"v-grow".as_slice())
  );
  let between_long = mvcc_key(&[b'z'; 160], 15);
  assert_eq!(
    view.lower_bound_with_cmp(&between_long, split_mvcc_cmp),
    Some(b"v-long-head-2".as_slice())
  );
  Ok(())
}

#[test]
fn split_cmp_restart_interval_one_step_limit_zero() -> TestResult {
  let mut builder = BlockBuilder::with_restart_interval(1);
  let k0 = mvcc_key(b"", 10);
  let k1 = mvcc_key(&[b'k'; 150], 20);
  let k2 = mvcc_key(&[b'k'; 150], 10);
  for (k, v) in [(&k0, b"v0"), (&k1, b"v1"), (&k2, b"v2")] {
    builder.push_with_cmp(k, v, split_mvcc_cmp)?;
  }
  let raw = builder.finish().expect("valid restart layout");
  let view = BlockRef::from_bytes(&raw)?;

  assert_eq!(
    view.get_with_cmp(&k0, split_mvcc_cmp),
    Some(b"v0".as_slice())
  );
  assert_eq!(
    view.get_with_cmp(&k1, split_mvcc_cmp),
    Some(b"v1".as_slice())
  );
  assert_eq!(
    view.get_with_cmp(&k2, split_mvcc_cmp),
    Some(b"v2".as_slice())
  );

  let gap = mvcc_key(&[b'k'; 150], 15);
  assert_eq!(view.get_with_cmp(&gap, split_mvcc_cmp), None);
  assert_eq!(
    view.lower_bound_with_cmp(&gap, split_mvcc_cmp),
    Some(b"v2".as_slice())
  );

  let after = mvcc_key(&[b'k'; 150], 1);
  assert_eq!(view.get_with_cmp(&after, split_mvcc_cmp), None);
  assert_eq!(view.lower_bound_with_cmp(&after, split_mvcc_cmp), None);
  Ok(())
}
