use std::collections::BTreeMap;

use arena_btree::ArenaBTree;

struct Rng(u64);

impl Rng {
  fn next_u64(&mut self) -> u64 {
    let mut x = self.0;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    self.0 = x;
    x
  }
}

fn must_insert(tree: &mut ArenaBTree, key: &[u8], val: Option<&[u8]>) {
  assert_eq!(
    tree.try_insert(key, val),
    Ok(()),
    "unexpected try_insert failure for key {key:?}"
  );
}

fn collect_owned<'a>(
  it: impl Iterator<Item = (&'a [u8], Option<&'a [u8]>)>,
) -> Vec<(Vec<u8>, Option<Vec<u8>>)> {
  it.map(|(k, v)| (k.to_vec(), v.map(<[u8]>::to_vec)))
    .collect()
}

fn oracle_range(
  oracle: &BTreeMap<Vec<u8>, Option<Vec<u8>>>,
  start: &[u8],
  end: &[u8],
  reverse: bool,
) -> Vec<(Vec<u8>, Option<Vec<u8>>)> {
  let mut rows: Vec<(Vec<u8>, Option<Vec<u8>>)> = oracle
    .iter()
    .filter(|(k, _)| k.as_slice() >= start && (end.is_empty() || k.as_slice() < end))
    .map(|(k, v)| (k.clone(), v.clone()))
    .collect();
  if reverse {
    rows.reverse();
  }
  rows
}

#[test]
fn empty_table_behavior() {
  let empty = ArenaBTree::new();
  assert!(empty.is_empty());
  assert_eq!(empty.len(), 0);
  assert_eq!(empty.dead_bytes(), 0);
  assert_eq!(empty.get(b""), None);
  assert_eq!(empty.get(b"alpha"), None);

  let mut it = empty.iter();
  assert_eq!(it.next(), None);
  assert_eq!(it.next(), None);

  for reverse in [false, true] {
    let mut r1 = empty.range_iter(b"", b"", reverse);
    assert_eq!(r1.next(), None);
    let mut r2 = empty.range_iter(b"a", b"z", reverse);
    assert_eq!(r2.next(), None);
    let mut r3 = empty.range_iter(b"z", b"a", reverse);
    assert_eq!(r3.next(), None);
  }

  let mut prealloc = ArenaBTree::with_capacity(256);
  assert!(prealloc.is_empty());
  assert_eq!(prealloc.len(), 0);
  assert!(prealloc.memory_bytes() >= 256);
  prealloc.compact();
  assert_eq!(prealloc.dead_bytes(), 0);

  let def = ArenaBTree::default();
  assert!(def.is_empty());
}

#[test]
fn empty_key_and_empty_value() {
  let mut tree = ArenaBTree::new();
  must_insert(&mut tree, b"", Some(b""));
  assert!(!tree.is_empty());
  assert_eq!(tree.len(), 1);
  assert_eq!(tree.dead_bytes(), 0);
  assert_eq!(tree.get(b""), Some(Some(b"".as_slice())));
  assert_eq!(tree.get(b"a"), None);

  let expected = vec![(Vec::new(), Some(Vec::new()))];
  assert_eq!(collect_owned(tree.iter()), expected);
  assert_eq!(collect_owned(tree.range_iter(b"", b"", false)), expected);
  assert_eq!(collect_owned(tree.range_iter(b"", b"", true)), expected);
  assert_eq!(collect_owned(tree.range_iter(b"", b"a", false)), expected);
  assert_eq!(collect_owned(tree.range_iter(b"", b"a", true)), expected);
  assert!(collect_owned(tree.range_iter(b"a", b"", false)).is_empty());
  assert!(collect_owned(tree.range_iter(b"a", b"", true)).is_empty());
}

#[test]
fn shared_prefix_keys_and_leaf_splits() {
  let mut tree = ArenaBTree::new();
  let mut oracle = BTreeMap::new();

  // Insert 600 keys in scrambled order to trigger multiple leaf splits across shared prefixes.
  let mut order: Vec<usize> = (0..600).collect();
  let mut rng = Rng(0x517c_c1b7_2722_0a95);
  for i in (1..order.len()).rev() {
    let j = (rng.next_u64() as usize) % (i + 1);
    order.swap(i, j);
  }

  for idx in order {
    let tenant = idx / 100;
    let key =
      format!("org/region-us-east-1/tenant-{tenant:04}/bucket-prod/item-{idx:05}").into_bytes();
    let val = format!("v-{idx}").into_bytes();
    must_insert(&mut tree, &key, Some(&val));
    oracle.insert(key, Some(val));
  }

  assert_eq!(tree.len(), 600);
  assert_eq!(tree.dead_bytes(), 0);
  for (k, v) in &oracle {
    assert_eq!(tree.get(k), Some(v.as_deref()));
  }

  // Probe keys shorter than and diverging within the leaf prefix.
  assert_eq!(tree.get(b"org/"), None);
  assert_eq!(tree.get(b"org/region-us-east-0/tenant-0000"), None);
  assert_eq!(tree.get(b"org/region-us-east-2/tenant-0000"), None);
  assert_eq!(
    tree.get(b"org/region-us-east-1/tenant-0003/bucket-prod"),
    None
  );

  let expected_all: Vec<(Vec<u8>, Option<Vec<u8>>)> =
    oracle.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
  assert_eq!(collect_owned(tree.iter()), expected_all);
}

#[test]
fn shared_prefix_exceeding_u16_max() {
  let mut tree = ArenaBTree::new();
  let mut k1 = vec![b'p'; 70_000];
  k1.push(b'a');
  let mut k2 = vec![b'p'; 70_000];
  k2.push(b'c');
  let mut probe_mid = vec![b'p'; 70_000];
  probe_mid.push(b'b');

  must_insert(&mut tree, &k1, Some(b"left"));
  must_insert(&mut tree, &k2, Some(b"right"));

  assert_eq!(tree.get(&k1), Some(Some(b"left".as_slice())));
  assert_eq!(tree.get(&k2), Some(Some(b"right".as_slice())));
  assert_eq!(tree.get(&probe_mid), None);
  assert_eq!(tree.get(&k1[..1024]), None);
}

#[test]
fn tombstones_and_dead_bytes_accounting() {
  let mut tree = ArenaBTree::new();

  // Direct tombstone insert leaves zero dead bytes.
  must_insert(&mut tree, b"k1", None);
  assert_eq!(tree.len(), 1);
  assert_eq!(tree.dead_bytes(), 0);
  assert_eq!(tree.get(b"k1"), Some(None));

  // Live insert then tombstone overwrite records the retired value length as dead bytes.
  must_insert(&mut tree, b"k2", Some(b"live-value"));
  assert_eq!(tree.len(), 2);
  assert_eq!(tree.dead_bytes(), 0);

  must_insert(&mut tree, b"k2", None);
  assert_eq!(tree.len(), 2);
  assert_eq!(tree.dead_bytes(), b"live-value".len());
  assert_eq!(tree.get(b"k2"), Some(None));

  // Repeated tombstone overwrite does not allocate arena capacity or add dead bytes.
  let mem_before = tree.memory_bytes();
  for _ in 0..512 {
    must_insert(&mut tree, b"k2", None);
  }
  assert_eq!(tree.memory_bytes(), mem_before);
  assert_eq!(tree.dead_bytes(), b"live-value".len());

  // Revive tombstone with a new value, then compact to reclaim dead bytes.
  must_insert(&mut tree, b"k2", Some(b"revived"));
  assert_eq!(tree.len(), 2);
  assert_eq!(tree.get(b"k2"), Some(Some(b"revived".as_slice())));
  assert_eq!(tree.dead_bytes(), b"live-value".len());

  tree.compact();
  assert_eq!(tree.dead_bytes(), 0);
  assert_eq!(
    collect_owned(tree.iter()),
    vec![
      (b"k1".to_vec(), None),
      (b"k2".to_vec(), Some(b"revived".to_vec())),
    ]
  );
}

#[test]
fn inplace_shorter_and_equal_value_overwrite() {
  let mut tree = ArenaBTree::with_capacity(8192);
  must_insert(&mut tree, b"a", Some(b"neighbor-a"));
  must_insert(&mut tree, b"m", Some(&[b'x'; 512]));
  must_insert(&mut tree, b"z", Some(b"neighbor-z"));

  let initial_mem = tree.memory_bytes();
  assert_eq!(tree.dead_bytes(), 0);

  // Repeating equal-length overwrites reuses the slot without growing the arena or dead bytes.
  for step in 0..5_000_u32 {
    let byte = (step % 250) as u8;
    let buf = [byte; 512];
    must_insert(&mut tree, b"m", Some(&buf));
  }
  assert_eq!(tree.memory_bytes(), initial_mem);
  assert_eq!(tree.dead_bytes(), 0);

  // Shorter overwrite stays in place, preserves neighbors, and accounts the unused tail as dead.
  must_insert(&mut tree, b"m", Some(b"short"));
  assert_eq!(tree.memory_bytes(), initial_mem);
  assert_eq!(tree.dead_bytes(), 512 - 5);
  assert_eq!(tree.get(b"a"), Some(Some(b"neighbor-a".as_slice())));
  assert_eq!(tree.get(b"m"), Some(Some(b"short".as_slice())));
  assert_eq!(tree.get(b"z"), Some(Some(b"neighbor-z".as_slice())));

  // Growing beyond the shortened current slot allocates a new arena slice and retires 5 bytes.
  must_insert(&mut tree, b"m", Some(&[b'y'; 128]));
  assert_eq!(tree.get(b"m"), Some(Some([b'y'; 128].as_slice())));
  assert_eq!(tree.dead_bytes(), 512);
  assert_eq!(tree.len(), 3);
}

#[test]
fn forward_and_reverse_range_scan_boundaries() {
  let mut tree = ArenaBTree::new();
  let mut oracle = BTreeMap::new();

  // Populate 400 even-numbered keys across 4 leaves.
  for i in (0..400).rev() {
    let k = format!("k/{:04}", i * 2).into_bytes();
    let v = if i % 7 == 0 {
      None
    } else {
      Some(format!("v/{i}").into_bytes())
    };
    must_insert(&mut tree, &k, v.as_deref());
    oracle.insert(k, v);
  }

  let bounds: &[(&[u8], &[u8])] = &[
    (b"", b""),
    (b"", b"k/0000"),
    (b"", b"k/0001"),
    (b"", b"k/0010"),
    (b"", b"k/9999"),
    (b"k/0000", b"k/0000"),
    (b"k/0100", b"k/0050"),
    (b"k/0000", b"k/0002"),
    (b"k/0001", b"k/0003"),
    (b"k/0254", b"k/0512"),
    (b"k/0255", b"k/0513"),
    (b"k/0256", b""),
    (b"k/0798", b""),
    (b"k/0799", b""),
    (b"k/9999", b""),
  ];

  for &(start, end) in bounds {
    for reverse in [false, true] {
      let actual = collect_owned(tree.range_iter(start, end, reverse));
      let expected = oracle_range(&oracle, start, end, reverse);
      assert_eq!(
        actual, expected,
        "range mismatch for start={start:?} end={end:?} reverse={reverse}"
      );
    }
  }

  // Verify fused behavior after exhaustion.
  let mut it = tree.range_iter(b"k/0796", b"k/0800", false);
  assert!(it.next().is_some());
  assert!(it.next().is_some());
  assert_eq!(it.next(), None);
  assert_eq!(it.next(), None);
}

#[test]
fn multi_level_btree_splits_and_compaction() {
  let mut rng = Rng(0x243f_6a88_85a3_08d3);
  let mut tree = ArenaBTree::new();
  let mut oracle = BTreeMap::new();

  // 12,000 scrambled keys trigger >180 leaves and height >= 3 internal splits.
  let mut order: Vec<usize> = (0..12_000).collect();
  for i in (1..order.len()).rev() {
    let j = (rng.next_u64() as usize) % (i + 1);
    order.swap(i, j);
  }

  for idx in order {
    let k = format!("row/{idx:06}").into_bytes();
    let v = vec![b'a' + ((idx % 26) as u8); 16 + (idx % 32)];
    must_insert(&mut tree, &k, Some(&v));
    oracle.insert(k, Some(v));
  }
  assert_eq!(tree.len(), 12_000);

  // Overwrite 4,000 entries (growing, shrinking, and tombstoning) to accumulate dead bytes.
  for idx in (0..12_000).step_by(3) {
    let k = format!("row/{idx:06}").into_bytes();
    let v = if idx % 6 == 0 {
      None
    } else {
      Some(vec![b'Z'; 64])
    };
    must_insert(&mut tree, &k, v.as_deref());
    oracle.insert(k, v);
  }
  assert!(tree.dead_bytes() > 0);
  let mem_before_compact = tree.memory_bytes();

  // Clone before compact and ensure independent mutation keeps accurate accounting.
  let mut cloned = tree.clone();
  must_insert(&mut cloned, b"row/999999", Some(b"extra"));
  assert_eq!(cloned.len(), 12_001);
  assert_eq!(tree.len(), 12_000);

  tree.compact();
  assert_eq!(tree.dead_bytes(), 0);
  assert!(tree.memory_bytes() < mem_before_compact);

  // Insert post-compaction keys to verify the rebuilt B+tree splits cleanly.
  for idx in 12_000..12_500 {
    let k = format!("row/{idx:06}").into_bytes();
    let v = b"post-compact".to_vec();
    must_insert(&mut tree, &k, Some(&v));
    oracle.insert(k, Some(v));
  }

  let expected_all: Vec<(Vec<u8>, Option<Vec<u8>>)> =
    oracle.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
  assert_eq!(collect_owned(tree.iter()), expected_all);
  assert_eq!(
    collect_owned(tree.range_iter(b"row/003000", b"row/009500", true)),
    oracle_range(&oracle, b"row/003000", b"row/009500", true)
  );
}

#[test]
fn randomized_oracle_against_btreemap() {
  let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
  let mut tree = ArenaBTree::new();
  let mut oracle = BTreeMap::new();

  for step in 0..1500_usize {
    let key_len = ((rng.next_u64() as usize) % 24) + 1;
    let mut key = Vec::with_capacity(key_len + 4);
    key.extend_from_slice(b"pfx/");
    for _ in 0..key_len {
      key.push(b'a' + ((rng.next_u64() % 6) as u8));
    }

    let val = if step % 5 == 0 {
      None
    } else {
      let vlen = (rng.next_u64() as usize) % 64;
      Some(vec![b'0' + ((step % 10) as u8); vlen])
    };

    must_insert(&mut tree, &key, val.as_deref());
    oracle.insert(key, val);

    if step % 150 == 149 {
      assert_eq!(tree.len(), oracle.len());
      for (k, v) in &oracle {
        assert_eq!(tree.get(k), Some(v.as_deref()));
      }
    }
  }

  let expected_all: Vec<(Vec<u8>, Option<Vec<u8>>)> =
    oracle.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
  assert_eq!(collect_owned(tree.iter()), expected_all);
  assert_eq!(
    collect_owned(tree.range_iter(b"pfx/b", b"pfx/e", true)),
    oracle_range(&oracle, b"pfx/b", b"pfx/e", true)
  );
}

#[test]
fn cascading_non_root_internal_split_triggers_full_root_split_height_4() {
  let mut tree = ArenaBTree::with_capacity(2 * 1024 * 1024);

  // Insert 137,281 strided ascending keys (stride 64) so height == 3 with a full 64-sep root.
  let base_count = 137_281_u64;
  for i in 0..base_count {
    let key = (i * 64).to_be_bytes();
    let val = [(i & 0xff) as u8];
    must_insert(&mut tree, &key, Some(&val));
  }
  assert_eq!(tree.len(), base_count as usize);
  assert_eq!(tree.height(), 3);

  // Insert 2,520 keys inside the middle internal subtree [67_600 * 64 .. 67_640 * 64),
  // forcing that non-root internal node to split and cascade into the full root -> height 4.
  let mut burst_count = 0_usize;
  for base in 67_600_u64..67_640_u64 {
    for off in 1_u64..64_u64 {
      let key = (base * 64 + off).to_be_bytes();
      let val = [(off & 0xff) as u8];
      must_insert(&mut tree, &key, Some(&val));
      burst_count += 1;
    }
  }
  assert_eq!(tree.len(), base_count as usize + burst_count);
  assert!(tree.height() >= 4);

  // Verify point lookups across left, split-middle, and right subtrees.
  assert_eq!(
    tree.get(&0_u64.to_be_bytes()),
    Some(Some([0_u8].as_slice()))
  );
  assert_eq!(
    tree.get(&(67_615_u64 * 64 + 17).to_be_bytes()),
    Some(Some([17_u8].as_slice()))
  );
  assert_eq!(
    tree.get(&((base_count - 1) * 64).to_be_bytes()),
    Some(Some([((base_count - 1) & 0xff) as u8].as_slice()))
  );

  // Verify forward and reverse range scans across the middle split boundary remain strictly ordered.
  let start = (67_595_u64 * 64).to_be_bytes();
  let end = (67_645_u64 * 64).to_be_bytes();
  let fwd: Vec<u64> = tree
    .range_iter(&start, &end, false)
    .map(|(k, _)| {
      let Ok(arr) = <[u8; 8]>::try_from(k) else {
        return 0;
      };
      u64::from_be_bytes(arr)
    })
    .collect();
  let rev: Vec<u64> = tree
    .range_iter(&start, &end, true)
    .map(|(k, _)| {
      let Ok(arr) = <[u8; 8]>::try_from(k) else {
        return 0;
      };
      u64::from_be_bytes(arr)
    })
    .collect();

  let expected_range_len = 50 + burst_count;
  assert_eq!(fwd.len(), expected_range_len);
  assert!(fwd.windows(2).all(|w| w[0] < w[1]));
  let mut rev_reversed = rev;
  rev_reversed.reverse();
  assert_eq!(fwd, rev_reversed);
}
