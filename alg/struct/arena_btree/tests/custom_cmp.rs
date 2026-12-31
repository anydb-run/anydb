use core::cmp::Ordering;
use std::collections::BTreeMap;

use arena_btree::{ArenaBTree, ArenaErr, ByteCmp, KeyCmp};

const MVCC_TRAILER_LEN: usize = 13;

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

/// MVCC-style comparator: splits `len >= 13` into `(user_key, 13B trailer)` and treats
/// `< 13` short keys as `(b"", key)`, matching `FilterKeyDomain::UserKeyPrefix`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct UserKeyPrefixCmp;

impl UserKeyPrefixCmp {
  fn split(key: &[u8]) -> (&[u8], &[u8]) {
    let at = key.len().saturating_sub(MVCC_TRAILER_LEN);
    (&key[..at], &key[at..])
  }
}

impl KeyCmp for UserKeyPrefixCmp {
  fn cmp_keys(&self, a: &[u8], b: &[u8]) -> Ordering {
    let (ua, ta) = Self::split(a);
    let (ub, tb) = Self::split(b);
    ua.cmp(ub).then_with(|| ta.cmp(tb))
  }
}

#[derive(Clone, Eq, PartialEq, Debug)]
struct MvccKey(Vec<u8>);

impl Ord for MvccKey {
  fn cmp(&self, other: &Self) -> Ordering {
    UserKeyPrefixCmp.cmp_keys(&self.0, &other.0)
  }
}

impl PartialOrd for MvccKey {
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

/// Descending byte comparator where `b""` is the largest key rather than the smallest.
#[derive(Debug, Clone, Copy, Default)]
struct DescByteCmp;

impl KeyCmp for DescByteCmp {
  fn cmp_keys(&self, a: &[u8], b: &[u8]) -> Ordering {
    b.cmp(a)
  }
}

fn mvcc_key(user_key: &[u8], fill: u8, seq: u8) -> Vec<u8> {
  let mut out = Vec::with_capacity(user_key.len() + MVCC_TRAILER_LEN);
  out.extend_from_slice(user_key);
  out.extend_from_slice(&[fill; MVCC_TRAILER_LEN - 1]);
  out.push(seq);
  out
}

fn must_insert<C: KeyCmp>(tree: &mut ArenaBTree<C>, key: &[u8], val: Option<&[u8]>) {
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
  oracle: &BTreeMap<MvccKey, Option<Vec<u8>>>,
  start: &[u8],
  end: &[u8],
  reverse: bool,
) -> Vec<(Vec<u8>, Option<Vec<u8>>)> {
  let mut rows: Vec<(Vec<u8>, Option<Vec<u8>>)> = oracle
    .iter()
    .filter(|(k, _)| {
      UserKeyPrefixCmp.cmp_keys(&k.0, start) != Ordering::Less
        && (end.is_empty() || UserKeyPrefixCmp.cmp_keys(&k.0, end) == Ordering::Less)
    })
    .map(|(k, v)| (k.0.clone(), v.clone()))
    .collect();
  if reverse {
    rows.reverse();
  }
  rows
}

#[test]
fn counterexample_user_key_order_and_no_lcp_shortcut() {
  assert!(ByteCmp.use_lcp());
  assert!(!UserKeyPrefixCmp.use_lcp());

  // Core counterexample: user_key "a" + [0xff; 13] sorts BEFORE "a\0" + [0x00; 13],
  // opposite of raw byte ordering (`0xff > 0x00` at index 1).
  let k_a_ff = mvcc_key(b"a", 0xff, 0xff);
  let k_a0_00 = mvcc_key(b"a\0", 0x00, 0x00);
  assert_eq!(ByteCmp.cmp_keys(&k_a_ff, &k_a0_00), Ordering::Greater);
  assert_eq!(UserKeyPrefixCmp.cmp_keys(&k_a_ff, &k_a0_00), Ordering::Less);

  // LCP-trap pair: `k_a_00` and `k_a0_00` share a 14-byte raw prefix (`b"a" + [0x00; 13]`),
  // while `k_a_01` diverges at byte 13 (`0x01 > 0x00`) yet lies strictly between them.
  let k_a_00 = mvcc_key(b"a", 0x00, 0x00);
  let k_a_01 = mvcc_key(b"a", 0x00, 0x01);
  let k_a_02 = mvcc_key(b"a", 0x00, 0x02);

  // Short keys (< 13B) mix with >= 13B keys: `b"z"` has empty user_key so it precedes `b"a"`.
  let k_empty = Vec::new();
  let k_short_a = b"a".to_vec();
  let k_short_z = b"z".to_vec();
  let k_short_12 = vec![0xff; 12];
  let k_b_00 = mvcc_key(b"b", 0x00, 0x00);

  let mut tree = ArenaBTree::with_cmp(UserKeyPrefixCmp);
  assert_eq!(tree.cmp(), &UserKeyPrefixCmp);
  let mut oracle = BTreeMap::new();

  // Insert in descending MVCC order to exercise slot-0 insertions and binary search without LCP.
  let entries: Vec<(Vec<u8>, Option<&[u8]>)> = vec![
    (k_b_00.clone(), Some(b"b00")),
    (k_a0_00.clone(), Some(b"a0_00")),
    (k_a_ff.clone(), Some(b"aff")),
    (k_a_01.clone(), Some(b"a01")),
    (k_a_00.clone(), Some(b"a00")),
    (k_short_12.clone(), Some(b"s12")),
    (k_short_z.clone(), Some(b"sz")),
    (k_short_a.clone(), Some(b"sa")),
    (k_empty.clone(), Some(b"empty")),
  ];

  for (k, v) in &entries {
    must_insert(&mut tree, k, *v);
    oracle.insert(MvccKey(k.clone()), v.map(<[u8]>::to_vec));
  }

  for (k, v) in &entries {
    assert_eq!(tree.get(k), Some(*v));
  }
  assert_eq!(tree.get(&k_a_02), None);
  assert_eq!(tree.get(b"ab"), None);
  assert_eq!(tree.get(&mvcc_key(b"a\0", 0x00, 0x01)), None);

  let expected_all: Vec<(Vec<u8>, Option<Vec<u8>>)> = oracle
    .iter()
    .map(|(k, v)| (k.0.clone(), v.clone()))
    .collect();
  assert_eq!(collect_owned(tree.iter()), expected_all);

  // Verify range scans where byte order and MVCC order disagree on `[start, end)`.
  // Under raw bytes `k_a_ff > k_a0_00`, but under UserKeyPrefixCmp `[k_a_ff, k_a0_00)` is non-empty.
  assert_eq!(
    collect_owned(tree.range_iter(&k_a_ff, &k_a0_00, false)),
    oracle_range(&oracle, &k_a_ff, &k_a0_00, false)
  );
  assert_eq!(
    collect_owned(tree.range_iter(&k_a_ff, &k_a0_00, true)),
    oracle_range(&oracle, &k_a_ff, &k_a0_00, true)
  );
  // Inverted bounds under UserKeyPrefixCmp must yield empty (`k_a0_00 > k_a_ff`).
  assert!(collect_owned(tree.range_iter(&k_a0_00, &k_a_ff, false)).is_empty());
  assert!(collect_owned(tree.range_iter(&k_a0_00, &k_a_ff, true)).is_empty());

  // Short-to-long range scan across the `< 13` / `>= 13` boundary.
  assert_eq!(
    collect_owned(tree.range_iter(&k_short_z, &k_a_02, false)),
    oracle_range(&oracle, &k_short_z, &k_a_02, false)
  );
  assert_eq!(
    collect_owned(tree.range_iter(&k_short_z, &k_a_02, true)),
    oracle_range(&oracle, &k_short_z, &k_a_02, true)
  );

  // Overwrite, tombstone, and compact preserve MVCC order.
  must_insert(&mut tree, &k_a_01, None);
  oracle.insert(MvccKey(k_a_01.clone()), None);
  must_insert(&mut tree, &k_a_ff, Some(b"aff2"));
  oracle.insert(MvccKey(k_a_ff.clone()), Some(b"aff2".to_vec()));
  assert!(tree.dead_bytes() > 0);

  tree.compact();
  assert_eq!(tree.dead_bytes(), 0);
  let expected_after: Vec<(Vec<u8>, Option<Vec<u8>>)> = oracle
    .iter()
    .map(|(k, v)| (k.0.clone(), v.clone()))
    .collect();
  assert_eq!(collect_owned(tree.iter()), expected_after);
  assert_eq!(tree.get(&k_a_01), Some(None));
  assert_eq!(tree.get(&k_a_ff), Some(Some(b"aff2".as_slice())));
}

#[test]
fn mvcc_multi_level_splits_overwrites_tombstones_clone_and_compact() {
  let mut rng = Rng(0x243f_6a88_85a3_08d3);
  let mut tree = ArenaBTree::with_cmp_and_capacity(UserKeyPrefixCmp, 64 * 1024);
  let mut oracle = BTreeMap::new();

  // 8,600 MVCC keys trigger >65 leaves and height >= 3 internal splits.
  let mut keys = Vec::with_capacity(8_600);
  for i in 0..8_600_usize {
    let k = if i < 200 {
      // Short keys (< 13 bytes) mixed with full MVCC keys.
      let len = (i % 12) + 1;
      vec![b'a' + ((i % 26) as u8); len]
    } else {
      let group = (i - 200) / 8;
      let ver = ((i - 200) % 8) as u8;
      let mut ukey = format!("u/{group:04}").into_bytes();
      if group % 5 == 0 {
        ukey.push(0x00);
      }
      mvcc_key(&ukey, 0xff - ver, ver)
    };
    keys.push(k);
  }

  for i in (1..keys.len()).rev() {
    let j = (rng.next_u64() as usize) % (i + 1);
    keys.swap(i, j);
  }

  for (step, k) in keys.iter().enumerate() {
    let val = if step % 9 == 0 {
      None
    } else {
      Some(vec![b'v'; 8 + (step % 24)])
    };
    must_insert(&mut tree, k, val.as_deref());
    oracle.insert(MvccKey(k.clone()), val);
  }

  assert_eq!(tree.len(), oracle.len());
  assert!(tree.height() >= 3);

  // Overwrite a subset with shorter, longer, and tombstone values to create dead bytes.
  for (step, k) in keys.iter().step_by(4).enumerate() {
    let val = match step % 3 {
      0 => None,
      1 => Some(b"tiny".to_vec()),
      _ => Some(vec![b'W'; 48]),
    };
    must_insert(&mut tree, k, val.as_deref());
    oracle.insert(MvccKey(k.clone()), val);
  }
  assert!(tree.dead_bytes() > 0);

  let mut cloned = tree.clone();
  let extra = mvcc_key(b"z_extra", 0x00, 0x01);
  must_insert(&mut cloned, &extra, Some(b"clone-only"));
  assert_eq!(cloned.len(), tree.len() + 1);
  assert_eq!(tree.get(&extra), None);

  let mem_before = tree.memory_bytes();
  tree.compact();
  assert_eq!(tree.dead_bytes(), 0);
  assert!(tree.memory_bytes() <= mem_before);

  // Post-compaction inserts across existing splits and short/long boundaries.
  for ver in 0..40_u8 {
    let k = mvcc_key(b"u/0500", 0x80, ver);
    let v = Some(vec![ver; 12]);
    must_insert(&mut tree, &k, v.as_deref());
    oracle.insert(MvccKey(k), v);
  }

  let expected_all: Vec<(Vec<u8>, Option<Vec<u8>>)> = oracle
    .iter()
    .map(|(k, v)| (k.0.clone(), v.clone()))
    .collect();
  assert_eq!(collect_owned(tree.iter()), expected_all);

  let bounds: Vec<(Vec<u8>, Vec<u8>)> = vec![
    (Vec::new(), Vec::new()),
    (b"m".to_vec(), mvcc_key(b"u/0200", 0x00, 0x00)),
    (
      mvcc_key(b"u/0100", 0xff, 0x00),
      mvcc_key(b"u/0100\0", 0x00, 0x00),
    ),
    (
      mvcc_key(b"u/0495", 0x00, 0x00),
      mvcc_key(b"u/0510", 0xff, 0xff),
    ),
    (mvcc_key(b"u/0900", 0x00, 0x00), Vec::new()),
  ];

  for (start, end) in &bounds {
    for reverse in [false, true] {
      assert_eq!(
        collect_owned(tree.range_iter(start, end, reverse)),
        oracle_range(&oracle, start, end, reverse),
        "range mismatch for start={start:?} end={end:?} reverse={reverse}"
      );
    }
  }
}

#[test]
fn randomized_mvcc_oracle_against_btreemap() {
  let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
  let mut tree = ArenaBTree::with_cmp(UserKeyPrefixCmp);
  let mut oracle = BTreeMap::new();
  let alphabet = [0x00_u8, b'a', b'b', 0xff_u8];

  for step in 0..1_800_usize {
    let key = if rng.next_u64() % 5 == 0 {
      // Short key (< 13 bytes)
      let len = (rng.next_u64() as usize) % MVCC_TRAILER_LEN;
      (0..len)
        .map(|_| alphabet[(rng.next_u64() as usize) % alphabet.len()])
        .collect()
    } else {
      let ulen = (rng.next_u64() as usize) % 6;
      let mut out: Vec<u8> = (0..ulen)
        .map(|_| alphabet[(rng.next_u64() as usize) % alphabet.len()])
        .collect();
      let fill = if rng.next_u64() % 2 == 0 { 0x00 } else { 0xff };
      let tail = (rng.next_u64() & 0x0f) as u8;
      out.extend_from_slice(&[fill; MVCC_TRAILER_LEN - 1]);
      out.push(tail);
      out
    };

    let val = if step % 6 == 0 {
      None
    } else {
      let vlen = (rng.next_u64() as usize) % 48;
      Some(vec![b'0' + ((step % 10) as u8); vlen])
    };

    must_insert(&mut tree, &key, val.as_deref());
    oracle.insert(MvccKey(key), val);

    if step % 450 == 449 {
      tree.compact();
      assert_eq!(tree.dead_bytes(), 0);
    }

    if step % 200 == 199 {
      assert_eq!(tree.len(), oracle.len());
      for (k, v) in &oracle {
        assert_eq!(tree.get(&k.0), Some(v.as_deref()));
      }
    }
  }

  let expected_all: Vec<(Vec<u8>, Option<Vec<u8>>)> = oracle
    .iter()
    .map(|(k, v)| (k.0.clone(), v.clone()))
    .collect();
  assert_eq!(collect_owned(tree.iter()), expected_all);

  let sample_bounds = [
    (Vec::new(), Vec::new()),
    (vec![0x00], mvcc_key(b"a\0", 0x00, 0x00)),
    (mvcc_key(b"a", 0xff, 0x00), mvcc_key(b"b", 0x00, 0x00)),
    (mvcc_key(b"aa", 0x00, 0x00), mvcc_key(b"\xff", 0xff, 0xff)),
  ];
  for (start, end) in &sample_bounds {
    for reverse in [false, true] {
      assert_eq!(
        collect_owned(tree.range_iter(start, end, reverse)),
        oracle_range(&oracle, start, end, reverse)
      );
    }
  }
}

#[test]
fn with_cmp_max_arena_bytes_and_descending_cmp() {
  // Custom comparator with bounded arena cap rejects overflow atomically and recovers on compact.
  let mut capped = ArenaBTree::with_cmp_max_arena_bytes(UserKeyPrefixCmp, 64, 64);
  let k1 = mvcc_key(b"a", 0xff, 0x01);
  let k2 = mvcc_key(b"a\0", 0x00, 0x01);
  must_insert(&mut capped, &k1, Some(&[1u8; 32]));
  assert_eq!(
    capped.try_insert(&k2, Some(&[2u8; 32])),
    Err(ArenaErr::OffsetOverflow)
  );
  assert_eq!(capped.len(), 1);
  assert_eq!(capped.get(&k2), None);

  must_insert(&mut capped, &k1, Some(b"ok"));
  assert_eq!(capped.dead_bytes(), 30);
  capped.compact();
  assert_eq!(capped.dead_bytes(), 0);
  must_insert(&mut capped, &k2, Some(&[2u8; 32]));
  assert_eq!(capped.len(), 2);

  // Descending comparator where `b""` is the maximum key: `iter()` must still yield all entries.
  let mut desc = ArenaBTree::with_cmp(DescByteCmp);
  for k in [
    b"".as_slice(),
    b"a".as_slice(),
    b"m".as_slice(),
    b"z".as_slice(),
  ] {
    must_insert(&mut desc, k, Some(k));
  }
  let all: Vec<Vec<u8>> = desc.iter().map(|(k, _)| k.to_vec()).collect();
  assert_eq!(
    all,
    vec![b"z".to_vec(), b"m".to_vec(), b"a".to_vec(), Vec::new()]
  );
  let sub_fwd: Vec<Vec<u8>> = desc
    .range_iter(b"z", b"a", false)
    .map(|(k, _)| k.to_vec())
    .collect();
  assert_eq!(sub_fwd, vec![b"z".to_vec(), b"m".to_vec()]);
  let sub_rev: Vec<Vec<u8>> = desc
    .range_iter(b"z", b"a", true)
    .map(|(k, _)| k.to_vec())
    .collect();
  assert_eq!(sub_rev, vec![b"m".to_vec(), b"z".to_vec()]);
}
