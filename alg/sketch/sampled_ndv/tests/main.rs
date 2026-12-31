use std::iter::repeat;

use sampled_ndv::{Error, Sketch};

#[test]
fn sparse_low_bits() {
  let mut s = Sketch::<2>::default();
  for v in [0, 0, 1 << 45, 1 << 46] {
    s.insert(v);
  }
  assert_eq!(s.mask(), (1 << 46) - 1);
  assert_eq!(s.sample().len(), 2);
  assert_eq!(s.ndv(), 1 << 47);
  let mut edge = Sketch::<1>::default();
  edge.insert(1 << 63);
  edge.insert(0);
  assert_eq!(edge.ndv(), u64::MAX);
  assert_eq!(edge.sample().collect::<Vec<_>>(), [0]);
}

#[test]
fn invalid_snapshot() {
  type S = Sketch<2>;
  assert_eq!(S::restore(5, []), Err(Error::Mask));
  assert_eq!(S::restore(3, [1]), Err(Error::Hash));
  assert_eq!(S::restore(3, [4, 4]), Err(Error::Hash));
  assert_eq!(S::restore(0, [1, 2, 3]), Err(Error::Capacity));
  assert_eq!(
    Sketch::<{ usize::MAX }>::restore(0, repeat(1)),
    Err(Error::Hash)
  );
}

#[test]
fn empty_sample_preserves_stricter_mask() -> Result<(), Error> {
  type S = Sketch<1>;
  let mut empty = S::default();
  empty.insert(4);
  empty.insert(12);
  assert_eq!(empty.mask(), 7);
  assert_eq!(empty.sample().len(), 0);
  let mut loose = S::restore(1, [2])?;
  empty.merge(&loose);
  assert_eq!(empty, S::restore(7, [])?);
  loose.merge(&empty);
  assert_eq!(loose, empty);
  empty.merge(&S::restore(u64::MAX, [0])?);
  assert_eq!(empty.ndv(), u64::MAX);
  Ok(())
}

#[test]
fn sparse_partition_matches_exact_filter() -> Result<(), Error> {
  type S = Sketch<7>;
  let mut part: [S; 13] = Default::default();
  let mut hash_li = Vec::new();
  for i in 0_u64..4096 {
    let hash = ihash::hash64(&i.to_le_bytes()) << 32;
    hash_li.push(hash);
    let shard = i as usize % part.len();
    part[shard].insert(hash);
    part[(shard + 2) % 13].insert(hash);
    assert!(part[shard].sample().len() <= 7);
  }
  // Compute the least restrictive valid mask directly from all distinct hashes.
  hash_li.sort_unstable();
  hash_li.dedup();
  let mut mask = 0;
  while hash_li.len() > 7 {
    mask = (mask << 1) | 1;
    hash_li.retain(|hash| hash & mask == 0);
  }
  let expected = S::restore(mask, hash_li)?;
  let mut union = S::default();
  for shard in &part {
    union.merge(shard);
    assert!(union.sample().len() <= 7);
  }
  assert_eq!(union, expected);
  Ok(())
}

#[test]
fn partition_independent() -> Result<(), Error> {
  type S = Sketch<1000>;
  let mut whole = S::default();
  let mut part: [S; 7] = Default::default();
  for v in 0_u64..200_000 {
    let hash = ihash::hash64(&v.to_le_bytes());
    whole.insert(hash);
    part[v as usize % 7].insert(hash);
    part[(v as usize + 1) % 7].insert(hash);
  }
  assert!(whole.ndv().abs_diff(200_000) < 30_000);
  let mut union = S::default();
  for s in part.iter().rev() {
    union.merge(&S::restore(s.mask(), s.sample())?);
    assert!(union.sample().len() <= 1000);
  }
  assert_eq!(union, whole);
  union.merge(&whole);
  assert_eq!(union, whole);
  Ok(())
}

#[test]
fn zero_threshold_edges_million_and_out_of_order_partial_merge() -> Result<(), Error> {
  type S = Sketch<1000>;
  // 0 distinct keys.
  let empty = S::default();
  assert_eq!(empty.ndv(), 0);
  assert_eq!(empty.mask(), 0);
  assert_eq!(empty.sample().len(), 0);

  // CAP - 1 (999) and exact CAP (1000), including duplicates, stay exact without thinning.
  let mut exact = S::default();
  for v in 0_u64..999 {
    exact.insert(ihash::hash64(&v.to_le_bytes()));
  }
  assert_eq!(exact.mask(), 0);
  assert_eq!(exact.ndv(), 999);
  for dup in 0_u64..500 {
    exact.insert(ihash::hash64(&dup.to_le_bytes()));
  }
  assert_eq!(exact.ndv(), 999);
  exact.insert(ihash::hash64(&999_u64.to_le_bytes()));
  assert_eq!(exact.mask(), 0);
  assert_eq!(exact.ndv(), 1000);

  // CAP + 1 (1001) triggers thinning cleanly and bounds retained sample <= 1000.
  exact.insert(ihash::hash64(&1000_u64.to_le_bytes()));
  assert!(exact.mask() >= 1);
  assert!(exact.sample().len() <= 1000);

  // 1_000_000 distinct keys across out-of-order and partially empty partitions.
  let mut part = [
    S::default(),
    S::default(),
    S::default(),
    S::default(),
    S::default(),
  ];
  for v in 0_u64..1_000_000 {
    let idx = if v % 7 == 0 {
      0
    } else if v % 3 == 0 {
      2
    } else {
      4
    };
    part[idx].insert(ihash::hash64(&v.to_le_bytes()));
  }
  assert_eq!(part[1].ndv(), 0);
  assert_eq!(part[3].ndv(), 0);

  let mut forward = S::default();
  for shard in &part {
    forward.merge(shard);
  }
  let mut reverse = S::default();
  for shard in part.iter().rev() {
    reverse.merge(shard);
  }
  assert_eq!(forward, reverse);
  assert!(forward.sample().len() <= 1000);
  assert!(
    forward.ndv().abs_diff(1_000_000) < 120_000,
    "million ndv out of bound: {}",
    forward.ndv()
  );
  Ok(())
}
