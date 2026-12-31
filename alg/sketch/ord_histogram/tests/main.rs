use std::{
  cmp::Reverse,
  iter,
  num::NonZeroUsize,
  ops::Bound::{Included, Unbounded},
};

use ord_histogram::Ranked;

#[test]
fn exact_mass_on_boundaries_and_gaps() {
  for n in 0..90 {
    let data: Vec<_> = (0..n).map(|i| ((i * i + 3 * i) % 37) * 2).collect();
    let sorted = Ranked::new(data.clone());
    for limit in 1..=20 {
      let h = sorted.histogram(NonZeroUsize::new(limit).unwrap());
      assert_eq!(h.total(), n as u64);
      assert!(h.buckets().len() <= limit);
      assert!(h.buckets().windows(2).all(|w| w[0].upper < w[1].lower));
      for b in h.buckets() {
        let rows = data
          .iter()
          .filter(|&&x| x >= b.lower && x <= b.upper)
          .count();
        assert_eq!(b.count, rows as u64);
        assert_eq!(
          h.selectivity_range(Included(&b.lower), Included(&b.upper)),
          rows as f64 / n as f64
        );
        for k in [b.lower, b.upper] {
          let cnt = data.iter().filter(|&&x| x == k).count();
          assert_eq!(h.selectivity_eq(&k), cnt as f64 / n as f64);
        }
      }
      let mut prev = 0.0;
      for i in -1..=76 {
        let cdf = h.selectivity_range(Unbounded, Included(&i));
        assert!(cdf >= prev && cdf <= 1.0);
        prev = cdf;
        assert_eq!(
          h.selectivity_range(Included(&i), Included(&i)),
          h.selectivity_eq(&i)
        );
        assert_eq!(h.selectivity_range(Included(&(i + 1)), Included(&i)), 0.0);
      }
    }
  }
}

#[test]
fn ties_use_average_rank_and_keep_one_key() {
  let r = Ranked::new(vec![2, 2, 1]);
  assert!((r.correlation() + 3.0_f64.sqrt() / 2.0).abs() < 1e-12);
  assert_eq!(r.into_counts(), [(1, 1), (2, 2)]);
  assert_eq!(Ranked::new(vec![3; 20]).correlation(), 1.0);
  assert_eq!(Ranked::new(vec![3, 2, 1]).correlation(), -1.0);
}

#[test]
fn borrow_byte_key_and_preserve_hot_run() {
  let mut a = vec![vec![1]; 90];
  a.extend([vec![0], vec![2], vec![4]]);
  let r = Ranked::new(a);
  let h = r.histogram(NonZeroUsize::new(3).unwrap());
  assert_eq!(h.selectivity_eq(&[1][..]), 90.0 / 93.0);
  assert_eq!(h.selectivity_eq(&[3][..]), 0.0);
  assert_eq!(h.selectivity_range::<[u8]>(Unbounded, Unbounded), 1.0);
}

#[test]
fn strict_bound_and_partial_span() {
  use std::ops::Bound::Excluded;
  let limit = NonZeroUsize::MIN;
  let h = Ranked::new(vec![1, 1, 2]).histogram(limit);
  assert_eq!(h.selectivity_range(Unbounded, Excluded(&2)), 2.0 / 3.0);
  assert_eq!(h.selectivity_range(Excluded(&1), Included(&2)), 1.0 / 3.0);
  assert_eq!(h.selectivity_range(Excluded(&1), Excluded(&2)), 0.0);
  assert_eq!(h.selectivity_range(Included(&2), Excluded(&2)), 0.0);
  let h = Ranked::new((0..100).collect()).histogram(limit);
  let middle = h.selectivity_range(Included(&1), Included(&98));
  assert!((0.32..0.35).contains(&middle));
  assert!(middle < h.selectivity_range(Included(&1), Included(&99)));
}

#[test]
fn top_prefix_matches_full_sort() {
  for k in 0..30 {
    let mut v: Vec<_> = (0..25).rev().map(|i| (i, i % 4)).collect();
    let mut expected = v.clone();
    expected.sort_by_key(|&(key, n)| (Reverse(n), key));
    expected.truncate(k);
    ord_histogram::retain_frequent(&mut v, k);
    assert_eq!(v, expected);
  }
}

#[test]
fn weighted_ranks_and_compaction() {
  use ord_histogram::{Histogram, compact_counts};
  for n in 0..70 {
    let counts: Vec<_> = (0..n).map(|i| (i, 1 + i % 9)).collect();
    let data = Ranked::new(
      counts
        .iter()
        .flat_map(|&(x, w)| iter::repeat_n(x, w as usize))
        .collect(),
    );
    for k in 1..=16 {
      let limit = NonZeroUsize::new(k).unwrap();
      assert_eq!(
        Histogram::from_counts(&counts, limit).unwrap(),
        data.histogram(limit)
      );
      let mut reduced = counts.clone();
      let error = compact_counts(&mut reduced, limit).unwrap();
      assert!(reduced.len() <= k);
      assert_eq!(reduced.last().map(|p| p.0), counts.last().map(|p| p.0));
      if k > 1 {
        assert_eq!(reduced.first(), counts.first());
      }
      let mut max = 0;
      for i in 0..n {
        let rank = |v: &[(u64, u64)]| v.iter().take_while(|p| p.0 <= i).map(|p| p.1).sum::<u64>();
        max = max.max(rank(&counts) - rank(&reduced));
        if i + 1 == n {
          assert_eq!(rank(&counts), rank(&reduced));
        }
      }
      assert_eq!(error, max);
    }
  }
  for mut v in [
    vec![(1, 1), (1, 2)],
    vec![(2, 1), (1, 1)],
    vec![(0, 0)],
    vec![(1, u64::MAX), (2, 1)],
  ] {
    let before = v.clone();
    assert!(compact_counts(&mut v, NonZeroUsize::MIN).is_none());
    assert_eq!(v, before);
    assert!(Histogram::from_counts(&v, NonZeroUsize::MIN).is_none());
  }
}
