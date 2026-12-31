//! Tie-aware ordinal statistics. Keys need ordering, not a numeric projection.

use core::{
  borrow::Borrow,
  num::NonZeroUsize,
  ops::Bound::{self, Excluded, Included, Unbounded},
};

/// Distinct sorted keys, their frequencies and correlation with input position.
#[derive(Debug)]
pub struct Ranked<K> {
  item_li: Vec<(K, u64)>,
  total: u64,
  correlation: f64,
}

impl<K: Ord> Ranked<K> {
  /// Sort once and compact equal keys in place, averaging tied ranks.
  pub fn new(sample: Vec<K>) -> Self {
    let mut item_li: Vec<_> = sample
      .into_iter()
      .enumerate()
      .map(|(i, key)| (key, i as u64))
      .collect();
    item_li.sort_unstable_by(|a, b| a.0.cmp(&b.0));
    let n = item_li.len();
    let mean = (n as f64 - 1.0) * 0.5;
    let mut start = 0;
    let mut out = 0;
    let mut cov = 0.0;
    let mut var = 0.0;
    while start < n {
      let mut end = start + 1;
      let mut sum = item_li[start].1 as f64 - mean;
      while end < n && item_li[start].0 == item_li[end].0 {
        sum += item_li[end].1 as f64 - mean;
        end += 1;
      }
      let count = end - start;
      let rank = (start as f64 + (end - 1) as f64) * 0.5 - mean;
      cov += rank * sum;
      var += rank * rank * count as f64;
      item_li[start].1 = count as u64;
      item_li.swap(out, start);
      out += 1;
      start = end;
    }
    item_li.truncate(out);
    // The variance sum of positions 0..n is n(n² - 1)/12.
    let len = n as f64;
    let correlation = if out < 2 {
      1.0
    } else {
      (cov / (var * len * (len * len - 1.0) / 12.0).sqrt()).clamp(-1.0, 1.0)
    };
    Self {
      item_li,
      total: n as u64,
      correlation,
    }
  }

  /// Spearman correlation with position. Empty and constant samples return one.
  pub fn correlation(&self) -> f64 {
    self.correlation
  }

  /// Consume the ranking and reuse its buffer for exact frequency selection.
  pub fn into_counts(self) -> Vec<(K, u64)> {
    self.item_li
  }

  /// Group complete key runs into at most `limit` buckets without splitting ties.
  pub fn histogram(&self, limit: NonZeroUsize) -> Histogram<K>
  where
    K: Clone,
  {
    Histogram::build(&self.item_li, self.total, limit)
  }
}

impl<K: Ord + Clone> Histogram<K> {
  /// Build from strictly increasing keys with positive weights, without
  /// expanding repetitions. Reject unordered keys and overflowing totals.
  pub fn from_counts(items: &[(K, u64)], limit: NonZeroUsize) -> Option<Self> {
    let total = checked_total(items)?;
    Some(Self::build(items, total, limit))
  }

  fn build(items: &[(K, u64)], total: u64, limit: NonZeroUsize) -> Self {
    let n = items.len();
    let budget = limit.get().min(n);
    let mut bucket_li = Vec::with_capacity(budget);
    let mut start = 0;
    let mut before = 0;
    while start < n {
      let left = budget - bucket_li.len();
      let target = (total - before).div_ceil(left as u64);
      let mut end = start;
      let mut count = items[start].1;
      // Reserve a distinct key for each remaining bucket.
      while count < target && end < n - left {
        end += 1;
        count += items[end].1;
      }
      let (lower, first) = &items[start];
      let (upper, last) = &items[end];
      bucket_li.push(Bucket {
        lower: lower.clone(),
        upper: upper.clone(),
        first: *first,
        last: *last,
        count,
        before,
        ndv: (end - start + 1) as u64,
      });
      before += count;
      start = end + 1;
    }
    Histogram { bucket_li, total }
  }
}

/// Disjoint inclusive bounds with exact endpoint frequencies.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Bucket<K> {
  /// Smallest key.
  pub lower: K,
  /// Largest key.
  pub upper: K,
  /// Rows in this bucket.
  pub count: u64,
  /// Distinct keys in this bucket.
  pub ndv: u64,
  before: u64,
  first: u64,
  last: u64,
}

/// Ordered buckets with prefix counts for logarithmic interval queries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Histogram<K> {
  bucket_li: Vec<Bucket<K>>,
  total: u64,
}

struct Rank {
  below: f64,
  equal: f64,
  interior: u64,
}

impl<K> Histogram<K> {
  /// Sample size, including ties.
  pub fn total(&self) -> u64 {
    self.total
  }

  /// Inspect the immutable bucket sequence.
  pub fn buckets(&self) -> &[Bucket<K>] {
    &self.bucket_li
  }

  // Return estimated rows strictly below and equal to the key.
  fn rank<Q: Ord + ?Sized>(&self, key: &Q) -> Rank
  where
    K: Borrow<Q>,
  {
    let i = self.bucket_li.partition_point(|b| b.upper.borrow() < key);
    let Some(b) = self.bucket_li.get(i) else {
      return Rank {
        below: self.total as f64,
        equal: 0.0,
        interior: 0,
      };
    };
    let before = b.before as f64;
    let lower = b.lower.borrow();
    if key <= lower {
      return Rank {
        below: before,
        equal: if key == lower { b.first as f64 } else { 0.0 },
        interior: 0,
      };
    }
    if key == b.upper.borrow() {
      return Rank {
        below: (b.before + b.count - b.last) as f64,
        equal: b.last as f64,
        interior: 0,
      };
    }
    // There is no metric on arbitrary keys. Locate an unknown inner key
    // at the median interior rank with the mean interior frequency.
    let inner = (b.count - b.first - b.last) as f64;
    let hit = if b.ndv == 2 {
      0.0
    } else {
      inner / (b.ndv - 2) as f64
    };
    Rank {
      below: before + b.first as f64 + (inner - hit) * 0.5,
      equal: hit,
      interior: b.count - b.first - b.last,
    }
  }

  /// Fraction equal to a borrowed key. Exact at both endpoints and in gaps.
  pub fn selectivity_eq<Q: Ord + ?Sized>(&self, key: &Q) -> f64
  where
    K: Borrow<Q>,
  {
    if self.total == 0 {
      return 0.0;
    }
    self.rank(key).equal / self.total as f64
  }

  /// Fraction between open or closed bounds. Only boundary buckets are estimated.
  /// Unknown positions in one bucket have no metric, so the expected span of
  /// two independent uniform locations is one third of the interior rank span.
  pub fn selectivity_range<Q: Ord + ?Sized>(&self, low: Bound<&Q>, high: Bound<&Q>) -> f64
  where
    K: Borrow<Q>,
  {
    let total = self.total as f64;
    if self.total == 0 {
      return 0.0;
    }
    let lo = match low {
      Included(k) | Excluded(k) => k,
      Unbounded => {
        return match high {
          Unbounded => 1.0,
          Included(k) => {
            let r = self.rank(k);
            (r.below + r.equal) / total
          }
          Excluded(k) => self.rank(k).below / total,
        };
      }
    };
    let a = self.rank(lo);
    let start = a.below
      + if matches!(low, Excluded(_)) {
        a.equal
      } else {
        0.0
      };
    let hi = match high {
      Included(k) | Excluded(k) => k,
      Unbounded => return (total - start) / total,
    };
    if lo >= hi {
      return if lo == hi && matches!((low, high), (Included(_), Included(_))) {
        a.equal / total
      } else {
        0.0
      };
    }
    let b = self.rank(hi);
    let end = b.below
      + if matches!(high, Included(_)) {
        b.equal
      } else {
        0.0
      };
    let span = if a.interior != 0 && a.below == b.below {
      (a.interior as f64 - a.equal) / 3.0
    } else {
      0.0
    };
    (end - start + span).max(0.0) / total
  }
}

/// Retain the most frequent keys, ordered by descending count and then ascending
/// key. Each key should occur once. The input buffer is reused, including capacity.
pub fn retain_frequent<K: Ord>(freq_li: &mut Vec<(K, u64)>, k: usize) {
  let rank = |a: &(K, u64), b: &(K, u64)| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0));
  if freq_li.len() > k {
    freq_li.select_nth_unstable_by(k, rank);
    freq_li.truncate(k);
  }
  freq_li.sort_unstable_by(rank);
}

fn checked_total<K: Ord>(items: &[(K, u64)]) -> Option<u64> {
  let mut total = 0u64;
  let mut prev = None;
  for (key, count) in items {
    if *count == 0 || prev.is_some_and(|last| last >= key) {
      return None;
    }
    total = total.checked_add(*count)?;
    prev = Some(key);
  }
  Some(total)
}

/// Compact sorted, distinct positive counts into at most `limit` weighted
/// representatives. Return the maximum absolute cumulative rank error
/// introduced by this pass. A merged group is represented by its last key.
/// For limits greater than one both extreme keys survive. Invalid inputs are
/// rejected without mutation. Use the result for ranges, not point counts.
pub fn compact_counts<K: Ord>(items: &mut Vec<(K, u64)>, limit: NonZeroUsize) -> Option<u64> {
  let total = checked_total(items)?;
  let limit = limit.get();
  if items.len() <= limit {
    return Some(0);
  }
  let mut start = 0;
  let mut remaining = total;
  let mut error = 0;
  for out in 0..limit {
    let left = limit - out;
    let target = remaining.div_ceil(left as u64);
    let mut end = start;
    let mut weight = items[start].1;
    if out != 0 || left == 1 {
      while end < items.len() - left && (weight < target || left == 1) {
        end += 1;
        weight += items[end].1;
      }
    }
    error = error.max(weight - items[end].1);
    items[end].1 = weight;
    items.swap(out, end);
    start = end + 1;
    remaining -= weight;
  }
  items.truncate(limit);
  Some(error)
}
