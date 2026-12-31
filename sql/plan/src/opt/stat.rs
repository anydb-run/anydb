//! Column distributions from in-memory samples or persisted ANALYZE summaries.

use core::{
  num::NonZeroUsize,
  ops::{
    Bound::{self, Excluded, Included, Unbounded},
    RangeBounds,
  },
};

use anydb_base::{Datum, KeyBound};
use anydb_index::index_key_order_preserving;
use anydb_spi_type::SqlType;
use anydb_tuple::histogram_value;
use equi_depth::Histogram;
use freq_sketch::Sketch;
use ord_histogram::{Histogram as KeyHistogram, Ranked, retain_frequent};

use crate::{
  opt::{keyrange::like_key_bounds, pipeline::DEFAULT_POINT_SELECTIVITY},
  stats::{FREQ_DEPTH, FREQ_WIDTH, frequency_key},
};

/// Number of frequent keys retained in byte-sample statistics.
pub const TOP_N_K: usize = 100;

/// Estimate for patterns without a usable case-sensitive prefix.
pub(super) const DEFAULT_MATCH_SELECTIVITY: f64 = 0.05;

/// Exact frequencies of the most common values of one column.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopN {
  /// `(key bytes, occurrence count)` in descending frequency order.
  item_li: Vec<(Vec<u8>, u64)>,
  /// Total number of sampled rows the frequencies are relative to.
  total: u64,
  complete: bool,
  pub(crate) range_only: bool,
}

impl TopN {
  /// Builds a `TopN` from `(key, count)` pairs, keeping the `k` heaviest.
  ///
  /// Ties break on the key bytes so the result is deterministic across sample
  /// order. Zero counts are dropped: they carry no selectivity information.
  pub fn from_count_li(mut count_li: Vec<(Vec<u8>, u64)>, k: usize, total: u64) -> Self {
    count_li.retain(|(_, count)| *count > 0);
    retain_frequent(&mut count_li, k);
    count_li.shrink_to_fit();
    Self {
      range_only: false,
      complete: total > 0 && count_li.iter().map(|(_, count)| count).sum::<u64>() == total,
      item_li: count_li,
      total,
    }
  }

  /// Exact frequency of `key`, when it is one of the retained values.
  pub fn count(&self, key: &[u8]) -> Option<u64> {
    self
      .item_li
      .iter()
      .find(|(value, _)| value.as_slice() == key)
      .map(|(_, count)| *count)
  }

  /// Estimated fraction of rows equal to `key`, or `None` when not retained.
  pub fn selectivity_eq(&self, key: &[u8]) -> Option<f64> {
    self.count(key).map(|n| n as f64 / self.total as f64)
  }

  fn range(&self, low: Bound<&[u8]>, high: Bound<&[u8]>) -> f64 {
    let bounds = (low, high);
    let count: u64 = self
      .item_li
      .iter()
      .filter(|(key, _)| RangeBounds::<[u8]>::contains(&bounds, key.as_slice()))
      .map(|(_, n)| n)
      .sum();
    count as f64 / self.total as f64
  }
}

/// Canonical byte key of one float value.
///
/// `-0.0` compares equal to `0.0`, so both must hash to the same counter row.
pub fn numeric_key(value: f64) -> [u8; 8] {
  (value + 0.0).to_be_bytes()
}

/// Add each distinct finite number once using its full run length.
pub fn numeric_frequencies(sorted: &[f64]) -> (u64, Sketch<FREQ_WIDTH, FREQ_DEPTH>) {
  let mut sketch = Sketch::default();
  let mut ndv = 0;
  for run in sorted.chunk_by(|a, b| a == b) {
    sketch.add(&numeric_key(run[0]), run.len() as u64);
    ndv += 1;
  }
  (ndv, sketch)
}

/// Statistics of one column.
#[derive(Debug, Clone, PartialEq)]
pub struct ColumnStat {
  /// Declared type.
  pub kind: SqlType,
  /// Declared `numeric` precision, or `None` for unbounded.
  pub numeric_prec: Option<u16>,
  /// Declared `numeric` scale, or `None` for unbounded.
  pub numeric_scale: Option<u16>,
  /// Estimated distinct values.
  pub ndv: u64,
  /// Fraction of `NULL` values.
  pub null_frac: f64,
  /// Equi-height histogram over non-null values.
  pub histogram: Option<Histogram>,
  /// Equi-height histogram over memcomparable key bytes.
  ///
  /// `ANALYZE` fills this for string, UUID and decimal columns that a numeric
  /// histogram cannot represent faithfully.
  pub byte_histogram: Option<KeyHistogram<Vec<u8>>>,
  /// Exact heavy-hitter frequencies for skewed equality estimates.
  pub top_n: Option<TopN>,
  /// Physical ordering of the column relative to its key order, in `[-1, 1]`.
  ///
  /// A value near `1` means index order and table order agree, so an index
  /// range scan reads few random pages; a value near `0` means a lookup is
  /// scattered and costs a full row fetch per hit.
  pub correlation: f64,
  /// Frequency sketch for equality estimates.
  pub sketch: Option<Sketch<FREQ_WIDTH, FREQ_DEPTH>>,
}

impl ColumnStat {
  /// Builds statistics from samples that carry no null information.
  ///
  /// `row_cnt` may exceed the sample size when the sampler dropped rows; that
  /// difference is not a null count, so `null_frac` stays zero. Use
  /// [`ColumnStat::from_sample_with_null`] when the collector counted nulls.
  pub fn from_sample(kind: SqlType, sample_li: &[f64], row_cnt: u64, bucket_cnt: usize) -> Self {
    Self::from_sample_with_null(kind, sample_li, 0, row_cnt, bucket_cnt)
  }

  /// Builds statistics from samples plus the nulls the sampler observed.
  ///
  /// `null_cnt` is the real null count over `row_cnt` rows, so a fully
  /// non-null sample yields `null_frac == 0.0` no matter how many rows the
  /// sampler dropped.
  pub fn from_sample_with_null(
    kind: SqlType,
    sample_li: &[f64],
    null_cnt: u64,
    row_cnt: u64,
    bucket_cnt: usize,
  ) -> Self {
    let mut sample: Vec<f64> = sample_li
      .iter()
      .copied()
      .filter(|value| value.is_finite())
      .collect();
    sample.sort_unstable_by(f64::total_cmp);
    let histogram = NonZeroUsize::new(bucket_cnt).map(|n| Histogram::from_sorted(&sample, n));
    let (ndv, sketch) = if sample.is_empty() {
      (0, None)
    } else {
      let (ndv, sketch) = numeric_frequencies(&sample);
      (ndv, Some(sketch))
    };
    Self {
      kind,
      numeric_prec: None,
      numeric_scale: None,
      ndv: ndv.max(1),
      null_frac: null_frac_of(null_cnt, row_cnt),
      histogram,
      byte_histogram: None,
      top_n: None,
      correlation: 0.0,
      sketch,
    }
  }

  /// Builds statistics from ordered memcomparable key samples without nulls.
  ///
  /// The sample keeps physical row order so `correlation` can measure how far
  /// the column is from being sorted by its own key. Use
  /// [`ColumnStat::from_byte_sample_with_null`] when the collector counted
  /// nulls.
  pub fn from_byte_sample(
    kind: SqlType,
    sample_li: Vec<Vec<u8>>,
    row_cnt: u64,
    bucket_cnt: usize,
  ) -> Self {
    Self::from_byte_sample_with_null(kind, sample_li, 0, row_cnt, bucket_cnt)
  }

  /// Builds statistics from ordered memcomparable key samples plus the nulls
  /// the sampler observed.
  ///
  /// `null_cnt` is the real null count over `row_cnt` rows; a dropped-row
  /// gap between sample size and `row_cnt` never inflates `null_frac`.
  pub fn from_byte_sample_with_null(
    kind: SqlType,
    sample_li: Vec<Vec<u8>>,
    null_cnt: u64,
    row_cnt: u64,
    bucket_cnt: usize,
  ) -> Self {
    let total = sample_li.len() as u64;
    let ranked = Ranked::new(sample_li);
    let correlation = ranked.correlation();
    let byte_histogram = NonZeroUsize::new(bucket_cnt).map(|n| ranked.histogram(n));
    let count_li = ranked.into_counts();
    let ndv = count_li.len() as u64;
    let top_n = TopN::from_count_li(count_li, TOP_N_K, total);
    Self {
      kind,
      numeric_prec: None,
      numeric_scale: None,
      ndv: ndv.max(1),
      null_frac: null_frac_of(null_cnt, row_cnt),
      histogram: None,
      byte_histogram,
      top_n: Some(top_n),
      correlation,
      sketch: None,
    }
  }

  /// Include decoded payloads even when the stored representation is compact.
  pub(crate) fn heap_bytes(&self) -> usize {
    let numeric = self
      .histogram
      .as_ref()
      .map_or(0, |h| size_of_val(h.bucket_li()));
    let ordered = self.byte_histogram.as_ref().map_or(0, |h| {
      size_of_val(h.buckets())
        + h
          .buckets()
          .iter()
          .map(|b| b.lower.capacity() + b.upper.capacity())
          .sum::<usize>()
    });
    let top = self.top_n.as_ref().map_or(0, |t| {
      size_of_val(t.item_li.as_slice()) + t.item_li.iter().map(|(k, _)| k.capacity()).sum::<usize>()
    });
    let counters = usize::from(self.sketch.is_some()) * FREQ_WIDTH * FREQ_DEPTH * size_of::<u32>();
    numeric + ordered + top + counters
  }

  /// Estimated fraction of rows equal to `value`.
  pub fn selectivity_eq(&self, value: f64) -> f64 {
    let non_null = 1.0 - self.null_frac;
    if let Some(sketch) = &self.sketch {
      let hits = sketch.estimate(&numeric_key(value));
      if hits != 0 {
        return non_null * f64::from(hits) / sketch.total() as f64;
      }
    }
    self.uniform_eq()
  }

  /// Numeric sample range, routing degenerate equality intervals `[x, x]` to
  /// [`Self::selectivity_eq`] and excluding open endpoints before interpolation.
  pub fn selectivity_range(&self, low: Bound<f64>, high: Bound<f64>) -> f64 {
    if let (Included(a), Included(b)) = (low, high)
      && a == b
    {
      return self.selectivity_eq(a);
    }
    let lo = match low {
      Included(v) => Some(v),
      Excluded(v) => Some(v.next_up()),
      Unbounded => None,
    };
    let hi = match high {
      Included(v) => Some(v),
      Excluded(v) => Some(v.next_down()),
      Unbounded => None,
    };
    self
      .histogram
      .as_ref()
      .map_or(0.33, |h| h.selectivity_range(lo, hi))
      * (1.0 - self.null_frac)
  }

  /// Estimated fraction of rows equal to `key`.
  ///
  /// Prefer the original frequency. A compacted range representative can
  /// absorb several keys and must never be used as a point frequency.
  pub fn selectivity_eq_bytes(&self, key: &[u8]) -> f64 {
    let non_null = 1.0 - self.null_frac;
    self
      .top_n
      .as_ref()
      .and_then(|top_n| top_n.selectivity_eq(key))
      .or_else(|| {
        if self.top_n.as_ref().is_some_and(|top| top.range_only) {
          return None;
        }
        self
          .byte_histogram
          .as_ref()
          .map(|histogram| histogram.selectivity_eq(key))
      })
      .map_or_else(|| self.uniform_eq(), |estimate| estimate * non_null)
  }

  pub(super) fn uniform_eq(&self) -> f64 {
    let fraction = if self.ndv == 0 {
      DEFAULT_POINT_SELECTIVITY
    } else {
      1.0 / self.ndv as f64
    };
    (1.0 - self.null_frac) * fraction
  }

  /// Estimated fraction in a byte-key interval, preserving endpoint inclusion.
  pub fn selectivity_range_bytes(&self, low: Bound<&[u8]>, high: Bound<&[u8]>) -> f64 {
    let fraction = if let Some(hist) = &self.byte_histogram {
      hist.selectivity_range(low, high)
    } else if let Some(top) = &self.top_n
      && top.complete
    {
      top.range(low, high)
    } else {
      0.33
    };
    fraction * (1.0 - self.null_frac)
  }

  // A truncated list cannot stand in for an entire range distribution.
  pub(super) fn has_key_range(&self) -> bool {
    index_key_order_preserving(self.kind)
      && (self.byte_histogram.is_some() || self.top_n.as_ref().is_some_and(|top| top.complete))
  }

  pub(super) fn point(&self, value: Datum<'_>) -> f64 {
    if (self.top_n.is_some() || self.byte_histogram.is_some())
      && let Ok(key) = frequency_key(value, self.kind)
    {
      if self.sketch.is_none() {
        return self.selectivity_eq_bytes(&key);
      }
      if let Some(hit) = self.top_n.as_ref().and_then(|top| top.selectivity_eq(&key)) {
        return hit * (1.0 - self.null_frac);
      }
    }
    if self.sketch.is_some()
      && let Some(number) = histogram_value(value)
    {
      return self.selectivity_eq(number);
    }
    self.uniform_eq()
  }

  pub(super) fn one_sided(&self, value: Datum<'_>, upper: bool, inclusive: bool) -> f64 {
    fn bounds<T>(key: T, upper: bool, inclusive: bool) -> (Bound<T>, Bound<T>) {
      let bound = if inclusive {
        Included(key)
      } else {
        Excluded(key)
      };
      if upper {
        (Unbounded, bound)
      } else {
        (bound, Unbounded)
      }
    }
    if self.has_key_range()
      && let Ok(key) = frequency_key(value, self.kind)
    {
      let (lo, hi) = bounds(key.as_slice(), upper, inclusive);
      return self.selectivity_range_bytes(lo, hi);
    }
    if self.histogram.is_some()
      && let Some(number) = histogram_value(value)
    {
      let (lo, hi) = bounds(number, upper, inclusive);
      return self.selectivity_range(lo, hi);
    }
    0.33 * (1.0 - self.null_frac)
  }

  pub(super) fn like(&self, pattern: &str, insensitive: bool) -> f64 {
    fn bound(key: &KeyBound) -> Bound<&[u8]> {
      match key {
        KeyBound::Included(b) => Included(b),
        KeyBound::Excluded(b) => Excluded(b),
        KeyBound::Unbounded => Unbounded,
      }
    }
    if !pattern.is_empty() && pattern.bytes().all(|b| b == b'%') {
      return 1.0 - self.null_frac;
    }
    if !insensitive {
      if !pattern.contains(['%', '_', '\\']) {
        return self.point(Datum::Text(pattern));
      }
      if self.has_key_range()
        && let Some((lo, hi)) = like_key_bounds(pattern)
      {
        return self.selectivity_range_bytes(bound(&lo), bound(&hi));
      }
    }
    DEFAULT_MATCH_SELECTIVITY * (1.0 - self.null_frac)
  }
}

/// Null fraction from the observed null count over the sampled row count.
///
/// Only an explicit count is a null rate; a gap between sample size and table
/// size is sampler bookkeeping, not nulls.
fn null_frac_of(null_cnt: u64, row_cnt: u64) -> f64 {
  if row_cnt == 0 {
    return 0.0;
  }
  (null_cnt as f64 / row_cnt as f64).clamp(0.0, 1.0)
}

/// Statistics of one table.
#[derive(Debug, Clone, PartialEq)]
pub struct TableStat {
  /// Estimated row count.
  pub row_cnt: u64,
  /// Per-column statistics in catalog column order.
  pub col_li: Vec<ColumnStat>,
}

impl TableStat {
  /// Builds empty statistics with an estimated row count.
  pub fn new(row_cnt: u64, col_li: Vec<ColumnStat>) -> Self {
    Self { row_cnt, col_li }
  }

  /// Column statistics by position.
  pub fn column(&self, index: usize) -> Option<&ColumnStat> {
    self.col_li.get(index)
  }
}
