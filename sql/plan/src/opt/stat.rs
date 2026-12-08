//! Lightweight statistics: equi-height histograms and Count-Min Sketches.
//!
//! `ANALYZE` periodically publishes these rows into `SYS_STATS`. The optimizer
//! only needs selectivity and cardinality estimates, so the model stays small
//! and allocation-free per estimate.

use core::{cmp::Ordering, hash::Hasher};

use anydb_base::SqlType;
use ihash::IHasher;

/// One equi-height histogram over `f64` values.
#[derive(Debug, Clone, PartialEq)]
pub struct Histogram {
  /// Upper bound of each bucket, ascending.
  pub bound_li: Vec<f64>,
  /// Rows covered by each bucket.
  pub count_li: Vec<u64>,
  /// Total number of sampled rows.
  pub total: u64,
}

impl Histogram {
  /// Builds an equi-height histogram over sorted samples.
  pub fn equi_height(mut sample_li: Vec<f64>, bucket_cnt: usize) -> Self {
    sample_li.retain(|value| !value.is_nan());
    sample_li.sort_by(|left, right| left.partial_cmp(right).unwrap_or(Ordering::Equal));
    Self::from_sorted(&sample_li, bucket_cnt)
  }

  /// Builds a histogram from an already sorted, NaN-free sample.
  pub fn from_sorted(sample_li: &[f64], bucket_cnt: usize) -> Self {
    let total = sample_li.len() as u64;
    if sample_li.is_empty() || bucket_cnt == 0 {
      return Self {
        bound_li: Vec::new(),
        count_li: Vec::new(),
        total,
      };
    }
    let bucket_cnt = bucket_cnt.min(sample_li.len());
    let mut bound_li = Vec::with_capacity(bucket_cnt);
    let mut count_li = Vec::with_capacity(bucket_cnt);
    for bucket in 0..bucket_cnt {
      let start = bucket * sample_li.len() / bucket_cnt;
      let end = ((bucket + 1) * sample_li.len()) / bucket_cnt;
      let Some(high) = sample_li.get(end.saturating_sub(1).min(sample_li.len() - 1)) else {
        continue;
      };
      bound_li.push(*high);
      count_li.push(end.saturating_sub(start) as u64);
    }
    Self {
      bound_li,
      count_li,
      total,
    }
  }

  /// Estimated fraction of rows equal to `value`.
  ///
  /// Bucket zero is covered by its stored lower bound, and a bucket whose
  /// endpoints coincide contributes its full frequency.
  pub fn selectivity_eq(&self, value: f64) -> f64 {
    if self.total == 0 {
      return 0.0;
    }
    let Some(last) = self.bound_li.last().copied() else {
      return 0.0;
    };
    if value > last {
      return 0.0;
    }
    // Bucket 0 covers `(-inf, bound[0]]`, so its stored upper bound also
    // covers values below the first sampled key.
    let Some(index) = self.bound_li.iter().position(|high| value <= *high) else {
      return 0.0;
    };
    let count = self.count_li.get(index).copied().unwrap_or(0) as f64;
    let high = self.bound_li[index];
    // The histogram stores only upper bounds. Bucket zero has no stored lower
    // bound, so treat it as a point mass at its upper bound instead of
    // spreading it over an infinite width.
    let low = if index == 0 {
      high
    } else {
      self.bound_li[index - 1]
    };
    let width = high - low;
    let density = if width.is_finite() && width > 0.0 {
      count / width
    } else {
      count
    };
    (density / self.total as f64).clamp(0.0, 1.0)
  }

  /// Estimated fraction of rows inside `[low, high]`.
  ///
  /// Buckets partially overlapping the interval contribute their overlapping
  /// fraction instead of being skipped, so a range inside one bucket is not
  /// underestimated to zero.
  pub fn selectivity_range(&self, low: Option<f64>, high: Option<f64>) -> f64 {
    if self.total == 0 || self.bound_li.is_empty() {
      return 0.0;
    }
    let low = low.unwrap_or(f64::NEG_INFINITY);
    let high = high.unwrap_or(f64::INFINITY);
    if low > high {
      return 0.0;
    }
    // A point range has no overlapping width at an internal bucket boundary,
    // so measure it as an equality instead of summing two zero-width overlaps.
    if low == high {
      return self.selectivity_eq(low);
    }
    let mut hit = 0.0_f64;
    for (index, (bucket_high, count)) in self.bound_li.iter().zip(self.count_li.iter()).enumerate()
    {
      // Bucket zero is a point mass at its upper bound; later buckets span
      // from the previous upper bound.
      let bucket_low = if index == 0 {
        *bucket_high
      } else {
        self.bound_li[index - 1]
      };
      if high < bucket_low || low > *bucket_high {
        continue;
      }
      let width = bucket_high - bucket_low;
      let overlap = (high.min(*bucket_high) - low.max(bucket_low)).max(0.0);
      let fraction = if width.is_finite() && width > 0.0 {
        (overlap / width).clamp(0.0, 1.0)
      } else {
        1.0
      };
      hit += fraction * *count as f64;
    }
    (hit / self.total as f64).clamp(0.0, 1.0)
  }
}

/// One Count-Min Sketch row set.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CountMinSketch {
  width: usize,
  row_len: usize,
  seed_li: Vec<u64>,
  count_li: Vec<u32>,
}

impl CountMinSketch {
  /// Builds a sketch with `width` counters per row and `row_len` rows.
  pub fn new(width: usize, row_len: usize) -> Self {
    let width = width.max(1);
    let row_len = row_len.max(1);
    let mut seed_li = Vec::with_capacity(row_len);
    for row in 0..row_len {
      let salt = (row as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15);
      seed_li.push(salt | 1);
    }
    Self {
      width,
      row_len,
      seed_li,
      count_li: vec![0; width * row_len],
    }
  }

  /// Number of counters per row.
  pub const fn width(&self) -> usize {
    self.width
  }

  /// Number of hash rows.
  pub const fn row_len(&self) -> usize {
    self.row_len
  }

  fn index(&self, row: usize, key: &[u8]) -> Option<usize> {
    let seed = *self.seed_li.get(row)?;
    let mut hasher = IHasher::new();
    hasher.write(&seed.to_le_bytes());
    hasher.write(key);
    let hash = hasher.finish();
    Some(row * self.width + (hash as usize % self.width))
  }

  /// Adds `count` occurrences of `key`.
  pub fn add(&mut self, key: &[u8], count: u32) {
    for row in 0..self.row_len {
      if let Some(index) = self.index(row, key)
        && let Some(slot) = self.count_li.get_mut(index)
      {
        *slot = slot.saturating_add(count);
      }
    }
  }

  /// Estimates the occurrences of `key`.
  pub fn estimate(&self, key: &[u8]) -> u32 {
    let mut min = u32::MAX;
    for row in 0..self.row_len {
      if let Some(index) = self.index(row, key)
        && let Some(value) = self.count_li.get(index)
      {
        min = min.min(*value);
      }
    }
    if min == u32::MAX { 0 } else { min }
  }
}

/// Canonical byte key of one float value.
///
/// `-0.0` compares equal to `0.0`, so both must hash to the same counter row.
fn cms_key(value: f64) -> [u8; 8] {
  (value + 0.0).to_be_bytes()
}

/// Largest decimal precision TiKV 9 `MyDecimal` represents.
const MAX_TIKV_NUMERIC_PREC: u16 = 38;
/// Largest decimal scale TiKV 9 `MyDecimal` represents.
const MAX_TIKV_NUMERIC_SCALE: u16 = 30;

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
  /// Frequency sketch for equality estimates.
  pub sketch: Option<CountMinSketch>,
}

impl ColumnStat {
  /// Builds statistics from samples.
  pub fn from_sample(kind: SqlType, sample_li: &[f64], row_cnt: u64, bucket_cnt: usize) -> Self {
    let mut sample: Vec<f64> = sample_li
      .iter()
      .copied()
      .filter(|value| !value.is_nan())
      .collect();
    sample.sort_by(|left, right| left.partial_cmp(right).unwrap_or(Ordering::Equal));
    let histogram = Histogram::from_sorted(&sample, bucket_cnt);
    let mut sketch = CountMinSketch::new(2_048, 4);
    let mut ndv = 0u64;
    let mut prev: Option<f64> = None;
    for value in &sample {
      sketch.add(&cms_key(*value), 1);
      // `-0.0 == 0.0`, so a plain comparison folds both signed zeros.
      if prev.is_none_or(|prev| prev != *value) {
        ndv = ndv.saturating_add(1);
        prev = Some(*value);
      }
    }
    let sample_cnt = sample.len() as u64;
    let null_frac = if row_cnt > sample_cnt {
      1.0 - sample_cnt as f64 / row_cnt as f64
    } else {
      0.0
    };
    Self {
      kind,
      numeric_prec: None,
      numeric_scale: None,
      ndv: ndv.max(1),
      null_frac: null_frac.clamp(0.0, 1.0),
      histogram: Some(histogram),
      sketch: Some(sketch),
    }
  }

  /// Estimated fraction of rows equal to `value`.
  pub fn selectivity_eq(&self, value: f64) -> f64 {
    let non_null = 1.0 - self.null_frac;
    let estimate = if let Some(sketch) = &self.sketch {
      let sample_cnt = self
        .histogram
        .as_ref()
        .map_or(self.ndv, |histogram| histogram.total.max(1));
      let hit_cnt = sketch.estimate(&cms_key(value)) as f64;
      if hit_cnt > 0.0 {
        hit_cnt / sample_cnt as f64
      } else {
        1.0 / self.ndv.max(1) as f64
      }
    } else {
      1.0 / self.ndv.max(1) as f64
    };
    (estimate * non_null).clamp(0.0, 1.0)
  }

  /// Estimated fraction of rows inside `[low, high]`.
  pub fn selectivity_range(&self, low: Option<f64>, high: Option<f64>) -> f64 {
    let non_null = 1.0 - self.null_frac;
    self.histogram.as_ref().map_or(0.33, |histogram| {
      histogram.selectivity_range(low, high) * non_null
    })
  }

  /// Whether `numeric` values stay inside the TiKV `MyDecimal` domain.
  pub fn numeric_safe(&self) -> bool {
    self.kind != SqlType::Numeric
      || matches!(
        (self.numeric_prec, self.numeric_scale),
        (Some(prec), Some(scale))
          if prec <= MAX_TIKV_NUMERIC_PREC && scale <= MAX_TIKV_NUMERIC_SCALE
      )
  }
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

  /// Cardinality after one equality predicate.
  pub fn eq_row_cnt(&self, column: usize, value: f64) -> f64 {
    self
      .column(column)
      .map_or(self.row_cnt as f64 * 0.1, |stat| {
        self.row_cnt as f64 * stat.selectivity_eq(value)
      })
  }

  /// Cardinality after one range predicate.
  pub fn range_row_cnt(&self, column: usize, low: Option<f64>, high: Option<f64>) -> f64 {
    self
      .column(column)
      .map_or(self.row_cnt as f64 / 3.0, |stat| {
        self.row_cnt as f64 * stat.selectivity_range(low, high)
      })
  }

  /// Selectivity of an equi-join on two columns.
  pub fn join_selectivity(&self, left: usize, right: usize, other: &Self) -> f64 {
    let left_ndv = self.column(left).map_or(1, |stat| stat.ndv.max(1));
    let right_ndv = other.column(right).map_or(1, |stat| stat.ndv.max(1));
    (1.0 / left_ndv.max(right_ndv) as f64).clamp(1e-9, 1.0)
  }
}
