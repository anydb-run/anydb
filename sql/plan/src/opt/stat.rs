//! Lightweight statistics: equi-height histograms and Count-Min Sketches.
//!
//! `ANALYZE` periodically publishes these rows into `SYS_STATS`. The optimizer
//! only needs selectivity and cardinality estimates, so the model stays small
//! and allocation-free per estimate.

use core::{cmp::Ordering, hash::Hasher};

use anydb_base::SqlType;
use ihash::{HashSet, HashSetExt, IHasher};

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
      let end = ((bucket + 1) * sample_li.len()) / bucket_cnt;
      let index = end.saturating_sub(1).min(sample_li.len() - 1);
      if let Some(value) = sample_li.get(index) {
        bound_li.push(*value);
        count_li.push(end as u64 - (bucket * sample_li.len() / bucket_cnt) as u64);
      }
    }
    Self {
      bound_li,
      count_li,
      total,
    }
  }

  /// Estimated fraction of rows equal to `value`.
  pub fn selectivity_eq(&self, value: f64) -> f64 {
    if self.total == 0 {
      return 0.0;
    }
    let ndv = self.bound_li.len().max(1) as f64;
    let in_range = value >= self.bound_li.first().copied().unwrap_or(value)
      && value <= self.bound_li.last().copied().unwrap_or(value);
    if in_range { 1.0 / ndv } else { 0.0 }
  }

  /// Estimated fraction of rows inside `[low, high]`.
  pub fn selectivity_range(&self, low: Option<f64>, high: Option<f64>) -> f64 {
    if self.total == 0 {
      return 0.0;
    }
    let low = low.unwrap_or(f64::NEG_INFINITY);
    let high = high.unwrap_or(f64::INFINITY);
    if low > high {
      return 0.0;
    }
    let hit: u64 = self
      .bound_li
      .iter()
      .zip(self.count_li.iter())
      .filter(|(bound, _)| **bound >= low && **bound <= high)
      .map(|(_, count)| *count)
      .sum();
    (hit as f64 / self.total as f64).min(1.0)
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

/// Statistics of one column.
#[derive(Debug, Clone, PartialEq)]
pub struct ColumnStat {
  /// Declared type.
  pub kind: SqlType,
  /// Declared `numeric` precision, or `None` for unbounded.
  pub numeric_prec: Option<u16>,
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
  pub fn from_sample(kind: SqlType, sample_li: &[f64], _row_cnt: u64, bucket_cnt: usize) -> Self {
    let histogram = Histogram::equi_height(sample_li.to_vec(), bucket_cnt);
    let mut sketch = CountMinSketch::new(2_048, 4);
    for value in sample_li {
      sketch.add(&value.to_be_bytes(), 1);
    }
    let mut distinct = HashSet::new();
    for value in sample_li {
      distinct.insert(value.to_bits());
    }
    let ndv = u64::try_from(distinct.len()).unwrap_or(u64::MAX).max(1);
    Self {
      kind,
      numeric_prec: None,
      ndv,
      null_frac: 0.0,
      histogram: Some(histogram),
      sketch: Some(sketch),
    }
  }

  /// Estimated fraction of rows equal to `value`.
  pub fn selectivity_eq(&self, value: f64) -> f64 {
    self
      .histogram
      .as_ref()
      .map_or(1.0 / self.ndv.max(1) as f64, |histogram| {
        histogram.selectivity_eq(value)
      })
  }

  /// Estimated fraction of rows inside `[low, high]`.
  pub fn selectivity_range(&self, low: Option<f64>, high: Option<f64>) -> f64 {
    self
      .histogram
      .as_ref()
      .map_or(0.33, |histogram| histogram.selectivity_range(low, high))
  }

  /// Whether `numeric` values stay inside TiKV `MyDecimal` precision.
  pub fn numeric_safe(&self) -> bool {
    self.kind != SqlType::Numeric || matches!(self.numeric_prec, Some(prec) if prec <= 38)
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
