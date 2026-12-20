//! Lightweight statistics: equi-height histograms and Count-Min Sketches.
//!
//! `ANALYZE` periodically publishes these rows into `SYS_STATS`. The optimizer
//! only needs selectivity and cardinality estimates, so the model stays small
//! and allocation-free per estimate.

use core::{cmp::Ordering, hash::Hasher};

use anydb_base::SqlType;
use ihash::IHasher;

/// Number of most-common values retained per column by `ANALYZE`.
///
/// TiDB keeps `TopN(K=100)`, so equality estimates for skewed keys come from
/// exact frequencies instead of a bucket average.
pub const TOP_N_K: usize = 100;

/// One equi-height histogram over `f64` values.
#[derive(Debug, Clone, PartialEq)]
pub struct Histogram {
  /// Upper bound of each bucket, ascending.
  pub bound_li: Vec<f64>,
  /// Rows covered by each bucket.
  pub count_li: Vec<u64>,
  /// Smallest sampled value: the true lower end of bucket zero.
  pub lower: Option<f64>,
  /// Total number of sampled rows.
  pub total: u64,
}

/// One memcomparable bucket with an explicit lower and upper boundary.
///
/// The bounds are encoded key bytes, so the bucket covers strings, UUIDs and
/// decimals without a lossy `f64` projection. `repeat` counts values equal to
/// `upper`, and `ndv` is the distinct count inside the bucket; both let an
/// equality estimate avoid spreading a point mass over the whole width.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HistogramBucket {
  /// Inclusive lower bound key bytes.
  pub lower: Vec<u8>,
  /// Inclusive upper bound key bytes.
  pub upper: Vec<u8>,
  /// Rows covered by this bucket.
  pub count: u64,
  /// Rows equal to `upper`.
  pub repeat: u64,
  /// Distinct values inside the bucket.
  pub ndv: u64,
}

/// Equi-height histogram over memcomparable byte boundaries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ByteHistogram {
  /// Buckets in ascending key order.
  pub bucket_li: Vec<HistogramBucket>,
  /// Total number of sampled rows.
  pub total: u64,
}

impl ByteHistogram {
  /// Builds an equi-height histogram from unsorted key samples.
  pub fn equi_height(mut sample_li: Vec<Vec<u8>>, bucket_cnt: usize) -> Self {
    sample_li.sort_unstable();
    Self::from_sorted(&sample_li, bucket_cnt)
  }

  /// Builds an equi-height histogram from ascending, non-empty key samples.
  pub fn from_sorted(sample_li: &[Vec<u8>], bucket_cnt: usize) -> Self {
    let total = sample_li.len() as u64;
    if sample_li.is_empty() || bucket_cnt == 0 {
      return Self {
        bucket_li: Vec::new(),
        total,
      };
    }
    let bucket_cnt = bucket_cnt.min(sample_li.len());
    let mut bucket_li = Vec::with_capacity(bucket_cnt);
    for bucket in 0..bucket_cnt {
      let start = bucket * sample_li.len() / bucket_cnt;
      let end = ((bucket + 1) * sample_li.len()) / bucket_cnt;
      let (Some(lower), Some(upper)) = (sample_li.get(start), sample_li.get(end.saturating_sub(1)))
      else {
        continue;
      };
      let count = end.saturating_sub(start) as u64;
      let repeat = sample_li
        .get(start..end)
        .map_or(0, |slice| slice.iter().filter(|key| *key == upper).count())
        as u64;
      let ndv = sample_li
        .get(start..end)
        .map_or(1, |slice| {
          slice
            .iter()
            .enumerate()
            .filter(|(index, key)| *index == 0 || slice.get(index - 1) != Some(*key))
            .count()
        })
        .max(1) as u64;
      bucket_li.push(HistogramBucket {
        lower: lower.clone(),
        upper: upper.clone(),
        count,
        repeat,
        ndv,
      });
    }
    Self { bucket_li, total }
  }

  /// Estimated fraction of rows equal to `key`.
  pub fn selectivity_eq(&self, key: &[u8]) -> f64 {
    if self.total == 0 {
      return 0.0;
    }
    let idx = self
      .bucket_li
      .partition_point(|bucket| bucket.upper.as_slice() < key);
    let Some(bucket) = self.bucket_li.get(idx) else {
      return 0.0;
    };
    if key < bucket.lower.as_slice() {
      return 0.0;
    }
    if key == bucket.upper.as_slice() && bucket.repeat > 0 {
      return (bucket.repeat as f64 / self.total as f64).clamp(0.0, 1.0);
    }
    // Spread the remaining rows over the bucket's distinct values.
    let residual = bucket.count.saturating_sub(bucket.repeat).max(1);
    (residual as f64 / bucket.ndv.max(1) as f64 / self.total as f64).clamp(0.0, 1.0)
  }

  /// Estimated fraction of rows inside `[low, high]`.
  ///
  /// A `None` bound is open-ended. A bucket partially overlapping the interval
  /// contributes its overlapping share instead of being skipped.
  pub fn selectivity_range(&self, low: Option<&[u8]>, high: Option<&[u8]>) -> f64 {
    if self.total == 0 || self.bucket_li.is_empty() {
      return 0.0;
    }
    if let (Some(low), Some(high)) = (low, high)
      && low > high
    {
      return 0.0;
    }
    if let (Some(low), Some(high)) = (low, high)
      && low == high
    {
      return self.selectivity_eq(low);
    }
    let start = low.map_or(0, |bound| {
      self
        .bucket_li
        .partition_point(|bucket| bucket.upper.as_slice() < bound)
    });
    let end = high.map_or(self.bucket_li.len(), |bound| {
      self
        .bucket_li
        .partition_point(|bucket| bucket.lower.as_slice() <= bound)
    });
    if start >= end {
      return 0.0;
    }
    let mut hit = 0.0_f64;
    for bucket in &self.bucket_li[start..end] {
      // Key bytes are not arithmetic; a fully covered bucket counts whole and a
      // partially covered bucket uses its distinct count as the width proxy.
      let fully_covered = low.is_none_or(|low| low <= bucket.lower.as_slice())
        && high.is_none_or(|high| high >= bucket.upper.as_slice());
      hit += if fully_covered {
        bucket.count as f64
      } else {
        // Half-open partial overlap: one boundary falls inside the bucket, so
        // the share stays fractional instead of truncating to a whole bucket.
        bucket.count as f64 / bucket.ndv.max(1) as f64
      };
    }
    (hit / self.total as f64).clamp(0.0, 1.0)
  }
}

/// Exact frequencies of the most common values of one column.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopN {
  /// `(key bytes, occurrence count)` in descending frequency order.
  pub item_li: Vec<(Vec<u8>, u64)>,
  /// Total number of sampled rows the frequencies are relative to.
  pub total: u64,
}

impl TopN {
  /// Builds a `TopN` from `(key, count)` pairs, keeping the `k` heaviest.
  ///
  /// Ties break on the key bytes so the result is deterministic across sample
  /// order. Zero counts are dropped: they carry no selectivity information.
  pub fn from_count_li(mut count_li: Vec<(Vec<u8>, u64)>, k: usize, total: u64) -> Self {
    count_li.retain(|(_, count)| *count > 0);
    count_li
      .sort_unstable_by(|left, right| right.1.cmp(&left.1).then_with(|| left.0.cmp(&right.0)));
    count_li.truncate(k);
    Self {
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
    if self.total == 0 {
      return None;
    }
    self
      .count(key)
      .map(|count| (count as f64 / self.total as f64).clamp(0.0, 1.0))
  }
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
    let lower = sample_li.first().copied();
    if sample_li.is_empty() || bucket_cnt == 0 {
      return Self {
        bound_li: Vec::new(),
        count_li: Vec::new(),
        lower,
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
      lower,
      total,
    }
  }

  /// Estimated fraction of rows equal to `value`.
  ///
  /// Bucket zero spans from the sampled minimum to its upper bound, so a
  /// value below the sampled minimum no longer inherits the whole bucket as a
  /// point mass. A value above the last bound reuses the last bucket density,
  /// keeping a non-zero estimate for fresh keys instead of collapsing to
  /// zero. A bucket whose endpoints coincide covers one repeated value and
  /// contributes its exact frequency.
  pub fn selectivity_eq(&self, value: f64) -> f64 {
    if self.total == 0 {
      return 0.0;
    }
    let Some(last) = self.bound_li.last().copied() else {
      return 0.0;
    };
    let index = if value > last {
      self.bound_li.len() - 1
    } else {
      let Some(index) = self.bound_li.iter().position(|high| value <= *high) else {
        return 0.0;
      };
      index
    };
    let count = self.count_li.get(index).copied().unwrap_or(0) as f64;
    let high = self.bound_li[index];
    let low = if index == 0 {
      self.lower
    } else {
      self.bound_li.get(index - 1).copied()
    };
    let width = high - low.unwrap_or(high);
    if width.is_finite() && width > 0.0 {
      ((count / width) / self.total as f64).clamp(0.0, 1.0)
    } else if value == high {
      // A zero-width bucket holds one repeated value: the equality is exact.
      (count / self.total as f64).clamp(0.0, 1.0)
    } else {
      0.0
    }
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
      // Bucket zero spans from the sampled minimum; later buckets span from
      // the previous upper bound.
      let bucket_low = if index == 0 {
        self.lower.unwrap_or(*bucket_high)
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
  pub byte_histogram: Option<ByteHistogram>,
  /// Exact heavy-hitter frequencies for skewed equality estimates.
  pub top_n: Option<TopN>,
  /// Physical ordering of the column relative to its key order, in `[-1, 1]`.
  ///
  /// A value near `1` means index order and table order agree, so an index
  /// range scan reads few random pages; a value near `0` means a lookup is
  /// scattered and costs a full row fetch per hit.
  pub correlation: f64,
  /// Frequency sketch for equality estimates.
  pub sketch: Option<CountMinSketch>,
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
    Self {
      kind,
      numeric_prec: None,
      numeric_scale: None,
      ndv: ndv.max(1),
      null_frac: null_frac_of(null_cnt, row_cnt),
      histogram: Some(histogram),
      byte_histogram: None,
      top_n: None,
      correlation: 0.0,
      sketch: Some(sketch),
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
    let correlation = correlation_of(&sample_li);
    let mut sorted = sample_li.clone();
    sorted.sort_unstable();
    let byte_histogram = ByteHistogram::from_sorted(&sorted, bucket_cnt);
    let mut count_li: Vec<(Vec<u8>, u64)> = Vec::new();
    for key in &sorted {
      match count_li.last_mut() {
        Some((value, count)) if value == key => *count = count.saturating_add(1),
        _ => count_li.push((key.clone(), 1)),
      }
    }
    let ndv = count_li.len() as u64;
    let top_n = TopN::from_count_li(count_li, TOP_N_K, sorted.len() as u64);
    Self {
      kind,
      numeric_prec: None,
      numeric_scale: None,
      ndv: ndv.max(1),
      null_frac: null_frac_of(null_cnt, row_cnt),
      histogram: None,
      byte_histogram: Some(byte_histogram),
      top_n: Some(top_n),
      correlation,
      sketch: None,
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

  /// Estimated fraction of rows equal to `key`.
  ///
  /// `TopN` wins for a retained heavy hitter; otherwise the byte histogram
  /// averages the value over its bucket, and a column without a byte
  /// histogram falls back to the uniform `1 / ndv` estimate.
  pub fn selectivity_eq_bytes(&self, key: &[u8]) -> f64 {
    let non_null = 1.0 - self.null_frac;
    let estimate = self
      .top_n
      .as_ref()
      .and_then(|top_n| top_n.selectivity_eq(key))
      .or_else(|| {
        self
          .byte_histogram
          .as_ref()
          .map(|histogram| histogram.selectivity_eq(key))
      })
      .unwrap_or_else(|| 1.0 / self.ndv.max(1) as f64);
    (estimate * non_null).clamp(0.0, 1.0)
  }

  /// Estimated fraction of rows inside the byte-key interval `[low, high]`.
  pub fn selectivity_range_bytes(&self, low: Option<&[u8]>, high: Option<&[u8]>) -> f64 {
    let non_null = 1.0 - self.null_frac;
    self.byte_histogram.as_ref().map_or(0.33, |histogram| {
      histogram.selectivity_range(low, high) * non_null
    })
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

/// Rank correlation between physical row order and key order.
///
/// Returns `1` for a sorted column, `-1` for a reversed one and `0` for an
/// uncorrelated shuffle. Uses Spearman's rank correlation with average ranks
/// for ties, computed via the Pearson correlation of position and value ranks
/// so duplicate values remain accurate across the full `[-1, 1]` range.
fn correlation_of(sample_li: &[Vec<u8>]) -> f64 {
  let n = sample_li.len();
  if n <= 1 {
    return 1.0;
  }
  let mut order_li: Vec<usize> = (0..n).collect();
  order_li.sort_unstable_by(|left, right| sample_li[*left].cmp(&sample_li[*right]));
  let mut rank_li = vec![0.0_f64; n];
  let mut start = 0usize;
  while start < n {
    let mut end = start + 1;
    while end < n && sample_li[order_li[end]] == sample_li[order_li[start]] {
      end += 1;
    }
    // Average rank across tied positions `[start, end)`.
    let avg_rank = (start + end - 1) as f64 * 0.5;
    for &index in &order_li[start..end] {
      rank_li[index] = avg_rank;
    }
    start = end;
  }
  let mean = (n - 1) as f64 * 0.5;
  let mut cov = 0.0_f64;
  let mut var_x = 0.0_f64;
  let mut var_y = 0.0_f64;
  for (position, &rank) in rank_li.iter().enumerate() {
    let dx = position as f64 - mean;
    let dy = rank - mean;
    cov += dx * dy;
    var_x += dx * dx;
    var_y += dy * dy;
  }
  if var_y == 0.0 {
    return 1.0;
  }
  let denom = (var_x * var_y).sqrt();
  if denom == 0.0 {
    return 1.0;
  }
  (cov / denom).clamp(-1.0, 1.0)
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
