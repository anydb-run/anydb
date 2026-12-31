//! Equi-depth histograms for finite measurements with linear two-way merging.

mod error;

use core::num::NonZeroUsize;

pub use error::Error;

/// Sorted, strictly increasing upper bounds paired with bucket counts.
#[derive(Debug, Default, Clone, PartialEq)]
pub struct Histogram {
  lower: f64,
  bucket_li: Vec<(f64, u64)>,
  total: u64,
}

impl Histogram {
  /// Sort finite measurements in place and build up to `limit` buckets.
  pub fn build(mut sample: Vec<f64>, limit: NonZeroUsize) -> Self {
    sample.retain(|v| v.is_finite());
    sample.sort_unstable_by(f64::total_cmp);
    Self::from_sorted(&sample, limit)
  }

  /// Build from finite, ascending input. Equal upper bounds share a bucket.
  /// Only selected bounds are read in release builds. Use `build` for raw samples.
  pub fn from_sorted(sample: &[f64], limit: NonZeroUsize) -> Self {
    debug_assert!(sample.is_sorted() && sample.iter().all(|v| v.is_finite()));
    let Some(&lower) = sample.first() else {
      return Self::default();
    };
    let n = limit.get().min(sample.len());
    let mut result = Self {
      lower,
      bucket_li: Vec::with_capacity(n),
      total: sample.len() as u64,
    };
    // Increment floor(i * len / n) without a potentially overflowing product.
    let (step, extra) = (sample.len() / n, sample.len() % n);
    let (mut end, mut carry) = (0, 0);
    for _ in 0..n {
      carry += extra;
      let width = step + usize::from(carry >= n);
      if carry >= n {
        carry -= n;
      }
      end += width;
      let high = sample[end - 1];
      let count = width as u64;
      if let Some((prev, mass)) = result.bucket_li.last_mut()
        && *prev == high
      {
        *mass += count;
      } else {
        result.bucket_li.push((high, count));
      }
    }
    result
  }

  /// Reconstruct a nonempty histogram from its minimum and ordered buckets.
  pub fn restore(lower: f64, bucket_li: Vec<(f64, u64)>) -> Result<Self, Error> {
    if !lower.is_finite() || bucket_li.is_empty() || lower > bucket_li[0].0 {
      return Err(Error::InvalidBucket);
    }
    let mut prev = f64::NEG_INFINITY;
    let mut total = 0_u64;
    for &(high, count) in &bucket_li {
      if !high.is_finite() || high <= prev || count == 0 {
        return Err(Error::InvalidBucket);
      }
      total = total.checked_add(count).ok_or(Error::Overflow)?;
      prev = high;
    }
    Ok(Self {
      lower,
      bucket_li,
      total,
    })
  }

  /// Minimum of the finite measurements.
  pub fn lower(&self) -> Option<f64> {
    (!self.bucket_li.is_empty()).then_some(self.lower)
  }

  /// Sample mass.
  pub fn total(&self) -> u64 {
    self.total
  }

  /// Borrow the upper bounds with their masses, in ascending order.
  pub fn bucket_li(&self) -> &[(f64, u64)] {
    &self.bucket_li
  }

  /// Merge on the union of upper bounds. Round cumulative mass within each
  /// source bucket so rounding error does not accumulate across many cuts.
  /// Each rebinning is approximate and may depend on merge order.
  pub fn merge(&self, other: &Self, limit: NonZeroUsize) -> Result<Self, Error> {
    let total = self.total.checked_add(other.total).ok_or(Error::Overflow)?;
    if self.total == 0 && other.bucket_li.len() <= limit.get() {
      return Ok(other.clone());
    }
    if other.total == 0 && self.bucket_li.len() <= limit.get() {
      return Ok(self.clone());
    }
    let mut a = Cursor::new(self);
    let mut b = Cursor::new(other);
    let target = total.div_ceil(limit.get() as u64);
    let mut bucket_li = Vec::with_capacity(
      limit
        .get()
        .min(self.bucket_li.len() + other.bucket_li.len()),
    );
    let mut pending = 0;
    loop {
      let cut = match (a.rest.first(), b.rest.first()) {
        (Some(x), Some(y)) => x.0.min(y.0),
        (Some(x), None) | (None, Some(x)) => x.0,
        (None, None) => break,
      };
      pending += a.take(cut) + b.take(cut);
      if pending >= target || (a.rest.is_empty() && b.rest.is_empty() && pending > 0) {
        bucket_li.push((cut, pending));
        pending = 0;
      }
    }
    let lower = match (self.lower(), other.lower()) {
      (Some(x), Some(y)) => x.min(y),
      (Some(x), None) | (None, Some(x)) => x,
      (None, None) => return Ok(Self::default()),
    };
    Ok(Self {
      lower,
      bucket_li,
      total,
    })
  }

  /// Estimate point probability mass concentrated at `value` in a degenerate bucket.
  ///
  /// Returns `0.0` for points inside continuous buckets (`low < high`) or outside
  /// the sampled domain.
  pub fn point_mass(&self, value: f64) -> f64 {
    if self.total == 0 || !value.is_finite() {
      return 0.0;
    }
    let i = self.bucket_li.partition_point(|&(upper, _)| upper < value);
    let Some(&(high, count)) = self.bucket_li.get(i) else {
      return 0.0;
    };
    let low = if i == 0 {
      self.lower
    } else {
      self.bucket_li[i - 1].0
    };
    if low == high && value == high {
      count as f64 / self.total as f64
    } else {
      0.0
    }
  }

  /// Estimate within-support probability density at `value` (`mass / width` for
  /// continuous buckets, or point mass for degenerate `low == high` buckets).
  ///
  /// Returns `0.0` outside `[lower, max_upper]`.
  pub fn density(&self, value: f64) -> f64 {
    if self.total == 0 || !value.is_finite() {
      return 0.0;
    }
    let Some(&(last_high, _)) = self.bucket_li.last() else {
      return 0.0;
    };
    if value < self.lower || value > last_high {
      return 0.0;
    }
    let i = self
      .bucket_li
      .partition_point(|&(upper, _)| upper < value)
      .min(self.bucket_li.len() - 1);
    let low = if i == 0 {
      self.lower
    } else {
      self.bucket_li[i - 1].0
    };
    let (high, count) = self.bucket_li[i];
    let mass = count as f64 / self.total as f64;
    if low == high {
      if value == high { mass } else { 0.0 }
    } else {
      let width = high - low;
      if width.is_infinite() {
        (mass * 0.5) / (high * 0.5 - low * 0.5)
      } else {
        mass / width
      }
    }
  }

  /// Estimate point density, extrapolating the nearest nonzero-width
  /// edge bucket beyond the sample. A point mass matches only its value.
  pub fn selectivity_eq(&self, value: f64) -> f64 {
    if self.total == 0 || !value.is_finite() {
      return 0.0;
    }
    let i = self
      .bucket_li
      .partition_point(|&(upper, _)| upper < value)
      .min(self.bucket_li.len() - 1);
    let low = if i == 0 {
      self.lower
    } else {
      self.bucket_li[i - 1].0
    };
    let (high, count) = self.bucket_li[i];
    let mass = count as f64 / self.total as f64;
    if low == high {
      if value == high { mass } else { 0.0 }
    } else {
      let width = high - low;
      if width.is_infinite() {
        (mass * 0.5) / (high * 0.5 - low * 0.5)
      } else {
        (mass / width).min(1.0)
      }
    }
  }

  /// Estimate the probability mass in a closed interval under a uniform within-bucket model.
  pub fn selectivity_range(&self, low: Option<f64>, high: Option<f64>) -> f64 {
    let low = low.unwrap_or(f64::NEG_INFINITY);
    let high = high.unwrap_or(f64::INFINITY);
    if low.is_nan() || high.is_nan() || low > high || self.total == 0 {
      return 0.0;
    }
    if low == high {
      return self.point_mass(low);
    }
    let mut hit = 0.;
    let i = self.bucket_li.partition_point(|&(upper, _)| upper < low);
    let mut begin = if i == 0 {
      self.lower
    } else {
      self.bucket_li[i - 1].0
    };
    for &(end, count) in &self.bucket_li[i..] {
      if high < begin {
        break;
      }
      let share = if begin == end {
        1.0
      } else {
        fraction(begin, end, high) - fraction(begin, end, low)
      };
      hit += share * count as f64;
      begin = end;
    }
    (hit / self.total as f64).min(1.0)
  }
}

fn fraction(low: f64, high: f64, cut: f64) -> f64 {
  if cut <= low {
    return 0.0;
  }
  if cut >= high {
    return 1.0;
  }
  let width = high - low;
  if width.is_infinite() {
    (cut * 0.5 - low * 0.5) / (high * 0.5 - low * 0.5)
  } else {
    (cut - low) / width
  }
}

struct Cursor<'a> {
  low: f64,
  rest: &'a [(f64, u64)],
  used: u64,
}

impl<'a> Cursor<'a> {
  fn new(hist: &'a Histogram) -> Self {
    Self {
      low: hist.lower,
      rest: &hist.bucket_li,
      used: 0,
    }
  }

  fn take(&mut self, cut: f64) -> u64 {
    let Some((&(high, count), tail)) = self.rest.split_first() else {
      return 0;
    };
    if high == cut || high.is_nan() {
      let left = count - self.used;
      self.used = 0;
      self.low = high;
      self.rest = tail;
      return left;
    }
    if cut <= self.low {
      return 0;
    }
    // A sampled upper bound is an observation. Earlier cuts may not consume
    // its last row, even when rounding makes the interpolated share one.
    let used = ((fraction(self.low, high, cut) * count as f64).round() as u64).min(count - 1);
    let delta = used - self.used;
    self.used = used;
    delta
  }
}
