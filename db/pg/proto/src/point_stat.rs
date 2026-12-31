//! Per-core logarithmic microsecond histograms for point-lookup stages.
//!
//! The histogram lives in thread-local storage because every PG worker core is
//! pinned to one reactor thread. Recording touches only `Cell` words and a
//! fixed log-bucket index, so it never allocates, formats a string or logs.

use core::{array::from_fn, cell::Cell};
use std::time::Instant;

use anydb_base::now_instant;

/// Number of point-lookup shapes tracked separately (`=` and batch `IN`).
pub(crate) const POINT_KIND_CNT: usize = 2;
/// Number of timed point-lookup stages.
pub(crate) const POINT_STAGE_CNT: usize = 5;
/// Number of logarithmic microsecond buckets (one exact zero bucket plus
/// 24 exact octaves with 8 sub-buckets each).
pub(crate) const POINT_STAGE_BUCKET_CNT: usize = 193;
/// Highest octave tracked before clamping into the last bucket.
const MAX_BUCKET_EXP: usize = 23;
/// Number of mantissa sub-buckets inside one octave.
const SUB_BUCKET_CNT: usize = 8;
/// Bits used by one sub-bucket.
const SUB_BUCKET_BITS: usize = 3;

/// Query shape attributed by the point-lookup fast path.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum PointKind {
  /// Single-key point `=` lookup.
  Eq,
  /// Multi-key batch `IN` / `= ANY(...)` lookup.
  In,
}

impl PointKind {
  /// All shapes in export order.
  pub const ALL: [Self; POINT_KIND_CNT] = [Self::Eq, Self::In];

  /// Dense index used by histogram arrays.
  #[inline]
  pub const fn index(self) -> usize {
    match self {
      Self::Eq => 0,
      Self::In => 1,
    }
  }

  /// Stable Prometheus label value.
  #[inline]
  pub const fn as_str(self) -> &'static str {
    match self {
      Self::Eq => "eq",
      Self::In => "in",
    }
  }
}

/// One timed stage of a point lookup.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum PointStage {
  /// Reading the request frame from the wire.
  WireRead,
  /// Resolving the cached point plan and its key probes.
  PlanProbe,
  /// Routing keys and performing the KV read/RPC.
  KvRouteRpc,
  /// Encoding projected rows into the flat result buffer.
  RowEncode,
  /// Flushing the response frames to the wire.
  WireFlush,
}

impl PointStage {
  /// All stages in export order.
  pub const ALL: [Self; POINT_STAGE_CNT] = [
    Self::WireRead,
    Self::PlanProbe,
    Self::KvRouteRpc,
    Self::RowEncode,
    Self::WireFlush,
  ];

  /// Dense index used by histogram arrays.
  #[inline]
  pub const fn index(self) -> usize {
    match self {
      Self::WireRead => 0,
      Self::PlanProbe => 1,
      Self::KvRouteRpc => 2,
      Self::RowEncode => 3,
      Self::WireFlush => 4,
    }
  }

  /// Stable Prometheus label value.
  #[inline]
  pub const fn as_str(self) -> &'static str {
    match self {
      Self::WireRead => "wire_read",
      Self::PlanProbe => "plan_probe",
      Self::KvRouteRpc => "kv_route_rpc",
      Self::RowEncode => "row_encode",
      Self::WireFlush => "wire_flush",
    }
  }
}

/// Maps a microsecond duration to its logarithmic bucket index.
#[inline]
#[must_use]
pub fn bucket_index(micros: u64) -> usize {
  if micros == 0 {
    return 0;
  }
  let exp = (63 - micros.leading_zeros()) as usize;
  if exp > MAX_BUCKET_EXP {
    return POINT_STAGE_BUCKET_CNT - 1;
  }
  let frac = if exp >= SUB_BUCKET_BITS {
    micros >> (exp - SUB_BUCKET_BITS)
  } else {
    micros << (SUB_BUCKET_BITS - exp)
  };
  let sub = (frac & (SUB_BUCKET_CNT as u64 - 1)) as usize;
  1 + exp * SUB_BUCKET_CNT + sub
}

/// Returns an upper-bound microsecond value for one bucket index.
#[inline]
#[must_use]
pub fn bucket_upper_us(index: usize) -> u64 {
  if index == 0 {
    return 0;
  }
  let last = POINT_STAGE_BUCKET_CNT - 1;
  let idx = index.min(last).saturating_sub(1);
  let exp = idx / SUB_BUCKET_CNT;
  let sub = idx % SUB_BUCKET_CNT;
  let sub_cnt = SUB_BUCKET_CNT as u64;
  let numerator = (sub_cnt + sub as u64 + 1) << exp;
  numerator.saturating_add(sub_cnt - 1) / sub_cnt
}

/// Converts an [`Instant`] start into saturated microseconds.
///
/// The end point is projected from the executor clock domain instead of the
/// host clock so virtual-clock tests observe deterministic stage durations.
#[inline]
#[must_use]
pub fn elapsed_micros(start: Instant) -> u64 {
  u64::try_from(now_instant().saturating_duration_since(start).as_micros()).unwrap_or(u64::MAX)
}

/// Immutable snapshot of one histogram.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PointStageSnapshot {
  /// Bucket counts indexed by `[kind][stage][bucket]`.
  pub bucket_li: [[[u64; POINT_STAGE_BUCKET_CNT]; POINT_STAGE_CNT]; POINT_KIND_CNT],
}

impl PointStageSnapshot {
  /// Total samples recorded for one shape and stage.
  #[must_use]
  pub fn sample_cnt(&self, kind: PointKind, stage: PointStage) -> u64 {
    self.bucket_li[kind.index()][stage.index()]
      .iter()
      .fold(0_u64, |acc, &cnt| acc.saturating_add(cnt))
  }

  /// Approximate percentile in microseconds from the logarithmic buckets.
  #[must_use]
  pub fn quantile_us(&self, kind: PointKind, stage: PointStage, percentile: u8) -> u64 {
    let counts = &self.bucket_li[kind.index()][stage.index()];
    let total = counts
      .iter()
      .fold(0_u64, |acc, &cnt| acc.saturating_add(cnt));
    if total == 0 || percentile == 0 {
      return 0;
    }
    let target = total
      .saturating_mul(u64::from(percentile.min(100)))
      .saturating_add(99)
      / 100;
    let mut accum = 0_u64;
    for (bucket, &cnt) in counts.iter().enumerate() {
      accum = accum.saturating_add(cnt);
      if accum >= target {
        return bucket_upper_us(bucket);
      }
    }
    bucket_upper_us(POINT_STAGE_BUCKET_CNT - 1)
  }
}

impl Default for PointStageSnapshot {
  fn default() -> Self {
    Self {
      bucket_li: [[[0; POINT_STAGE_BUCKET_CNT]; POINT_STAGE_CNT]; POINT_KIND_CNT],
    }
  }
}

/// Single-core lock-free logarithmic microsecond histogram.
pub struct PointStageHistogram {
  bucket_li: [[[Cell<u64>; POINT_STAGE_BUCKET_CNT]; POINT_STAGE_CNT]; POINT_KIND_CNT],
  total: Cell<u64>,
}

impl PointStageHistogram {
  /// Creates a zeroed histogram.
  #[must_use]
  pub fn new() -> Self {
    Self {
      bucket_li: from_fn(|_| from_fn(|_| from_fn(|_| Cell::new(0)))),
      total: Cell::new(0),
    }
  }

  /// Records one elapsed duration in microseconds.
  #[inline]
  pub fn record(&self, kind: PointKind, stage: PointStage, micros: u64) {
    let bucket = bucket_index(micros);
    let cell = &self.bucket_li[kind.index()][stage.index()][bucket];
    cell.set(cell.get().saturating_add(1));
    self.total.set(self.total.get().saturating_add(1));
  }

  /// Copies all counters into an immutable snapshot.
  #[must_use]
  pub fn snapshot(&self) -> PointStageSnapshot {
    let mut out = PointStageSnapshot::default();
    for (kind_idx, kind_row) in self.bucket_li.iter().enumerate() {
      for (stage_idx, stage_row) in kind_row.iter().enumerate() {
        for (bucket_idx, cell) in stage_row.iter().enumerate() {
          if let Some(slot) = out
            .bucket_li
            .get_mut(kind_idx)
            .and_then(|row| row.get_mut(stage_idx))
            .and_then(|stage| stage.get_mut(bucket_idx))
          {
            *slot = cell.get();
          }
        }
      }
    }
    out
  }

  /// Clears every bucket and the total sample counter.
  pub fn reset(&self) {
    for kind_row in &self.bucket_li {
      for stage_row in kind_row {
        for cell in stage_row {
          cell.set(0);
        }
      }
    }
    self.total.set(0);
  }

  /// Total samples across every shape and stage.
  #[inline]
  #[must_use]
  pub fn total(&self) -> u64 {
    self.total.get()
  }
}

impl Default for PointStageHistogram {
  fn default() -> Self {
    Self::new()
  }
}

thread_local! {
  /// Histogram owned by the current single-core worker thread.
  static POINT_STAGE_HIST: PointStageHistogram = PointStageHistogram::new();
}

/// Records one point-lookup stage duration on the current core.
#[inline]
pub fn record_point_stage(kind: PointKind, stage: PointStage, micros: u64) {
  POINT_STAGE_HIST.with(|hist| hist.record(kind, stage, micros));
}

/// Snapshots the current core's point-lookup stage histogram.
#[must_use]
pub fn snapshot_point_stage() -> PointStageSnapshot {
  POINT_STAGE_HIST.with(PointStageHistogram::snapshot)
}

/// Total point-lookup stage samples recorded on the current core.
#[inline]
#[must_use]
pub fn point_stage_total() -> u64 {
  POINT_STAGE_HIST.with(PointStageHistogram::total)
}

/// Clears the current core's point-lookup stage histogram.
pub fn reset_point_stage() {
  POINT_STAGE_HIST.with(PointStageHistogram::reset);
}
