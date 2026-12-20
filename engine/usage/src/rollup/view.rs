//! Pure bounded observation view for `/v1/usage` and `/metrics`.
//!
//! Contains only the four bounded LRU observation windows and zero pending
//! billing maps, so an admin reader never pays for or saturates flush queues
//! and never accumulates `dropped_pending_cnt`.

use anydb_base::{EngineKind, OrgScope, UsageSlice};

use super::{
  CounterLru, DEFAULT_USAGE_CAP, InternalKey, MAX_LRU_CAP,
  util::{bounded, counter_get, merge_counter, reclaimed},
};
use crate::{
  bucket::{BucketKind, UsageCounter, UsageKey},
  error::{Error, Result},
};

/// Pure bounded observation windows without any pending billing maps.
pub struct UsageView {
  realtime: CounterLru<UsageKey>,
  recent_hourly: CounterLru<(UsageKey, u64)>,
  recent_daily: CounterLru<(UsageKey, u64)>,
  internal_realtime: CounterLru<InternalKey>,
}

impl Default for UsageView {
  fn default() -> Self {
    Self::new()
  }
}

impl UsageView {
  /// Creates an empty observation view with default bounded capacities.
  #[inline]
  #[must_use]
  pub fn new() -> Self {
    Self {
      realtime: reclaimed(DEFAULT_USAGE_CAP),
      recent_hourly: reclaimed(DEFAULT_USAGE_CAP),
      recent_daily: reclaimed(DEFAULT_USAGE_CAP),
      internal_realtime: reclaimed(DEFAULT_USAGE_CAP),
    }
  }

  /// Creates an empty observation view with explicit bounded capacities.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Capacity`] when any capacity is zero or exceeds the LRU limit.
  pub fn with_caps(realtime_cap: usize, recent_cap: usize, internal_cap: usize) -> Result<Self> {
    for cap in [realtime_cap, recent_cap, internal_cap] {
      if cap == 0 || cap >= MAX_LRU_CAP {
        return Err(Error::Capacity { cap });
      }
    }
    Ok(Self {
      realtime: bounded(realtime_cap)?,
      recent_hourly: bounded(recent_cap)?,
      recent_daily: bounded(recent_cap)?,
      internal_realtime: bounded(internal_cap)?,
    })
  }

  /// Records one slice into the bounded observation windows only.
  ///
  /// Returns `false` for zero, engine-less, system-org or internal slices
  /// (system/internal slices still update the bounded internal window).
  pub fn observe(&self, slice: UsageSlice) -> bool {
    if slice.is_zero() {
      return false;
    }
    let Some(key) = UsageKey::from_slice(&slice) else {
      return false;
    };
    let counter = UsageCounter::from_slice(&slice);
    let Ok(scope) = OrgScope::from_raw(slice.org_id) else {
      return false;
    };
    if scope.is_system() || slice.is_internal() {
      merge_counter(&self.internal_realtime, (key.engine, key.node_id), counter);
      return false;
    }
    let bucket_hour = BucketKind::Hourly.window_id(slice.window_start_ms);
    let bucket_day = BucketKind::Daily.window_id(slice.window_start_ms);
    self.record_billable(key, bucket_hour, bucket_day, counter);
    true
  }

  /// Updates the three billable observation LRUs directly.
  #[inline]
  pub(super) fn record_billable(
    &self,
    key: UsageKey,
    bucket_hour: u64,
    bucket_day: u64,
    counter: UsageCounter,
  ) {
    merge_counter(&self.realtime, key, counter);
    merge_counter(&self.recent_hourly, (key, bucket_hour), counter);
    merge_counter(&self.recent_daily, (key, bucket_day), counter);
  }

  /// Updates the internal observation LRU directly.
  #[inline]
  pub(super) fn record_internal(&self, key: InternalKey, counter: UsageCounter) {
    merge_counter(&self.internal_realtime, key, counter);
  }

  /// Non-billable internal counters of one engine and node.
  #[inline]
  #[must_use]
  pub fn internal_for(&self, engine: EngineKind, node_id: u64) -> Option<UsageCounter> {
    counter_get(&self.internal_realtime, &(engine, node_id))
  }

  /// Drops rolling observations older than the hourly and daily floors.
  pub fn prune_before(&self, min_hour: u64, min_day: u64) {
    let _ = self
      .recent_hourly
      .remove_where(|(_, bucket), _| *bucket < min_hour);
    let _ = self
      .recent_daily
      .remove_where(|(_, bucket), _| *bucket < min_day);
  }

  /// Snapshot of the bounded Prometheus lifetime counters.
  pub(crate) fn realtime_li(&self) -> Vec<(UsageKey, UsageCounter)> {
    let mut out = Vec::new();
    self
      .realtime
      .for_each(|key, counter| out.push((*key, *counter)));
    out
  }

  /// Snapshot of the rolling hourly query window.
  pub(crate) fn recent_hourly_li(&self) -> Vec<(UsageKey, u64, UsageCounter)> {
    let mut out = Vec::new();
    self
      .recent_hourly
      .for_each(|&(key, bucket), counter| out.push((key, bucket, *counter)));
    out
  }

  /// Snapshot of the rolling daily query window.
  pub(crate) fn recent_daily_li(&self) -> Vec<(UsageKey, u64, UsageCounter)> {
    let mut out = Vec::new();
    self
      .recent_daily
      .for_each(|&(key, bucket), counter| out.push((key, bucket, *counter)));
    out
  }

  /// Snapshot of the bounded non-billable internal counters.
  pub(crate) fn internal_li(&self) -> Vec<(InternalKey, UsageCounter)> {
    let mut out = Vec::new();
    self
      .internal_realtime
      .for_each(|key, counter| out.push((*key, *counter)));
    out
  }
}
