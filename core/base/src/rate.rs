//! Keyed sliding-window rate limiting.
//!
//! Each key keeps at most `limit` timestamps, so memory is bounded by the
//! configured quota instead of by traffic. Timestamps are caller-supplied
//! nanoseconds, which lets the same limiter serve a mock clock in tests and the
//! runtime monotonic clock in production without an internal clock read.

use core::{hash::Hash, time::Duration};
use std::collections::VecDeque;

use ihash::{HashMap, HashMapExt};

/// Sliding-window limiter keyed by any hashable identity.
#[derive(Debug)]
pub struct WindowRateLimiter<K> {
  limit: u32,
  window_ns: u64,
  accepted: HashMap<K, VecDeque<u64>>,
}

impl<K: Eq + Hash> WindowRateLimiter<K> {
  /// Builds a limiter accepting at most `limit` events per `window`.
  ///
  /// A zero window is clamped to one nanosecond so the limiter still makes
  /// progress instead of rejecting every event.
  pub fn new(limit: u32, window: Duration) -> Self {
    let window_ns = u64::try_from(window.as_nanos()).unwrap_or(u64::MAX).max(1);
    Self {
      limit,
      window_ns,
      accepted: HashMap::new(),
    }
  }

  /// Maximum events accepted inside one window.
  #[inline]
  pub const fn limit(&self) -> u32 {
    self.limit
  }

  /// Window width in nanoseconds.
  #[inline]
  pub const fn window_ns(&self) -> u64 {
    self.window_ns
  }

  /// Number of tracked keys.
  #[inline]
  pub fn len(&self) -> usize {
    self.accepted.len()
  }

  /// Whether no key is tracked.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.accepted.is_empty()
  }

  /// Records one event at `now_ns` and reports whether it is allowed.
  pub fn allow(&mut self, key: K, now_ns: u64) -> bool {
    if self.limit == 0 {
      return false;
    }
    let window_ns = self.window_ns;
    let entry = self.accepted.entry(key).or_default();
    while entry
      .front()
      .is_some_and(|stamp| now_ns.saturating_sub(*stamp) >= window_ns)
    {
      entry.pop_front();
    }
    if entry.len() >= self.limit as usize {
      return false;
    }
    entry.push_back(now_ns);
    true
  }

  /// Events recorded for `key` inside the current window.
  pub fn count(&mut self, key: &K, now_ns: u64) -> u32 {
    let window_ns = self.window_ns;
    let Some(entry) = self.accepted.get_mut(key) else {
      return 0;
    };
    while entry
      .front()
      .is_some_and(|stamp| now_ns.saturating_sub(*stamp) >= window_ns)
    {
      entry.pop_front();
    }
    u32::try_from(entry.len()).unwrap_or(u32::MAX)
  }

  /// Drops expired timestamps for every key.
  pub fn prune(&mut self, now_ns: u64) {
    let window_ns = self.window_ns;
    self.accepted.retain(|_, entry| {
      while entry
        .front()
        .is_some_and(|stamp| now_ns.saturating_sub(*stamp) >= window_ns)
      {
        entry.pop_front();
      }
      !entry.is_empty()
    });
  }

  /// Forgets every event recorded for `key`.
  #[inline]
  pub fn remove(&mut self, key: &K) -> bool {
    self.accepted.remove(key).is_some()
  }

  /// Drops every key and its history.
  #[inline]
  pub fn clear(&mut self) {
    self.accepted.clear();
  }
}
