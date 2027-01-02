//! Bounded early-outcome ring with explicit in-flight key tracking and abandonment.

use std::collections::VecDeque;

use anydb_spi_cluster::{DriverResult as SpiDriverResult, DropReason, LeaseGrant, ValueKey};
use ihash::{HashMap, HashSet};

/// Outcome stored for a completed local lease proposal ticket, atomically carrying the
/// granted lease and monotonic renewal sequence number.
pub type TicketOutcome = Result<SpiDriverResult<Option<(LeaseGrant, u64)>>, DropReason>;

const MAX_ABANDONED_KEYS: usize = 1024;

/// Bounded O(1)-lookup FIFO ring caching committed ticket outcomes that arrive
/// before the local proposer inserts its wait slot.
#[derive(Default)]
pub struct EarlyOutcomeRing {
  map: HashMap<ValueKey, (TicketOutcome, u64)>,
  order: VecDeque<(ValueKey, u64)>,
  tracked: HashSet<ValueKey>,
  abandoned_set: HashSet<ValueKey>,
  abandoned_order: VecDeque<ValueKey>,
  next_seq: u64,
}

impl EarlyOutcomeRing {
  pub(super) fn clear(&mut self) {
    self.map.clear();
    self.order.clear();
    self.tracked.clear();
    self.abandoned_set.clear();
    self.abandoned_order.clear();
    self.next_seq = 0;
  }

  /// Marks `key` as an active in-flight proposal whose outcome must not be evicted by untracked entries.
  pub fn track(&mut self, key: ValueKey) {
    self.abandoned_set.remove(&key);
    self.tracked.insert(key);
  }

  /// Releases tracking for `key` once consumed or finished.
  pub fn untrack(&mut self, key: ValueKey) {
    self.tracked.remove(&key);
  }

  /// Marks `key` as abandoned/canceled so any cached or late outcome is discarded without evicting
  /// healthy tracked entries.
  pub fn abandon(&mut self, key: ValueKey) {
    self.tracked.remove(&key);
    self.map.remove(&key);
    if self.abandoned_set.insert(key) {
      while self.abandoned_order.len() >= MAX_ABANDONED_KEYS {
        if let Some(old) = self.abandoned_order.pop_front() {
          self.abandoned_set.remove(&old);
        }
      }
      self.abandoned_order.push_back(key);
    }
  }

  /// Removes and returns the outcome cached for `key`, if any.
  pub fn take(&mut self, key: ValueKey) -> Option<TicketOutcome> {
    self.tracked.remove(&key);
    self.map.remove(&key).map(|(outcome, _)| outcome)
  }

  /// Inserts `outcome` for `key` while keeping the ring bounded by `cap`.
  ///
  /// Abandoned keys are ignored, and untracked entries never evict explicitly tracked live keys.
  pub fn insert(&mut self, key: ValueKey, outcome: TicketOutcome, cap: usize) {
    if self.abandoned_set.contains(&key) {
      return;
    }
    if let Some((prev, _)) = self.map.get_mut(&key) {
      *prev = outcome;
      return;
    }
    if cap == 0 {
      return;
    }
    let key_tracked = self.tracked.contains(&key);
    let mut deferred_tracked = Vec::new();
    while self.map.len() >= cap {
      let Some((oldest, seq)) = self.order.pop_front() else {
        break;
      };
      if !self
        .map
        .get(&oldest)
        .is_some_and(|(_, current_seq)| *current_seq == seq)
      {
        continue;
      }
      if self.tracked.contains(&oldest) && !key_tracked {
        deferred_tracked.push((oldest, seq));
        continue;
      }
      self.map.remove(&oldest);
      self.tracked.remove(&oldest);
    }
    for entry in deferred_tracked {
      self.order.push_back(entry);
    }
    if self.map.len() >= cap && !key_tracked {
      return;
    }
    if self.order.len() >= cap.saturating_mul(2) {
      self.order.retain(|(k, seq)| {
        self
          .map
          .get(k)
          .is_some_and(|(_, current_seq)| current_seq == seq)
      });
    }
    let seq = self.next_seq;
    self.next_seq = self.next_seq.wrapping_add(1);
    self.map.insert(key, (outcome, seq));
    self.order.push_back((key, seq));
  }

  /// Returns the number of cached outcomes currently retained.
  #[must_use]
  pub fn len(&self) -> usize {
    self.map.len()
  }

  /// Returns `true` when no outcomes are cached.
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.map.is_empty()
  }

  /// Returns the number of queued insertion-order entries.
  #[must_use]
  pub fn order_len(&self) -> usize {
    self.order.len()
  }
}
