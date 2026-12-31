//! Bounded local writer lifecycle tracking shared by pack and multipart copy paths.

use std::collections::VecDeque;

use ihash::{HashSet, HashSetExt};

/// Default bound on retired writer identifiers retained per thread.
const DEFAULT_DROPPED_WRITER_CAP: usize = 64;

/// Tracks live local writer identifiers alongside a bounded FIFO of retired ones.
pub struct WriterLifecycleTracker {
  local: HashSet<u64>,
  dropped: VecDeque<u64>,
  dropped_set: HashSet<u64>,
  dropped_cap: usize,
}

impl Default for WriterLifecycleTracker {
  fn default() -> Self {
    Self::with_dropped_cap(DEFAULT_DROPPED_WRITER_CAP)
  }
}

impl WriterLifecycleTracker {
  /// Creates a tracker retaining at most `dropped_cap` retired writer identifiers.
  pub fn with_dropped_cap(dropped_cap: usize) -> Self {
    Self {
      local: HashSet::new(),
      dropped: VecDeque::new(),
      dropped_set: HashSet::new(),
      dropped_cap,
    }
  }

  /// Registers `writer_id` as a live local writer.
  pub fn register(&mut self, writer_id: u64) {
    self.local.insert(writer_id);
  }

  /// Clears the live flag of `writer_id` without recording it as retired.
  pub fn forget_local(&mut self, writer_id: u64) {
    self.local.remove(&writer_id);
  }

  /// Records `writer_id` as retired, bounding the retained identifier set.
  pub fn mark_dropped(&mut self, writer_id: u64) {
    if self.dropped_cap == 0 || !self.dropped_set.insert(writer_id) {
      return;
    }
    self.dropped.push_back(writer_id);
    while self.dropped.len() > self.dropped_cap {
      if let Some(evicted) = self.dropped.pop_front() {
        self.dropped_set.remove(&evicted);
      }
    }
  }

  /// Clears the live flag of `writer_id` and records it as retired.
  pub fn unregister(&mut self, writer_id: u64) {
    self.local.remove(&writer_id);
    self.mark_dropped(writer_id);
  }

  /// Returns `true` if `writer_id` is currently a live local writer.
  pub fn is_local(&self, writer_id: u64) -> bool {
    self.local.contains(&writer_id)
  }

  /// Returns `true` if `writer_id` was retired and is no longer live locally.
  pub fn is_known_dropped(&self, writer_id: u64) -> bool {
    !self.local.contains(&writer_id) && self.dropped_set.contains(&writer_id)
  }

  /// Returns `true` if `writer_id` is live locally or was recently retired.
  pub fn is_known_local_or_dropped(&self, writer_id: u64) -> bool {
    self.local.contains(&writer_id) || self.dropped_set.contains(&writer_id)
  }
}
