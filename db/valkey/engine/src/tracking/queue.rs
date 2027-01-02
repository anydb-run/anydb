//! Bounded FIFO ring queue with byte accounting and full-invalidation coalescing.

use super::frame::TrackingFrame;
use crate::ring_queue::RingQueue;

/// Result of pushing one invalidation frame into [`TrackingQueue`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum PushResult {
  /// Frame was appended normally.
  Enqueued,
  /// Queue transitioned to (or already held) a full-cache invalidation sentinel.
  CoalescedAll,
  /// Queue budget could not even hold the full-cache invalidation sentinel.
  Overflowed,
}

/// Per-client invalidation queue bounded by frame count and wire byte budget.
///
/// When either bound would be exceeded, queued key lists collapse into a single
/// [`TrackingFrame::All`] sentinel so a slow reader never silently drops an
/// invalidation.
pub(super) struct TrackingQueue {
  ring: RingQueue<TrackingFrame>,
  bytes: usize,
  max_bytes: usize,
  all_invalidated: bool,
  overflowed: bool,
}

impl TrackingQueue {
  pub(super) const fn new(max_msgs: usize, max_bytes: usize) -> Self {
    Self {
      ring: RingQueue::new(max_msgs),
      bytes: 0,
      max_bytes,
      all_invalidated: false,
      overflowed: false,
    }
  }

  pub(super) const fn len(&self) -> usize {
    self.ring.len()
  }

  pub(super) const fn is_all_invalidated(&self) -> bool {
    self.all_invalidated
  }

  pub(super) const fn is_overflowed(&self) -> bool {
    self.overflowed
  }

  pub(super) fn try_push(&mut self, frame: TrackingFrame) -> PushResult {
    if self.overflowed {
      return PushResult::Overflowed;
    }
    if self.all_invalidated {
      return PushResult::CoalescedAll;
    }
    if frame.is_all() {
      return self.collapse_to_all();
    }
    let cost = frame.budget_bytes();
    let Some(next_bytes) = self.bytes.checked_add(cost) else {
      return self.collapse_to_all();
    };
    if next_bytes > self.max_bytes {
      return self.collapse_to_all();
    }
    if !self.ring.push(frame) {
      return self.collapse_to_all();
    }
    self.bytes = next_bytes;
    PushResult::Enqueued
  }

  fn collapse_to_all(&mut self) -> PushResult {
    self.ring.clear();
    self.bytes = 0;
    let cost = TrackingFrame::All.budget_bytes();
    if cost <= self.max_bytes && self.ring.push(TrackingFrame::All) {
      self.bytes = cost;
      self.all_invalidated = true;
      PushResult::CoalescedAll
    } else {
      self.overflowed = true;
      PushResult::Overflowed
    }
  }

  pub(super) fn pop(&mut self) -> Option<TrackingFrame> {
    let frame = self.ring.pop()?;
    self.bytes = self.bytes.saturating_sub(frame.budget_bytes());
    if frame.is_all() {
      self.all_invalidated = false;
    }
    Some(frame)
  }

  pub(super) fn take_overflowed(&mut self) -> bool {
    let flag = self.overflowed;
    self.overflowed = false;
    flag
  }

  pub(super) fn clear(&mut self) {
    self.ring.clear();
    self.bytes = 0;
    self.all_invalidated = false;
    self.overflowed = false;
  }
}
