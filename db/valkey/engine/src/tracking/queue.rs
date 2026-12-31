//! Bounded FIFO ring queue with byte accounting and full-invalidation coalescing.

use super::frame::TrackingFrame;

const INITIAL_GROW_CAP: usize = 8;
const SHRINK_THRESHOLD: usize = 64;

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

/// Lazily allocated bounded FIFO ring buffer without `std::collections`.
struct RingQueue<T> {
  buf: Vec<Option<T>>,
  head: usize,
  len: usize,
  max_cap: usize,
}

impl<T> RingQueue<T> {
  const fn new(max_cap: usize) -> Self {
    Self {
      buf: Vec::new(),
      head: 0,
      len: 0,
      max_cap,
    }
  }

  const fn len(&self) -> usize {
    self.len
  }

  fn grow(&mut self) -> bool {
    let old_cap = self.buf.len();
    if old_cap >= self.max_cap {
      return false;
    }
    let new_cap = if old_cap == 0 {
      INITIAL_GROW_CAP.min(self.max_cap)
    } else {
      old_cap.saturating_mul(2).min(self.max_cap)
    };
    let mut next = Vec::with_capacity(new_cap);
    for offset in 0..self.len {
      let idx = (self.head + offset) % old_cap;
      next.push(self.buf[idx].take());
    }
    next.resize_with(new_cap, || None);
    self.buf = next;
    self.head = 0;
    true
  }

  fn push(&mut self, item: T) -> bool {
    if self.len >= self.max_cap {
      return false;
    }
    if self.len == self.buf.len() && !self.grow() {
      return false;
    }
    let cap = self.buf.len();
    if cap == 0 {
      return false;
    }
    let tail = (self.head + self.len) % cap;
    self.buf[tail] = Some(item);
    self.len += 1;
    true
  }

  fn pop(&mut self) -> Option<T> {
    if self.len == 0 {
      return None;
    }
    let cap = self.buf.len();
    let item = self.buf[self.head].take();
    self.head = (self.head + 1) % cap;
    self.len -= 1;
    if self.len == 0 {
      self.head = 0;
      if cap > SHRINK_THRESHOLD {
        self.buf = Vec::new();
      }
    }
    item
  }

  fn clear(&mut self) {
    self.buf = Vec::new();
    self.head = 0;
    self.len = 0;
  }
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

  pub(super) const fn bytes(&self) -> usize {
    self.bytes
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
