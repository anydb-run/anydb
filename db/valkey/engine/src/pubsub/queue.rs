//! Bounded FIFO ring queue with byte accounting for subscriber push frames.

use super::frame::PubSubFrame;
use crate::ring_queue::RingQueue;

/// Per-subscriber push queue bounded by both frame count and wire byte budget.
pub(super) struct SubQueue {
  ring: RingQueue<PubSubFrame>,
  bytes: usize,
  max_bytes: usize,
}

impl SubQueue {
  pub(super) const fn new(max_msgs: usize, max_bytes: usize) -> Self {
    Self {
      ring: RingQueue::new(max_msgs),
      bytes: 0,
      max_bytes,
    }
  }

  pub(super) const fn len(&self) -> usize {
    self.ring.len()
  }

  pub(super) const fn bytes(&self) -> usize {
    self.bytes
  }

  pub(super) fn front(&self) -> Option<&PubSubFrame> {
    self.ring.front()
  }

  /// Attempts to enqueue `frame`, returning `false` if either bound would be exceeded.
  pub(super) fn try_push(&mut self, frame: PubSubFrame) -> bool {
    let cost = frame.budget_bytes();
    let Some(next_bytes) = self.bytes.checked_add(cost) else {
      return false;
    };
    if next_bytes > self.max_bytes {
      return false;
    }
    if !self.ring.push(frame) {
      return false;
    }
    self.bytes = next_bytes;
    true
  }

  pub(super) fn pop(&mut self) -> Option<PubSubFrame> {
    let frame = self.ring.pop()?;
    self.bytes = self.bytes.saturating_sub(frame.budget_bytes());
    Some(frame)
  }

  pub(super) fn retain(&mut self, mut keep: impl FnMut(&PubSubFrame) -> bool) {
    let count = self.ring.len();
    for _ in 0..count {
      let Some(frame) = self.pop() else {
        break;
      };
      if keep(&frame) {
        let cost = frame.budget_bytes();
        if self.ring.push(frame) {
          self.bytes = self.bytes.saturating_add(cost);
        }
      }
    }
  }

  pub(super) fn clear(&mut self) {
    self.ring.clear();
    self.bytes = 0;
  }
}
