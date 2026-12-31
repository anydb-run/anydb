//! Bounded FIFO ring queue with byte accounting for subscriber push frames.

use super::frame::PubSubFrame;

const INITIAL_GROW_CAP: usize = 8;
const SHRINK_THRESHOLD: usize = 64;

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

  fn front(&self) -> Option<&T> {
    if self.len == 0 {
      return None;
    }
    self.buf.get(self.head).and_then(Option::as_ref)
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

  pub(super) fn clear(&mut self) {
    self.ring.clear();
    self.bytes = 0;
  }
}
