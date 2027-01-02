//! Lazily allocated bounded FIFO ring queue shared by Pub/Sub and client tracking.

const INITIAL_GROW_CAP: usize = 8;
const SHRINK_THRESHOLD: usize = 64;

/// Lazily allocated bounded FIFO ring buffer without `std::collections`.
pub(crate) struct RingQueue<T> {
  buf: Vec<Option<T>>,
  head: usize,
  len: usize,
  max_cap: usize,
}

impl<T> RingQueue<T> {
  pub(crate) const fn new(max_cap: usize) -> Self {
    Self {
      buf: Vec::new(),
      head: 0,
      len: 0,
      max_cap,
    }
  }

  pub(crate) const fn len(&self) -> usize {
    self.len
  }

  pub(crate) fn front(&self) -> Option<&T> {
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

  pub(crate) fn push(&mut self, item: T) -> bool {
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

  pub(crate) fn pop(&mut self) -> Option<T> {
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

  pub(crate) fn clear(&mut self) {
    self.buf = Vec::new();
    self.head = 0;
    self.len = 0;
  }
}
