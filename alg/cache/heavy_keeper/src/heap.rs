//! Fixed-capacity min-heap tracking the top-K heaviest keys.

use alloc::{boxed::Box, vec::Vec};
use core::mem::size_of;

#[derive(Clone, Debug)]
struct Entry {
  hash: u64,
  count: u32,
  key: Box<[u8]>,
}

/// Bounded min-heap ordered by ascending estimated frequency.
#[derive(Clone, Debug)]
pub(crate) struct TopHeap {
  cap: usize,
  entry_li: Vec<Entry>,
}

impl TopHeap {
  pub(crate) fn new(cap: usize) -> Self {
    Self {
      cap,
      entry_li: Vec::with_capacity(cap),
    }
  }

  #[inline(always)]
  pub(crate) fn should_consider(&self, count: u32) -> bool {
    if self.cap == 0 || count == 0 {
      return false;
    }
    if self.entry_li.len() < self.cap {
      return true;
    }
    count > self.entry_li[0].count
  }

  /// Inserts or updates a key without allocating when already present.
  pub(crate) fn upsert(&mut self, hash: u64, count: u32, key: &[u8]) {
    if self.cap == 0 || count == 0 {
      return;
    }

    if let Some(idx) = self
      .entry_li
      .iter()
      .position(|entry| entry.hash == hash && entry.key.as_ref() == key)
    {
      let prev = self.entry_li[idx].count;
      if count > prev {
        self.entry_li[idx].count = count;
        self.sift_down(idx);
      }
      return;
    }

    if self.entry_li.len() < self.cap {
      self.entry_li.push(Entry {
        hash,
        count,
        key: Box::from(key),
      });
      self.sift_up(self.entry_li.len() - 1);
      return;
    }

    if count > self.entry_li[0].count {
      self.entry_li[0] = Entry {
        hash,
        count,
        key: Box::from(key),
      };
      self.sift_down(0);
    }
  }

  #[inline(always)]
  pub(crate) fn min_count(&self) -> u32 {
    if self.cap == 0 || self.entry_li.len() < self.cap {
      0
    } else {
      self.entry_li[0].count
    }
  }

  /// Halves every tracked count, drops zeroed entries, and rebuilds heap order.
  pub(crate) fn decay_half(&mut self) {
    for entry in &mut self.entry_li {
      entry.count >>= 1;
    }
    self.entry_li.retain(|entry| entry.count > 0);
    self.heapify();
  }

  pub(crate) fn clear(&mut self) {
    self.entry_li.clear();
  }

  pub(crate) fn top_li(&self) -> Vec<(&[u8], u32)> {
    let mut out_li: Vec<(&[u8], u32)> = self
      .entry_li
      .iter()
      .map(|entry| (entry.key.as_ref(), entry.count))
      .collect();
    out_li.sort_unstable_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(b.0)));
    out_li
  }

  #[inline(always)]
  pub(crate) fn capacity_byte(&self) -> usize {
    self.entry_li.capacity() * size_of::<Entry>()
  }

  fn heapify(&mut self) {
    let len = self.entry_li.len();
    if len <= 1 {
      return;
    }
    let mut i = len / 2;
    while i > 0 {
      i -= 1;
      self.sift_down(i);
    }
  }

  fn sift_up(&mut self, mut idx: usize) {
    while idx > 0 {
      let parent = (idx - 1) / 2;
      if self.entry_li[idx].count < self.entry_li[parent].count {
        self.entry_li.swap(idx, parent);
        idx = parent;
      } else {
        break;
      }
    }
  }

  fn sift_down(&mut self, mut idx: usize) {
    let len = self.entry_li.len();
    loop {
      let left = idx * 2 + 1;
      if left >= len {
        break;
      }
      let right = left + 1;
      let mut smallest = left;
      if right < len && self.entry_li[right].count < self.entry_li[left].count {
        smallest = right;
      }
      if self.entry_li[smallest].count < self.entry_li[idx].count {
        self.entry_li.swap(idx, smallest);
        idx = smallest;
      } else {
        break;
      }
    }
  }
}
