//! Dynamic-capacity FIFO ghost history backed by an `ihash::HashMap` and `VecDeque`.

use std::collections::VecDeque;

use ihash::{Entry, HashMap, HashMapExt};

const INITIAL_GHOST_RESERVE: usize = 1024;
const MAX_GHOST_CAP: usize = 1 << 20;

#[inline]
fn clamp_ghost_cap(target: usize) -> usize {
  target.min(MAX_GHOST_CAP)
}

pub struct Ghost {
  map: HashMap<u64, u32>,
  queue: VecDeque<(u64, u32)>,
  cap: usize,
  seq: u32,
}

impl Ghost {
  #[inline]
  pub fn new(cap: usize) -> Self {
    Self {
      map: HashMap::new(),
      queue: VecDeque::new(),
      cap: clamp_ghost_cap(cap),
      seq: 0,
    }
  }

  #[inline]
  pub fn len(&self) -> usize {
    self.map.len()
  }

  #[inline]
  pub fn set_cap(&mut self, cap: usize) {
    self.cap = clamp_ghost_cap(cap);
    self.evict_excess();
    if self.queue.len() > self.cap.saturating_mul(2) {
      self.compact();
    }
    if self.queue.capacity() > self.cap.saturating_mul(4) {
      self.queue.shrink_to(self.cap.saturating_mul(2));
    }
  }

  #[inline]
  pub fn take(&mut self, hash: u64) -> bool {
    if self.map.is_empty() {
      return false;
    }
    self.map.remove(&hash).is_some()
  }

  pub fn push(&mut self, hash: u64) {
    if self.cap == 0 {
      return;
    }
    if self.queue.is_empty() && self.map.capacity() < self.cap {
      let initial = self.cap.min(INITIAL_GHOST_RESERVE);
      self.map.reserve(initial);
      self.queue.reserve_exact(initial);
    }
    let seq = match self.map.entry(hash) {
      Entry::Occupied(_) => return,
      Entry::Vacant(vacant) => {
        self.seq = self.seq.wrapping_add(1);
        let seq = self.seq;
        vacant.insert(seq);
        seq
      }
    };
    self.queue.push_back((hash, seq));
    self.evict_excess();
    if self.queue.len() > self.cap.saturating_mul(2) {
      self.compact();
    }
  }

  fn evict_excess(&mut self) {
    while self.map.len() > self.cap {
      let Some((old_hash, old_seq)) = self.queue.pop_front() else {
        break;
      };
      if let Entry::Occupied(entry) = self.map.entry(old_hash)
        && *entry.get() == old_seq
      {
        entry.remove();
      }
    }
  }

  fn compact(&mut self) {
    self
      .queue
      .retain(|&(hash, seq)| self.map.get(&hash).copied() == Some(seq));
  }

  #[inline]
  pub fn clear(&mut self) {
    self.map.clear();
    self.queue.clear();
    self.seq = 0;
    self.set_cap(0);
  }
}
