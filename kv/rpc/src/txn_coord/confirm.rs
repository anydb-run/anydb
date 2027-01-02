//! Bounded deferred 2PC participant confirmation queue with eviction tracking.

use std::collections::VecDeque;

use hlc_clock::HlcTs;
use ihash::{HashMap, HashMapExt};

type PendingConfirmKey = (u64, HlcTs);

const PENDING_CONFIRM_CAP: usize = 4096;

pub(super) struct PendingConfirmEntry {
  pub(super) primary_key: Vec<u8>,
  pub(super) txn_id: u64,
  pub(super) start_ts: HlcTs,
  pub(super) shard_li: Vec<u64>,
}

pub(super) struct PendingConfirmQueue {
  order: VecDeque<PendingConfirmKey>,
  entries: HashMap<PendingConfirmKey, PendingConfirmEntry>,
  evicted_cnt: u64,
}

impl PendingConfirmQueue {
  pub(super) fn new() -> Self {
    Self {
      order: VecDeque::new(),
      entries: HashMap::new(),
      evicted_cnt: 0,
    }
  }

  pub(super) fn len(&self) -> usize {
    self.entries.len()
  }

  pub(super) fn evicted_cnt(&self) -> u64 {
    self.evicted_cnt
  }

  fn evict_oldest(&mut self) {
    while let Some(key) = self.order.pop_front() {
      if self.entries.remove(&key).is_some() {
        self.evicted_cnt = self.evicted_cnt.saturating_add(1);
        return;
      }
    }
  }

  pub(super) fn push(&mut self, entry: PendingConfirmEntry) {
    let key = (entry.txn_id, entry.start_ts);
    if let Some(existing) = self.entries.get_mut(&key) {
      for &shard_id in &entry.shard_li {
        if !existing.shard_li.contains(&shard_id) {
          existing.shard_li.push(shard_id);
        }
      }
      return;
    }
    if self.entries.len() >= PENDING_CONFIRM_CAP {
      self.evict_oldest();
    }
    self.entries.insert(key, entry);
    self.order.push_back(key);
  }

  pub(super) fn pop_front(&mut self) -> Option<PendingConfirmEntry> {
    while let Some(key) = self.order.pop_front() {
      if let Some(entry) = self.entries.remove(&key) {
        return Some(entry);
      }
    }
    None
  }
}
