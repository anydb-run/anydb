//! Internal `PessLockInner` state, O(1) hash slot index, deadlock DFS, and heap expiry.

use core::{cmp::Reverse, task::Waker};
use std::collections::{BTreeSet, BinaryHeap, VecDeque};

use anydb_spi_kv::LockMode;
use anydb_spi_type::{Epoch, ShardId};
use hio_exec::try_now_ms;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use super::{AcquireKeyCtx, collect_wakers_for_key, modes_conflict};

const DEFAULT_LEASE_TTL_MS: u64 = 30_000;
const HEAP_COMPACT_SLACK: usize = 128;

pub(super) type HeldByTxnMap = HashMap<(u64, ShardId), HashSet<Vec<u8>>>;
pub(super) type ShardKeySlotMap = HashMap<ShardId, HashMap<Vec<u8>, KeySlot>>;
pub(super) type ExpiryHeap = BinaryHeap<Reverse<(u64, u64, ShardId, Vec<u8>)>>;

#[derive(Debug, Clone)]
pub(super) struct KeyLock {
  pub(super) txn_id: u64,
  pub(super) mode: LockMode,
  pub(super) primary: Vec<u8>,
  pub(super) epoch: Option<Epoch>,
  pub(super) lock_gen: u64,
  pub(super) expire_mono_ms: Option<u64>,
  pub(super) expire_cell_ms: u64,
  pub(super) granted_cell_ms: u64,
}

impl KeyLock {
  pub(super) fn is_expired(&self, mono_now_ms: Option<u64>, cell_now_ms: u64) -> bool {
    if let (Some(now), Some(exp)) = (mono_now_ms, self.expire_mono_ms)
      && now >= exp
    {
      return true;
    }
    cell_now_ms > self.granted_cell_ms && cell_now_ms >= self.expire_cell_ms
  }
}

pub(super) struct WaitEntry {
  pub(super) waiter_id: u64,
  pub(super) txn_id: u64,
  pub(super) mode: LockMode,
  pub(super) waker: Option<Waker>,
}

#[derive(Default)]
pub(super) struct KeySlot {
  pub(super) holder_li: Vec<KeyLock>,
  pub(super) waiter_li: VecDeque<WaitEntry>,
}

pub(super) struct PessLockInner {
  pub(super) slots: ShardKeySlotMap,
  pub(super) shard_keys: HashMap<ShardId, BTreeSet<Vec<u8>>>,
  pub(super) shard_epochs: HashMap<ShardId, HashMap<Option<Epoch>, usize>>,
  pub(super) held_by_txn: HeldByTxnMap,
  pub(super) waiting_on: HashMap<u64, (ShardId, Vec<u8>)>,
  pub(super) mono_heap: ExpiryHeap,
  pub(super) cell_heap: ExpiryHeap,
  pub(super) next_waiter_id: u64,
  pub(super) next_lock_gen: u64,
  pub(super) active_slot_cnt: usize,
  pub(super) total_waiter_cnt: usize,
  pub(super) live_lock_cnt: usize,
  pub(super) probe_cnt: u64,
}

impl PessLockInner {
  pub(super) fn new() -> Self {
    Self {
      slots: HashMap::new(),
      shard_keys: HashMap::new(),
      shard_epochs: HashMap::new(),
      held_by_txn: HashMap::new(),
      waiting_on: HashMap::new(),
      mono_heap: BinaryHeap::new(),
      cell_heap: BinaryHeap::new(),
      next_waiter_id: 1,
      next_lock_gen: 1,
      active_slot_cnt: 0,
      total_waiter_cnt: 0,
      live_lock_cnt: 0,
      probe_cnt: 0,
    }
  }

  #[inline]
  pub(super) fn bump_probe(&mut self, n: u64) {
    self.probe_cnt = self.probe_cnt.saturating_add(n);
  }

  pub(super) fn dec_shard_epoch(&mut self, shard: ShardId, epoch: Option<Epoch>) {
    if let Some(ep_map) = self.shard_epochs.get_mut(&shard) {
      if let Some(cnt) = ep_map.get_mut(&epoch) {
        *cnt = cnt.saturating_sub(1);
        if *cnt == 0 {
          ep_map.remove(&epoch);
        }
      }
      if ep_map.is_empty() {
        self.shard_epochs.remove(&shard);
      }
    }
  }

  pub(super) fn inc_shard_epoch(&mut self, shard: ShardId, epoch: Option<Epoch>) {
    *self
      .shard_epochs
      .entry(shard)
      .or_default()
      .entry(epoch)
      .or_insert(0) += 1;
  }

  pub(super) fn cleanup_key_if_empty(&mut self, shard: ShardId, key: &[u8]) {
    let remove_key = self
      .slots
      .get(&shard)
      .and_then(|m| m.get(key))
      .is_some_and(|s| s.holder_li.is_empty() && s.waiter_li.is_empty());
    if !remove_key {
      return;
    }
    if let Some(m) = self.slots.get_mut(&shard) {
      m.remove(key);
      if m.is_empty() {
        self.slots.remove(&shard);
      }
    }
    if let Some(key_set) = self.shard_keys.get_mut(&shard) {
      key_set.remove(key);
      if key_set.is_empty() {
        self.shard_keys.remove(&shard);
      }
    }
  }

  pub(super) fn remove_held_by_txn(&mut self, txn_id: u64, shard: ShardId, key: &[u8]) {
    if let Some(set) = self.held_by_txn.get_mut(&(txn_id, shard)) {
      set.remove(key);
      if set.is_empty() {
        self.held_by_txn.remove(&(txn_id, shard));
      }
    }
  }

  fn compact_heaps_if_needed(&mut self) {
    let limit = self
      .live_lock_cnt
      .saturating_mul(2)
      .saturating_add(HEAP_COMPACT_SLACK);
    if self.mono_heap.len() <= limit && self.cell_heap.len() <= limit {
      return;
    }
    self.mono_heap.clear();
    self.cell_heap.clear();
    for (&shard, m) in &self.slots {
      for (key, slot) in m {
        for h in &slot.holder_li {
          if let Some(exp_mono) = h.expire_mono_ms {
            self
              .mono_heap
              .push(Reverse((exp_mono, h.lock_gen, shard, key.clone())));
          }
          self
            .cell_heap
            .push(Reverse((h.expire_cell_ms, h.lock_gen, shard, key.clone())));
        }
      }
    }
  }

  pub(super) fn grant_lock(&mut self, ctx: &AcquireKeyCtx<'_>) -> Option<LockMode> {
    let ttl = if ctx.lease_ttl_ms == 0 {
      DEFAULT_LEASE_TTL_MS
    } else {
      ctx.lease_ttl_ms
    };
    let expire_mono_ms = try_now_ms().ok().map(|now| now.saturating_add(ttl));
    let expire_cell_ms = ctx.cell_now_ms.saturating_add(ttl);
    let lock_gen = self.next_lock_gen;
    self.next_lock_gen = self.next_lock_gen.wrapping_add(1).max(1);

    let key_vec = ctx.key.to_vec();
    let shard_map = self.slots.entry(ctx.shard).or_default();
    let is_new_slot = !shard_map.contains_key(ctx.key);
    let existing_prev = if let Some(slot) = shard_map.get_mut(ctx.key)
      && let Some(existing) = slot.holder_li.iter_mut().find(|h| h.txn_id == ctx.txn_id)
    {
      let prev = existing.mode;
      let old_epoch = existing.epoch;
      if ctx.mode == LockMode::Exclusive {
        existing.mode = LockMode::Exclusive;
      }
      existing.primary.clear();
      existing.primary.extend_from_slice(ctx.primary);
      existing.epoch = ctx.epoch;
      existing.lock_gen = lock_gen;
      existing.expire_mono_ms = expire_mono_ms;
      existing.expire_cell_ms = expire_cell_ms;
      existing.granted_cell_ms = ctx.cell_now_ms;
      if old_epoch != ctx.epoch {
        self.dec_shard_epoch(ctx.shard, old_epoch);
        self.inc_shard_epoch(ctx.shard, ctx.epoch);
      }
      Some(Some(prev))
    } else {
      None
    };

    if let Some(prev_opt) = existing_prev {
      if let Some(exp_mono) = expire_mono_ms {
        self
          .mono_heap
          .push(Reverse((exp_mono, lock_gen, ctx.shard, key_vec.clone())));
      }
      self
        .cell_heap
        .push(Reverse((expire_cell_ms, lock_gen, ctx.shard, key_vec)));
      self.compact_heaps_if_needed();
      return prev_opt;
    }

    if is_new_slot {
      self
        .shard_keys
        .entry(ctx.shard)
        .or_default()
        .insert(key_vec.clone());
    }
    let slot = self
      .slots
      .entry(ctx.shard)
      .or_default()
      .entry(key_vec.clone())
      .or_default();
    if slot.holder_li.is_empty() {
      self.active_slot_cnt += 1;
    }
    slot.holder_li.push(KeyLock {
      txn_id: ctx.txn_id,
      mode: ctx.mode,
      primary: ctx.primary.to_vec(),
      epoch: ctx.epoch,
      lock_gen,
      expire_mono_ms,
      expire_cell_ms,
      granted_cell_ms: ctx.cell_now_ms,
    });
    self.live_lock_cnt += 1;
    self.inc_shard_epoch(ctx.shard, ctx.epoch);
    self
      .held_by_txn
      .entry((ctx.txn_id, ctx.shard))
      .or_default()
      .insert(key_vec.clone());
    if let Some(exp_mono) = expire_mono_ms {
      self
        .mono_heap
        .push(Reverse((exp_mono, lock_gen, ctx.shard, key_vec.clone())));
    }
    self
      .cell_heap
      .push(Reverse((expire_cell_ms, lock_gen, ctx.shard, key_vec)));
    self.compact_heaps_if_needed();
    None
  }

  pub(super) fn would_deadlock(
    &self,
    shard: ShardId,
    waiter_txn: u64,
    target_key: &[u8],
    mode: LockMode,
  ) -> bool {
    let mut stack = Vec::new();
    let mut visited = HashSet::new();

    if let Some(slot) = self.slots.get(&shard).and_then(|m| m.get(target_key)) {
      for h in &slot.holder_li {
        if h.txn_id != waiter_txn && modes_conflict(h.mode, mode) {
          stack.push(h.txn_id);
        }
      }
      for w in &slot.waiter_li {
        if w.txn_id != waiter_txn && modes_conflict(w.mode, mode) {
          stack.push(w.txn_id);
        }
      }
    }

    while let Some(cur) = stack.pop() {
      if cur == waiter_txn {
        return true;
      }
      if !visited.insert(cur) {
        continue;
      }
      let Some((blocked_shard, blocked_key)) = self.waiting_on.get(&cur) else {
        continue;
      };
      let Some(slot) = self
        .slots
        .get(blocked_shard)
        .and_then(|m| m.get(blocked_key))
      else {
        continue;
      };
      let cur_mode = slot
        .waiter_li
        .iter()
        .find(|w| w.txn_id == cur)
        .map_or(LockMode::Exclusive, |w| w.mode);
      for h in &slot.holder_li {
        if h.txn_id != cur && modes_conflict(h.mode, cur_mode) {
          stack.push(h.txn_id);
        }
      }
      for w in &slot.waiter_li {
        if w.txn_id == cur {
          break;
        }
        if modes_conflict(w.mode, cur_mode) {
          stack.push(w.txn_id);
        }
      }
    }
    false
  }

  pub(super) fn remove_waiter(
    &mut self,
    shard: ShardId,
    key: &[u8],
    waiter_id: u64,
    txn_id: u64,
  ) -> Vec<Waker> {
    if self
      .waiting_on
      .get(&txn_id)
      .is_some_and(|(s, k)| *s == shard && k.as_slice() == key)
    {
      self.waiting_on.remove(&txn_id);
    }
    let w = if let Some(slot) = self.slots.get_mut(&shard).and_then(|m| m.get_mut(key)) {
      let before = slot.waiter_li.len();
      slot.waiter_li.retain(|w| w.waiter_id != waiter_id);
      let removed = before.saturating_sub(slot.waiter_li.len());
      self.total_waiter_cnt = self.total_waiter_cnt.saturating_sub(removed);
      collect_wakers_for_key(slot)
    } else {
      Vec::new()
    };
    self.cleanup_key_if_empty(shard, key);
    w
  }

  pub(super) fn revert_change(
    &mut self,
    shard: ShardId,
    txn_id: u64,
    key: &[u8],
    prev_mode: Option<LockMode>,
  ) -> Vec<Waker> {
    let mut removed_epoch = None;
    let w = if let Some(slot) = self.slots.get_mut(&shard).and_then(|m| m.get_mut(key)) {
      match prev_mode {
        None => {
          let was_non_empty = !slot.holder_li.is_empty();
          let mut i = 0;
          while i < slot.holder_li.len() {
            if slot.holder_li[i].txn_id == txn_id {
              let h = slot.holder_li.swap_remove(i);
              removed_epoch = Some(h.epoch);
              self.live_lock_cnt = self.live_lock_cnt.saturating_sub(1);
            } else {
              i += 1;
            }
          }
          if was_non_empty && slot.holder_li.is_empty() {
            self.active_slot_cnt = self.active_slot_cnt.saturating_sub(1);
          }
        }
        Some(old_mode) => {
          if let Some(h) = slot.holder_li.iter_mut().find(|h| h.txn_id == txn_id) {
            h.mode = old_mode;
          }
        }
      }
      collect_wakers_for_key(slot)
    } else {
      Vec::new()
    };
    if let Some(ep) = removed_epoch {
      self.dec_shard_epoch(shard, ep);
      self.remove_held_by_txn(txn_id, shard, key);
    }
    self.cleanup_key_if_empty(shard, key);
    w
  }

  fn expire_if_matching(
    &mut self,
    shard: ShardId,
    key: &[u8],
    gen_id: u64,
    now_pair: (Option<u64>, u64),
    wakers: &mut Vec<Waker>,
  ) {
    let (mono_now_ms, cell_now_ms) = now_pair;
    let mut expired_li: Vec<(u64, Option<Epoch>)> = Vec::new();
    if let Some(slot) = self.slots.get_mut(&shard).and_then(|m| m.get_mut(key)) {
      self.probe_cnt = self.probe_cnt.saturating_add(1);
      let was_non_empty = !slot.holder_li.is_empty();
      let mut i = 0;
      while i < slot.holder_li.len() {
        if slot.holder_li[i].lock_gen == gen_id
          && slot.holder_li[i].is_expired(mono_now_ms, cell_now_ms)
        {
          let h = slot.holder_li.swap_remove(i);
          expired_li.push((h.txn_id, h.epoch));
          self.live_lock_cnt = self.live_lock_cnt.saturating_sub(1);
        } else {
          i += 1;
        }
      }
      if !expired_li.is_empty() {
        if was_non_empty && slot.holder_li.is_empty() {
          self.active_slot_cnt = self.active_slot_cnt.saturating_sub(1);
        }
        wakers.extend(collect_wakers_for_key(slot));
      }
    }
    for (txn_id, ep) in expired_li {
      self.dec_shard_epoch(shard, ep);
      self.remove_held_by_txn(txn_id, shard, key);
    }
    self.cleanup_key_if_empty(shard, key);
  }

  pub(super) fn purge_expired(&mut self, mono_now_ms: Option<u64>, cell_now_ms: u64) -> Vec<Waker> {
    let mut wakers = Vec::new();
    if let Some(mono_now) = mono_now_ms {
      while let Some(Reverse((exp, _, _, _))) = self.mono_heap.peek() {
        if *exp > mono_now {
          break;
        }
        let Some(Reverse((_, gen_id, shard, key))) = self.mono_heap.pop() else {
          break;
        };
        self.expire_if_matching(shard, &key, gen_id, (mono_now_ms, cell_now_ms), &mut wakers);
      }
    }
    while let Some(Reverse((exp, _, _, _))) = self.cell_heap.peek() {
      if *exp > cell_now_ms {
        break;
      }
      let Some(Reverse((_, gen_id, shard, key))) = self.cell_heap.pop() else {
        break;
      };
      self.expire_if_matching(shard, &key, gen_id, (mono_now_ms, cell_now_ms), &mut wakers);
    }
    wakers
  }

  pub(super) fn evict_mismatched_key_epoch(
    &mut self,
    shard: ShardId,
    key: &[u8],
    live_epoch: Epoch,
  ) -> Vec<Waker> {
    let mut evicted: Vec<(u64, Option<Epoch>)> = Vec::new();
    if let Some(slot) = self.slots.get_mut(&shard).and_then(|m| m.get_mut(key)) {
      let was_non_empty = !slot.holder_li.is_empty();
      let mut i = 0;
      while i < slot.holder_li.len() {
        if slot.holder_li[i].epoch.is_some_and(|ep| ep != live_epoch) {
          let h = slot.holder_li.swap_remove(i);
          evicted.push((h.txn_id, h.epoch));
          self.live_lock_cnt = self.live_lock_cnt.saturating_sub(1);
        } else {
          i += 1;
        }
      }
      if !evicted.is_empty() {
        if was_non_empty && slot.holder_li.is_empty() {
          self.active_slot_cnt = self.active_slot_cnt.saturating_sub(1);
        }
        let w = collect_wakers_for_key(slot);
        for (txn_id, ep) in evicted {
          self.dec_shard_epoch(shard, ep);
          self.remove_held_by_txn(txn_id, shard, key);
        }
        self.cleanup_key_if_empty(shard, key);
        return w;
      }
    }
    Vec::new()
  }

  pub(super) fn purge_shard_matching<F>(
    &mut self,
    shard: ShardId,
    mut should_evict: F,
    wake_waiters: bool,
  ) -> Vec<Waker>
  where
    F: FnMut(Option<Epoch>) -> bool,
  {
    let Some(keys) = self
      .shard_keys
      .get(&shard)
      .map(|s| s.iter().cloned().collect::<Vec<_>>())
    else {
      return Vec::new();
    };
    let mut wakers = Vec::new();
    for key in keys {
      let mut removed: Vec<(u64, Option<Epoch>)> = Vec::new();
      if let Some(slot) = self.slots.get_mut(&shard).and_then(|m| m.get_mut(&key)) {
        self.probe_cnt = self.probe_cnt.saturating_add(1);
        let was_non_empty = !slot.holder_li.is_empty();
        let mut i = 0;
        while i < slot.holder_li.len() {
          if should_evict(slot.holder_li[i].epoch) {
            let h = slot.holder_li.swap_remove(i);
            removed.push((h.txn_id, h.epoch));
            self.live_lock_cnt = self.live_lock_cnt.saturating_sub(1);
          } else {
            i += 1;
          }
        }
        if !removed.is_empty() && was_non_empty && slot.holder_li.is_empty() {
          self.active_slot_cnt = self.active_slot_cnt.saturating_sub(1);
        }
        if !removed.is_empty() || wake_waiters {
          for w in &mut slot.waiter_li {
            if let Some(waker) = w.waker.take() {
              wakers.push(waker);
            }
          }
        }
      }
      for (txn_id, ep) in removed {
        self.dec_shard_epoch(shard, ep);
        self.remove_held_by_txn(txn_id, shard, &key);
      }
      self.cleanup_key_if_empty(shard, &key);
    }
    wakers
  }

  pub(super) fn purge_stale_shards<F>(&mut self, mut is_stale: F) -> Vec<Waker>
  where
    F: FnMut(ShardId, Option<Epoch>) -> bool,
  {
    let shards: Vec<ShardId> = self.shard_keys.keys().copied().collect();
    let mut wakers = Vec::new();
    for shard in shards {
      let whole_stale = is_stale(shard, None);
      let any_epoch_stale = self
        .shard_epochs
        .get(&shard)
        .is_some_and(|m| m.keys().any(|&ep| is_stale(shard, ep)));
      if !whole_stale && !any_epoch_stale {
        continue;
      }
      wakers.extend(self.purge_shard_matching(shard, |ep| is_stale(shard, ep), whole_stale));
    }
    wakers
  }

  pub(super) fn unlock_keys_inner(
    &mut self,
    shard: ShardId,
    txn_id: u64,
    key_li: &[Vec<u8>],
  ) -> Vec<Waker> {
    let mut out = Vec::new();
    for key in key_li {
      let mut removed_epoch = None;
      if let Some(slot) = self.slots.get_mut(&shard).and_then(|m| m.get_mut(key)) {
        self.probe_cnt = self.probe_cnt.saturating_add(1);
        let was_non_empty = !slot.holder_li.is_empty();
        let mut i = 0;
        while i < slot.holder_li.len() {
          if slot.holder_li[i].txn_id == txn_id {
            let h = slot.holder_li.swap_remove(i);
            removed_epoch = Some(h.epoch);
            self.live_lock_cnt = self.live_lock_cnt.saturating_sub(1);
          } else {
            i += 1;
          }
        }
        if removed_epoch.is_some() {
          if was_non_empty && slot.holder_li.is_empty() {
            self.active_slot_cnt = self.active_slot_cnt.saturating_sub(1);
          }
          out.extend(collect_wakers_for_key(slot));
        }
      }
      if let Some(ep) = removed_epoch {
        self.dec_shard_epoch(shard, ep);
        self.remove_held_by_txn(txn_id, shard, key);
      }
      self.cleanup_key_if_empty(shard, key);
    }
    out
  }

  pub(super) fn release_txn_shard_inner(&mut self, shard: ShardId, txn_id: u64) -> Vec<Waker> {
    let Some(held_keys) = self.held_by_txn.remove(&(txn_id, shard)) else {
      return Vec::new();
    };
    let mut out = Vec::new();
    for key in held_keys {
      let mut removed_epoch = None;
      if let Some(slot) = self.slots.get_mut(&shard).and_then(|m| m.get_mut(&key)) {
        self.probe_cnt = self.probe_cnt.saturating_add(1);
        let was_non_empty = !slot.holder_li.is_empty();
        let mut i = 0;
        while i < slot.holder_li.len() {
          if slot.holder_li[i].txn_id == txn_id {
            let h = slot.holder_li.swap_remove(i);
            removed_epoch = Some(h.epoch);
            self.live_lock_cnt = self.live_lock_cnt.saturating_sub(1);
          } else {
            i += 1;
          }
        }
        if removed_epoch.is_some() {
          if was_non_empty && slot.holder_li.is_empty() {
            self.active_slot_cnt = self.active_slot_cnt.saturating_sub(1);
          }
          out.extend(collect_wakers_for_key(slot));
        }
      }
      if let Some(ep) = removed_epoch {
        self.dec_shard_epoch(shard, ep);
      }
      self.cleanup_key_if_empty(shard, &key);
    }
    out
  }
}
