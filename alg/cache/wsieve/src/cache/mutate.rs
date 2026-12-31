//! Cache insertion, removal, eviction, and compaction operations for [`WSieve`].

use alloc::vec::Vec;
use core::{borrow::Borrow, hash::Hash, mem::replace};

use super::{InsertOut, NIL, Slot, WSieve, hash_of};
use crate::error::Error;

impl<K, V> WSieve<K, V>
where
  K: Hash + Eq,
{
  #[inline]
  fn index_insert(&mut self, hash: u64, idx: u32) {
    let slot_li = &self.slot_li;
    self.index.insert_unique(hash, idx, |&item| {
      slot_li
        .get(item as usize)
        .and_then(Slot::key)
        .map_or(0, hash_of)
    });
  }

  #[inline]
  fn index_remove(&mut self, hash: u64, idx: u32) {
    if let Ok(entry) = self.index.find_entry(hash, |&item| item == idx) {
      entry.remove();
    }
  }

  fn remove_at(&mut self, idx: u32) -> Option<(K, V, usize)> {
    let key_hash = self.key_at(idx).map(hash_of)?;
    self.unlink(idx);
    self.index_remove(key_hash, idx);
    let (key, value, weight) = self.take_occupied(idx)?;
    self.weight = self.weight.saturating_sub(weight);
    self.release_slot(idx);
    Some((key, value, weight))
  }

  /// Selects and removes one SIEVE victim, optionally skipping `exclude`.
  fn evict_one_inner(&mut self, exclude: Option<u32>) -> Option<(K, V, usize)> {
    let len = self.index.len();
    if len == 0 || (len == 1 && exclude.is_some()) {
      return None;
    }
    // Each pass clears visited bits on up to `len - 1` entries and skips at most one `exclude`.
    let max_step = len.saturating_mul(2).saturating_add(2);
    for _ in 0..max_step {
      if self.hand == NIL {
        self.hand = self.tail;
      }
      let cur = self.hand;
      if cur == NIL {
        return None;
      }
      let Some((prev, is_visited)) = self.slot_li.get(cur as usize).and_then(|slot| match slot {
        Slot::Occupied { prev, visited, .. } => Some((*prev, *visited)),
        Slot::Vacant { .. } => None,
      }) else {
        self.hand = self.tail;
        return None;
      };
      if exclude == Some(cur) {
        self.hand = prev;
        continue;
      }
      if is_visited {
        if let Some(Slot::Occupied { visited, .. }) = self.slot_li.get_mut(cur as usize) {
          *visited = false;
        }
        self.hand = prev;
        continue;
      }
      self.hand = prev;
      return self.remove_at(cur);
    }
    None
  }

  /// Removes every entry matching `pred` in FIFO order and returns `(key, value, weight)` pairs.
  pub fn remove_where<F: FnMut(&K, &V) -> bool>(&mut self, mut pred: F) -> Vec<(K, V, usize)> {
    let mut matched = Vec::new();
    let mut cur = self.head;
    while cur != NIL {
      let Some(Slot::Occupied {
        key, value, next, ..
      }) = self.slot_li.get(cur as usize)
      else {
        break;
      };
      if pred(key, value) {
        matched.push(cur);
      }
      cur = *next;
    }
    let mut out = Vec::with_capacity(matched.len());
    for idx in matched {
      if let Some(entry) = self.remove_at(idx) {
        out.push(entry);
      }
    }
    out
  }

  /// Removes `key` from the cache and returns its `(key, value, weight)` if present.
  pub fn remove<Q>(&mut self, key: &Q) -> Option<(K, V, usize)>
  where
    K: Borrow<Q>,
    Q: Hash + Eq + ?Sized,
  {
    let hash = hash_of(key);
    let slot_li = &self.slot_li;
    let entry = self
      .index
      .find_entry(hash, |&idx| {
        slot_li
          .get(idx as usize)
          .and_then(Slot::key)
          .is_some_and(|stored| stored.borrow() == key)
      })
      .ok()?;
    let (idx, _) = entry.remove();
    self.unlink(idx);
    let (stored_key, value, weight) = self.take_occupied(idx)?;
    self.weight = self.weight.saturating_sub(weight);
    self.release_slot(idx);
    Some((stored_key, value, weight))
  }

  /// Inserts or updates an entry, passing each evicted `(key, value, weight)` to `on_evict`.
  ///
  /// Avoids allocating a `Vec` for evicted entries on hot paths.
  /// Rejects `weight > self.max_weight()` before mutating any existing state.
  pub fn insert_on_evict<F>(
    &mut self,
    key: K,
    value: V,
    weight: usize,
    mut on_evict: F,
  ) -> Result<Option<(K, V, usize)>, Error>
  where
    F: FnMut(K, V, usize),
  {
    if weight > self.max_weight {
      return Err(Error::WeightExceedsMax);
    }
    let hash = hash_of(&key);
    let existing = self
      .index
      .find(hash, |&idx| {
        self.key_at(idx).is_some_and(|stored| stored == &key)
      })
      .copied();
    if let Some(idx) = existing {
      let old_weight = self.slot_li.get(idx as usize).map_or(0, Slot::weight);
      let mut remaining = self
        .weight
        .checked_sub(old_weight)
        .ok_or(Error::WeightOverflow)?;
      let limit_before = self.max_weight - weight;
      while remaining > limit_before {
        let Some((ek, ev, ew)) = self.evict_one_inner(Some(idx)) else {
          break;
        };
        remaining = remaining.saturating_sub(ew);
        on_evict(ek, ev, ew);
      }
      let new_weight = remaining.checked_add(weight).ok_or(Error::WeightOverflow)?;
      let mut replaced = None;
      if let Some(Slot::Occupied {
        key: slot_key,
        value: slot_val,
        weight: slot_weight,
        visited,
        ..
      }) = self.slot_li.get_mut(idx as usize)
      {
        let old_k = replace(slot_key, key);
        let old_v = replace(slot_val, value);
        let old_w = replace(slot_weight, weight);
        *visited = true;
        replaced = Some((old_k, old_v, old_w));
      }
      self.weight = new_weight;
      return Ok(replaced);
    }

    let limit_before = self.max_weight - weight;
    while self.index.len() >= self.max_entry || self.weight > limit_before {
      let Some((ek, ev, ew)) = self.evict_one_inner(None) else {
        break;
      };
      on_evict(ek, ev, ew);
    }
    let new_weight = self
      .weight
      .checked_add(weight)
      .ok_or(Error::WeightOverflow)?;
    let idx = self.alloc_slot()?;
    if let Some(slot) = self.slot_li.get_mut(idx as usize) {
      *slot = Slot::Occupied {
        key,
        value,
        weight,
        visited: false,
        prev: NIL,
        next: NIL,
      };
    }
    self.index_insert(hash, idx);
    self.push_front(idx);
    self.weight = new_weight;
    Ok(None)
  }

  /// Inserts or updates an entry, collecting all evicted entries in [`InsertOut`].
  ///
  /// Rejects `weight > self.max_weight()` before mutating any existing state.
  pub fn insert(&mut self, key: K, value: V, weight: usize) -> Result<InsertOut<K, V>, Error> {
    let mut evicted_li = Vec::new();
    let replaced = self.insert_on_evict(key, value, weight, |k, v, w| {
      evicted_li.push((k, v, w));
    })?;
    Ok(InsertOut {
      replaced,
      evicted_li,
    })
  }

  /// Evicts and returns one victim chosen by the SIEVE hand.
  #[inline]
  pub fn evict_one(&mut self) -> Option<(K, V, usize)> {
    self.evict_one_inner(None)
  }

  /// Evicts entries until `self.weight() <= target_weight` or the cache is empty.
  pub fn trim_to_weight(&mut self, target_weight: usize) -> Vec<(K, V, usize)> {
    let mut evicted_li = Vec::new();
    while self.weight > target_weight {
      let Some(entry) = self.evict_one_inner(None) else {
        break;
      };
      evicted_li.push(entry);
    }
    evicted_li
  }

  /// Evicts entries until `self.len() <= target_len` or the cache is empty.
  pub fn trim_to_len(&mut self, target_len: usize) -> Vec<(K, V, usize)> {
    let mut evicted_li = Vec::new();
    while self.index.len() > target_len {
      let Some(entry) = self.evict_one_inner(None) else {
        break;
      };
      evicted_li.push(entry);
    }
    evicted_li
  }

  /// Shrinks backing allocations and drops trailing vacant slots.
  pub fn shrink_to_fit(&mut self) {
    if self.index.is_empty() {
      self.slot_li.clear();
      self.slot_li.shrink_to_fit();
      self.index.shrink_to(0, |_| 0);
      self.head = NIL;
      self.tail = NIL;
      self.hand = NIL;
      self.free = NIL;
      return;
    }
    while matches!(self.slot_li.last(), Some(Slot::Vacant { .. })) {
      self.slot_li.pop();
    }
    let mut free = NIL;
    for (pos, slot) in self.slot_li.iter_mut().enumerate().rev() {
      if let Slot::Vacant { next_free } = slot {
        *next_free = free;
        free = pos as u32;
      }
    }
    self.free = free;
    self.slot_li.shrink_to_fit();
    let slot_li = &self.slot_li;
    self.index.shrink_to(self.index.len(), |&item| {
      slot_li
        .get(item as usize)
        .and_then(Slot::key)
        .map_or(0, hash_of)
    });
  }
}
