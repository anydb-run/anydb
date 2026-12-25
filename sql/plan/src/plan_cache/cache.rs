//! Plan cache lookup, insertion, eviction and stale-plan retention.

use core::hash::{Hash, Hasher};
use std::{cell::Cell, rc::Rc};

use anydb_base::{BoundedLru, DatabaseId, OrgId, TableId};
use ihash::{HashMap, HashMapExt, IHasher};

use super::{
  CachedPlan, MAX_CAP, PlanCache, PlanKey, PlanKeyRef,
  heap::{no_heap, plan_key_bytes},
};

impl<V: 'static> PlanCache<V> {
  /// Builds a cache holding at most `capacity` plans.
  pub fn new(capacity: usize) -> anydb_base::Result<Self> {
    let cap = capacity.clamp(1, MAX_CAP);
    // `cap` is clamped inside `1..=MAX_CAP`, and outside a `hio` reactor
    // `with_reclaim` returns `Ok` with no hook; only an unexpected executor
    // registration failure returns `Err`, which must surface rather than
    // panicking or silently dropping the reclaim hook.
    let lru = BoundedLru::with_reclaim(cap)?;
    Ok(Self {
      lru,
      hit_cnt: 0,
      miss_cnt: 0,
      max_bytes: usize::MAX,
      size_bytes: Rc::new(Cell::new(0)),
      value_heap: no_heap,
    })
  }

  /// Builds a cache holding at most `max_bytes` of plan bytes.
  ///
  /// The byte quota replaces a bare entry count: `value_heap` reports the
  /// heap bytes behind one plan value, so the quota covers what `Rc<V>`
  /// allocates instead of only the inline slot. A handful of very large plans
  /// is evicted by memory pressure, while many small OLTP plans live side by
  /// side. The entry cap still bounds the slot table.
  pub fn new_bytes(max_bytes: usize, value_heap: fn(&V) -> usize) -> anydb_base::Result<Self> {
    let mut cache = Self::new(MAX_CAP)?;
    cache.max_bytes = max_bytes.max(1);
    cache.value_heap = value_heap;
    Ok(cache)
  }

  /// Maximum number of cached plans.
  #[inline]
  pub fn capacity(&self) -> usize {
    self.lru.capacity()
  }

  /// Byte budget of the cache.
  #[inline]
  pub const fn max_bytes(&self) -> usize {
    self.max_bytes
  }

  /// Approximate bytes currently held.
  #[inline]
  pub fn size_bytes(&self) -> usize {
    self.size_bytes.get()
  }

  /// Number of cached plans.
  #[inline]
  pub fn len(&self) -> usize {
    self.lru.len()
  }

  /// Whether the cache holds no plan.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.lru.is_empty()
  }

  /// Successful lookups since construction.
  #[inline]
  pub const fn hit_cnt(&self) -> u64 {
    self.hit_cnt
  }

  /// Failed lookups since construction.
  #[inline]
  pub const fn miss_cnt(&self) -> u64 {
    self.miss_cnt
  }

  /// Fraction of lookups that hit; zero before the first lookup.
  pub fn hit_rate(&self) -> f64 {
    let total = self.hit_cnt.saturating_add(self.miss_cnt);
    if total == 0 {
      return 0.0;
    }
    self.hit_cnt as f64 / total as f64
  }

  /// Looks up one owned key and marks its entry most recently used.
  pub fn get(&mut self, key: &PlanKey) -> Option<Rc<V>> {
    let hash = BoundedLru::<PlanKey, CachedPlan<V>>::hash_key(key);
    let value = self
      .lru
      .touch_hashed(hash, |stored| stored == key, |entry| Rc::clone(&entry.val));
    match value {
      Some(value) => {
        self.hit_cnt = self.hit_cnt.saturating_add(1);
        Some(value)
      }
      None => {
        self.miss_cnt = self.miss_cnt.saturating_add(1);
        None
      }
    }
  }

  /// Looks up one borrowed key without allocating and marks it most recently
  /// used, exactly like [`Self::get`] does for an owned key.
  pub fn get_ref(&mut self, key: PlanKeyRef<'_>) -> Option<Rc<V>> {
    let hash = hash_ref(&key);
    let value = self.lru.touch_hashed(
      hash,
      |stored| stored.eq_ref(&key),
      |entry| Rc::clone(&entry.val),
    );
    match value {
      Some(value) => {
        self.hit_cnt = self.hit_cnt.saturating_add(1);
        Some(value)
      }
      None => {
        self.miss_cnt = self.miss_cnt.saturating_add(1);
        None
      }
    }
  }

  /// Stores one value, updating resident entries or inserting and evicting the
  /// least recently used plan with a single hash probe.
  pub fn insert(&mut self, key: PlanKey, value: Rc<V>) {
    let bytes = self.entry_bytes(&key, &value);
    self
      .size_bytes
      .set(self.size_bytes.get().saturating_add(bytes));
    let entry = CachedPlan {
      bytes,
      val: value,
      total: Rc::clone(&self.size_bytes),
    };
    drop(self.lru.insert(key, entry));
    self.trim_to_budget();
  }

  /// Evicts the least-recently-used plans one by one until the byte budget is
  /// met.
  ///
  /// Smooth water-level eviction removes only the tail entries needed to bring
  /// `size_bytes` back to `max_bytes`, instead of discarding half the resident
  /// plans on every overflow.
  fn trim_to_budget(&mut self) {
    while self.size_bytes.get() > self.max_bytes {
      if self.evict_entries(1) == 0 {
        break;
      }
    }
  }

  /// Removes up to `drop_cnt` least-recently-used entries and updates the byte
  /// count, returning how many entries were evicted.
  fn evict_entries(&mut self, drop_cnt: usize) -> usize {
    let mut evicted = 0usize;
    for _ in 0..drop_cnt {
      let Some(dropped) = self.lru.pop_tail() else {
        break;
      };
      drop(dropped);
      evicted = evicted.saturating_add(1);
    }
    evicted
  }

  /// Key, inline value and measured heap bytes charged to the byte budget.
  fn entry_bytes(&self, key: &PlanKey, value: &V) -> usize {
    plan_key_bytes(key)
      .saturating_add(size_of::<V>())
      .saturating_add((self.value_heap)(value))
  }

  /// Drops stale plans of one `(org_id, db_id)` scope.
  ///
  /// Plans of other databases stay resident even though their tables are absent
  /// from `current`.
  pub fn retain_table_versions(
    &mut self,
    org_id: OrgId,
    db_id: DatabaseId,
    current: &[(TableId, u64)],
  ) {
    let dropped = if current.len() <= 8 {
      self.lru.remove_where(|key, _| {
        if key.org_id != org_id || key.db_id != db_id {
          return false;
        }
        key.table_ver_li.iter().any(|(table_id, version)| {
          current
            .iter()
            .find(|(current_id, _)| current_id == table_id)
            .is_none_or(|(_, current_version)| current_version != version)
        })
      })
    } else {
      let mut ver_map = HashMap::with_capacity(current.len());
      for &(table_id, ver) in current {
        ver_map.entry(table_id).or_insert(ver);
      }
      self.lru.remove_where(|key, _| {
        if key.org_id != org_id || key.db_id != db_id {
          return false;
        }
        key
          .table_ver_li
          .iter()
          .any(|(table_id, version)| ver_map.get(table_id) != Some(version))
      })
    };
    drop(dropped);
  }

  /// Trims the cache to half of both its entry capacity and byte budget.
  pub fn reclaim(&mut self) {
    drop(self.lru.reclaim());
    if self.max_bytes < usize::MAX {
      let target_bytes = self.max_bytes / 2;
      while self.size_bytes.get() > target_bytes {
        if self.evict_entries(1) == 0 {
          break;
        }
      }
    }
  }

  /// Drops every cached plan.
  pub fn clear(&mut self) {
    self.lru.clear();
    self.size_bytes.set(0);
  }
}

/// Hashes one borrowed key with the same field order as [`PlanKey`].
fn hash_ref(key: &PlanKeyRef<'_>) -> u64 {
  let mut hasher = IHasher::new();
  key.hash(&mut hasher);
  hasher.finish()
}
