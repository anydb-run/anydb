//! Plan cache lookup, insertion, eviction and stale-plan retention.

use core::hash::{Hash, Hasher};
use std::rc::Rc;

use anydb_base::{BoundedLru, DatabaseId, OrgId, SqlType, TableId};
use ihash::IHasher;

use super::{
  MAX_CAP, PlanCache, PlanKey, PlanKeyRef, PlanScopeRef,
  heap::{no_heap, plan_key_bytes},
};

impl<V: 'static> PlanCache<V> {
  /// Builds a cache holding at most `capacity` plans.
  pub fn new(capacity: usize) -> Self {
    let cap = capacity.clamp(1, MAX_CAP);
    // `cap` is inside the accepted range, so only an impossible registry
    // failure could reject the hook; the map still caches without one.
    let lru = match BoundedLru::with_reclaim(cap) {
      Ok(lru) => lru,
      Err(_) => BoundedLru::with_const_cap::<1>(),
    };
    Self {
      lru,
      hit_cnt: 0,
      miss_cnt: 0,
      max_bytes: usize::MAX,
      size_bytes: 0,
      value_heap: no_heap,
    }
  }

  /// Builds a cache holding at most `max_bytes` of plan bytes.
  ///
  /// The byte quota replaces a bare entry count: `value_heap` reports the
  /// heap bytes behind one plan value, so the quota covers what `Rc<V>`
  /// allocates instead of only the inline slot. A handful of very large plans
  /// is evicted by memory pressure, while many small OLTP plans live side by
  /// side. The entry cap still bounds the slot table.
  pub fn new_bytes(max_bytes: usize, value_heap: fn(&V) -> usize) -> Self {
    let mut cache = Self::new(MAX_CAP);
    cache.max_bytes = max_bytes.max(1);
    cache.value_heap = value_heap;
    cache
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
  pub const fn size_bytes(&self) -> usize {
    self.size_bytes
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
    match self.lru.get(key) {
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
    let value = self
      .lru
      .touch_hashed(hash, |stored| stored.eq_ref(&key), Rc::clone);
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

  /// Looks up a borrowed scope without owning the search path or time zone.
  ///
  /// The probe still refreshes recency counters through [`Self::get_ref`];
  /// use [`Self::probe_with_scope`] when the caller must not touch the cache
  /// state at all.
  pub fn get_with_scope(
    &mut self,
    scope: PlanScopeRef<'_>,
    param_type_li: &[SqlType],
    normalized_sql: &str,
    table_ver_li: &[(TableId, u64)],
  ) -> Option<Rc<V>> {
    self.get_ref(scope.key_ref(param_type_li, normalized_sql, table_ver_li))
  }

  /// Read-only borrowed lookup that leaves counters and recency untouched.
  ///
  /// This is the probe a plan cache can run while another borrow already holds
  /// the cache; it never allocates and never mutates.
  pub fn probe_with_scope(
    &self,
    scope: PlanScopeRef<'_>,
    param_type_li: &[SqlType],
    normalized_sql: &str,
    table_ver_li: &[(TableId, u64)],
  ) -> Option<Rc<V>> {
    let key = scope.key_ref(param_type_li, normalized_sql, table_ver_li);
    self
      .lru
      .probe_hashed(hash_ref(&key), |stored| stored.eq_ref(&key), Rc::clone)
  }

  /// Returns the cached plan or builds, stores and returns a new one.
  ///
  /// A builder that returns `None` leaves the cache unchanged and still
  /// counts as a miss.
  pub fn get_or_insert(
    &mut self,
    key: PlanKey,
    build: impl FnOnce(&PlanKey) -> Option<Rc<V>>,
  ) -> Option<Rc<V>> {
    if let Some(value) = self.get(&key) {
      return Some(value);
    }
    let value = build(&key)?;
    self.insert(key, Rc::clone(&value));
    Some(value)
  }

  /// Stores one value, evicting the least recently used plan when full.
  ///
  /// An already resident key is replaced in place and [`BoundedLru::insert`]
  /// reports no pair for that path, so the old entry retires first to keep
  /// the byte count exact across repeated inserts of the same plan. The
  /// retired key is structurally equal to `key`, so its charged bytes come
  /// from the new key instance.
  pub fn insert(&mut self, key: PlanKey, value: Rc<V>) {
    if let Some(old_value) = self.lru.remove(&key) {
      let old_bytes = self.entry_bytes(&key, &old_value);
      self.size_bytes = self.size_bytes.saturating_sub(old_bytes);
    }
    let bytes = self.entry_bytes(&key, &value);
    self.size_bytes = self.size_bytes.saturating_add(bytes);
    if let Some((old_key, old_value)) = self.lru.insert(key, value) {
      let old_bytes = self.entry_bytes(&old_key, &old_value);
      self.size_bytes = self.size_bytes.saturating_sub(old_bytes);
    }
    self.trim_to_budget();
  }

  /// Evicts the least-recently-used plans one by one until the byte budget is
  /// met.
  ///
  /// Smooth water-level eviction removes only the tail entries needed to bring
  /// `size_bytes` back to `max_bytes`, instead of discarding half the resident
  /// plans on every overflow.
  fn trim_to_budget(&mut self) {
    while self.size_bytes > self.max_bytes {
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
      let Some((key, value)) = self.lru.pop_tail() else {
        break;
      };
      let bytes = self.entry_bytes(&key, &value);
      self.size_bytes = self.size_bytes.saturating_sub(bytes);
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

  /// Subtracts the charged bytes of every dropped pair.
  fn release_bytes(&mut self, dropped: &[(PlanKey, Rc<V>)]) {
    let dropped_bytes: usize = dropped
      .iter()
      .map(|(key, value)| self.entry_bytes(key, value))
      .sum();
    self.size_bytes = self.size_bytes.saturating_sub(dropped_bytes);
  }

  /// Drops every plan whose key is not from `epoch`.
  pub fn retain_epoch(&mut self, epoch: u64) {
    let dropped = self.lru.remove_where(|key, _| key.epoch != epoch);
    self.release_bytes(&dropped);
  }

  /// Drops every plan whose own table-version vector no longer matches.
  ///
  /// A plan that read `t1` stays cached when `t2` changes; only a bump of a
  /// version the plan recorded invalidates it, and a table missing from
  /// `current` counts as dropped, so every plan that read it is invalidated
  /// too. A plan with an empty vector was compiled without table versions and
  /// is left untouched.
  pub fn retain_versions(&mut self, current: &[(TableId, u64)]) {
    let dropped = self.lru.remove_where(|key, _| {
      key.table_ver_li.iter().any(|(table_id, version)| {
        current
          .iter()
          .find(|(current_id, _)| current_id == table_id)
          .is_none_or(|(_, current_version)| current_version != version)
      })
    });
    self.release_bytes(&dropped);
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
    let dropped = self.lru.remove_where(|key, _| {
      if key.org_id != org_id || key.db_id != db_id {
        return false;
      }
      key.table_ver_li.iter().any(|(table_id, version)| {
        current
          .iter()
          .find(|(current_id, _)| current_id == table_id)
          .is_none_or(|(_, current_version)| current_version != version)
      })
    });
    self.release_bytes(&dropped);
  }

  /// Trims the cache to half of both its entry capacity and byte budget.
  pub fn reclaim(&mut self) {
    let dropped = self.lru.reclaim();
    self.release_bytes(&dropped);
    if self.max_bytes < usize::MAX {
      let target_bytes = self.max_bytes / 2;
      while self.size_bytes > target_bytes {
        if self.evict_entries(1) == 0 {
          break;
        }
      }
    }
  }

  /// Drops every cached plan.
  pub fn clear(&mut self) {
    self.lru.clear();
    self.size_bytes = 0;
  }
}

/// Hashes one borrowed key with the same field order as [`PlanKey`].
fn hash_ref(key: &PlanKeyRef<'_>) -> u64 {
  let mut hasher = IHasher::new();
  key.hash(&mut hasher);
  hasher.finish()
}
