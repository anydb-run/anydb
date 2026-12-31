//! Single-core bounded keyed cooldown table driven by `Clock` and `DeadlineNs`.
//!
//! Each tracked key holds a monotonic nanosecond [`DeadlineNs`], a consecutive
//! attempt counter, and caller metadata `V`. Total tracked keys are bounded by
//! `max_keys` with O(1) LRU eviction so high-cardinality floods cannot grow
//! memory without bound, and all time checks flow through [`Clock`] /
//! [`DeadlineNs`] without host wall-clock reads.

mod entry;

use core::{borrow::Borrow, hash::Hash, time::Duration};

pub use entry::CooldownEntry;

use crate::{clock::Clock, deadline::DeadlineNs, lru_slot::LruSlotMap};

/// Default upper bound on concurrently tracked keys when callers use [`KeyedCooldown::new`].
pub const DEFAULT_COOLDOWN_MAX_KEYS: usize = 65_536;

/// Bounded single-core cooldown table keyed by any hashable identity.
#[derive(Debug)]
pub struct KeyedCooldown<K, V = ()> {
  entries: LruSlotMap<K, CooldownEntry<V>>,
}

impl<K: Eq + Hash, V> Default for KeyedCooldown<K, V> {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

impl<K: Eq + Hash, V> KeyedCooldown<K, V> {
  /// Builds an empty cooldown table bounded by [`DEFAULT_COOLDOWN_MAX_KEYS`].
  #[must_use]
  pub fn new() -> Self {
    Self::with_max_keys(DEFAULT_COOLDOWN_MAX_KEYS)
  }

  /// Builds an empty cooldown table tracking at most `max_keys` entries.
  ///
  /// When `max_keys` keys are already tracked, inserting a new key evicts the
  /// least recently used key in O(1) time. Setting `max_keys` to `0` disables
  /// tracking and causes insertions to return `false`.
  #[must_use]
  pub fn with_max_keys(max_keys: usize) -> Self {
    Self {
      entries: LruSlotMap::new(max_keys),
    }
  }

  /// Maximum number of simultaneously tracked keys before LRU eviction.
  #[inline]
  #[must_use]
  pub const fn max_keys(&self) -> usize {
    self.entries.max_keys()
  }

  /// Number of tracked keys.
  #[inline]
  #[must_use]
  pub const fn len(&self) -> usize {
    self.entries.len()
  }

  /// Whether no key is tracked.
  #[inline]
  #[must_use]
  pub const fn is_empty(&self) -> bool {
    self.entries.is_empty()
  }

  /// Slots currently held by the arena, live plus recycled.
  #[inline]
  #[must_use]
  pub const fn slot_len(&self) -> usize {
    self.entries.slot_len()
  }

  /// Capacity the slot arena holds.
  #[inline]
  #[must_use]
  pub fn slot_capacity(&self) -> usize {
    self.entries.slot_capacity()
  }

  /// Capacity the hash bucket table holds.
  #[inline]
  #[must_use]
  pub fn bucket_capacity(&self) -> usize {
    self.entries.bucket_capacity()
  }

  /// Inserts or replaces `key` with an explicit `deadline`, `attempts`, and `meta`.
  ///
  /// Returns `false` only when `max_keys == 0`.
  pub fn insert(&mut self, key: K, deadline: DeadlineNs, attempts: u32, meta: V) -> bool {
    if self.entries.max_keys() == 0 {
      return false;
    }
    let entry = CooldownEntry::new(deadline, attempts, meta);
    let (hash, found) = self.entries.find(&key);
    if let Some(idx) = found {
      if let Some(stored) = self.entries.get_mut(idx) {
        *stored = entry;
      }
      self.entries.move_to_tail(idx);
      return true;
    }
    self.entries.insert(key, hash, entry);
    true
  }

  /// Arms a cooldown of `duration` starting at `now_ns`, incrementing `attempts`
  /// when `key` already has an entry.
  ///
  /// Returns `false` only when `max_keys == 0`.
  pub fn arm(&mut self, key: K, duration: Duration, meta: V, now_ns: u64) -> bool {
    if self.entries.max_keys() == 0 {
      return false;
    }
    let dur_ns = duration_to_ns(duration);
    let deadline = DeadlineNs::at(now_ns.saturating_add(dur_ns));
    let (hash, found) = self.entries.find(&key);
    if let Some(idx) = found {
      if let Some(stored) = self.entries.get_mut(idx) {
        stored.deadline = deadline;
        stored.attempts = stored.attempts.saturating_add(1);
        stored.meta = meta;
      }
      self.entries.move_to_tail(idx);
      return true;
    }
    self
      .entries
      .insert(key, hash, CooldownEntry::new(deadline, 1, meta));
    true
  }

  /// Arms a cooldown of `duration` starting at `clock.now_ns()`.
  #[inline]
  pub fn arm_at(&mut self, key: K, duration: Duration, meta: V, clock: &impl Clock) -> bool {
    self.arm(key, duration, meta, clock.now_ns())
  }

  /// Increments the failure counter for `key` and arms `duration` once
  /// `attempts >= threshold` and `!duration.is_zero()`.
  ///
  /// Returns `true` when `key` is actively cooling after this call.
  pub fn record_failure(
    &mut self,
    key: K,
    threshold: u32,
    duration: Duration,
    meta: V,
    now_ns: u64,
  ) -> bool {
    if self.entries.max_keys() == 0 {
      return false;
    }
    let dur_ns = duration_to_ns(duration);
    let (hash, found) = self.entries.find(&key);
    if let Some(idx) = found {
      let active = if let Some(stored) = self.entries.get_mut(idx) {
        stored.attempts = stored.attempts.saturating_add(1);
        stored.meta = meta;
        if stored.attempts >= threshold && dur_ns > 0 {
          stored.deadline = DeadlineNs::at(now_ns.saturating_add(dur_ns));
        } else if !stored.is_active(now_ns) {
          stored.deadline = DeadlineNs::EMPTY;
        }
        stored.is_active(now_ns)
      } else {
        false
      };
      self.entries.move_to_tail(idx);
      return active;
    }
    let should_cool = threshold <= 1 && dur_ns > 0;
    let deadline = if should_cool {
      DeadlineNs::at(now_ns.saturating_add(dur_ns))
    } else {
      DeadlineNs::EMPTY
    };
    let entry = CooldownEntry::new(deadline, 1, meta);
    let active = entry.is_active(now_ns);
    self.entries.insert(key, hash, entry);
    active
  }

  /// Clock-driven variant of [`Self::record_failure`].
  #[inline]
  pub fn record_failure_at(
    &mut self,
    key: K,
    threshold: u32,
    duration: Duration,
    meta: V,
    clock: &impl Clock,
  ) -> bool {
    self.record_failure(key, threshold, duration, meta, clock.now_ns())
  }

  /// Returns the entry for `key` regardless of expiration.
  #[inline]
  pub fn get<Q>(&self, key: &Q) -> Option<&CooldownEntry<V>>
  where
    K: Borrow<Q>,
    Q: ?Sized + Eq + Hash,
  {
    let (_, Some(idx)) = self.entries.find(key) else {
      return None;
    };
    self.entries.get(idx)
  }

  /// Recorded consecutive attempts for `key`, or `0` if absent.
  #[inline]
  pub fn attempts<Q>(&self, key: &Q) -> u32
  where
    K: Borrow<Q>,
    Q: ?Sized + Eq + Hash,
  {
    self.get(key).map_or(0, |entry| entry.attempts)
  }

  /// Returns the entry for `key` only while its cooldown is active at `now_ns`.
  #[inline]
  pub fn active<Q>(&self, key: &Q, now_ns: u64) -> Option<&CooldownEntry<V>>
  where
    K: Borrow<Q>,
    Q: ?Sized + Eq + Hash,
  {
    self.get(key).filter(|entry| entry.is_active(now_ns))
  }

  /// Returns the entry for `key` only while its cooldown is active at `clock.now_ns()`.
  #[inline]
  pub fn active_at<Q>(&self, key: &Q, clock: &impl Clock) -> Option<&CooldownEntry<V>>
  where
    K: Borrow<Q>,
    Q: ?Sized + Eq + Hash,
  {
    self.active(key, clock.now_ns())
  }

  /// Checks whether `key` is actively cooling at `now_ns`.
  #[inline]
  pub fn is_active<Q>(&self, key: &Q, now_ns: u64) -> bool
  where
    K: Borrow<Q>,
    Q: ?Sized + Eq + Hash,
  {
    self.active(key, now_ns).is_some()
  }

  /// Checks whether `key` is actively cooling at `clock.now_ns()`.
  #[inline]
  pub fn is_active_at<Q>(&self, key: &Q, clock: &impl Clock) -> bool
  where
    K: Borrow<Q>,
    Q: ?Sized + Eq + Hash,
  {
    self.is_active(key, clock.now_ns())
  }

  /// Remaining cooldown nanoseconds for `key` at `now_ns`, or `0` when absent or expired.
  #[inline]
  pub fn remaining_ns<Q>(&self, key: &Q, now_ns: u64) -> u64
  where
    K: Borrow<Q>,
    Q: ?Sized + Eq + Hash,
  {
    self.get(key).map_or(0, |entry| entry.remaining_ns(now_ns))
  }

  /// Remaining cooldown nanoseconds for `key` read from `clock`.
  #[inline]
  pub fn remaining_ns_at<Q>(&self, key: &Q, clock: &impl Clock) -> u64
  where
    K: Borrow<Q>,
    Q: ?Sized + Eq + Hash,
  {
    self.remaining_ns(key, clock.now_ns())
  }

  /// Remaining cooldown duration for `key` at `now_ns`, or zero when absent or expired.
  #[inline]
  pub fn remaining<Q>(&self, key: &Q, now_ns: u64) -> Duration
  where
    K: Borrow<Q>,
    Q: ?Sized + Eq + Hash,
  {
    Duration::from_nanos(self.remaining_ns(key, now_ns))
  }

  /// Remaining cooldown duration for `key` read from `clock`.
  #[inline]
  pub fn remaining_at<Q>(&self, key: &Q, clock: &impl Clock) -> Duration
  where
    K: Borrow<Q>,
    Q: ?Sized + Eq + Hash,
  {
    self.remaining(key, clock.now_ns())
  }

  /// Remaining whole milliseconds for `key` at `now_ns`, or `0` when absent or expired.
  #[inline]
  pub fn remaining_ms<Q>(&self, key: &Q, now_ns: u64) -> u64
  where
    K: Borrow<Q>,
    Q: ?Sized + Eq + Hash,
  {
    self.remaining_ns(key, now_ns) / 1_000_000
  }

  /// Remaining whole milliseconds for `key` read from `clock`.
  #[inline]
  pub fn remaining_ms_at<Q>(&self, key: &Q, clock: &impl Clock) -> u64
  where
    K: Borrow<Q>,
    Q: ?Sized + Eq + Hash,
  {
    self.remaining_ms(key, clock.now_ns())
  }

  /// Checks whether `key` is actively cooling at `now_ns`, refreshing its LRU position when active.
  #[inline]
  pub fn check<Q>(&mut self, key: &Q, now_ns: u64) -> Option<&CooldownEntry<V>>
  where
    K: Borrow<Q>,
    Q: ?Sized + Eq + Hash,
  {
    let (_, Some(idx)) = self.entries.find(key) else {
      return None;
    };
    let active = self
      .entries
      .get(idx)
      .is_some_and(|stored| stored.is_active(now_ns));
    if !active {
      return None;
    }
    self.entries.move_to_tail(idx);
    self.entries.get(idx)
  }

  /// Clock-driven variant of [`Self::check`].
  #[inline]
  pub fn check_at<Q>(&mut self, key: &Q, clock: &impl Clock) -> Option<&CooldownEntry<V>>
  where
    K: Borrow<Q>,
    Q: ?Sized + Eq + Hash,
  {
    self.check(key, clock.now_ns())
  }

  /// Removes `key` and returns its stored cooldown entry, if present.
  #[inline]
  pub fn remove<Q>(&mut self, key: &Q) -> Option<CooldownEntry<V>>
  where
    K: Borrow<Q>,
    Q: ?Sized + Eq + Hash,
  {
    let (_, Some(idx)) = self.entries.find(key) else {
      return None;
    };
    self.entries.remove_at(idx)
  }

  /// Removes every entry whose armed deadline has expired at `now_ns`, compacts
  /// the arena, and returns the count of removed entries.
  pub fn prune(&mut self, now_ns: u64) -> usize {
    let mut removed = 0_usize;
    let mut curr = self.entries.head();
    while let Some(idx) = curr {
      let Some(stored) = self.entries.get(idx) else {
        break;
      };
      let expired = stored.deadline.deadline_ns().is_some() && stored.deadline.is_expired(now_ns);
      let next = self.entries.next_lru(idx);
      if expired && self.entries.remove_at(idx).is_some() {
        removed += 1;
      }
      curr = next;
    }
    if removed > 0 {
      self.entries.compact();
    }
    removed
  }

  /// Clock-driven variant of [`Self::prune`].
  #[inline]
  pub fn prune_at(&mut self, clock: &impl Clock) -> usize {
    self.prune(clock.now_ns())
  }

  /// Drops every tracked key and its cooldown state.
  #[inline]
  pub fn clear(&mut self) {
    self.entries.clear();
  }

  /// Iterates over all live `(key, entry)` pairs in LRU-to-MRU order.
  pub fn iter(&self) -> impl Iterator<Item = (&K, &CooldownEntry<V>)> {
    self.entries.iter()
  }
}

#[inline]
fn duration_to_ns(duration: Duration) -> u64 {
  u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
}
