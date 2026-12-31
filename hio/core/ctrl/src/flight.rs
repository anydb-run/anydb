//! Single-flight queue that collapses concurrent loads of one key.
//!
//! Followers lazily share a [`hio_sync::Notify`] backed by an intrusive waiter
//! list, so uncontended leader acquisitions perform zero heap allocations, a
//! cancelled follower unlinks itself on drop, and wakeup stays O(1) per waiter.
//! The leader guard always removes its entry and wakes followers, including on
//! cancellation or unwind, so no waiter can ever be stranded.

use core::{cell::RefCell, hash::Hash};
use std::rc::Rc;

use hio_sync::Notify;
use ihash::{Entry, HashMap, HashMapExt};

/// Default ceiling on concurrently tracked keys when callers use [`SingleFlight::new`].
pub const DEFAULT_FLIGHT_MAX_KEYS: usize = 65_536;

/// Optional waiter notification created lazily when a follower arrives.
type WaiterSlot = Option<Rc<Notify>>;

/// Single-flight queue keyed by the identity of one load.
#[derive(Debug)]
pub struct SingleFlight<K> {
  entry: RefCell<FlightMap<K>>,
}

/// Key table plus the ceiling that bounds it.
#[derive(Debug)]
struct FlightMap<K> {
  map: HashMap<K, WaiterSlot>,
  max_keys: usize,
}

impl<K: Eq + Hash + Clone> SingleFlight<K> {
  /// Creates an empty queue bounded by [`DEFAULT_FLIGHT_MAX_KEYS`].
  #[inline]
  #[must_use]
  pub fn new() -> Self {
    Self::with_max_keys(DEFAULT_FLIGHT_MAX_KEYS)
  }

  /// Creates an empty queue tracking at most `max_keys` concurrent loads.
  ///
  /// Once the ceiling is reached, [`Self::enter`] reports that no leader slot is
  /// available and the caller loads the value alone, so a flood of distinct
  /// keys cannot grow the table without bound.
  #[inline]
  #[must_use]
  pub fn with_max_keys(max_keys: usize) -> Self {
    Self {
      entry: RefCell::new(FlightMap {
        map: HashMap::new(),
        max_keys,
      }),
    }
  }

  /// Maximum number of concurrently tracked keys.
  #[inline]
  #[must_use]
  pub fn max_keys(&self) -> usize {
    self.entry.borrow().max_keys
  }

  /// Number of keys with a live leader.
  #[inline]
  #[must_use]
  pub fn len(&self) -> usize {
    self.entry.borrow().map.len()
  }

  /// Whether no key has a live leader.
  #[inline]
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.entry.borrow().map.is_empty()
  }

  /// Registers `key` as led by the caller, or reports that a leader exists or
  /// the table is at its `max_keys` ceiling.
  #[inline]
  pub fn enter(&self, key: K) -> Option<FlightLead<'_, K>> {
    let mut guard = self.entry.borrow_mut();
    let max_keys = guard.max_keys;
    let table = &mut guard.map;
    if table.len() >= max_keys && !table.contains_key(&key) {
      return None;
    }
    match table.entry(key) {
      Entry::Occupied(_) => None,
      Entry::Vacant(vac) => {
        let key_copy = vac.key().clone();
        vac.insert(None);
        Some(FlightLead {
          flight: self,
          key: key_copy,
        })
      }
    }
  }

  /// Awaits the completion of the current leader, if any.
  pub async fn wait(&self, key: &K) {
    let notify = {
      let mut guard = self.entry.borrow_mut();
      match guard.map.get_mut(key) {
        None => None,
        Some(Some(existing)) => Some(Rc::clone(existing)),
        Some(slot @ None) => {
          let created = Rc::new(Notify::new());
          *slot = Some(Rc::clone(&created));
          Some(created)
        }
      }
    };
    if let Some(notify) = notify {
      notify.notified().await;
    }
  }

  /// Whether a leader currently owns `key`.
  #[inline]
  pub fn is_leader(&self, key: &K) -> bool {
    self.entry.borrow().map.contains_key(key)
  }

  /// Wakes every follower of one completed leader.
  #[inline]
  fn finish(&self, key: &K) {
    let Some(maybe_notify) = self.entry.borrow_mut().map.remove(key) else {
      return;
    };
    if let Some(notify) = maybe_notify {
      notify.notify_waiter_li();
    }
  }
}

impl<K: Eq + Hash + Clone> Default for SingleFlight<K> {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

/// Leader guard that always releases its followers.
#[derive(Debug)]
pub struct FlightLead<'a, K: Eq + Hash + Clone> {
  flight: &'a SingleFlight<K>,
  key: K,
}

impl<K: Eq + Hash + Clone> Drop for FlightLead<'_, K> {
  #[inline]
  fn drop(&mut self) {
    self.flight.finish(&self.key);
  }
}
