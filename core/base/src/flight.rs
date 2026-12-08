//! Single-flight queue that collapses concurrent loads of one key.
//!
//! `hio::sync::Notify` owns an intrusive waiter list, so a cancelled follower
//! unlinks itself on drop and polling is O(1) per waiter. The leader guard
//! always wakes its followers, including on cancellation, so a panicking or
//! dropped leader can never strand a waiter.

use core::{cell::RefCell, hash::Hash};
use std::rc::Rc;

use hio::sync::Notify;
use ihash::{HashMap, HashMapExt};

/// Single-flight queue keyed by the identity of one load.
#[derive(Debug)]
pub struct SingleFlight<K> {
  entry: RefCell<HashMap<K, Rc<Notify>>>,
}

impl<K: Eq + Hash + Clone> SingleFlight<K> {
  /// Creates an empty queue.
  #[inline]
  pub fn new() -> Self {
    Self {
      entry: RefCell::new(HashMap::new()),
    }
  }

  /// Registers `key` as led by the caller, or reports that a leader exists.
  pub fn enter(&self, key: K) -> Option<FlightLead<'_, K>> {
    let mut entry = self.entry.borrow_mut();
    if entry.contains_key(&key) {
      return None;
    }
    entry.insert(key.clone(), Rc::new(Notify::new()));
    Some(FlightLead { flight: self, key })
  }

  /// Awaits the completion of the current leader, if any.
  pub async fn wait(&self, key: &K) {
    let notify = self.entry.borrow().get(key).cloned();
    if let Some(notify) = notify {
      notify.notified().await;
    }
  }

  /// Whether a leader currently owns `key`.
  #[inline]
  pub fn is_leader(&self, key: &K) -> bool {
    self.entry.borrow().contains_key(key)
  }

  /// Wakes every follower of one completed leader.
  fn finish(&self, key: &K) {
    let Some(notify) = self.entry.borrow_mut().remove(key) else {
      return;
    };
    notify.notify_waiter_li();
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
