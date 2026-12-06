//! Local single-flight queue that shares one store reservation per sequence.

use core::cell::RefCell;
use std::rc::Rc;

use hio::sync::Notify;
use ihash::{HashMap, HashMapExt};

use crate::model::AutoIdKey;

/// Local single-flight queue keyed by sequence.
///
/// `hio::sync::Notify` owns a stack-pinned intrusive waiter list, so a
/// cancelled follower unlinks itself on drop and polling is O(1) per waiter.
pub(super) struct Flight {
  entry: RefCell<HashMap<AutoIdKey, Rc<Notify>>>,
}

impl Flight {
  /// Creates an empty queue.
  pub(super) fn new() -> Self {
    Self {
      entry: RefCell::new(HashMap::new()),
    }
  }

  /// Registers the caller as leader, or returns `false` as a follower.
  pub(super) fn enter(&self, key: AutoIdKey) -> bool {
    let mut entry = self.entry.borrow_mut();
    if entry.contains_key(&key) {
      return false;
    }
    entry.insert(key, Rc::new(Notify::new()));
    true
  }

  /// Awaits the completion of the current leader.
  pub(super) async fn wait(&self, key: AutoIdKey) {
    let notify = self.entry.borrow().get(&key).cloned();
    if let Some(notify) = notify {
      notify.notified().await;
    }
  }

  /// Wakes every follower of one completed leader.
  fn finish(&self, key: AutoIdKey) {
    let Some(notify) = self.entry.borrow_mut().remove(&key) else {
      return;
    };
    notify.notify_waiter_li();
  }
}

/// Leader guard that always releases its followers.
pub(super) struct FlightLead<'a> {
  flight: &'a Flight,
  key: AutoIdKey,
}

impl<'a> FlightLead<'a> {
  /// Registers `key` as led by the current task.
  pub(super) fn new(flight: &'a Flight, key: AutoIdKey) -> Self {
    Self { flight, key }
  }
}

impl Drop for FlightLead<'_> {
  fn drop(&mut self) {
    self.flight.finish(self.key);
  }
}
