//! Coalescing table and guards shared by the resolver and the DNS client.

use core::{
  cell::{Cell, RefCell},
  future::Future,
  hash::Hash,
};
use std::rc::Rc;

use hio_sync::Notify;
use ihash::{HashMap, HashMapExt};

use crate::error::{DnsError, Result};

/// Retries one lookup may make after its leader was cancelled.
///
/// A leader cancelled by its own caller never queried, so the waiter must retry
/// rather than report a timeout no name server produced. The bound keeps a
/// leader that is cancelled over and over by another task from trapping this
/// caller in a join/abandon spin: past it the caller reports
/// [`DnsError::Timeout`], which is what the cancelled leader used to publish.
pub(crate) const ABANDON_RETRY_MAX: u8 = 2;

/// Default ceiling on concurrently tracked in-flight lookups.
const DEFAULT_MAX_KEYS: usize = 65_536;

/// Shared outcome of one in-flight query.
pub struct Inflight<V = Rc<crate::AddrList>> {
  /// Wakes every waiter once the leader stored the outcome or was abandoned.
  notify: Notify,
  /// Outcome of the leader, absent until it finishes.
  out: RefCell<Option<Result<V>>>,
  /// Set when the leader vanished without an answer, which is not the same as a
  /// failed query: the waiters must join again instead of reporting an error.
  abandoned: Cell<bool>,
}

/// Why one wait on an [`Inflight`] slot ended.
pub(crate) enum WaitOutcome<V = Rc<crate::AddrList>> {
  /// The leader published an outcome, success or failure.
  Done(Result<V>),
  /// The leader was cancelled before it queried, so every waiter has to retry.
  Abandoned,
}

impl<V: Clone> Inflight<V> {
  /// Creates an in-flight slot with no outcome yet.
  fn new() -> Self {
    Self {
      notify: Notify::new(),
      out: RefCell::new(None),
      abandoned: Cell::new(false),
    }
  }

  /// Waits for the leader and returns a clone of its outcome.
  pub(crate) async fn wait_raw(&self) -> WaitOutcome<V> {
    loop {
      let out = self.out.borrow().clone();
      if let Some(out) = out {
        return WaitOutcome::Done(out);
      }
      if self.abandoned.get() {
        return WaitOutcome::Abandoned;
      }
      self.notify.notified().await;
    }
  }
}

/// Which half of a coalesced lookup the caller owns.
pub enum JoinRole<V = Rc<crate::AddrList>> {
  /// Caller must run the query and complete the slot.
  Lead(Rc<Inflight<V>>),
  /// Caller must wait for the leader.
  Wait(Rc<Inflight<V>>),
}

/// Map of active in-flight slots keyed by lookup identity.
type InflightMap<K, V> = RefCell<HashMap<K, Rc<Inflight<V>>>>;

/// Generic singleflight coalescing table keyed by `K` and bounded by `max_keys`.
pub struct Singleflight<K, V> {
  inflight_map: InflightMap<K, V>,
  max_keys: usize,
}

impl<K: Eq + Hash, V: Clone> Default for Singleflight<K, V> {
  fn default() -> Self {
    Self::new()
  }
}

impl<K: Eq + Hash, V: Clone> Singleflight<K, V> {
  /// Creates an empty singleflight table bounded by [`DEFAULT_MAX_KEYS`].
  pub fn new() -> Self {
    Self::with_max_keys(DEFAULT_MAX_KEYS)
  }

  /// Creates an empty singleflight table tracking at most `max_keys` keys.
  ///
  /// A new key past the ceiling still becomes a leader for its own lookup but
  /// is not inserted, so it cannot grow the table or strand followers.
  pub fn with_max_keys(max_keys: usize) -> Self {
    Self {
      inflight_map: RefCell::new(HashMap::new()),
      max_keys,
    }
  }

  /// Joins the in-flight query for `key`, or becomes its leader.
  pub fn join(&self, key: K) -> JoinRole<V> {
    let mut inflight_map = self.inflight_map.borrow_mut();
    if let Some(state) = inflight_map.get(&key) {
      return JoinRole::Wait(Rc::clone(state));
    }
    let state = Rc::new(Inflight::new());
    if inflight_map.len() < self.max_keys {
      inflight_map.insert(key, Rc::clone(&state));
    }
    JoinRole::Lead(state)
  }

  /// Number of in-flight lookups currently tracked.
  pub fn len(&self) -> usize {
    self.inflight_map.borrow().len()
  }

  /// Whether no in-flight lookup is tracked.
  pub fn is_empty(&self) -> bool {
    self.len() == 0
  }

  /// Whether `key` currently has an in-flight entry.
  pub fn contains_key(&self, key: &K) -> bool {
    self.inflight_map.borrow().contains_key(key)
  }

  /// Publishes the leader outcome and wakes every waiter.
  fn complete(&self, key: &K, state: &Rc<Inflight<V>>, out: Result<V>) {
    self.remove_inflight(key);
    *state.out.borrow_mut() = Some(out);
    state.notify.notify_waiter_li();
  }

  /// Releases the in-flight entry of `key` without an outcome and wakes waiters.
  fn abandon(&self, key: &K, state: &Rc<Inflight<V>>) {
    self.remove_inflight(key);
    state.abandoned.set(true);
    state.notify.notify_waiter_li();
  }

  /// Drops the in-flight entry of `key` from the table.
  fn remove_inflight(&self, key: &K) {
    let removed = self.inflight_map.borrow_mut().remove(key);
    // The `Rc` leaves the borrow before it drops, so a destructor may re-enter.
    drop(removed);
  }
}

impl<K: Eq + Hash + Clone, V: Clone> Singleflight<K, V> {
  /// Runs one coalesced lookup, retrying when a cancelled leader abandons its slot.
  ///
  /// `cached` settles a key that is already cached, and `lead` runs the network
  /// query and stores its answer before returning. A leader cancelled while its
  /// future is suspended abandons the slot through [`SingleflightGuard`].
  pub(crate) async fn coalesce<C, F, Fut>(&self, key: K, mut cached: C, mut lead: F) -> Result<V>
  where
    C: FnMut(&K) -> Option<Result<V>>,
    F: FnMut(&K) -> Fut,
    Fut: Future<Output = Result<V>>,
  {
    let mut abandon_cnt = 0u8;
    loop {
      if let Some(out) = cached(&key) {
        return out;
      }
      match self.join(key.clone()) {
        JoinRole::Wait(state) => match state.wait_raw().await {
          WaitOutcome::Done(out) => return out,
          WaitOutcome::Abandoned => {
            abandon_cnt += 1;
            if abandon_cnt > ABANDON_RETRY_MAX {
              return Err(DnsError::Timeout);
            }
          }
        },
        JoinRole::Lead(state) => {
          let guard = SingleflightGuard::new(self, key.clone(), &state);
          let out = lead(&key).await;
          guard.publish(out.clone());
          return out;
        }
      }
    }
  }
}

/// Drop guard ensuring a cancelled singleflight leader abandons its slot.
pub(crate) struct SingleflightGuard<'a, K: Eq + Hash, V: Clone> {
  table: &'a Singleflight<K, V>,
  key: K,
  state: Rc<Inflight<V>>,
  armed: bool,
}

impl<'a, K: Eq + Hash, V: Clone> SingleflightGuard<'a, K, V> {
  /// Arms a guard for one singleflight leader.
  pub(crate) fn new(table: &'a Singleflight<K, V>, key: K, state: &Rc<Inflight<V>>) -> Self {
    Self {
      table,
      key,
      state: Rc::clone(state),
      armed: true,
    }
  }

  /// Publishes the real outcome and disarms the guard.
  pub(crate) fn publish(mut self, out: Result<V>) {
    self.table.complete(&self.key, &self.state, out);
    self.armed = false;
  }
}

impl<K: Eq + Hash, V: Clone> Drop for SingleflightGuard<'_, K, V> {
  fn drop(&mut self) {
    if self.armed {
      self.table.abandon(&self.key, &self.state);
    }
  }
}
