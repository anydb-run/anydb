//! Bounded single-core waiter hub scoped by `(org, generation, space, db)`.
//!
//! Uses `ihash` maps and intrusive index links so registration, wakeup, and
//! cancellation are bounded, allocate minimally, and never hold a `RefCell`
//! borrow while calling a task waker.

use core::cell::{Cell, RefCell};
use std::rc::Rc;

use anydb_ddl::ValkeyDbHead;
use hio_sync::{Notified, Notify};
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

/// Isolation scope identifying one logical Valkey database.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct BlockScope {
  pub org_id: u64,
  pub org_gen: u64,
  pub space: u8,
  pub db_id: u64,
}

impl BlockScope {
  /// Builds an isolation scope from a physical `ValkeyDbHead`.
  #[must_use]
  pub const fn from_head(head: ValkeyDbHead) -> Self {
    Self {
      org_id: head.org_id.get(),
      org_gen: head.org_gen,
      space: head.space,
      db_id: head.db_id,
    }
  }
}

/// Data structure family watched by a blocking waiter.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum BlockTarget {
  List,
  Zset,
}

/// Mode passed to `CLIENT UNBLOCK`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum UnblockMode {
  Timeout,
  Error,
}

/// Bounded capacity settings for one worker-local [`WaiterHub`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WaiterLimits {
  /// Maximum concurrent blocked waiters across all scopes on this worker.
  pub max_waiters_global: usize,
  /// Maximum concurrent blocked waiters inside one scope.
  pub max_waiters_per_scope: usize,
  /// Maximum concurrent blocked waiters queued on one `(scope, target, key)`.
  pub max_waiters_per_key: usize,
  /// Maximum distinct keys watched by one waiter.
  pub max_keys_per_waiter: usize,
  /// Maximum distinct waited keys tracked inside one scope.
  pub max_keys_per_scope: usize,
}

impl Default for WaiterLimits {
  fn default() -> Self {
    Self {
      max_waiters_global: 4096,
      max_waiters_per_scope: 1024,
      max_waiters_per_key: 256,
      max_keys_per_waiter: 128,
      max_keys_per_scope: 4096,
    }
  }
}

/// Error returned when a waiter registration cannot be accepted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HubError {
  /// One of the configured global, scope, or per-key waiter bounds was reached.
  LimitExceeded,
  /// The client id already has an active blocking registration in this hub.
  DuplicateClient,
  /// Registration specified zero keys.
  EmptyKeys,
  /// Internal identifier space exhausted.
  IdExhausted,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WaitState {
  Pending,
  Notified,
  Unblocked(UnblockMode),
}

struct WaiterSignal {
  notify: Notify,
  state: Cell<WaitState>,
}

impl WaiterSignal {
  const fn new() -> Self {
    Self {
      notify: Notify::new(),
      state: Cell::new(WaitState::Pending),
    }
  }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct KeyEntry {
  scope: BlockScope,
  target: BlockTarget,
  key: Vec<u8>,
}

struct KeyQueue {
  key_entry: KeyEntry,
  head: Option<u64>,
  tail: Option<u64>,
  len: usize,
}

struct WaiterLink {
  key_id: u64,
  waiter_id: u64,
  prev: Option<u64>,
  next: Option<u64>,
}

struct WaiterRecord {
  client_id: u64,
  scope: BlockScope,
  signal: Rc<WaiterSignal>,
  link_ids: Vec<u64>,
}

#[derive(Default)]
struct ScopeStats {
  waiters: usize,
  keys: usize,
}

struct HubState {
  next_client_id: u64,
  next_waiter_id: u64,
  next_key_id: u64,
  next_link_id: u64,
  waiters: HashMap<u64, WaiterRecord>,
  by_client: HashMap<u64, u64>,
  key_ids: HashMap<KeyEntry, u64>,
  queues: HashMap<u64, KeyQueue>,
  links: HashMap<u64, WaiterLink>,
  scopes: HashMap<BlockScope, ScopeStats>,
}

impl HubState {
  fn new() -> Self {
    Self {
      next_client_id: 1,
      next_waiter_id: 1,
      next_key_id: 1,
      next_link_id: 1,
      waiters: HashMap::new(),
      by_client: HashMap::new(),
      key_ids: HashMap::new(),
      queues: HashMap::new(),
      links: HashMap::new(),
      scopes: HashMap::new(),
    }
  }

  fn take_id(slot: &mut u64) -> Result<u64, HubError> {
    let id = *slot;
    *slot = slot.checked_add(1).ok_or(HubError::IdExhausted)?;
    Ok(id)
  }

  fn dedup_keys<'a>(keys: &[&'a [u8]]) -> Vec<&'a [u8]> {
    let mut seen: HashSet<&'a [u8]> = HashSet::with_capacity(keys.len());
    let mut unique = Vec::with_capacity(keys.len());
    for &raw in keys {
      if seen.insert(raw) {
        unique.push(raw);
      }
    }
    unique
  }

  fn check_limits(
    &self,
    limits: &WaiterLimits,
    scope: &BlockScope,
    target: BlockTarget,
    client_id: u64,
    unique_keys: &[&[u8]],
  ) -> Result<(), HubError> {
    if unique_keys.is_empty() {
      return Err(HubError::EmptyKeys);
    }
    if self.by_client.contains_key(&client_id) {
      return Err(HubError::DuplicateClient);
    }
    if unique_keys.len() > limits.max_keys_per_waiter {
      return Err(HubError::LimitExceeded);
    }
    if self.waiters.len() >= limits.max_waiters_global {
      return Err(HubError::LimitExceeded);
    }
    let stats = self.scopes.get(scope);
    let cur_waiters = stats.map_or(0, |s| s.waiters);
    if cur_waiters >= limits.max_waiters_per_scope {
      return Err(HubError::LimitExceeded);
    }
    let cur_keys = stats.map_or(0, |s| s.keys);
    let mut new_keys = 0_usize;
    for &raw in unique_keys {
      let probe = KeyEntry {
        scope: *scope,
        target,
        key: raw.to_vec(),
      };
      if let Some(&key_id) = self.key_ids.get(&probe) {
        let len = self.queues.get(&key_id).map_or(0, |q| q.len);
        if len >= limits.max_waiters_per_key {
          return Err(HubError::LimitExceeded);
        }
      } else {
        new_keys = new_keys.checked_add(1).ok_or(HubError::LimitExceeded)?;
      }
    }
    if cur_keys
      .checked_add(new_keys)
      .is_none_or(|total| total > limits.max_keys_per_scope)
    {
      return Err(HubError::LimitExceeded);
    }
    Ok(())
  }

  fn register(
    &mut self,
    limits: &WaiterLimits,
    scope: &BlockScope,
    client_id: u64,
    target: BlockTarget,
    keys: &[&[u8]],
  ) -> Result<(u64, Rc<WaiterSignal>), HubError> {
    let unique = Self::dedup_keys(keys);
    self.check_limits(limits, scope, target, client_id, &unique)?;
    let waiter_id = Self::take_id(&mut self.next_waiter_id)?;
    let signal = Rc::new(WaiterSignal::new());
    let mut link_ids = Vec::with_capacity(unique.len());
    let mut inserted_keys = 0_usize;
    for &raw in &unique {
      let entry = KeyEntry {
        scope: *scope,
        target,
        key: raw.to_vec(),
      };
      let key_id = if let Some(&existing) = self.key_ids.get(&entry) {
        existing
      } else {
        let new_id = Self::take_id(&mut self.next_key_id)?;
        self.key_ids.insert(entry.clone(), new_id);
        self.queues.insert(
          new_id,
          KeyQueue {
            key_entry: entry,
            head: None,
            tail: None,
            len: 0,
          },
        );
        inserted_keys += 1;
        new_id
      };
      let link_id = Self::take_id(&mut self.next_link_id)?;
      let Some(queue) = self.queues.get_mut(&key_id) else {
        return Err(HubError::IdExhausted);
      };
      let prev = queue.tail;
      if let Some(prev_id) = prev
        && let Some(prev_link) = self.links.get_mut(&prev_id)
      {
        prev_link.next = Some(link_id);
      } else {
        queue.head = Some(link_id);
      }
      queue.tail = Some(link_id);
      queue.len += 1;
      self.links.insert(
        link_id,
        WaiterLink {
          key_id,
          waiter_id,
          prev,
          next: None,
        },
      );
      link_ids.push(link_id);
    }
    let stats = self.scopes.entry(*scope).or_default();
    stats.waiters += 1;
    stats.keys += inserted_keys;
    self.by_client.insert(client_id, waiter_id);
    self.waiters.insert(
      waiter_id,
      WaiterRecord {
        client_id,
        scope: *scope,
        signal: Rc::clone(&signal),
        link_ids,
      },
    );
    Ok((waiter_id, signal))
  }

  /// Single shared unregister path for cancel, drop, timeout, completion, and unblock.
  ///
  /// Returns the removed record plus any key ids that still hold remaining waiters.
  fn unregister(&mut self, waiter_id: u64) -> Option<(WaiterRecord, Vec<u64>)> {
    let record = self.waiters.remove(&waiter_id)?;
    if self.by_client.get(&record.client_id).copied() == Some(waiter_id) {
      self.by_client.remove(&record.client_id);
    }
    let mut removed_keys = 0_usize;
    let mut live_keys = Vec::with_capacity(record.link_ids.len());
    for &link_id in &record.link_ids {
      let Some(link) = self.links.remove(&link_id) else {
        continue;
      };
      if let Some(prev_id) = link.prev
        && let Some(prev_link) = self.links.get_mut(&prev_id)
      {
        prev_link.next = link.next;
      }
      if let Some(next_id) = link.next
        && let Some(next_link) = self.links.get_mut(&next_id)
      {
        next_link.prev = link.prev;
      }
      let empty = if let Some(queue) = self.queues.get_mut(&link.key_id) {
        if queue.head == Some(link_id) {
          queue.head = link.next;
        }
        if queue.tail == Some(link_id) {
          queue.tail = link.prev;
        }
        queue.len = queue.len.saturating_sub(1);
        queue.len == 0
      } else {
        false
      };
      if empty {
        if let Some(queue) = self.queues.remove(&link.key_id) {
          self.key_ids.remove(&queue.key_entry);
          removed_keys += 1;
        }
      } else if self.queues.contains_key(&link.key_id) {
        live_keys.push(link.key_id);
      }
    }
    if let Some(stats) = self.scopes.get_mut(&record.scope) {
      stats.waiters = stats.waiters.saturating_sub(1);
      stats.keys = stats.keys.saturating_sub(removed_keys);
      if stats.waiters == 0 && stats.keys == 0 {
        self.scopes.remove(&record.scope);
      }
    }
    Some((record, live_keys))
  }

  fn collect_wake_for_key_id(&self, key_id: u64, limit: usize, out: &mut Vec<Rc<WaiterSignal>>) {
    if limit == 0 {
      return;
    }
    let Some(queue) = self.queues.get(&key_id) else {
      return;
    };
    let mut woken = 0_usize;
    let mut cursor = queue.head;
    while woken < limit
      && let Some(link_id) = cursor
    {
      let Some(link) = self.links.get(&link_id) else {
        break;
      };
      if let Some(waiter) = self.waiters.get(&link.waiter_id)
        && waiter.signal.state.get() == WaitState::Pending
      {
        waiter.signal.state.set(WaitState::Notified);
        out.push(Rc::clone(&waiter.signal));
        woken += 1;
      }
      cursor = link.next;
    }
  }
}

struct HubInner {
  limits: WaiterLimits,
  state: RefCell<HubState>,
}

/// Cloneable single-core handle to the bounded blocking waiter hub.
#[derive(Clone)]
pub struct WaiterHub {
  inner: Rc<HubInner>,
}

impl Default for WaiterHub {
  fn default() -> Self {
    Self::new(WaiterLimits::default())
  }
}

impl WaiterHub {
  /// Creates an empty waiter hub enforcing `limits`.
  #[must_use]
  pub fn new(limits: WaiterLimits) -> Self {
    Self {
      inner: Rc::new(HubInner {
        limits,
        state: RefCell::new(HubState::new()),
      }),
    }
  }

  /// Allocates a monotonically increasing non-zero client id on this worker.
  #[must_use]
  pub fn next_client_id(&self) -> u64 {
    let mut state = self.inner.state.borrow_mut();
    let id = state.next_client_id;
    state.next_client_id = id.wrapping_add(1).max(1);
    id
  }

  /// Registers one client waiter atomically across all supplied keys.
  ///
  /// Duplicate keys are deduplicated before checking limits and linking nodes.
  pub fn register(
    &self,
    scope: &BlockScope,
    client_id: u64,
    target: BlockTarget,
    keys: &[&[u8]],
  ) -> Result<WaitTicket, HubError> {
    let (waiter_id, signal) =
      self
        .inner
        .state
        .borrow_mut()
        .register(&self.inner.limits, scope, client_id, target, keys)?;
    Ok(WaitTicket {
      hub: self.clone(),
      waiter_id,
      signal,
      completed: Cell::new(false),
      needs_relay: Cell::new(false),
    })
  }

  /// Wakes up to `count` FIFO pending waiters on `(scope, target, key)`.
  ///
  /// Call only after the corresponding storage transaction has committed.
  pub fn notify_key(
    &self,
    scope: &BlockScope,
    target: BlockTarget,
    key: &[u8],
    count: usize,
  ) -> usize {
    if count == 0 {
      return 0;
    }
    let mut to_wake = Vec::new();
    {
      let state = self.inner.state.borrow();
      if !state.scopes.contains_key(scope) {
        return 0;
      }
      let probe = KeyEntry {
        scope: *scope,
        target,
        key: key.to_vec(),
      };
      if let Some(&key_id) = state.key_ids.get(&probe) {
        state.collect_wake_for_key_id(key_id, count, &mut to_wake);
      }
    }
    let count = to_wake.len();
    for signal in to_wake {
      signal.notify.notify_one();
    }
    count
  }

  /// Wakes every pending waiter in `scope` (used after multi-key script commits).
  pub fn notify_scope(&self, scope: &BlockScope) -> usize {
    let mut to_wake = Vec::new();
    {
      let state = self.inner.state.borrow();
      if !state.scopes.contains_key(scope) {
        return 0;
      }
      for waiter in state.waiters.values() {
        if waiter.scope == *scope && waiter.signal.state.get() == WaitState::Pending {
          waiter.signal.state.set(WaitState::Notified);
          to_wake.push(Rc::clone(&waiter.signal));
        }
      }
    }
    let count = to_wake.len();
    for signal in to_wake {
      signal.notify.notify_one();
    }
    count
  }

  /// Unblocks `client_id` only if it is currently waiting in `scope`.
  ///
  /// Shares the same unregister path as cancel, timeout, and completion.
  pub fn unblock_client(&self, scope: &BlockScope, client_id: u64, mode: UnblockMode) -> bool {
    let signal = {
      let mut state = self.inner.state.borrow_mut();
      let Some(&waiter_id) = state.by_client.get(&client_id) else {
        return false;
      };
      let same_scope = state
        .waiters
        .get(&waiter_id)
        .is_some_and(|record| record.scope == *scope);
      if !same_scope {
        return false;
      }
      let Some((record, _)) = state.unregister(waiter_id) else {
        return false;
      };
      record.signal.state.set(WaitState::Unblocked(mode));
      record.signal
    };
    signal.notify.notify_one();
    true
  }

  fn cancel_and_relay(&self, waiter_id: u64, relay_if_notified: bool, force_relay: bool) {
    let mut relayed = Vec::new();
    {
      let mut state = self.inner.state.borrow_mut();
      let Some((record, live_keys)) = state.unregister(waiter_id) else {
        return;
      };
      // If a notified waiter exits without consuming an item (including after
      // `prepare_recheck` cleared `Notified` for a failed or aborted recheck),
      // pass the wakeup to the next pending waiter on each key still holding waiters.
      if relay_if_notified && (force_relay || record.signal.state.get() == WaitState::Notified) {
        for key_id in live_keys {
          state.collect_wake_for_key_id(key_id, 1, &mut relayed);
        }
      }
    }
    for signal in relayed {
      signal.notify.notify_one();
    }
  }

  /// Returns the number of live registered waiters across all scopes.
  #[must_use]
  pub fn active_waiters(&self) -> usize {
    self.inner.state.borrow().waiters.len()
  }

  /// Returns the number of distinct watched keys currently queued.
  #[must_use]
  pub fn active_keys(&self) -> usize {
    self.inner.state.borrow().queues.len()
  }

  /// Returns the number of live per-key waiter link nodes.
  #[must_use]
  pub fn active_links(&self) -> usize {
    self.inner.state.borrow().links.len()
  }

  /// Returns the number of scopes with residual waiter state.
  #[must_use]
  pub fn active_scopes(&self) -> usize {
    self.inner.state.borrow().scopes.len()
  }

  /// Returns the number of live waiters inside `scope`.
  #[must_use]
  pub fn scope_waiter_count(&self, scope: &BlockScope) -> usize {
    self
      .inner
      .state
      .borrow()
      .scopes
      .get(scope)
      .map_or(0, |s| s.waiters)
  }
}

/// Owned registration handle that always unregisters on drop.
pub struct WaitTicket {
  hub: WaiterHub,
  waiter_id: u64,
  signal: Rc<WaiterSignal>,
  completed: Cell<bool>,
  needs_relay: Cell<bool>,
}

impl WaitTicket {
  /// Returns the unblock mode if `CLIENT UNBLOCK` released this waiter.
  #[must_use]
  pub fn unblock_mode(&self) -> Option<UnblockMode> {
    match self.signal.state.get() {
      WaitState::Unblocked(mode) => Some(mode),
      WaitState::Pending | WaitState::Notified => None,
    }
  }

  /// Returns whether a wakeup or unblock arrived since the last recheck reset.
  #[must_use]
  pub fn is_signaled(&self) -> bool {
    !matches!(self.signal.state.get(), WaitState::Pending)
  }

  /// Clears a prior `Notified` flag before starting a fresh storage recheck.
  ///
  /// Sets `needs_relay` so dropping this ticket before either committing a pop
  /// or confirming the queue is empty via [`Self::finish_recheck_empty`] still
  /// relays the wakeup to the next pending waiter. Any wakeup arriving while
  /// the recheck transaction awaits KV I/O sets `Notified` again and stores a
  /// permit in `Notify`, preventing missed wakes.
  pub fn prepare_recheck(&self) -> Option<UnblockMode> {
    match self.signal.state.get() {
      WaitState::Unblocked(mode) => Some(mode),
      WaitState::Notified => {
        self.signal.state.set(WaitState::Pending);
        self.needs_relay.set(true);
        None
      }
      WaitState::Pending => None,
    }
  }

  /// Clears relay eligibility after a recheck confirmed watched keys are empty.
  pub fn finish_recheck_empty(&self) {
    self.needs_relay.set(false);
  }

  /// Marks this waiter as having committed a pop/move so drop will not relay.
  pub fn mark_completed(&self) {
    self.completed.set(true);
    self.needs_relay.set(false);
  }

  /// Returns a future completing on the next notification or unblock wakeup.
  pub fn notified(&self) -> Notified<'_> {
    self.signal.notify.notified()
  }
}

impl Drop for WaitTicket {
  fn drop(&mut self) {
    let relay = !self.completed.get();
    self
      .hub
      .cancel_and_relay(self.waiter_id, relay, self.needs_relay.get());
  }
}
