//! Generic per-session replay buffers, named savepoint stacks, and bridge refills.

use core::{cell::RefCell, future::Future};
use std::rc::Rc;

use hio_exec::ReplayBuffer;
use ihash::HashMap;

/// Per-session replay buffer paired with optional extra state.
pub(crate) struct SessionReplayState<Op, Reply, Extra = ()> {
  pub(crate) replay: ReplayBuffer<Op, Reply>,
  pub(crate) extra: Extra,
}

impl<Op, Reply, Extra: Default> Default for SessionReplayState<Op, Reply, Extra> {
  fn default() -> Self {
    Self {
      replay: ReplayBuffer::new(),
      extra: Extra::default(),
    }
  }
}

impl<Op, Reply, Extra: Default + PartialEq> SessionReplayState<Op, Reply, Extra> {
  fn is_empty(&self) -> bool {
    self.replay.is_idle() && self.extra == Extra::default()
  }
}

type ReplayStateMap<Op, Reply, Extra> =
  Rc<RefCell<HashMap<u64, SessionReplayState<Op, Reply, Extra>>>>;

/// Keyed per-session replay table shared across clones of one plugin backend.
pub(crate) struct SessionReplayMap<Op, Reply, Extra = ()> {
  pub(crate) states: ReplayStateMap<Op, Reply, Extra>,
}

impl<Op, Reply, Extra> Clone for SessionReplayMap<Op, Reply, Extra> {
  fn clone(&self) -> Self {
    Self {
      states: Rc::clone(&self.states),
    }
  }
}

impl<Op, Reply, Extra: Default + PartialEq> Default for SessionReplayMap<Op, Reply, Extra> {
  fn default() -> Self {
    Self::new()
  }
}

impl<Op, Reply, Extra: Default + PartialEq> SessionReplayMap<Op, Reply, Extra> {
  /// Builds an empty replay table.
  pub(crate) fn new() -> Self {
    Self {
      states: Rc::new(RefCell::new(HashMap::default())),
    }
  }

  /// Starts a retryable evaluation frame for `key`.
  pub(crate) fn begin_eval(&self, key: u64) {
    self
      .states
      .borrow_mut()
      .entry(key)
      .or_default()
      .replay
      .begin_eval();
  }

  /// Rewinds the replay cursor for `key` to the start of the active frame.
  pub(crate) fn reset_eval_cursor(&self, key: u64) {
    if let Some(state) = self.states.borrow_mut().get_mut(&key) {
      state.replay.reset_eval_cursor();
    }
  }

  /// Current replay cursor for `key`, or `0` when no session entry exists.
  pub(crate) fn cursor(&self, key: u64) -> usize {
    self
      .states
      .borrow()
      .get(&key)
      .map_or(0, |state| state.replay.cursor())
  }

  /// Advances the replay cursor for `key` by `delta` slots.
  pub(crate) fn advance_cursor(&self, key: u64, delta: usize) {
    if delta == 0 {
      return;
    }
    if let Some(state) = self.states.borrow_mut().get_mut(&key) {
      let target = state
        .replay
        .cursor()
        .saturating_add(delta)
        .min(state.replay.reply_len());
      while state.replay.cursor() < target {
        state.replay.advance_cursor();
      }
    }
  }

  /// Drops uncommitted replies from the active evaluation frame and rewinds the cursor.
  pub(crate) fn rollback_eval_cursor(&self, key: u64) {
    if let Some(state) = self.states.borrow_mut().get_mut(&key) {
      state.replay.rollback_eval_cursor();
    }
  }

  /// Ends the active evaluation frame for `key` and removes the entry when idle.
  pub(crate) fn finish_eval(&self, key: u64) {
    let mut states = self.states.borrow_mut();
    if let Some(state) = states.get_mut(&key) {
      state.replay.finish_eval();
      if state.is_empty() {
        states.remove(&key);
      }
    }
  }

  /// Drops all retained state for session `key`.
  pub(crate) fn clear_session(&self, key: u64) {
    self.states.borrow_mut().remove(&key);
  }

  /// Takes pending operations staged for `key`, or `None` when none exist.
  pub(crate) fn take_pending(&self, key: u64) -> Option<Vec<Op>> {
    let mut states = self.states.borrow_mut();
    let state = states.get_mut(&key)?;
    if !state.replay.has_pending() {
      return None;
    }
    Some(state.replay.take_pending())
  }

  /// Appends resolved replies produced by an async refill pass for `key`.
  pub(crate) fn push_replies<I: IntoIterator<Item = Reply>>(&self, key: u64, replies: I) {
    self
      .states
      .borrow_mut()
      .entry(key)
      .or_default()
      .replay
      .push_replies(replies);
  }

  /// Replays the next buffered reply for `key`, or transforms and stages `op`.
  pub(crate) fn replay_or_stage_with<T>(
    &self,
    key: u64,
    op: Op,
    map_op: impl FnOnce(Op, &Extra) -> Op,
    on_reply: impl FnOnce(&Reply) -> T,
  ) -> Option<T> {
    let mut states = self.states.borrow_mut();
    let state = states.entry(key).or_default();
    if let Some(reply) = state.replay.replay_next() {
      return Some(on_reply(reply));
    }
    let op = map_op(op, &state.extra);
    state.replay.stage(op);
    None
  }

  /// Updates the extra session state attached to `key`.
  pub(crate) fn set_extra(&self, key: u64, extra: Extra) {
    self.states.borrow_mut().entry(key).or_default().extra = extra;
  }

  /// Executes staged operations for `key` sequentially against a cloned bridge handle.
  ///
  /// Both the state map borrow and the bridge slot borrow are released before
  /// awaiting any operation so re-entrant borrows on other sessions stay safe.
  pub(crate) async fn refill_bridge<Bridge, F, Fut>(
    &self,
    key: u64,
    bridge_slot: &RefCell<Option<Bridge>>,
    mut eval_op: F,
  ) where
    Bridge: Clone,
    F: FnMut(Op, Option<Bridge>) -> Fut,
    Fut: Future<Output = Reply>,
  {
    let Some(pending) = self.take_pending(key) else {
      return;
    };
    let bridge = bridge_slot.borrow().clone();
    let mut results = Vec::with_capacity(pending.len());
    for op in pending {
      results.push(eval_op(op, bridge.clone()).await);
    }
    self.push_replies(key, results);
  }
}

/// Per-session replay buffer combined with a transaction stack and named savepoints.
pub(crate) struct SessionTxnReplayState<Op, Reply, Txn> {
  txn_stack: Vec<Txn>,
  replay: ReplayBuffer<Op, Reply>,
  savepoint_li: Vec<String>,
}

impl<Op, Reply, Txn> Default for SessionTxnReplayState<Op, Reply, Txn> {
  fn default() -> Self {
    Self {
      txn_stack: Vec::new(),
      replay: ReplayBuffer::new(),
      savepoint_li: Vec::new(),
    }
  }
}

impl<Op, Reply, Txn> SessionTxnReplayState<Op, Reply, Txn> {
  fn is_empty(&self) -> bool {
    self.txn_stack.is_empty() && self.savepoint_li.is_empty() && self.replay.is_idle()
  }

  fn savepoint_tail(&self, name: &str) -> Option<(usize, usize)> {
    let pos = self
      .savepoint_li
      .iter()
      .rposition(|saved| saved.as_str() == name)?;
    Some((pos, self.savepoint_li.len() - pos))
  }
}

type TxnStateMap<Op, Reply, Txn> = Rc<RefCell<HashMap<u64, SessionTxnReplayState<Op, Reply, Txn>>>>;

/// Result of taking pending operations together with the top bound transaction entry.
pub(crate) enum PendingTxn<Op, Txn> {
  /// No session entry or pending operation exists.
  Empty,
  /// Pending operations existed without a bound transaction (pending queue cleared).
  MissingTxn,
  /// Pending operations and a cloned top transaction entry ready for refill.
  Ready(Vec<Op>, Txn),
}

/// RAII guard binding one transaction entry onto a session's active stack.
pub(crate) struct TxnGuard<Op, Reply, Txn> {
  states: TxnStateMap<Op, Reply, Txn>,
  key: u64,
}

impl<Op, Reply, Txn> Drop for TxnGuard<Op, Reply, Txn> {
  fn drop(&mut self) {
    let mut states = self.states.borrow_mut();
    if let Some(state) = states.get_mut(&self.key) {
      state.txn_stack.pop();
      if state.is_empty() {
        states.remove(&self.key);
      }
    }
  }
}

/// Keyed per-session replay table with transaction stacking and named savepoints.
pub(crate) struct SessionTxnReplayMap<Op, Reply, Txn> {
  pub(crate) states: TxnStateMap<Op, Reply, Txn>,
}

impl<Op, Reply, Txn> Clone for SessionTxnReplayMap<Op, Reply, Txn> {
  fn clone(&self) -> Self {
    Self {
      states: Rc::clone(&self.states),
    }
  }
}

impl<Op, Reply, Txn> Default for SessionTxnReplayMap<Op, Reply, Txn> {
  fn default() -> Self {
    Self::new()
  }
}

impl<Op, Reply, Txn> SessionTxnReplayMap<Op, Reply, Txn> {
  /// Builds an empty transactional replay table.
  pub(crate) fn new() -> Self {
    Self {
      states: Rc::new(RefCell::new(HashMap::default())),
    }
  }

  /// Pushes `txn` onto session `key`'s active stack until the returned guard drops.
  pub(crate) fn bind_txn(&self, key: u64, txn: Txn) -> TxnGuard<Op, Reply, Txn> {
    {
      let mut states = self.states.borrow_mut();
      states.entry(key).or_default().txn_stack.push(txn);
    }
    TxnGuard {
      states: Rc::clone(&self.states),
      key,
    }
  }

  /// Starts a retryable evaluation frame for `key`.
  pub(crate) fn begin_eval(&self, key: u64) {
    self
      .states
      .borrow_mut()
      .entry(key)
      .or_default()
      .replay
      .begin_eval();
  }

  /// Rewinds the replay cursor for `key` to the start of the active evaluation frame.
  pub(crate) fn reset_eval_cursor(&self, key: u64) {
    if let Some(state) = self.states.borrow_mut().get_mut(&key) {
      state.replay.reset_eval_cursor();
    }
  }

  /// Current replay cursor for `key`, or `0` when no session entry exists.
  pub(crate) fn cursor(&self, key: u64) -> usize {
    self
      .states
      .borrow()
      .get(&key)
      .map_or(0, |state| state.replay.cursor())
  }

  /// Advances the replay cursor for `key` by `delta` slots.
  pub(crate) fn advance_cursor(&self, key: u64, delta: usize) {
    if delta == 0 {
      return;
    }
    if let Some(state) = self.states.borrow_mut().get_mut(&key) {
      let target = state
        .replay
        .cursor()
        .saturating_add(delta)
        .min(state.replay.reply_len());
      while state.replay.cursor() < target {
        state.replay.advance_cursor();
      }
    }
  }

  /// Drops uncommitted replies from the active evaluation frame and rewinds the cursor.
  pub(crate) fn rollback_eval_cursor(&self, key: u64) {
    if let Some(state) = self.states.borrow_mut().get_mut(&key) {
      state.replay.rollback_eval_cursor();
    }
  }

  /// Records a named savepoint watermark at the start of a session savepoint.
  pub(crate) fn push_savepoint(&self, key: u64, name: &str) {
    let mut states = self.states.borrow_mut();
    let state = states.entry(key).or_default();
    state.replay.push_savepoint();
    state.savepoint_li.push(name.to_owned());
  }

  /// Releases the last `name` savepoint and every nested savepoint while keeping replies.
  pub(crate) fn release_savepoint(&self, key: u64, name: &str) {
    let mut states = self.states.borrow_mut();
    let Some(state) = states.get_mut(&key) else {
      return;
    };
    let Some((pos, release_cnt)) = state.savepoint_tail(name) else {
      return;
    };
    state.savepoint_li.truncate(pos);
    for _ in 0..release_cnt {
      state.replay.release_savepoint();
    }
    if state.is_empty() {
      states.remove(&key);
    }
  }

  /// Discards the last `name` savepoint, nested savepoints, and replies recorded after it.
  pub(crate) fn rollback_savepoint(&self, key: u64, name: &str) {
    let mut states = self.states.borrow_mut();
    let Some(state) = states.get_mut(&key) else {
      return;
    };
    let Some((pos, pop_cnt)) = state.savepoint_tail(name) else {
      return;
    };
    state.savepoint_li.truncate(pos);
    for _ in 0..pop_cnt {
      state.replay.rollback_savepoint();
    }
    if state.is_empty() {
      states.remove(&key);
    }
  }

  /// Discards replies recorded after the last `name` savepoint while keeping `name` open.
  pub(crate) fn rollback_savepoint_to(&self, key: u64, name: &str) {
    let mut states = self.states.borrow_mut();
    let Some(state) = states.get_mut(&key) else {
      return;
    };
    let Some((pos, pop_cnt)) = state.savepoint_tail(name) else {
      return;
    };
    state.savepoint_li.truncate(pos + 1);
    for _ in 0..pop_cnt {
      state.replay.rollback_savepoint();
    }
    state.replay.push_savepoint();
  }

  /// Resets every savepoint watermark and residual staged reply for `key`.
  pub(crate) fn clear_savepoints(&self, key: u64) {
    let mut states = self.states.borrow_mut();
    if let Some(state) = states.get_mut(&key) {
      state.savepoint_li.clear();
      state.replay = ReplayBuffer::new();
    }
  }

  /// Ends the active evaluation frame for `key` and removes the entry when idle.
  pub(crate) fn finish_eval(&self, key: u64) {
    let mut states = self.states.borrow_mut();
    if let Some(state) = states.get_mut(&key) {
      state.replay.finish_eval();
      if state.is_empty() {
        states.remove(&key);
      }
    }
  }

  /// Drops all retained state for session `key`.
  pub(crate) fn clear_session(&self, key: u64) {
    self.states.borrow_mut().remove(&key);
  }

  /// Takes pending operations and a cloned top transaction entry for `key`.
  pub(crate) fn take_pending_with_txn(&self, key: u64) -> PendingTxn<Op, Txn>
  where
    Txn: Clone,
  {
    let mut states = self.states.borrow_mut();
    let Some(state) = states.get_mut(&key) else {
      return PendingTxn::Empty;
    };
    if !state.replay.has_pending() {
      return PendingTxn::Empty;
    }
    let Some(txn) = state.txn_stack.last().cloned() else {
      state.replay.clear_pending();
      return PendingTxn::MissingTxn;
    };
    PendingTxn::Ready(state.replay.take_pending(), txn)
  }

  /// Appends resolved replies produced by an async refill pass for `key`.
  pub(crate) fn push_replies<I: IntoIterator<Item = Reply>>(&self, key: u64, replies: I) {
    self
      .states
      .borrow_mut()
      .entry(key)
      .or_default()
      .replay
      .push_replies(replies);
  }

  /// Replays a matching reply at the current cursor, or stages `make_op()` for refill.
  pub(crate) fn replay_or_stage<T>(
    &self,
    key: u64,
    extract: impl FnOnce(&Reply) -> Option<T>,
    make_op: impl FnOnce() -> Op,
  ) -> Option<T> {
    let mut states = self.states.borrow_mut();
    states
      .entry(key)
      .or_default()
      .replay
      .replay_or_stage(extract, make_op)
  }
}
