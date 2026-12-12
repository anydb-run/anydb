//! Per-core FIFO registry of blocked consumers.
//!
//! A waiter is indexed by the hashes of every key it watches. Dispatch picks
//! the oldest waiter of one key, removes it from every other key queue and
//! resolves its one-shot channel, so a single push wakes a single consumer and
//! a consumer watching several keys can never be woken twice. Cancelling the
//! future removes the registration from all queues; a dispatcher that meets a
//! closed receiver skips it instead of losing the pushed element.

use core::{
  cell::{Cell, RefCell},
  future::Future,
  pin::Pin,
  task::{Context, Poll},
  time::Duration,
};
use std::{collections::VecDeque, rc::Rc, time::Instant};

use anydb_kv::KvClient;
use anydb_valkey_store::key_hash8;
use hio::{
  chan::{RecvTimeoutErr, oneshot::OneshotRx},
  time::{Sleep, sleep_until},
  r#trait::RemoteWake,
};
use ihash::{HashMap, HashMapExt};

use crate::{
  engine::ValkeyQueue,
  error::{Error, Result},
  wake::Waiter,
};

/// One registered waiter.
struct BlockEntry {
  key_hash_li: Vec<[u8; 8]>,
  waiter: Waiter,
  trigger: Rc<Cell<Option<[u8; 8]>>>,
}

/// Per-core waiter registry.
#[derive(Default)]
pub(crate) struct BlockState {
  next_id: u64,
  entry_by_id: HashMap<u64, BlockEntry>,
  id_li_by_key: HashMap<[u8; 8], VecDeque<u64>>,
}

impl BlockState {
  /// Builds an empty registry.
  pub(crate) fn new() -> Self {
    Self {
      next_id: 1,
      entry_by_id: HashMap::with_capacity(16),
      id_li_by_key: HashMap::with_capacity(16),
    }
  }

  /// Registers one waiter on every distinct key hash.
  fn register_hashed(
    &mut self,
    key_hash_li: &[[u8; 8]],
    trigger: Rc<Cell<Option<[u8; 8]>>>,
  ) -> u64 {
    let id = self.next_id;
    self.next_id = self.next_id.wrapping_add(1).max(1);
    for hash in key_hash_li {
      self.id_li_by_key.entry(*hash).or_default().push_back(id);
    }
    self.entry_by_id.insert(
      id,
      BlockEntry {
        key_hash_li: key_hash_li.to_vec(),
        waiter: Waiter::new(),
        trigger,
      },
    );
    id
  }

  /// Drops one registration from the entry map and every key queue.
  fn unlink(&mut self, id: u64, key_hash_li: &[[u8; 8]]) {
    for hash in key_hash_li {
      if let Some(queue) = self.id_li_by_key.get_mut(hash) {
        if let Some(pos) = queue.iter().position(|item| *item == id) {
          queue.remove(pos);
        }
        if queue.is_empty() {
          self.id_li_by_key.remove(hash);
        }
      }
    }
  }

  /// Cancels one registration.
  ///
  /// Returns `false` when the entry was already dispatched, so the caller can
  /// hand the wake over to the next waiter of the same keys.
  pub(crate) fn cancel(&mut self, id: u64) -> bool {
    let Some(entry) = self.entry_by_id.remove(&id) else {
      return false;
    };
    self.unlink(id, &entry.key_hash_li);
    true
  }

  /// Resolves up to `wake_cnt` oldest waiters registered on one key hash.
  pub(crate) fn dispatch(&mut self, key_hash: [u8; 8], wake_cnt: usize) -> usize {
    let mut woken = 0;
    while woken < wake_cnt {
      let Some(id) = self
        .id_li_by_key
        .get_mut(&key_hash)
        .and_then(|queue| queue.pop_front())
      else {
        break;
      };
      let Some(mut entry) = self.entry_by_id.remove(&id) else {
        continue;
      };
      self.unlink(id, &entry.key_hash_li);
      entry.trigger.set(Some(key_hash));
      if entry.waiter.notify() {
        woken += 1;
      }
    }
    woken
  }

  /// Key hashes holding at least one live registration.
  ///
  /// The key queues drop an empty deque on every unlink, so every returned hash
  /// still has a parked waiter to wake.
  pub(crate) fn key_hash_li(&self) -> Vec<[u8; 8]> {
    self.id_li_by_key.keys().copied().collect()
  }

  /// Number of live registrations.
  pub(crate) fn len(&self) -> usize {
    self.entry_by_id.len()
  }
}

/// RAII registration handle.
pub(crate) struct BlockGuard {
  state: Rc<RefCell<BlockState>>,
  id: u64,
  trigger: Rc<Cell<Option<[u8; 8]>>>,
  handled: bool,
}

impl BlockGuard {
  /// Registers one waiter and returns its guard.
  pub(crate) fn register(state: Rc<RefCell<BlockState>>, key_li: &[Vec<u8>]) -> Self {
    let mut key_hash_li = Vec::with_capacity(key_li.len());
    for key in key_li {
      let hash = key_hash8(key);
      if !key_hash_li.contains(&hash) {
        key_hash_li.push(hash);
      }
    }
    let trigger = Rc::new(Cell::new(None));
    let id = state
      .borrow_mut()
      .register_hashed(&key_hash_li, Rc::clone(&trigger));
    Self {
      state,
      id,
      trigger,
      handled: false,
    }
  }

  /// Marks this wake as consumed, so dropping the guard cannot re-dispatch it.
  #[inline]
  pub(crate) fn mark_handled(&mut self) {
    self.handled = true;
  }

  /// Takes the one-shot receiver so the caller can await the wake.
  pub(crate) fn take_rx(&mut self) -> Option<OneshotRx<()>> {
    self
      .state
      .borrow_mut()
      .entry_by_id
      .get_mut(&self.id)
      .and_then(|entry| entry.waiter.take_rx())
  }
}

impl Drop for BlockGuard {
  fn drop(&mut self) {
    let existed = self.state.borrow_mut().cancel(self.id);
    if !existed && !self.handled {
      // The waiter was dispatched but the future died before it could pop, so
      // hand the wake to the next waiter of the key that actually triggered it.
      if let Some(hash) = self.trigger.get() {
        self.state.borrow_mut().dispatch(hash, 1);
      }
    }
  }
}

/// Converts a relative timeout into an absolute deadline.
pub(crate) fn deadline_of(timeout: Option<Duration>) -> Option<Instant> {
  timeout
    .filter(|dur| !dur.is_zero())
    .map(|dur| Instant::now() + dur)
}

/// Sleeps until one absolute deadline.
///
/// On an `hio` core this arms the runtime timing wheel. Outside a runtime it
/// re-arms its own waker, which keeps deterministic tests progressing without
/// requiring an executor.
pub(crate) struct DeadlineWait {
  at: Instant,
  sleep: Option<Pin<Box<Sleep>>>,
}

impl DeadlineWait {
  /// Builds a wait for `at`.
  pub(crate) fn new(at: Instant) -> Self {
    Self { at, sleep: None }
  }
}

impl Future for DeadlineWait {
  type Output = ();

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let this = self.get_mut();
    if Instant::now() >= this.at {
      return Poll::Ready(());
    }
    if this.sleep.is_none() {
      if hio::try_current_driver().is_some() {
        this.sleep = Some(Box::pin(sleep_until(this.at)));
      } else {
        cx.waker().wake_by_ref();
        return Poll::Pending;
      }
    }
    match this.sleep.as_mut() {
      Some(sleep) => sleep.as_mut().poll(cx),
      None => Poll::Pending,
    }
  }
}

/// Outcome of one blocked wait.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BlockOutcome {
  /// A producer woke the waiter.
  Woken,
  /// The client deadline elapsed.
  TimedOut,
  /// The waiter channel closed.
  Closed,
}

impl<B: KvClient + 'static, W: RemoteWake> ValkeyQueue<B, W> {
  /// Repeats `attempt` until it returns a value, the deadline elapses or the
  /// wake channel closes.
  ///
  /// Every blocking list, sorted-set and stream command funnels through this
  /// one combinator: it retries once after registration to close the lost-wake
  /// window and then parks on the one-shot wake raced against the deadline.
  pub(crate) async fn wait_for_key_change<T, F>(
    &self,
    key_li: &[Vec<u8>],
    deadline: Option<Instant>,
    mut attempt: F,
  ) -> Result<Option<T>>
  where
    F: AsyncFnMut() -> Result<Option<T>>,
  {
    let mut triggered: Option<BlockGuard> = None;
    loop {
      // A rotation or flush drops the backend binding while this command still
      // holds the engine `Rc`. Reporting the stale binding lets the caller
      // reopen a fresh engine and keep the original absolute deadline instead
      // of re-parking on an engine the wake pump can no longer reach.
      if self.binding_stale() {
        return Err(Error::StaleBinding);
      }
      if let Some(value) = attempt().await? {
        if let Some(mut guard) = triggered.take() {
          guard.mark_handled();
        }
        return Ok(Some(value));
      }
      if deadline.is_some_and(|at| Instant::now() >= at) {
        // Dropping an unhandled triggered guard hands its wake to the next
        // waiter of the same key instead of losing it across the cancel.
        return Ok(None);
      }
      // The attempt consumed the wake and found nothing. Marking it handled
      // stops the guard from re-dispatching the empty wake to another waiter,
      // which would otherwise hand it back and forth forever.
      if let Some(mut guard) = triggered.take() {
        guard.mark_handled();
      }
      let mut guard = self.register_guard(key_li);
      if let Some(value) = attempt().await? {
        guard.mark_handled();
        return Ok(Some(value));
      }
      let Some(mut rx) = guard.take_rx() else {
        // The entry was dispatched between the recheck and this take; keep the
        // guard so the next attempt consumes the wake or hands it on.
        triggered = Some(guard);
        continue;
      };
      match await_wake(&mut rx, deadline).await {
        // Keep the guard until the next attempt decides whether this wake was
        // consumed; only then may the quota be released or marked handled.
        BlockOutcome::Woken => triggered = Some(guard),
        BlockOutcome::TimedOut | BlockOutcome::Closed => return Ok(None),
      }
    }
  }
}

/// Awaits one wake or the absolute client deadline.
pub(crate) async fn await_wake(rx: &mut OneshotRx<()>, deadline: Option<Instant>) -> BlockOutcome {
  match deadline {
    Some(at) => match rx.recv_with_timer(DeadlineWait::new(at)).await {
      Ok(()) => BlockOutcome::Woken,
      Err(RecvTimeoutErr::Timeout) => BlockOutcome::TimedOut,
      Err(RecvTimeoutErr::Closed) => BlockOutcome::Closed,
    },
    None => match rx.await {
      Ok(()) => BlockOutcome::Woken,
      Err(_) => BlockOutcome::Closed,
    },
  }
}
