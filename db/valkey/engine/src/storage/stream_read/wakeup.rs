//! Single-core commit wakeup hub for blocking `XREAD` and `XREADGROUP`.
//!
//! Waiters register a dedicated [`Notify`] handle *before* opening their read
//! snapshot, then release the transaction completely while sleeping. Producers
//! call [`StreamWakeup::notify_key`] only *after* their transaction commits.

use core::{cell::RefCell, time::Duration};
use std::{rc::Rc, time::Instant};

use anydb_ddl::ValkeyDbHead;
use anydb_valkey_lua::ScriptReply as Reply;
use hio::{Either, select, time::sleep};
use hio_sync::{AbortToken, Notify};
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

/// Outcome of a blocking stream read command.
#[derive(Debug, PartialEq)]
pub(crate) enum StreamWaitOutcome {
  /// Command completed normally with a RESP reply (or `NullArray` on timeout).
  Reply(Reply),
  /// Client connection disconnected or its abort token fired while waiting.
  Aborted,
}

/// Result of one wait cycle inside the blocking loop.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum WakeResult {
  /// A producer committed to at least one watched stream key.
  Notified,
  /// Credential refresh interval elapsed while waiting.
  Refresh,
  /// Wait deadline elapsed before any wakeup arrived.
  TimedOut,
  /// Caller abort token fired while waiting.
  Aborted,
}

struct WaitEntry {
  id: u64,
  notify: Rc<Notify>,
}

struct HubState {
  next_id: u64,
  waiters: HashMap<Vec<u8>, Vec<WaitEntry>>,
}

/// Worker-local commit notification hub shared across sessions on one core.
#[derive(Clone)]
pub(crate) struct StreamWakeup {
  inner: Rc<RefCell<HubState>>,
}

impl Default for StreamWakeup {
  fn default() -> Self {
    Self::new()
  }
}

impl StreamWakeup {
  /// Creates an empty single-core wakeup hub.
  pub(crate) fn new() -> Self {
    Self {
      inner: Rc::new(RefCell::new(HubState {
        next_id: 1,
        waiters: HashMap::new(),
      })),
    }
  }

  /// Registers a waiter for every unique physical key before reading a snapshot.
  ///
  /// The returned [`WaitTicket`] removes all registrations automatically on drop.
  pub(super) fn register(&self, keys: &[Vec<u8>]) -> WaitTicket {
    let notify = Rc::new(Notify::new());
    let mut state = self.inner.borrow_mut();
    let id = state.next_id;
    state.next_id = state.next_id.wrapping_add(1).max(1);
    for key in keys {
      state
        .waiters
        .entry(key.clone())
        .or_default()
        .push(WaitEntry {
          id,
          notify: Rc::clone(&notify),
        });
    }
    WaitTicket {
      hub: self.clone(),
      id,
      keys: keys.to_vec(),
      notify,
    }
  }

  /// Wakes every waiter registered on `physical_key`.
  ///
  /// Callers must invoke this strictly after the mutating KV transaction commits.
  pub(crate) fn notify_key(&self, physical_key: &[u8]) {
    let targets: Vec<Rc<Notify>> = {
      let state = self.inner.borrow();
      let Some(slot) = state.waiters.get(physical_key) else {
        return;
      };
      slot.iter().map(|entry| Rc::clone(&entry.notify)).collect()
    };
    for notify in targets {
      notify.notify_one();
    }
  }

  /// Wakes every waiter registered on any key inside `head`'s scope.
  ///
  /// Callers must invoke this strictly after the mutating KV transaction commits.
  pub(crate) fn notify_scope(&self, head: ValkeyDbHead) {
    let prefix = head.encode();
    let targets: Vec<Rc<Notify>> = {
      let state = self.inner.borrow();
      let mut seen = HashSet::new();
      let mut out = Vec::new();
      for (key, slot) in &state.waiters {
        if key.starts_with(&prefix) {
          for entry in slot {
            if seen.insert(entry.id) {
              out.push(Rc::clone(&entry.notify));
            }
          }
        }
      }
      out
    };
    for notify in targets {
      notify.notify_one();
    }
  }
}

/// Scoped registration for one blocking read attempt; unregisters on drop.
pub(super) struct WaitTicket {
  hub: StreamWakeup,
  id: u64,
  keys: Vec<Vec<u8>>,
  notify: Rc<Notify>,
}

impl WaitTicket {
  /// Waits until notified, `refresh` elapses, `deadline` elapses, or `abort` triggers.
  pub(super) async fn wait_step(
    &self,
    deadline: Option<Instant>,
    refresh: Option<Instant>,
    abort: &AbortToken,
  ) -> WakeResult {
    if abort.is_aborted() {
      return WakeResult::Aborted;
    }
    let now = Instant::now();
    if deadline.is_some_and(|end| end <= now) {
      return WakeResult::TimedOut;
    }
    if refresh.is_some_and(|at| at <= now) {
      return WakeResult::Refresh;
    }
    let (step_end, is_refresh) = match (deadline, refresh) {
      (Some(d), Some(r)) if r < d => (Some(r), true),
      (Some(d), _) => (Some(d), false),
      (None, Some(r)) => (Some(r), true),
      (None, None) => (None, false),
    };
    let Some(end) = step_end else {
      return match select(self.notify.notified(), abort.aborted()).await {
        Either::Left(()) => WakeResult::Notified,
        Either::Right(()) => WakeResult::Aborted,
      };
    };
    let remaining = end.saturating_duration_since(now);
    match wait_with_timeout(&self.notify, remaining, abort).await {
      WakeResult::TimedOut if is_refresh => WakeResult::Refresh,
      other => other,
    }
  }
}

async fn wait_with_timeout(notify: &Notify, remaining: Duration, abort: &AbortToken) -> WakeResult {
  match select(notify.notified(), select(sleep(remaining), abort.aborted())).await {
    Either::Left(()) => WakeResult::Notified,
    Either::Right(Either::Left(())) => WakeResult::TimedOut,
    Either::Right(Either::Right(())) => WakeResult::Aborted,
  }
}

impl Drop for WaitTicket {
  fn drop(&mut self) {
    let mut state = self.hub.inner.borrow_mut();
    for key in &self.keys {
      let remove_key = if let Some(slot) = state.waiters.get_mut(key) {
        slot.retain(|entry| entry.id != self.id);
        slot.is_empty()
      } else {
        false
      };
      if remove_key {
        state.waiters.remove(key);
      }
    }
  }
}
