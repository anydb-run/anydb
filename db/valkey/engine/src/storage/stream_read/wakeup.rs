//! Commit wakeup adapter for blocking `XREAD` and `XREADGROUP`, backed by [`WaiterHub`].
//!
//! Waiters register a bounded [`WaitTicket`] before opening their read snapshot,
//! release the transaction completely while sleeping, and wake when producers
//! commit via [`StreamWakeup::notify_key`] or [`StreamWakeup::notify_scope`].

use core::time::Duration;
use std::time::Instant;

use anydb_ddl::ValkeyDbHead;
use anydb_valkey_lua::ScriptReply as Reply;
use hio::{Either, select, time::sleep};
use hio_sync::AbortToken;

use super::super::blocking::{
  BlockScope, BlockTarget, HubError, UnblockMode, WaitTicket, WaiterHub, waiter_hub,
};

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

/// Worker-local commit notification adapter backed by the shared [`WaiterHub`].
#[derive(Clone)]
pub(crate) struct StreamWakeup {
  hub: WaiterHub,
}

impl Default for StreamWakeup {
  fn default() -> Self {
    Self::new()
  }
}

impl StreamWakeup {
  /// Creates a stream wakeup adapter sharing the worker-local [`WaiterHub`].
  pub(crate) fn new() -> Self {
    Self { hub: waiter_hub() }
  }

  /// Registers a bounded stream waiter for every unique logical key before reading a snapshot.
  pub(super) fn register(
    &self,
    head: ValkeyDbHead,
    client_id: u64,
    keys: &[&[u8]],
  ) -> Result<StreamWaitTicket, HubError> {
    let scope = BlockScope::from_head(head);
    let cid = if client_id != 0 {
      client_id
    } else {
      self.hub.next_client_id()
    };
    let ticket = self.hub.register(&scope, cid, BlockTarget::Stream, keys)?;
    Ok(StreamWaitTicket { ticket })
  }

  /// Wakes every pending stream waiter registered on `(head, key)`.
  ///
  /// Callers must invoke this strictly after the mutating KV transaction commits.
  pub(crate) fn notify_key(&self, head: ValkeyDbHead, key: &[u8]) {
    let scope = BlockScope::from_head(head);
    self
      .hub
      .notify_key(&scope, BlockTarget::Stream, key, usize::MAX);
  }

  /// Wakes every waiter registered on any key inside `head`'s scope.
  ///
  /// Callers must invoke this strictly after the mutating KV transaction commits.
  pub(crate) fn notify_scope(&self, head: ValkeyDbHead) {
    let scope = BlockScope::from_head(head);
    self.hub.notify_scope(&scope);
  }
}

/// Scoped registration for one blocking read attempt; unregisters on drop.
pub(super) struct StreamWaitTicket {
  ticket: WaitTicket,
}

impl StreamWaitTicket {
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
      return match select(self.ticket.notified(), abort.aborted()).await {
        Either::Left(()) => WakeResult::Notified,
        Either::Right(()) => WakeResult::Aborted,
      };
    };
    let remaining = end.saturating_duration_since(now);
    match wait_with_timeout(&self.ticket, remaining, abort).await {
      WakeResult::TimedOut if is_refresh => WakeResult::Refresh,
      other => other,
    }
  }

  pub(super) fn mark_completed(&self) {
    self.ticket.mark_completed();
  }

  pub(super) fn unblock_mode(&self) -> Option<UnblockMode> {
    self.ticket.unblock_mode()
  }
}

async fn wait_with_timeout(
  ticket: &WaitTicket,
  remaining: Duration,
  abort: &AbortToken,
) -> WakeResult {
  match select(ticket.notified(), select(sleep(remaining), abort.aborted())).await {
    Either::Left(()) => WakeResult::Notified,
    Either::Right(Either::Left(())) => WakeResult::TimedOut,
    Either::Right(Either::Right(())) => WakeResult::Aborted,
  }
}
