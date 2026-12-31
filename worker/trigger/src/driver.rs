//! Event-driven trigger dispatch loop waiting on commit wakeups or due timers.

use std::{
  future::{Future, pending},
  time::Duration,
};

use anydb_spi_worker::{ErrorSink, TriggerOutcome};
use hio_exec::sleep;

use crate::{
  dispatch::{DispatchStats, TriggerDispatcher, WorkerInvoker},
  error::TriggerResult,
  outbox::TriggerOutbox,
};

/// Monotonic millisecond clock supplied by the runtime core.
pub trait TriggerClock {
  /// Returns the current Unix millisecond timestamp.
  fn now_ms(&self) -> u64;
}

/// Default wall-clock implementation of [`TriggerClock`].
#[derive(Debug, Clone, Copy, Default)]
pub struct StdTriggerClock;

impl TriggerClock for StdTriggerClock {
  fn now_ms(&self) -> u64 {
    anydb_base::now_ms()
  }
}

/// Commit-notification and due-timer wakeup source for idle dispatcher cores.
pub trait TriggerWake {
  /// Resolves when a commit notification arrives or `due_ms` is reached.
  ///
  /// `None` means no scheduled outbox item exists, so only a commit wakeup ends the wait.
  fn wait(&self, due_ms: Option<u64>, now_ms: u64) -> impl Future<Output = ()>;
}

/// Default due-timer wake source backed by the active runtime's timer wheel.
///
/// Without an external commit notifier a core waits only for the earliest
/// scheduled outbox timestamp; a `None` due time parks the task until the
/// owning loop is cancelled.
#[derive(Debug, Clone, Copy, Default)]
pub struct StdTriggerWake;

impl TriggerClock for StdTriggerWake {
  fn now_ms(&self) -> u64 {
    StdTriggerClock.now_ms()
  }
}

impl TriggerWake for StdTriggerWake {
  async fn wait(&self, due_ms: Option<u64>, now_ms: u64) {
    if let Some(due) = due_ms {
      let delay_ms = due.saturating_sub(now_ms);
      if delay_ms > 0 {
        sleep(Duration::from_millis(delay_ms)).await;
      }
    } else {
      pending::<()>().await;
    }
  }
}

/// Event-driven trigger loop wrapper around [`TriggerDispatcher`].
pub struct TriggerLoop<O, I, E> {
  dispatcher: TriggerDispatcher<O, I, E>,
}

impl<O: TriggerOutbox, I: WorkerInvoker, E: ErrorSink> TriggerLoop<O, I, E> {
  /// Wraps one dispatcher into an event-driven loop.
  pub fn new(dispatcher: TriggerDispatcher<O, I, E>) -> Self {
    Self { dispatcher }
  }

  /// Returns the earliest pending outbox delivery timestamp.
  pub async fn next_due_ms(&self) -> TriggerResult<Option<u64>> {
    self.dispatcher.next_due_ms().await
  }

  /// Waits for a commit wakeup or the next due timer, then dispatches only if items are due.
  ///
  /// Idle cores perform one wait per loop iteration and never spin or poll storage while waiting.
  pub async fn step<W: TriggerClock + TriggerWake>(
    &self,
    wake: &W,
    max_inflight: usize,
  ) -> TriggerResult<Option<DispatchStats>> {
    let now_ms = wake.now_ms();
    let due_opt = self.dispatcher.next_due_ms().await?;
    if !matches!(due_opt, Some(due) if due <= now_ms) {
      wake.wait(due_opt, now_ms).await;
    }
    let now_after = wake.now_ms();
    let due_after = self.dispatcher.next_due_ms().await?;
    if matches!(due_after, Some(due) if due <= now_after) {
      let stats = self
        .dispatcher
        .dispatch_once(now_after, max_inflight)
        .await?;
      return Ok(Some(stats));
    }
    Ok(None)
  }
}

/// Converts an engine outcome list into retry outcomes when it is shorter than `event_cnt`.
pub fn outcome_pad(outcome_li: Vec<TriggerOutcome>, event_cnt: usize) -> Vec<TriggerOutcome> {
  let mut out = outcome_li;
  while out.len() < event_cnt {
    out.push(TriggerOutcome::Retry {
      code: Box::from("EMPTY_REPLY"),
      msg: Box::from("missing engine trigger outcome"),
    });
  }
  out.truncate(event_cnt);
  out
}
