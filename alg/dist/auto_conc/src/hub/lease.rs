//! RAII concurrency lease and its wait-queue guard.

use std::{
  future::poll_fn,
  pin::pin,
  task::{Context, Poll},
  time::Duration,
};

use hio_exec::sleep;

use super::{Acquire, Hub, Outcome, QueuedRes, wake_all};

/// RAII concurrency lease for a single HTTP request attempt.
///
/// Dropping without calling [`Self::settle`] releases the slot with [`Outcome::Abort`].
#[derive(Debug)]
pub struct Lease<'a> {
  pub(in crate::hub) hub: &'a Hub,
  pub(in crate::hub) slot: usize,
  pub(in crate::hub) epoch: u64,
  pub(in crate::hub) in_stream: bool,
  pub(in crate::hub) settled: bool,
}

impl Lease<'_> {
  /// Assigned slot index.
  #[inline]
  pub fn slot(&self) -> usize {
    self.slot
  }

  /// Mark first response data arrival, feed TTFT telemetry, and unlock data-gated ramp expansion.
  pub fn on_first_byte(&mut self, ttft: Duration) {
    if !self.in_stream {
      self.in_stream = true;
      self.hub.on_first_byte(self.slot, ttft);
    }
  }

  /// Settle this attempt and immediately return the slot; returns a cooldown hint when backing off.
  pub fn settle(mut self, outcome: Outcome) -> Option<Duration> {
    self.settled = true;
    self
      .hub
      .settle_inner(self.slot, self.epoch, self.in_stream, outcome)
  }
}

impl Drop for Lease<'_> {
  fn drop(&mut self) {
    if !self.settled {
      self.settled = true;
      self
        .hub
        .settle_inner(self.slot, self.epoch, self.in_stream, Outcome::Abort);
    }
  }
}

/// Tracks an queued waiter so it can be removed on successful acquire.
#[derive(Debug)]
pub(in crate::hub) struct WaitGuard<'a> {
  hub: &'a Hub,
  ticket: u32,
  active: bool,
}

impl<'a> WaitGuard<'a> {
  pub(in crate::hub) fn new(hub: &'a Hub, ticket: u32) -> Self {
    Self {
      hub,
      ticket,
      active: true,
    }
  }

  pub(in crate::hub) fn disarm(&mut self) {
    if self.active {
      self.active = false;
      let mut wake_li = Vec::new();
      {
        let now_ms = self.hub.now_ms();
        let mut inner = self.hub.inner.borrow_mut();
        if inner.wait_q.remove(self.ticket) {
          inner.timer_deadline_ms = None;
        }
        inner.tick_all(now_ms, self.hub.cfg);
        inner.collect_dispatch_wake(now_ms, self.hub.cfg, &mut wake_li);
      }
      wake_all(wake_li);
    }
  }
}

impl Drop for WaitGuard<'_> {
  fn drop(&mut self) {
    self.disarm();
  }
}

enum WaitAction<'a> {
  Done(Acquire<'a>),
  Sleep(Option<Duration>),
}

enum RaceOut<'a> {
  Ready(Acquire<'a>),
  TimerFired,
}

/// Wait-loop body for a queued acquire ticket.
pub(in crate::hub) async fn wait_queued(hub: &Hub, ticket: u32) -> Acquire<'_> {
  loop {
    let mut wake_li = Vec::new();
    let action = {
      let now_ms = hub.now_ms();
      let mut inner = hub.inner.borrow_mut();
      inner.tick_all(now_ms, hub.cfg);
      match inner.try_queued(now_ms, hub.cfg, ticket) {
        QueuedRes::Lease(slot, epoch) => {
          WaitAction::Done(Acquire::Lease(hub.make_lease(slot, epoch)))
        }
        QueuedRes::Exhausted => WaitAction::Done(Acquire::Exhausted),
        QueuedRes::AllDead => WaitAction::Done(Acquire::AllDead),
        QueuedRes::Wait => {
          let wake_in = if inner.wait_q.claim_timer(ticket) {
            inner.wait_q.take_rearm(ticket);
            inner.timer_deadline_ms = inner.next_wake_ms(now_ms, hub.cfg);
            inner
              .timer_deadline_ms
              .map(|t| Duration::from_millis(t.saturating_sub(now_ms).max(1)))
          } else {
            let _ = inner.wait_q.take_rearm(ticket);
            // New waiter may create demand for an earlier slot wake/probe than the active timer owner saw
            inner.collect_rearm_wake(now_ms, hub.cfg, &mut wake_li);
            None
          };
          WaitAction::Sleep(wake_in)
        }
      }
    };
    wake_all(wake_li);

    match action {
      WaitAction::Done(res) => return res,
      WaitAction::Sleep(dur) => {
        let timer_fut = dur.map(sleep);
        let mut timer_pin = pin!(timer_fut);
        let out = poll_fn(|cx: &mut Context<'_>| {
          {
            let now_ms = hub.now_ms();
            let mut inner = hub.inner.borrow_mut();
            inner.tick_all(now_ms, hub.cfg);
            match inner.try_queued(now_ms, hub.cfg, ticket) {
              QueuedRes::Lease(slot, epoch) => {
                return Poll::Ready(RaceOut::Ready(Acquire::Lease(hub.make_lease(slot, epoch))));
              }
              QueuedRes::Exhausted => return Poll::Ready(RaceOut::Ready(Acquire::Exhausted)),
              QueuedRes::AllDead => return Poll::Ready(RaceOut::Ready(Acquire::AllDead)),
              QueuedRes::Wait => {}
            }
            if inner.wait_q.take_rearm(ticket) {
              inner.timer_deadline_ms = None;
              return Poll::Ready(RaceOut::TimerFired);
            }
            inner.wait_q.set_waker(ticket, cx.waker());
          }
          if let Some(t) = timer_pin.as_mut().as_pin_mut()
            && t.poll(cx).is_ready()
          {
            hub.inner.borrow_mut().timer_deadline_ms = None;
            return Poll::Ready(RaceOut::TimerFired);
          }
          Poll::Pending
        })
        .await;

        match out {
          RaceOut::Ready(res) => return res,
          RaceOut::TimerFired => {
            let now_ms = hub.now_ms();
            let mut wake_li = Vec::new();
            {
              let mut inner = hub.inner.borrow_mut();
              inner.tick_all(now_ms, hub.cfg);
              inner.collect_dispatch_wake(now_ms, hub.cfg, &mut wake_li);
            }
            wake_all(wake_li);
          }
        }
      }
    }
  }
}
