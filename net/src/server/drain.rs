//! Graceful shutdown drain of one core server.
//!
//! Parked connections are unparked in bounded batches so the driver can check
//! the drain deadline between batches. Every batch dispatches its protocol
//! diagnostics concurrently under a per-connection timeout, so one peer that
//! never reads its final message cannot serialize the whole drain. Once the
//! deadline expires, the remaining parked sockets are closed directly instead
//! of being re-adopted into the reactor.

use core::{mem::take, pin::pin};
use std::{rc::Rc, time::Instant};

use anydb_engine_spi::ProtocolServerSpi;
use hio::{
  Either, select,
  time::{timeout, timeout_at},
};

use super::{CoreHook, CoreServer, DRAIN_TIMEOUT, task::pinned};

/// Parked connections unparked per batch before the deadline is re-checked.
const SHUTDOWN_DRAIN_BATCH: usize = 64;

impl<H: ProtocolServerSpi + 'static, K: CoreHook<H>> CoreServer<H, K>
where
  H::Conn: 'static,
  H::Idle: 'static,
{
  /// Closes the accept gate, drains idle state and aborts stragglers.
  pub(super) async fn shutdown_drain(&mut self) {
    let hard_deadline = Instant::now() + DRAIN_TIMEOUT;
    self.hook.shutdown_started();
    // Stop accepting first. A driver task that outlives the deadline is
    // cancelled instead of pinning the whole drain on its own await.
    if let Some(mut task) = self.accept_task.take()
      && timeout_at(hard_deadline, &mut task).await.is_err()
    {
      log::debug!("anydb_net: accept task exceeded the shutdown deadline");
      task.cancel();
    }
    // Unauthenticated peers are not covered by the hot-session grace period:
    // a half-open startup cannot make shutdown wait for `shutdown_grace`.
    self.handshake_abort.abort();
    // The accept task has stopped, so the inbox is stable: every queued
    // transport is rejected through its protocol instead of being dropped
    // silently.
    self.reap_event().await;
    if let Some(mut task) = self.cancel_task.take()
      && timeout_at(hard_deadline, &mut task).await.is_err()
    {
      log::debug!("anydb_net: cancel pump exceeded the shutdown deadline");
      task.cancel();
    }
    loop {
      if Instant::now() >= hard_deadline {
        break;
      }
      let outcome = self.idle.drain_batch(SHUTDOWN_DRAIN_BATCH);
      let drained = outcome.resumed_li.is_empty() && outcome.lost_id_li.is_empty();
      let mut task_li = Vec::with_capacity(outcome.resumed_li.len());
      for resumed in outcome.resumed_li {
        let id = resumed.id;
        match self.spawn_shutdown_idle(resumed) {
          Some(handle) => task_li.push(handle),
          // The gate has not closed yet, so this only happens while the
          // runtime is already tearing the server down.
          None => self.close_id(id).await,
        }
      }
      // The diagnostics of one batch run concurrently. Each task is internally
      // bounded by its per-connection timeout, so awaiting the batch keeps at
      // most one batch in flight and drains its completions before the next
      // batch can fill the inbox.
      for handle in task_li {
        let remaining = hard_deadline.saturating_duration_since(Instant::now());
        match timeout(remaining, handle).await {
          Ok(Ok(())) => {}
          // The diagnostic task ended abnormally; its completion still carries
          // the connection id, so the protocol slot is released either way.
          Ok(Err(err)) => log::debug!("anydb_net: shutdown diagnostic task failed: {err:?}"),
          Err(_) => {
            log::debug!("anydb_net: shutdown diagnostics exceeded the drain deadline");
            break;
          }
        }
      }
      self.reap_event().await;
      for id in outcome.lost_id_li {
        self.close_id(id).await;
      }
      if let Some(err) = outcome.first_err {
        log::debug!("anydb_net: shutdown drain failed: {err:?}");
      }
      if drained {
        break;
      }
    }
    // The deadline expired or the parked set emptied: any connection still
    // parked is closed directly, without another rehydrate round trip.
    for id in self.idle.close_remaining() {
      self.close_id(id).await;
    }
    // Every shutdown diagnostic holds a gate lease by now, so closing the gate
    // admits no new session and the wait below covers their completion too.
    drop(self.gate.close());
    // Session tasks publish their completion before they drop their gate
    // lease, so reaping while the gate drains cannot deadlock on a full inbox.
    let grace_deadline = Instant::now() + self.cfg.shutdown_grace;
    if !self.await_gate(grace_deadline).await {
      self.hook.shutdown_abort();
      self.shutdown_abort.abort();
      if !self.await_gate(hard_deadline).await {
        log::debug!("anydb_net: shutdown drain exceeded {DRAIN_TIMEOUT:?}");
        // Last-resort reclamation: a session that never published its
        // completion would otherwise drop its protocol state with the server.
        for id in take(&mut self.live_id_li) {
          pinned(|| self.hook.conn_closed(id)).await;
        }
      }
    }
    // Session tasks that finished during the drain published their completion;
    // reaping releases the protocol slots instead of leaking them with the
    // dropped inbox.
    self.reap_event().await;
    self.publish_stat();
  }

  /// Waits until every active session released its gate lease, reaping the
  /// completion inbox on the way so a full inbox never blocks a finishing task.
  ///
  /// Returns `false` when `deadline` elapsed first.
  async fn await_gate(&mut self, deadline: Instant) -> bool {
    let gate = Rc::clone(&self.gate);
    let mut close = pin!(gate.close());
    loop {
      match select(timeout_at(deadline, close.as_mut()), self.event_rx.recv()).await {
        Either::Left(Ok(())) => return true,
        Either::Left(Err(_)) => return false,
        Either::Right(Some(event)) => self.handle_event(event).await,
        // The server owns one sender, so a closed inbox means the runtime is
        // already tearing the server down.
        Either::Right(None) => return true,
      }
    }
  }
}
