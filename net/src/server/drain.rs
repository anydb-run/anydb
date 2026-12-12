//! Graceful shutdown drain of one core server.
//!
//! Parked connections are unparked in bounded batches so the driver can check
//! the drain deadline between batches. Once the deadline expires, the remaining
//! parked sockets are closed directly instead of being re-adopted into the
//! reactor, so a peer that never reads its diagnostic cannot pin the core.

use core::pin::pin;
use std::{rc::Rc, time::Instant};

use anydb_engine_spi::ProtocolServerSpi;
use hio::{
  Either, select,
  time::{timeout, timeout_at},
};

use super::{CoreEvent, CoreHook, CoreServer, DRAIN_TIMEOUT};

/// Parked connections unparked per batch before the deadline is re-checked.
const SHUTDOWN_DRAIN_BATCH: usize = 64;

impl<H: ProtocolServerSpi + 'static, K: CoreHook<H>> CoreServer<H, K>
where
  H::Conn: 'static,
  H::Idle: 'static,
{
  /// Closes the accept gate, drains idle state and aborts stragglers.
  pub(super) async fn shutdown_drain(&mut self) {
    self.hook.shutdown_started();
    // Stop accepting first. The gate stays open one more step so every queued
    // startup transport can be handed to its protocol, which reports the
    // shutdown diagnostic (`57P03`) before the core stops admitting work.
    if let Some(task) = self.accept_task.take() {
      let _ = task.await;
    }
    // Unauthenticated peers are not covered by the hot-session grace period:
    // a half-open startup cannot make shutdown wait for `shutdown_grace`.
    self.handshake_abort.abort();
    // The accept task has stopped, so the inbox is stable: every queued
    // transport is rejected through its protocol instead of being dropped
    // silently.
    self.reject_pending_incoming().await;
    drop(self.gate.close());
    if let Some(task) = self.cancel_task.take() {
      let _ = task.await;
    }
    // The accept task closed the listener before returning, so the port is
    // already released and a restart cannot hit EADDRINUSE.
    let deadline = Instant::now() + DRAIN_TIMEOUT;
    loop {
      if Instant::now() >= deadline {
        break;
      }
      let outcome = self.idle.drain_batch(SHUTDOWN_DRAIN_BATCH);
      let drained = outcome.resumed_li.is_empty() && outcome.lost_id_li.is_empty();
      // A timed-out diagnostic must not abandon the remaining unparked
      // connections: every id still reaches `close_id`, which releases the
      // protocol lease and its mapping.
      for resumed in outcome.resumed_li {
        let id = resumed.id;
        let remaining = deadline.saturating_duration_since(Instant::now());
        if timeout(remaining, self.hook.shutdown_idle(resumed))
          .await
          .is_err()
        {
          log::debug!("anydb_net: shutdown diagnostic timed out for {id}");
        }
        self.close_id(id).await;
      }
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
    // Session tasks publish their completion before they drop their gate
    // lease, so reaping while the gate drains cannot deadlock on a full inbox.
    let grace_deadline = Instant::now() + self.cfg.shutdown_grace;
    if !self.await_gate(grace_deadline).await {
      self.hook.shutdown_abort();
      self.shutdown_abort.abort();
      let hard_deadline = Instant::now() + DRAIN_TIMEOUT;
      if !self.await_gate(hard_deadline).await {
        log::debug!("anydb_net: shutdown drain exceeded {DRAIN_TIMEOUT:?}");
      }
    }
    // Session tasks that finished during the drain published their completion;
    // reaping releases the protocol slots instead of leaking them with the
    // dropped inbox.
    self.reap_event().await;
    self.publish_stat();
  }

  /// Rejects every accepted transport still queued and applies queued completions.
  ///
  /// Each transport is spawned with the already-aborted handshake token, so the
  /// protocol reports its shutdown diagnostic instead of the socket being
  /// dropped without a reply.
  async fn reject_pending_incoming(&mut self) {
    loop {
      match self.event_rx.try_recv() {
        Ok(CoreEvent::Incoming((raw, permit))) => {
          let id = self.alloc_id();
          let shutdown = self.shutdown_abort.token();
          let handshake = self.handshake_abort.token();
          self.spawn_raw(raw, permit, id, shutdown, handshake).await;
        }
        Ok(CoreEvent::Done(end)) => self.handle_done(end).await,
        Err(_) => break,
      }
    }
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
