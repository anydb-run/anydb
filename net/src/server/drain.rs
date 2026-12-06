//! Graceful shutdown drain of one core server.
//!
//! Parked connections are unparked in bounded batches so the driver can check
//! the drain deadline between batches. Once the deadline expires, the remaining
//! parked sockets are closed directly instead of being re-adopted into the
//! reactor, so a peer that never reads its diagnostic cannot pin the core.

use core::cell::RefCell;
use std::{rc::Rc, time::Instant};

use anydb_engine_spi::ProtocolServerSpi;
use hio::time::timeout;

use super::{CoreHook, CoreServer, DRAIN_TIMEOUT};
use crate::NetListener;

/// Parked connections unparked per batch before the deadline is re-checked.
const SHUTDOWN_DRAIN_BATCH: usize = 64;

impl<H: ProtocolServerSpi + 'static, K: CoreHook<H>> CoreServer<H, K>
where
  H::Conn: 'static,
  H::Idle: 'static,
{
  /// Closes the accept gate, drains idle state and aborts stragglers.
  pub(super) async fn shutdown_drain(&mut self, listener_slot: Rc<RefCell<Option<NetListener>>>) {
    self.hook.shutdown_started();
    // Closing the gate first stops new sessions from entering while parked
    // connections still receive their shutdown diagnostic.
    drop(self.gate.close());
    if let Some(task) = self.accept_task.take() {
      let _ = task.await;
    }
    // Unauthenticated peers are not covered by the hot-session grace period:
    // a half-open startup cannot make shutdown wait for `shutdown_grace`.
    self.handshake_abort.abort();
    // The accept task has stopped, so the queue is stable: dropping every
    // queued transport releases its handshake permit and socket immediately
    // instead of pinning them until `shutdown_grace` elapses.
    self.incoming.borrow_mut().clear();
    if let Some(task) = self.cancel_task.take() {
      let _ = task.await;
    }
    // The accept task returns the listener on exit, so the port is released
    // before the core reports shutdown and a restart cannot hit EADDRINUSE.
    let listener = listener_slot.borrow_mut().take();
    if let Some(listener) = listener {
      let _ = listener.close().await;
    }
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
    if timeout(self.cfg.shutdown_grace, self.gate.close())
      .await
      .is_err()
    {
      self.hook.shutdown_abort();
      self.shutdown_abort.abort();
      if timeout(DRAIN_TIMEOUT, self.gate.close()).await.is_err() {
        log::debug!("anydb_net: shutdown drain exceeded {DRAIN_TIMEOUT:?}");
      }
    }
    // Session tasks that finished during the drain published their completion;
    // reaping releases the protocol slots instead of leaking them with the
    // dropped queue.
    self.reap_done().await;
    self.done.borrow_mut().clear();
    self.publish_stat();
  }
}
