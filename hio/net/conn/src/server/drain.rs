//! Graceful shutdown drain of one core server.

use core::{mem::take, pin::pin, time::Duration};
use std::rc::Rc;

use hio_exec::{Either, now_ns, select, timeout, timeout_at};
use hio_trait::{IdlePollDriver, NetExtDriver};

use super::{CoreHook, CoreServer, DRAIN_TIMEOUT, ProtocolServer, task::pinned};
use crate::driver::ConnDriver;

/// Parked connections unparked per batch before the deadline is re-checked.
const SHUTDOWN_DRAIN_BATCH: usize = 64;

#[inline]
fn dur_ns(dur: Duration) -> u64 {
  u64::try_from(dur.as_nanos()).unwrap_or(u64::MAX)
}

impl<D, H, K> CoreServer<D, H, K>
where
  D: IdlePollDriver + ConnDriver + NetExtDriver + 'static,
  H: ProtocolServer<D> + 'static,
  K: CoreHook<D, H>,
  H::Conn: 'static,
  H::Idle: 'static,
{
  /// Closes the accept gate, drains idle state, and aborts stragglers.
  pub(super) async fn shutdown_drain(&mut self) {
    let hard_deadline = now_ns().saturating_add(dur_ns(DRAIN_TIMEOUT));
    self.hook.shutdown_started();
    if let Some(mut task) = self.accept_task.take()
      && timeout_at(hard_deadline, &mut task).await.is_err()
    {
      log::debug!("hio_conn: accept task exceeded the shutdown deadline");
      task.cancel();
    }
    self.handshake_abort.abort();
    self.reap_event().await;
    loop {
      if now_ns() >= hard_deadline {
        break;
      }
      let outcome = self.idle.drain_batch(SHUTDOWN_DRAIN_BATCH);
      let drained = outcome.resumed_li.is_empty() && outcome.lost_id_li.is_empty();
      let mut task_li = Vec::with_capacity(outcome.resumed_li.len());
      for resumed in outcome.resumed_li {
        let id = resumed.id;
        match self.spawn_shutdown_idle(resumed) {
          Some(handle) => task_li.push(handle),
          None => self.close_id(id).await,
        }
      }
      for handle in task_li {
        let remaining = Duration::from_nanos(hard_deadline.saturating_sub(now_ns()));
        match timeout(remaining, handle).await {
          Ok(Ok(())) => {}
          Ok(Err(err)) => log::debug!("hio_conn: shutdown diagnostic task failed: {err:?}"),
          Err(_) => {
            log::debug!("hio_conn: shutdown diagnostics exceeded the drain deadline");
            break;
          }
        }
      }
      self.reap_event().await;
      for id in outcome.lost_id_li {
        self.close_id(id).await;
      }
      if let Some(err) = outcome.first_err {
        log::debug!("hio_conn: shutdown drain failed: {err:?}");
      }
      if drained {
        break;
      }
    }
    for id in self.idle.close_remaining() {
      self.close_id(id).await;
    }
    drop(self.gate.close());
    let grace_deadline = now_ns().saturating_add(dur_ns(self.cfg.shutdown_grace));
    if !self.await_gate(grace_deadline).await {
      self.hook.shutdown_abort();
      self.shutdown_abort.abort();
      if !self.await_gate(hard_deadline).await {
        log::debug!("hio_conn: shutdown drain exceeded {DRAIN_TIMEOUT:?}");
        for (id, lease) in take(&mut self.live_lease_li) {
          drop(lease);
          pinned(|| self.hook.conn_closed(id)).await;
        }
      }
    }
    self.reap_event().await;
    self.publish_stat();
  }

  /// Waits until every active session released its gate lease, reaping the
  /// completion inbox on the way so a full inbox never blocks a finishing task.
  async fn await_gate(&mut self, deadline: u64) -> bool {
    let gate = Rc::clone(&self.gate);
    let mut close = pin!(gate.close());
    loop {
      match select(timeout_at(deadline, close.as_mut()), self.event_rx.recv()).await {
        Either::Left(Ok(())) => return true,
        Either::Left(Err(_)) => return false,
        Either::Right(Some(event)) => self.handle_event(event).await,
        Either::Right(None) => return true,
      }
    }
  }
}
