//! Session task spawning and completion publication for one core server.
//!
//! Every accepted or resumed session runs as its own spawned task, so a slow
//! handshake or query never blocks another connection on the same core. A task
//! publishes its completion into the core's bounded inbox; the main loop reaps
//! it on its next turn. This module owns the spawn side and the completion
//! bookkeeping; the accept loop and idle driver stay in the parent module.

use std::rc::Rc;

use anydb_engine_spi::{IdleParkReq, ProtocolServerSpi, RawConn, ResumedConn};
use hio::{JoinHandle, sync::AbortToken, time::timeout, try_spawn_local_in};

use super::{
  CoreEvent, CoreHook, CoreServer, DRAIN_TIMEOUT, HandshakePermit, SHUTDOWN_IDLE_TIMEOUT,
  SessionCtx, SessionEnd, run_conn, run_raw,
  sched::{BACKGROUND_GROUP, OLTP_GROUP},
  task::{park_to_resumed, pinned},
};

impl<H: ProtocolServerSpi + 'static, K: CoreHook<H>> CoreServer<H, K>
where
  H::Conn: 'static,
  H::Idle: 'static,
{
  /// Spawns the task that negotiates and runs one accepted transport.
  pub(super) async fn spawn_raw(
    &mut self,
    raw: RawConn,
    permit: HandshakePermit,
    id: u64,
    shutdown: AbortToken,
    handshake: AbortToken,
  ) {
    let Ok(guard) = self.gate.enter_owned() else {
      self.close_id(id).await;
      return;
    };
    let handler = Rc::clone(&self.handler);
    let hook = Rc::clone(&self.hook);
    let event_tx = self.event_tx.clone();
    let delay = self.cfg.idle_park_delay;
    if let Err(err) = try_spawn_local_in(OLTP_GROUP, async move {
      let _guard = guard;
      let ctx = SessionCtx {
        handler: handler.as_ref(),
        hook: hook.as_ref(),
        idle_park_delay: delay,
      };
      let end = run_raw(ctx, raw, id, shutdown, handshake, permit).await;
      // A closed inbox only happens when the server is dropped; dropping the
      // completion then releases the session with the task.
      let _ = event_tx.send(CoreEvent::Done(end)).await;
    }) {
      log::debug!("anydb_net: failed to spawn session task for {id}: {err}");
      self.close_id(id).await;
    }
  }

  /// Spawns the task that reattaches and runs one unparked session.
  pub(super) async fn spawn_resume(&mut self, resumed: ResumedConn<H::Idle>) {
    let id = resumed.id;
    // Never overwrite an abort that already fired while the connection was
    // parked; the resumed session must observe its cancellation through
    // `resume` before the fresh shutdown token takes over.
    let token = if resumed.abort.is_aborted() {
      resumed.abort.clone()
    } else {
      self.shutdown_abort.token()
    };
    let Ok(guard) = self.gate.enter_owned() else {
      self.close_id(id).await;
      return;
    };
    let handler = Rc::clone(&self.handler);
    let hook = Rc::clone(&self.hook);
    let event_tx = self.event_tx.clone();
    let delay = self.cfg.idle_park_delay;
    if let Err(err) = try_spawn_local_in(OLTP_GROUP, async move {
      let _guard = guard;
      let ctx = SessionCtx {
        handler: handler.as_ref(),
        hook: hook.as_ref(),
        idle_park_delay: delay,
      };
      let resume_token = token.clone();
      let end = match pinned(|| handler.resume(resumed, resume_token)).await {
        Ok(mut conn) => {
          ctx.hook.conn_started(id, &mut conn);
          run_conn(ctx, conn, id, token).await
        }
        Err(err) => {
          log::debug!("anydb_net: idle resume failed: {err:?}");
          SessionEnd::Closed(id)
        }
      };
      let _ = event_tx.send(CoreEvent::Done(end)).await;
    }) {
      log::debug!("anydb_net: failed to spawn resumed session task for {id}: {err}");
      self.close_id(id).await;
    }
  }

  /// Spawns the task that reports one parked idle timeout and closes it.
  ///
  /// The executor session is never reopened: only the protocol diagnostic runs,
  /// bounded by [`DRAIN_TIMEOUT`] while the gate lease keeps shutdown waiting
  /// for the final close.
  pub(super) async fn spawn_idle_timeout(&mut self, expired: ResumedConn<H::Idle>) {
    let id = expired.id;
    let Ok(guard) = self.gate.enter_owned() else {
      self.close_id(id).await;
      return;
    };
    let hook = Rc::clone(&self.hook);
    let event_tx = self.event_tx.clone();
    if let Err(err) = try_spawn_local_in(BACKGROUND_GROUP, async move {
      let _guard = guard;
      if timeout(DRAIN_TIMEOUT, pinned(|| hook.idle_timeout(expired)))
        .await
        .is_err()
      {
        log::debug!("anydb_net: idle timeout diagnostic for {id} timed out");
      }
      let _ = event_tx.send(CoreEvent::Done(SessionEnd::Closed(id))).await;
    }) {
      log::debug!("anydb_net: failed to spawn idle timeout task for {id}: {err}");
      self.close_id(id).await;
    }
  }

  /// Spawns the task that reports one shutdown diagnostic on an unparked
  /// connection.
  ///
  /// The diagnostic runs under [`SHUTDOWN_IDLE_TIMEOUT`], so a peer that never
  /// reads its final message releases only its own slot. Returning `None`
  /// means the gate already closed and the caller must release the id itself.
  pub(super) fn spawn_shutdown_idle(
    &mut self,
    resumed: ResumedConn<H::Idle>,
  ) -> Option<JoinHandle<()>> {
    let id = resumed.id;
    let Ok(guard) = self.gate.enter_owned() else {
      return None;
    };
    let hook = Rc::clone(&self.hook);
    let event_tx = self.event_tx.clone();
    try_spawn_local_in(BACKGROUND_GROUP, async move {
      let _guard = guard;
      if timeout(
        SHUTDOWN_IDLE_TIMEOUT,
        pinned(|| hook.shutdown_idle(resumed)),
      )
      .await
      .is_err()
      {
        log::debug!("anydb_net: shutdown diagnostic timed out for {id}");
      }
      // The completion carries the id back to the driver, which releases the
      // protocol state even when the diagnostic itself timed out.
      let _ = event_tx.send(CoreEvent::Done(SessionEnd::Closed(id))).await;
    })
    .map_err(|err| {
      log::debug!("anydb_net: failed to spawn shutdown diagnostic for {id}: {err}");
    })
    .ok()
  }

  /// Parks one dehydrated transport unless shutdown already began.
  ///
  /// The settled park awaits the driver's own cancellation fence instead of
  /// polling the descriptor, so a busy socket neither sleeps nor returns to a
  /// later driver turn.
  pub(super) async fn park_session(&mut self, id: u64, park: IdleParkReq<H::Idle>) {
    if self.stop.hit() {
      // A session that reached an idle boundary after shutdown started still
      // receives the protocol shutdown diagnostic instead of a silent close.
      let resumed = park_to_resumed(id, park);
      if timeout(
        SHUTDOWN_IDLE_TIMEOUT,
        pinned(|| self.hook.shutdown_idle(resumed)),
      )
      .await
      .is_err()
      {
        log::debug!("anydb_net: shutdown diagnostic for {id} timed out");
      }
      self.close_id(id).await;
      return;
    }
    if let Err(err) = self.idle.park_settled(id, park).await {
      log::debug!("anydb_net: idle park failed: {err:?}");
      self.close_id(id).await;
    }
  }
}
