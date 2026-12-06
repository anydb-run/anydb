//! Session task spawning and completion reaping for one core server.
//!
//! Every accepted or resumed session runs as its own spawned task, so a slow
//! handshake or query never blocks another connection on the same core. This
//! module owns the spawn side and the completion bookkeeping; the accept loop
//! and idle driver stay in the parent module.

use std::rc::Rc;

use anydb_engine_spi::{IdleParkReq, ProtocolServerSpi, RawConn, ResumedConn};
use hio::{spawn_local, sync::AbortToken, time::timeout};

use super::{
  CoreHook, CoreServer, DRAIN_TIMEOUT, HandshakePermit, SessionCtx, SessionEnd, park_to_resumed,
  run_conn, run_raw,
};

impl<H: ProtocolServerSpi + 'static, K: CoreHook<H>> CoreServer<H, K>
where
  H::Conn: 'static,
  H::Idle: 'static,
{
  /// Spawns one task per accepted transport waiting in the incoming queue.
  pub(super) fn spawn_incoming(&mut self) {
    loop {
      let next = self.incoming.borrow_mut().pop_front();
      let Some((raw, permit)) = next else {
        break;
      };
      let id = self.alloc_id();
      let shutdown = self.shutdown_abort.token();
      let handshake = self.handshake_abort.token();
      self.spawn_raw(raw, permit, id, shutdown, handshake);
    }
  }

  /// Spawns the task that negotiates and runs one accepted transport.
  fn spawn_raw(
    &mut self,
    raw: RawConn,
    permit: HandshakePermit,
    id: u64,
    shutdown: AbortToken,
    handshake: AbortToken,
  ) {
    let Ok(guard) = self.gate.enter_owned() else {
      self.done.borrow_mut().push_back(SessionEnd::Closed(id));
      self.notify.notify_one();
      return;
    };
    let handler = Rc::clone(&self.handler);
    let hook = Rc::clone(&self.hook);
    let done = Rc::clone(&self.done);
    let notify = Rc::clone(&self.notify);
    let delay = self.cfg.idle_park_delay;
    spawn_local(async move {
      let _guard = guard;
      let ctx = SessionCtx {
        handler: handler.as_ref(),
        hook: hook.as_ref(),
        idle_park_delay: delay,
      };
      let end = run_raw(ctx, raw, id, shutdown, handshake, permit).await;
      done.borrow_mut().push_back(end);
      notify.notify_one();
    });
  }

  /// Spawns the task that reattaches and runs one unparked session.
  pub(super) fn spawn_resume(&mut self, resumed: ResumedConn<H::Idle>) {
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
      self.done.borrow_mut().push_back(SessionEnd::Closed(id));
      self.notify.notify_one();
      return;
    };
    let handler = Rc::clone(&self.handler);
    let hook = Rc::clone(&self.hook);
    let done = Rc::clone(&self.done);
    let notify = Rc::clone(&self.notify);
    let delay = self.cfg.idle_park_delay;
    spawn_local(async move {
      let _guard = guard;
      let ctx = SessionCtx {
        handler: handler.as_ref(),
        hook: hook.as_ref(),
        idle_park_delay: delay,
      };
      let end = match handler.resume(resumed, token.clone()).await {
        Ok(mut conn) => {
          ctx.hook.conn_started(id, &mut conn);
          run_conn(ctx, conn, id, token).await
        }
        Err(err) => {
          log::debug!("anydb_net: idle resume failed: {err:?}");
          SessionEnd::Closed(id)
        }
      };
      done.borrow_mut().push_back(end);
      notify.notify_one();
    });
  }

  /// Spawns the task that reports one parked idle timeout and closes it.
  ///
  /// The executor session is never reopened: only the protocol diagnostic runs,
  /// bounded by [`DRAIN_TIMEOUT`] while the gate lease keeps shutdown waiting
  /// for the final close.
  pub(super) fn spawn_idle_timeout(&mut self, expired: ResumedConn<H::Idle>) {
    let id = expired.id;
    let Ok(guard) = self.gate.enter_owned() else {
      self.done.borrow_mut().push_back(SessionEnd::Closed(id));
      self.notify.notify_one();
      return;
    };
    let hook = Rc::clone(&self.hook);
    let done = Rc::clone(&self.done);
    let notify = Rc::clone(&self.notify);
    spawn_local(async move {
      let _guard = guard;
      if timeout(DRAIN_TIMEOUT, hook.idle_timeout(expired))
        .await
        .is_err()
      {
        log::debug!("anydb_net: idle timeout diagnostic for {id} timed out");
      }
      done.borrow_mut().push_back(SessionEnd::Closed(id));
      notify.notify_one();
    });
  }

  /// Applies every completion published by finished session tasks.
  pub(super) async fn reap_done(&mut self) {
    loop {
      let end = self.done.borrow_mut().pop_front();
      match end {
        Some(SessionEnd::Parked(id, park)) => self.park_session(id, *park).await,
        Some(SessionEnd::Closed(id)) => self.close_id(id).await,
        None => break,
      }
    }
  }

  /// Parks one dehydrated transport unless shutdown already began.
  async fn park_session(&mut self, id: u64, park: IdleParkReq<H::Idle>) {
    if self.stop.hit() {
      // A session that reached an idle boundary after shutdown started still
      // receives the protocol shutdown diagnostic instead of a silent close.
      let resumed = park_to_resumed(id, park);
      if timeout(DRAIN_TIMEOUT, self.hook.shutdown_idle(resumed))
        .await
        .is_err()
      {
        log::debug!("anydb_net: shutdown diagnostic for {id} timed out");
      }
      self.close_id(id).await;
      return;
    }
    if let Err(err) = self.idle.park(id, park) {
      log::debug!("anydb_net: idle park failed: {err:?}");
      self.close_id(id).await;
    }
  }
}
