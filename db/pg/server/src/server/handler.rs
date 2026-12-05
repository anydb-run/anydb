//! Protocol handler and lifecycle hook driven by the generic core server.

use core::{result::Result as StdResult, time::Duration};
use std::rc::Rc;

use anydb_base::Error as BaseError;
use anydb_engine_spi::{
  HandshakeOutcome, IdleTlsMode, InlineOutcome, ProtocolServerSpi, RawConn,
  ResumedConn as NetResumedConn, RunOutcome,
};
use anydb_net::{CancelReq, CoreHook};
use anydb_pg_net::{Incoming, NetCfg, negotiate};
use anydb_pg_proto::{AuthLookupSpi, ReplHandlerSpi, SqlSessionSpi};
use hio::sync::{AbortToken, Mutex};

use super::*;

/// Negotiated connection of one active PostgreSQL session.
type PgConn<S, R> = SessionSeed<S, R>;

/// Protocol handler the generic driver drives.
pub(super) struct PgHandler<S, R, A, O> {
  /// Shared server state.
  pub(super) server: Rc<Server<S, R, A>>,
  /// Engine-side session opener.
  pub(super) open: Mutex<O>,
  /// Startup negotiation tuning of the listener.
  pub(super) net: NetCfg,
}

impl<S, R, A, O> ProtocolServerSpi for PgHandler<S, R, A, O>
where
  S: SqlSessionSpi + 'static,
  R: ReplHandlerSpi + 'static,
  A: AuthLookupSpi + 'static,
  O: SessionOpenSpi<Session = S, Repl = R> + 'static,
{
  type Conn = PgConn<S, R>;
  type Idle = PgIdleSession;

  async fn handshake(&self, raw: RawConn) -> StdResult<HandshakeOutcome<Self::Conn>, BaseError> {
    let incoming = negotiate(raw, &self.net).await.map_err(net_to_base)?;
    match incoming {
      Incoming::Cancel(req) => {
        let _ = self.server.route_cancel(&req);
        Ok(HandshakeOutcome::Cancel)
      }
      Incoming::Conn(mut conn) => {
        let sni = conn.take_sni();
        match self
          .server
          .login_session(*conn, sni.as_deref(), &self.open)
          .await
        {
          Ok(Some(seed)) => Ok(HandshakeOutcome::Conn(seed)),
          Ok(None) => Err(BaseError::Protocol("startup rejected")),
          Err(err) => {
            log::debug!("anydb_pg_server: login failed: {err:?}");
            Err(to_base(err))
          }
        }
      }
    }
  }

  async fn run_active(
    &self,
    mut conn: Self::Conn,
    abort: AbortToken,
    idle_park_delay: Duration,
  ) -> RunOutcome<Self::Idle> {
    let pid = conn.pid;
    // The driver owns the shutdown grace timer; wiring its token and grace
    // period into the session keeps one cancellation channel instead of two
    // that can drift apart.
    conn.driver_abort = abort;
    conn.idle_park_delay = idle_park_delay;
    match ActiveSession::new(conn).run().await {
      Ok(RunEnd::Idle(park)) => RunOutcome::Idle(park),
      Ok(RunEnd::Closed { .. }) => RunOutcome::Closed,
      Err(err) => {
        log::debug!("anydb_pg_server: session ended: {err:?}");
        self.server.registry.remove(pid);
        RunOutcome::Closed
      }
    }
  }

  async fn resume(&self, idle: NetResumedConn<Self::Idle>) -> StdResult<Self::Conn, BaseError> {
    self
      .server
      .resume_session(idle, &self.open)
      .await
      .map_err(to_base)
  }

  fn try_inline_idle(
    &self,
    slot: &mut Self::Idle,
    tls: IdleTlsMode,
    rx_buf: &[u8],
    tx_buf: &mut Vec<u8>,
  ) -> InlineOutcome {
    // A userspace-TLS socket carries ciphertext until the restored `TlsStream`
    // decrypts it; serving it inline would feed ciphertext to the frame parser.
    if tls == IdleTlsMode::UserTls {
      return InlineOutcome::Unpark;
    }
    let mut off = 0usize;
    while off < rx_buf.len() {
      let Some(&tag) = rx_buf.get(off) else {
        break;
      };
      let Some(head) = rx_buf.get(off + 1..off + 5) else {
        break;
      };
      let len = u32::from_be_bytes([head[0], head[1], head[2], head[3]]) as usize;
      if len < MIN_FRAME_LEN {
        break;
      }
      let Some(end) = off.checked_add(len + 1) else {
        break;
      };
      if end > rx_buf.len() {
        break;
      }
      match tag {
        // A `Sync` batch boundary is answerable without the executor: the
        // parked session is always at `ReadyForQuery('I')`. A malformed length
        // takes the unpark path so the session reports the protocol error.
        b'S' if len == MIN_FRAME_LEN => tx_buf.extend_from_slice(&READY_IDLE),
        b'H' if len == MIN_FRAME_LEN => {}
        b'X' if len == MIN_FRAME_LEN => {
          if off == 0 {
            return InlineOutcome::Close;
          }
          refresh_idle_deadline(slot);
          return InlineOutcome::Handled { consumed: off };
        }
        _ => {
          if off == 0 {
            return InlineOutcome::Unpark;
          }
          refresh_idle_deadline(slot);
          return InlineOutcome::Handled { consumed: off };
        }
      }
      off = end;
    }
    if off == 0 {
      InlineOutcome::Unpark
    } else {
      refresh_idle_deadline(slot);
      InlineOutcome::Handled { consumed: off }
    }
  }

  fn handle_cancel(&self, id: u64, secret: &[u8]) -> bool {
    let Ok(pid) = u32::try_from(id) else {
      return false;
    };
    CancelReq::new(pid, secret).is_some_and(|req| self.server.dispatch_cancel(&req))
  }
}

/// Lifecycle hook that releases slots and terminates parked connections.
pub(super) struct PgHook<S, R, A> {
  /// Shared server state.
  pub(super) server: Rc<Server<S, R, A>>,
}

impl<S, R, A, O> CoreHook<PgHandler<S, R, A, O>> for PgHook<S, R, A>
where
  S: SqlSessionSpi + 'static,
  R: ReplHandlerSpi + 'static,
  A: AuthLookupSpi + 'static,
  O: SessionOpenSpi<Session = S, Repl = R> + 'static,
{
  fn conn_started(&self, id: u64, conn: &mut PgConn<S, R>) {
    self.server.id_pid.borrow_mut().insert(id, conn.pid);
  }

  async fn conn_closed(&self, id: u64) {
    let pid = self.server.id_pid.borrow_mut().remove(&id);
    if let Some(pid) = pid {
      self.server.release_pid(pid).await;
    }
  }

  fn shutdown_started(&self) {
    self.server.shutting_down.set(true);
  }

  async fn shutdown_idle(&self, conn: NetResumedConn<PgIdleSession>) {
    self.server.terminate_idle(conn).await;
  }

  fn shutdown_abort(&self) {
    self.server.registry.abort_all();
    for entry in self.server.idle_cancel.borrow().values() {
      entry.source.abort();
    }
  }
}

/// Re-arms the parked idle deadline after an inline heartbeat was served.
fn refresh_idle_deadline(slot: &mut PgIdleSession) {
  if slot.idle_timeout_ms != 0 {
    slot.idle_deadline_ms = anydb_net::unix_now_ms().saturating_add(slot.idle_timeout_ms);
  }
}
