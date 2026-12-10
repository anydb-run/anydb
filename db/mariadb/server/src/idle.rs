//! Compact MariaDB session state parked inside `anydb_net::IdleConnPool`.

use std::net::SocketAddr;

use anydb_base::Error;
use anydb_engine_spi::{DehydratedOverlay, IdleSessionSpi};
use anydb_kv::{KvClient, TiKvClient};

use crate::session::MariaDbSession;

/// MariaDB session state retained while a socket rests in the idle pool.
pub struct MariaDbIdle<B: KvClient = TiKvClient> {
  /// Live session state; `None` only when dehydration dropped it.
  pub(crate) session: Option<Box<MariaDbSession<B>>>,
  /// Peer address used to rebuild the connection.
  pub(crate) peer: Option<SocketAddr>,
  /// Relative idle-session timeout carried by the session.
  pub(crate) idle_timeout_ms: u64,
  /// Autocommit bit of the parked session.
  ///
  /// Dehydration resets the live session variables, so the inline `COM_PING`
  /// path reads this copy instead of the default `autocommit = true`.
  pub(crate) autocommit: bool,
}

impl<B: KvClient> MariaDbIdle<B> {
  /// Wraps one session for idle parking.
  #[must_use]
  pub(crate) fn new(session: Box<MariaDbSession<B>>, peer: Option<SocketAddr>) -> Self {
    let idle_timeout_ms = session.idle_timeout_ms();
    let autocommit = session.var.autocommit;
    Self {
      session: Some(session),
      peer,
      idle_timeout_ms,
      autocommit,
    }
  }
}

impl<B: KvClient> IdleSessionSpi for MariaDbIdle<B> {
  fn can_dehydrate(&self) -> bool {
    self
      .session
      .as_deref()
      .is_some_and(MariaDbSession::is_clean_idle)
  }

  #[inline]
  fn idle_timeout_ms(&self) -> u64 {
    self.idle_timeout_ms
  }

  fn dehydrate_overlay(&mut self) -> Option<DehydratedOverlay> {
    let session = self.session.as_mut()?;
    let payload = session.encode_overlay()?;
    self.autocommit = session.var.autocommit;
    session.clear_dehydrated();
    Some(DehydratedOverlay {
      epoch: 0,
      payload: payload.into_boxed_slice(),
    })
  }

  fn rehydrate_overlay(&mut self, _epoch: u64, payload: &[u8]) -> Result<(), Error> {
    if payload.is_empty() {
      return Ok(());
    }
    let autocommit = {
      let Some(session) = self.session.as_mut() else {
        return Err(Error::Protocol("MariaDB idle session state is gone"));
      };
      session.restore_overlay(payload).map_err(Error::from)?;
      session.var.autocommit
    };
    self.autocommit = autocommit;
    Ok(())
  }
}
