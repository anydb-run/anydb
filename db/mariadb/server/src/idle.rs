//! Compact MariaDB session state parked inside `anydb_net::IdleConnPool`.

use core::{cell::Cell, mem::size_of};
use std::{net::SocketAddr, rc::Rc};

use anydb_base::Error;
use anydb_engine_spi::{DehydratedOverlay, IdleSessionSpi, SessionIdentity};
use anydb_kv::{KvClient, TiKvClient};
use hipstr::LocalHipStr;

use crate::session::MariaDbSession;

/// MariaDB session state retained while a socket rests in the idle pool.
///
/// A deep dehydration encodes the mutable session state, releases the boxed
/// [`MariaDbSession`] and keeps only the immutable facts needed to rebuild it:
/// the shared identity handle, the negotiated flags and the peer host.
pub struct MariaDbIdle<B: KvClient = TiKvClient> {
  /// Live session state; `None` once deep dehydration released it.
  pub(crate) session: Option<Box<MariaDbSession<B>>>,
  /// Shared authenticated identity interned by the listener.
  pub(crate) identity: Rc<SessionIdentity>,
  /// Serialized overlay recovered by the idle pool, applied on resume.
  pub(crate) overlay: Option<Box<[u8]>>,
  /// Peer address used to rebuild the connection.
  pub(crate) peer: Option<SocketAddr>,
  /// Peer host forwarded to the rebuilt session.
  pub(crate) peer_host: Option<LocalHipStr<'static>>,
  /// Relative idle-session timeout carried by the session.
  pub(crate) idle_timeout_ms: u64,
  /// Whether the client negotiated `CLIENT_DEPRECATE_EOF`.
  pub(crate) deprecate_eof: bool,
  /// Autocommit bit of the parked session.
  ///
  /// Dehydration resets the live session variables, so the inline `COM_PING`
  /// path reads this copy instead of the default `autocommit = true`.
  pub(crate) autocommit: bool,
  /// Counter of deep dehydrations observed by the listener.
  pub(crate) deep_cnt: Rc<Cell<u64>>,
}

/// A parked protocol session must fit into one 112-byte idle slot.
const _: () = assert!(size_of::<MariaDbIdle>() <= 112);

impl<B: KvClient> MariaDbIdle<B> {
  /// Wraps one session for idle parking.
  #[must_use]
  pub(crate) fn new(
    session: Box<MariaDbSession<B>>,
    peer: Option<SocketAddr>,
    identity: Rc<SessionIdentity>,
    deep_cnt: Rc<Cell<u64>>,
  ) -> Self {
    let idle_timeout_ms = session.idle_timeout_ms();
    let autocommit = session.autocommit();
    let peer_host = session.peer_host.clone();
    let deprecate_eof = session.client_deprecate_eof;
    Self {
      session: Some(session),
      identity,
      overlay: None,
      peer,
      peer_host,
      idle_timeout_ms,
      deprecate_eof,
      autocommit,
      deep_cnt,
    }
  }

  /// Whether deep dehydration released the live session.
  #[must_use]
  pub fn is_dehydrated(&self) -> bool {
    self.session.is_none()
  }
}

impl<B: KvClient> IdleSessionSpi for MariaDbIdle<B> {
  #[inline]
  fn idle_timeout_ms(&self) -> u64 {
    self.idle_timeout_ms
  }

  fn dehydrate_overlay(&mut self) -> Option<DehydratedOverlay> {
    let session = self.session.as_mut()?;
    let payload = session.encode_overlay()?;
    self.autocommit = session.autocommit();
    // The overlay now owns the mutable state, so the boxed session is freed.
    self.session = None;
    self.deep_cnt.set(self.deep_cnt.get().saturating_add(1));
    Some(DehydratedOverlay { payload })
  }

  fn rehydrate_overlay(&mut self, payload: &[u8]) -> Result<(), Error> {
    if payload.is_empty() {
      return Ok(());
    }
    if let Some(session) = self.session.as_mut() {
      session.restore_overlay(payload).map_err(Error::from)?;
      self.autocommit = session.autocommit();
      return Ok(());
    }
    self.overlay = Some(payload.to_vec().into_boxed_slice());
    Ok(())
  }
}
