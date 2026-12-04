//! Cancel-request routing for active and idle sessions.
//!
//! Active sessions live in [`CancelRegistry`], whose entries hold a compact
//! keyed MAC of the client secret. A dehydrated connection stores no registry
//! entry: its secret is re-derived from `pid`, `conn_epoch` and the protocol
//! version, and verification compares the wire bytes in constant time. A
//! `CancelRequest` may arrive on any core, so the listener routes it through the
//! per-core [`CancelPort`] and this module aborts either table.

use core::cell::RefCell;
use std::rc::Rc;

use anydb_pg_net::{
  CancelHub, CancelKey, CancelPort, CancelRegistry, CancelReq, MAX_CANCEL_SECRET_LEN, Shutdown,
};
use anydb_pg_proto::PROTOCOL_VERSION_3_2;
use hio::{
  Either, select,
  sync::{AbortSource, AbortToken},
};
use ihash::HashMap;

/// Cross-core cancel router plus the inbox of the owning core.
#[derive(Clone)]
pub struct CancelCfg {
  /// Router shared with the listener.
  pub hub: CancelHub,
  /// Inbox drained by [`cancel_pump`].
  pub port: CancelPort,
  /// Index of the core that owns this inbox.
  pub core: usize,
}

/// Secret a client echoes in `CancelRequest`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CancelSecret {
  /// Four byte protocol 3.0 secret.
  Mac([u8; 4]),
  /// Stateless 3.2 key derived from `pid`, epoch and protocol version.
  Derived(CancelKey),
}

impl CancelSecret {
  /// Wire bytes sent in `BackendKeyData`.
  #[inline]
  pub fn as_bytes(&self) -> &[u8] {
    match self {
      Self::Mac(secret) => secret,
      Self::Derived(key) => key.as_bytes(),
    }
  }

  /// Constant-time verification against a `CancelRequest` secret.
  #[must_use]
  pub fn verify(&self, secret: &[u8]) -> bool {
    if !(4..=MAX_CANCEL_SECRET_LEN).contains(&secret.len()) {
      return false;
    }
    match self {
      Self::Mac(expected) => constant_time_eq(expected, secret),
      Self::Derived(key) => key.matches_secret(secret),
    }
  }
}

/// Constant-time byte comparison.
fn constant_time_eq(expected: &[u8], actual: &[u8]) -> bool {
  if expected.len() != actual.len() {
    return false;
  }
  let mut diff = 0_u8;
  for (left, right) in expected.iter().zip(actual.iter()) {
    diff |= left ^ right;
  }
  diff == 0
}

/// One dehydrated connection's cancel state.
pub struct IdleCancel {
  /// Abort broadcast the parked session still observes.
  pub source: AbortSource,
  /// Secret a request must reproduce.
  pub secret: CancelSecret,
}

/// Cancel entries of the connections parked in the idle set of one core.
pub type IdleCancelMap = Rc<RefCell<HashMap<u32, IdleCancel>>>;

/// Creates an empty idle cancel map.
#[inline]
pub fn idle_cancel_map() -> IdleCancelMap {
  Rc::new(RefCell::new(HashMap::default()))
}

/// Allocates backend process ids.
#[derive(Debug, Clone)]
pub struct PidAlloc {
  /// Core that owns every allocated pid.
  core: usize,
  /// Next allocation sequence.
  seq: u32,
}

impl PidAlloc {
  /// Creates an allocator for `core`.
  #[inline]
  pub fn new(core: usize) -> Self {
    // A random starting sequence keeps two server generations from issuing the
    // same pid to a client that reuses a cached `BackendKeyData`.
    Self {
      core,
      seq: fastrand::u32(..),
    }
  }

  /// Selects the next backend process id.
  #[inline]
  pub fn next(&mut self, hub: Option<&CancelHub>) -> u32 {
    let seq = self.seq;
    self.seq = self.seq.wrapping_add(1);
    match hub {
      Some(hub) if self.core < hub.core_cnt() => hub.pid_for(self.core, seq).max(1),
      _ => (seq & 0x7fff_ffff).max(1),
    }
  }
}

/// Registers an active session and returns its secret and abort token.
#[must_use]
pub fn register_active(
  registry: &CancelRegistry,
  pid: u32,
  conn_epoch: u64,
  proto_ver: u32,
) -> (CancelSecret, AbortToken) {
  if proto_ver == PROTOCOL_VERSION_3_2 as u32 {
    let (key, token) = registry.register_derived(pid, conn_epoch, proto_ver);
    (CancelSecret::Derived(key), token)
  } else {
    let secret = fastrand::u32(..).to_be_bytes();
    let token = registry.register(pid, &secret);
    (CancelSecret::Mac(secret), token)
  }
}

/// Re-registers a session with the secret the client already holds.
#[must_use]
pub fn reregister(
  registry: &CancelRegistry,
  pid: u32,
  conn_epoch: u64,
  proto_ver: u32,
  secret: CancelSecret,
) -> AbortToken {
  match secret {
    CancelSecret::Mac(raw) => registry.register(pid, &raw),
    CancelSecret::Derived(_) => registry.register_derived(pid, conn_epoch, proto_ver).1,
  }
}

/// Sends one registration error back to the session layer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CancelMatch {
  /// An active registry entry matched and was aborted.
  Active,
  /// An idle entry matched and its token was aborted.
  Idle,
  /// No entry matched, or the secret did not verify.
  Miss,
}

/// Verifies and dispatches one cancel request.
#[must_use]
pub fn dispatch(req: &CancelReq, registry: &CancelRegistry, idle: &IdleCancelMap) -> CancelMatch {
  if registry.cancel(req) {
    return CancelMatch::Active;
  }
  let table = idle.borrow();
  let Some(entry) = table.get(&req.pid) else {
    return CancelMatch::Miss;
  };
  if entry.secret.verify(req.secret_slice()) {
    entry.source.abort();
    CancelMatch::Idle
  } else {
    CancelMatch::Miss
  }
}

/// Drains one core's cancel inbox until shutdown.
///
/// The task owns only the inbox, the registry view and the idle table, so it can
/// run beside the accept loop without borrowing any session.
pub async fn cancel_pump(
  port: CancelPort,
  registry: CancelRegistry,
  idle: IdleCancelMap,
  stop: Shutdown,
) {
  loop {
    if stop.hit() {
      break;
    }
    match select(port.recv(), stop.wait()).await {
      Either::Right(()) => break,
      Either::Left(None) => break,
      Either::Left(Some(req)) => {
        if matches!(dispatch(&req, &registry, &idle), CancelMatch::Miss) {
          log::debug!(
            "anydb_pg_server: rejected cancel request for pid {}",
            req.pid
          );
        }
      }
    }
  }
}
