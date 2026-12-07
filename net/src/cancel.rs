//! Cross-core cancellation routing keyed by session identifier.
//!
//! Every core owns one unbounded MPMC inbox and one [`CancelRegistry`]. A
//! cancel request may arrive on any core, so the listener routes the request to
//! the inbox of the core derived from `pid % core_cnt`; that core verifies the
//! secret in constant time and aborts the matching session through an
//! [`AbortSource`]. The channel handles are `Send + Sync`, so the router itself
//! never touches a lock on the hot path.

use core::{cell::RefCell, hint::black_box};
use std::rc::Rc;

use hio::{
  Either,
  chan::{MAsyncRx, MAsyncTx, mpmc},
  select,
  sync::{AbortSource, AbortToken},
};
use hmac::{Context, Key};
use ihash::HashMap;
use ring::{
  hmac,
  rand::{SecureRandom, SystemRandom},
};

use crate::{
  Shutdown,
  error::{Error, Result},
};

/// Largest cancel secret supported across wire protocols.
pub const MAX_CANCEL_SECRET_LEN: usize = 256;
/// Smallest cancel secret a client may send.
pub const MIN_CANCEL_SECRET_LEN: usize = 4;
/// Width of the compact keyed MAC that replaces a stored clear-text secret.
pub const CANCEL_KEY_LEN: usize = 16;
/// Capacity of one core's cancel inbox.
///
/// `CancelRequest` frames are unauthenticated, so an unbounded inbox would let
/// a flood exhaust a compute node. Cancellation is best effort; a full inbox
/// drops the request exactly like a lost network packet.
const CANCEL_INBOX_CAP: usize = 1024;
/// Attempts made to read the operating-system CSPRNG.
const CORE_KEY_RNG_ATTEMPT: usize = 8;

/// Compact keyed MAC of one session cancel secret.
///
/// The registry stores this value instead of the 256-byte protocol secret, and
/// verification is a constant-time comparison.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct CancelKey([u8; CANCEL_KEY_LEN]);

impl CancelKey {
  /// Borrows the raw MAC bytes.
  #[inline]
  pub const fn as_bytes(&self) -> &[u8; CANCEL_KEY_LEN] {
    &self.0
  }

  /// Constant-time comparison with another key.
  pub fn verify(&self, other: &Self) -> bool {
    constant_time_eq(&self.0, &other.0)
  }

  /// Constant-time comparison with a protocol secret.
  pub fn matches_secret(&self, secret: &[u8]) -> bool {
    secret.len() == CANCEL_KEY_LEN && constant_time_eq(&self.0, secret)
  }
}

/// Derives the stateless cancel secret of one session.
///
/// The server keeps only `core_key`; `pid`, `conn_epoch` and `proto_ver` are
/// already part of the session identity, so an idle connection stores no secret
/// at all.
pub fn derive_cancel_secret(
  core_key: &[u8; CANCEL_KEY_LEN],
  pid: u32,
  conn_epoch: u64,
  proto_ver: u32,
) -> CancelKey {
  let key = Key::new(hmac::HMAC_SHA256, core_key);
  let mut ctx = Context::with_key(&key);
  ctx.update(&pid.to_be_bytes());
  ctx.update(&conn_epoch.to_be_bytes());
  ctx.update(&proto_ver.to_be_bytes());
  truncate_mac(ctx.sign())
}

/// HMAC-SHA-256 of one protocol secret, truncated to [`CANCEL_KEY_LEN`].
fn secret_mac(core_key: &[u8; CANCEL_KEY_LEN], pid: u32, secret: &[u8]) -> CancelKey {
  let key = Key::new(hmac::HMAC_SHA256, core_key);
  let mut ctx = Context::with_key(&key);
  ctx.update(&pid.to_be_bytes());
  ctx.update(secret);
  truncate_mac(ctx.sign())
}

/// Truncates an HMAC tag to the compact cancel key width.
fn truncate_mac(tag: hmac::Tag) -> CancelKey {
  let mut out = [0_u8; CANCEL_KEY_LEN];
  out.copy_from_slice(&tag.as_ref()[..CANCEL_KEY_LEN]);
  CancelKey(out)
}

/// Constant-time byte comparison.
fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
  if left.len() != right.len() {
    return false;
  }
  let mut diff = 0_u8;
  for (&lhs, &rhs) in left.iter().zip(right.iter()) {
    diff |= black_box(lhs ^ rhs);
  }
  black_box(diff) == 0
}

/// Process-local key every default registry uses.
///
/// The key comes from the operating-system CSPRNG: a clock- or pid-derived
/// seed is predictable across concurrently started cores and would let one
/// tenant forge another tenant's cancel secret.
fn default_core_key() -> Result<[u8; CANCEL_KEY_LEN]> {
  let rng = SystemRandom::new();
  let mut key = [0_u8; CANCEL_KEY_LEN];
  for _ in 0..CORE_KEY_RNG_ATTEMPT {
    if rng.fill(&mut key).is_ok() {
      return Ok(key);
    }
  }
  Err(Error::State(
    "operating-system CSPRNG is unavailable for the cancel key",
  ))
}

/// A cancel request payload carried across cores.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CancelReq {
  /// Target session/backend identifier.
  pub pid: u32,
  /// Number of valid bytes in `secret`.
  pub secret_len: u16,
  /// Secret key, zero padded beyond `secret_len`.
  pub secret: [u8; MAX_CANCEL_SECRET_LEN],
}

impl CancelReq {
  /// Builds a request, rejecting a secret outside `4..=256` bytes.
  pub fn new(pid: u32, secret: &[u8]) -> Option<Self> {
    if !(MIN_CANCEL_SECRET_LEN..=MAX_CANCEL_SECRET_LEN).contains(&secret.len()) {
      return None;
    }
    let mut buf = [0u8; MAX_CANCEL_SECRET_LEN];
    buf[..secret.len()].copy_from_slice(secret);
    Some(Self {
      pid,
      secret_len: secret.len() as u16,
      secret: buf,
    })
  }

  /// Valid secret bytes.
  #[inline]
  pub fn secret_slice(&self) -> &[u8] {
    let len = usize::from(self.secret_len).min(MAX_CANCEL_SECRET_LEN);
    &self.secret[..len]
  }
}

/// Receiver half of one core's cancel inbox.
type CancelRx = MAsyncRx<mpmc::Ring<CancelReq>>;
/// Sender half of one core's cancel inbox.
type CancelTx = MAsyncTx<mpmc::Ring<CancelReq>>;

/// Routes cancel requests from any core to the core that owns the pid.
#[derive(Clone)]
pub struct CancelHub {
  /// Cores the router can address.
  core_cnt: usize,
  /// One sender per destination core.
  tx_li: Vec<CancelTx>,
}

/// Receive end of one core's cancel inbox.
#[derive(Clone)]
pub struct CancelPort {
  /// Messages routed to this core.
  rx: CancelRx,
}

impl CancelHub {
  /// Builds one inbox per core and returns their receivers.
  ///
  /// `core_cnt` is clamped to `1..=i32::MAX` so every generated pid fits a
  /// signed 32-bit wire identifier and maps to a valid core.
  pub fn new(core_cnt: usize) -> (Self, Vec<CancelPort>) {
    let core_cnt = core_cnt.clamp(1, i32::MAX as usize);
    let mut tx_li = Vec::with_capacity(core_cnt);
    let mut port_li = Vec::with_capacity(core_cnt);
    for _ in 0..core_cnt {
      let (tx, rx) = mpmc::bounded_async::<CancelReq>(CANCEL_INBOX_CAP);
      tx_li.push(tx);
      port_li.push(CancelPort { rx });
    }
    (Self { core_cnt, tx_li }, port_li)
  }

  /// Number of cores the router addresses.
  #[inline]
  pub const fn core_cnt(&self) -> usize {
    self.core_cnt
  }

  /// Core that owns `pid`.
  #[inline]
  pub const fn owner_of(&self, pid: u32) -> usize {
    (pid as usize) % self.core_cnt
  }

  /// Pid for session `seq` accepted on `core`.
  ///
  /// The PostgreSQL `BackendKeyData` process id is a signed 32-bit value, so
  /// the generated ids stay within `i32::MAX` while keeping `pid % core_cnt`
  /// equal to the owning core.
  #[inline]
  pub fn pid_for(&self, core: usize, seq: u32) -> u32 {
    debug_assert!(
      core < self.core_cnt,
      "core {core} is outside the {} hub cores",
      self.core_cnt
    );
    let stride = u32::try_from(self.core_cnt).unwrap_or(i32::MAX as u32);
    let core = u32::try_from(core % self.core_cnt).unwrap_or(0);
    let round_cnt = (i32::MAX as u32) / stride;
    if core == 0 {
      stride * (seq % round_cnt + 1)
    } else {
      core + stride * (seq % round_cnt)
    }
  }

  /// Sends one cancel request to the owning core without blocking.
  ///
  /// Returns `false` when that inbox is already closed.
  #[inline]
  pub fn route(&self, req: &CancelReq) -> bool {
    self.tx_li[self.owner_of(req.pid)].try_send(*req).is_ok()
  }
}

impl CancelPort {
  /// Waits for the next request routed here; `None` means the hub was dropped.
  #[inline]
  pub async fn recv(&self) -> Option<CancelReq> {
    self.rx.recv().await.ok()
  }
}

/// How one registration verifies a request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum VerifyMode {
  /// Client-chosen secret, verified through its keyed MAC.
  Mac(CancelKey),
  /// Server-derived key sent verbatim to the client.
  Derived(CancelKey),
  /// No usable key was supplied; every request is rejected.
  Invalid,
}

/// One registered session: its abort source and verification value.
struct CancelEntry {
  /// Cancellation broadcast the session awaits.
  source: AbortSource,
  /// Verification mode and compact key.
  verify: VerifyMode,
}

/// Single-core map from session id to its cancellation source.
#[derive(Clone)]
pub struct CancelRegistry {
  /// Per-process key every MAC is computed with.
  core_key: [u8; CANCEL_KEY_LEN],
  /// Registered sessions of this core.
  map: Rc<RefCell<HashMap<u32, CancelEntry>>>,
}

impl CancelRegistry {
  /// Creates an empty registry with a fresh process-local key.
  ///
  /// # Errors
  ///
  /// Returns a state failure when the operating-system CSPRNG cannot produce
  /// the per-process key; a zero key would let one tenant forge another
  /// tenant's cancel secret, so the registry never falls back to one.
  pub fn new() -> Result<Self> {
    Ok(Self::with_key(default_core_key()?))
  }

  /// Creates an empty registry with an explicit key, for deterministic tests.
  pub fn with_key(core_key: [u8; CANCEL_KEY_LEN]) -> Self {
    Self {
      core_key,
      map: Rc::new(RefCell::new(HashMap::default())),
    }
  }

  /// Registers `pid` and returns the token the session awaits.
  pub fn register(&self, pid: u32, secret: &[u8]) -> AbortToken {
    let source = AbortSource::new();
    let token = source.token();
    let verify = if (MIN_CANCEL_SECRET_LEN..=MAX_CANCEL_SECRET_LEN).contains(&secret.len()) {
      VerifyMode::Mac(secret_mac(&self.core_key, pid, secret))
    } else {
      // An out-of-range secret has no valid MAC; mark the entry so no request
      // can ever match it instead of installing an all-zero key.
      VerifyMode::Invalid
    };
    self
      .map
      .borrow_mut()
      .insert(pid, CancelEntry { source, verify });
    token
  }

  /// Registers `pid` with a stateless derived key.
  pub fn register_derived(
    &self,
    pid: u32,
    conn_epoch: u64,
    proto_ver: u32,
  ) -> (CancelKey, AbortToken) {
    let key = derive_cancel_secret(&self.core_key, pid, conn_epoch, proto_ver);
    let source = AbortSource::new();
    let token = source.token();
    self.map.borrow_mut().insert(
      pid,
      CancelEntry {
        source,
        verify: VerifyMode::Derived(key),
      },
    );
    (key, token)
  }

  /// Verifies `req` against the registered key and aborts on a match.
  pub fn cancel(&self, req: &CancelReq) -> bool {
    let map = self.map.borrow();
    let Some(entry) = map.get(&req.pid) else {
      return false;
    };
    let secret = req.secret_slice();
    let matched = match entry.verify {
      VerifyMode::Mac(key) => {
        (MIN_CANCEL_SECRET_LEN..=MAX_CANCEL_SECRET_LEN).contains(&secret.len())
          && key.verify(&secret_mac(&self.core_key, req.pid, secret))
      }
      VerifyMode::Derived(key) => key.matches_secret(secret),
      VerifyMode::Invalid => false,
    };
    if !matched {
      return false;
    }
    entry.source.abort();
    true
  }

  /// Aborts the session registered under `pid` without checking a secret.
  pub fn abort(&self, pid: u32) -> bool {
    match self.map.borrow().get(&pid) {
      Some(entry) => {
        entry.source.abort();
        true
      }
      None => false,
    }
  }

  /// Removes `pid` after its session finished.
  pub fn remove(&self, pid: u32) -> bool {
    self.map.borrow_mut().remove(&pid).is_some()
  }

  /// Whether `pid` currently has a registered session.
  #[inline]
  pub fn contains(&self, pid: u32) -> bool {
    self.map.borrow().contains_key(&pid)
  }

  /// Aborts every registered session, for example during shutdown.
  pub fn abort_all(&self) {
    for entry in self.map.borrow().values() {
      entry.source.abort();
    }
  }

  /// Number of live registrations.
  #[inline]
  pub fn len(&self) -> usize {
    self.map.borrow().len()
  }

  /// Whether no session is registered.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.map.borrow().is_empty()
  }
}

/// Drains one core's cancel inbox until shutdown.
pub async fn serve_cancel(port: CancelPort, reg: CancelRegistry, stop: Shutdown) {
  loop {
    if stop.hit() {
      break;
    }
    match select(port.recv(), stop.wait()).await {
      Either::Right(()) => break,
      Either::Left(Some(req)) => {
        if !reg.cancel(&req) {
          log::debug!("anydb_net: rejected cancel request for pid {}", req.pid);
        }
      }
      Either::Left(None) => break,
    }
  }
}
