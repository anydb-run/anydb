//! Cancel-request routing for active and idle sessions.
//!
//! Active sessions live in [`CancelRegistry`], whose entries hold a compact
//! keyed MAC of the client secret. A dehydrated connection stores no registry
//! entry: its secret is re-derived from `pid`, `conn_epoch` and the protocol
//! version, and verification compares the wire bytes in constant time. A
//! `CancelRequest` may arrive on any core, so the listener routes it through the
//! per-core [`CancelPort`] and this module aborts either table.

use core::cell::RefCell;
use std::{
  net::IpAddr,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{DatabaseId, TenantId};
use anydb_net::{
  CancelHub, CancelKey, CancelPort, CancelRegistry, CancelReq, MAX_CANCEL_SECRET_LEN,
};
use anydb_pg_proto::PROTOCOL_VERSION_3_2;
use hio::sync::{AbortSource, AbortToken};
use ihash::HashMap;

/// Cross-core cancel router plus the inbox of the owning core.
pub struct CancelCfg {
  /// Router shared with the listener.
  pub hub: CancelHub,
  /// Inbox drained by the core cancel pump; taken by `Server::run` on start.
  pub port: Option<CancelPort>,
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
  /// Tenant owning the parked database session.
  pub tenant_id: TenantId,
  /// Database attached to the parked session.
  pub db_id: DatabaseId,
}

/// Per-listener callback scheduling an immediate idle-pool sweep.
pub type IdleSweepWaker = Rc<dyn Fn()>;

/// Shared callbacks waking every core idle pool bound to one worker engine.
#[derive(Clone, Default)]
pub struct IdleSweepSlot(Rc<RefCell<Vec<IdleSweepWaker>>>);

impl IdleSweepSlot {
  /// Registers one core's immediate idle-sweep waker.
  pub fn register(&self, waker: IdleSweepWaker) {
    self.0.borrow_mut().push(waker);
  }

  /// Schedules an immediate idle sweep on every registered core listener.
  pub fn wake_all(&self) {
    for waker in self.0.borrow().iter() {
      waker();
    }
  }
}

/// Cancel entries of the connections parked in the idle set of one core.
pub type IdleCancelMap = Rc<RefCell<HashMap<u32, IdleCancel>>>;

/// Creates an empty idle cancel map.
#[inline]
pub fn idle_cancel_map() -> IdleCancelMap {
  Rc::new(RefCell::new(HashMap::default()))
}

/// Number of low bits of a wire pid that carry the compute node id.
///
/// Wire pids must stay positive 31-bit signed integers, so the remaining bits
/// are shared by the core routing stride and the local allocation sequence.
pub const PID_NODE_BITS: u32 = 10;
/// Mask of the node-id bits inside a wire pid.
pub const PID_NODE_MASK: u32 = (1 << PID_NODE_BITS) - 1;

/// Sequential routing slot carried by one wire pid.
///
/// The slot is the value [`CancelHub::pid_for`] encodes, which keeps the core
/// routing (`pid % core_cnt`) recoverable without the allocator state.
#[must_use]
pub fn pid_slot(core_cnt: usize, pid: u32) -> Option<u32> {
  if pid == 0 || pid > i32::MAX as u32 {
    return None;
  }
  let stride = u32::try_from(core_cnt.clamp(1, i32::MAX as usize)).unwrap_or(i32::MAX as u32);
  let round_cnt = (i32::MAX as u32) / stride;
  let core = pid % stride;
  let slot = if core == 0 {
    (pid / stride).checked_sub(1)?
  } else {
    (pid - core) / stride
  };
  (slot < round_cnt).then_some(slot)
}

/// Compute node id embedded in one wire pid, or `None` for an invalid pid.
#[must_use]
pub fn pid_node_id(core_cnt: usize, pid: u32) -> Option<u32> {
  Some(pid_slot(core_cnt, pid)? & PID_NODE_MASK)
}

/// Listener core that owns one wire pid, or `None` for an invalid pid.
///
/// A pid allocated by a `core_cnt` hub is routed to `pid % core_cnt`, which is
/// how a cross-core cancel listener recognises the rows of its own listener.
#[must_use]
pub fn pid_core(core_cnt: usize, pid: u32) -> Option<u32> {
  if pid == 0 || pid > i32::MAX as u32 {
    return None;
  }
  let stride = u32::try_from(core_cnt.clamp(1, i32::MAX as usize)).unwrap_or(i32::MAX as u32);
  Some(pid % stride)
}

/// Whether `pid` was allocated by the compute node `node_id`.
///
/// Only the low [`PID_NODE_BITS`] bits of the node id fit the wire pid; the
/// check compares exactly the bits the allocator embedded.
#[must_use]
pub fn is_local_pid(core_cnt: usize, node_id: u32, pid: u32) -> bool {
  pid_node_id(core_cnt, pid).is_some_and(|node| node == node_id & PID_NODE_MASK)
}

/// Allocates backend process ids.
#[derive(Debug, Clone)]
pub struct PidAlloc {
  /// Core that owns every allocated pid.
  core: usize,
  /// Compute node stamped into every allocated pid.
  node_id: u32,
  /// Next allocation sequence.
  seq: u32,
}

impl PidAlloc {
  /// Creates an allocator for `core` on compute node `node_id`.
  #[inline]
  pub fn new(core: usize, node_id: u32) -> Self {
    // A random starting sequence keeps two server generations from issuing the
    // same pid to a client that reuses a cached `BackendKeyData`.
    Self {
      core,
      node_id,
      seq: fastrand::u32(..),
    }
  }

  /// Selects the next backend process id that is not still in use.
  ///
  /// The sequence wraps, so a candidate may collide with a live or parked
  /// connection. Skipping those preserves the previous owner's guard entry and
  /// cancel registration instead of silently overwriting them.
  pub fn next(&mut self, hub: Option<&CancelHub>, is_used: impl Fn(u32) -> bool) -> u32 {
    let mut last = 1_u32;
    for _ in 0..1024 {
      let seq = self.seq;
      self.seq = self.seq.wrapping_add(1);
      let pid = self.pid_for(hub, seq);
      if !is_used(pid) {
        return pid;
      }
      last = pid;
    }
    last
  }

  /// Builds one routed pid carrying the node id and local sequence.
  fn pid_for(&self, hub: Option<&CancelHub>, seq: u32) -> u32 {
    let node = self.node_id & PID_NODE_MASK;
    match hub {
      Some(hub) if self.core < hub.core_cnt() => {
        let stride = u32::try_from(hub.core_cnt()).unwrap_or(i32::MAX as u32);
        let round_cnt = (i32::MAX as u32) / stride;
        let local_max = (round_cnt >> PID_NODE_BITS).max(1);
        let slot = ((seq % local_max) << PID_NODE_BITS) | node;
        hub.pid_for(self.core, slot).max(1)
      }
      _ => {
        // A standalone core has no router; mimic the one-core `pid_for`
        // layout so ownership decoding stays consistent.
        let round_cnt = i32::MAX as u32;
        let local_max = (round_cnt >> PID_NODE_BITS).max(1);
        let slot = ((seq % local_max) << PID_NODE_BITS) | node;
        (slot + 1).min(i32::MAX as u32)
      }
    }
  }
}

/// Draws a non-zero 64-bit value from the operating system CSPRNG.
#[must_use]
pub fn random_u64() -> u64 {
  anydb_pg_proto::random_nonce().map_or_else(
    |_| fastrand::u64(..).max(1),
    |nonce| {
      nonce
        .first_chunk::<8>()
        .map_or(1, |raw| u64::from_be_bytes(*raw).max(1))
    },
  )
}

/// Draws the four-byte protocol 3.0 cancel secret from the CSPRNG.
fn random_secret() -> [u8; 4] {
  let mut secret = [0_u8; 4];
  match anydb_pg_proto::random_nonce() {
    Ok(nonce) => secret.copy_from_slice(&nonce[..4]),
    Err(_) => secret.copy_from_slice(&fastrand::u32(..).to_be_bytes()),
  }
  secret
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
    let secret = random_secret();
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

/// Cross-node cancel requests accepted from one source address per window.
///
/// The limit sheds a flood of unauthenticated `CancelRequest` packets before
/// any of them reaches the cluster forwarder. The window table is bounded and
/// expired sources are evicted, so a spoofed or churning source set cannot grow
/// the limiter without bound.
const CANCEL_RATE_LIMIT: u32 = 32;
/// Counting window over which one source may forward cancel requests.
const CANCEL_RATE_WINDOW: Duration = Duration::from_secs(10);
/// Upper bound on tracked source addresses.
const CANCEL_RATE_ENTRY_MAX: usize = 4096;
/// Idle lifetime of one tracked source address.
const CANCEL_RATE_ENTRY_TTL: Duration = Duration::from_secs(60);

/// One source's counter inside the current rate window.
struct CancelWindow {
  /// Start of the window the counter belongs to.
  start: Instant,
  /// Requests forwarded during this window.
  cnt: u32,
}

impl CancelWindow {
  /// Counts one request in this window, returning `false` once it is exhausted.
  fn hit(&mut self, now: Instant) -> bool {
    if now.saturating_duration_since(self.start) >= CANCEL_RATE_WINDOW {
      self.start = now;
      self.cnt = 0;
    }
    if self.cnt >= CANCEL_RATE_LIMIT {
      return false;
    }
    self.cnt += 1;
    true
  }
}

/// Per-source limiter guarding cross-node cancel forwarding.
#[derive(Default)]
pub struct CancelRateLimiter {
  /// Window counters keyed by source address.
  window_map: HashMap<IpAddr, CancelWindow>,
  /// Last sweep of the full table; `None` until the first overflow.
  swept_at: Option<Instant>,
}

impl CancelRateLimiter {
  /// Counts one forwarded request from `source`, returning `false` when the
  /// source exceeded its window.
  pub fn allow(&mut self, source: IpAddr, now: Instant) -> bool {
    if let Some(window) = self.window_map.get_mut(&source) {
      // A tracked source is never displaced by unrelated flood traffic.
      return window.hit(now);
    }
    if self.window_map.len() >= CANCEL_RATE_ENTRY_MAX {
      // A new source only sweeps the full table once per window, so a sustained
      // flood does not rescan every tracked entry for each packet.
      let cooled = self
        .swept_at
        .is_some_and(|swept| now.saturating_duration_since(swept) < CANCEL_RATE_WINDOW);
      if !cooled {
        self
          .window_map
          .retain(|_, window| now.saturating_duration_since(window.start) < CANCEL_RATE_ENTRY_TTL);
        self.swept_at = Some(now);
      }
      if self.window_map.len() >= CANCEL_RATE_ENTRY_MAX {
        return false;
      }
    }
    self
      .window_map
      .insert(source, CancelWindow { start: now, cnt: 1 });
    true
  }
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
