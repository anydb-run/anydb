//! Cross-core cancellation routing keyed by session identifier.
//!
//! Every core owns one bounded MPSC queue and one [`CancelRegistry`]. A cancel
//! request may arrive on any core, so the listener decodes the owner from the
//! fixed-bit-field wire pid and routes the request to that core's queue; the
//! core verifies the secret in constant time and aborts the matching session
//! through an [`AbortSource`]. The queue capacity is fixed, so a peer that
//! floods cancels cannot grow per-core memory without bound, and a full queue
//! rejects the request instead of blocking the router. The producer handles are
//! `Send + Sync`, so the router itself never touches a lock on the hot path.
//!
//! Every wire pid is a positive 31-bit value split into three fixed fields:
//! the high 8 bits carry the compute node id, the middle 6 bits carry the
//! worker core index and the low 17 bits carry the node-local allocation
//! sequence. A receiver decodes `(node_id, core_id)` with plain shifts, so
//! nodes with different core counts interoperate without any shared width.
//! The 17-bit sequence lets one core hold 131,071 live sessions, so a 64-core
//! node carries 8.3 million parked connections, sixteen times the legacy
//! 524,224 ceiling, while the node field keeps enough values that independently
//! drawn node ids rarely collide.

use core::{cell::RefCell, time::Duration};
use std::rc::Rc;

use anydb_base::crypto::{SHA256_LEN, ct_eq, hmac_sha256, random_fill};
pub use anydb_base::{PID_NODE_BITS, PID_NODE_MASK};
use hio_chan::{
  AsyncRx, MAsyncTx,
  mpsc::{self, Ring},
};
use hio_conn::{Error, Result, Shutdown};
use hio_exec::{Either, JoinHandle, SchedGroup, select, timeout, try_spawn_local_in};
use hio_sync::{AbortSource, AbortToken};
use ihash::HashMap;

/// Largest cancel secret supported across wire protocols.
pub const MAX_CANCEL_SECRET_LEN: usize = 256;
/// Smallest cancel secret a client may send.
pub const MIN_CANCEL_SECRET_LEN: usize = 4;
/// Width of the compact keyed MAC that replaces a stored clear-text secret.
pub const CANCEL_KEY_LEN: usize = 16;
/// Largest keyed-MAC message: the pid followed by the widest protocol secret.
const MAC_MSG_MAX_LEN: usize = 4 + MAX_CANCEL_SECRET_LEN;
/// Inline secret bytes carried without a heap allocation.
///
/// PostgreSQL sends a four-byte protocol 3.0 secret or a sixteen-byte derived
/// key, so both stay inline; longer secrets spill to an exact-size box.
const INLINE_CANCEL_SECRET_LEN: usize = 16;
/// Cancel requests one core queues before it starts rejecting new ones.
///
/// Cancellation is a rare control path, so a small fixed queue bounds per-core
/// memory under a flood without delaying a legitimate request during normal
/// operation.
pub const CANCEL_INBOX_CAP: usize = 1024;
/// Bits of a wire pid carrying the worker core index.
pub const PID_CORE_BITS: u32 = 6;
/// Bits of a wire pid carrying the node-local allocation sequence.
pub const PID_SEQ_BITS: u32 = 17;
/// Shift of the sequence field inside a wire pid.
pub const PID_SEQ_SHIFT: u32 = 0;
/// Shift of the core field inside a wire pid.
pub const PID_CORE_SHIFT: u32 = PID_SEQ_SHIFT + PID_SEQ_BITS;
/// Shift of the node field inside a wire pid.
pub const PID_NODE_SHIFT: u32 = PID_CORE_SHIFT + PID_CORE_BITS;
/// Mask of the core-id field.
pub const PID_CORE_MASK: u32 = (1 << PID_CORE_BITS) - 1;
/// Mask of the sequence field.
pub const PID_SEQ_MASK: u32 = (1 << PID_SEQ_BITS) - 1;
/// Sequence reserved for a node-wide broadcast pid.
pub const PID_SEQ_BROADCAST: u32 = 0;
/// Largest core index one node can address.
pub const PID_CORE_MAX: usize = PID_CORE_MASK as usize;
/// Number of cores one node can address.
pub const PID_CORE_CNT: usize = PID_CORE_MAX + 1;

const _: () = assert!(PID_NODE_BITS + PID_CORE_BITS + PID_SEQ_BITS == 31);

/// Encodes one wire pid from its node, core and sequence fields.
#[inline]
pub const fn encode_pid(node_id: u32, core: usize, seq: u32) -> u32 {
  ((node_id & PID_NODE_MASK) << PID_NODE_SHIFT)
    | ((core as u32 & PID_CORE_MASK) << PID_CORE_SHIFT)
    | (seq & PID_SEQ_MASK)
}

/// Compute node id encoded in one wire pid.
#[inline]
pub const fn pid_node_id(pid: u32) -> u32 {
  (pid >> PID_NODE_SHIFT) & PID_NODE_MASK
}

/// Worker core index encoded in one wire pid.
#[inline]
pub const fn pid_core(pid: u32) -> usize {
  ((pid >> PID_CORE_SHIFT) & PID_CORE_MASK) as usize
}

/// Node-local allocation sequence encoded in one wire pid.
#[inline]
const fn pid_seq(pid: u32) -> u32 {
  (pid >> PID_SEQ_SHIFT) & PID_SEQ_MASK
}

/// Whether `pid` is the reserved node-wide broadcast id of its node.
///
/// A broadcast id always names a real compute node, addresses core zero and
/// carries the reserved zero sequence. A negative wire value (bit 31 set) or a
/// zero node field never denotes a broadcast.
#[inline]
pub const fn pid_is_broadcast(pid: u32) -> bool {
  pid > 0
    && pid <= i32::MAX as u32
    && pid_node_id(pid) != 0
    && pid_core(pid) == 0
    && pid_seq(pid) == PID_SEQ_BROADCAST
}

/// Whether `pid` is a valid wire id of one concrete session.
///
/// The value must stay inside the positive 31-bit domain, name a real compute
/// node and avoid the reserved broadcast sequence.
#[inline]
pub const fn is_valid_session_pid(pid: u32) -> bool {
  pid > 0 && pid <= i32::MAX as u32 && pid_node_id(pid) != 0 && pid_seq(pid) != PID_SEQ_BROADCAST
}

/// Whether `pid` was allocated by the compute node `node_id`.
#[inline]
pub const fn is_local_pid(node_id: u32, pid: u32) -> bool {
  pid != 0 && pid <= i32::MAX as u32 && pid_node_id(pid) == node_id & PID_NODE_MASK
}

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
  // The identity fields are fixed width, so the message stays on the stack.
  let mut msg = [0_u8; 4 + 8 + 4];
  msg[..4].copy_from_slice(&pid.to_be_bytes());
  msg[4..12].copy_from_slice(&conn_epoch.to_be_bytes());
  msg[12..].copy_from_slice(&proto_ver.to_be_bytes());
  truncate_mac(hmac_sha256(core_key, &msg))
}

/// HMAC-SHA-256 of one protocol secret, truncated to [`CANCEL_KEY_LEN`].
///
/// Returns `None` when the secret falls outside the accepted width, so no
/// caller can hash a truncated message and register a key that never matches.
fn secret_mac(core_key: &[u8; CANCEL_KEY_LEN], pid: u32, secret: &[u8]) -> Option<CancelKey> {
  let len = secret.len();
  if !(MIN_CANCEL_SECRET_LEN..=MAX_CANCEL_SECRET_LEN).contains(&len) {
    return None;
  }
  let mut msg = [0_u8; MAC_MSG_MAX_LEN];
  msg[..4].copy_from_slice(&pid.to_be_bytes());
  msg[4..4 + len].copy_from_slice(secret);
  Some(truncate_mac(hmac_sha256(core_key, &msg[..4 + len])))
}

/// Truncates an HMAC tag to the compact cancel key width.
fn truncate_mac(tag: [u8; SHA256_LEN]) -> CancelKey {
  let mut out = [0_u8; CANCEL_KEY_LEN];
  out.copy_from_slice(&tag[..CANCEL_KEY_LEN]);
  CancelKey(out)
}

/// Constant-time byte comparison shared with the protocol front ends.
///
/// The workspace primitive keeps the comparison branch-free, so a wire secret
/// is never compared with a data-dependent loop.
#[inline]
pub fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
  ct_eq(left, right)
}

/// Process-local key every default registry uses.
///
/// The key comes from the operating-system CSPRNG: a clock- or pid-derived
/// seed is predictable across concurrently started cores and would let one
/// org forge another org's cancel secret.
fn default_core_key() -> Result<[u8; CANCEL_KEY_LEN]> {
  let mut key = [0_u8; CANCEL_KEY_LEN];
  random_fill(&mut key)
    .map_err(|_| Error::State("operating-system CSPRNG is unavailable for the cancel key"))?;
  Ok(key)
}

/// Secret bytes of one cancel request, inline below the boxed threshold.
#[derive(Debug, Clone, PartialEq, Eq)]
enum CancelSecret {
  /// Secret that fits in [`INLINE_CANCEL_SECRET_LEN`] bytes.
  Inline {
    /// Valid byte count.
    len: u8,
    /// Zero-padded inline bytes.
    buf: [u8; INLINE_CANCEL_SECRET_LEN],
  },
  /// Longer secret stored at its exact length.
  Boxed(Box<[u8]>),
}

impl CancelSecret {
  /// Copies a validated protocol secret into its compact form.
  fn new(secret: &[u8]) -> Self {
    if secret.len() <= INLINE_CANCEL_SECRET_LEN {
      let mut buf = [0_u8; INLINE_CANCEL_SECRET_LEN];
      buf[..secret.len()].copy_from_slice(secret);
      Self::Inline {
        len: secret.len() as u8,
        buf,
      }
    } else {
      Self::Boxed(secret.into())
    }
  }

  /// Valid secret bytes.
  #[inline]
  fn as_slice(&self) -> &[u8] {
    match self {
      Self::Inline { len, buf } => &buf[..usize::from(*len)],
      Self::Boxed(secret) => secret,
    }
  }
}

/// A cancel request payload carried across cores.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CancelReq {
  /// Target session/backend identifier.
  pub pid: u32,
  /// Compact secret carried by the request.
  secret: CancelSecret,
}

impl CancelReq {
  /// Builds a request, rejecting a secret outside `4..=256` bytes.
  pub fn new(pid: u32, secret: &[u8]) -> Option<Self> {
    if !(MIN_CANCEL_SECRET_LEN..=MAX_CANCEL_SECRET_LEN).contains(&secret.len()) {
      return None;
    }
    Some(Self {
      pid,
      secret: CancelSecret::new(secret),
    })
  }

  /// Valid secret bytes.
  #[inline]
  pub fn secret_slice(&self) -> &[u8] {
    self.secret.as_slice()
  }
}

/// Routes cancel requests from any core to the core that owns the pid.
#[derive(Clone)]
pub struct CancelHub {
  /// Cores the router can address.
  core_cnt: usize,
  /// One bounded producer per destination core.
  tx_li: Vec<MAsyncTx<Ring<CancelReq>>>,
}

/// Receive end of one core's bounded cancel queue.
pub struct CancelPort {
  /// Requests drained by the owning core.
  rx: AsyncRx<Ring<CancelReq>>,
}

impl Drop for CancelPort {
  fn drop(&mut self) {
    // Dropping the receiver closes every producer, so a later route cannot
    // enqueue behind a core that will never read again. Drain what is already
    // queued so its secrets are released with the port.
    while self.rx.try_recv().is_ok() {}
  }
}

impl CancelHub {
  /// Builds one bounded queue per core and returns their receivers.
  ///
  /// `core_cnt` must stay inside `1..=PID_CORE_CNT`, the widest set of core
  /// fields a wire pid can carry, so every destination index survives the
  /// fixed-bit encode without truncation.
  ///
  /// The queue is owned by the channel itself: dropping the port closes the
  /// producer and the channel releases its buffer, so neither the hub nor the
  /// port leaks a queue for the life of the process.
  ///
  /// # Errors
  ///
  /// Returns a state failure when `core_cnt` is zero or exceeds the core field.
  pub fn new(core_cnt: usize) -> Result<(Self, Vec<CancelPort>)> {
    if !(1..=PID_CORE_CNT).contains(&core_cnt) {
      return Err(Error::State(
        "cancel hub core count is outside the pid core field",
      ));
    }
    let mut tx_li = Vec::with_capacity(core_cnt);
    let mut port_li = Vec::with_capacity(core_cnt);
    for _ in 0..core_cnt {
      let (tx, rx) = mpsc::bounded_async::<CancelReq>(CANCEL_INBOX_CAP);
      tx_li.push(tx);
      port_li.push(CancelPort { rx });
    }
    Ok((Self { core_cnt, tx_li }, port_li))
  }

  /// Number of cores the router addresses.
  #[inline]
  pub const fn core_cnt(&self) -> usize {
    self.core_cnt
  }

  /// Core that owns `pid`, decoded from its fixed core field.
  #[inline]
  pub const fn owner_of(&self, pid: u32) -> usize {
    pid_core(pid)
  }

  /// Pid for session `seq` accepted on `core`.
  ///
  /// The node field stays zero: a router allocates only the core and sequence
  /// fields, while the server stamps the compute node id into the same layout.
  /// Sequence zero is reserved for the node-wide broadcast pid, so a router
  /// request for it issues the first session sequence instead. A core outside
  /// the hub width has no wire id and yields `None`.
  #[inline]
  pub fn pid_for(&self, core: usize, seq: u32) -> Option<u32> {
    if core >= self.core_cnt {
      return None;
    }
    let seq = seq & PID_SEQ_MASK;
    let seq = if seq == PID_SEQ_BROADCAST { 1 } else { seq };
    Some(encode_pid(0, core, seq))
  }

  /// Sends one cancel request to the owning core without blocking.
  ///
  /// Returns `false` when the destination core has dropped its port, when the
  /// bounded queue is full, or when the pid addresses a core outside this hub.
  /// A rejected request is dropped instead of growing memory without bound.
  #[inline]
  pub fn route(&self, req: &CancelReq) -> bool {
    let Some(tx) = self.tx_li.get(pid_core(req.pid)) else {
      return false;
    };
    tx.try_send(req.clone()).is_ok()
  }
}

impl CancelPort {
  /// Waits for the next request routed here; `None` means the hub was dropped.
  pub async fn recv(&mut self) -> Option<CancelReq> {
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
  /// the per-process key; a zero key would let one org forge another
  /// org's cancel secret, so the registry never falls back to one.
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
    // An out-of-range secret has no valid MAC; mark the entry so no request
    // can ever match it instead of installing an all-zero key.
    let verify =
      secret_mac(&self.core_key, pid, secret).map_or(VerifyMode::Invalid, VerifyMode::Mac);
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
        secret_mac(&self.core_key, req.pid, secret).is_some_and(|mac| key.verify(&mac))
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

/// Drains one core's cancel queue until shutdown.
pub async fn serve_cancel(mut port: CancelPort, reg: CancelRegistry, stop: Shutdown) {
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

const BACKGROUND_GROUP: SchedGroup = match SchedGroup::from_raw(1) {
  Some(group) => group,
  None => SchedGroup::DEFAULT,
};

/// RAII guard that cancels the background cancel-inbox task on drop.
pub struct CancelTaskGuard(Option<JoinHandle<()>>);

impl CancelTaskGuard {
  /// Shuts down the spawned cancel task within a bounded grace period.
  pub async fn shutdown(mut self) {
    if let Some(mut task) = self.0.take() {
      task.cancel();
      let _ = timeout(Duration::from_millis(500), &mut task).await; // reason: best-effort bounded cancel task shutdown
      if !task.is_finished() {
        task.cancel();
      }
    }
  }
}

impl Drop for CancelTaskGuard {
  fn drop(&mut self) {
    if let Some(task) = self.0.take() {
      task.cancel();
    }
  }
}

/// Drains one core's cancel queue and dispatches requests until `stop` fires.
pub async fn serve_cancel_with(
  mut port: CancelPort,
  stop: Shutdown,
  mut dispatch: impl FnMut(u64, &[u8]) -> bool,
) {
  while !stop.hit() {
    match select(stop.wait(), port.recv()).await {
      Either::Left(()) => break,
      Either::Right(Some(req)) => {
        if !dispatch(u64::from(req.pid), req.secret_slice()) {
          log::debug!(
            "anydb_net: cancel request for pid {} was not matched",
            req.pid
          );
        }
      }
      Either::Right(None) => break,
    }
  }
}

/// Spawns [`serve_cancel_with`] on the background scheduling group.
///
/// # Errors
///
/// Returns [`Error::State`] when called outside an active `hio` executor.
pub fn spawn_cancel_dispatch(
  port: CancelPort,
  stop: Shutdown,
  dispatch: impl FnMut(u64, &[u8]) -> bool + 'static,
) -> Result<CancelTaskGuard> {
  let task = try_spawn_local_in(BACKGROUND_GROUP, serve_cancel_with(port, stop, dispatch))
    .map_err(|_| Error::State("no hio executor on this thread"))?;
  Ok(CancelTaskGuard(Some(task)))
}
