//! Cross-core cancellation routing keyed by session identifier.
//!
//! Every core owns one segmented MPSC inbox and one [`CancelRegistry`]. A
//! cancel request may arrive on any core, so the listener decodes the owner
//! from the fixed-bit-field wire pid and routes the request to that core's
//! inbox; the core verifies the secret in constant time and aborts the matching
//! session through an [`AbortSource`]. Payload blocks allocate lazily and grow
//! with actual cancellation traffic, so an idle core pins no per-connection
//! slot memory. The producer handles are `Send + Sync`, so the router itself
//! never touches a lock on the hot path.
//!
//! Every wire pid is a positive 31-bit value split into three fixed fields:
//! the high 12 bits carry the compute node id, the middle 6 bits carry the
//! worker core index and the low 13 bits carry the node-local allocation
//! sequence. A receiver decodes `(node_id, core_id)` with plain shifts, so
//! nodes with different core counts interoperate without any shared width.

use core::{cell::RefCell, hint::black_box};
use std::rc::Rc;

use hio::{
  Either,
  chan::{MAsyncRx, MAsyncTx, mpmc},
  mesh::{MpscInbox, MpscPush},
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
/// Inline secret bytes carried without a heap allocation.
///
/// PostgreSQL sends a four-byte protocol 3.0 secret or a sixteen-byte derived
/// key, so both stay inline; longer secrets spill to an exact-size box.
const INLINE_CANCEL_SECRET_LEN: usize = 16;
/// Attempts made to read the operating-system CSPRNG.
const CORE_KEY_RNG_ATTEMPT: usize = 8;
/// Bits of a wire pid carrying the compute node id.
pub const PID_NODE_BITS: u32 = 12;
/// Bits of a wire pid carrying the worker core index.
pub const PID_CORE_BITS: u32 = 6;
/// Bits of a wire pid carrying the node-local allocation sequence.
pub const PID_SEQ_BITS: u32 = 13;
/// Shift of the sequence field inside a wire pid.
pub const PID_SEQ_SHIFT: u32 = 0;
/// Shift of the core field inside a wire pid.
pub const PID_CORE_SHIFT: u32 = PID_SEQ_SHIFT + PID_SEQ_BITS;
/// Shift of the node field inside a wire pid.
pub const PID_NODE_SHIFT: u32 = PID_CORE_SHIFT + PID_CORE_BITS;
/// Mask of the node-id field.
pub const PID_NODE_MASK: u32 = (1 << PID_NODE_BITS) - 1;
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
pub const fn pid_seq(pid: u32) -> u32 {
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
///
/// The pinned `ring` release deprecates its public slice comparison, so the
/// branch-free accumulator below keeps the comparison constant-time without a
/// lint exception. Protocol front ends reuse this helper so a wire secret is
/// never compared with a data-dependent loop.
#[inline]
pub fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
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

/// Producer handle to one core's cancel inbox.
#[derive(Clone)]
struct CancelPush {
  /// Payload queue of the destination core.
  req: MpscPush<'static, CancelReq>,
  /// One-slot wake signal of the destination core.
  wake: MAsyncTx<mpmc::Ring<()>>,
}

// SAFETY: `MpscPush::push` is the lock-free multi-producer entry of `MpscInbox`
// and is safe from any thread; the router never pops, so sharing the handle
// across cores only exposes the producer side of the single-consumer contract.
unsafe impl Sync for CancelPush {}

/// Routes cancel requests from any core to the core that owns the pid.
#[derive(Clone)]
pub struct CancelHub {
  /// Cores the router can address.
  core_cnt: usize,
  /// One producer per destination core.
  tx_li: Vec<CancelPush>,
}

/// Receive end of one core's cancel inbox.
pub struct CancelPort {
  /// Segmented payload inbox drained by the owning core.
  inbox: &'static MpscInbox<CancelReq>,
  /// One-slot wake signal consumed before the inbox is drained.
  wake: MAsyncRx<mpmc::Ring<()>>,
}

// SAFETY: the port is moved to exactly one owning core before it is drained, and
// producers never pop. The inbox behind the `'static` reference is single
// consumer, so the port must never be shared or duplicated across cores.
unsafe impl Send for CancelPort {}

impl Drop for CancelPort {
  fn drop(&mut self) {
    // The inbox outlives the port, so drain its residual requests instead of
    // letting a producer keep growing a queue that no core will ever read.
    while self.inbox.try_pop().is_some() {}
  }
}

impl CancelHub {
  /// Builds one inbox per core and returns their receivers.
  ///
  /// `core_cnt` must stay inside `1..=PID_CORE_CNT`, the widest set of core
  /// fields a wire pid can carry, so every destination index survives the
  /// fixed-bit encode without truncation.
  ///
  /// The inboxes are leaked on purpose: a routing handle borrows its inbox and
  /// may outlive the hub clone that produced it, while the owning port is moved
  /// to another core. A hub is built once at boot, so the leak is bounded by
  /// the configured core count.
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
      let inbox: &'static MpscInbox<CancelReq> = Box::leak(Box::new(MpscInbox::new()));
      let (wake, rx) = mpmc::bounded_async::<()>(1);
      tx_li.push(CancelPush {
        req: inbox.producer(),
        wake,
      });
      port_li.push(CancelPort { inbox, wake: rx });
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
  /// Returns `false` when the destination core has already dropped its port or
  /// when the pid addresses a core outside this hub.
  #[inline]
  pub fn route(&self, req: &CancelReq) -> bool {
    let Some(tx) = self.tx_li.get(pid_core(req.pid)) else {
      return false;
    };
    // The inbox lives for the whole process, so a dropped port would otherwise
    // let requests accumulate forever behind a wake ring nobody reads.
    if tx.wake.is_closed() {
      return false;
    }
    tx.req.push(req.clone());
    // A full one-slot wake ring already carries a pending signal, so a dropped
    // token loses no request: the owner drains the payload inbox before it
    // waits on the ring again.
    match tx.wake.try_send(()) {
      Ok(()) => true,
      Err(err) => err.is_full(),
    }
  }
}

impl CancelPort {
  /// Waits for the next request routed here; `None` means the hub was dropped.
  ///
  /// The payload inbox is drained before every wait, so a coalesced wake token
  /// never strands a request that was already published.
  pub async fn recv(&self) -> Option<CancelReq> {
    loop {
      if let Some(req) = self.inbox.try_pop() {
        return Some(req);
      }
      self.wake.recv().await.ok()?;
    }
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
