//! Coordination lease values.

use core::{fmt, hint::black_box, mem::size_of};

use anydb_base::{LeaseOwnerId, NodeId};
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned,
  byteorder::big_endian::{U32, U64},
  transmute,
};

use crate::{
  error::{Error, Result},
  key::{SYS_GC_LEASE, table_prefix_with},
};

/// Encoded width of one GC lease row.
pub const GC_LEASE_LEN: usize = 32;
/// Encoded width of one compute node lease row.
pub const NODE_LEASE_LEN: usize = 48;
/// Encoded width of one online DDL lease row.
pub const DDL_LEASE_LEN: usize = 40;
/// Encoded width of one advisory lock lease row.
pub const ADVISORY_LOCK_LEN: usize = 34;
/// Encoded width of one subscription lease row.
pub const SUB_LEASE_LEN: usize = 32;
/// Longest wire secret accepted by one cancel signal.
pub const MAX_CANCEL_SECRET_LEN: usize = 32;
/// Encoded width of one cancel signal row.
///
/// Layout: owner (16), expiry (8), pid (4), reason (1), auth tag (1), secret
/// length (1) and the fixed-width secret (32).
pub const CANCEL_SIGNAL_LEN: usize = 63;

/// Fixed big-endian wire layout of [`GcLease`].
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
struct GcLeaseWire {
  owner_id: [u8; 16],
  lease_epoch: U64,
  expire_ts_ms: U64,
}

const _: [(); GC_LEASE_LEN] = [(); size_of::<GcLeaseWire>()];

/// Fixed big-endian wire layout of [`NodeLease`].
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
struct NodeLeaseWire {
  node_id: U64,
  owner_id: [u8; 16],
  expire_ts_ms: U64,
  applied_control_ts: U64,
  oldest_active_start_ts: U64,
}

const _: [(); NODE_LEASE_LEN] = [(); size_of::<NodeLeaseWire>()];

/// Fixed big-endian wire layout of [`DdlLease`].
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
struct DdlLeaseWire {
  owner_id: [u8; 16],
  lease_epoch: U64,
  expire_ts_ms: U64,
  job_id: U64,
}

const _: [(); DDL_LEASE_LEN] = [(); size_of::<DdlLeaseWire>()];

/// Fixed big-endian wire layout of [`AdvisoryLock`].
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
struct AdvisoryLockWire {
  owner_id: [u8; 16],
  expire_ts_ms: U64,
  lock_id: U64,
  kind: u8,
  owner_kind: u8,
}

const _: [(); ADVISORY_LOCK_LEN] = [(); size_of::<AdvisoryLockWire>()];

/// Fixed big-endian wire layout of [`SubLease`].
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
struct SubLeaseWire {
  owner_id: [u8; 16],
  expire_ts_ms: U64,
  slot_id: U64,
}

const _: [(); SUB_LEASE_LEN] = [(); size_of::<SubLeaseWire>()];

/// Fixed big-endian wire layout of [`CancelSignal`].
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
struct CancelSignalWire {
  origin_id: [u8; 16],
  expire_ts_ms: U64,
  pid: U32,
  reason: u8,
  auth: u8,
  secret_len: u8,
  secret: [u8; MAX_CANCEL_SECRET_LEN],
}

const _: [(); CANCEL_SIGNAL_LEN] = [(); size_of::<CancelSignalWire>()];

/// Per-keyspace GC coordinator lease.
///
/// The holder is a process-unique 128-bit nonce and expiry is a TSO physical
/// millisecond, so two stateless compute nodes can never both believe they own
/// the same lease because of a reused core number or local clock drift.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct GcLease {
  /// Process-unique lease owner.
  pub owner_id: LeaseOwnerId,
  /// Monotonic lease generation used to fence stale owners.
  pub lease_epoch: u64,
  /// TSO physical expiry in milliseconds.
  pub expire_ts_ms: u64,
}

impl GcLease {
  /// Sub-row tag of the durable SSI GC safe point in `SYS_GC_LEASE`.
  pub const SSI_SAFE_POINT_ROW_TAG: u8 = b's';
  /// Sub-row tag of one compute node incarnation generation in `SYS_GC_LEASE`.
  pub const NODE_GENERATION_ROW_TAG: u8 = b'g';

  /// Catalog key of the durable SSI GC safe point of one keyspace.
  ///
  /// The safe point is the newest deletion boundary a GC round has proven.
  /// Every new serializable reader verifies its snapshot is strictly newer
  /// before it may use the snapshot.
  pub fn ssi_safe_point_key(keyspace_id: u32) -> Vec<u8> {
    let mut out = table_prefix_with(SYS_GC_LEASE, 1 + 4);
    out.push(Self::SSI_SAFE_POINT_ROW_TAG);
    out.extend_from_slice(&keyspace_id.to_be_bytes());
    out
  }

  /// Catalog key of one compute node incarnation generation.
  ///
  /// A process restart bumps this value so every lease or safety proof issued
  /// by the previous incarnation stops matching.
  pub fn node_generation_key(node_id: u64) -> Vec<u8> {
    let mut out = table_prefix_with(SYS_GC_LEASE, 1 + 8);
    out.push(Self::NODE_GENERATION_ROW_TAG);
    out.extend_from_slice(&node_id.to_be_bytes());
    out
  }

  /// Encodes one monotonic coordination counter.
  #[inline]
  pub fn encode_counter(value: u64) -> [u8; 8] {
    value.to_be_bytes()
  }

  /// Decodes one monotonic coordination counter.
  pub fn decode_counter(raw: &[u8]) -> Result<u64> {
    let bytes = <[u8; 8]>::try_from(raw).map_err(|_| Error::CorruptValue)?;
    Ok(u64::from_be_bytes(bytes))
  }

  /// Encodes the fixed-width lease value.
  #[inline]
  pub fn encode(&self) -> [u8; GC_LEASE_LEN] {
    transmute!(GcLeaseWire {
      owner_id: self.owner_id.get(),
      lease_epoch: U64::new(self.lease_epoch),
      expire_ts_ms: U64::new(self.expire_ts_ms),
    })
  }

  /// Decodes the fixed-width lease value.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    let wire = GcLeaseWire::ref_from_bytes(raw).map_err(|_| Error::CorruptValue)?;
    Ok(Self {
      owner_id: LeaseOwnerId::new(wire.owner_id),
      lease_epoch: wire.lease_epoch.get(),
      expire_ts_ms: wire.expire_ts_ms.get(),
    })
  }

  /// Whether the lease is still valid at a TSO physical millisecond.
  #[inline]
  pub const fn is_live(&self, now_ms: u64) -> bool {
    self.expire_ts_ms > now_ms
  }
}

/// Cluster-wide liveness and activity watermark of one compute node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NodeLease {
  /// Globally assigned node identifier.
  pub node_id: NodeId,
  /// Process-unique owner nonce.
  pub owner_id: LeaseOwnerId,
  /// TSO physical expiry in milliseconds.
  pub expire_ts_ms: u64,
  /// Control-plane CDC watermark this node has applied, as a TSO.
  ///
  /// A DDL convergence barrier waits until every live node reports a value at
  /// least the commit timestamp of the change, which is globally comparable
  /// across databases and orgs.
  pub applied_control_ts: u64,
  /// Oldest active transaction `start_ts` of this node.
  pub oldest_active_start_ts: u64,
}

impl NodeLease {
  /// Encodes the fixed-width lease value.
  pub fn encode(&self) -> [u8; NODE_LEASE_LEN] {
    transmute!(NodeLeaseWire {
      node_id: U64::new(self.node_id.get()),
      owner_id: self.owner_id.get(),
      expire_ts_ms: U64::new(self.expire_ts_ms),
      applied_control_ts: U64::new(self.applied_control_ts),
      oldest_active_start_ts: U64::new(self.oldest_active_start_ts),
    })
  }

  /// Decodes the fixed-width lease value.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    let wire = NodeLeaseWire::ref_from_bytes(raw).map_err(|_| Error::CorruptValue)?;
    Ok(Self {
      node_id: NodeId::new(wire.node_id.get()).ok_or(Error::CorruptValue)?,
      owner_id: LeaseOwnerId::new(wire.owner_id),
      expire_ts_ms: wire.expire_ts_ms.get(),
      applied_control_ts: wire.applied_control_ts.get(),
      oldest_active_start_ts: wire.oldest_active_start_ts.get(),
    })
  }

  /// Whether the node heartbeat is still live.
  #[inline]
  pub const fn is_live(&self, now_ms: u64) -> bool {
    self.expire_ts_ms > now_ms
  }
}

/// Cross-node online DDL scheduler lease.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct DdlLease {
  /// Process-unique lease owner.
  pub owner_id: LeaseOwnerId,
  /// Monotonic lease generation used to fence stale owners.
  pub lease_epoch: u64,
  /// TSO physical expiry in milliseconds.
  pub expire_ts_ms: u64,
  /// Job currently scheduled by the owner.
  pub job_id: u64,
}

impl DdlLease {
  /// Encodes the fixed-width lease value.
  pub fn encode(&self) -> [u8; DDL_LEASE_LEN] {
    transmute!(DdlLeaseWire {
      owner_id: self.owner_id.get(),
      lease_epoch: U64::new(self.lease_epoch),
      expire_ts_ms: U64::new(self.expire_ts_ms),
      job_id: U64::new(self.job_id),
    })
  }

  /// Decodes the fixed-width lease value.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    let wire = DdlLeaseWire::ref_from_bytes(raw).map_err(|_| Error::CorruptValue)?;
    Ok(Self {
      owner_id: LeaseOwnerId::new(wire.owner_id),
      lease_epoch: wire.lease_epoch.get(),
      expire_ts_ms: wire.expire_ts_ms.get(),
      job_id: wire.job_id.get(),
    })
  }

  /// Whether the lease is live at `now_ms`.
  #[inline]
  pub const fn is_live(&self, now_ms: u64) -> bool {
    self.expire_ts_ms > now_ms
  }
}

/// Key space of one PostgreSQL advisory lock.
///
/// PostgreSQL exposes one-argument `bigint` keys and two-argument `int4` keys
/// through the same function family, but their raw 64-bit encodings overlap
/// (`bigint 0x0000_0001_0000_0002` equals the pair `(1, 2)`). The key space is
/// therefore stored explicitly so the two families never share a lease row.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, strum::FromRepr)]
#[repr(u8)]
pub enum AdvisoryKind {
  /// One 64-bit `bigint` key.
  #[default]
  Big = 0,
  /// Two 32-bit `int4` keys packed big-endian.
  Pair = 1,
  /// Exact UTF-8 named advisory lock key (`AdvisoryKind::Named`).
  Named = 2,
}

impl AdvisoryKind {
  /// Raw discriminant stored in the key and lease value.
  #[inline]
  pub const fn as_u8(self) -> u8 {
    self as u8
  }
}

/// Stable identity of one advisory lock inside its key space.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct AdvisoryLockId {
  /// Key space of `value`.
  pub kind: AdvisoryKind,
  /// Raw key in the `kind` key space.
  pub value: u64,
}

impl AdvisoryLockId {
  /// Builds one fully-qualified advisory key identity.
  #[inline]
  pub const fn new(kind: AdvisoryKind, value: u64) -> Self {
    Self { kind, value }
  }
}

/// Explicit owner-encoding discriminant persisted in lease and table-lock rows.
///
/// Distinguishes a structured `(node_id, core_id)` owner from an opaque random
/// [`LeaseOwnerId`] nonce without inspecting trailing bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, strum::FromRepr)]
#[repr(u8)]
pub enum LeaseOwnerKind {
  /// Opaque 16-byte process nonce with no embedded node identifier.
  #[default]
  Opaque = 0,
  /// Structured `(node_id_lo, core_id, node_id_hi, 0)` owner encoded by [`advisory_owner_raw`].
  Node = 1,
}

impl LeaseOwnerKind {
  /// Raw discriminant stored in the lease or table-lock value.
  #[inline]
  pub const fn as_u8(self) -> u8 {
    self as u8
  }
}

/// Advisory lock lease.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct AdvisoryLock {
  /// Process-unique lease owner.
  ///
  /// When `owner_kind` is [`LeaseOwnerKind::Node`], [`advisory_owner_raw`]
  /// stores the complete 64-bit node id in these bytes and
  /// [`AdvisoryLock::node_id`] decodes it without truncation.
  pub owner_id: LeaseOwnerId,
  /// Explicit tag describing whether `owner_id` embeds a node identifier.
  pub owner_kind: LeaseOwnerKind,
  /// TSO physical expiry in milliseconds.
  pub expire_ts_ms: u64,
  /// Key space of `lock_id`.
  pub kind: AdvisoryKind,
  /// Raw key in the `kind` key space.
  pub lock_id: u64,
}

/// Encodes the durable owner of one advisory holder.
///
/// The 16-byte owner carries the complete 64-bit node id, so a node above
/// `u32::MAX` is never mistaken for a different one: bytes `0..4` hold the low
/// 32 bits, bytes `4..8` the worker core, bytes `8..12` the high 32 bits, and
/// bytes `12..16` stay zero. Callers must pair this value with the explicit
/// [`LeaseOwnerKind::Node`] tag instead of relying on trailing zero bytes.
#[must_use]
pub fn advisory_owner_raw(node_id: NodeId, core_id: u32) -> LeaseOwnerId {
  let node_wire = node_id.get().to_be_bytes();
  let mut raw = [0_u8; 16];
  raw[..4].copy_from_slice(&node_wire[4..]);
  raw[4..8].copy_from_slice(&core_id.to_be_bytes());
  raw[8..12].copy_from_slice(&node_wire[..4]);
  LeaseOwnerId::new(raw)
}

/// Decodes the node id stored by [`advisory_owner_raw`] after verifying an
/// explicit [`LeaseOwnerKind::Node`] tag.
pub(crate) fn decode_node_owner(owner_id: LeaseOwnerId) -> Option<NodeId> {
  let raw = owner_id.as_bytes();
  let mut node = [0_u8; 8];
  node[..4].copy_from_slice(&raw[8..12]);
  node[4..].copy_from_slice(&raw[..4]);
  NodeId::new(u64::from_be_bytes(node))
}

impl AdvisoryLock {
  /// Identity of this lease's key.
  #[inline]
  pub const fn id(&self) -> AdvisoryLockId {
    AdvisoryLockId::new(self.kind, self.lock_id)
  }

  /// Complete node identifier recorded in this lease's owner bytes.
  ///
  /// Returns `None` when `owner_kind` is [`LeaseOwnerKind::Opaque`], even if
  /// the trailing bytes of `owner_id` happen to be zero.
  #[inline]
  pub fn node_id(&self) -> Option<NodeId> {
    match self.owner_kind {
      LeaseOwnerKind::Opaque => None,
      LeaseOwnerKind::Node => decode_node_owner(self.owner_id),
    }
  }

  /// Encodes the fixed-width lease value.
  pub fn encode(&self) -> [u8; ADVISORY_LOCK_LEN] {
    transmute!(AdvisoryLockWire {
      owner_id: self.owner_id.get(),
      expire_ts_ms: U64::new(self.expire_ts_ms),
      lock_id: U64::new(self.lock_id),
      kind: self.kind.as_u8(),
      owner_kind: self.owner_kind.as_u8(),
    })
  }

  /// Decodes the fixed-width lease value.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    let wire = AdvisoryLockWire::ref_from_bytes(raw).map_err(|_| Error::CorruptValue)?;
    Ok(Self {
      owner_id: LeaseOwnerId::new(wire.owner_id),
      owner_kind: LeaseOwnerKind::from_repr(wire.owner_kind).ok_or(Error::CorruptValue)?,
      expire_ts_ms: wire.expire_ts_ms.get(),
      kind: AdvisoryKind::from_repr(wire.kind).ok_or(Error::CorruptValue)?,
      lock_id: wire.lock_id.get(),
    })
  }

  /// Whether the lock lease is still valid at `now_ms`.
  #[inline]
  pub const fn is_live(&self, now_ms: u64) -> bool {
    self.expire_ts_ms > now_ms
  }
}

/// Inbound replication subscription lease.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct SubLease {
  /// Process-unique lease owner.
  pub owner_id: LeaseOwnerId,
  /// TSO physical expiry in milliseconds.
  pub expire_ts_ms: u64,
  /// Subscription slot identifier.
  pub slot_id: u64,
}

impl SubLease {
  /// Encodes the fixed-width lease value.
  pub fn encode(&self) -> [u8; SUB_LEASE_LEN] {
    transmute!(SubLeaseWire {
      owner_id: self.owner_id.get(),
      expire_ts_ms: U64::new(self.expire_ts_ms),
      slot_id: U64::new(self.slot_id),
    })
  }

  /// Decodes the fixed-width lease value.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    let wire = SubLeaseWire::ref_from_bytes(raw).map_err(|_| Error::CorruptValue)?;
    Ok(Self {
      owner_id: LeaseOwnerId::new(wire.owner_id),
      expire_ts_ms: wire.expire_ts_ms.get(),
      slot_id: wire.slot_id.get(),
    })
  }

  /// Whether the subscription lease is still valid at `now_ms`.
  #[inline]
  pub const fn is_live(&self, now_ms: u64) -> bool {
    self.expire_ts_ms > now_ms
  }
}

/// Reason carried by one cross-node cancel signal.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, strum::FromRepr)]
#[repr(u8)]
pub enum CancelReason {
  /// Statement or transaction deadline.
  #[default]
  Timeout = 0,
  /// Explicit `pg_cancel_backend`.
  Cancel = 1,
  /// Explicit `pg_terminate_backend`.
  Terminate = 2,
  /// Idle session eviction.
  Idle = 3,
}

/// Authentication mode of one cancel signal.
///
/// A trusted in-process signal needs no secret; a signal arriving from an
/// unauthenticated wire request must prove knowledge of the per-session secret
/// before the owning node acts on it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CancelAuth {
  /// Emitted by a trusted local subsystem or an authenticated peer.
  #[default]
  Trusted,
  /// Emitted from an unauthenticated wire request with its session secret.
  WireSecret(WireSecret),
}

/// One length-tagged wire cancel secret.
///
/// The explicit length removes the padding ambiguity of a raw byte array: a
/// one-byte secret and a two-byte secret ending in `0x00` are now distinct.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct WireSecret {
  /// Number of valid bytes in `bytes`.
  pub len: u8,
  /// Zero-padded secret payload.
  pub bytes: [u8; MAX_CANCEL_SECRET_LEN],
}

impl fmt::Debug for WireSecret {
  #[inline]
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    // The secret is a credential, so only its length is rendered.
    f.debug_struct("WireSecret")
      .field("len", &self.len)
      .finish_non_exhaustive()
  }
}

impl CancelAuth {
  /// Builds a wire secret from an arbitrary-length presented value.
  ///
  /// Empty and over-long values are rejected instead of being silently
  /// truncated, so two different secrets can never compare equal.
  pub fn wire_secret(raw: &[u8]) -> Option<Self> {
    if raw.is_empty() || raw.len() > MAX_CANCEL_SECRET_LEN {
      return None;
    }
    let mut bytes = [0_u8; MAX_CANCEL_SECRET_LEN];
    bytes[..raw.len()].copy_from_slice(raw);
    Some(Self::WireSecret(WireSecret {
      len: u8::try_from(raw.len()).ok()?,
      bytes,
    }))
  }

  /// Constant-time verification of a presented secret.
  ///
  /// A trusted signal never verifies a wire attempt. A wire signal compares the
  /// declared length and every payload byte with a branch-free accumulation, so
  /// an attacker cannot learn the matching prefix from timing.
  pub fn verify(&self, presented: &[u8]) -> bool {
    let Self::WireSecret(expected) = self else {
      return false;
    };
    let want_len = usize::from(expected.len);
    let mut diff = u8::from(want_len != presented.len());
    for (slot, want) in expected.bytes.iter().enumerate() {
      let got = black_box(presented.get(slot).copied().unwrap_or(0));
      diff |= got ^ black_box(*want);
    }
    diff == 0
  }
}

/// Cross-node query cancel signal.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct CancelSignal {
  /// Process-unique origin nonce.
  pub origin_id: LeaseOwnerId,
  /// TSO physical expiry in milliseconds.
  pub expire_ts_ms: u64,
  /// Target process identifier.
  pub pid: u32,
  /// Cancellation reason.
  pub reason: CancelReason,
  /// Authentication carried by this signal.
  pub auth: CancelAuth,
}

impl CancelSignal {
  /// Encodes the fixed-width signal value.
  pub fn encode(&self) -> [u8; CANCEL_SIGNAL_LEN] {
    let (auth, secret_len, secret) = match self.auth {
      CancelAuth::Trusted => (0, 0, [0_u8; MAX_CANCEL_SECRET_LEN]),
      CancelAuth::WireSecret(wire) => (1, wire.len, wire.bytes),
    };
    transmute!(CancelSignalWire {
      origin_id: self.origin_id.get(),
      expire_ts_ms: U64::new(self.expire_ts_ms),
      pid: U32::new(self.pid),
      reason: self.reason as u8,
      auth,
      secret_len,
      secret,
    })
  }

  /// Decodes the fixed-width signal value.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    let wire = CancelSignalWire::ref_from_bytes(raw).map_err(|_| Error::CorruptValue)?;
    let auth = match wire.auth {
      0 => {
        if wire.secret_len != 0 || wire.secret.iter().any(|&b| b != 0) {
          return Err(Error::CorruptValue);
        }
        CancelAuth::Trusted
      }
      1 => {
        let len = usize::from(wire.secret_len);
        if !(1..=MAX_CANCEL_SECRET_LEN).contains(&len) || wire.secret[len..].iter().any(|&b| b != 0)
        {
          return Err(Error::CorruptValue);
        }
        CancelAuth::WireSecret(WireSecret {
          len: wire.secret_len,
          bytes: wire.secret,
        })
      }
      _ => return Err(Error::CorruptValue),
    };
    Ok(Self {
      origin_id: LeaseOwnerId::new(wire.origin_id),
      expire_ts_ms: wire.expire_ts_ms.get(),
      pid: wire.pid.get(),
      reason: CancelReason::from_repr(wire.reason).ok_or(Error::CorruptValue)?,
      auth,
    })
  }

  /// Whether the cancel signal is still valid at `now_ms`.
  #[inline]
  pub const fn is_live(&self, now_ms: u64) -> bool {
    self.expire_ts_ms > now_ms
  }

  /// Whether this signal may cancel the given target after authentication.
  #[inline]
  pub fn admits(&self, target_pid: u32, presented: Option<&[u8]>) -> bool {
    if self.pid != target_pid {
      return false;
    }
    match (&self.auth, presented) {
      (CancelAuth::Trusted, _) => true,
      (CancelAuth::WireSecret(_), Some(secret)) => self.auth.verify(secret),
      (CancelAuth::WireSecret(_), None) => false,
    }
  }
}
