//! Tenant and object identifiers plus the shared SQL privilege bits.
//!
//! [`Oid`] is an engine-neutral 32-bit catalog object identifier; the
//! PostgreSQL wire OID mapping lives solely in `db/pg/err::OidMap`.

use core::{
  fmt,
  num::NonZeroU64,
  ops::{BitAnd, BitAndAssign, BitOr, BitOrAssign, BitXor, BitXorAssign, Not},
};

use crate::error::{Error, Result};

macro_rules! define_id {
  ($name:ident, $raw:ty, $doc:literal) => {
    #[doc = $doc]
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
    #[repr(transparent)]
    pub struct $name(pub $raw);

    impl $name {
      /// Wraps a raw identifier without validation.
      #[inline]
      pub const fn new(raw: $raw) -> Self {
        Self(raw)
      }

      /// Returns the raw identifier.
      #[inline]
      pub const fn get(self) -> $raw {
        self.0
      }
    }

    impl fmt::Display for $name {
      fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, f)
      }
    }

    impl From<$raw> for $name {
      #[inline]
      fn from(raw: $raw) -> Self {
        Self(raw)
      }
    }

    impl From<$name> for $raw {
      #[inline]
      fn from(value: $name) -> Self {
        value.0
      }
    }
  };
}

define_id!(
  TenantId,
  u64,
  "Identifies one tenant in the 4-level TenantId -> DatabaseId -> SchemaId -> TableId hierarchy; zero is reserved for system catalog metadata."
);

define_id!(
  DatabaseId,
  u64,
  "Identifies one PostgreSQL database inside a tenant."
);
define_id!(SchemaId, u64, "Identifies one schema inside a database.");
define_id!(
  TableId,
  u64,
  "Identifies one logical table inside a schema."
);
define_id!(
  ScopeId,
  u64,
  "Identifies one Mode A shared-template isolation scope prefixed as [0x04, scope_id_be]."
);
define_id!(
  ColId,
  u32,
  "Identifies one column; also used as the Apache Fory tag id."
);
define_id!(IndexId, u64, "Identifies one secondary index.");
define_id!(
  UserId,
  u64,
  "Stable tenant user shared across engine logins."
);
define_id!(RoleId, u64, "Identifies one role.");

/// Non-zero tenant identifier of a real user tenant.
///
/// [`TenantId`] stays a wire-compatible raw `u64` whose zero value still marks
/// the system catalog namespace. A [`TenantScope`] distinguishes the two at the
/// type level, so storage code never has to guess whether a zero tenant means
/// "system" or "uninitialized". The `NonZeroU64` niche keeps
/// `Option<UserTenantId>` at eight bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(transparent)]
pub struct UserTenantId(NonZeroU64);

impl UserTenantId {
  /// Wraps a non-zero user tenant identifier, rejecting zero.
  #[inline]
  pub const fn new(raw: u64) -> Option<Self> {
    match NonZeroU64::new(raw) {
      Some(id) => Some(Self(id)),
      None => None,
    }
  }

  /// Wraps an already non-zero identifier without a runtime check.
  #[inline]
  pub const fn from_nonzero(raw: NonZeroU64) -> Self {
    Self(raw)
  }

  /// Returns the raw user tenant identifier.
  #[inline]
  pub const fn get(self) -> u64 {
    self.0.get()
  }

  /// Converts to the wire-compatible catalog identifier.
  #[inline]
  pub const fn tenant_id(self) -> TenantId {
    TenantId::new(self.0.get())
  }
}

impl fmt::Display for UserTenantId {
  #[inline]
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    fmt::Display::fmt(&self.0.get(), f)
  }
}

impl From<UserTenantId> for u64 {
  #[inline]
  fn from(value: UserTenantId) -> Self {
    value.get()
  }
}

impl From<UserTenantId> for TenantId {
  #[inline]
  fn from(value: UserTenantId) -> Self {
    value.tenant_id()
  }
}

impl TryFrom<u64> for UserTenantId {
  type Error = Error;

  #[inline]
  fn try_from(value: u64) -> Result<Self> {
    Self::new(value).ok_or(Error::Scope("tenant id must be non-zero"))
  }
}

impl TryFrom<TenantId> for UserTenantId {
  type Error = Error;

  #[inline]
  fn try_from(value: TenantId) -> Result<Self> {
    Self::try_from(value.get())
  }
}

/// Namespace a tenant-scoped operation runs in.
///
/// `System` covers the shared catalog and control plane; `Tenant` carries a
/// compiler-proven non-zero identifier. Callers convert the wire `u64` once at
/// the boundary and pass this value inward, so no inner layer re-checks zero.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum TenantScope {
  /// Shared system catalog and cluster control plane.
  System,
  /// One real user tenant.
  Tenant(UserTenantId),
}

impl TenantScope {
  /// Raw tenant identifier of the system catalog namespace.
  pub const SYSTEM_RAW: TenantId = TenantId::new(0);

  /// Resolves a wire tenant identifier, mapping zero to [`Self::System`].
  #[inline]
  pub const fn from_raw(raw: u64) -> Result<Self> {
    match UserTenantId::new(raw) {
      Some(id) => Ok(Self::Tenant(id)),
      None => Ok(Self::System),
    }
  }

  /// Resolves a wire tenant identifier, rejecting zero.
  ///
  /// Use this when the caller already proved the row belongs to a user tenant
  /// and a system row would be a contract violation.
  #[inline]
  pub const fn tenant(raw: u64) -> Result<Self> {
    match UserTenantId::new(raw) {
      Some(id) => Ok(Self::Tenant(id)),
      None => Err(Error::Scope("tenant id must be non-zero")),
    }
  }

  /// Wraps an already validated user tenant.
  #[inline]
  pub const fn of(id: UserTenantId) -> Self {
    Self::Tenant(id)
  }

  /// Whether this scope is the shared system catalog.
  #[inline]
  pub const fn is_system(self) -> bool {
    matches!(self, Self::System)
  }

  /// Whether this scope is a real user tenant.
  #[inline]
  pub const fn is_tenant(self) -> bool {
    matches!(self, Self::Tenant(_))
  }

  /// User tenant identifier, if any.
  #[inline]
  pub const fn user(self) -> Option<UserTenantId> {
    match self {
      Self::System => None,
      Self::Tenant(id) => Some(id),
    }
  }

  /// Wire-compatible identifier; the system scope maps to zero.
  #[inline]
  pub const fn tenant_id(self) -> TenantId {
    match self {
      Self::System => Self::SYSTEM_RAW,
      Self::Tenant(id) => id.tenant_id(),
    }
  }
}

impl From<UserTenantId> for TenantScope {
  #[inline]
  fn from(id: UserTenantId) -> Self {
    Self::Tenant(id)
  }
}

impl TryFrom<TenantId> for TenantScope {
  type Error = Error;

  #[inline]
  fn try_from(id: TenantId) -> Result<Self> {
    Self::tenant(id.get())
  }
}

/// Administrative breadth of one authenticated role.
///
/// A tenant-scoped deployment never stores this value in a global table: the
/// scope travels with the role metadata of its own tenant, so the same role
/// name can carry different breadth in different tenants.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
#[repr(u8)]
pub enum RoleScope {
  /// May read and administer every tenant.
  ClusterSuperuser = 0,
  /// May read and administer every database of one tenant.
  TenantAdmin = 1,
  /// Confined to the current database.
  #[default]
  DatabaseScoped = 2,
}

impl RoleScope {
  /// Raw discriminant stored in role metadata.
  #[inline]
  pub const fn to_u8(self) -> u8 {
    self as u8
  }

  /// Decodes a raw discriminant stored in role metadata.
  #[inline]
  pub const fn from_u8(raw: u8) -> Option<Self> {
    match raw {
      0 => Some(Self::ClusterSuperuser),
      1 => Some(Self::TenantAdmin),
      2 => Some(Self::DatabaseScoped),
      _ => None,
    }
  }
}
define_id!(
  Oid,
  u32,
  "Engine-neutral 32-bit catalog object identifier shared by every SQL engine."
);
define_id!(
  StorageEpoch,
  u64,
  "Storage generation used for an O(1) truncate and stale-task isolation."
);

impl StorageEpoch {
  /// First generation of a newly created table.
  pub const FIRST: Self = Self(1);
}

/// Bit flags for the privileges grantable on a catalog object.
///
/// Prefer the typed constants, [`Self::contains`] and [`Self::bits`]. The raw
/// field stays public only for the MariaDB sysview renderer, which still reads
/// it directly.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
#[repr(transparent)]
pub struct PrivFlag(pub u32);

impl PrivFlag {
  /// No privilege.
  pub const NONE: Self = Self(0);
  /// `USAGE`.
  pub const USAGE: Self = Self(1 << 0);
  /// `CREATE`.
  pub const CREATE: Self = Self(1 << 1);
  /// `CONNECT`.
  pub const CONNECT: Self = Self(1 << 2);
  /// `SELECT`.
  pub const SELECT: Self = Self(1 << 3);
  /// `INSERT`.
  pub const INSERT: Self = Self(1 << 4);
  /// `UPDATE`.
  pub const UPDATE: Self = Self(1 << 5);
  /// `DELETE`.
  pub const DELETE: Self = Self(1 << 6);
  /// `TRUNCATE`.
  pub const TRUNCATE: Self = Self(1 << 7);
  /// `REFERENCES`.
  pub const REFERENCES: Self = Self(1 << 8);
  /// `TRIGGER`.
  pub const TRIGGER: Self = Self(1 << 9);
  /// `MAINTAIN`, added in PostgreSQL 17.
  pub const MAINTAIN: Self = Self(1 << 10);
  /// Every supported privilege bit.
  pub const ALL: Self = Self((1 << 11) - 1);

  /// Raw bit representation.
  #[inline]
  pub const fn bits(self) -> u32 {
    self.0
  }

  /// Decodes raw bits, rejecting any bit outside [`Self::ALL`].
  #[inline]
  pub const fn from_bits(bits: u32) -> Option<Self> {
    if bits & !Self::ALL.0 == 0 {
      Some(Self(bits))
    } else {
      None
    }
  }

  /// Decodes raw bits, dropping any bit outside [`Self::ALL`].
  #[inline]
  pub const fn from_bits_truncate(bits: u32) -> Self {
    Self(bits & Self::ALL.0)
  }

  /// Whether every bit in `other` is set.
  #[inline]
  pub const fn contains(self, other: Self) -> bool {
    self.0 & other.0 == other.0
  }

  /// Whether any bit in `other` is set.
  #[inline]
  pub const fn intersects(self, other: Self) -> bool {
    self.0 & other.0 != 0
  }

  /// Whether no bit is set.
  #[inline]
  pub const fn is_empty(self) -> bool {
    self.0 == 0
  }

  /// Union of two flag sets.
  #[inline]
  pub const fn union(self, other: Self) -> Self {
    Self(self.0 | other.0)
  }
}

impl BitOr for PrivFlag {
  type Output = Self;

  #[inline]
  fn bitor(self, rhs: Self) -> Self {
    Self(self.0 | rhs.0)
  }
}

impl BitOrAssign for PrivFlag {
  #[inline]
  fn bitor_assign(&mut self, rhs: Self) {
    self.0 |= rhs.0;
  }
}

impl BitAnd for PrivFlag {
  type Output = Self;

  #[inline]
  fn bitand(self, rhs: Self) -> Self {
    Self(self.0 & rhs.0)
  }
}

impl BitAndAssign for PrivFlag {
  #[inline]
  fn bitand_assign(&mut self, rhs: Self) {
    self.0 &= rhs.0;
  }
}

impl BitXor for PrivFlag {
  type Output = Self;

  #[inline]
  fn bitxor(self, rhs: Self) -> Self {
    Self(self.0 ^ rhs.0)
  }
}

impl BitXorAssign for PrivFlag {
  #[inline]
  fn bitxor_assign(&mut self, rhs: Self) {
    self.0 ^= rhs.0;
  }
}

impl Not for PrivFlag {
  type Output = Self;

  #[inline]
  fn not(self) -> Self {
    Self(!self.0 & Self::ALL.0)
  }
}

/// How a table row identifies its primary key.
///
/// Persisting this tag removes the `len() == 8` guess: an 8-byte
/// [`HandleKind::CommonHandle`] must never be decoded as an integer handle.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
#[repr(u8)]
pub enum HandleKind {
  /// Signed 64-bit integer handle.
  #[default]
  IntHandle = 0,
  /// Composite encoded handle of arbitrary width.
  CommonHandle = 1,
}

impl HandleKind {
  /// Tag stored in persisted table metadata.
  #[inline]
  pub const fn to_u8(self) -> u8 {
    self as u8
  }

  /// Decodes a persisted tag.
  #[inline]
  pub const fn from_u8(raw: u8) -> Option<Self> {
    match raw {
      0 => Some(Self::IntHandle),
      1 => Some(Self::CommonHandle),
      _ => None,
    }
  }
}

/// Contiguous half-open range of physical identifiers.
///
/// One extent spans the physical tables of every database inside a tenant, so
/// `DROP DATABASE` and `DROP TENANT` can destroy a single interval instead of
/// enumerating tables.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct PhysExtent {
  /// First physical identifier, inclusive.
  pub start_phys_id: i64,
  /// One past the last physical identifier, exclusive.
  pub end_phys_id: i64,
}

impl PhysExtent {
  /// Builds an extent, rejecting an inverted interval.
  #[inline]
  pub const fn new(start_phys_id: i64, end_phys_id: i64) -> Result<Self> {
    if start_phys_id > end_phys_id {
      return Err(Error::Scope("physical extent start exceeds end"));
    }
    Ok(Self {
      start_phys_id,
      end_phys_id,
    })
  }

  /// Number of identifiers covered by the extent.
  #[inline]
  pub const fn len(self) -> u64 {
    self.end_phys_id.saturating_sub(self.start_phys_id) as u64
  }

  /// Whether the extent covers no identifier.
  #[inline]
  pub const fn is_empty(self) -> bool {
    self.start_phys_id == self.end_phys_id
  }

  /// Whether `phys_id` lies inside the half-open extent.
  #[inline]
  pub const fn contains(self, phys_id: i64) -> bool {
    self.start_phys_id <= phys_id && phys_id < self.end_phys_id
  }

  /// Whether two extents share at least one identifier.
  #[inline]
  pub const fn overlaps(self, other: Self) -> bool {
    self.start_phys_id < other.end_phys_id && other.start_phys_id < self.end_phys_id
  }

  /// Smallest extent covering both inputs when they touch or overlap.
  #[inline]
  pub const fn merge(self, other: Self) -> Option<Self> {
    if self.start_phys_id > other.end_phys_id || other.start_phys_id > self.end_phys_id {
      return None;
    }
    let start = if self.start_phys_id < other.start_phys_id {
      self.start_phys_id
    } else {
      other.start_phys_id
    };
    let end = if self.end_phys_id > other.end_phys_id {
      self.end_phys_id
    } else {
      other.end_phys_id
    };
    Some(Self {
      start_phys_id: start,
      end_phys_id: end,
    })
  }
}
