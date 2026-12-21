//! Org and object identifiers plus the shared SQL privilege bits.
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
  OrgId,
  u64,
  "Identifies one org in the 4-level OrgId -> DatabaseId -> SchemaId -> TableId hierarchy; zero is reserved for system catalog metadata."
);

define_id!(
  DatabaseId,
  u64,
  "Identifies one PostgreSQL database inside an org."
);
define_id!(SchemaId, u64, "Identifies one schema inside a database.");
define_id!(
  TableId,
  u64,
  "Identifies one logical table inside a schema."
);
define_id!(
  ColId,
  u32,
  "Identifies one column; also used as the Apache Fory tag id."
);
define_id!(IndexId, u64, "Identifies one secondary index.");
define_id!(UserId, u64, "Stable org user shared across engine logins.");
define_id!(RoleId, u64, "Identifies one role.");

/// Non-zero org identifier of a real user org.
///
/// [`OrgId`] stays a wire-compatible raw `u64` whose zero value still marks
/// the system catalog namespace. A [`OrgScope`] distinguishes the two at the
/// type level, so storage code never has to guess whether a zero org means
/// "system" or "uninitialized". The `NonZeroU64` niche keeps
/// `Option<UserOrgId>` at eight bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(transparent)]
pub struct UserOrgId(NonZeroU64);

impl UserOrgId {
  /// Wraps a non-zero user org identifier, rejecting zero.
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

  /// Returns the raw user org identifier.
  #[inline]
  pub const fn get(self) -> u64 {
    self.0.get()
  }

  /// Converts to the wire-compatible catalog identifier.
  #[inline]
  pub const fn org_id(self) -> OrgId {
    OrgId::new(self.0.get())
  }
}

impl fmt::Display for UserOrgId {
  #[inline]
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    fmt::Display::fmt(&self.0.get(), f)
  }
}

impl From<UserOrgId> for u64 {
  #[inline]
  fn from(value: UserOrgId) -> Self {
    value.get()
  }
}

impl From<UserOrgId> for OrgId {
  #[inline]
  fn from(value: UserOrgId) -> Self {
    value.org_id()
  }
}

impl TryFrom<u64> for UserOrgId {
  type Error = Error;

  #[inline]
  fn try_from(value: u64) -> Result<Self> {
    Self::new(value).ok_or(Error::Scope("org id must be non-zero"))
  }
}

impl TryFrom<OrgId> for UserOrgId {
  type Error = Error;

  #[inline]
  fn try_from(value: OrgId) -> Result<Self> {
    Self::try_from(value.get())
  }
}

/// Namespace an org-scoped operation runs in.
///
/// `System` covers the shared catalog and control plane; `Org` carries a
/// compiler-proven non-zero identifier. Callers convert the wire `u64` once at
/// the boundary and pass this value inward, so no inner layer re-checks zero.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum OrgScope {
  /// Shared system catalog and cluster control plane.
  System,
  /// One real user org.
  Org(UserOrgId),
}

impl OrgScope {
  /// Raw org identifier of the system catalog namespace.
  pub const SYSTEM_RAW: OrgId = OrgId::new(0);

  /// Resolves a wire org identifier, mapping zero to [`Self::System`].
  #[inline]
  pub const fn from_raw(raw: u64) -> Result<Self> {
    match UserOrgId::new(raw) {
      Some(id) => Ok(Self::Org(id)),
      None => Ok(Self::System),
    }
  }

  /// Resolves a wire org identifier, rejecting zero.
  ///
  /// Use this when the caller already proved the row belongs to a user org
  /// and a system row would be a contract violation.
  #[inline]
  pub const fn org(raw: u64) -> Result<Self> {
    match UserOrgId::new(raw) {
      Some(id) => Ok(Self::Org(id)),
      None => Err(Error::Scope("org id must be non-zero")),
    }
  }

  /// Wraps an already validated user org.
  #[inline]
  pub const fn of(id: UserOrgId) -> Self {
    Self::Org(id)
  }

  /// Whether this scope is the shared system catalog.
  #[inline]
  pub const fn is_system(self) -> bool {
    matches!(self, Self::System)
  }

  /// Whether this scope is a real user org.
  #[inline]
  pub const fn is_org(self) -> bool {
    matches!(self, Self::Org(_))
  }

  /// User org identifier, if any.
  #[inline]
  pub const fn user(self) -> Option<UserOrgId> {
    match self {
      Self::System => None,
      Self::Org(id) => Some(id),
    }
  }

  /// Wire-compatible identifier; the system scope maps to zero.
  #[inline]
  pub const fn org_id(self) -> OrgId {
    match self {
      Self::System => Self::SYSTEM_RAW,
      Self::Org(id) => id.org_id(),
    }
  }
}

impl From<UserOrgId> for OrgScope {
  #[inline]
  fn from(id: UserOrgId) -> Self {
    Self::Org(id)
  }
}

impl TryFrom<OrgId> for OrgScope {
  type Error = Error;

  #[inline]
  fn try_from(id: OrgId) -> Result<Self> {
    Self::org(id.get())
  }
}

/// Administrative breadth of one authenticated role.
///
/// An org-scoped deployment never stores this value in a global table: the
/// scope travels with the role metadata of its own org, so the same role
/// name can carry different breadth in different orgs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
#[repr(u8)]
pub enum RoleScope {
  /// May read and administer every org.
  ClusterSuperuser = 0,
  /// May read and administer every database of one org.
  OrgAdmin = 1,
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
      1 => Some(Self::OrgAdmin),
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

/// Step sizes of allocator-issued contiguous physical table extents.
pub const PHYS_EXTENT_SIZE_LI: [i64; 5] = [64, 256, 1_024, 4_096, 65_536];

/// Exclusive upper bound of the contiguous physical table extent band.
///
/// Extents live strictly below `2^30`, keeping them disjoint from sharded
/// single physical table identifiers starting at `2^30`.
pub const PHYS_EXTENT_BAND_END: i64 = 1_i64 << 30;

/// Returns whether `[start_id, end_id)` is a legal physical extent interval.
///
/// Validity is derived from explicit persisted bounds and allowed extent
/// lengths rather than assuming a lock-free global modulo grid.
#[inline]
pub const fn is_valid_phys_extent_range(start_id: i64, end_id: i64, min_phys_id: i64) -> bool {
  if start_id < min_phys_id || start_id >= end_id || end_id > PHYS_EXTENT_BAND_END {
    return false;
  }
  let Some(len) = end_id.checked_sub(start_id) else {
    return false;
  };
  let mut idx = 0;
  while idx < PHYS_EXTENT_SIZE_LI.len() {
    if len == PHYS_EXTENT_SIZE_LI[idx] {
      return true;
    }
    idx += 1;
  }
  false
}

/// Computes the next physical extent length from how many ids were already allocated.
#[inline]
pub const fn phys_extent_step_for(used_ids: u64) -> i64 {
  let mut acc = 0_u64;
  let mut idx = 0;
  while idx < PHYS_EXTENT_SIZE_LI.len() {
    let step = PHYS_EXTENT_SIZE_LI[idx];
    acc = acc.saturating_add(step as u64);
    if used_ids < acc {
      return step;
    }
    idx += 1;
  }
  PHYS_EXTENT_SIZE_LI[PHYS_EXTENT_SIZE_LI.len() - 1]
}

/// Contiguous half-open range of physical identifiers.
///
/// One extent spans the physical tables of every database inside an org, so
/// `DROP DATABASE` and `DROP ORG` can destroy a single interval instead of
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
