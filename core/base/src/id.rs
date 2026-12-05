//! Tenant and object identifiers plus the shared SQL privilege bits.
//!
//! [`Oid`] is an engine-neutral 32-bit catalog object identifier; the
//! PostgreSQL wire OID mapping lives solely in `db/pg/err::OidMap`.

use core::{
  fmt,
  ops::{BitAnd, BitAndAssign, BitOr, BitOrAssign, BitXor, BitXorAssign, Not},
};

use crate::error::Error;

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

impl TenantId {
  /// System tenant holding catalog and cross-tenant metadata.
  pub const SYS: Self = Self(0);

  /// Whether this is the reserved system tenant.
  #[inline]
  pub const fn is_sys(self) -> bool {
    self.0 == Self::SYS.0
  }

  /// Rejects [`TenantId::SYS`], accepting every user tenant.
  #[inline]
  pub fn check_user(self) -> Result<Self, Error> {
    if self.is_sys() {
      Err(Error::SysTenant)
    } else {
      Ok(self)
    }
  }
}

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
define_id!(RoleId, u64, "Identifies one role.");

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

  /// Advances to the next generation.
  #[inline]
  pub const fn advance(self) -> Self {
    Self(self.0.saturating_add(1))
  }
}

/// Bit flags for the privileges grantable on a catalog object.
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

  /// Intersection of two flag sets.
  #[inline]
  pub const fn intersection(self, other: Self) -> Self {
    Self(self.0 & other.0)
  }

  /// Flags in `self` that are absent from `other`.
  #[inline]
  pub const fn difference(self, other: Self) -> Self {
    Self(self.0 & !other.0)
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
