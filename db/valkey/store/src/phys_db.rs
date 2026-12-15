//! Disjoint physical namespaces of the sparse logical database space.
//!
//! A logical database that never rotated maps onto the identity namespace and
//! keeps its own `u64`. `FLUSHDB`/`FLUSHALL` allocate a fresh physical database
//! from a PD TSO in the separate rotation namespace. The one-byte space marker
//! in every physical key head keeps the two namespaces mathematically disjoint
//! for the whole `u64` logical range, so a rotation can never alias a logical
//! database whose identifier happens to equal the allocated TSO.

use anydb_base::{DatabaseId, TenantId, VALKEY_DEFAULT_TENANT_GEN, ValkeyDbHead};

/// Namespace of one physical database identifier.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(u8)]
pub enum DbSpace {
  /// Identity mapping of a logical database that never rotated.
  Identity = 0,
  /// Physical database allocated from a PD TSO by a rotation.
  Rotation = 1,
}

impl DbSpace {
  /// Persisted space marker byte.
  #[inline]
  #[must_use]
  pub const fn tag(self) -> u8 {
    self as u8
  }

  /// Decodes a persisted space marker.
  #[inline]
  #[must_use]
  pub const fn from_tag(raw: u8) -> Option<Self> {
    match raw {
      0 => Some(Self::Identity),
      1 => Some(Self::Rotation),
      _ => None,
    }
  }

  /// Exclusive end of the whole space, used to bound the last database.
  #[inline]
  #[must_use]
  pub const fn next_tag(self) -> u8 {
    self.tag() + 1
  }
}

/// Physical database identifier carrying its tenant generation and namespace marker.
///
/// The identity and rotation namespaces share the `u64` identifier value inside
/// each tenant generation without ever sharing the same physical key prefix.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct PhysDb {
  tenant_gen: u64,
  space: DbSpace,
  id: u64,
}

impl From<DatabaseId> for PhysDb {
  /// Treats a bare database identifier as one identity-namespace database.
  #[inline]
  fn from(db_id: DatabaseId) -> Self {
    Self::identity(db_id.get())
  }
}

impl PhysDb {
  /// Identity physical database of one logical database.
  #[inline]
  #[must_use]
  pub const fn identity(id: u64) -> Self {
    Self {
      tenant_gen: VALKEY_DEFAULT_TENANT_GEN,
      space: DbSpace::Identity,
      id,
    }
  }

  /// Rotation physical database of one allocated TSO.
  #[inline]
  #[must_use]
  pub const fn rotation(id: u64) -> Self {
    Self {
      tenant_gen: VALKEY_DEFAULT_TENANT_GEN,
      space: DbSpace::Rotation,
      id,
    }
  }

  /// Tenant generation of this physical database.
  #[inline]
  #[must_use]
  pub const fn tenant_gen(self) -> u64 {
    self.tenant_gen
  }

  /// Same database inside a different tenant generation.
  #[inline]
  #[must_use]
  pub const fn with_gen(mut self, tenant_gen: u64) -> Self {
    self.tenant_gen = tenant_gen;
    self
  }

  /// Builds the shared 26-byte physical database head of `tenant_id`.
  #[inline]
  #[must_use]
  pub const fn to_head(self, tenant_id: TenantId) -> ValkeyDbHead {
    ValkeyDbHead::new(tenant_id, self.tenant_gen, self.space.tag(), self.id)
  }

  /// Decodes one [`PhysDb`] from a shared 26-byte physical database head.
  #[inline]
  #[must_use]
  pub const fn from_head(head: ValkeyDbHead) -> Option<Self> {
    let Some(space) = DbSpace::from_tag(head.space) else {
      return None;
    };
    Some(Self {
      tenant_gen: head.tenant_gen,
      space,
      id: head.db_id,
    })
  }

  /// Namespace of this physical database.
  #[inline]
  #[must_use]
  pub const fn space(self) -> DbSpace {
    self.space
  }

  /// Identifier inside the namespace.
  #[inline]
  #[must_use]
  pub const fn id(self) -> u64 {
    self.id
  }

  /// Database identifier as a bare `u64`.
  #[inline]
  #[must_use]
  pub const fn database(self) -> DatabaseId {
    DatabaseId::new(self.id)
  }

  /// Same namespace with a different identifier.
  #[inline]
  #[must_use]
  pub const fn with_id(self, id: u64) -> Self {
    Self { id, ..self }
  }

  /// Whether this database belongs to the identity namespace.
  #[inline]
  #[must_use]
  pub const fn is_identity(self) -> bool {
    matches!(self.space, DbSpace::Identity)
  }
}
