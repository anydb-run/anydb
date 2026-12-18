//! `(OrgId, DatabaseId)` plugin scope key shared with SQL execution.

use core::fmt;

use anydb_base::{DatabaseId, OrgId};

/// Strict `(org, database, generation)` isolation key for every plugin runtime view.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct PluginScope {
  /// Owning org.
  pub org_id: OrgId,
  /// Owning database inside the org.
  pub db_id: DatabaseId,
  /// Database lifecycle generation distinguishing a recreated database from a stale handle.
  pub db_gen: u64,
}

impl PluginScope {
  /// Builds one scope key with default generation `0`.
  #[inline]
  pub const fn new(org_id: OrgId, db_id: DatabaseId) -> Self {
    Self {
      org_id,
      db_id,
      db_gen: 0,
    }
  }

  /// Builds one scope key carrying an explicit database generation.
  #[inline]
  pub const fn with_gen(org_id: OrgId, db_id: DatabaseId, db_gen: u64) -> Self {
    Self {
      org_id,
      db_id,
      db_gen,
    }
  }

  /// Returns a copy of this scope bound to `db_gen`.
  #[must_use]
  #[inline]
  pub const fn with_db_gen(mut self, db_gen: u64) -> Self {
    self.db_gen = db_gen;
    self
  }

  /// Database lifecycle generation recorded on this scope.
  #[inline]
  pub const fn db_gen(self) -> u64 {
    self.db_gen
  }

  /// Whether `self` and `other` address the same `(org, database)` regardless of generation.
  #[inline]
  pub const fn same_db(self, other: Self) -> bool {
    self.org_id.get() == other.org_id.get() && self.db_id.get() == other.db_id.get()
  }
}

impl fmt::Display for PluginScope {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    if self.db_gen == 0 {
      write!(f, "{}/{}", self.org_id, self.db_id)
    } else {
      write!(f, "{}/{}#{}", self.org_id, self.db_id, self.db_gen)
    }
  }
}
