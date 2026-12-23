//! Database and org descriptors.

use anydb_base::{DatabaseId, PhysExtent, RoleId, TimeoutCeiling};
use hipstr::LocalHipStr;

use crate::{codec, error::Result, key::FIRST_USER_PHYS_TABLE_ID};

/// One `pg_database` row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DatabaseMeta {
  /// PostgreSQL OID.
  pub pg_oid: u32,
  /// Logical database identifier inside the org.
  pub db_id: DatabaseId,
  /// Owner role.
  pub owner_role_id: RoleId,
  /// Database name.
  pub name: LocalHipStr<'static>,
  /// `datlocale`.
  pub datlocale: LocalHipStr<'static>,
  /// `datlocprovider`: `'i'`, `'c'` or `'b'`.
  pub datlocprovider: char,
  /// `pg_encoding_to_char(encoding)`.
  pub encoding: i32,
  /// `datcollate`.
  pub collate: LocalHipStr<'static>,
  /// `datctype`.
  pub ctype: LocalHipStr<'static>,
  /// Hard upper bounds this database imposes on its roles and sessions.
  pub timeout_ceiling: TimeoutCeiling,
  /// Connection cap of this database; zero inherits the org cap.
  pub max_conn: u32,
  /// Whether `CREATE DATABASE ... TEMPLATE` may clone this database (`datistemplate`).
  pub is_template: bool,
  /// Whether new client connections to this database are accepted (`datallowconn`).
  pub allow_connections: bool,
  /// Contiguous physical table extents owned by this database, in allocation order.
  pub phys_extent_li: Vec<PhysExtent>,
  /// Next physical table identifier to hand out from `phys_extent_li`.
  pub phys_alloc_cursor: i64,
}

impl Default for DatabaseMeta {
  fn default() -> Self {
    Self {
      pg_oid: 0,
      db_id: DatabaseId::default(),
      owner_role_id: RoleId::default(),
      name: LocalHipStr::default(),
      datlocale: LocalHipStr::default(),
      datlocprovider: '\0',
      encoding: 0,
      collate: LocalHipStr::default(),
      ctype: LocalHipStr::default(),
      timeout_ceiling: TimeoutCeiling::default(),
      max_conn: 0,
      is_template: false,
      allow_connections: true,
      phys_extent_li: Vec::new(),
      phys_alloc_cursor: 0,
    }
  }
}

impl DatabaseMeta {
  /// Allocates the next physical table id from the database extent list.
  ///
  /// When concurrent allocations append non-adjacent extents, this skips any
  /// foreign gap strictly above `phys_alloc_cursor` and advances monotonically
  /// so no identifier is ever handed out twice.
  pub fn take_phys_table_id(&mut self) -> Option<i64> {
    let cursor = self.phys_alloc_cursor;
    let id = if self
      .phys_extent_li
      .iter()
      .any(|extent| extent.contains(cursor))
    {
      cursor
    } else {
      self
        .phys_extent_li
        .iter()
        .filter(|extent| !extent.is_empty() && extent.start_phys_id >= cursor)
        .map(|extent| extent.start_phys_id)
        .min()?
    };
    let next = id.checked_add(1)?;
    self.phys_alloc_cursor = next;
    Some(id)
  }

  /// Appends one newly reserved physical extent without permitting overlap.
  ///
  /// An existing usable extent at or above `phys_alloc_cursor` keeps its
  /// cursor untouched so a concurrent retry appending a spare extent never
  /// strands identifiers inside the active extent.
  pub fn append_phys_extent(&mut self, extent: PhysExtent) -> bool {
    if extent.is_empty() || extent.start_phys_id < FIRST_USER_PHYS_TABLE_ID {
      return false;
    }
    if self.phys_extent_li.iter().any(|existing| {
      extent.start_phys_id < existing.end_phys_id
        && existing.start_phys_id < extent.end_phys_id
    }) {
      return false;
    }
    let has_usable = self
      .phys_extent_li
      .iter()
      .any(|existing| !existing.is_empty() && existing.end_phys_id > self.phys_alloc_cursor);
    self.phys_extent_li.push(extent);
    if !has_usable && self.phys_alloc_cursor < extent.start_phys_id {
      self.phys_alloc_cursor = extent.start_phys_id;
    }
    true
  }

  /// Encodes the descriptor.
  pub fn encode(&self) -> Result<Vec<u8>> {
    codec::encode_database(self)
  }

  /// Decodes the descriptor.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    codec::decode_database(raw)
  }
}

/// Org policy a database descriptor must stay within.
///
/// The org row lives outside the catalog (`SYS_ORG`), so the catalog cannot
/// read or lock it. Callers pass the resolved policy explicitly, which also
/// keeps the catalog free of a second org source of truth.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct OrgPolicy {
  /// Hard upper bounds resolved against database, role and session policy.
  pub timeout_ceiling: TimeoutCeiling,
  /// Connection cap of this org; zero means unlimited.
  pub max_conn: u32,
}

impl OrgPolicy {
  /// Builds one org policy.
  #[inline]
  pub const fn new(timeout_ceiling: TimeoutCeiling, max_conn: u32) -> Self {
    Self {
      timeout_ceiling,
      max_conn,
    }
  }
}
