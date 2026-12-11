//! In-memory PostgreSQL object ACLs, default privileges, and startup role defaults.

use anydb_base::{DatabaseId, RoleId, SchemaId, TableId, TenantId};
use anydb_kv::KvClient;
use hipstr::LocalHipStr;
use ihash::{HashMap, HashSet};

use super::EngineCtx;

/// Sentinel grantee identifier representing the built-in `PUBLIC` pseudo-role.
pub(crate) const PUBLIC_ROLE_ID: RoleId = RoleId::new(0);

/// Table/relation privilege bits.
pub(crate) const PRIV_SELECT: u16 = 1 << 0;
pub(crate) const PRIV_INSERT: u16 = 1 << 1;
pub(crate) const PRIV_UPDATE: u16 = 1 << 2;
pub(crate) const PRIV_DELETE: u16 = 1 << 3;
pub(crate) const PRIV_TRUNCATE: u16 = 1 << 4;
pub(crate) const PRIV_REFERENCES: u16 = 1 << 5;
pub(crate) const PRIV_TRIGGER: u16 = 1 << 6;
pub(crate) const PRIV_ALL_TABLE: u16 = 0x7F;

/// One grantee privilege bitmap of a persisted table ACL record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TableAclGrant {
  pub role_id: RoleId,
  pub bits: u16,
}

/// Persisted table ACL record loaded from `SYS_META_EXT`.
///
/// Every grantee of one table lives in a single record addressed by the table
/// identifier, so dropping the table removes its whole ACL with one key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TableAclPayload {
  pub table_id: TableId,
  pub grant_li: Vec<TableAclGrant>,
}

impl TableAclPayload {
  /// Builds one single-grantee update record.
  pub(crate) fn single(table_id: TableId, role_id: RoleId, bits: u16) -> Self {
    Self {
      table_id,
      grant_li: vec![TableAclGrant { role_id, bits }],
    }
  }
}

/// Persisted `ALTER DEFAULT PRIVILEGES` record loaded from `SYS_META_EXT`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DefaultAclPayload {
  pub owner_id: RoleId,
  pub schema_id: SchemaId,
  pub obj_kind: u8,
  pub grantee_id: RoleId,
  pub bits: u16,
}

/// Persisted `ALTER ROLE <role> SET role = <target>` record loaded from `SYS_META_EXT`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RoleDefaultPayload {
  pub role_id: RoleId,
  pub db_id: Option<DatabaseId>,
  pub target_role_id: RoleId,
  pub target_name: String,
}

/// Decoded ACL snapshot entries assembled during catalog reload.
#[derive(Debug, Default)]
pub(crate) struct LoadedAclState {
  pub strict_db_li: Vec<(TenantId, DatabaseId)>,
  pub table_acl_li: Vec<(TenantId, DatabaseId, TableAclPayload)>,
  pub default_acl_li: Vec<(TenantId, DatabaseId, DefaultAclPayload)>,
  pub role_default_li: Vec<(TenantId, RoleDefaultPayload)>,
}

type TableAclMap = HashMap<(TenantId, DatabaseId, TableId, RoleId), u16>;
type DefaultAclMap = HashMap<(TenantId, DatabaseId, RoleId, SchemaId, u8, RoleId), u16>;
type RoleDefaultMap =
  HashMap<(TenantId, RoleId, Option<DatabaseId>), (RoleId, LocalHipStr<'static>)>;

/// Per-core ACL, default-privilege, and default-role table.
#[derive(Debug, Default)]
pub struct PgAclState {
  strict_db_set: HashSet<(TenantId, DatabaseId)>,
  table_acl: TableAclMap,
  default_acl: DefaultAclMap,
  role_default_role: RoleDefaultMap,
}

impl PgAclState {
  /// Returns whether explicit ACL enforcement is active for `(tenant_id, db_id)`.
  pub(crate) fn is_db_acl_strict(&self, tenant_id: TenantId, db_id: DatabaseId) -> bool {
    self.strict_db_set.contains(&(tenant_id, db_id))
  }

  /// Enables strict table ACL enforcement for `(tenant_id, db_id)`.
  pub(crate) fn mark_db_strict(&mut self, tenant_id: TenantId, db_id: DatabaseId) {
    self.strict_db_set.insert((tenant_id, db_id));
  }

  /// Grants `bits` on `table_id` to `role_id` and returns the updated bitmask.
  pub(crate) fn grant_table_priv(
    &mut self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    table_id: TableId,
    role_id: RoleId,
    bits: u16,
  ) -> u16 {
    let entry = self
      .table_acl
      .entry((tenant_id, db_id, table_id, role_id))
      .or_insert(0);
    *entry |= bits;
    *entry
  }

  /// Revokes `bits` on `table_id` from `role_id` and returns the remaining bitmask.
  pub(crate) fn revoke_table_priv(
    &mut self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    table_id: TableId,
    role_id: RoleId,
    bits: u16,
  ) -> u16 {
    let key = (tenant_id, db_id, table_id, role_id);
    let Some(entry) = self.table_acl.get_mut(&key) else {
      return 0;
    };
    *entry &= !bits;
    let remaining = *entry;
    if remaining == 0 {
      self.table_acl.remove(&key);
    }
    remaining
  }

  /// Returns all privilege bits granted on `table_id` to `role_id`.
  pub(crate) fn table_priv_bits(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    table_id: TableId,
    role_id: RoleId,
  ) -> u16 {
    self
      .table_acl
      .get(&(tenant_id, db_id, table_id, role_id))
      .copied()
      .unwrap_or(0)
  }

  /// Returns all `(role_id, bits)` entries for `table_id` inside one database.
  pub(crate) fn table_acl_entry_li(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    table_id: TableId,
  ) -> Vec<(RoleId, u16)> {
    self
      .table_acl
      .iter()
      .filter(|((tid, db, tbl, _), _)| *tid == tenant_id && *db == db_id && *tbl == table_id)
      .map(|((_, _, _, role_id), &bits)| (*role_id, bits))
      .collect()
  }

  /// Drops every ACL entry attached to `table_id`.
  pub(crate) fn drop_table_acl(
    &mut self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    table_id: TableId,
  ) {
    self
      .table_acl
      .retain(|(tid, db, tbl, _), _| !(*tid == tenant_id && *db == db_id && *tbl == table_id));
  }

  /// Returns stored default privilege bits for `(owner_id, schema_id, obj_kind, grantee_id)`.
  pub(crate) fn default_priv_bits(&self, req: DefaultAclKey) -> u16 {
    self
      .default_acl
      .get(&(
        req.tenant_id,
        req.db_id,
        req.owner_id,
        req.schema_id,
        req.obj_kind,
        req.grantee_id,
      ))
      .copied()
      .unwrap_or(0)
  }

  /// Grants default privileges for `(owner_id, schema_id, obj_kind, grantee_id)`.
  pub(crate) fn grant_default_priv(&mut self, req: DefaultAclKey, bits: u16) -> u16 {
    let key = (
      req.tenant_id,
      req.db_id,
      req.owner_id,
      req.schema_id,
      req.obj_kind,
      req.grantee_id,
    );
    let entry = self.default_acl.entry(key).or_insert(0);
    *entry |= bits;
    *entry
  }

  /// Revokes default privileges for `(owner_id, schema_id, obj_kind, grantee_id)`.
  pub(crate) fn revoke_default_priv(&mut self, req: DefaultAclKey, bits: u16) -> u16 {
    let key = (
      req.tenant_id,
      req.db_id,
      req.owner_id,
      req.schema_id,
      req.obj_kind,
      req.grantee_id,
    );
    let Some(entry) = self.default_acl.get_mut(&key) else {
      return 0;
    };
    *entry &= !bits;
    let remaining = *entry;
    if remaining == 0 {
      self.default_acl.remove(&key);
    }
    remaining
  }

  /// Returns matching default table `(grantee_id, bits)` entries for newly created tables.
  pub(crate) fn matching_default_table_grantee_li(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    owner_id: RoleId,
    schema_id: SchemaId,
  ) -> Vec<(RoleId, u16)> {
    self
      .default_acl
      .iter()
      .filter(|((tid, db, owner, schema, kind, _), bits)| {
        *tid == tenant_id
          && *db == db_id
          && *owner == owner_id
          && *schema == schema_id
          && *kind == 0
          && **bits != 0
      })
      .map(|((_, _, _, _, _, grantee), bits)| (*grantee, *bits))
      .collect()
  }

  /// Returns every default ACL entry configured inside `db_id`.
  pub(crate) fn default_acl_entry_li(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
  ) -> Vec<DefaultAclPayload> {
    self
      .default_acl
      .iter()
      .filter(|((tid, db, ..), bits)| *tid == tenant_id && *db == db_id && **bits != 0)
      .map(
        |((_, _, owner_id, schema_id, obj_kind, grantee_id), bits)| DefaultAclPayload {
          owner_id: *owner_id,
          schema_id: *schema_id,
          obj_kind: *obj_kind,
          grantee_id: *grantee_id,
          bits: *bits,
        },
      )
      .collect()
  }

  /// Sets the persisted startup `SET role` target of `role_id`.
  pub(crate) fn set_role_default_role(
    &mut self,
    tenant_id: TenantId,
    role_id: RoleId,
    db_id: Option<DatabaseId>,
    target_role_id: RoleId,
    target_name: impl Into<LocalHipStr<'static>>,
  ) {
    self.role_default_role.insert(
      (tenant_id, role_id, db_id),
      (target_role_id, target_name.into()),
    );
  }

  /// Clears the persisted startup `SET role` target of `role_id`.
  pub(crate) fn clear_role_default_role(
    &mut self,
    tenant_id: TenantId,
    role_id: RoleId,
    db_id: Option<DatabaseId>,
  ) {
    self.role_default_role.remove(&(tenant_id, role_id, db_id));
  }

  /// Returns the persisted startup `SET role` target of `role_id` in `db_id`.
  pub(crate) fn role_default_role(
    &self,
    tenant_id: TenantId,
    role_id: RoleId,
    db_id: DatabaseId,
  ) -> Option<(RoleId, LocalHipStr<'static>)> {
    self
      .role_default_role
      .get(&(tenant_id, role_id, Some(db_id)))
      .or_else(|| self.role_default_role.get(&(tenant_id, role_id, None)))
      .map(|(id, name)| (*id, name.clone()))
  }

  /// Drops all ACL and default-privilege entries belonging to one database.
  pub(crate) fn clear_db(&mut self, tenant_id: TenantId, db_id: DatabaseId) {
    self.strict_db_set.remove(&(tenant_id, db_id));
    self
      .table_acl
      .retain(|(tid, db, ..), _| !(*tid == tenant_id && *db == db_id));
    self
      .default_acl
      .retain(|(tid, db, ..), _| !(*tid == tenant_id && *db == db_id));
    self
      .role_default_role
      .retain(|(tid, _, scope_db), _| !(*tid == tenant_id && *scope_db == Some(db_id)));
  }

  /// Replaces one database's ACL state from a scoped lazy load.
  ///
  /// Tenant-wide startup role defaults are only merged, never cleared, so a
  /// reload of another database cannot erase `ALTER ROLE ... SET role`.
  pub(crate) fn apply_db_loaded(
    &mut self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    loaded: &LoadedAclState,
  ) {
    self.strict_db_set.remove(&(tenant_id, db_id));
    self
      .table_acl
      .retain(|(tid, db, ..), _| !(*tid == tenant_id && *db == db_id));
    self
      .default_acl
      .retain(|(tid, db, ..), _| !(*tid == tenant_id && *db == db_id));
    if loaded.strict_db_li.contains(&(tenant_id, db_id)) {
      self.strict_db_set.insert((tenant_id, db_id));
    }
    for (tid, db, item) in &loaded.table_acl_li {
      if *tid == tenant_id && *db == db_id {
        for grant in &item.grant_li {
          if grant.bits != 0 {
            self
              .table_acl
              .insert((*tid, *db, item.table_id, grant.role_id), grant.bits);
          }
        }
      }
    }
    for (tid, db, item) in &loaded.default_acl_li {
      if *tid == tenant_id && *db == db_id && item.bits != 0 {
        self.default_acl.insert(
          (
            *tid,
            *db,
            item.owner_id,
            item.schema_id,
            item.obj_kind,
            item.grantee_id,
          ),
          item.bits,
        );
      }
    }
    // A database-scoped startup role is authoritative for this reload: drop
    // every previous `Some(db_id)` entry so a removed `SET role` no longer
    // survives. Tenant-wide entries stay merged because another database's
    // reload must not erase `ALTER ROLE ... SET role`.
    self
      .role_default_role
      .retain(|(tid, _, scope_db), _| !(*tid == tenant_id && *scope_db == Some(db_id)));
    for (tid, item) in &loaded.role_default_li {
      self.role_default_role.insert(
        (*tid, item.role_id, item.db_id),
        (
          item.target_role_id,
          LocalHipStr::from(item.target_name.clone()),
        ),
      );
    }
  }
}

impl<B: KvClient> EngineCtx<B> {
  /// Whether explicit table ACL enforcement is active for one database.
  #[doc(hidden)]
  #[inline]
  pub fn db_acl_strict(&self, tenant_id: TenantId, db_id: DatabaseId) -> bool {
    self.acl.borrow().is_db_acl_strict(tenant_id, db_id)
  }

  /// Startup `SET role` target of one role scoped to `db_id`, if any.
  #[doc(hidden)]
  pub fn db_role_default_role(
    &self,
    tenant_id: TenantId,
    role_id: RoleId,
    db_id: DatabaseId,
  ) -> Option<(RoleId, String)> {
    self
      .acl
      .borrow()
      .role_default_role(tenant_id, role_id, db_id)
      .map(|(id, name)| (id, name.to_string()))
  }
}

/// Key identifying one `ALTER DEFAULT PRIVILEGES` entry.
#[derive(Debug, Clone, Copy)]
pub(crate) struct DefaultAclKey {
  pub tenant_id: TenantId,
  pub db_id: DatabaseId,
  pub owner_id: RoleId,
  pub schema_id: SchemaId,
  pub obj_kind: u8,
  pub grantee_id: RoleId,
}
