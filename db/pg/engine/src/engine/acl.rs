//! In-memory PostgreSQL object ACLs, object owners, default privileges, and startup role defaults.

use anydb_base::{DatabaseId, RoleId, SchemaId, TableId, TenantId};
use anydb_kv::KvClient;
use hipstr::LocalHipStr;
use ihash::{HashMap, HashSet};

use super::{EngineCtx, acl_types::*};

/// `(tenant, db, table, grantee, grantor) -> (bits, grant_option_bits)`.
type TableAclMap = HashMap<(TenantId, DatabaseId, TableId, RoleId, RoleId), (u16, u16)>;
/// `(tenant, db, kind, obj_id, grantee, grantor) -> (bits, grant_option_bits)`.
type ObjAclMap = HashMap<(TenantId, DatabaseId, ObjAclKind, u64, RoleId, RoleId), (u16, u16)>;
type ObjAclExplicitSet = HashSet<(TenantId, DatabaseId, ObjAclKind, u64)>;
type ObjOwnerMap = HashMap<(TenantId, DatabaseId, ObjAclKind, u64), RoleId>;
type DefaultAclMap = HashMap<(TenantId, DatabaseId, RoleId, SchemaId, u8, RoleId), u16>;
type RoleDefaultMap =
  HashMap<(TenantId, RoleId, Option<DatabaseId>), (RoleId, LocalHipStr<'static>)>;
type RoleDefaultGenMap = HashMap<TenantId, u64>;

/// Per-core ACL, object-owner, default-privilege, and default-role table.
#[derive(Debug, Default)]
pub struct PgAclState {
  strict_db_set: HashSet<(TenantId, DatabaseId)>,
  table_acl: TableAclMap,
  obj_acl: ObjAclMap,
  obj_acl_explicit: ObjAclExplicitSet,
  obj_owner: ObjOwnerMap,
  default_acl: DefaultAclMap,
  role_default_role: RoleDefaultMap,
  role_default_gen: RoleDefaultGenMap,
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

  /// Replaces the full grant list for `table_id`.
  pub(crate) fn set_table_acl(
    &mut self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    table_id: TableId,
    grant_li: &[TableAclGrant],
  ) {
    self.drop_table_acl(tenant_id, db_id, table_id);
    for grant in grant_li {
      if grant.bits != 0 {
        self.table_acl.insert(
          (tenant_id, db_id, table_id, grant.role_id, grant.grantor),
          (grant.bits, grant.grant_option_bits & grant.bits),
        );
      }
    }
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
      .iter()
      .filter(|((tid, db, tbl, grantee, _), _)| {
        *tid == tenant_id && *db == db_id && *tbl == table_id && *grantee == role_id
      })
      .fold(0_u16, |acc, (_, (bits, _))| acc | *bits)
  }

  /// Returns all grant-option bits granted on `table_id` to `role_id`.
  pub(crate) fn table_grant_option_bits(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    table_id: TableId,
    role_id: RoleId,
  ) -> u16 {
    self
      .table_acl
      .iter()
      .filter(|((tid, db, tbl, grantee, _), _)| {
        *tid == tenant_id && *db == db_id && *tbl == table_id && *grantee == role_id
      })
      .fold(0_u16, |acc, (_, (_, opt))| acc | *opt)
  }

  /// Returns aggregated `(role_id, bits)` entries for `table_id` inside one database.
  pub(crate) fn table_acl_entry_li(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    table_id: TableId,
  ) -> Vec<(RoleId, u16)> {
    let mut out: Vec<(RoleId, u16)> = Vec::new();
    for ((tid, db, tbl, role_id, _), (bits, _)) in &self.table_acl {
      if *tid == tenant_id && *db == db_id && *tbl == table_id && *bits != 0 {
        match out.iter_mut().find(|(id, _)| *id == *role_id) {
          Some((_, cur)) => *cur |= *bits,
          None => out.push((*role_id, *bits)),
        }
      }
    }
    out
  }

  /// Returns every full `(grantee, bits, grant_option_bits, grantor)` grant of `table_id`.
  pub(crate) fn table_acl_grant_li(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    table_id: TableId,
  ) -> Vec<TableAclGrant> {
    self
      .table_acl
      .iter()
      .filter(|((tid, db, tbl, ..), (bits, _))| {
        *tid == tenant_id && *db == db_id && *tbl == table_id && *bits != 0
      })
      .map(
        |((_, _, _, role_id, grantor), &(bits, grant_option_bits))| TableAclGrant {
          role_id: *role_id,
          bits,
          grant_option_bits,
          grantor: *grantor,
        },
      )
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
      .retain(|(tid, db, tbl, ..), _| !(*tid == tenant_id && *db == db_id && *tbl == table_id));
  }

  /// Replaces the full grant list for non-table object `target`.
  pub(crate) fn set_obj_acl(
    &mut self,
    target: ObjAclTarget,
    grant_li: &[TableAclGrant],
    explicit: bool,
  ) {
    let ObjAclTarget {
      tenant_id,
      db_id,
      kind,
      obj_id,
    } = target;
    self.drop_obj_acl(tenant_id, db_id, kind, obj_id);
    if explicit || !grant_li.is_empty() {
      self
        .obj_acl_explicit
        .insert((tenant_id, db_id, kind, obj_id));
    }
    for grant in grant_li {
      if grant.bits != 0 {
        self.obj_acl.insert(
          (tenant_id, db_id, kind, obj_id, grant.role_id, grant.grantor),
          (grant.bits, grant.grant_option_bits & grant.bits),
        );
      }
    }
  }

  /// Drops all ACL entries and explicit markers of `(kind, obj_id)`.
  pub(crate) fn drop_obj_acl(
    &mut self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    kind: ObjAclKind,
    obj_id: u64,
  ) {
    self
      .obj_acl_explicit
      .remove(&(tenant_id, db_id, kind, obj_id));
    self.obj_acl.retain(|(tid, db, k, oid, ..), _| {
      !(*tid == tenant_id && *db == db_id && *k == kind && *oid == obj_id)
    });
  }

  /// Whether an explicit ACL record exists for `(kind, obj_id)`.
  pub(crate) fn has_obj_acl(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    kind: ObjAclKind,
    obj_id: u64,
  ) -> bool {
    self
      .obj_acl_explicit
      .contains(&(tenant_id, db_id, kind, obj_id))
  }

  /// Returns granted bits for `role_id` on non-table object `(kind, obj_id)`.
  pub(crate) fn obj_priv_bits(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    kind: ObjAclKind,
    obj_id: u64,
    role_id: RoleId,
  ) -> u16 {
    self
      .obj_acl
      .iter()
      .filter(|((tid, db, k, oid, grantee, _), _)| {
        *tid == tenant_id && *db == db_id && *k == kind && *oid == obj_id && *grantee == role_id
      })
      .fold(0_u16, |acc, (_, (bits, _))| acc | *bits)
  }

  /// Returns grant-option bits for `role_id` on non-table object `(kind, obj_id)`.
  pub(crate) fn obj_grant_option_bits(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    kind: ObjAclKind,
    obj_id: u64,
    role_id: RoleId,
  ) -> u16 {
    self
      .obj_acl
      .iter()
      .filter(|((tid, db, k, oid, grantee, _), _)| {
        *tid == tenant_id && *db == db_id && *k == kind && *oid == obj_id && *grantee == role_id
      })
      .fold(0_u16, |acc, (_, (_, opt))| acc | *opt)
  }

  /// Returns every full grant of non-table object `(kind, obj_id)`.
  pub(crate) fn obj_acl_grant_li(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    kind: ObjAclKind,
    obj_id: u64,
  ) -> Vec<TableAclGrant> {
    self
      .obj_acl
      .iter()
      .filter(|((tid, db, k, oid, ..), (bits, _))| {
        *tid == tenant_id && *db == db_id && *k == kind && *oid == obj_id && *bits != 0
      })
      .map(
        |((_, _, _, _, role_id, grantor), &(bits, grant_option_bits))| TableAclGrant {
          role_id: *role_id,
          bits,
          grant_option_bits,
          grantor: *grantor,
        },
      )
      .collect()
  }

  /// Returns every non-table object ACL payload of one database (excluding `Database` entries).
  pub(crate) fn db_obj_acl_li(&self, tenant_id: TenantId, db_id: DatabaseId) -> Vec<ObjAclPayload> {
    let mut grouped: HashMap<(ObjAclKind, u64), Vec<TableAclGrant>> = HashMap::default();
    for &(tid, db, kind, obj_id) in &self.obj_acl_explicit {
      if tid == tenant_id && db == db_id && kind != ObjAclKind::Database {
        grouped.entry((kind, obj_id)).or_default();
      }
    }
    for ((tid, db, kind, obj_id, role_id, grantor), &(bits, grant_option_bits)) in &self.obj_acl {
      if *tid == tenant_id && *db == db_id && *kind != ObjAclKind::Database && bits != 0 {
        grouped
          .entry((*kind, *obj_id))
          .or_default()
          .push(TableAclGrant {
            role_id: *role_id,
            bits,
            grant_option_bits,
            grantor: *grantor,
          });
      }
    }
    grouped
      .into_iter()
      .map(|((kind, obj_id), grant_li)| ObjAclPayload {
        kind,
        obj_id,
        grant_li,
      })
      .collect()
  }

  /// Records the owner of non-table object `(kind, obj_id)`.
  pub(crate) fn set_obj_owner(
    &mut self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    kind: ObjAclKind,
    obj_id: u64,
    owner: RoleId,
  ) {
    self
      .obj_owner
      .insert((tenant_id, db_id, kind, obj_id), owner);
  }

  /// Drops the explicit owner of non-table object `(kind, obj_id)`.
  pub(crate) fn drop_obj_owner(
    &mut self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    kind: ObjAclKind,
    obj_id: u64,
  ) {
    self.obj_owner.remove(&(tenant_id, db_id, kind, obj_id));
  }

  /// Returns the explicit owner of non-table object `(kind, obj_id)`, if recorded.
  pub(crate) fn obj_owner(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    kind: ObjAclKind,
    obj_id: u64,
  ) -> Option<RoleId> {
    self
      .obj_owner
      .get(&(tenant_id, db_id, kind, obj_id))
      .copied()
  }

  /// Returns every explicit object owner recorded in `db_id`.
  pub(crate) fn db_obj_owner_li(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
  ) -> Vec<ObjOwnerPayload> {
    self
      .obj_owner
      .iter()
      .filter(|((tid, db, ..), _)| *tid == tenant_id && *db == db_id)
      .map(|((_, _, kind, obj_id), &owner_role_id)| ObjOwnerPayload {
        kind: *kind,
        obj_id: *obj_id,
        owner_role_id,
      })
      .collect()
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

  /// Returns matching default `(grantee_id, bits)` entries for `obj_kind` (`0` = table, `1` = seq).
  pub(crate) fn matching_default_grantee_li(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    owner_id: RoleId,
    schema_id: SchemaId,
    obj_kind: u8,
  ) -> Vec<(RoleId, u16)> {
    self
      .default_acl
      .iter()
      .filter(|((tid, db, owner, schema, kind, _), bits)| {
        *tid == tenant_id
          && *db == db_id
          && *owner == owner_id
          && *schema == schema_id
          && *kind == obj_kind
          && **bits != 0
      })
      .map(|((_, _, _, _, _, grantee), bits)| (*grantee, *bits))
      .collect()
  }

  /// Returns matching default table `(grantee_id, bits)` entries for newly created tables.
  pub(crate) fn matching_default_table_grantee_li(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    owner_id: RoleId,
    schema_id: SchemaId,
  ) -> Vec<(RoleId, u16)> {
    self.matching_default_grantee_li(tenant_id, db_id, owner_id, schema_id, 0)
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

  /// Advances the local startup-role generation of `tenant_id`.
  fn bump_role_default_gen(&mut self, tenant_id: TenantId) {
    let epoch = self.role_default_gen.entry(tenant_id).or_default();
    *epoch = epoch.saturating_add(1);
  }

  /// Current local startup-role generation of `tenant_id`.
  pub(crate) fn role_default_gen(&self, tenant_id: TenantId) -> u64 {
    self.role_default_gen.get(&tenant_id).copied().unwrap_or(0)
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
    self.bump_role_default_gen(tenant_id);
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
    self.bump_role_default_gen(tenant_id);
    self.role_default_role.remove(&(tenant_id, role_id, db_id));
  }

  /// Synchronizes one startup `SET role` entry loaded from storage without
  /// bumping the local DDL mutation generation.
  pub(crate) fn sync_role_default_role(
    &mut self,
    tenant_id: TenantId,
    role_id: RoleId,
    db_id: Option<DatabaseId>,
    target: Option<(RoleId, LocalHipStr<'static>)>,
  ) {
    match target {
      Some(val) => {
        self.role_default_role.insert((tenant_id, role_id, db_id), val);
      }
      None => {
        self.role_default_role.remove(&(tenant_id, role_id, db_id));
      }
    }
  }

  /// Drops every cached startup `SET role` entry of `tenant_id`.
  pub(crate) fn clear_tenant_role_default(&mut self, tenant_id: TenantId) {
    self.bump_role_default_gen(tenant_id);
    self.role_default_role.retain(|(tid, ..), _| *tid != tenant_id);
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
      .obj_acl
      .retain(|(tid, db, ..), _| !(*tid == tenant_id && *db == db_id));
    self
      .obj_acl_explicit
      .retain(|(tid, db, ..)| !(*tid == tenant_id && *db == db_id));
    self
      .obj_owner
      .retain(|(tid, db, ..), _| !(*tid == tenant_id && *db == db_id));
    self
      .default_acl
      .retain(|(tid, db, ..), _| !(*tid == tenant_id && *db == db_id));
    self
      .role_default_role
      .retain(|(tid, _, scope_db), _| !(*tid == tenant_id && *scope_db == Some(db_id)));
    self.bump_role_default_gen(tenant_id);
  }

  /// Replaces one database's ACL state from a scoped lazy load.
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
    self.obj_acl.retain(|(tid, db, kind, ..), _| {
      !(*tid == tenant_id && *db == db_id && *kind != ObjAclKind::Database)
    });
    self.obj_acl_explicit.retain(|(tid, db, kind, _)| {
      !(*tid == tenant_id && *db == db_id && *kind != ObjAclKind::Database)
    });
    self
      .obj_owner
      .retain(|(tid, db, ..), _| !(*tid == tenant_id && *db == db_id));
    self
      .default_acl
      .retain(|(tid, db, ..), _| !(*tid == tenant_id && *db == db_id));
    if loaded.strict_db_li.contains(&(tenant_id, db_id)) {
      self.strict_db_set.insert((tenant_id, db_id));
    }
    for (tid, db, item) in &loaded.table_acl_li {
      if *tid == tenant_id && *db == db_id {
        self.set_table_acl(*tid, *db, item.table_id, &item.grant_li);
      }
    }
    let has_tenant_db_acl = loaded
      .obj_acl_li
      .iter()
      .any(|(_, _, item)| item.kind == ObjAclKind::Database);
    if has_tenant_db_acl {
      self
        .obj_acl
        .retain(|(tid, _, kind, ..), _| !(*tid == tenant_id && *kind == ObjAclKind::Database));
      self
        .obj_acl_explicit
        .retain(|(tid, _, kind, _)| !(*tid == tenant_id && *kind == ObjAclKind::Database));
    }
    for (tid, db, item) in &loaded.obj_acl_li {
      if *tid == tenant_id && (item.kind == ObjAclKind::Database || *db == db_id) {
        let scope_db = if item.kind == ObjAclKind::Database {
          DatabaseId::new(item.obj_id)
        } else {
          *db
        };
        self.set_obj_acl(
          ObjAclTarget {
            tenant_id: *tid,
            db_id: scope_db,
            kind: item.kind,
            obj_id: item.obj_id,
          },
          &item.grant_li,
          true,
        );
      }
    }
    for (tid, db, item) in &loaded.obj_owner_li {
      if *tid == tenant_id && *db == db_id {
        self.set_obj_owner(*tid, *db, item.kind, item.obj_id, item.owner_role_id);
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
    self
      .role_default_role
      .retain(|(tid, ..), _| *tid != tenant_id);
    self.bump_role_default_gen(tenant_id);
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
    self.catalog.acl.borrow().is_db_acl_strict(tenant_id, db_id)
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
      .catalog
      .acl
      .borrow()
      .role_default_role(tenant_id, role_id, db_id)
      .map(|(id, name)| (id, name.to_string()))
  }
}
