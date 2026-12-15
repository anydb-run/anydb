//! Owned listener catalog snapshot and the tenant-filtered view over it.

use core::{cell::Cell, fmt};
use std::rc::Rc;

use anydb_base::BoundedLru;

use super::*;

/// Maximum number of tenants one listener keeps resident.
pub const RESIDENT_TENANT_CAP: usize = 64;

/// Maximum number of cached table and database point lookups.
pub const LOOKUP_ENTRY_CAP: usize = 512;

/// Hashed name key of one scoped point lookup.
///
/// The key stays `Copy` so a hit costs no allocation. A hash collision is
/// resolved by verifying the stored row before it is returned; a mismatch
/// falls back to the linear scan and refreshes the entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct NameHashKey {
  scope: u64,
  hash: u64,
}

impl NameHashKey {
  #[inline]
  fn new(scope: u64, name: &str) -> Self {
    Self {
      scope,
      hash: ihash::hash64(name.as_bytes()),
    }
  }
}

/// Bounded LRU point lookups over the resident directory rows.
struct Lookup {
  db_by_id: BoundedLru<DatabaseId, u32>,
  db_by_name: BoundedLru<NameHashKey, u32>,
  table_by_id: BoundedLru<TableId, u32>,
  table_by_name: BoundedLru<NameHashKey, u32>,
}

impl Lookup {
  fn new(cap: usize) -> Self {
    Self {
      db_by_id: BoundedLru::with_capacity_clamped(cap),
      db_by_name: BoundedLru::with_capacity_clamped(cap),
      table_by_id: BoundedLru::with_capacity_clamped(cap),
      table_by_name: BoundedLru::with_capacity_clamped(cap),
    }
  }

  fn clear(&self) {
    self.db_by_id.clear();
    self.db_by_name.clear();
    self.table_by_id.clear();
    self.table_by_name.clear();
  }
}

impl Default for Lookup {
  fn default() -> Self {
    Self::new(LOOKUP_ENTRY_CAP)
  }
}

impl Clone for Lookup {
  /// A detached copy starts empty; a shared cache is rebuilt on first use so a
  /// mutated directory never serves a stale index from a sibling snapshot.
  fn clone(&self) -> Self {
    Self::default()
  }
}

impl fmt::Debug for Lookup {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("Lookup")
      .field("db_by_id", &self.db_by_id.len())
      .field("db_by_name", &self.db_by_name.len())
      .field("table_by_id", &self.table_by_id.len())
      .field("table_by_name", &self.table_by_name.len())
      .finish()
  }
}

/// Owned catalog snapshot served to the shared binder.
#[derive(Debug, Default, Clone)]
pub struct Directory {
  /// Databases of the resident tenants.
  pub(super) db_li: Rc<Vec<(TenantId, DatabaseMeta)>>,
  /// One schema per resident database.
  pub(super) schema_li: Rc<Vec<SchemaMeta>>,
  /// Tables of the resident databases.
  pub(super) table_li: Rc<Vec<TableSnapshot>>,
  /// `AUTO_INCREMENT` column of every resident table.
  pub(super) auto_li: Rc<Vec<(TableId, ColId)>>,
  /// Views of the resident databases and their `CREATE VIEW` text.
  pub(super) view_li: Rc<Vec<(ViewMeta, String)>>,
  /// Resident tenants, least recently touched first.
  tenant_li: Vec<TenantId>,
  /// Bounded point lookups over the resident rows, shared with clones.
  lookup: Rc<Lookup>,
  /// Table descriptor resolves served to statements, shared with clones.
  open_table: Rc<Cell<u64>>,
  /// Table lock requests granted without waiting, shared with clones.
  lock_immediate: Rc<Cell<u64>>,
  /// Engine-wide `lower_case_table_names` mode used for database names.
  lower_case_table_names: u8,
}

impl Directory {
  /// Databases of every tenant served by this listener.
  #[must_use]
  pub fn database_li(&self) -> &[(TenantId, DatabaseMeta)] {
    self.db_li.as_slice()
  }

  /// Mutable database rows used while one tenant reloads.
  pub(super) fn db_li_mut(&mut self) -> &mut Vec<(TenantId, DatabaseMeta)> {
    self.invalidate_lookup();
    Rc::make_mut(&mut self.db_li)
  }

  /// Mutable table rows used while one namespace reloads.
  pub(super) fn table_li_mut(&mut self) -> &mut Vec<TableSnapshot> {
    self.invalidate_lookup();
    Rc::make_mut(&mut self.table_li)
  }

  /// Mutable auto-increment columns paired with the table rows.
  pub(super) fn auto_li_mut(&mut self) -> &mut Vec<(TableId, ColId)> {
    Rc::make_mut(&mut self.auto_li)
  }

  /// Mutable view rows used while one database reloads.
  pub(super) fn view_li_mut(&mut self) -> &mut Vec<(ViewMeta, String)> {
    Rc::make_mut(&mut self.view_li)
  }

  /// Number of tenants currently resident in this listener.
  #[must_use]
  pub fn resident_tenant_cnt(&self) -> usize {
    self.tenant_li.len()
  }

  /// Number of point lookups currently cached at one level.
  #[must_use]
  pub fn table_cache_len(&self) -> usize {
    self
      .lookup
      .table_by_id
      .len()
      .max(self.lookup.table_by_name.len())
  }

  /// Capacity of each point-lookup level.
  #[must_use]
  pub fn table_cache_capacity(&self) -> usize {
    self.lookup.table_by_id.capacity()
  }

  /// Drops every cached point lookup after a row moved or changed.
  fn invalidate_lookup(&mut self) {
    Rc::make_mut(&mut self.lookup).clear();
  }

  /// Marks one tenant resident, evicting the least recently touched one when
  /// the resident bound is reached.
  pub(super) fn touch_tenant(&mut self, tenant_id: TenantId) {
    if let Some(index) = self.tenant_li.iter().position(|id| *id == tenant_id) {
      self.tenant_li.remove(index);
    } else if self.tenant_li.len() >= RESIDENT_TENANT_CAP {
      let oldest = self.tenant_li.remove(0);
      self.evict_tenant(oldest);
    }
    self.tenant_li.push(tenant_id);
  }

  /// Drops every catalog row of one tenant.
  fn evict_tenant(&mut self, tenant_id: TenantId) {
    let db_id_li: Vec<DatabaseId> = self
      .db_li
      .iter()
      .filter(|(tenant, _)| *tenant == tenant_id)
      .map(|(_, meta)| meta.db_id)
      .collect();
    Rc::make_mut(&mut self.db_li).retain(|(tenant, _)| *tenant != tenant_id);
    for db_id in db_id_li {
      self.remove_db(db_id);
    }
  }

  /// Tables of every database.
  #[must_use]
  pub fn table_snapshot_li(&self) -> &[TableSnapshot] {
    self.table_li.as_slice()
  }

  /// Sets the `lower_case_table_names` normalization mode for database lookups.
  pub(crate) fn set_lower_case_table_names(&mut self, mode: u8) {
    if self.lower_case_table_names != mode {
      self.lower_case_table_names = mode;
      self.invalidate_lookup();
    }
  }

  /// Looks up one database of `tenant_id` by name.
  pub fn database(&self, tenant_id: TenantId, name: &str) -> Option<&DatabaseMeta> {
    let normalized = normalize_db_name_with_mode(name, self.lower_case_table_names);
    let key = NameHashKey::new(tenant_id.get(), normalized.as_ref());
    if let Some(index) = self.lookup.db_by_name.get(&key)
      && let Some((tenant, meta)) = self.db_li.get(index as usize)
      && *tenant == tenant_id
      && normalize_db_name_with_mode(meta.name.as_str(), self.lower_case_table_names) == normalized
    {
      return Some(meta);
    }
    let found = self.db_li.iter().position(|(tenant, meta)| {
      *tenant == tenant_id
        && normalize_db_name_with_mode(meta.name.as_str(), self.lower_case_table_names)
          == normalized
    });
    if let Some(index) = found {
      self.lookup.db_by_name.insert(key, index as u32);
      return self.db_li.get(index).map(|(_, meta)| meta);
    }
    None
  }

  /// Looks up one database by identifier.
  pub fn database_by_id(&self, db_id: DatabaseId) -> Option<&DatabaseMeta> {
    if let Some(index) = self.lookup.db_by_id.get(&db_id)
      && let Some((_, meta)) = self.db_li.get(index as usize)
      && meta.db_id == db_id
    {
      return Some(meta);
    }
    let found = self.db_li.iter().position(|(_, meta)| meta.db_id == db_id);
    if let Some(index) = found {
      self.lookup.db_by_id.insert(db_id, index as u32);
      return self.db_li.get(index).map(|(_, meta)| meta);
    }
    None
  }

  /// Looks up one table inside `schema_id` by name.
  ///
  /// Every resolve also counts one immediately granted table lock; a hit
  /// additionally counts one table open. The counters live in `Rc` cells so
  /// statement-bound snapshot clones feed the same server-wide gauge.
  pub fn table(&self, schema_id: SchemaId, name: &str) -> Option<&TableSnapshot> {
    self.lock_immediate.set(self.lock_immediate.get() + 1);
    let key = NameHashKey::new(schema_id.get(), name);
    let cached = self.lookup.table_by_name.get(&key).and_then(|index| {
      let table = self.table_li.get(index as usize)?;
      (table.meta.schema_id == schema_id && table.meta.name.as_str() == name).then_some(index)
    });
    let index = match cached {
      Some(index) => Some(index as usize),
      None => {
        let found = self
          .table_li
          .iter()
          .position(|table| table.meta.schema_id == schema_id && table.meta.name.as_str() == name);
        if let Some(index) = found {
          self.lookup.table_by_name.insert(key, index as u32);
        }
        found
      }
    };
    let found = index.and_then(|index| self.table_li.get(index));
    if found.is_some() {
      self.open_table.set(self.open_table.get() + 1);
    }
    found
  }

  /// Looks up one table by identifier.
  pub fn table_by_id(&self, table_id: TableId) -> Option<&TableSnapshot> {
    self.lock_immediate.set(self.lock_immediate.get() + 1);
    let cached = self.lookup.table_by_id.get(&table_id).and_then(|index| {
      let table = self.table_li.get(index as usize)?;
      (table.meta.table_id == table_id).then_some(index)
    });
    let index = match cached {
      Some(index) => Some(index as usize),
      None => {
        let found = self
          .table_li
          .iter()
          .position(|table| table.meta.table_id == table_id);
        if let Some(index) = found {
          self.lookup.table_by_id.insert(table_id, index as u32);
        }
        found
      }
    };
    let found = index.and_then(|index| self.table_li.get(index));
    if found.is_some() {
      self.open_table.set(self.open_table.get() + 1);
    }
    found
  }

  /// Successful table opens served to statements.
  #[must_use]
  pub fn opened_table_cnt(&self) -> u64 {
    self.open_table.get()
  }

  /// Table lock requests granted without waiting.
  #[must_use]
  pub fn lock_immediate_cnt(&self) -> u64 {
    self.lock_immediate.get()
  }

  /// `AUTO_INCREMENT` column of one table.
  pub fn auto_col(&self, table_id: TableId) -> Option<ColId> {
    self
      .auto_li
      .iter()
      .find(|(table, _)| *table == table_id)
      .map(|(_, col)| *col)
  }

  /// Looks up one view by identifier.
  pub fn view_by_id(&self, view_id: u32) -> Option<(&ViewMeta, &str)> {
    self
      .view_li
      .iter()
      .find(|(view, _)| view.view_id == view_id)
      .map(|(view, raw)| (view, raw.as_str()))
  }

  /// Adds or refreshes one catalog database row and its implicit schema.
  pub(super) fn ingest_database(&mut self, tenant_id: TenantId, meta: DatabaseMeta) {
    self.invalidate_lookup();
    let db_id = meta.db_id;
    let schema_id = SchemaId::new(db_id.get());
    if let Some((_, held)) = Rc::make_mut(&mut self.db_li)
      .iter_mut()
      .find(|(tenant, held)| *tenant == tenant_id && held.db_id == db_id)
    {
      *held = meta.clone();
    } else {
      Rc::make_mut(&mut self.db_li).push((tenant_id, meta.clone()));
    }
    if let Some(schema) = Rc::make_mut(&mut self.schema_li)
      .iter_mut()
      .find(|schema| schema.schema_id == schema_id)
    {
      schema.name = meta.name;
      schema.owner_role_id = meta.owner_role_id;
    } else {
      Rc::make_mut(&mut self.schema_li).push(SchemaMeta {
        schema_id,
        db_id,
        name: meta.name,
        owner_role_id: meta.owner_role_id,
      });
    }
  }

  /// Updates one resident database descriptor after a catalog rename.
  pub(super) fn rename_database(&mut self, tenant_id: TenantId, meta: DatabaseMeta) {
    self.ingest_database(tenant_id, meta);
  }

  /// Adds one catalog table row when absent.
  pub(super) fn ingest_table(&mut self, meta: TableMeta) {
    self.invalidate_lookup();
    if self
      .table_li
      .iter()
      .any(|table| table.meta.table_id == meta.table_id)
    {
      return;
    }
    if let Some(col_id) = meta.identity_col {
      Rc::make_mut(&mut self.auto_li).push((meta.table_id, col_id));
    }
    Rc::make_mut(&mut self.table_li).push(TableSnapshot::from_meta(meta));
  }

  /// Removes every table and view of one database.
  pub(super) fn remove_db(&mut self, db_id: DatabaseId) {
    self.invalidate_lookup();
    Rc::make_mut(&mut self.schema_li).retain(|schema| schema.db_id != db_id);
    Rc::make_mut(&mut self.table_li).retain(|table| table.meta.db_id != db_id);
    let schema_id = SchemaId::new(db_id.get());
    Rc::make_mut(&mut self.view_li).retain(|(view, _)| view.schema_id != schema_id);
    let live_li: Vec<TableId> = self
      .table_li
      .iter()
      .map(|table| table.meta.table_id)
      .collect();
    Rc::make_mut(&mut self.auto_li).retain(|(table_id, _)| live_li.contains(table_id));
  }
}

/// Read-only view filtered to one tenant.
pub struct TenantCatalog<'a> {
  dir: &'a Directory,
  tenant_id: TenantId,
}

impl<'a> TenantCatalog<'a> {
  /// Binds one directory snapshot to a tenant.
  pub const fn new(dir: &'a Directory, tenant_id: TenantId) -> Self {
    Self { dir, tenant_id }
  }
}

impl CatalogView for TenantCatalog<'_> {
  fn database_by_id(&self, db_id: DatabaseId) -> Option<&DatabaseMeta> {
    self.dir.database_by_id(db_id)
  }

  fn database_by_name(&self, name: &str) -> Option<&DatabaseMeta> {
    self.dir.database(self.tenant_id, name)
  }

  fn schema_by_name(&self, db_id: DatabaseId, name: &str) -> Option<&SchemaMeta> {
    self
      .dir
      .schema_li
      .iter()
      .find(|schema| schema.db_id == db_id && schema.name.as_str() == name)
  }

  fn schema_by_id(&self, schema_id: SchemaId) -> Option<&SchemaMeta> {
    self
      .dir
      .schema_li
      .iter()
      .find(|schema| schema.schema_id == schema_id)
  }

  fn table_by_name(&self, schema_id: SchemaId, name: &str) -> Option<&TableSnapshot> {
    self.dir.table(schema_id, name)
  }

  fn table_by_name_fold(&self, schema_id: SchemaId, name: &str) -> Option<&TableSnapshot> {
    self.dir.table_li.iter().find(|table| {
      table.meta.schema_id == schema_id && table.meta.name.as_str().eq_ignore_ascii_case(name)
    })
  }

  fn table_by_id(&self, table_id: TableId) -> Option<&TableSnapshot> {
    self.dir.table_by_id(table_id)
  }

  fn view_by_name(&self, schema_id: SchemaId, name: &str) -> Option<&ViewMeta> {
    self
      .dir
      .view_li
      .iter()
      .find(|(view, _)| view.schema_id == schema_id && view.name.as_str() == name)
      .map(|(view, _)| view)
  }

  fn view_by_name_fold(&self, schema_id: SchemaId, name: &str) -> Option<&ViewMeta> {
    self
      .dir
      .view_li
      .iter()
      .find(|(view, _)| {
        view.schema_id == schema_id && view.name.as_str().eq_ignore_ascii_case(name)
      })
      .map(|(view, _)| view)
  }

  fn sequence_by_name(&self, _schema_id: SchemaId, _name: &str) -> Option<&SequenceMeta> {
    None
  }

  fn enum_by_name(&self, _schema_id: SchemaId, _name: &str) -> Option<&EnumTypeMeta> {
    None
  }

  fn enum_by_oid(&self, _oid: u32) -> Option<&EnumTypeMeta> {
    None
  }

  fn is_role_member(&self, _user: &str, _target_role: &str) -> bool {
    false
  }

  fn resolve_plugin_func(
    &self,
    _schema: Option<&str>,
    _name: &str,
    _arg_ty_li: &[SqlType],
  ) -> Option<PluginFuncDef> {
    None
  }

  fn func_arg_name_li(
    &self,
    _schema: Option<&str>,
    _name: &str,
    _arg_cnt: usize,
  ) -> Option<Vec<String>> {
    None
  }

  fn plugin_op(
    &self,
    _symbol: &str,
    _left_ty: Option<SqlType>,
    _right_ty: SqlType,
  ) -> Option<PluginOpDef> {
    None
  }

  fn plugin_type(&self, _name: &str) -> Option<PluginTypeDef> {
    None
  }
}

#[cfg(test)]
mod tests {
  use super::*;

  /// Builds one minimal resident table row.
  fn table(id: u64) -> TableMeta {
    TableMeta {
      tenant_id: TenantId::new(1),
      db_id: DatabaseId::new(1),
      schema_id: SchemaId::new(1),
      table_id: TableId::new(id),
      name: format!("t{id}").into(),
      pg_oid: u32::try_from(10_000 + id).expect("oid"),
      phys_table_id: i64::try_from(id).expect("phys"),
      scope_id: None,
      temporary: false,
      unlogged: false,
      replica_identity: ReplicaIdentity::Default,
      relallfrozen: 0,
      table_version: id,
      identity_col: None,
      column_li: vec![ColumnMeta::new(ColId::new(1), "id", SqlType::Int8)],
      constraint_li: Vec::new(),
      foreign_key_li: Vec::new(),
      index_li: Vec::new(),
      tier_policy: TierPolicy::HOT_ONLY,
      rls: false,
      force_rls: false,
      owner: RoleId::new(1),
    }
  }

  #[test]
  fn bounded_point_lookup_evicts_and_invalidates() {
    let mut dir = Directory {
      lookup: Rc::new(Lookup::new(2)),
      ..Directory::default()
    };
    for id in 1..=3 {
      dir.ingest_table(table(id));
    }
    // Every mutation drops the cache instead of serving a moved index.
    assert_eq!(dir.table_cache_len(), 0);
    let schema_id = SchemaId::new(1);
    assert!(dir.table(schema_id, "t1").is_some());
    assert!(dir.table(schema_id, "t2").is_some());
    assert_eq!(dir.table_cache_len(), 2);
    // The third name evicts the least recently used entry, yet the lookups
    // still resolve through the linear fallback.
    assert!(dir.table(schema_id, "t3").is_some());
    assert_eq!(dir.table_cache_len(), 2);
    assert!(dir.table(schema_id, "t1").is_some());
    assert_eq!(dir.table_cache_len(), 2);
    dir.ingest_table(table(4));
    assert_eq!(dir.table_cache_len(), 0);
    assert!(dir.table_by_id(TableId::new(4)).is_some());
  }

  #[test]
  fn database_point_lookup_matches_name_and_id() {
    let mut dir = Directory::default();
    let meta = DatabaseMeta {
      db_id: DatabaseId::new(7),
      name: "appdb".into(),
      ..DatabaseMeta::default()
    };
    dir.ingest_database(TenantId::new(1), meta);
    assert_eq!(
      dir
        .database(TenantId::new(1), "appdb")
        .map(|meta| meta.db_id),
      Some(DatabaseId::new(7))
    );
    assert_eq!(
      dir
        .database_by_id(DatabaseId::new(7))
        .map(|meta| meta.name.as_str()),
      Some("appdb")
    );
    assert!(dir.database(TenantId::new(1), "missing").is_none());
  }
}
