use core::cell::RefCell;

use super::*;

impl OrgCatalog {
  /// Records one org, keeping the name and identifier indexes as a bijection.
  pub fn insert_org(&mut self, name: &str, org_id: OrgId) {
    let next_name = LocalHipStr::from(name);
    if let Some(prev) = self.org_name.insert(org_id, next_name.clone())
      && prev != next_name
      && self.org_by_name.get(&prev) == Some(&org_id)
    {
      self.org_by_name.remove(&prev);
    }
    if let Some(prev_id) = self.org_by_name.insert(next_name, org_id)
      && prev_id != org_id
    {
      self.org_name.remove(&prev_id);
    }
  }

  /// Removes every resident temporary table of one session.
  ///
  /// Used when a session disconnects outside a driver context, where the
  /// asynchronous physical teardown cannot be scheduled. The table identifiers
  /// are never reallocated, so the surviving rows stay unreachable.
  pub fn remove_temp_table_li(&mut self, org_id: OrgId, db_id: DatabaseId, owner: u32) -> usize {
    let Some(domain) = self.db_map.get_mut(&(org_id, db_id)) else {
      return 0;
    };
    let key_li: Vec<TableName> = domain
      .table_by_name
      .iter()
      .filter(|(_, table)| table.temp_owner == Some(owner))
      .map(|(key, _)| key.clone())
      .collect();
    let mut schema_li: Vec<SchemaId> = Vec::new();
    for key in &key_li {
      if let Some(removed) = domain.remove_table_by_key(key)
        && self.table_org_db.get(&removed.meta.table_id) == Some(&(org_id, db_id))
      {
        self.table_org_db.remove(&removed.meta.table_id);
      }
      if !schema_li.contains(&key.0) {
        schema_li.push(key.0);
      }
    }
    for schema_id in schema_li {
      domain.remove_schema_inner(schema_id);
    }
    key_li.len()
  }

  /// Looks up an org by name.
  #[inline]
  pub fn org(&self, name: &str) -> Option<OrgId> {
    self.org_by_name.get(&LocalHipStr::from(name)).copied()
  }

  /// Looks up an org name by identifier.
  #[inline]
  pub fn org_name(&self, org_id: OrgId) -> Option<&str> {
    self.org_name.get(&org_id).map(LocalHipStr::as_str)
  }

  /// Records one database under its org, returning whether its name changed.
  pub(crate) fn insert_database_inner(
    &mut self,
    org_id: OrgId,
    name: &str,
    db_id: DatabaseId,
  ) -> bool {
    let next_name = LocalHipStr::from(name);
    let prev_name = self
      .db_map
      .get(&(org_id, db_id))
      .and_then(|domain| domain.name.clone());
    let changed = prev_name.as_ref() != Some(&next_name);
    if let Some(prev) = prev_name
      && prev != next_name
    {
      self.db_by_name.remove(&(org_id, prev));
    }
    self
      .db_names_by_org
      .entry(org_id)
      .or_default()
      .insert(db_id, next_name.clone());
    self.db_by_name.insert((org_id, next_name.clone()), db_id);
    let domain = self.domain_mut(org_id, db_id);
    domain.name = Some(next_name);
    if domain.schema_map.is_empty() {
      domain.insert_schema_inner(SchemaMeta {
        schema_id: DEFAULT_SCHEMA_ID,
        db_id,
        name: LocalHipStr::from("public"),
        owner_role_id: RoleId::new(1),
      });
    }
    changed
  }

  /// Records one database under its org.
  pub fn insert_database(&mut self, org_id: OrgId, name: &str, db_id: DatabaseId) {
    if self.insert_database_inner(org_id, name, db_id) {
      self.bump_org_dbs_epoch(org_id);
    }
  }

  /// Caches full database descriptor without bumping `org_dbs_epoch`.
  pub(crate) fn insert_database_meta_inner(&mut self, org_id: OrgId, meta: DatabaseMeta) -> bool {
    let db_id = meta.db_id;
    let changed = self.database_meta(org_id, db_id) != Some(&meta);
    let _ = self.insert_database_inner(org_id, meta.name.as_str(), db_id);
    self.domain_mut(org_id, db_id).meta = Some(meta);
    changed
  }

  /// Caches full database descriptor for `pg_database` visibility.
  pub fn insert_database_meta(&mut self, org_id: OrgId, meta: DatabaseMeta) {
    if self.insert_database_meta_inner(org_id, meta) {
      self.bump_org_dbs_epoch(org_id);
    }
  }

  /// Returns cached database descriptor if loaded.
  pub fn database_meta(&self, org_id: OrgId, db_id: DatabaseId) -> Option<&DatabaseMeta> {
    self
      .domain(org_id, db_id)
      .and_then(|domain| domain.meta.as_ref())
  }

  /// Registers or replaces one schema.
  pub fn insert_schema(&mut self, org_id: OrgId, schema: SchemaMeta) {
    let db_id = schema.db_id;
    self.domain_mut(org_id, db_id).insert_schema_inner(schema);
  }

  /// Looks up one schema by name.
  pub fn schema(&self, org_id: OrgId, db_id: DatabaseId, name: &str) -> Option<&SchemaMeta> {
    let domain = self.domain(org_id, db_id)?;
    let schema_id = domain.schema_by_name.get(&LocalHipStr::from(name))?;
    domain.schema_map.get(schema_id)
  }

  /// Looks up one schema by identifier.
  pub fn schema_by_id(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    schema_id: SchemaId,
  ) -> Option<&SchemaMeta> {
    self
      .domain(org_id, db_id)
      .and_then(|domain| domain.schema_map.get(&schema_id))
  }

  /// Iterates over every schema of one database.
  pub fn schema_li(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
  ) -> impl Iterator<Item = &SchemaMeta> + '_ {
    self
      .domain(org_id, db_id)
      .into_iter()
      .flat_map(|domain| domain.schema_map.values())
  }

  /// Removes one schema by name.
  pub fn drop_schema(
    &mut self,
    org_id: OrgId,
    db_id: DatabaseId,
    name: &str,
  ) -> Option<SchemaMeta> {
    let domain = self.db_map.get_mut(&(org_id, db_id))?;
    let schema_id = domain.schema_by_name.remove(&LocalHipStr::from(name))?;
    domain.remove_schema_inner(schema_id)
  }

  /// Looks up a database name by identifier.
  #[inline]
  pub fn database_name(&self, org_id: OrgId, db_id: DatabaseId) -> Option<&str> {
    self
      .domain(org_id, db_id)
      .and_then(|domain| domain.name.as_ref())
      .map(LocalHipStr::as_str)
  }

  /// Looks up a database by org and name.
  #[inline]
  pub fn database(&self, org_id: OrgId, name: &str) -> Option<DatabaseId> {
    self
      .db_by_name
      .get(&(org_id, LocalHipStr::from(name)))
      .copied()
  }

  /// Iterates over every database of one org.
  pub fn database_li(
    &self,
    org_id: OrgId,
  ) -> impl Iterator<Item = (&LocalHipStr<'static>, DatabaseId)> + '_ {
    self
      .db_names_by_org
      .get(&org_id)
      .into_iter()
      .flat_map(|names| names.iter().map(|(&db_id, name)| (name, db_id)))
  }

  /// Whether the complete database list of one org is already resident.
  #[inline]
  pub(crate) fn org_dbs_loaded(&self, org_id: OrgId) -> bool {
    self.org_dbs_loaded.contains(&org_id)
  }

  /// Marks the complete database list of one org as resident.
  #[inline]
  pub(crate) fn mark_org_dbs_loaded(&mut self, org_id: OrgId) {
    self.org_dbs_loaded.insert(org_id);
  }

  /// Drops the residency mark of one org after a database-list change.
  #[inline]
  pub(crate) fn clear_org_dbs_loaded(&mut self, org_id: OrgId) {
    self.org_dbs_loaded.remove(&org_id);
  }

  /// Drops every org residency mark after a full invalidation.
  #[inline]
  pub(crate) fn clear_all_org_dbs_loaded(&mut self) {
    self.org_dbs_loaded.clear();
    for epoch in self.org_dbs_epoch.values_mut() {
      *epoch = epoch.wrapping_add(1);
    }
  }

  /// Monotonic generation of one org's cached database list and descriptors.
  #[inline]
  pub(crate) fn org_dbs_epoch(&self, org_id: OrgId) -> u64 {
    self.org_dbs_epoch.get(&org_id).copied().unwrap_or(0)
  }

  /// Advances the cached database-list generation of one org.
  #[inline]
  pub(crate) fn bump_org_dbs_epoch(&mut self, org_id: OrgId) {
    let entry = self.org_dbs_epoch.entry(org_id).or_insert(0);
    *entry = entry.wrapping_add(1);
  }

  /// Removes one database and every directory object it owns.
  ///
  /// Returns the dropped database name, or `None` when the identifier is not
  /// registered under `org_id`. Physical row ranges are reclaimed by the
  /// caller through the GC queue.
  pub fn drop_database(
    &mut self,
    org_id: OrgId,
    db_id: DatabaseId,
  ) -> Option<LocalHipStr<'static>> {
    let domain = self.take_domain(org_id, db_id)?;
    self.bump_org_dbs_epoch(org_id);
    for tid in domain.table_id_index.keys() {
      if self.table_org_db.get(tid) == Some(&(org_id, db_id)) {
        self.table_org_db.remove(tid);
      }
    }
    if let Some(names) = self.db_names_by_org.get_mut(&org_id) {
      names.remove(&db_id);
      if names.is_empty() {
        self.db_names_by_org.remove(&org_id);
      }
    }
    let name = domain.name?;
    if self.db_by_name.get(&(org_id, name.clone())) == Some(&db_id) {
      self.db_by_name.remove(&(org_id, name.clone()));
    }
    Some(name)
  }

  /// Starts tracking touched `(table_id, pre_version)` pairs for one DDL.
  pub(crate) fn begin_ddl_touch(&mut self, org_id: OrgId, db_id: DatabaseId) -> DdlTouchSnapshot {
    self.ddl_touch_log.replace((org_id, db_id, Vec::new()))
  }

  /// Restores a previous touch log on early return or cancellation.
  pub(crate) fn restore_ddl_touch(&mut self, prev: DdlTouchSnapshot) {
    self.ddl_touch_log = prev;
  }

  /// Finishes the current DDL touch log and merges into any nested outer log.
  pub(crate) fn finish_ddl_touch(&mut self, prev: DdlTouchSnapshot) -> Vec<(TableId, u64)> {
    let cur = self
      .ddl_touch_log
      .take()
      .map_or_else(Vec::new, |(_, _, li)| li);
    if let Some((prev_org, prev_db, mut prev_li)) = prev {
      for &(tid, ver) in &cur {
        if !prev_li.iter().any(|(id, _)| *id == tid) {
          prev_li.push((tid, ver));
        }
      }
      self.ddl_touch_log = Some((prev_org, prev_db, prev_li));
    }
    cur
  }

  #[inline]
  fn record_ddl_touch(
    &mut self,
    org_id: OrgId,
    db_id: DatabaseId,
    table_id: TableId,
    version: u64,
  ) {
    if let Some((log_org, log_db, li)) = &mut self.ddl_touch_log
      && *log_org == org_id
      && *log_db == db_id
      && !li.iter().any(|(id, _)| *id == table_id)
    {
      li.push((table_id, version));
    }
  }

  /// Records one table under its org, database and declared schema.
  pub fn insert_table(
    &mut self,
    org_id: OrgId,
    db_id: DatabaseId,
    name: String,
    table: EmbedTable,
  ) {
    let table_id = table.meta.table_id;
    let key = (table.meta.schema_id, LocalHipStr::from(name.as_str()));
    let replaced = self
      .db_map
      .get(&(org_id, db_id))
      .and_then(|domain| domain.table_by_name.get(&key))
      .map(|t| (t.meta.table_id, t.meta.table_version));
    if let Some((replaced_id, replaced_ver)) = replaced {
      self.record_ddl_touch(org_id, db_id, replaced_id, replaced_ver);
      if replaced_id != table_id && self.table_org_db.get(&replaced_id) == Some(&(org_id, db_id)) {
        self.table_org_db.remove(&replaced_id);
      }
    }
    let domain = self.domain_mut(org_id, db_id);
    domain.insert_table_inner(name.as_str(), table);
    self.table_org_db.insert(table_id, (org_id, db_id));
  }

  /// Looks up a table by identifier.
  #[inline]
  pub fn table_by_id(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    table_id: TableId,
  ) -> Option<&EmbedTable> {
    self.domain(org_id, db_id)?.table_by_id_of(table_id)
  }

  /// Looks up a table by identifier without requiring its org and database.
  #[inline]
  pub fn table_by_id_any(&self, table_id: TableId) -> Option<&EmbedTable> {
    let &(org_id, db_id) = self.table_org_db.get(&table_id)?;
    self.table_by_id(org_id, db_id, table_id)
  }

  /// Looks up a table by its physical identity and schema scope.
  ///
  /// Replication observes physical ids on the change stream, so this index
  /// resolves them without scanning every table of the database.
  #[inline]
  pub fn table_by_phys_id(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    phys_table_id: i64,
  ) -> Option<&EmbedTable> {
    let domain = self.domain(org_id, db_id)?;
    let table_id = *domain.table_phys_index.get(&phys_table_id)?;
    domain.table_by_id_of(table_id)
  }

  /// Iterates over every table of one database.
  pub fn table_li(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
  ) -> impl Iterator<Item = (&str, &EmbedTable)> + '_ {
    self.domain(org_id, db_id).into_iter().flat_map(|domain| {
      domain
        .table_by_name
        .iter()
        .map(|((_, name), table)| (name.as_str(), table))
    })
  }

  /// Looks up a table by org, database, schema and name.
  #[inline]
  pub fn table_in(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    name: &str,
  ) -> Option<&EmbedTable> {
    self
      .domain(org_id, db_id)?
      .table_by_name
      .get(&(schema_id, LocalHipStr::from(name)))
  }

  /// Looks up a table by org, database and unqualified name.
  #[inline]
  pub fn table(&self, org_id: OrgId, db_id: DatabaseId, name: &str) -> Option<&EmbedTable> {
    let domain = self.domain(org_id, db_id)?;
    let key = domain.table_by_name.resolve_key(name)?;
    domain.table_by_name.get(&key)
  }

  /// Mutable reference to one registered table by schema and name.
  #[inline]
  pub fn table_mut_in(
    &mut self,
    org_id: OrgId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    name: &str,
  ) -> Option<&mut EmbedTable> {
    let key = (schema_id, LocalHipStr::from(name));
    let hit = self
      .db_map
      .get(&(org_id, db_id))?
      .table_by_name
      .get(&key)
      .map(|t| (t.meta.table_id, t.meta.table_version));
    if let Some((tid, ver)) = hit {
      self.record_ddl_touch(org_id, db_id, tid, ver);
    }
    self
      .db_map
      .get_mut(&(org_id, db_id))?
      .table_by_name
      .get_mut(&key)
  }

  /// Mutable reference to one registered table by unqualified name.
  #[inline]
  pub fn table_mut(
    &mut self,
    org_id: OrgId,
    db_id: DatabaseId,
    name: &str,
  ) -> Option<&mut EmbedTable> {
    let (key, tid, ver) = {
      let domain = self.db_map.get(&(org_id, db_id))?;
      let key = domain.table_by_name.resolve_key(name)?;
      let t = domain.table_by_name.get(&key)?;
      (key, t.meta.table_id, t.meta.table_version)
    };
    self.record_ddl_touch(org_id, db_id, tid, ver);
    self
      .db_map
      .get_mut(&(org_id, db_id))?
      .table_by_name
      .get_mut(&key)
  }

  /// Drops one table entry selected by schema and name.
  pub fn drop_table_in(
    &mut self,
    org_id: OrgId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    name: &str,
  ) -> Option<EmbedTable> {
    let removed = self
      .db_map
      .get_mut(&(org_id, db_id))?
      .remove_table_by_key(&(schema_id, LocalHipStr::from(name)))?;
    self.record_ddl_touch(
      org_id,
      db_id,
      removed.meta.table_id,
      removed.meta.table_version,
    );
    if self.table_org_db.get(&removed.meta.table_id) == Some(&(org_id, db_id)) {
      self.table_org_db.remove(&removed.meta.table_id);
    }
    Some(removed)
  }

  /// Drops one table entry selected by logical identifier.
  pub fn drop_table_by_id(
    &mut self,
    org_id: OrgId,
    db_id: DatabaseId,
    table_id: TableId,
  ) -> Option<EmbedTable> {
    let removed = self
      .db_map
      .get_mut(&(org_id, db_id))?
      .remove_table_by_id(table_id)?;
    self.record_ddl_touch(
      org_id,
      db_id,
      removed.meta.table_id,
      removed.meta.table_version,
    );
    if self.table_org_db.get(&removed.meta.table_id) == Some(&(org_id, db_id)) {
      self.table_org_db.remove(&removed.meta.table_id);
    }
    Some(removed)
  }

  /// Drops one table entry and returns its removed metadata.
  pub fn drop_table(&mut self, org_id: OrgId, db_id: DatabaseId, name: &str) -> Option<EmbedTable> {
    let domain = self.db_map.get_mut(&(org_id, db_id))?;
    let key = domain.table_key_of(name)?;
    let removed = domain.remove_table_by_key(&key)?;
    self.record_ddl_touch(
      org_id,
      db_id,
      removed.meta.table_id,
      removed.meta.table_version,
    );
    if self.table_org_db.get(&removed.meta.table_id) == Some(&(org_id, db_id)) {
      self.table_org_db.remove(&removed.meta.table_id);
    }
    Some(removed)
  }

  /// Moves one table into `dst_schema`, returning the updated descriptor.
  pub fn move_table(
    &mut self,
    org_id: OrgId,
    db_id: DatabaseId,
    src_schema: SchemaId,
    name: &str,
    dst_schema: SchemaId,
  ) -> Option<EmbedTable> {
    let (mut table, replaced) = {
      let domain = self.db_map.get_mut(&(org_id, db_id))?;
      let table = domain.remove_table_by_key(&(src_schema, LocalHipStr::from(name)))?;
      let replaced = domain
        .table_by_name
        .get(&(dst_schema, LocalHipStr::from(name)))
        .map(|t| (t.meta.table_id, t.meta.table_version));
      (table, replaced)
    };
    if let Some((replaced_id, replaced_ver)) = replaced {
      self.record_ddl_touch(org_id, db_id, replaced_id, replaced_ver);
      if self.table_org_db.get(&replaced_id) == Some(&(org_id, db_id)) {
        self.table_org_db.remove(&replaced_id);
      }
    }
    self.record_ddl_touch(org_id, db_id, table.meta.table_id, table.meta.table_version);
    table.meta.schema_id = dst_schema;
    self
      .db_map
      .get_mut(&(org_id, db_id))?
      .insert_table_inner(name, table.clone());
    self
      .table_org_db
      .insert(table.meta.table_id, (org_id, db_id));
    Some(table)
  }

  /// Renames one table in place, keeping its identifier and indexes.
  ///
  /// `None` means the source name is not registered; callers reject a
  /// destination that already exists before calling this method.
  pub fn rename_table(
    &mut self,
    org_id: OrgId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    name: &str,
    new_name: &str,
  ) -> Option<EmbedTable> {
    let (mut table, replaced) = {
      let domain = self.db_map.get_mut(&(org_id, db_id))?;
      let table = domain.remove_table_by_key(&(schema_id, LocalHipStr::from(name)))?;
      let replaced = domain
        .table_by_name
        .get(&(schema_id, LocalHipStr::from(new_name)))
        .map(|t| (t.meta.table_id, t.meta.table_version));
      (table, replaced)
    };
    if let Some((replaced_id, replaced_ver)) = replaced {
      self.record_ddl_touch(org_id, db_id, replaced_id, replaced_ver);
      if self.table_org_db.get(&replaced_id) == Some(&(org_id, db_id)) {
        self.table_org_db.remove(&replaced_id);
      }
    }
    self.record_ddl_touch(org_id, db_id, table.meta.table_id, table.meta.table_version);
    table.meta.name = LocalHipStr::from(new_name);
    self
      .db_map
      .get_mut(&(org_id, db_id))?
      .insert_table_inner(new_name, table.clone());
    self
      .table_org_db
      .insert(table.meta.table_id, (org_id, db_id));
    Some(table)
  }
}

/// Saved `(org_id, db_id, [(table_id, pre_version)])` snapshot captured across one DDL guard.
pub(crate) type DdlTouchSnapshot = Option<(OrgId, DatabaseId, Vec<(TableId, u64)>)>;

/// RAII guard recording tables touched inside one DDL invocation.
pub(crate) struct DdlTouchGuard<'a> {
  dir: &'a RefCell<OrgCatalog>,
  prev: DdlTouchSnapshot,
  active: bool,
}

impl<'a> DdlTouchGuard<'a> {
  pub(crate) fn begin(
    dir: &'a RefCell<OrgCatalog>,
    org_id: OrgId,
    db_id: DatabaseId,
    enabled: bool,
  ) -> Self {
    let prev = if enabled {
      dir.borrow_mut().begin_ddl_touch(org_id, db_id)
    } else {
      None
    };
    Self {
      dir,
      prev,
      active: enabled,
    }
  }

  pub(crate) fn finish(mut self) -> Vec<(TableId, u64)> {
    if !self.active {
      return Vec::new();
    }
    self.active = false;
    self.dir.borrow_mut().finish_ddl_touch(self.prev.take())
  }
}

impl Drop for DdlTouchGuard<'_> {
  fn drop(&mut self) {
    if self.active {
      self.dir.borrow_mut().restore_ddl_touch(self.prev.take());
    }
  }
}
