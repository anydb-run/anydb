//! Lazy per-database catalog view lookup and mutation.

use super::*;

impl TenantCatalog {
  /// Records one tenant.
  pub fn insert_tenant(&mut self, name: &str, tenant_id: TenantId) {
    self
      .tenant_by_name
      .insert(LocalHipStr::from(name), tenant_id);
    self.tenant_name.insert(tenant_id, LocalHipStr::from(name));
  }

  /// Removes every resident temporary table of one session.
  ///
  /// Used when a session disconnects outside a driver context, where the
  /// asynchronous physical teardown cannot be scheduled. The table identifiers
  /// are never reallocated, so the surviving rows stay unreachable.
  pub fn remove_temp_table_li(
    &mut self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    owner: u32,
  ) -> usize {
    let removed_li: Vec<(SchemaId, LocalHipStr<'static>, TableId, PhysTableKey)> = self
      .table_by_name
      .iter()
      .filter(|((tenant, db, ..), table)| {
        *tenant == tenant_id && *db == db_id && table.temp_owner == Some(owner)
      })
      .map(|((_, _, schema_id, name), table)| {
        (
          *schema_id,
          name.clone(),
          table.meta.table_id,
          phys_key(tenant_id, db_id, table),
        )
      })
      .collect();
    for (schema_id, name, table_id, phys) in &removed_li {
      self
        .table_by_name
        .remove(&(tenant_id, db_id, *schema_id, name.clone()));
      self.table_id_index.remove(&(tenant_id, db_id, *table_id));
      self.table_phys_index.remove(phys);
    }
    let mut schema_li: Vec<SchemaId> = Vec::new();
    for (schema_id, ..) in &removed_li {
      if !schema_li.contains(schema_id) {
        schema_li.push(*schema_id);
      }
    }
    for schema_id in schema_li {
      if let Some(schema) = self.schema_map.remove(&(tenant_id, db_id, schema_id)) {
        self
          .schema_by_name
          .remove(&(tenant_id, db_id, schema.name.clone()));
      }
    }
    removed_li.len()
  }

  /// Looks up a tenant by name.
  #[inline]
  pub fn tenant(&self, name: &str) -> Option<TenantId> {
    self.tenant_by_name.get(&LocalHipStr::from(name)).copied()
  }

  /// Looks up a tenant name by identifier.
  #[inline]
  pub fn tenant_name(&self, tenant_id: TenantId) -> Option<&str> {
    self.tenant_name.get(&tenant_id).map(LocalHipStr::as_str)
  }

  /// Records one database under its tenant.
  pub fn insert_database(&mut self, tenant_id: TenantId, name: &str, db_id: DatabaseId) {
    if let Some(prev) = self
      .db_name
      .insert((tenant_id, db_id), LocalHipStr::from(name))
      && prev.as_str() != name
    {
      self.db_by_name.remove(&(tenant_id, prev));
    }
    self
      .db_by_name
      .insert((tenant_id, LocalHipStr::from(name)), db_id);
    if self.schema(tenant_id, db_id, "public").is_none() {
      self.insert_schema(
        tenant_id,
        SchemaMeta {
          schema_id: DEFAULT_SCHEMA_ID,
          db_id,
          name: LocalHipStr::from("public"),
          owner_role_id: RoleId::new(1),
        },
      );
    }
  }

  /// Caches full database descriptor for `pg_database` visibility.
  pub fn insert_database_meta(&mut self, tenant_id: TenantId, meta: DatabaseMeta) {
    self.insert_database(tenant_id, meta.name.as_str(), meta.db_id);
    self.db_meta.insert((tenant_id, meta.db_id), meta);
  }

  /// Returns cached database descriptor if loaded.
  pub fn database_meta(&self, tenant_id: TenantId, db_id: DatabaseId) -> Option<&DatabaseMeta> {
    self.db_meta.get(&(tenant_id, db_id))
  }

  /// Registers or replaces one schema.
  pub fn insert_schema(&mut self, tenant_id: TenantId, schema: SchemaMeta) {
    let db_id = schema.db_id;
    self
      .schema_by_name
      .insert((tenant_id, db_id, schema.name.clone()), schema.schema_id);
    self
      .schema_map
      .insert((tenant_id, db_id, schema.schema_id), schema);
  }

  /// Looks up one schema by name.
  pub fn schema(&self, tenant_id: TenantId, db_id: DatabaseId, name: &str) -> Option<&SchemaMeta> {
    let schema_id = self
      .schema_by_name
      .get(&(tenant_id, db_id, LocalHipStr::from(name)))?;
    self.schema_map.get(&(tenant_id, db_id, *schema_id))
  }

  /// Looks up one schema by identifier.
  pub fn schema_by_id(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    schema_id: SchemaId,
  ) -> Option<&SchemaMeta> {
    self.schema_map.get(&(tenant_id, db_id, schema_id))
  }

  /// Iterates over every schema of one database.
  pub fn schema_li(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
  ) -> impl Iterator<Item = &SchemaMeta> + '_ {
    self
      .schema_map
      .iter()
      .filter_map(move |((tenant, db, _), schema)| {
        (*tenant == tenant_id && *db == db_id).then_some(schema)
      })
  }

  /// Removes one schema by name.
  pub fn drop_schema(
    &mut self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    name: &str,
  ) -> Option<SchemaMeta> {
    let schema_id = self
      .schema_by_name
      .remove(&(tenant_id, db_id, LocalHipStr::from(name)))?;
    self.schema_map.remove(&(tenant_id, db_id, schema_id))
  }

  /// Looks up a database name by identifier.
  #[inline]
  pub fn database_name(&self, tenant_id: TenantId, db_id: DatabaseId) -> Option<&str> {
    self
      .db_name
      .get(&(tenant_id, db_id))
      .map(LocalHipStr::as_str)
  }

  /// Looks up a database by tenant and name.
  #[inline]
  pub fn database(&self, tenant_id: TenantId, name: &str) -> Option<DatabaseId> {
    self
      .db_by_name
      .get(&(tenant_id, LocalHipStr::from(name)))
      .copied()
  }

  /// Iterates over every database of one tenant.
  pub fn database_li(
    &self,
    tenant_id: TenantId,
  ) -> impl Iterator<Item = (&LocalHipStr<'static>, DatabaseId)> + '_ {
    self
      .db_by_name
      .iter()
      .filter_map(move |((tenant, name), db_id)| (*tenant == tenant_id).then_some((name, *db_id)))
  }

  /// Whether the complete database list of one tenant is already resident.
  #[doc(hidden)]
  #[inline]
  pub fn tenant_dbs_loaded(&self, tenant_id: TenantId) -> bool {
    self.tenant_dbs_loaded.contains(&tenant_id)
  }

  /// Marks the complete database list of one tenant as resident.
  #[inline]
  pub(crate) fn mark_tenant_dbs_loaded(&mut self, tenant_id: TenantId) {
    self.tenant_dbs_loaded.insert(tenant_id);
  }

  /// Drops the residency mark of one tenant after a database-list change.
  #[inline]
  pub(crate) fn clear_tenant_dbs_loaded(&mut self, tenant_id: TenantId) {
    self.tenant_dbs_loaded.remove(&tenant_id);
  }

  /// Drops every tenant residency mark after a full invalidation.
  #[inline]
  pub(crate) fn clear_all_tenant_dbs_loaded(&mut self) {
    self.tenant_dbs_loaded.clear();
  }

  /// Removes one database and every directory object it owns.
  ///
  /// Returns the dropped database name, or `None` when the identifier is not
  /// registered under `tenant_id`. Physical row ranges are reclaimed by the
  /// caller through the GC queue.
  pub fn drop_database(
    &mut self,
    tenant_id: TenantId,
    db_id: DatabaseId,
  ) -> Option<LocalHipStr<'static>> {
    let name = self.db_name.remove(&(tenant_id, db_id))?;
    self.db_meta.remove(&(tenant_id, db_id));
    self.db_by_name.remove(&(tenant_id, name.clone()));
    self
      .schema_map
      .retain(|(tenant, db, _), _| *tenant != tenant_id || *db != db_id);
    self
      .schema_by_name
      .retain(|(tenant, db, _), _| *tenant != tenant_id || *db != db_id);
    self
      .table_by_name
      .retain(|(tenant, db, ..), _| *tenant != tenant_id || *db != db_id);
    self
      .table_id_index
      .retain(|(tenant, db, _), _| *tenant != tenant_id || *db != db_id);
    self
      .table_phys_index
      .retain(|(tenant, db, ..), _| *tenant != tenant_id || *db != db_id);
    self
      .view_map
      .retain(|(tenant, db, ..), _| *tenant != tenant_id || *db != db_id);
    self
      .sequence_map
      .retain(|(tenant, db, ..), _| *tenant != tenant_id || *db != db_id);
    self
      .enum_map
      .retain(|(tenant, db, ..), _| *tenant != tenant_id || *db != db_id);
    self
      .publication_map
      .retain(|(tenant, db, _), _| *tenant != tenant_id || *db != db_id);
    self
      .subscription_map
      .retain(|(tenant, db, _), _| *tenant != tenant_id || *db != db_id);
    Some(name)
  }

  /// Records one table under its tenant, database and declared schema.
  pub fn insert_table(
    &mut self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    name: String,
    table: EmbedTable,
  ) {
    let schema_id = table.meta.schema_id;
    let table_id = table.meta.table_id;
    let phys = phys_key(tenant_id, db_id, &table);
    let key = (
      tenant_id,
      db_id,
      schema_id,
      LocalHipStr::from(name.as_str()),
    );
    if let Some(old) = self.table_by_name.get(&key) {
      // A reload can replace a table descriptor under the same name; drop the
      // old physical identity before indexing the new one.
      self
        .table_phys_index
        .remove(&phys_key(tenant_id, db_id, old));
    }
    self.table_id_index.insert(
      (tenant_id, db_id, table_id),
      (schema_id, LocalHipStr::from(name.as_str())),
    );
    self.table_by_name.insert(key, table);
    self.table_phys_index.insert(phys, table_id);
  }

  /// Looks up a table by identifier.
  #[inline]
  pub fn table_by_id(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    table_id: TableId,
  ) -> Option<&EmbedTable> {
    let (schema_id, name) = self.table_id_index.get(&(tenant_id, db_id, table_id))?;
    self
      .table_by_name
      .get(&(tenant_id, db_id, *schema_id, name.clone()))
  }

  /// Looks up a table by identifier without requiring its tenant and database.
  #[inline]
  pub fn table_by_id_any(&self, table_id: TableId) -> Option<&EmbedTable> {
    self
      .table_by_name
      .values()
      .find(|table| table.meta.table_id == table_id)
  }

  /// Looks up a table by its physical identity and schema scope.
  ///
  /// Replication observes physical ids on the change stream, so this index
  /// resolves them without scanning every table of the database.
  #[inline]
  pub fn table_by_phys_id(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    phys_table_id: i64,
    scope_id: Option<u64>,
  ) -> Option<&EmbedTable> {
    let table_id = *self
      .table_phys_index
      .get(&(tenant_id, db_id, phys_table_id, scope_id))?;
    self.table_by_id(tenant_id, db_id, table_id)
  }

  /// Iterates over every table of one database.
  pub fn table_li(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
  ) -> impl Iterator<Item = (&str, &EmbedTable)> + '_ {
    self
      .table_by_name
      .iter()
      .filter_map(move |((tenant, db, _, name), table)| {
        (*tenant == tenant_id && *db == db_id).then_some((name.as_str(), table))
      })
  }

  /// Resolves an unqualified table name, preferring `public`.
  fn table_key(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    name: &str,
  ) -> Option<SchemaObjectKey> {
    let mut fallback = None;
    for key in self.table_by_name.keys() {
      if key.0 == tenant_id && key.1 == db_id && key.3.as_str() == name {
        if key.2 == DEFAULT_SCHEMA_ID {
          return Some(key.clone());
        }
        if fallback
          .as_ref()
          .is_none_or(|current: &SchemaObjectKey| key.2 < current.2)
        {
          fallback = Some(key.clone());
        }
      }
    }
    fallback
  }

  /// Looks up a table by tenant, database, schema and name.
  #[inline]
  pub fn table_in(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    name: &str,
  ) -> Option<&EmbedTable> {
    self
      .table_by_name
      .get(&(tenant_id, db_id, schema_id, LocalHipStr::from(name)))
  }

  /// Looks up a table by tenant, database and unqualified name.
  #[inline]
  pub fn table(&self, tenant_id: TenantId, db_id: DatabaseId, name: &str) -> Option<&EmbedTable> {
    let key = self.table_key(tenant_id, db_id, name)?;
    self.table_by_name.get(&key)
  }

  /// Mutable reference to one registered table by schema and name.
  #[inline]
  pub fn table_mut_in(
    &mut self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    name: &str,
  ) -> Option<&mut EmbedTable> {
    self
      .table_by_name
      .get_mut(&(tenant_id, db_id, schema_id, LocalHipStr::from(name)))
  }

  /// Mutable reference to one registered table by unqualified name.
  #[inline]
  pub fn table_mut(
    &mut self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    name: &str,
  ) -> Option<&mut EmbedTable> {
    let key = self.table_key(tenant_id, db_id, name)?;
    self.table_by_name.get_mut(&key)
  }

  /// Drops one table entry selected by schema and name.
  pub fn drop_table_in(
    &mut self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    name: &str,
  ) -> Option<EmbedTable> {
    let removed =
      self
        .table_by_name
        .remove(&(tenant_id, db_id, schema_id, LocalHipStr::from(name)))?;
    self
      .table_id_index
      .remove(&(tenant_id, db_id, removed.meta.table_id));
    self
      .table_phys_index
      .remove(&phys_key(tenant_id, db_id, &removed));
    Some(removed)
  }

  /// Drops one table entry and returns its removed metadata.
  pub fn drop_table(
    &mut self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    name: &str,
  ) -> Option<EmbedTable> {
    let key = self.table_key(tenant_id, db_id, name)?;
    let removed = self.table_by_name.remove(&key)?;
    self
      .table_id_index
      .remove(&(tenant_id, db_id, removed.meta.table_id));
    self
      .table_phys_index
      .remove(&phys_key(tenant_id, db_id, &removed));
    Some(removed)
  }

  /// Moves one table into `dst_schema`, returning the updated descriptor.
  pub fn move_table(
    &mut self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    src_schema: SchemaId,
    name: &str,
    dst_schema: SchemaId,
  ) -> Option<EmbedTable> {
    let mut table = self.drop_table_in(tenant_id, db_id, src_schema, name)?;
    table.meta.schema_id = dst_schema;
    let table_id = table.meta.table_id;
    let key = (tenant_id, db_id, dst_schema, LocalHipStr::from(name));
    self.table_id_index.insert(
      (tenant_id, db_id, table_id),
      (dst_schema, LocalHipStr::from(name)),
    );
    self
      .table_phys_index
      .insert(phys_key(tenant_id, db_id, &table), table_id);
    self.table_by_name.insert(key, table.clone());
    Some(table)
  }

  /// Renames one table in place, keeping its identifier and indexes.
  ///
  /// `None` means the source name is not registered; callers reject a
  /// destination that already exists before calling this method.
  pub fn rename_table(
    &mut self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    name: &str,
    new_name: &str,
  ) -> Option<EmbedTable> {
    let mut table =
      self
        .table_by_name
        .remove(&(tenant_id, db_id, schema_id, LocalHipStr::from(name)))?;
    table.meta.name = LocalHipStr::from(new_name);
    let table_id = table.meta.table_id;
    self.table_id_index.insert(
      (tenant_id, db_id, table_id),
      (schema_id, LocalHipStr::from(new_name)),
    );
    self.table_by_name.insert(
      (tenant_id, db_id, schema_id, LocalHipStr::from(new_name)),
      table.clone(),
    );
    Some(table)
  }

  /// Registers or replaces a view / materialized view.
  pub fn insert_view(&mut self, tenant_id: TenantId, db_id: DatabaseId, entry: ViewEntry) -> u32 {
    let id = entry.meta.view_id;
    let key = (
      tenant_id,
      db_id,
      entry.meta.schema_id,
      entry.meta.name.clone(),
    );
    self.view_map.insert(key, entry);
    id
  }

  /// Looks up one view entry by schema and name.
  pub fn view_in(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    name: &str,
  ) -> Option<&ViewEntry> {
    self
      .view_map
      .get(&(tenant_id, db_id, schema_id, LocalHipStr::from(name)))
  }

  /// Removes one view entry by schema and name.
  pub fn drop_view_in(
    &mut self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    name: &str,
  ) -> Option<ViewEntry> {
    self
      .view_map
      .remove(&(tenant_id, db_id, schema_id, LocalHipStr::from(name)))
  }

  /// Iterates over every view in one database.
  pub fn view_li(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
  ) -> impl Iterator<Item = &ViewEntry> + '_ {
    self
      .view_map
      .iter()
      .filter_map(move |((t, d, ..), entry)| (*t == tenant_id && *d == db_id).then_some(entry))
  }

  /// Registers a sequence.
  pub fn insert_sequence(&mut self, tenant_id: TenantId, db_id: DatabaseId, entry: SequenceEntry) {
    let key = (
      tenant_id,
      db_id,
      entry.meta.schema_id,
      entry.meta.name.clone(),
    );
    self.sequence_map.insert(key, entry);
  }

  /// Looks up a sequence state by schema and name.
  pub fn sequence_in(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    name: &str,
  ) -> Option<&SequenceEntry> {
    self
      .sequence_map
      .get(&(tenant_id, db_id, schema_id, LocalHipStr::from(name)))
  }

  /// Looks up a mutable sequence state by schema and name.
  pub fn sequence_mut_in(
    &mut self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    name: &str,
  ) -> Option<&mut SequenceEntry> {
    self
      .sequence_map
      .get_mut(&(tenant_id, db_id, schema_id, LocalHipStr::from(name)))
  }

  /// Removes a sequence by schema and name.
  pub fn drop_sequence_in(
    &mut self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    name: &str,
  ) -> Option<SequenceEntry> {
    self
      .sequence_map
      .remove(&(tenant_id, db_id, schema_id, LocalHipStr::from(name)))
  }

  /// Iterates over all sequences in one database.
  pub fn sequence_li(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
  ) -> impl Iterator<Item = &SequenceEntry> + '_ {
    self
      .sequence_map
      .iter()
      .filter_map(move |((t, d, ..), entry)| (*t == tenant_id && *d == db_id).then_some(entry))
  }

  /// Registers or replaces one user-defined enum type.
  pub fn insert_enum(&mut self, tenant_id: TenantId, db_id: DatabaseId, entry: EnumTypeMeta) {
    let key = (tenant_id, db_id, entry.schema_id, entry.name.clone());
    self.enum_map.insert(key, entry);
  }

  /// Looks up one enum type by schema and name.
  pub fn enum_in(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    name: &str,
  ) -> Option<&EnumTypeMeta> {
    self
      .enum_map
      .get(&(tenant_id, db_id, schema_id, LocalHipStr::from(name)))
  }

  /// Looks up one enum type by `pg_type.oid`.
  pub fn enum_by_oid(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    oid: u32,
  ) -> Option<&EnumTypeMeta> {
    self.enum_map.iter().find_map(|((tenant, db, ..), item)| {
      (*tenant == tenant_id && *db == db_id && (item.pg_oid == oid || item.array_oid == oid))
        .then_some(item)
    })
  }

  /// Iterates over every enum type of one database.
  pub fn enum_li(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
  ) -> impl Iterator<Item = &EnumTypeMeta> + '_ {
    self
      .enum_map
      .iter()
      .filter_map(move |((tenant, db, ..), item)| {
        (*tenant == tenant_id && *db == db_id).then_some(item)
      })
  }

  /// Removes one enum type by schema and name.
  pub fn drop_enum_in(
    &mut self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    name: &str,
  ) -> Option<EnumTypeMeta> {
    self
      .enum_map
      .remove(&(tenant_id, db_id, schema_id, LocalHipStr::from(name)))
  }

  /// Registers a replication publication.
  pub fn insert_publication(
    &mut self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    entry: PublicationEntry,
  ) {
    let key = (tenant_id, db_id, LocalHipStr::from(entry.name.as_str()));
    self.publication_map.insert(key, entry);
  }

  /// Drops a replication publication.
  pub fn drop_publication(
    &mut self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    name: &str,
  ) -> Option<PublicationEntry> {
    self
      .publication_map
      .remove(&(tenant_id, db_id, LocalHipStr::from(name)))
  }

  /// Iterates over publications in one database.
  pub fn publication_li(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
  ) -> impl Iterator<Item = &PublicationEntry> + '_ {
    self
      .publication_map
      .iter()
      .filter_map(move |((t, d, _), entry)| (*t == tenant_id && *d == db_id).then_some(entry))
  }

  /// Registers a replication subscription.
  pub fn insert_subscription(
    &mut self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    entry: SubscriptionEntry,
  ) {
    let key = (tenant_id, db_id, LocalHipStr::from(entry.name.as_str()));
    self.subscription_map.insert(key, entry);
  }

  /// Drops a replication subscription.
  pub fn drop_subscription(
    &mut self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    name: &str,
  ) -> Option<SubscriptionEntry> {
    self
      .subscription_map
      .remove(&(tenant_id, db_id, LocalHipStr::from(name)))
  }

  /// Looks up whether a replication subscription exists in one database.
  #[must_use]
  pub fn has_subscription(&self, tenant_id: TenantId, db_id: DatabaseId, name: &str) -> bool {
    self
      .subscription_map
      .contains_key(&(tenant_id, db_id, LocalHipStr::from(name)))
  }

  /// Iterates over subscriptions in one database.
  pub fn subscription_li(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
  ) -> impl Iterator<Item = &SubscriptionEntry> + '_ {
    self
      .subscription_map
      .iter()
      .filter_map(move |((t, d, _), entry)| (*t == tenant_id && *d == db_id).then_some(entry))
  }

  /// Number of indexed tenants.
  #[inline]
  pub fn tenant_cnt(&self) -> usize {
    self.tenant_by_name.len()
  }
}

/// Builds the physical-table index key of one resident table.
fn phys_key(tenant_id: TenantId, db_id: DatabaseId, table: &EmbedTable) -> PhysTableKey {
  (
    tenant_id,
    db_id,
    table.meta.phys_table_id,
    table.meta.scope_id.map(|scope| scope.get()),
  )
}
