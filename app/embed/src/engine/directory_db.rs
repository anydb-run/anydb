//! Lazy per-database catalog eviction and restore.

use super::*;

impl TenantCatalog {
  /// Replaces every object of one database from a fresh lazy load.
  ///
  /// Rows of sibling databases are never touched, so a scoped reload of
  /// `(tenant_id, db_id)` leaves every other resident database byte-identical.
  pub(crate) fn apply_db_loaded(&mut self, tenant_id: TenantId, db_id: DatabaseId, img: &LoadedDb) {
    self.remove_db_rows(tenant_id, db_id, true);
    self.insert_database_meta(tenant_id, img.db.clone());
    for schema in &img.schema_li {
      self.insert_schema(tenant_id, schema.clone());
    }
    for (name, table) in &img.table_li {
      self.insert_table(tenant_id, db_id, name.clone(), table.clone());
    }
    for entry in &img.view_li {
      self.insert_view(tenant_id, db_id, entry.clone());
    }
    for entry in &img.sequence_li {
      self.insert_sequence(tenant_id, db_id, entry.clone());
    }
    for item in &img.enum_li {
      self.insert_enum(tenant_id, db_id, item.clone());
    }
    for entry in &img.pub_li {
      self.insert_publication(tenant_id, db_id, entry.clone());
    }
    for entry in &img.sub_li {
      self.insert_subscription(tenant_id, db_id, entry.clone());
    }
  }

  /// Drops every object row of one database, keeping its name and descriptor.
  fn remove_db_rows(&mut self, tenant_id: TenantId, db_id: DatabaseId, drop_persisted_seq: bool) {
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
      .view_map
      .retain(|(tenant, db, ..), _| *tenant != tenant_id || *db != db_id);
    self
      .sequence_map
      .retain(|(tenant, db, ..), _| *tenant != tenant_id || *db != db_id);
    if drop_persisted_seq {
      self
        .persisted_seq_map
        .retain(|(tenant, db, ..), _| *tenant != tenant_id || *db != db_id);
    }
    self
      .enum_map
      .retain(|(tenant, db, ..), _| *tenant != tenant_id || *db != db_id);
    self
      .publication_map
      .retain(|(tenant, db, _), _| *tenant != tenant_id || *db != db_id);
    self
      .subscription_map
      .retain(|(tenant, db, _), _| *tenant != tenant_id || *db != db_id);
  }

  /// Drops loaded schema objects of one database while preserving its
  /// descriptor and persisted sequence specs for the next reload check.
  pub(crate) fn evict_db_metadata(&mut self, tenant_id: TenantId, db_id: DatabaseId) {
    self.remove_db_rows(tenant_id, db_id, false);
  }

  /// Drops loaded schema objects and database descriptor while preserving
  /// persisted sequence specs for sequence-change detection on reload.
  pub(crate) fn evict_db_descriptor(&mut self, tenant_id: TenantId, db_id: DatabaseId) {
    self.remove_db_rows(tenant_id, db_id, false);
    self.db_meta.remove(&(tenant_id, db_id));
    if let Some(name) = self.db_name.remove(&(tenant_id, db_id)) {
      self.db_by_name.remove(&(tenant_id, name));
    }
  }

  /// Persisted sequence spec snapshots recorded when `db_id` was last loaded.
  pub(crate) fn persisted_seq_sig_li(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
  ) -> Vec<SequenceSpecSig> {
    self
      .persisted_seq_map
      .iter()
      .filter_map(|((tenant, db, ..), sig)| (*tenant == tenant_id && *db == db_id).then_some(*sig))
      .collect()
  }

  /// Evicts one database and every object row it owns.
  pub(crate) fn evict_db(&mut self, tenant_id: TenantId, db_id: DatabaseId) {
    self.remove_db_rows(tenant_id, db_id, true);
    self.db_meta.remove(&(tenant_id, db_id));
    if let Some(name) = self.db_name.remove(&(tenant_id, db_id)) {
      self.db_by_name.remove(&(tenant_id, name));
    }
  }

  /// Evicts one table row selected by its stable identifier.
  pub(crate) fn evict_table(&mut self, tenant_id: TenantId, db_id: DatabaseId, table_id: TableId) {
    let key = self.table_id_index.remove(&(tenant_id, db_id, table_id));
    if let Some((schema_id, name)) = key {
      self
        .table_by_name
        .remove(&(tenant_id, db_id, schema_id, name));
    }
  }

  /// Clears cached database names and descriptors of one tenant without
  /// disturbing loaded per-database objects.
  fn clear_tenant_db_index(&mut self, tenant_id: TenantId) {
    self.db_name.retain(|(tenant, _), _| *tenant != tenant_id);
    self.db_meta.retain(|(tenant, _), _| *tenant != tenant_id);
    self
      .db_by_name
      .retain(|(tenant, _), _| *tenant != tenant_id);
  }

  /// Replaces the tenant's cached database list from an authoritative scan
  /// while keeping loaded per-database object rows resident.
  pub(crate) fn apply_tenant_dbs(&mut self, tenant_id: TenantId, db_li: Vec<DatabaseMeta>) {
    self.clear_tenant_db_index(tenant_id);
    for db in db_li {
      self.insert_database_meta(tenant_id, db);
    }
    self.mark_tenant_dbs_loaded(tenant_id);
  }

  /// Evicts the tenant name and its database name index.
  ///
  /// Object rows stay resident: a tenant control-plane change does not rewrite
  /// the objects of its databases, and evicting them would break live sessions.
  pub(crate) fn evict_tenant(&mut self, tenant_id: TenantId) {
    self.tenant_dbs_loaded.remove(&tenant_id);
    self.tenant_name.remove(&tenant_id);
    self.tenant_by_name.retain(|_, id| *id != tenant_id);
    self.clear_tenant_db_index(tenant_id);
  }

  /// Stable identifiers of every table resident in one database.
  pub fn table_id_li(&self, tenant_id: TenantId, db_id: DatabaseId) -> Vec<TableId> {
    self
      .table_by_name
      .iter()
      .filter_map(|((tenant, db, ..), table)| {
        (*tenant == tenant_id && *db == db_id).then_some(table.meta.table_id)
      })
      .collect()
  }
}
