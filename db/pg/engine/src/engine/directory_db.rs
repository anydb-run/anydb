//! Lazy per-database catalog eviction and restore.

use super::*;

impl OrgCatalog {
  /// Replaces every object of one database from a fresh lazy load.
  ///
  /// Rows of sibling databases are never touched, so a scoped reload of
  /// `(org_id, db_id)` leaves every other resident database byte-identical.
  pub(crate) fn apply_db_loaded(&mut self, org_id: OrgId, db_id: DatabaseId, img: &LoadedDb) {
    self.remove_db_rows(org_id, db_id);
    self.insert_database_meta(org_id, img.db.clone());
    for schema in &img.schema_li {
      self.insert_schema(org_id, schema.clone());
    }
    for (name, table) in &img.table_li {
      self.insert_table(org_id, db_id, name.clone(), table.clone());
    }
    for entry in &img.view_li {
      self.insert_view(org_id, db_id, entry.clone());
    }
    for entry in &img.sequence_li {
      self.insert_sequence(org_id, db_id, entry.clone());
    }
    for item in &img.enum_li {
      self.insert_enum(org_id, db_id, item.clone());
    }
    for entry in &img.pub_li {
      self.insert_publication(org_id, db_id, entry.clone());
    }
    for entry in &img.sub_li {
      self.insert_subscription(org_id, db_id, entry.clone());
    }
  }

  /// Drops every object row of one database, keeping its name and descriptor.
  fn remove_db_rows(&mut self, org_id: OrgId, db_id: DatabaseId) {
    self
      .schema_map
      .retain(|(org, db, _), _| *org != org_id || *db != db_id);
    self
      .schema_by_name
      .retain(|(org, db, _), _| *org != org_id || *db != db_id);
    self
      .table_by_name
      .retain(|(org, db, ..), _| *org != org_id || *db != db_id);
    self
      .table_id_index
      .retain(|(org, db, _), _| *org != org_id || *db != db_id);
    self
      .table_phys_index
      .retain(|(org, db, ..), _| *org != org_id || *db != db_id);
    self
      .view_map
      .retain(|(org, db, ..), _| *org != org_id || *db != db_id);
    self
      .sequence_map
      .retain(|(org, db, ..), _| *org != org_id || *db != db_id);
    self
      .enum_map
      .retain(|(org, db, ..), _| *org != org_id || *db != db_id);
    self
      .publication_map
      .retain(|(org, db, _), _| *org != org_id || *db != db_id);
    self
      .subscription_map
      .retain(|(org, db, _), _| *org != org_id || *db != db_id);
  }

  /// Updates one resident database descriptor after a catalog rename.
  pub fn rename_database(&mut self, org_id: OrgId, meta: DatabaseMeta) {
    self.insert_database_meta(org_id, meta);
  }

  /// Evicts one database and every object row it owns.
  pub(crate) fn evict_db(&mut self, org_id: OrgId, db_id: DatabaseId) {
    self.remove_db_rows(org_id, db_id);
    self.db_meta.remove(&(org_id, db_id));
    if let Some(name) = self.db_name.remove(&(org_id, db_id)) {
      self.db_by_name.remove(&(org_id, name));
    }
  }

  /// Clears cached database names and descriptors of one org without
  /// disturbing loaded per-database objects.
  fn clear_org_db_index(&mut self, org_id: OrgId) {
    self.db_name.retain(|(org, _), _| *org != org_id);
    self.db_meta.retain(|(org, _), _| *org != org_id);
    self.db_by_name.retain(|(org, _), _| *org != org_id);
  }

  /// Replaces the org's cached database list from an authoritative scan
  /// while keeping loaded per-database object rows resident.
  pub(crate) fn apply_org_dbs(&mut self, org_id: OrgId, db_li: Vec<DatabaseMeta>) {
    self.clear_org_db_index(org_id);
    for db in db_li {
      self.insert_database_meta(org_id, db);
    }
    self.mark_org_dbs_loaded(org_id);
  }

  /// Drops the org name mapping and the database-list residency mark.
  ///
  /// Resident database descriptors and object rows stay untouched: an org
  /// control-plane change does not rewrite the objects of its databases, and
  /// the next reload or `apply_org_dbs` replaces the descriptors atomically.
  pub(crate) fn evict_org(&mut self, org_id: OrgId) {
    self.org_dbs_loaded.remove(&org_id);
    self.org_name.remove(&org_id);
    self.org_by_name.retain(|_, id| *id != org_id);
  }

  /// Stable identifiers of every table resident in one database.
  pub fn table_id_li(&self, org_id: OrgId, db_id: DatabaseId) -> Vec<TableId> {
    self
      .table_by_name
      .iter()
      .filter_map(|((org, db, ..), table)| {
        (*org == org_id && *db == db_id).then_some(table.meta.table_id)
      })
      .collect()
  }
}
