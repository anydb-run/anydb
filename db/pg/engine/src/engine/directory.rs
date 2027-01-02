//! Lazy per-database catalog view lookup and mutation.

use super::*;

mod catalog;
mod object;

pub(crate) use catalog::{DdlTouchGuard, DdlTouchSnapshot};

impl DbCatalogDomain {
  /// Inserts or replaces one schema row in this domain.
  pub(super) fn insert_schema_inner(&mut self, schema: SchemaMeta) {
    let sid = schema.schema_id;
    if let Some(prev) = self.schema_map.insert(sid, schema.clone())
      && prev.name != schema.name
    {
      self.schema_by_name.remove(&prev.name);
    }
    if let Some(prev_sid) = self.schema_by_name.insert(schema.name, sid)
      && prev_sid != sid
    {
      self.schema_map.remove(&prev_sid);
    }
  }

  pub(super) fn remove_schema_inner(&mut self, schema_id: SchemaId) -> Option<SchemaMeta> {
    let removed = self.schema_map.remove(&schema_id)?;
    self.schema_by_name.remove(&removed.name);
    Some(removed)
  }

  /// Incoming edges belong to the child. Replacing a parent must leave them intact.
  fn remove_table_by_key(&mut self, key: &TableName) -> Option<EmbedTable> {
    let removed = self.table_by_name.remove(key)?;
    let id = removed.meta.table_id;
    self.table_id_index.remove(&id);
    self.table_phys_index.remove(&removed.meta.phys_table_id);
    for fk in &removed.meta.foreign_key_li {
      if let Some(edges) = self.incoming_fk.get_mut(&fk.ref_table_id) {
        edges.retain(|&(child, _)| child != id);
        if edges.is_empty() {
          self.incoming_fk.remove(&fk.ref_table_id);
        }
      }
    }
    Some(removed)
  }

  /// Removes one table selected by its logical identifier.
  fn remove_table_by_id(&mut self, table_id: TableId) -> Option<EmbedTable> {
    let key = self.table_id_index.get(&table_id)?.clone();
    self.remove_table_by_key(&key)
  }

  /// Inserts one table and maintains every name, id, physical and FK index.
  fn insert_table_inner(&mut self, name: &str, table: EmbedTable) {
    let table_id = table.meta.table_id;
    let key = (table.meta.schema_id, LocalHipStr::from(name));
    self.remove_table_by_key(&key);
    self.remove_table_by_id(table_id);
    self.table_id_index.insert(table_id, key.clone());
    self
      .table_phys_index
      .insert(table.meta.phys_table_id, table_id);
    for (pos, fk) in table.meta.foreign_key_li.iter().enumerate() {
      self
        .incoming_fk
        .entry(fk.ref_table_id)
        .or_default()
        .push((table_id, pos));
    }
    self.table_by_name.insert(key, table);
  }

  /// Clears every object row and index while keeping the database identity.
  pub(super) fn clear_objects(&mut self) {
    self.schema_map.clear();
    self.schema_by_name.clear();
    self.table_by_name.clear();
    self.table_id_index.clear();
    self.table_phys_index.clear();
    self.view_map.clear();
    self.sequence_map.clear();
    self.enum_map.clear();
    self.publication_map.clear();
    self.subscription_map.clear();
    self.incoming_fk.clear();
  }

  /// Resolves an unqualified table name through the secondary name index.
  ///
  /// `public` always wins; otherwise the lowest schema identifier wins, so the
  /// lookup never scans every table of the database.
  fn table_key_of(&self, name: &str) -> Option<TableName> {
    self.table_by_name.resolve_key(name)
  }

  /// Looks up one table by identifier.
  fn table_by_id_of(&self, table_id: TableId) -> Option<&EmbedTable> {
    let key = self.table_id_index.get(&table_id)?;
    self.table_by_name.get(key)
  }
}

impl OrgCatalog {
  /// Returns the domain of one `(org_id, db_id)` pair, creating it on demand.
  #[inline]
  pub(super) fn domain_mut(&mut self, org_id: OrgId, db_id: DatabaseId) -> &mut DbCatalogDomain {
    if !self.db_map.contains_key(&(org_id, db_id)) {
      self.org_domains.entry(org_id).or_default().insert(db_id);
    }
    self.db_map.entry((org_id, db_id)).or_default()
  }

  /// Removes the domain of one `(org_id, db_id)` pair with its org index row.
  pub(super) fn take_domain(
    &mut self,
    org_id: OrgId,
    db_id: DatabaseId,
  ) -> Option<DbCatalogDomain> {
    let domain = self.db_map.remove(&(org_id, db_id))?;
    if let Some(set) = self.org_domains.get_mut(&org_id) {
      set.remove(&db_id);
      if set.is_empty() {
        self.org_domains.remove(&org_id);
      }
    }
    Some(domain)
  }

  /// Returns the domain of one `(org_id, db_id)` pair if present.
  #[inline]
  pub(super) fn domain(&self, org_id: OrgId, db_id: DatabaseId) -> Option<&DbCatalogDomain> {
    self.db_map.get(&(org_id, db_id))
  }
}
