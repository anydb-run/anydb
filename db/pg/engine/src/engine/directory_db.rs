//! Lazy per-database catalog eviction and restore.

use core::ops::Index;

use anydb_plan::PolicyMeta;

use super::*;
use crate::catalog_store::LoadedSchema;

impl IndexedTableMap {
  pub(super) fn get(&self, key: &TableName) -> Option<&EmbedTable> {
    self.entries.get(key)
  }

  pub(super) fn get_mut(&mut self, key: &TableName) -> Option<&mut EmbedTable> {
    self.entries.get_mut(key)
  }

  pub(super) fn iter(&self) -> impl Iterator<Item = (&TableName, &EmbedTable)> {
    self.entries.iter()
  }

  pub(super) fn values(&self) -> impl Iterator<Item = &EmbedTable> {
    self.entries.values()
  }

  pub(super) fn values_mut(&mut self) -> impl Iterator<Item = &mut EmbedTable> {
    self.entries.values_mut()
  }

  pub(super) fn insert(&mut self, key: TableName, table: EmbedTable) -> Option<EmbedTable> {
    let schema_id = key.0;
    let name = key.1.clone();
    let prev = self.entries.insert(key, table);
    if prev.is_none() {
      let li = self.by_name.entry(name).or_default();
      if !li.contains(&schema_id) {
        li.push(schema_id);
      }
    }
    prev
  }

  pub(super) fn remove(&mut self, key: &TableName) -> Option<EmbedTable> {
    let removed = self.entries.remove(key)?;
    if let Some(li) = self.by_name.get_mut(&key.1) {
      li.retain(|sid| *sid != key.0);
      if li.is_empty() {
        self.by_name.remove(&key.1);
      }
    }
    Some(removed)
  }

  pub(super) fn clear(&mut self) {
    self.entries.clear();
    self.by_name.clear();
  }

  /// Resolves an unqualified table name via `by_name`, preferring `public`.
  pub(super) fn resolve_key(&self, name: &str) -> Option<TableName> {
    let hip = LocalHipStr::from(name);
    let default_key = (DEFAULT_SCHEMA_ID, hip.clone());
    if self.entries.contains_key(&default_key) {
      return Some(default_key);
    }
    let min_sid = self.by_name.get(&hip)?.iter().copied().min()?;
    Some((min_sid, hip))
  }
}

impl Index<&TableName> for IndexedTableMap {
  type Output = EmbedTable;

  fn index(&self, key: &TableName) -> &Self::Output {
    &self.entries[key]
  }
}

impl IndexedEnumMap {
  pub(super) fn get(&self, key: &TableName) -> Option<&EnumTypeMeta> {
    self.entries.get(key)
  }

  pub(super) fn values(&self) -> impl Iterator<Item = &EnumTypeMeta> {
    self.entries.values()
  }

  pub(super) fn get_by_oid(&self, oid: u32) -> Option<&EnumTypeMeta> {
    let key = self.by_oid.get(&oid)?;
    self.entries.get(key)
  }

  pub(super) fn insert(&mut self, key: TableName, entry: EnumTypeMeta) -> Option<EnumTypeMeta> {
    if let Some(prev) = self.entries.get(&key) {
      if prev.pg_oid != entry.pg_oid && self.by_oid.get(&prev.pg_oid) == Some(&key) {
        self.by_oid.remove(&prev.pg_oid);
      }
      if prev.array_oid != 0
        && prev.array_oid != entry.array_oid
        && self.by_oid.get(&prev.array_oid) == Some(&key)
      {
        self.by_oid.remove(&prev.array_oid);
      }
    }
    self.by_oid.insert(entry.pg_oid, key.clone());
    if entry.array_oid != 0 {
      self.by_oid.insert(entry.array_oid, key.clone());
    }
    self.entries.insert(key, entry)
  }

  pub(super) fn remove(&mut self, key: &TableName) -> Option<EnumTypeMeta> {
    let removed = self.entries.remove(key)?;
    if self.by_oid.get(&removed.pg_oid) == Some(key) {
      self.by_oid.remove(&removed.pg_oid);
    }
    if removed.array_oid != 0 && self.by_oid.get(&removed.array_oid) == Some(key) {
      self.by_oid.remove(&removed.array_oid);
    }
    Some(removed)
  }

  pub(super) fn retain<F: FnMut(&TableName, &mut EnumTypeMeta) -> bool>(&mut self, mut keep: F) {
    let by_oid = &mut self.by_oid;
    self.entries.retain(|k, entry| {
      let ok = keep(k, entry);
      if !ok {
        if by_oid.get(&entry.pg_oid) == Some(k) {
          by_oid.remove(&entry.pg_oid);
        }
        if entry.array_oid != 0 && by_oid.get(&entry.array_oid) == Some(k) {
          by_oid.remove(&entry.array_oid);
        }
      }
      ok
    });
  }

  pub(super) fn clear(&mut self) {
    self.entries.clear();
    self.by_oid.clear();
  }
}

impl OrgCatalog {
  /// Replaces the subscription rows of one resident database generation.
  ///
  /// Returns `false` when the database is not resident, so a CDC reconcile
  /// never creates an empty catalog domain just to publish subscriptions.
  pub(crate) fn replace_subscriptions(
    &mut self,
    org_id: OrgId,
    db_id: DatabaseId,
    entry_li: &[SubscriptionEntry],
  ) -> bool {
    let Some(domain) = self.db_map.get_mut(&(org_id, db_id)) else {
      return false;
    };
    domain.subscription_map.clear();
    for entry in entry_li {
      domain
        .subscription_map
        .insert(LocalHipStr::from(entry.name.as_str()), entry.clone());
    }
    true
  }

  /// Whether one subscription generation is still present and enabled.
  ///
  /// The inbound worker checks this before every replicated write so a local
  /// or reloaded directory generation that dropped or disabled `pg_oid` never
  /// receives late rows from an obsolete connection.
  #[must_use]
  pub(crate) fn subscription_enabled_by_oid(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    pg_oid: u32,
  ) -> bool {
    self.domain(org_id, db_id).is_some_and(|domain| {
      domain
        .subscription_map
        .values()
        .any(|entry| entry.pg_oid == pg_oid && entry.enabled)
    })
  }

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
    if let Some(domain) = self.db_map.get_mut(&(org_id, db_id)) {
      for tid in domain.table_id_index.keys() {
        if self.table_org_db.get(tid) == Some(&(org_id, db_id)) {
          self.table_org_db.remove(tid);
        }
      }
      domain.clear_objects();
    }
  }

  /// Updates one resident database descriptor after a catalog rename.
  pub fn rename_database(&mut self, org_id: OrgId, meta: DatabaseMeta) {
    self.insert_database_meta(org_id, meta);
  }

  /// Evicts one database and every object row it owns.
  pub(crate) fn evict_db(&mut self, org_id: OrgId, db_id: DatabaseId) {
    let _ = self.drop_database(org_id, db_id);
  }

  /// Clears cached database names and descriptors of one org without
  /// disturbing loaded per-database objects.
  fn clear_org_db_index(&mut self, org_id: OrgId) {
    if let Some(names) = self.db_names_by_org.remove(&org_id) {
      for (db_id, name) in names {
        self.db_by_name.remove(&(org_id, name));
        if let Some(domain) = self.db_map.get_mut(&(org_id, db_id)) {
          domain.name = None;
          domain.meta = None;
        }
      }
    }
  }

  fn org_db_list_matches(&self, org_id: OrgId, db_li: &[DatabaseMeta]) -> bool {
    self.database_li(org_id).count() == db_li.len()
      && db_li
        .iter()
        .all(|db| self.database_meta(org_id, db.db_id) == Some(db))
  }

  /// Replaces the org's cached database list from an authoritative scan
  /// while keeping loaded per-database object rows resident.
  ///
  /// Returns `true` when the resident database descriptors changed.
  pub(crate) fn apply_org_dbs(&mut self, org_id: OrgId, db_li: Vec<DatabaseMeta>) -> bool {
    let changed = !self.org_db_list_matches(org_id, &db_li);
    self.clear_org_db_index(org_id);
    for db in db_li {
      let _ = self.insert_database_meta_inner(org_id, db);
    }
    self.mark_org_dbs_loaded(org_id);
    if changed {
      self.bump_org_dbs_epoch(org_id);
    }
    changed
  }

  /// Whether this directory still holds the org database list or any database entry.
  #[inline]
  pub fn has_org_resident(&self, org_id: OrgId) -> bool {
    self.org_dbs_loaded(org_id) || self.org_domains.contains_key(&org_id)
  }

  /// Drops the org name mapping and the database-list residency mark.
  ///
  /// Resident database descriptors and object rows stay untouched: an org
  /// control-plane change does not rewrite the objects of its databases, and
  /// the next reload or `apply_org_dbs` replaces the descriptors atomically.
  pub(crate) fn evict_org(&mut self, org_id: OrgId) {
    self.org_dbs_loaded.remove(&org_id);
    self.evict_org_names(org_id);
  }

  /// Drops cached name <-> id entries of one org in O(1).
  ///
  /// The two name indexes stay a bijection, so the org's current name is the
  /// only reverse lookup needed; no other tenant row is visited. The root org
  /// additionally answers to the routing alias inserted by `mount_org`, which
  /// is removed here as well.
  pub fn evict_org_names(&mut self, org_id: OrgId) {
    if let Some(name) = self.org_name.remove(&org_id)
      && self.org_by_name.get(&name) == Some(&org_id)
    {
      self.org_by_name.remove(&name);
    }
    let alias = LocalHipStr::from("default");
    if self.org_by_name.get(&alias) == Some(&org_id) {
      self.org_by_name.remove(&alias);
    }
  }

  /// Drops every cached org name <-> id entry.
  pub(crate) fn clear_all_org_names(&mut self) {
    self.org_name.clear();
    self.org_by_name.clear();
  }

  /// Stable identifiers of every table resident in one database.
  pub fn table_id_li(&self, org_id: OrgId, db_id: DatabaseId) -> Vec<TableId> {
    self
      .domain(org_id, db_id)
      .into_iter()
      .flat_map(|domain| domain.table_by_name.values())
      .map(|table| table.meta.table_id)
      .collect()
  }

  /// Applies one point-loaded table descriptor.
  ///
  /// The caller has already attached the table's resident policy list. The
  /// directory replaces any previous descriptor with the same identifier and
  /// updates the reverse foreign-key index.
  pub(crate) fn apply_table_loaded(&mut self, org_id: OrgId, db_id: DatabaseId, table: EmbedTable) {
    let name = table.meta.name.to_string();
    self.insert_table(org_id, db_id, name, table);
  }

  /// Replaces one schema and every non-table object it owns from a scoped load.
  ///
  /// Tables are refreshed by their own table-level events, so this only updates
  /// schema rows, views, sequences, enums, publications, subscriptions and the
  /// row-security policy lists attached to resident tables.
  pub(crate) fn apply_schema_loaded(
    &mut self,
    org_id: OrgId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    loaded: &LoadedSchema,
  ) {
    let Some(domain) = self.db_map.get_mut(&(org_id, db_id)) else {
      return;
    };
    match &loaded.schema {
      Some(schema) => domain.insert_schema_inner(schema.clone()),
      None => {
        domain.remove_schema_inner(schema_id);
      }
    }
    domain.view_map.retain(|(sid, _), _| *sid != schema_id);
    domain.sequence_map.retain(|(sid, _), _| *sid != schema_id);
    domain.enum_map.retain(|(sid, _), _| *sid != schema_id);
    if schema_id == DEFAULT_SCHEMA_ID {
      domain.publication_map.clear();
      domain.subscription_map.clear();
    }
    for entry in &loaded.view_li {
      let key = (entry.meta.schema_id, entry.meta.name.clone());
      domain.view_map.insert(key, entry.clone());
    }
    for entry in &loaded.sequence_li {
      let key = (entry.meta.schema_id, entry.meta.name.clone());
      domain.sequence_map.insert(key, entry.clone());
    }
    for item in &loaded.enum_li {
      let key = (item.schema_id, item.name.clone());
      domain.enum_map.insert(key, item.clone());
    }
    for entry in &loaded.pub_li {
      domain
        .publication_map
        .insert(LocalHipStr::from(entry.name.as_str()), entry.clone());
    }
    for entry in &loaded.sub_li {
      domain
        .subscription_map
        .insert(LocalHipStr::from(entry.name.as_str()), entry.clone());
    }
    let mut policy_map: HashMap<TableId, Vec<PolicyMeta>> = HashMap::default();
    for item in &loaded.policy_li {
      policy_map
        .entry(item.policy_meta.table_id)
        .or_default()
        .push(item.policy_meta.clone());
    }
    for table in domain.table_by_name.values_mut() {
      if table.meta.schema_id == schema_id {
        table.policy_li = policy_map.remove(&table.meta.table_id).unwrap_or_default();
      } else if let Some(policy_li) = policy_map.remove(&table.meta.table_id) {
        table.policy_li = policy_li;
      }
    }
  }
}
