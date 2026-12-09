//! Lazy per-database catalog loading and scope-local invalidation.
//!
//! A core never mirrors the whole cluster. The first statement of a session
//! loads exactly the `(tenant_id, db_id)` it names, and every invalidation
//! evicts only the database or table it addresses. Caches of sibling tenants
//! and databases are never touched.

use super::*;
use crate::tier2::{HnswEntrySnapshot, RestoreHooks};

impl EngineCtx {
  /// Monotonic invalidation epoch of one `(tenant_id, db_id)`.
  #[inline]
  pub fn db_epoch(&self, tenant_id: TenantId, db_id: DatabaseId) -> u64 {
    self
      .db_state
      .borrow()
      .get(&(tenant_id, db_id))
      .map_or(0, |state| state.epoch)
  }

  /// Whether one database is already resident in the tenant catalog.
  #[inline]
  pub fn db_loaded(&self, tenant_id: TenantId, db_id: DatabaseId) -> bool {
    self
      .db_state
      .borrow()
      .get(&(tenant_id, db_id))
      .is_some_and(|state| state.loaded)
  }

  /// Advances one database epoch without touching any peer scope.
  pub(crate) fn advance_db_epoch(&self, tenant_id: TenantId, db_id: DatabaseId, floor: u64) -> u64 {
    let mut state = self.db_state.borrow_mut();
    let entry = state.entry((tenant_id, db_id)).or_default();
    entry.epoch = entry.epoch.saturating_add(1).max(floor);
    entry.epoch
  }

  /// Publishes one scoped local DDL invalidation to the other worker cores.
  ///
  /// The local core already mutated its own view, so this only advances the
  /// local epoch and forwards the targeted message. It never evicts local state
  /// and never emits [`CatalogInvalidation::All`].
  pub fn bump_catalog_epoch(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    table_id: Option<TableId>,
  ) -> u64 {
    let msg = match table_id {
      Some(table_id) => CatalogInvalidation::Table {
        tenant_id: tenant_id.get(),
        db_id: db_id.get(),
        schema_id: 0,
        table_id: table_id.get(),
        new_epoch: 0,
      },
      None => CatalogInvalidation::database(tenant_id.get(), db_id.get()),
    };
    let next = self.advance_db_epoch(tenant_id, db_id, 0);
    // The issuing core must apply its own invalidation as well: a retry that
    // still holds the short-lived lease proof must not pass the fence locally.
    self.observe_schema_invalidation(msg);
    if let Some(tx) = self.inv_tx.borrow().as_ref() {
      let _ = tx.try_send(msg);
    }
    next
  }

  /// Loads one database on demand, returning whether it was cold.
  ///
  /// The caller must own no `dir` borrow across the await.
  pub async fn ensure_db_loaded(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    budget: TimeoutBudget,
  ) -> Result<bool> {
    if self.db_loaded(tenant_id, db_id) {
      if self.dir.borrow().database_name(tenant_id, db_id).is_none()
        && let Some(meta) = self.catalog.get_database(tenant_id, db_id, budget).await?
      {
        self.dir.borrow_mut().insert_database_meta(tenant_id, meta);
      }
      return Ok(false);
    }
    let Some(loaded) =
      catalog_store::load_database(&self.catalog, tenant_id, db_id, budget).await?
    else {
      self.evict_db_scope(tenant_id, db_id);
      return Ok(false);
    };
    self.apply_loaded_db(tenant_id, db_id, loaded);
    Ok(true)
  }

  /// Forces one database to reload from storage after a stale-schema retry.
  ///
  /// Loads the fresh catalog snapshot before evicting per-core caches so
  /// concurrent requests on this worker core never observe an empty intermediate
  /// directory across the storage `await`.
  pub async fn reload_db(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    budget: TimeoutBudget,
  ) -> Result<bool> {
    let Some(loaded) =
      catalog_store::load_database(&self.catalog, tenant_id, db_id, budget).await?
    else {
      self.evict_db_scope(tenant_id, db_id);
      return Ok(false);
    };
    let old_table_id_li = self.dir.borrow().table_id_li(tenant_id, db_id);
    {
      let mut store = self.table_store.borrow_mut();
      for table_id in &old_table_id_li {
        store.remove(table_id);
      }
    }
    self.sequence.borrow_mut().clear_db(tenant_id, db_id);
    self.auto_id.0.invalidate_db(tenant_id.get(), db_id.get());
    let _ = self.sys_id.invalidate_db(tenant_id.get(), db_id.get());
    self.apply_loaded_db(tenant_id, db_id, loaded);
    Ok(true)
  }

  /// Populates the tenant database name index used by `pg_database`.
  ///
  /// Only the named tenant is scanned, never the whole cluster. Returns
  /// `true` when the list was fetched from catalog storage.
  pub async fn ensure_tenant_dbs_loaded(
    &self,
    tenant_id: TenantId,
    budget: TimeoutBudget,
  ) -> Result<bool> {
    if self.dir.borrow().tenant_dbs_loaded(tenant_id) {
      return Ok(false);
    }
    let db_li = self.catalog.list_database_li(tenant_id, budget).await?;
    self.dir.borrow_mut().apply_tenant_dbs(tenant_id, db_li);
    Ok(true)
  }

  /// Applies one freshly loaded database, preserving tenant-wide state.
  fn apply_loaded_db(&self, tenant_id: TenantId, db_id: DatabaseId, loaded: LoadedDb) {
    let old_table_id_li: Vec<u64> = self
      .dir
      .borrow()
      .table_id_li(tenant_id, db_id)
      .into_iter()
      .map(|table_id| table_id.get())
      .collect();
    let sequence_changed = self.sequence_spec_changed(tenant_id, db_id, &loaded);
    {
      let mut dir = self.dir.borrow_mut();
      dir.apply_db_loaded(tenant_id, db_id, &loaded);
    }
    self
      .acl
      .borrow_mut()
      .apply_db_loaded(tenant_id, db_id, &loaded.acl);
    {
      let dir = self.dir.borrow();
      self.tier2.restore_db_state(
        tenant_id,
        db_id,
        &old_table_id_li,
        &loaded,
        RestoreHooks {
          resolve_schema: |schema_id| {
            dir
              .schema_by_id(tenant_id, db_id, schema_id)
              .map_or_else(|| String::from("public"), |schema| schema.name.to_string())
          },
          expression_of: |table_id, col_id| {
            dir
              .table_by_id(tenant_id, db_id, TableId::new(table_id))
              .and_then(|table| table.meta.column(col_id))
              .is_none_or(|col| col.pg_type != SqlType::TsVector)
          },
          build_hnsw: |snapshot: &HnswEntrySnapshot| {
            let spec = KvHnsw {
              phys_table_id: snapshot.phys_table_id,
              index_id: IndexId::new(snapshot.index_id),
              scope_id: snapshot.scope_id,
            };
            self
              .try_kv_backend()
              .ok()
              .and_then(|backend| KvHnswIndex::new(backend, spec, snapshot.metric, 4096).ok())
          },
        },
      );
    }
    {
      let mut reg = self.plugin_reg.borrow_mut();
      self.plugin_host.restore_db_ext_li(
        tenant_id,
        db_id,
        &loaded.extension_li,
        &loaded.c_func_li,
        &mut reg,
      );
    }
    if sequence_changed {
      // A changed or removed sequence must not serve a stale cached window.
      // Only this database is dropped, matching the scoped invalidation.
      self.auto_id.0.invalidate_db(tenant_id.get(), db_id.get());
      let _ = self.sys_id.invalidate_db(tenant_id.get(), db_id.get());
    }
    let epoch = self.advance_db_epoch(tenant_id, db_id, 0);
    let mut state = self.db_state.borrow_mut();
    let entry = state.entry((tenant_id, db_id)).or_default();
    entry.epoch = entry.epoch.max(epoch);
    entry.loaded = true;
  }

  /// Whether any persisted sequence of the scope changed or disappeared.
  fn sequence_spec_changed(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    loaded: &LoadedDb,
  ) -> bool {
    let prev_li = self.dir.borrow().persisted_seq_sig_li(tenant_id, db_id);
    if prev_li.is_empty() {
      return false;
    }
    let next_li: Vec<SequenceSpecSig> = loaded
      .sequence_li
      .iter()
      .map(SequenceSpecSig::from_entry)
      .collect();
    prev_li.iter().any(|prev| !next_li.contains(prev))
  }

  /// Evicts schema/object metadata of one database without dropping live AutoId
  /// windows (used for `InvalidationKey::Schema` where sequence spec diffs are
  /// checked on reload).
  pub(crate) fn evict_db_metadata(&self, tenant_id: TenantId, db_id: DatabaseId) {
    self.evict_db_inner(tenant_id, db_id, DbEvictMode::SchemaOnly);
  }

  /// Evicts database metadata and descriptor while keeping live AutoId windows.
  ///
  /// Used for non-drop database invalidations (`CREATE DATABASE`, `ALTER
  /// DATABASE`, `SYS_META_OID` / `SYS_SCHEMA_VER` updates) so delayed CDC
  /// echoes never wipe freshly reserved identity/sequence batches.
  pub(crate) fn evict_db_keep_autoid(&self, tenant_id: TenantId, db_id: DatabaseId) {
    self.evict_db_inner(tenant_id, db_id, DbEvictMode::MetadataAndDescriptor);
  }

  /// Evicts one database from every per-core cache and marks it cold.
  pub(crate) fn evict_db_scope(&self, tenant_id: TenantId, db_id: DatabaseId) {
    self.evict_db_inner(tenant_id, db_id, DbEvictMode::Full);
  }

  fn evict_db_inner(&self, tenant_id: TenantId, db_id: DatabaseId, mode: DbEvictMode) {
    let table_id_li = self.dir.borrow().table_id_li(tenant_id, db_id);
    {
      let mut dir = self.dir.borrow_mut();
      match mode {
        DbEvictMode::SchemaOnly => dir.evict_db_metadata(tenant_id, db_id),
        DbEvictMode::MetadataAndDescriptor => dir.evict_db_descriptor(tenant_id, db_id),
        DbEvictMode::Full => dir.evict_db(tenant_id, db_id),
      }
    }
    {
      let mut store = self.table_store.borrow_mut();
      for table_id in &table_id_li {
        store.remove(table_id);
      }
    }
    self.sequence.borrow_mut().clear_db(tenant_id, db_id);
    self.tier2.evict_db_scope(tenant_id, db_id);
    for table_id in &table_id_li {
      self.tier2.evict_table(tenant_id, db_id, table_id.get());
    }
    {
      // An empty restore removes both extensions and C handlers of the scope,
      // which is what an invalidation or a pre-reload eviction requires.
      let mut reg = self.plugin_reg.borrow_mut();
      self
        .plugin_host
        .restore_db_ext_li(tenant_id, db_id, &[], &[], &mut reg);
    }
    if matches!(mode, DbEvictMode::Full) {
      self.auto_id.0.invalidate_db(tenant_id.get(), db_id.get());
      let _ = self.sys_id.invalidate_db(tenant_id.get(), db_id.get());
    }
    let mut state = self.db_state.borrow_mut();
    let entry = state.entry((tenant_id, db_id)).or_default();
    entry.loaded = false;
  }

  /// Evicts one table from every per-core cache, including its AutoId windows.
  pub(crate) fn evict_table_scope(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    table_id: TableId,
  ) {
    self.evict_table_inner(tenant_id, db_id, table_id, true);
  }

  /// Evicts one table descriptor while keeping live AutoId windows.
  pub(crate) fn evict_table_metadata(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    table_id: TableId,
  ) {
    self.evict_table_inner(tenant_id, db_id, table_id, false);
  }

  fn evict_table_inner(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    table_id: TableId,
    drop_autoid: bool,
  ) {
    self
      .dir
      .borrow_mut()
      .evict_table(tenant_id, db_id, table_id);
    self.table_store.borrow_mut().remove(&table_id);
    self.tier2.evict_table(tenant_id, db_id, table_id.get());
    if drop_autoid {
      self
        .auto_id
        .0
        .invalidate_table(tenant_id.get(), db_id.get(), table_id.get());
      let _ = self
        .sys_id
        .invalidate_table(tenant_id.get(), db_id.get(), table_id.get());
    }
    let mut state = self.db_state.borrow_mut();
    let entry = state.entry((tenant_id, db_id)).or_default();
    entry.loaded = false;
  }
}

/// Scope of per-core database cache eviction.
#[derive(Clone, Copy)]
enum DbEvictMode {
  /// Drop schema objects only; keep database descriptor and AutoId windows.
  SchemaOnly,
  /// Drop schema objects and database descriptor; keep AutoId windows.
  MetadataAndDescriptor,
  /// Drop everything including persisted sequence specs and AutoId windows.
  Full,
}
