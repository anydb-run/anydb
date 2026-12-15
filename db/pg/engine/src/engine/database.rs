//! Database creation, point lookup, atomic rename and creation rollback.

use super::*;

impl<B: KvClient> EngineCtx<B> {
  /// Ensures one database exists, creating it with `owner_role_id` when missing.
  ///
  /// # Errors
  ///
  /// Returns the catalog read or write failure.
  pub async fn ensure_database(
    &self,
    tenant_id: TenantId,
    name: &str,
    owner_role_id: RoleId,
  ) -> Result<DatabaseMeta> {
    let normalized = normalize_db_name(name);
    let (meta_opt, read_ts) = self
      .catalog
      .kv
      .get_database_by_name_with_ts(tenant_id, normalized, TimeoutBudget::empty())
      .await?;
    if let Some(meta) = meta_opt {
      return self
        .restore_existing_database(tenant_id, meta, read_ts)
        .await;
    }
    match self
      .create_database(tenant_id, normalized, owner_role_id)
      .await
    {
      Ok(meta) => Ok(meta),
      Err(Error::Catalog(cat)) if matches!(cat.as_ref(), CatalogError::DatabaseExists { .. }) => {
        let (meta_opt, read_ts) = self
          .catalog
          .kv
          .get_database_by_name_with_ts(tenant_id, normalized, TimeoutBudget::empty())
          .await?;
        let Some(meta) = meta_opt else {
          return Err(Error::Catalog(cat));
        };
        self
          .restore_existing_database(tenant_id, meta, read_ts)
          .await
      }
      Err(err) => Err(err),
    }
  }

  /// Restores local directory state and the default `public` schema for an
  /// existing database observed at `read_ts`.
  async fn restore_existing_database(
    &self,
    tenant_id: TenantId,
    meta: DatabaseMeta,
    read_ts: Tso,
  ) -> Result<DatabaseMeta> {
    // The storage row proves the database exists again. Any resident scope of
    // a previous generation (whose `DatabaseDropped` CDC event is still in
    // flight) must be evicted before this metadata is restored. Recording the
    // existence TSO before the schema probe awaits keeps the fence ahead of
    // that delayed drop for the whole restore.
    self.evict_stale_db_gen(tenant_id, meta.db_id);
    self.record_db_created(tenant_id, meta.db_id, read_ts);
    let public_schema = SchemaMeta {
      schema_id: DEFAULT_SCHEMA_ID,
      db_id: meta.db_id,
      name: LocalHipStr::from("public"),
      owner_role_id: meta.owner_role_id,
    };
    if self
      .catalog
      .kv
      .get_schema(
        tenant_id,
        meta.db_id,
        DEFAULT_SCHEMA_ID,
        TimeoutBudget::empty(),
      )
      .await?
      .is_none()
    {
      catalog_store::persist_schema_row(
        &self.catalog.kv,
        tenant_id,
        &public_schema,
        TimeoutBudget::empty(),
      )
      .await?;
    }
    let db_id = meta.db_id;
    self
      .catalog
      .dir
      .borrow_mut()
      .insert_database_meta(tenant_id, meta.clone());
    self.invalidate_pg_db_cache(tenant_id, db_id);
    self
      .catalog
      .dir
      .borrow_mut()
      .clear_tenant_dbs_loaded(tenant_id);
    Ok(meta)
  }

  /// Creates one database under an existing tenant.
  ///
  /// # Errors
  ///
  /// Returns the catalog write failure.
  pub async fn create_database(
    &self,
    tenant_id: TenantId,
    name: &str,
    owner_role_id: RoleId,
  ) -> Result<DatabaseMeta> {
    self
      .create_database_budget(tenant_id, name, owner_role_id, TimeoutBudget::empty())
      .await
  }

  /// Creates one database under an explicit statement budget.
  pub async fn create_database_budget(
    &self,
    tenant_id: TenantId,
    name: &str,
    owner_role_id: RoleId,
    budget: TimeoutBudget,
  ) -> Result<DatabaseMeta> {
    let normalized = normalize_db_name(name);
    let mut db_id = DatabaseId::new(seed_id(&format!("{}.db", tenant_id.get()), normalized));
    let mut meta = DatabaseMeta {
      pg_oid: seed_oid(normalized),
      db_id,
      owner_role_id,
      name: LocalHipStr::from(normalized),
      datlocale: LocalHipStr::from("C"),
      datlocprovider: 'c',
      encoding: 6,
      collate: LocalHipStr::from("C"),
      ctype: LocalHipStr::from("C"),
      timeout_ceiling: TimeoutCeiling::default(),
      max_conn: 0,
      is_template: false,
      allow_connections: true,
    };
    let tenant = self
      .tenant_store()?
      .get_tenant(tenant_id, budget)
      .await?
      .map(|tenant| TenantPolicy::new(tenant.timeout_ceiling, tenant.max_conn));
    let create_ts = match self
      .catalog
      .kv
      .register_database_named_ts(tenant_id, &meta, normalized, tenant, budget)
      .await
    {
      Ok(ts) => ts,
      Err(CatalogError::Kv(err)) if is_cas_conflict(&err) => {
        // A renamed database can still hold the seeded id while its old name
        // is free; allocate a fresh id when the row belongs to another name.
        if self
          .catalog
          .kv
          .get_database(tenant_id, db_id, budget)
          .await?
          .is_some()
        {
          db_id = self
            .catalog
            .sys_id
            .next_database_id(now_ms(), budget)
            .await?;
          meta.db_id = db_id;
          self
            .catalog
            .kv
            .register_database_named_ts(tenant_id, &meta, normalized, tenant, budget)
            .await?
        } else {
          return Err(CatalogError::Kv(err).into());
        }
      }
      Err(err) => return Err(err.into()),
    };
    // The deterministic id was reusable as soon as the previous row vanished,
    // so a remote drop not yet delivered by CDC can still be resident here.
    self.evict_stale_db_gen(tenant_id, db_id);
    // Record the existence TSO before the public-schema write awaits. A
    // `DatabaseDropped` delivered across that await must observe the new
    // generation as newer instead of briefly evicting the fresh database.
    self.record_db_created(tenant_id, db_id, create_ts);
    let public_schema = SchemaMeta {
      schema_id: DEFAULT_SCHEMA_ID,
      db_id,
      name: LocalHipStr::from("public"),
      owner_role_id,
    };
    if let Err(err) =
      catalog_store::persist_schema_row(&self.catalog.kv, tenant_id, &public_schema, budget).await
    {
      // Roll back the descriptor and unique name key so a failed creation
      // never blocks a retry with the same database name.
      let _ = self
        .catalog
        .kv
        .delete_database_ts(tenant_id, db_id, budget)
        .await;
      self.evict_stale_db_gen(tenant_id, db_id);
      return Err(err);
    }
    {
      let mut dir = self.catalog.dir.borrow_mut();
      dir.insert_database_meta(tenant_id, meta.clone());
      dir.insert_schema(tenant_id, public_schema);
      dir.clear_tenant_dbs_loaded(tenant_id);
    }
    self.invalidate_pg_db_cache(tenant_id, db_id);
    let _ = self.bump_catalog_epoch(tenant_id, db_id, None);
    Ok(meta)
  }

  /// Atomically renames one database and updates the local directory cache.
  ///
  /// # Errors
  ///
  /// Returns the catalog conflict or storage failure.
  pub async fn rename_database_budget(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    new_name: &str,
    budget: TimeoutBudget,
  ) -> Result<DatabaseMeta> {
    let normalized = normalize_db_name(new_name);
    let tenant = self
      .tenant_store()?
      .get_tenant(tenant_id, budget)
      .await?
      .map(|tenant| TenantPolicy::new(tenant.timeout_ceiling, tenant.max_conn));
    let (updated, _) = self
      .catalog
      .kv
      .rename_database_ts(
        RenameDatabaseReq {
          tenant_id,
          db_id,
          new_name: normalized,
          new_normalized_name: normalized,
          tenant_policy: tenant,
        },
        budget,
      )
      .await?;
    {
      let mut dir = self.catalog.dir.borrow_mut();
      dir.rename_database(tenant_id, updated.clone());
      dir.clear_tenant_dbs_loaded(tenant_id);
    }
    self.invalidate_pg_db_cache(tenant_id, db_id);
    let _ = self.bump_catalog_epoch(tenant_id, db_id, None);
    Ok(updated)
  }
}
