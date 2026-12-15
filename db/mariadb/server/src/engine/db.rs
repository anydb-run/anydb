//! Database lifecycle, dialect normalization and catalog synchronization.

use super::*;

impl<B: KvClient> MariaDbEngine<B> {
  /// Looks up one resident database of `tenant_id` by name.
  pub fn database(&self, tenant_id: TenantId, name: &str) -> Option<DatabaseMeta> {
    self.dir.borrow().database(tenant_id, name).cloned()
  }

  /// Resolves one database of `tenant_id` by name via at most two catalog point
  /// lookups inside a single snapshot, updating the local directory when found.
  ///
  /// # Errors
  ///
  /// Returns the catalog lookup failure.
  pub async fn fetch_database(
    &self,
    tenant_id: TenantId,
    name: &str,
    budget: TimeoutBudget,
  ) -> SqlResult<Option<DatabaseMeta>> {
    let normalized = normalize_db_name_with_mode(name, self.lower_case_table_names);
    let meta = self
      .catalog
      .get_database_by_name(tenant_id, normalized.as_ref(), budget)
      .await
      .map_err(catalog_err)?;
    if let Some(ref found) = meta {
      self
        .dir
        .borrow_mut()
        .ingest_database(tenant_id, found.clone());
    }
    Ok(meta)
  }

  /// Ensures `name` exists for `tenant_id`, creating it on first use.
  ///
  /// # Errors
  ///
  /// Returns the catalog failure when the database row cannot be created.
  pub async fn ensure_database(
    &self,
    tenant_id: TenantId,
    name: &str,
    budget: TimeoutBudget,
  ) -> SqlResult<DatabaseMeta> {
    if let Some(existing) = self.database(tenant_id, name) {
      return Ok(existing);
    }
    self.ensure_tenant(tenant_id, budget).await?;
    if let Some(existing) = self.database(tenant_id, name) {
      return Ok(existing);
    }
    self.create_database(tenant_id, name, true, budget).await?;
    if let Some(existing) = self.database(tenant_id, name) {
      return Ok(existing);
    }
    self
      .fetch_database(tenant_id, name, budget)
      .await?
      .ok_or_else(|| SqlErr::internal("database vanished after creation"))
  }

  /// Creates one database unless it already exists.
  ///
  /// # Errors
  ///
  /// Returns `1007` when the database exists and `if_not_exists` is unset.
  pub async fn create_database(
    &self,
    tenant_id: TenantId,
    name: &str,
    if_not_exists: bool,
    budget: TimeoutBudget,
  ) -> SqlResult<()> {
    let normalized = normalize_db_name_with_mode(name, self.lower_case_table_names);
    let stored_name = if self.lower_case_table_names == 1 {
      normalized.as_ref()
    } else {
      name
    };
    self.ensure_tenant(tenant_id, budget).await?;
    if self.database(tenant_id, name).is_some() {
      if if_not_exists {
        return Ok(());
      }
      return Err(database_exists_err(name));
    }
    let db_id = self
      .sys_id
      .next_database_id(now_ms(), budget)
      .await
      .map_err(auto_err)?;
    let owner_role_id = self
      .sys_id
      .next_role_id(tenant_id, EngineKind::MariaDb, now_ms(), budget)
      .await
      .map_err(auto_err)?;
    let schema_id = SchemaId::new(db_id.get());
    let meta = DatabaseMeta {
      pg_oid: 0,
      db_id,
      owner_role_id,
      name: LocalHipStr::from(stored_name),
      datlocale: LocalHipStr::from("en_US"),
      datlocprovider: 'i',
      encoding: 33,
      collate: LocalHipStr::from("utf8mb4_general_ci"),
      ctype: LocalHipStr::from("utf8mb4_general_ci"),
      timeout_ceiling: TimeoutCeiling::default(),
      max_conn: 0,
      is_template: false,
      allow_connections: true,
    };
    let tenant_policy = self.load_tenant_policy(tenant_id, budget).await?;
    match self
      .catalog
      .register_database_named_ts(tenant_id, &meta, normalized.as_ref(), tenant_policy, budget)
      .await
    {
      Ok(_) => {}
      Err(CatalogError::DatabaseExists { .. }) if if_not_exists => {
        if let Some(existing) = self
          .catalog
          .get_database_by_name(tenant_id, normalized.as_ref(), budget)
          .await
          .map_err(catalog_err)?
        {
          self.dir.borrow_mut().ingest_database(tenant_id, existing);
        }
        return Ok(());
      }
      Err(CatalogError::DatabaseExists { .. }) => return Err(database_exists_err(name)),
      Err(err) => return Err(catalog_err(err)),
    }
    let schema = MetaObject {
      tenant_id,
      db_id,
      schema_id,
      object_id: schema_id.get(),
      name: LocalHipStr::from(stored_name),
      pg_oid: 0,
      version: 1,
      payload: Vec::new(),
    };
    if let Err(err) = self.catalog.register_schema(&schema, budget).await {
      // Roll back the descriptor and unique name key so a failed creation
      // never blocks a later retry under the same database name.
      let _ = self.catalog.delete_database(tenant_id, db_id, budget).await;
      return Err(catalog_err(err));
    }
    self.dir.borrow_mut().ingest_database(tenant_id, meta);
    Ok(())
  }

  /// Atomically renames one database and updates the local directory cache.
  ///
  /// # Errors
  ///
  /// Returns `1049` when the source database is missing or `1007` when the
  /// target database already exists.
  pub async fn rename_database(
    &self,
    tenant_id: TenantId,
    old_name: &str,
    new_name: &str,
    budget: TimeoutBudget,
  ) -> SqlResult<DatabaseMeta> {
    let old_norm = normalize_db_name_with_mode(old_name, self.lower_case_table_names);
    let new_norm = normalize_db_name_with_mode(new_name, self.lower_case_table_names);
    let stored_new = if self.lower_case_table_names == 1 {
      new_norm.as_ref()
    } else {
      new_name
    };
    let Some(old_meta) = self
      .catalog
      .get_database_by_name(tenant_id, old_norm.as_ref(), budget)
      .await
      .map_err(catalog_err)?
    else {
      return Err(unknown_database_err(old_name));
    };
    let tenant_policy = self.load_tenant_policy(tenant_id, budget).await?;
    let updated = self
      .catalog
      .rename_database(
        RenameDatabaseReq {
          tenant_id,
          db_id: old_meta.db_id,
          new_name: stored_new,
          new_normalized_name: new_norm.as_ref(),
          tenant_policy,
        },
        budget,
      )
      .await
      .map_err(|err| match err {
        CatalogError::DatabaseExists { .. } => database_exists_err(new_name),
        CatalogError::DatabaseNotFound { .. } => unknown_database_err(old_name),
        other => catalog_err(other),
      })?;
    self
      .dir
      .borrow_mut()
      .rename_database(tenant_id, updated.clone());
    Ok(updated)
  }

  /// Drops one database and every table it owns.
  ///
  /// # Errors
  ///
  /// Returns `1008` when the database is missing and `if_exists` is unset.
  pub async fn drop_database(
    &self,
    tenant_id: TenantId,
    name: &str,
    if_exists: bool,
    budget: TimeoutBudget,
  ) -> SqlResult<()> {
    self.ensure_tenant(tenant_id, budget).await?;
    let Some(meta) = self.database(tenant_id, name) else {
      if if_exists {
        return Ok(());
      }
      return Err(SqlErr::new(
        1008,
        "HY000",
        format!("Can't drop database '{name}'; database doesn't exist"),
      ));
    };
    self
      .catalog
      .delete_database(tenant_id, meta.db_id, budget)
      .await
      .map_err(catalog_err)?;
    let mut dir = self.dir.borrow_mut();
    dir
      .db_li_mut()
      .retain(|(tenant, item)| *tenant != tenant_id || item.db_id != meta.db_id);
    dir.remove_db(meta.db_id);
    Ok(())
  }

  /// Loads the tenant ceiling and connection policy for database admission.
  async fn load_tenant_policy(
    &self,
    tenant_id: TenantId,
    budget: TimeoutBudget,
  ) -> SqlResult<Option<TenantPolicy>> {
    let tenant = self
      .tenant_store
      .get_tenant(tenant_id, budget)
      .await
      .map_err(|err| SqlErr::internal(format!("tenant failure: {err}")))?;
    Ok(tenant.map(|tenant| TenantPolicy::new(tenant.timeout_ceiling, tenant.max_conn)))
  }
}

/// Native MariaDB `1007` duplicate-database diagnostic.
fn database_exists_err(name: &str) -> SqlErr {
  SqlErr::new(
    1007,
    "HY000",
    format!("Can't create database '{name}'; database exists"),
  )
}

/// Native MariaDB `1049` unknown-database diagnostic.
fn unknown_database_err(name: &str) -> SqlErr {
  SqlErr::new(1049, "42000", format!("Unknown database '{name}'"))
}
