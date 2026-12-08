//! Tenant, database and schema-version API.

use super::*;

/// Maximum number of dependent rows deleted by one bounded transaction.
const DELETE_CHUNK: usize = 512;

impl<B: KvClient> Catalog<B> {
  /// Lists every tenant descriptor persisted in `SYS_META_DB`.
  pub async fn list_tenant_li(&self, budget: TimeoutBudget) -> Result<Vec<TenantMeta>> {
    let begin = tenant_prefix();
    let end = strinc(&begin).ok_or(Error::CorruptKey)?;
    let pair_li = self.scan_raw(begin, end, budget).await?;
    let mut tenant_li = Vec::with_capacity(pair_li.len());
    for (_, raw) in pair_li {
      tenant_li.push(TenantMeta::decode(&raw)?);
    }
    Ok(tenant_li)
  }

  /// Lists every database descriptor belonging to `tenant_id`.
  pub async fn list_database_li(
    &self,
    tenant_id: TenantId,
    budget: TimeoutBudget,
  ) -> Result<Vec<DatabaseMeta>> {
    let begin = db_tenant_prefix(tenant_id.get());
    let end = strinc(&begin).ok_or(Error::CorruptKey)?;
    let pair_li = self.scan_raw(begin, end, budget).await?;
    let mut db_li = Vec::with_capacity(pair_li.len());
    for (_, raw) in pair_li {
      db_li.push(DatabaseMeta::decode(&raw)?);
    }
    Ok(db_li)
  }

  /// Publishes one per-database schema version fence.
  pub async fn put_schema_ver(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    ver: SchemaVer,
    budget: TimeoutBudget,
  ) -> Result<()> {
    self
      .put_raw(
        &schema_ver_key(tenant_id.get(), db_id.get()),
        &ver.encode(),
        budget,
      )
      .await
  }

  /// Loads one per-database schema version fence.
  pub async fn get_schema_ver(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    budget: TimeoutBudget,
  ) -> Result<Option<SchemaVer>> {
    let raw = self
      .get_raw(&schema_ver_key(tenant_id.get(), db_id.get()), budget)
      .await?;
    raw.map(|raw| SchemaVer::decode(&raw)).transpose()
  }

  /// Appends one incremental schema diff record.
  pub async fn put_schema_diff(&self, diff: &SchemaDiff, budget: TimeoutBudget) -> Result<()> {
    self
      .put_raw(&schema_diff_key(diff.version), &diff.encode()?, budget)
      .await
  }

  /// Lists every schema diff record in global version order.
  pub async fn list_schema_diff_li(&self, budget: TimeoutBudget) -> Result<Vec<SchemaDiff>> {
    let begin = schema_diff_prefix();
    let end = strinc(&begin).ok_or(Error::CorruptKey)?;
    let pair_li = self.scan_raw(begin, end, budget).await?;
    let mut diff_li = Vec::with_capacity(pair_li.len());
    for (_, raw) in pair_li {
      diff_li.push(SchemaDiff::decode(&raw)?);
    }
    Ok(diff_li)
  }
  /// Publishes one database descriptor.
  ///
  /// `DatabaseId(0)` is rejected because the tenant row lives in the same
  /// system table with its own marker and must never be overwritten.
  pub async fn register_database(
    &self,
    tenant_id: TenantId,
    meta: &DatabaseMeta,
    budget: TimeoutBudget,
  ) -> Result<()> {
    reject_reserved_db(meta.db_id)?;
    let start_ts = self.backend.tso().await?;
    let tenant_row_key = tenant_key(tenant_id.get());
    let tenant = self
      .get_at(&tenant_row_key, start_ts, budget)
      .await?
      .map(|raw| TenantMeta::decode(&raw))
      .transpose()?;
    let (tenant_ceiling, tenant_max_conn) = tenant_policy(tenant);
    check_ceiling(meta.timeout_ceiling, tenant_ceiling)?;
    check_conn_limit(meta.max_conn, tenant_max_conn)?;
    let db_row_key = db_key(tenant_id.get(), meta.db_id.get());
    let mutation_li = vec![
      MutationEntry::lock(&tenant_row_key),
      MutationEntry::put(&db_row_key, &meta.encode()?).with_assertion(Assertion::NotExist),
    ];
    self
      .mutate_at(start_ts, mutation_li, &db_row_key, budget)
      .await?;
    Ok(())
  }

  /// Loads one database descriptor.
  pub async fn get_database(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    budget: TimeoutBudget,
  ) -> Result<Option<DatabaseMeta>> {
    reject_reserved_db(db_id)?;
    let raw = self
      .get_raw(&db_key(tenant_id.get(), db_id.get()), budget)
      .await?;
    raw.map(|raw| DatabaseMeta::decode(&raw)).transpose()
  }

  /// Deletes one database descriptor plus every schema, object, reverse-OID,
  /// object-level catalog, replication slot and snapshot row that belongs to it.
  ///
  /// The database row is deleted first so a concurrent object creation fails
  /// its parent check instead of leaving an orphan. The dependent rows are then
  /// swept in bounded transactions, so a database with millions of objects
  /// never builds one oversized mutation list or one giant snapshot read.
  pub async fn delete_database(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    budget: TimeoutBudget,
  ) -> Result<()> {
    reject_reserved_db(db_id)?;
    let db_row_key = db_key(tenant_id.get(), db_id.get());
    self.delete_raw_li(&[db_row_key], budget).await?;
    // The per-database version fence is owned by this database and must not
    // survive it.
    let ver_key = schema_ver_key(tenant_id.get(), db_id.get());
    self.delete_raw_li(&[ver_key], budget).await?;
    for begin in [
      schema_db_prefix(tenant_id.get(), db_id.get()),
      obj_db_prefix(tenant_id.get(), db_id.get()),
      oid_db_prefix(tenant_id.get(), db_id.get()),
      repl_slot_prefix(tenant_id.get(), db_id.get()),
      repl_snapshot_prefix(tenant_id.get(), db_id.get()),
    ] {
      self.delete_prefix_chunked(begin, budget).await?;
    }
    for table_id in SYS_META_VIEW..META_OBJECT_TABLE_END {
      let begin = meta_object_db_prefix(table_id, tenant_id.get(), db_id.get());
      self.delete_prefix_chunked(begin, budget).await?;
    }
    loop {
      let diff_begin = schema_diff_prefix();
      let diff_end = strinc(&diff_begin).ok_or(Error::CorruptKey)?;
      let pair_li = self.scan_raw(diff_begin, diff_end, budget).await?;
      let mut key_li = Vec::new();
      for (key, raw) in pair_li {
        let diff = SchemaDiff::decode(&raw)?;
        if diff.tenant_id == tenant_id && diff.db_id == db_id {
          key_li.push(key);
          if key_li.len() == DELETE_CHUNK {
            break;
          }
        }
      }
      if key_li.is_empty() {
        break;
      }
      self.delete_raw_li(&key_li, budget).await?;
      if key_li.len() < DELETE_CHUNK {
        break;
      }
    }
    self.cache.remove_db(tenant_id.get(), db_id.get());
    Ok(())
  }

  /// Deletes every row below `begin` in bounded transactions.
  async fn delete_prefix_chunked(&self, begin: Vec<u8>, budget: TimeoutBudget) -> Result<()> {
    let end = strinc(&begin).ok_or(Error::CorruptKey)?;
    loop {
      let pair_li = self.scan_raw(begin.clone(), end.clone(), budget).await?;
      let key_li: Vec<Vec<u8>> = pair_li
        .into_iter()
        .take(DELETE_CHUNK)
        .map(|(key, _)| key)
        .collect();
      let cnt = key_li.len();
      if cnt == 0 {
        break;
      }
      self.delete_raw_li(&key_li, budget).await?;
      if cnt < DELETE_CHUNK {
        break;
      }
    }
    Ok(())
  }

  /// Publishes one tenant descriptor.
  pub async fn register_tenant(&self, meta: &TenantMeta, budget: TimeoutBudget) -> Result<()> {
    self
      .put_raw(&tenant_key(meta.tenant_id.get()), &meta.encode()?, budget)
      .await
  }

  /// Loads one tenant descriptor.
  pub async fn get_tenant(
    &self,
    tenant_id: TenantId,
    budget: TimeoutBudget,
  ) -> Result<Option<TenantMeta>> {
    let raw = self.get_raw(&tenant_key(tenant_id.get()), budget).await?;
    raw.map(|raw| TenantMeta::decode(&raw)).transpose()
  }

  /// Publishes one database descriptor after checking it against its tenant
  /// in the same snapshot and locking the tenant row against concurrent
  /// tightening.
  pub async fn update_database(
    &self,
    tenant_id: TenantId,
    meta: &DatabaseMeta,
    budget: TimeoutBudget,
  ) -> Result<()> {
    reject_reserved_db(meta.db_id)?;
    let start_ts = self.backend.tso().await?;
    let tenant_row_key = tenant_key(tenant_id.get());
    let tenant = self
      .get_at(&tenant_row_key, start_ts, budget)
      .await?
      .map(|raw| TenantMeta::decode(&raw))
      .transpose()?;
    let (tenant_ceiling, tenant_max_conn) = tenant_policy(tenant);
    check_ceiling(meta.timeout_ceiling, tenant_ceiling)?;
    check_conn_limit(meta.max_conn, tenant_max_conn)?;
    let db_row_key = db_key(tenant_id.get(), meta.db_id.get());
    let mutation_li = vec![
      MutationEntry::lock(&tenant_row_key),
      MutationEntry::put(&db_row_key, &meta.encode()?).with_assertion(Assertion::Exist),
    ];
    self
      .mutate_at(start_ts, mutation_li, &db_row_key, budget)
      .await?;
    Ok(())
  }
}
