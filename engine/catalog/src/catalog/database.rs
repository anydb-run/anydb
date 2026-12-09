//! Tenant, database and schema-version API.

use anydb_base::Tso;

use super::*;

/// Maximum number of dependent rows deleted by one bounded transaction.
const DELETE_CHUNK: usize = 512;

impl<B: KvClient> Catalog<B> {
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
      .put_raw(
        &schema_diff_key(diff.tenant_id.get(), diff.db_id.get(), diff.version),
        &diff.encode()?,
        budget,
      )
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
    tenant_policy: Option<TenantPolicy>,
    budget: TimeoutBudget,
  ) -> Result<()> {
    self
      .register_database_ts(tenant_id, meta, tenant_policy, budget)
      .await
      .map(|_| ())
  }

  /// Publishes one database descriptor and returns its commit timestamp.
  pub async fn register_database_ts(
    &self,
    tenant_id: TenantId,
    meta: &DatabaseMeta,
    tenant_policy: Option<TenantPolicy>,
    budget: TimeoutBudget,
  ) -> Result<Tso> {
    reject_reserved_db(meta.db_id)?;
    let (tenant_ceiling, tenant_max_conn) = tenant_policy
      .map_or((TimeoutCeiling::default(), 0), |policy| {
        (policy.timeout_ceiling, policy.max_conn)
      });
    check_ceiling(meta.timeout_ceiling, tenant_ceiling)?;
    check_conn_limit(meta.max_conn, tenant_max_conn)?;
    let db_row_key = db_key(tenant_id.get(), meta.db_id.get());
    let mutation_li =
      vec![MutationEntry::put(&db_row_key, &meta.encode()?).with_assertion(Assertion::NotExist)];
    self
      .mutate(mutation_li, &db_row_key, budget)
      .await
      .map(Tso::new)
  }

  /// Loads one database descriptor.
  pub async fn get_database(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    budget: TimeoutBudget,
  ) -> Result<Option<DatabaseMeta>> {
    Ok(self.get_database_with_ts(tenant_id, db_id, budget).await?.0)
  }

  /// Loads one database descriptor together with the storage snapshot timestamp.
  pub async fn get_database_with_ts(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    budget: TimeoutBudget,
  ) -> Result<(Option<DatabaseMeta>, Tso)> {
    reject_reserved_db(db_id)?;
    let ts = self.backend.tso().await?;
    let raw = self
      .get_at(&db_key(tenant_id.get(), db_id.get()), ts, budget)
      .await?;
    let meta = raw.map(|raw| DatabaseMeta::decode(&raw)).transpose()?;
    Ok((meta, Tso::new(ts)))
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
    self
      .delete_database_ts(tenant_id, db_id, budget)
      .await
      .map(|_| ())
  }

  /// Deletes one database descriptor and its owned namespace rows, returning
  /// the commit timestamp of the descriptor deletion.
  pub async fn delete_database_ts(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    budget: TimeoutBudget,
  ) -> Result<Tso> {
    reject_reserved_db(db_id)?;
    let db_row_key = db_key(tenant_id.get(), db_id.get());
    let drop_ts = Tso::new(
      self
        .mutate(
          vec![MutationEntry::delete(&db_row_key)],
          &db_row_key,
          budget,
        )
        .await?,
    );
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
      schema_diff_db_prefix(tenant_id.get(), db_id.get()),
    ] {
      self.delete_prefix_chunked(begin, budget).await?;
    }
    for table_id in SYS_META_VIEW..META_OBJECT_TABLE_END {
      let begin = meta_object_db_prefix(table_id, tenant_id.get(), db_id.get());
      self.delete_prefix_chunked(begin, budget).await?;
    }
    self.cache.remove_db(tenant_id.get(), db_id.get());
    Ok(drop_ts)
  }

  /// Deletes every row below `begin` in bounded transactions.
  ///
  /// Each round issues one bounded range scan at a fresh snapshot, so a
  /// namespace with millions of keys never materializes more than
  /// [`DELETE_CHUNK`] rows in memory.
  async fn delete_prefix_chunked(&self, begin: Vec<u8>, budget: TimeoutBudget) -> Result<()> {
    let end = strinc(&begin).ok_or(Error::CorruptKey)?;
    loop {
      let ts = self.backend.tso().await?;
      let pair_li = self
        .backend
        .scan(ScanReq {
          begin: begin.clone(),
          end: end.clone(),
          limit: DELETE_CHUNK as u32,
          ts,
          mode: ReadMode::Leader,
          busy_threshold_ms: 0,
          not_fill_cache: true,
          request_source: REQUEST_SOURCE.into(),
          budget,
          now: Instant::now(),
        })
        .await?;
      let key_li: Vec<Vec<u8>> = pair_li.into_iter().map(|(key, _)| key).collect();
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

  /// Publishes one database descriptor after checking it against its tenant
  /// policy.
  pub async fn update_database(
    &self,
    tenant_id: TenantId,
    meta: &DatabaseMeta,
    tenant_policy: Option<TenantPolicy>,
    budget: TimeoutBudget,
  ) -> Result<()> {
    reject_reserved_db(meta.db_id)?;
    let (tenant_ceiling, tenant_max_conn) = tenant_policy
      .map_or((TimeoutCeiling::default(), 0), |policy| {
        (policy.timeout_ceiling, policy.max_conn)
      });
    check_ceiling(meta.timeout_ceiling, tenant_ceiling)?;
    check_conn_limit(meta.max_conn, tenant_max_conn)?;
    let db_row_key = db_key(tenant_id.get(), meta.db_id.get());
    let mutation_li =
      vec![MutationEntry::put(&db_row_key, &meta.encode()?).with_assertion(Assertion::Exist)];
    self
      .mutate(mutation_li, &db_row_key, budget)
      .await
      .map(|_| ())
  }
}
