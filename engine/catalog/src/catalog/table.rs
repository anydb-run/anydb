//! Table and OID point-lookup API.

use super::*;

impl<B: KvClient> Catalog<B> {
  /// Registers a user OID pointing at one logical object.
  ///
  /// Bootstrap OIDs (`1..=16383`) are rejected here, so a caller can never
  /// silently overwrite a builtin object.
  pub async fn register_oid(
    &self,
    oid: u32,
    target: TableKey,
    budget: TimeoutBudget,
  ) -> Result<()> {
    if !is_user_oid(oid) {
      return Err(Error::ReservedOid { oid });
    }
    let key = oid_key(target.tenant_id, target.db_id, oid);
    let value = oid_value(
      target.tenant_id,
      target.db_id,
      target.schema_id,
      target.table_id,
    );
    // A reverse-OID row is independent state: it never reads the database or
    // schema row, so it must not serialize on the database parent key.
    let mutation_li = vec![MutationEntry::put(&key, &value)];
    self.mutate(mutation_li, &key, budget).await.map(|_| ())
  }

  /// Resolves a user OID to its exact object key.
  pub async fn lookup_oid(
    &self,
    tenant_id: u64,
    db_id: u64,
    oid: u32,
    budget: TimeoutBudget,
  ) -> Result<Option<Vec<u8>>> {
    self.get_raw(&oid_key(tenant_id, db_id, oid), budget).await
  }

  /// Publishes one full table descriptor and its reverse OID row atomically.
  pub async fn register_table(
    &self,
    meta: &TableMeta,
    catalog_epoch: u64,
    budget: TimeoutBudget,
  ) -> Result<()> {
    self
      .register_table_with_ext(meta, catalog_epoch, &TableExtList::default(), budget)
      .await
  }

  /// Publishes one table descriptor with its dialect extension records.
  ///
  /// A zero `pg_oid` marks a non-PG engine object, so no reverse OID row is
  /// written and MariaDB/Oracle can reuse the same catalog.
  pub async fn register_table_with_ext(
    &self,
    meta: &TableMeta,
    catalog_epoch: u64,
    ext_li: &TableExtList,
    budget: TimeoutBudget,
  ) -> Result<()> {
    self
      .write_table_with_ext(
        meta,
        catalog_epoch,
        ext_li,
        Some(Assertion::NotExist),
        budget,
      )
      .await
  }

  /// Upserts one table descriptor with its dialect extension records.
  pub async fn put_table_with_ext(
    &self,
    meta: &TableMeta,
    catalog_epoch: u64,
    ext_li: &TableExtList,
    budget: TimeoutBudget,
  ) -> Result<()> {
    self
      .write_table_with_ext(meta, catalog_epoch, ext_li, None, budget)
      .await
  }

  /// Moves one table descriptor to `meta.schema_id`, updating its reverse OID
  /// row atomically in the same transaction.
  pub async fn move_table_with_ext(
    &self,
    src_schema: SchemaId,
    meta: &TableMeta,
    catalog_epoch: u64,
    ext_li: &TableExtList,
    budget: TimeoutBudget,
  ) -> Result<()> {
    self
      .move_table_bundle((src_schema, catalog_epoch), meta, ext_li, &[], budget)
      .await
  }

  /// Moves one table descriptor together with dependent metadata objects in a
  /// single atomic transaction.
  ///
  /// `src` carries the source schema and the catalog epoch of the move.
  /// `meta_move_li` carries policy, trigger and other object rows whose
  /// `schema_id` is the destination schema; each row is deleted from
  /// `src_schema` and written to its own `schema_id`.
  pub async fn move_table_bundle(
    &self,
    src: (SchemaId, u64),
    meta: &TableMeta,
    ext_li: &TableExtList,
    meta_move_li: &[(MetaKind, MetaObject)],
    budget: TimeoutBudget,
  ) -> Result<()> {
    let (src_schema, catalog_epoch) = src;
    if src_schema == meta.schema_id {
      return self
        .put_table_with_ext(meta, catalog_epoch, ext_li, budget)
        .await;
    }
    validate_table(meta)?;
    for (_, obj) in meta_move_li {
      if obj.tenant_id != meta.tenant_id || obj.db_id != meta.db_id {
        return Err(Error::CorruptValue);
      }
    }
    let start_ts = self.backend.tso().await?;
    self
      .require_parent_schema(meta.tenant_id, meta.db_id, meta.schema_id, start_ts, budget)
      .await?;
    let old_key = TableKey::new(meta.tenant_id, meta.db_id, src_schema, meta.table_id);
    let new_key = TableKey::new(meta.tenant_id, meta.db_id, meta.schema_id, meta.table_id);
    let observed = self.cache.observed_epoch(new_key);
    let dst_schema_key = schema_key(meta.tenant_id.get(), meta.db_id.get(), meta.schema_id.get());
    let old_obj = obj_key(
      meta.tenant_id.get(),
      meta.db_id.get(),
      src_schema.get(),
      meta.table_id.get(),
    );
    let new_obj = obj_key(
      meta.tenant_id.get(),
      meta.db_id.get(),
      meta.schema_id.get(),
      meta.table_id.get(),
    );
    let mut mutation_li = vec![
      MutationEntry::lock(&dst_schema_key),
      MutationEntry::delete(&old_obj),
      MutationEntry::put(&new_obj, &meta.encode_with_ext(catalog_epoch, ext_li)?)
        .with_assertion(Assertion::NotExist),
    ];
    if meta.pg_oid != 0 {
      mutation_li.push(MutationEntry::put(
        &oid_key(meta.tenant_id.get(), meta.db_id.get(), meta.pg_oid),
        &oid_value(
          meta.tenant_id.get(),
          meta.db_id.get(),
          meta.schema_id.get(),
          meta.table_id.get(),
        ),
      ));
    }
    for (kind, obj) in meta_move_li {
      let old_meta = meta_object_key(
        kind.table_id(),
        obj.tenant_id.get(),
        obj.db_id.get(),
        src_schema.get(),
        obj.object_id,
      );
      let new_meta = meta_object_key(
        kind.table_id(),
        obj.tenant_id.get(),
        obj.db_id.get(),
        obj.schema_id.get(),
        obj.object_id,
      );
      mutation_li.push(MutationEntry::delete(&old_meta));
      mutation_li.push(MutationEntry::put(&new_meta, &obj.encode()?));
    }
    self
      .mutate_at(start_ts, mutation_li, &new_obj, budget)
      .await?;
    self.cache.remove(old_key);
    let _ = self
      .cache
      .put_with_ext_if_fresh(meta.clone(), ext_li.clone(), observed);
    Ok(())
  }

  /// Deletes one table descriptor plus its reverse OID row, then evicts cache.
  pub async fn delete_table(
    &self,
    key: TableKey,
    pg_oid: u32,
    budget: TimeoutBudget,
  ) -> Result<()> {
    self.delete_table_bundle(key, pg_oid, &[], budget).await
  }

  /// Deletes one table descriptor, its reverse OID row, and every dependent
  /// metadata object in a single atomic transaction.
  pub async fn delete_table_bundle(
    &self,
    key: TableKey,
    pg_oid: u32,
    meta_del_li: &[(MetaKind, u64)],
    budget: TimeoutBudget,
  ) -> Result<()> {
    let (tenant_id, db_id, schema_id, table_id) = key.typed();
    let start_ts = self.backend.tso().await?;
    let obj = obj_key(
      tenant_id.get(),
      db_id.get(),
      schema_id.get(),
      table_id.get(),
    );
    let mut mutation_li = vec![MutationEntry::delete(&obj)];
    if pg_oid != 0 {
      mutation_li.push(MutationEntry::delete(&oid_key(
        tenant_id.get(),
        db_id.get(),
        pg_oid,
      )));
    }
    for (kind, object_id) in meta_del_li {
      mutation_li.push(MutationEntry::delete(&meta_object_key(
        kind.table_id(),
        tenant_id.get(),
        db_id.get(),
        schema_id.get(),
        *object_id,
      )));
    }
    self.mutate_at(start_ts, mutation_li, &obj, budget).await?;
    self
      .cache
      .remove(TableKey::new(tenant_id, db_id, schema_id, table_id));
    Ok(())
  }

  /// Writes one table descriptor and its reverse OID row under `start_ts`.
  async fn write_table_with_ext(
    &self,
    meta: &TableMeta,
    catalog_epoch: u64,
    ext_li: &TableExtList,
    assertion: Option<Assertion>,
    budget: TimeoutBudget,
  ) -> Result<()> {
    validate_table(meta)?;
    let start_ts = self.backend.tso().await?;
    self
      .require_parent_schema(meta.tenant_id, meta.db_id, meta.schema_id, start_ts, budget)
      .await?;
    let key = TableKey::new(meta.tenant_id, meta.db_id, meta.schema_id, meta.table_id);
    let observed = self.cache.observed_epoch(key);
    let obj = obj_key(
      meta.tenant_id.get(),
      meta.db_id.get(),
      meta.schema_id.get(),
      meta.table_id.get(),
    );
    // Locking the parent schema row prevents a write-skew orphan: a concurrent
    // `delete_database` that removes this schema now conflicts with the object
    // write instead of observing a snapshot without this table.
    let parent_schema = schema_key(meta.tenant_id.get(), meta.db_id.get(), meta.schema_id.get());
    let put_obj = MutationEntry::put(&obj, &meta.encode_with_ext(catalog_epoch, ext_li)?);
    let entry = match assertion {
      Some(assertion) => put_obj.with_assertion(assertion),
      None => put_obj,
    };
    let mut mutation_li = vec![MutationEntry::lock(&parent_schema), entry];
    if meta.pg_oid != 0 {
      mutation_li.push(MutationEntry::put(
        &oid_key(meta.tenant_id.get(), meta.db_id.get(), meta.pg_oid),
        &oid_value(
          meta.tenant_id.get(),
          meta.db_id.get(),
          meta.schema_id.get(),
          meta.table_id.get(),
        ),
      ));
    }
    self.mutate_at(start_ts, mutation_li, &obj, budget).await?;
    let _ = self
      .cache
      .put_with_ext_if_fresh(meta.clone(), ext_li.clone(), observed);
    Ok(())
  }

  /// Loads one full table descriptor, serving hot entries from the L1 cache.
  pub async fn get_table(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    table_id: TableId,
    budget: TimeoutBudget,
  ) -> Result<Option<TableMeta>> {
    Ok(
      self
        .get_table_with_ext(tenant_id, db_id, schema_id, table_id, budget)
        .await?
        .map(|(meta, _)| meta),
    )
  }

  /// Loads one full table descriptor together with its dialect extensions.
  pub async fn get_table_with_ext(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    table_id: TableId,
    budget: TimeoutBudget,
  ) -> Result<Option<(TableMeta, TableExtList)>> {
    let key = TableKey::new(tenant_id, db_id, schema_id, table_id);
    if let Some(cached) = self.cache.get_cached(key) {
      return Ok(Some(((*cached.meta).clone(), cached.ext_li.clone())));
    }
    let observed = self.cache.observed_epoch(key);
    let raw = self
      .get_raw(
        &obj_key(
          tenant_id.get(),
          db_id.get(),
          schema_id.get(),
          table_id.get(),
        ),
        budget,
      )
      .await?;
    let Some(raw) = raw else {
      return Ok(None);
    };
    let (meta, ext_li) = TableMeta::decode_with_ext(&raw)?;
    let _ = self
      .cache
      .put_with_ext_if_fresh(meta.clone(), ext_li.clone(), observed);
    Ok(Some((meta, ext_li)))
  }

  /// Loads one table descriptor as a shared handle without a deep copy.
  pub async fn get_table_rc(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    table_id: TableId,
    budget: TimeoutBudget,
  ) -> Result<Option<Rc<TableMeta>>> {
    let key = TableKey::new(tenant_id, db_id, schema_id, table_id);
    if let Some(cached) = self.cache.get_cached(key) {
      return Ok(Some(Rc::clone(&cached.meta)));
    }
    let observed = self.cache.observed_epoch(key);
    let raw = self
      .get_raw(
        &obj_key(
          tenant_id.get(),
          db_id.get(),
          schema_id.get(),
          table_id.get(),
        ),
        budget,
      )
      .await?;
    let Some(raw) = raw else {
      return Ok(None);
    };
    let (meta, ext_li) = TableMeta::decode_with_ext(&raw)?;
    let cached = Rc::new(CachedTable::new(meta, ext_li));
    // A concurrent invalidation may reject the install after this load already
    // observed a consistent snapshot. The caller still gets that snapshot, just
    // as `get_table_with_ext` does, instead of a spurious "table not found".
    let _ = self.cache.put_rc_if_fresh(Rc::clone(&cached), observed);
    Ok(Some(Rc::clone(&cached.meta)))
  }

  /// Resolves one table name through the lazy name cache.
  ///
  /// A cold miss scans the schema namespace once and records both the resolved
  /// identifier and the absence of a name, so a repeated lookup of a missing
  /// table never rescans the directory.
  pub async fn lookup_table_by_name(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    name: &str,
    budget: TimeoutBudget,
  ) -> Result<Option<TableMeta>> {
    match self
      .cache
      .name_lookup(tenant_id.get(), db_id.get(), schema_id.get(), name)
    {
      Some(Some(table_id)) => {
        return self
          .get_table(tenant_id, db_id, schema_id, table_id, budget)
          .await;
      }
      Some(None) => return Ok(None),
      None => {}
    }
    // Capture the name-hint generation before the scan. A committed DDL that
    // clears the hints while this scan is in flight must not be hidden by a
    // stale positive or negative entry written afterwards.
    let generation = self.cache.name_generation();
    let begin = obj_schema_prefix(tenant_id.get(), db_id.get(), schema_id.get());
    let end = strinc(&begin).ok_or(Error::CorruptKey)?;
    let pair_li = self.scan_raw(begin, end, budget).await?;
    for (_, raw) in pair_li {
      let meta = TableMeta::decode(&raw)?;
      if meta.name.as_str() == name {
        self.cache.name_remember_if_generation(
          (tenant_id.get(), db_id.get(), schema_id.get(), name),
          meta.table_id,
          generation,
        );
        return Ok(Some(meta));
      }
    }
    self.cache.name_remember_absent_if_generation(
      (tenant_id.get(), db_id.get(), schema_id.get(), name),
      generation,
    );
    Ok(None)
  }

  /// Lists every table descriptor belonging to `(tenant_id, db_id)`.
  pub async fn list_table_li(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    budget: TimeoutBudget,
  ) -> Result<Vec<TableMeta>> {
    let begin = obj_db_prefix(tenant_id.get(), db_id.get());
    let end = strinc(&begin).ok_or(Error::CorruptKey)?;
    let pair_li = self.scan_raw(begin, end, budget).await?;
    let mut table_li = Vec::with_capacity(pair_li.len());
    for (_, raw) in pair_li {
      table_li.push(TableMeta::decode(&raw)?);
    }
    Ok(table_li)
  }

  /// Lists every table descriptor together with its dialect extensions inside `(tenant_id, db_id)`.
  pub async fn list_table_with_ext_li(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    budget: TimeoutBudget,
  ) -> Result<Vec<(TableMeta, TableExtList)>> {
    let ts = self.backend.tso().await?;
    self
      .list_table_with_ext_li_at(tenant_id, db_id, Tso::new(ts), budget)
      .await
  }

  /// Lists every table descriptor together with its dialect extensions at an
  /// existing snapshot.
  pub async fn list_table_with_ext_li_at(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    ts: Tso,
    budget: TimeoutBudget,
  ) -> Result<Vec<(TableMeta, TableExtList)>> {
    let begin = obj_db_prefix(tenant_id.get(), db_id.get());
    let end = strinc(&begin).ok_or(Error::CorruptKey)?;
    let pair_li = self.scan_at(&begin, &end, ts.get(), budget).await?;
    let mut table_li = Vec::with_capacity(pair_li.len());
    for (_, raw) in pair_li {
      table_li.push(TableMeta::decode_with_ext(&raw)?);
    }
    Ok(table_li)
  }
}
