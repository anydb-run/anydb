//! Object-level metadata and schema catalog API.

use super::*;

/// Generates the per-kind object catalog CRUD wrappers.
macro_rules! meta_crud {
  ($put:ident, $get:ident, $list:ident, $delete:ident, $kind:expr) => {
    /// Upserts one object descriptor of this kind.
    pub async fn $put(&self, meta: &MetaObject, budget: TimeoutBudget) -> Result<()> {
      self.put_meta_object($kind, meta, budget).await
    }

    /// Loads one object descriptor of this kind.
    pub async fn $get(
      &self,
      tenant_id: TenantId,
      db_id: DatabaseId,
      schema_id: SchemaId,
      object_id: u64,
      budget: TimeoutBudget,
    ) -> Result<Option<MetaObject>> {
      let id = MetaObjectKey::new($kind, tenant_id, db_id, schema_id, object_id);
      self.get_meta_object(id, budget).await
    }

    /// Lists every object descriptor of this kind in one schema.
    pub async fn $list(
      &self,
      tenant_id: TenantId,
      db_id: DatabaseId,
      schema_id: SchemaId,
      budget: TimeoutBudget,
    ) -> Result<Vec<MetaObject>> {
      self
        .list_meta_object_li($kind, tenant_id, db_id, schema_id, budget)
        .await
    }

    /// Deletes one object descriptor of this kind.
    pub async fn $delete(
      &self,
      tenant_id: TenantId,
      db_id: DatabaseId,
      schema_id: SchemaId,
      object_id: u64,
      budget: TimeoutBudget,
    ) -> Result<()> {
      let id = MetaObjectKey::new($kind, tenant_id, db_id, schema_id, object_id);
      self.delete_meta_object(id, budget).await
    }
  };
}

impl<B: KvClient> Catalog<B> {
  /// Registers one object-level metadata row that must not exist yet.
  pub async fn register_meta_object(
    &self,
    kind: MetaKind,
    meta: &MetaObject,
    budget: TimeoutBudget,
  ) -> Result<()> {
    self
      .write_meta_object(kind, meta, Some(Assertion::NotExist), budget)
      .await
  }

  /// Replaces one existing object-level metadata row.
  pub async fn update_meta_object(
    &self,
    kind: MetaKind,
    meta: &MetaObject,
    budget: TimeoutBudget,
  ) -> Result<()> {
    self
      .write_meta_object(kind, meta, Some(Assertion::Exist), budget)
      .await
  }

  /// Upserts one object-level metadata row.
  pub async fn put_meta_object(
    &self,
    kind: MetaKind,
    meta: &MetaObject,
    budget: TimeoutBudget,
  ) -> Result<()> {
    self.write_meta_object(kind, meta, None, budget).await
  }

  /// Writes one object-level metadata row with an optional existence fence.
  ///
  /// The parent schema row is read and locked in the same transaction, so an
  /// object write racing a `delete_schema` either conflicts or is removed
  /// instead of leaving an orphan row behind. The database row is only read on
  /// the missing-parent error path, so independent object creations never
  /// serialize on it.
  async fn write_meta_object(
    &self,
    kind: MetaKind,
    meta: &MetaObject,
    assertion: Option<Assertion>,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let start_ts = self.backend.tso().await?;
    self
      .require_parent_schema(meta.tenant_id, meta.db_id, meta.schema_id, start_ts, budget)
      .await?;
    let parent_schema_key =
      schema_key(meta.tenant_id.get(), meta.db_id.get(), meta.schema_id.get());
    let key = meta_object_key(
      kind.table_id(),
      meta.tenant_id.get(),
      meta.db_id.get(),
      meta.schema_id.get(),
      meta.object_id,
    );
    let put = MutationEntry::put(&key, &meta.encode()?);
    let entry = match assertion {
      Some(assertion) => put.with_assertion(assertion),
      None => put,
    };
    // Locking the parent schema makes a concurrent delete conflict with this
    // write instead of leaving a dangling object row; the database row is not
    // touched so independent object creations never serialize on it.
    let mutation_li = vec![MutationEntry::lock(&parent_schema_key), entry];
    self
      .mutate_at(start_ts, mutation_li, &key, budget)
      .await
      .map(|_| ())
  }

  /// Moves one object-level metadata row from `old_schema_id` to
  /// `meta.schema_id` in a single atomic transaction.
  ///
  /// The destination schema row is locked in the same transaction, so a
  /// concurrent `delete_schema` conflicts instead of leaving an orphan or
  /// losing the move.
  pub async fn move_meta_object(
    &self,
    kind: MetaKind,
    old_schema_id: SchemaId,
    meta: &MetaObject,
    budget: TimeoutBudget,
  ) -> Result<()> {
    if old_schema_id == meta.schema_id {
      return self.put_meta_object(kind, meta, budget).await;
    }
    let start_ts = self.backend.tso().await?;
    self
      .require_parent_schema(meta.tenant_id, meta.db_id, meta.schema_id, start_ts, budget)
      .await?;
    let dst_schema_key = schema_key(meta.tenant_id.get(), meta.db_id.get(), meta.schema_id.get());
    let old_key = meta_object_key(
      kind.table_id(),
      meta.tenant_id.get(),
      meta.db_id.get(),
      old_schema_id.get(),
      meta.object_id,
    );
    let new_key = meta_object_key(
      kind.table_id(),
      meta.tenant_id.get(),
      meta.db_id.get(),
      meta.schema_id.get(),
      meta.object_id,
    );
    let mutation_li = vec![
      MutationEntry::lock(&dst_schema_key),
      MutationEntry::delete(&old_key),
      MutationEntry::put(&new_key, &meta.encode()?),
    ];
    self
      .mutate_at(start_ts, mutation_li, &new_key, budget)
      .await
      .map(|_| ())
  }

  /// Loads one object-level metadata row.
  pub async fn get_meta_object(
    &self,
    id: MetaObjectKey,
    budget: TimeoutBudget,
  ) -> Result<Option<MetaObject>> {
    let key = meta_object_key(
      id.kind.table_id(),
      id.tenant_id.get(),
      id.db_id.get(),
      id.schema_id.get(),
      id.object_id,
    );
    let Some(raw) = self.get_raw(&key, budget).await? else {
      return Ok(None);
    };
    let meta = MetaObject::decode(&raw)?;
    if meta.object_id != id.object_id || meta.schema_id != id.schema_id {
      return Err(Error::CorruptValue);
    }
    Ok(Some(meta))
  }

  /// Lists every object-level row of one schema in key order.
  pub async fn list_meta_object_li(
    &self,
    kind: MetaKind,
    tenant_id: TenantId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    budget: TimeoutBudget,
  ) -> Result<Vec<MetaObject>> {
    let ts = self.backend.tso().await?;
    self
      .list_meta_object_li_at(kind, (tenant_id, db_id, schema_id), Tso::new(ts), budget)
      .await
  }

  /// Lists every object-level row of one schema at an existing snapshot.
  pub async fn list_meta_object_li_at(
    &self,
    kind: MetaKind,
    scope: (TenantId, DatabaseId, SchemaId),
    ts: Tso,
    budget: TimeoutBudget,
  ) -> Result<Vec<MetaObject>> {
    let (tenant_id, db_id, schema_id) = scope;
    let begin = meta_object_schema_prefix(
      kind.table_id(),
      tenant_id.get(),
      db_id.get(),
      schema_id.get(),
    );
    let end = strinc(&begin).ok_or(Error::CorruptKey)?;
    let pair_li = self.scan_at(&begin, &end, ts.get(), budget).await?;
    let mut object_li = Vec::with_capacity(pair_li.len());
    for (_, raw) in pair_li {
      object_li.push(MetaObject::decode(&raw)?);
    }
    Ok(object_li)
  }

  /// Lists every object-level row of `kind` across one database in key order.
  pub async fn list_meta_object_db_li(
    &self,
    kind: MetaKind,
    tenant_id: TenantId,
    db_id: DatabaseId,
    budget: TimeoutBudget,
  ) -> Result<Vec<MetaObject>> {
    let ts = self.backend.tso().await?;
    self
      .list_meta_object_db_li_at(kind, tenant_id, db_id, Tso::new(ts), budget)
      .await
  }

  /// Lists every object-level row of `kind` across one database at an existing
  /// snapshot.
  pub async fn list_meta_object_db_li_at(
    &self,
    kind: MetaKind,
    tenant_id: TenantId,
    db_id: DatabaseId,
    ts: Tso,
    budget: TimeoutBudget,
  ) -> Result<Vec<MetaObject>> {
    let begin = meta_object_db_prefix(kind.table_id(), tenant_id.get(), db_id.get());
    let end = strinc(&begin).ok_or(Error::CorruptKey)?;
    let pair_li = self.scan_at(&begin, &end, ts.get(), budget).await?;
    let mut object_li = Vec::with_capacity(pair_li.len());
    for (key, raw) in pair_li {
      let Some((key_tenant, key_db, ..)) = parse_meta_object_key(kind.table_id(), &key) else {
        return Err(Error::CorruptKey);
      };
      if key_tenant != tenant_id.get() || key_db != db_id.get() {
        return Err(Error::CorruptKey);
      }
      let meta = MetaObject::decode(&raw)?;
      if meta.tenant_id != tenant_id || meta.db_id != db_id {
        return Err(Error::CorruptValue);
      }
      object_li.push(meta);
    }
    Ok(object_li)
  }

  /// Deletes one object-level metadata row.
  pub async fn delete_meta_object(&self, id: MetaObjectKey, budget: TimeoutBudget) -> Result<()> {
    let key = meta_object_key(
      id.kind.table_id(),
      id.tenant_id.get(),
      id.db_id.get(),
      id.schema_id.get(),
      id.object_id,
    );
    self.delete_raw_li(&[key], budget).await
  }

  /// Registers one schema row that must not exist yet.
  pub async fn register_schema(&self, meta: &MetaObject, budget: TimeoutBudget) -> Result<()> {
    self
      .write_schema(meta, Some(Assertion::NotExist), budget)
      .await
  }

  /// Replaces one existing schema row.
  pub async fn update_schema(&self, meta: &MetaObject, budget: TimeoutBudget) -> Result<()> {
    self
      .write_schema(meta, Some(Assertion::Exist), budget)
      .await
  }

  /// Upserts one schema row.
  pub async fn put_schema(&self, meta: &MetaObject, budget: TimeoutBudget) -> Result<()> {
    self.write_schema(meta, None, budget).await
  }

  /// Writes one schema row with an optional existence fence.
  ///
  /// The parent database row is read and locked in the same transaction, so a
  /// schema write racing a `delete_database` either conflicts or is removed
  /// instead of leaving an orphan row behind.
  async fn write_schema(
    &self,
    meta: &MetaObject,
    assertion: Option<Assertion>,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let start_ts = self.backend.tso().await?;
    let db_row_key = db_key(meta.tenant_id.get(), meta.db_id.get());
    if self.get_at(&db_row_key, start_ts, budget).await?.is_none() {
      return Err(Error::DatabaseNotFound {
        tenant_id: meta.tenant_id,
        db_id: meta.db_id,
      });
    }
    let key = schema_key(meta.tenant_id.get(), meta.db_id.get(), meta.schema_id.get());
    let put = MutationEntry::put(&key, &meta.encode()?);
    let entry = match assertion {
      Some(assertion) => put.with_assertion(assertion),
      None => put,
    };
    let mutation_li = vec![MutationEntry::lock(&db_row_key), entry];
    self
      .mutate_at(start_ts, mutation_li, &key, budget)
      .await
      .map(|_| ())
  }

  /// Loads one schema row.
  pub async fn get_schema(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    budget: TimeoutBudget,
  ) -> Result<Option<MetaObject>> {
    let key = schema_key(tenant_id.get(), db_id.get(), schema_id.get());
    let Some(raw) = self.get_raw(&key, budget).await? else {
      return Ok(None);
    };
    let meta = MetaObject::decode(&raw)?;
    if meta.schema_id != schema_id || meta.db_id != db_id {
      return Err(Error::CorruptValue);
    }
    Ok(Some(meta))
  }

  /// Lists every schema row of one database in key order.
  pub async fn list_schema_li(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    budget: TimeoutBudget,
  ) -> Result<Vec<MetaObject>> {
    let ts = self.backend.tso().await?;
    self
      .list_schema_li_at(tenant_id, db_id, Tso::new(ts), budget)
      .await
  }

  /// Lists every schema row of one database at an existing snapshot.
  pub async fn list_schema_li_at(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    ts: Tso,
    budget: TimeoutBudget,
  ) -> Result<Vec<MetaObject>> {
    let begin = schema_db_prefix(tenant_id.get(), db_id.get());
    let end = strinc(&begin).ok_or(Error::CorruptKey)?;
    let pair_li = self.scan_at(&begin, &end, ts.get(), budget).await?;
    let mut schema_li = Vec::with_capacity(pair_li.len());
    for (key, raw) in pair_li {
      let (key_tenant, key_db, _) = parse_schema_key(&key).ok_or(Error::CorruptKey)?;
      if key_tenant != tenant_id.get() || key_db != db_id.get() {
        return Err(Error::CorruptKey);
      }
      schema_li.push(MetaObject::decode(&raw)?);
    }
    Ok(schema_li)
  }

  /// Deletes one schema row plus every object-level catalog row it owns.
  ///
  /// Every object table is scanned at one `start_ts` and the schema row is
  /// deleted in the same transaction, so a concurrent object write that locked
  /// the schema row conflicts instead of leaving an orphan.
  pub async fn delete_schema(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let start_ts = self.backend.tso().await?;
    let key = schema_key(tenant_id.get(), db_id.get(), schema_id.get());
    let mut mutation_li = vec![MutationEntry::delete(&key)];
    for table_id in SYS_META_VIEW..META_OBJECT_TABLE_END {
      let begin =
        meta_object_schema_prefix(table_id, tenant_id.get(), db_id.get(), schema_id.get());
      let end = strinc(&begin).ok_or(Error::CorruptKey)?;
      for (row_key, _) in self.scan_at(&begin, &end, start_ts, budget).await? {
        mutation_li.push(MutationEntry::delete(&row_key));
      }
    }
    self.mutate_at(start_ts, mutation_li, &key, budget).await?;
    // The commit removed every descriptor below the schema, so resident
    // entries and name hints of this schema must not survive the call.
    self
      .cache
      .remove_schema(tenant_id.get(), db_id.get(), schema_id.get());
    Ok(())
  }

  meta_crud!(
    put_view,
    get_view,
    list_view_li,
    delete_view,
    MetaKind::View
  );
  meta_crud!(
    put_seq,
    get_seq,
    list_seq_li,
    delete_seq,
    MetaKind::Sequence
  );
  meta_crud!(
    put_enum,
    get_enum,
    list_enum_li,
    delete_enum,
    MetaKind::Enum
  );
  meta_crud!(
    put_policy,
    get_policy,
    list_policy_li,
    delete_policy,
    MetaKind::Policy
  );
  meta_crud!(
    put_trigger,
    get_trigger,
    list_trigger_li,
    delete_trigger,
    MetaKind::Trigger
  );
  meta_crud!(
    put_publication,
    get_publication,
    list_publication_li,
    delete_publication,
    MetaKind::Publication
  );
  meta_crud!(
    put_subscription,
    get_subscription,
    list_subscription_li,
    delete_subscription,
    MetaKind::Subscription
  );
  meta_crud!(
    put_extension,
    get_extension,
    list_extension_li,
    delete_extension,
    MetaKind::Extension
  );
}
