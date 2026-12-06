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
  async fn write_meta_object(
    &self,
    kind: MetaKind,
    meta: &MetaObject,
    assertion: Option<Assertion>,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let key = meta_object_key(
      kind.table_id(),
      meta.tenant_id.get(),
      meta.db_id.get(),
      meta.schema_id.get(),
      meta.object_id,
    );
    let put = MutationEntry::put(&key, &meta.encode()?);
    let mutation_li = vec![match assertion {
      Some(assertion) => put.with_assertion(assertion),
      None => put,
    }];
    self.mutate(mutation_li, &key, budget).await.map(|_| ())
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
    let begin = meta_object_prefix(
      kind.table_id(),
      tenant_id.get(),
      db_id.get(),
      schema_id.get(),
    );
    let end = strinc(&begin).ok_or(Error::CorruptKey)?;
    let pair_li = self.scan_raw(begin, end, budget).await?;
    let mut object_li = Vec::with_capacity(pair_li.len());
    for (_, raw) in pair_li {
      object_li.push(MetaObject::decode(&raw)?);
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
  async fn write_schema(
    &self,
    meta: &MetaObject,
    assertion: Option<Assertion>,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let key = schema_key(meta.tenant_id.get(), meta.db_id.get(), meta.schema_id.get());
    let put = MutationEntry::put(&key, &meta.encode()?);
    let mutation_li = vec![match assertion {
      Some(assertion) => put.with_assertion(assertion),
      None => put,
    }];
    self.mutate(mutation_li, &key, budget).await.map(|_| ())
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
    let begin = schema_db_prefix(tenant_id.get(), db_id.get());
    let end = strinc(&begin).ok_or(Error::CorruptKey)?;
    let pair_li = self.scan_raw(begin, end, budget).await?;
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

  /// Deletes one schema row.
  pub async fn delete_schema(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let key = schema_key(tenant_id.get(), db_id.get(), schema_id.get());
    self.delete_raw_li(&[key], budget).await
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
