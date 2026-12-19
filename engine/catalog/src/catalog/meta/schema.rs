use super::*;

impl<B: KvClient> Catalog<B> {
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
    let db_row_key = db_key(meta.org_id.get(), meta.db_id.get());
    if self.get_at(&db_row_key, start_ts, budget).await?.is_none() {
      return Err(Error::DatabaseNotFound {
        org_id: meta.org_id,
        db_id: meta.db_id,
      });
    }
    let key = schema_key(meta.org_id.get(), meta.db_id.get(), meta.schema_id.get());
    let mut old_name_to_delete = None;
    let mut write_name = true;
    if assertion != Some(Assertion::NotExist)
      && let Some(old_raw) = self.get_at(&key, start_ts, budget).await?
    {
      let old_meta = MetaObject::decode(&old_raw)?;
      if !old_meta.name.eq_ignore_ascii_case(meta.name.as_str()) {
        old_name_to_delete = Some(meta_name_key(
          meta.org_id.get(),
          meta.db_id.get(),
          0,
          CatalogNameKind::Schema,
          old_meta.name.as_str(),
        ));
      } else {
        // The name key already points at this schema; keep its `NotExist`
        // contract instead of rewriting an existing entry.
        write_name = false;
      }
    }
    let put = MutationEntry::put(&key, &meta.encode()?);
    let entry = match assertion {
      Some(assertion) => put.with_assertion(assertion),
      None => put,
    };
    let mut mutation_li = vec![MutationEntry::lock(&db_row_key), entry];
    if write_name {
      let name_key = meta_name_key(
        meta.org_id.get(),
        meta.db_id.get(),
        0,
        CatalogNameKind::Schema,
        meta.name.as_str(),
      );
      let value = meta.schema_id.get().to_be_bytes();
      push_name_index_mutation_li(
        &mut mutation_li,
        old_name_to_delete,
        Some((&name_key, &value)),
      );
    }
    self
      .mutate_at(start_ts, mutation_li, &key, budget)
      .await
      .map(|_| ())
  }

  /// Checks via O(1) point lookups whether a schema named `name` currently exists.
  pub async fn schema_exists_by_name(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    name: &str,
    budget: TimeoutBudget,
  ) -> Result<bool> {
    Ok(
      self
        .get_schema_by_name(org_id, db_id, name, budget)
        .await?
        .is_some(),
    )
  }

  /// Loads one schema descriptor by case-folded name via O(1) point lookups.
  pub async fn get_schema_by_name(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    name: &str,
    budget: TimeoutBudget,
  ) -> Result<Option<MetaObject>> {
    let ts = self.backend.tso().await?;
    let name_key = meta_name_key(org_id.get(), db_id.get(), 0, CatalogNameKind::Schema, name);
    let Some(id_raw) = self.get_at(&name_key, ts, budget).await? else {
      return Ok(None);
    };
    let schema_id = decode_u64_be_val(&id_raw)?;
    let key = schema_key(org_id.get(), db_id.get(), schema_id);
    let Some(raw) = self.get_at(&key, ts, budget).await? else {
      return Ok(None);
    };
    Ok(Some(MetaObject::decode(&raw)?))
  }

  /// Loads one schema row.
  pub async fn get_schema(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    budget: TimeoutBudget,
  ) -> Result<Option<MetaObject>> {
    let key = schema_key(org_id.get(), db_id.get(), schema_id.get());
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
    org_id: OrgId,
    db_id: DatabaseId,
    budget: TimeoutBudget,
  ) -> Result<Vec<MetaObject>> {
    let ts = self.backend.tso().await?;
    self
      .list_schema_li_at(org_id, db_id, Tso::new(ts), budget)
      .await
  }

  /// Lists every schema row of one database at an existing snapshot.
  pub async fn list_schema_li_at(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    ts: Tso,
    budget: TimeoutBudget,
  ) -> Result<Vec<MetaObject>> {
    let begin = schema_db_prefix(org_id.get(), db_id.get());
    let end = strinc(&begin).ok_or(Error::CorruptKey)?;
    let pair_li = self.scan_at(&begin, &end, ts.get(), budget).await?;
    let mut schema_li = Vec::with_capacity(pair_li.len());
    for (key, raw) in pair_li {
      let (key_org, key_db, _) = parse_schema_key(&key).ok_or(Error::CorruptKey)?;
      if key_org != org_id.get() || key_db != db_id.get() {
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
    org_id: OrgId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let start_ts = self.backend.tso().await?;
    let key = schema_key(org_id.get(), db_id.get(), schema_id.get());
    let mut mutation_li = vec![MutationEntry::delete(&key)];
    if let Some(schema_raw) = self.get_at(&key, start_ts, budget).await? {
      let schema_meta = MetaObject::decode(&schema_raw)?;
      mutation_li.push(MutationEntry::delete(&meta_name_key(
        org_id.get(),
        db_id.get(),
        0,
        CatalogNameKind::Schema,
        schema_meta.name.as_str(),
      )));
    }
    let name_begin = meta_name_schema_prefix(org_id.get(), db_id.get(), schema_id.get());
    let name_end = strinc(&name_begin).ok_or(Error::CorruptKey)?;
    for (name_row_key, _) in self
      .scan_at(&name_begin, &name_end, start_ts, budget)
      .await?
    {
      mutation_li.push(MutationEntry::delete(&name_row_key));
    }
    for table_id in SYS_META_VIEW..META_OBJECT_TABLE_END {
      let begin = meta_object_schema_prefix(table_id, org_id.get(), db_id.get(), schema_id.get());
      let end = strinc(&begin).ok_or(Error::CorruptKey)?;
      for (row_key, raw) in self.scan_at(&begin, &end, start_ts, budget).await? {
        if table_id == SYS_META_EXT {
          let meta = MetaObject::decode(&raw)?;
          let ext_nk = meta_name_key(
            org_id.get(),
            db_id.get(),
            0,
            CatalogNameKind::Extension,
            meta.name.as_str(),
          );
          if let Some(val_raw) = self.get_at(&ext_nk, start_ts, budget).await?
            && let Some((sid, oid)) = decode_db_named_val(&val_raw)
            && sid == schema_id.get()
            && oid == meta.object_id
          {
            mutation_li.push(MutationEntry::delete(&ext_nk));
          }
        }
        mutation_li.push(MutationEntry::delete(&row_key));
      }
    }
    self.mutate_at(start_ts, mutation_li, &key, budget).await?;
    // The commit removed every descriptor below the schema, so resident
    // entries and name hints of this schema must not survive the call.
    self
      .cache
      .remove_schema(org_id.get(), db_id.get(), schema_id.get());
    Ok(())
  }
}
