use super::*;

impl<B: KvStore> Catalog<B> {
  /// Registers one schema row that must not exist yet.
  pub async fn register_schema(&self, meta: &MetaObject, budget: TimeoutBudget) -> Result<()> {
    self
      .write_schema(meta, Some(WriteCond::IfAbsent), budget)
      .await
  }

  /// Replaces one existing schema row.
  pub async fn update_schema(&self, meta: &MetaObject, budget: TimeoutBudget) -> Result<()> {
    self
      .write_schema(meta, Some(WriteCond::IfPresent), budget)
      .await
  }

  /// Upserts one schema row.
  pub async fn put_schema(&self, meta: &MetaObject, budget: TimeoutBudget) -> Result<()> {
    self.write_schema(meta, None, budget).await
  }

  /// Writes one schema row with an optional existence fence.
  ///
  /// The parent database row is shared-locked and validated in the same
  /// transaction, so a schema write racing a `delete_database` either
  /// conflicts or is swept instead of leaving an orphan row behind.
  async fn write_schema(
    &self,
    meta: &MetaObject,
    cond: Option<WriteCond>,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let deadline = budget_deadline(budget)?;
    let mut txn = self.begin_txn(budget).await?;
    let db_row_key = db_key(meta.org_id.get(), meta.db_id.get());
    txn
      .lock_keys(
        &[&db_row_key],
        LockMode::Shared,
        LockWaitPolicy::NoWait,
        deadline,
      )
      .await?;
    if self
      .backend
      .get(&db_row_key, None, deadline)
      .await?
      .is_none()
    {
      return Err(Error::DatabaseNotFound {
        org_id: meta.org_id,
        db_id: meta.db_id,
      });
    }
    let key = schema_key(meta.org_id.get(), meta.db_id.get(), meta.schema_id.get());
    let mut old_name_to_delete = None;
    let mut write_name = true;
    if cond != Some(WriteCond::IfAbsent)
      && let Some(old_raw) = txn.get(&key, deadline).await?
    {
      let old_meta = MetaObject::decode(&old_raw)?;
      if old_meta.name != meta.name {
        old_name_to_delete = Some(meta_name_key(
          meta.org_id.get(),
          meta.db_id.get(),
          0,
          CatalogNameKind::Schema,
          old_meta.name.as_str(),
        ));
      } else {
        // The name key already points at this schema; keep its `IfAbsent`
        // contract instead of rewriting an existing entry.
        write_name = false;
      }
    }
    let put = CatalogMutation::put(&key, &meta.encode()?);
    let entry = match cond {
      Some(cond) => put.with_cond(cond),
      None => put,
    };
    let mut mutation_li = vec![entry];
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
    self.commit_txn(txn, mutation_li, budget).await.map(|_| ())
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

  /// Loads one schema descriptor by exact name via O(1) point lookups.
  pub async fn get_schema_by_name(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    name: &str,
    budget: TimeoutBudget,
  ) -> Result<Option<MetaObject>> {
    let deadline = budget_deadline(budget)?;
    let txn = self.begin_txn(budget).await?;
    let name_key = meta_name_key(org_id.get(), db_id.get(), 0, CatalogNameKind::Schema, name);
    let Some(id_raw) = txn.get(&name_key, deadline).await? else {
      return Ok(None);
    };
    let schema_id = decode_u64_be_val(&id_raw)?;
    let key = schema_key(org_id.get(), db_id.get(), schema_id);
    let Some(raw) = txn.get(&key, deadline).await? else {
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
    let ts = self.store_ts_u64(budget).await?;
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
    let end = prefix_end(&begin).ok_or(Error::CorruptKey)?;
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

  /// Deletes one schema row plus every object-level catalog row it owns in
  /// bounded chunks fenced by the schema row's existence.
  ///
  /// The schema descriptor and its unique name key are deleted atomically
  /// between fenced pre-sweep and tail-sweep rounds, and extension name keys
  /// are verified via batched snapshot reads inside each chunk transaction.
  pub async fn delete_schema(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let key = schema_key(org_id.get(), db_id.get(), schema_id.get());
    let mut present = self.get_raw(&key, budget).await?.is_some();
    if present {
      self
        .delete_schema_children_fenced(org_id, db_id, schema_id, true, budget)
        .await?;
    }
    let deadline = budget_deadline(budget)?;
    let txn = self.begin_txn(budget).await?;
    let schema_raw = if present {
      let raw = txn.get(&key, deadline).await?;
      present = raw.is_some();
      raw
    } else {
      None
    };
    let mutation_li = if let Some(raw) = schema_raw {
      let schema_meta = MetaObject::decode(&raw)?;
      vec![
        CatalogMutation::delete(&key).with_cond(WriteCond::IfPresent),
        CatalogMutation::delete(&meta_name_key(
          org_id.get(),
          db_id.get(),
          0,
          CatalogNameKind::Schema,
          schema_meta.name.as_str(),
        )),
      ]
    } else {
      vec![CatalogMutation::lock(&key).with_cond(WriteCond::IfAbsent)]
    };
    match self.commit_txn(txn, mutation_li, budget).await {
      Ok(_) => {}
      Err(Error::Kv(err)) if is_cas_conflict(&err) && !present => {}
      Err(err) => return Err(err),
    }
    self
      .delete_schema_children_fenced(org_id, db_id, schema_id, false, budget)
      .await?;
    self
      .cache
      .remove_schema(org_id.get(), db_id.get(), schema_id.get());
    Ok(())
  }

  async fn delete_schema_children_fenced(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    expect_present: bool,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let fence_key = schema_key(org_id.get(), db_id.get(), schema_id.get());
    let name_begin = meta_name_schema_prefix(org_id.get(), db_id.get(), schema_id.get());
    self
      .delete_prefix_chunked_fenced(name_begin, &fence_key, expect_present, budget)
      .await?;
    for table_id in SYS_META_VIEW..META_OBJECT_TABLE_END {
      if table_id == SYS_META_EXT {
        self
          .delete_ext_chunked_fenced(org_id, db_id, schema_id, expect_present, budget)
          .await?;
      } else {
        let begin =
          meta_object_schema_prefix(table_id, org_id.get(), db_id.get(), schema_id.get());
        self
          .delete_prefix_chunked_fenced(begin, &fence_key, expect_present, budget)
          .await?;
      }
    }
    Ok(())
  }

  async fn delete_ext_chunked_fenced(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    expect_present: bool,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let fence_key = schema_key(org_id.get(), db_id.get(), schema_id.get());
    let begin = meta_object_schema_prefix(SYS_META_EXT, org_id.get(), db_id.get(), schema_id.get());
    let end = prefix_end(&begin).ok_or(Error::CorruptKey)?;
    let mut attempt = 0_u32;
    loop {
      let deadline = budget_deadline(budget)?;
      let txn = self.begin_txn(budget).await?;
      let present = txn.get(&fence_key, deadline).await?.is_some();
      if present != expect_present {
        let _ = txn.rollback().await;
        break;
      }
      let pair_li = txn
        .scan(
          &KeyRange::forward(begin.clone(), end.clone(), DELETE_CHUNK),
          deadline,
        )
        .await?;
      if pair_li.is_empty() {
        let _ = txn.rollback().await;
        break;
      }
      let has_more = pair_li.len() >= DELETE_CHUNK;
      let mut mutation_li = Vec::with_capacity(pair_li.len().saturating_mul(2).saturating_add(1));
      let mut ext_candidates: Vec<(u64, Vec<u8>)> = Vec::with_capacity(pair_li.len());
      for pair in pair_li {
        let meta = MetaObject::decode(&pair.val)?;
        let ext_nk = meta_name_key(
          org_id.get(),
          db_id.get(),
          0,
          CatalogNameKind::Extension,
          meta.name.as_str(),
        );
        ext_candidates.push((meta.object_id, ext_nk));
        mutation_li.push(CatalogMutation::delete(&pair.key));
      }
      if !ext_candidates.is_empty() {
        let nk_ref_li: Vec<&[u8]> = ext_candidates.iter().map(|(_, k)| k.as_slice()).collect();
        let val_li = txn.batch_get(&nk_ref_li, deadline).await?;
        for ((oid, ext_nk), val_opt) in ext_candidates.into_iter().zip(val_li) {
          if let Some(val_raw) = val_opt
            && let Some((sid, owner_oid)) = decode_db_named_val(&val_raw)
            && sid == schema_id.get()
            && owner_oid == oid
          {
            mutation_li.push(CatalogMutation::delete(&ext_nk));
          }
        }
      }
      mutation_li.push(
        CatalogMutation::lock(&fence_key).with_cond(if expect_present {
          WriteCond::IfPresent
        } else {
          WriteCond::IfAbsent
        }),
      );
      match self.commit_txn(txn, mutation_li, budget).await {
        Ok(_) => attempt = 0,
        Err(Error::Kv(err)) if is_cas_conflict(&err) => {
          if attempt >= UPDATE_CONFLICT_RETRY_MAX {
            return Err(Error::Kv(err));
          }
          attempt = attempt.saturating_add(1);
          hio::maybe_yield().await;
          if self.get_raw(&fence_key, budget).await?.is_some() != expect_present {
            break;
          }
          continue;
        }
        Err(err) => return Err(err),
      }
      if !has_more {
        break;
      }
    }
    Ok(())
  }
}
