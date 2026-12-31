use super::*;

/// One inclusive/exclusive name-range pair swept for a schema.
type KeyRangePair = (Vec<u8>, Vec<u8>);

/// Probe result of a schema sweep: fence status, non-empty tables and name ranges.
type SchemaSweepProbe = (bool, Vec<i64>, Vec<KeyRangePair>);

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
    let deadline = budget.effective_deadline_checked()?;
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
    let deadline = budget.effective_deadline_checked()?;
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
    let scope = SchemaScope {
      org_id,
      db_id,
      schema_id,
    };
    let key = schema_key(org_id.get(), db_id.get(), schema_id.get());
    let (mut present, non_empty_tables, _) =
      self.probe_schema_sweep(scope, &key, true, budget).await?;
    if present && !non_empty_tables.is_empty() {
      self
        .sweep_schema_tables_fenced(scope, &key, true, &non_empty_tables, budget)
        .await?;
    }
    let deadline = budget.effective_deadline_checked()?;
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
    let (fence_matches, tail_tables, tail_name_ranges) =
      self.probe_schema_sweep(scope, &key, false, budget).await?;
    if fence_matches {
      if !tail_tables.is_empty() {
        self
          .sweep_schema_tables_fenced(scope, &key, false, &tail_tables, budget)
          .await?;
      }
      for range in tail_name_ranges {
        self
          .delete_range_chunked_fenced(range, &key, false, database::ChunkNamePolicy::None, budget)
          .await?;
      }
    }
    self
      .cache
      .remove_schema(org_id.get(), db_id.get(), schema_id.get());
    Ok(())
  }

  /// Probes all child prefixes of `scope.schema_id` within a single snapshot transaction,
  /// returning `(fence_matches, non_empty_table_ids, non_empty_name_ranges)`.
  ///
  /// Pre-cleanup (`expect_present == true`) never sweeps `SYS_META_NAME` wholesale;
  /// owned object name keys are removed atomically with their object rows instead.
  /// Post-drop tail cleanup (`expect_present == false`) skips `CatalogNameKind::Table`
  /// whenever surviving `SYS_META_OBJ` table descriptors exist in the schema.
  async fn probe_schema_sweep(
    &self,
    scope: SchemaScope,
    fence_key: &[u8],
    expect_present: bool,
    budget: TimeoutBudget,
  ) -> Result<SchemaSweepProbe> {
    let deadline = budget.effective_deadline_checked()?;
    let txn = self.begin_txn(budget).await?;
    let present = txn.get(fence_key, deadline).await?.is_some();
    if present != expect_present {
      let _ = txn.rollback().await;
      return Ok((false, Vec::new(), Vec::new()));
    }
    let mut non_empty_tables = Vec::new();
    for table_id in SYS_META_VIEW..META_OBJECT_TABLE_END {
      let begin = meta_object_schema_prefix(
        table_id,
        scope.org_id.get(),
        scope.db_id.get(),
        scope.schema_id.get(),
      );
      let end = prefix_end(&begin).ok_or(Error::CorruptKey)?;
      if !txn
        .scan(&KeyRange::forward(begin, end, 1), deadline)
        .await?
        .is_empty()
      {
        non_empty_tables.push(table_id);
      }
    }
    let mut name_ranges = Vec::new();
    if !expect_present {
      let obj_begin =
        obj_schema_prefix(scope.org_id.get(), scope.db_id.get(), scope.schema_id.get());
      let obj_end = prefix_end(&obj_begin).ok_or(Error::CorruptKey)?;
      let has_table_objs = !txn
        .scan(&KeyRange::forward(obj_begin, obj_end, 1), deadline)
        .await?
        .is_empty();
      let name_begin =
        meta_name_schema_prefix(scope.org_id.get(), scope.db_id.get(), scope.schema_id.get());
      let name_end = prefix_end(&name_begin).ok_or(Error::CorruptKey)?;
      let cand_ranges = if has_table_objs {
        let mut tbl_tag_begin = Vec::with_capacity(name_begin.len() + 1);
        tbl_tag_begin.extend_from_slice(&name_begin);
        tbl_tag_begin.push(CatalogNameKind::Table.tag());
        let tbl_tag_end = prefix_end(&tbl_tag_begin).ok_or(Error::CorruptKey)?;
        vec![(name_begin, tbl_tag_begin), (tbl_tag_end, name_end)]
      } else {
        vec![(name_begin, name_end)]
      };
      for (r_begin, r_end) in cand_ranges {
        if !txn
          .scan(
            &KeyRange::forward(r_begin.clone(), r_end.clone(), 1),
            deadline,
          )
          .await?
          .is_empty()
        {
          name_ranges.push((r_begin, r_end));
        }
      }
    }
    let _ = txn.rollback().await;
    Ok((true, non_empty_tables, name_ranges))
  }

  async fn sweep_schema_tables_fenced(
    &self,
    scope: SchemaScope,
    fence_key: &[u8],
    expect_present: bool,
    table_id_li: &[i64],
    budget: TimeoutBudget,
  ) -> Result<()> {
    for &table_id in table_id_li {
      let begin = meta_object_schema_prefix(
        table_id,
        scope.org_id.get(),
        scope.db_id.get(),
        scope.schema_id.get(),
      );
      let end = prefix_end(&begin).ok_or(Error::CorruptKey)?;
      let policy = if table_id == SYS_META_EXT {
        database::ChunkNamePolicy::Extension {
          org_id: scope.org_id.get(),
          db_id: scope.db_id.get(),
          schema_id: scope.schema_id.get(),
        }
      } else if let Some(nk) = MetaKind::from_table_id(table_id).and_then(direct_name_kind) {
        database::ChunkNamePolicy::SchemaDirect {
          org_id: scope.org_id.get(),
          db_id: scope.db_id.get(),
          schema_id: scope.schema_id.get(),
          kind: nk,
        }
      } else {
        database::ChunkNamePolicy::None
      };
      self
        .delete_range_chunked_fenced((begin, end), fence_key, expect_present, policy, budget)
        .await?;
    }
    Ok(())
  }
}

#[derive(Clone, Copy)]
struct SchemaScope {
  org_id: OrgId,
  db_id: DatabaseId,
  schema_id: SchemaId,
}
