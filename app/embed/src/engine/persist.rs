//! Catalog persistence for tables and their extensions.

use super::*;

impl EngineCtx {
  /// Persists the current in-memory table descriptor plus its identity, FK, partition, and GIN state.
  pub(crate) async fn persist_table(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    name: &str,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let Some(embed) = self
      .dir
      .borrow()
      .table_in(tenant_id, db_id, schema_id, name)
      .cloned()
    else {
      return Ok(());
    };
    let table_id = embed.meta.table_id.get();
    let part_entry = self
      .tier2
      .part_snapshot_for_table(tenant_id, db_id, table_id);
    let gin_li = self.tier2.gin_snapshot_li_for_table(table_id);
    let hnsw_li = self.tier2.hnsw_snapshot_li_for_table(table_id);
    let ext_li = catalog_store::encode_table_ext(
      embed.identity_col,
      &embed.fk_li,
      part_entry.as_ref(),
      &gin_li,
      &hnsw_li,
    );
    self
      .persist_table_ext_with_gc(&embed.meta, &ext_li, None, Vec::new(), budget)
      .await?;
    Ok(())
  }

  /// Persists one table descriptor with an explicit partition snapshot.
  ///
  /// Callers use this to stage a partition detachment in storage before the
  /// in-memory partition scheme is mutated.
  pub(crate) async fn persist_table_with_part(
    &self,
    table: TableRef<'_>,
    part_entry: Option<&PartEntrySnapshot>,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let Some(embed) = self
      .dir
      .borrow()
      .table_in(table.tenant_id, table.db_id, table.schema_id, table.name)
      .cloned()
    else {
      return Ok(());
    };
    let table_id = embed.meta.table_id.get();
    let gin_li = self.tier2.gin_snapshot_li_for_table(table_id);
    let hnsw_li = self.tier2.hnsw_snapshot_li_for_table(table_id);
    let ext_li = catalog_store::encode_table_ext(
      embed.identity_col,
      &embed.fk_li,
      part_entry,
      &gin_li,
      &hnsw_li,
    );
    self
      .persist_table_ext_with_gc(&embed.meta, &ext_li, None, Vec::new(), budget)
      .await?;
    Ok(())
  }

  /// Commits one table descriptor with an explicit Tier-2 index snapshot.
  ///
  /// GIN and HNSW `CREATE INDEX` / `DROP INDEX` stage the post-change snapshot
  /// here first, so the in-memory registry only changes after storage accepts
  /// the new definition.
  pub(crate) async fn persist_table_index_ext(
    &self,
    meta: &TableMeta,
    gin_li: &[GinEntrySnapshot],
    hnsw_li: &[HnswEntrySnapshot],
    budget: TimeoutBudget,
  ) -> Result<()> {
    let Some(embed) = self
      .dir
      .borrow()
      .table_by_id(meta.tenant_id, meta.db_id, meta.table_id)
      .cloned()
    else {
      return Ok(());
    };
    let part_entry =
      self
        .tier2
        .part_snapshot_for_table(meta.tenant_id, meta.db_id, meta.table_id.get());
    let ext_li = catalog_store::encode_table_ext(
      embed.identity_col,
      &embed.fk_li,
      part_entry.as_ref(),
      gin_li,
      hnsw_li,
    );
    self
      .persist_table_ext_with_gc(meta, &ext_li, None, Vec::new(), budget)
      .await?;
    Ok(())
  }

  /// Persists an explicit table metadata value with a partition snapshot and
  /// the table's current identity, foreign-key, and GIN extension state.
  pub(crate) async fn persist_table_meta_with_part(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    meta: &TableMeta,
    part_entry: Option<&PartEntrySnapshot>,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let Some(embed) = self
      .dir
      .borrow()
      .table_by_id(tenant_id, db_id, meta.table_id)
      .cloned()
    else {
      return Ok(());
    };
    let gin_li = self.tier2.gin_snapshot_li_for_table(meta.table_id.get());
    let hnsw_li = self.tier2.hnsw_snapshot_li_for_table(meta.table_id.get());
    let ext_li = catalog_store::encode_table_ext(
      embed.identity_col,
      &embed.fk_li,
      part_entry,
      &gin_li,
      &hnsw_li,
    );
    self
      .persist_table_ext_with_gc(meta, &ext_li, None, Vec::new(), budget)
      .await?;
    Ok(())
  }

  /// Persists one table descriptor and its open GC task in one transaction.
  ///
  /// `task` carries the ranges of the indexes this statement removed; the
  /// helper finalises it after the descriptor commit, so a crash can never
  /// leave the descriptor updated without a recoverable task row.
  pub(crate) async fn persist_table_meta_with_part_and_gc(
    &self,
    meta: &TableMeta,
    part_entry: Option<&PartEntrySnapshot>,
    task_li: Vec<GcTask>,
    budget: TimeoutBudget,
  ) -> Result<u64> {
    let Some(embed) = self
      .dir
      .borrow()
      .table_by_id(meta.tenant_id, meta.db_id, meta.table_id)
      .cloned()
    else {
      return Ok(0);
    };
    let gin_li = self.tier2.gin_snapshot_li_for_table(meta.table_id.get());
    let hnsw_li = self.tier2.hnsw_snapshot_li_for_table(meta.table_id.get());
    let ext_li = catalog_store::encode_table_ext(
      embed.identity_col,
      &embed.fk_li,
      part_entry,
      &gin_li,
      &hnsw_li,
    );
    self
      .persist_table_ext_with_gc(meta, &ext_li, None, task_li, budget)
      .await
  }

  /// Commits a partition descriptor transition with strict expected-version CAS,
  /// schema version fence publication, and any open GC tasks in one transaction.
  pub(crate) async fn persist_table_meta_with_part_and_gc_cas(
    &self,
    meta: &TableMeta,
    expected_table_version: u64,
    part_entry: Option<&PartEntrySnapshot>,
    task_li: Vec<GcTask>,
    budget: TimeoutBudget,
  ) -> Result<u64> {
    let Some(embed) = self
      .dir
      .borrow()
      .table_by_id(meta.tenant_id, meta.db_id, meta.table_id)
      .cloned()
    else {
      return Ok(0);
    };
    let gin_li = self.tier2.gin_snapshot_li_for_table(meta.table_id.get());
    let hnsw_li = self.tier2.hnsw_snapshot_li_for_table(meta.table_id.get());
    let ext_li = catalog_store::encode_table_ext(
      embed.identity_col,
      &embed.fk_li,
      part_entry,
      &gin_li,
      &hnsw_li,
    );
    self
      .persist_table_ext_with_gc(meta, &ext_li, Some(expected_table_version), task_li, budget)
      .await
  }

  /// Persists one table descriptor with an explicit index extension and GC task.
  pub(crate) async fn persist_table_index_ext_and_gc(
    &self,
    meta: &TableMeta,
    gin_li: &[GinEntrySnapshot],
    hnsw_li: &[HnswEntrySnapshot],
    task_li: Vec<GcTask>,
    budget: TimeoutBudget,
  ) -> Result<u64> {
    let Some(embed) = self
      .dir
      .borrow()
      .table_by_id(meta.tenant_id, meta.db_id, meta.table_id)
      .cloned()
    else {
      return Ok(0);
    };
    let part_entry =
      self
        .tier2
        .part_snapshot_for_table(meta.tenant_id, meta.db_id, meta.table_id.get());
    let ext_li = catalog_store::encode_table_ext(
      embed.identity_col,
      &embed.fk_li,
      part_entry.as_ref(),
      gin_li,
      hnsw_li,
    );
    self
      .persist_table_ext_with_gc(meta, &ext_li, None, task_li, budget)
      .await
  }

  /// Commits one descriptor plus its open tasks, then finalises the tasks.
  async fn persist_table_ext_with_gc(
    &self,
    meta: &TableMeta,
    ext_li: &TableExtList,
    expected_table_version: Option<u64>,
    task_li: Vec<GcTask>,
    budget: TimeoutBudget,
  ) -> Result<u64> {
    let (commit_ts, committed_li) = catalog_store::put_table_with_gc(
      &self.catalog,
      catalog_store::PutTableGcReq {
        meta,
        catalog_epoch: self.db_epoch(meta.tenant_id, meta.db_id),
        ext_li,
        expected_table_version,
        bump_schema_ver: expected_table_version.is_some(),
        task_li,
      },
      budget,
    )
    .await?;
    // Finalisation is stateless, so a local queue avoids holding the
    // engine's `RefCell` borrow across the storage round trip.
    let queue = GcQueue::new();
    for task in &committed_li {
      if let Err(err) = queue.finalise(&self.try_kv_backend()?, task, budget).await {
        // The range is already unreachable; leaving the task open lets a later
        // scan repair it from the durable row instead of failing the DDL.
        log::warn!(
          "GC task {} stayed open after its DDL committed: {err}",
          task.task_id
        );
      }
    }
    self.table_store.borrow_mut().remove(&meta.table_id);
    Ok(commit_ts)
  }

  /// Moves one table across schemas in `SYS_META_OBJ`, `SYS_META_OID`, `SYS_META_POLICY`, and `SYS_META_TRIGGER`.
  pub(crate) async fn move_table_persisted(
    &self,
    src: TableRef<'_>,
    dst_schema: SchemaId,
    budget: TimeoutBudget,
  ) -> Result<Option<EmbedTable>> {
    let TableRef {
      tenant_id,
      db_id,
      schema_id: src_schema,
      name,
    } = src;
    let Some(mut embed) = self
      .dir
      .borrow()
      .table_in(tenant_id, db_id, src_schema, name)
      .cloned()
    else {
      return Ok(None);
    };
    embed.meta.schema_id = dst_schema;
    embed.meta.table_version = embed.meta.table_version.saturating_add(1);
    let table_id = embed.meta.table_id.get();
    let part_entry = self
      .tier2
      .part_snapshot_for_table(tenant_id, db_id, table_id);
    let gin_li = self.tier2.gin_snapshot_li_for_table(table_id);
    let hnsw_li = self.tier2.hnsw_snapshot_li_for_table(table_id);
    let ext_li = catalog_store::encode_table_ext(
      embed.identity_col,
      &embed.fk_li,
      part_entry.as_ref(),
      &gin_li,
      &hnsw_li,
    );
    let rls_li = self.tier2.policy_li_for_table(table_id);
    let mut meta_move_li = Vec::new();
    for policy_meta in &embed.policy_li {
      if let Some(pid) = self.tier2.policy_id_of(table_id, policy_meta.name.as_str())
        && let Some(rls) = rls_li.iter().find(|r| r.id == pid)
      {
        meta_move_li.push((
          MetaKind::Policy,
          catalog_store::meta_obj(
            catalog_store::MetaKey {
              tenant_id,
              db_id,
              schema_id: dst_schema,
              object_id: pid,
            },
            policy_meta.name.as_str(),
            u32::try_from(pid).unwrap_or(0),
            catalog_store::encode_policy_payload(policy_meta, rls),
          ),
        ));
      }
    }
    for (tid_obj, trig) in self.tier2.trigger_li_for_table(table_id) {
      meta_move_li.push((
        MetaKind::Trigger,
        catalog_store::meta_obj(
          catalog_store::MetaKey {
            tenant_id,
            db_id,
            schema_id: dst_schema,
            object_id: tid_obj,
          },
          trig.name.as_str(),
          u32::try_from(tid_obj).unwrap_or(0),
          catalog_store::encode_trigger_payload(table_id, &trig),
        ),
      ));
    }
    // Commit the storage move, including dependent object rows, before
    // mutating in-memory `dir` so a failed RPC cannot leave local directory
    // state diverged from TiKV.
    self
      .catalog
      .move_table_bundle(
        (src_schema, self.db_epoch(tenant_id, db_id)),
        &embed.meta,
        &ext_li,
        &meta_move_li,
        budget,
      )
      .await?;

    let _ = self
      .dir
      .borrow_mut()
      .move_table(tenant_id, db_id, src_schema, name, dst_schema);
    if let Some(slot) = self
      .dir
      .borrow_mut()
      .table_mut_in(tenant_id, db_id, dst_schema, name)
    {
      slot.meta.table_version = embed.meta.table_version;
    }
    self.table_store.borrow_mut().remove(&embed.meta.table_id);
    Ok(Some(embed))
  }
}
