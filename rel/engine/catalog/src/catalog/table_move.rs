//! Table move and delete bundle mutations.

use anydb_spi_type::{DeadlineMs, KeyspaceId};

use super::{table::validate_table_ext_write, *};

impl<B: KvStore> Catalog<B> {
  /// Moves one table descriptor to `meta.schema_id`, updating its reverse OID
  /// row atomically in the same transaction.
  pub async fn move_table_with_ext(
    &self,
    src_schema: SchemaId,
    meta: &TableMeta,
    catalog_epoch: u64,
    ext_li: &TableExtList,
    budget: TimeoutBudget,
  ) -> Result<u64> {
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
  ///
  /// Returns the epoch written to the moved descriptor, which is the maximum
  /// of the requested epoch, the source header's epoch and one.
  pub async fn move_table_bundle(
    &self,
    src: (SchemaId, u64),
    meta: &TableMeta,
    ext_li: &TableExtList,
    meta_move_li: &[(MetaKind, MetaObject)],
    budget: TimeoutBudget,
  ) -> Result<u64> {
    let (src_schema, catalog_epoch) = src;
    if src_schema == meta.schema_id {
      return self
        .write_table_with_ext(meta, catalog_epoch, ext_li, None, budget)
        .await;
    }
    validate_table(meta)?;
    validate_table_ext_write(ext_li)?;
    for (_, obj) in meta_move_li {
      if obj.org_id != meta.org_id || obj.db_id != meta.db_id {
        return Err(Error::CorruptValue);
      }
    }
    let old_key = TableKey::new(meta.org_id, meta.db_id, src_schema, meta.table_id);
    let new_key = TableKey::new(meta.org_id, meta.db_id, meta.schema_id, meta.table_id);
    let observed = self.cache.observed_epoch(new_key);
    let mut txn = self.begin_txn(budget).await?;
    let (mutation_li, next_epoch) = match self
      .prepare_move_table_bundle(
        &mut txn,
        (src_schema, catalog_epoch),
        (meta, ext_li, meta_move_li),
        budget,
      )
      .await
    {
      Ok(prepared) => prepared,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err);
      }
    };
    self.commit_txn(txn, mutation_li, budget).await?;
    // The name hint belongs to one schema, so a move invalidates both sides.
    for schema in [src_schema.get(), meta.schema_id.get()] {
      self.cache.name_forget(
        meta.org_id.get(),
        meta.db_id.get(),
        schema,
        meta.name.as_str(),
      );
    }
    self.cache.remove(old_key);
    let _ = self
      .cache
      .put_with_ext_if_fresh(meta.clone(), ext_li.clone(), observed);
    Ok(next_epoch)
  }

  /// Prepares move mutations inside `txn`; caller rolls back `txn` on any error.
  async fn prepare_move_table_bundle(
    &self,
    txn: &mut B::Txn,
    src: (SchemaId, u64),
    target: (&TableMeta, &TableExtList, &[(MetaKind, MetaObject)]),
    budget: TimeoutBudget,
  ) -> Result<(Vec<CatalogMutation>, u64)> {
    let (src_schema, catalog_epoch) = src;
    let (meta, ext_li, meta_move_li) = target;
    let deadline = budget.effective_deadline_checked()?;
    self
      .require_parent_schema(txn, meta.org_id, meta.db_id, meta.schema_id, budget)
      .await?;
    let old_obj = obj_key(
      meta.org_id.get(),
      meta.db_id.get(),
      src_schema.get(),
      meta.table_id.get(),
    );
    let new_obj = obj_key(
      meta.org_id.get(),
      meta.db_id.get(),
      meta.schema_id.get(),
      meta.table_id.get(),
    );
    // Read `old_obj` to obtain the header epoch and previous name (if renamed).
    let old_raw = txn
      .get(&old_obj, deadline)
      .await?
      .ok_or(Error::InvalidTable {
        reason: "source table descriptor disappeared before the move",
      })?;
    let (old_meta, _, old_epoch) = TableMeta::decode_with_ext_epoch_for(
      KeyspaceId::DEFAULT,
      meta.org_id,
      meta.db_id,
      src_schema,
      meta.table_id,
      &old_raw,
    )?;
    if meta.table_version < old_meta.table_version {
      return Err(Error::InvalidTable {
        reason: "moving a table must not regress its version",
      });
    }
    let next_epoch = catalog_epoch.max(old_epoch).max(1);
    let old_name_key = meta_name_key(
      meta.org_id.get(),
      meta.db_id.get(),
      src_schema.get(),
      CatalogNameKind::Table,
      old_meta.name.as_str(),
    );
    let new_name_key = meta_name_key(
      meta.org_id.get(),
      meta.db_id.get(),
      meta.schema_id.get(),
      CatalogNameKind::Table,
      meta.name.as_str(),
    );
    let mut mutation_li = vec![
      CatalogMutation::delete(&old_obj).with_cond(WriteCond::IfPresent),
      CatalogMutation::delete(&old_name_key),
      CatalogMutation::put(&new_obj, &meta.encode_with_ext(next_epoch, ext_li)?)
        .with_cond(WriteCond::IfAbsent),
      CatalogMutation::put(&new_name_key, &meta.table_id.get().to_be_bytes())
        .with_cond(WriteCond::IfAbsent),
    ];
    append_move_oid_mutations(txn, src_schema, &old_meta, meta, deadline, &mut mutation_li).await?;
    for (kind, obj) in meta_move_li {
      let old_meta = meta_object_key(
        kind.table_id(),
        obj.org_id.get(),
        obj.db_id.get(),
        src_schema.get(),
        obj.object_id,
      );
      let new_meta = meta_object_key(
        kind.table_id(),
        obj.org_id.get(),
        obj.db_id.get(),
        obj.schema_id.get(),
        obj.object_id,
      );
      mutation_li.push(CatalogMutation::delete(&old_meta));
      mutation_li.push(CatalogMutation::put(&new_meta, &obj.encode()?));
      if let Some((name_kind, scoped_name)) =
        table_child_name_key(*kind, meta.table_id.get(), obj.name.as_str())
      {
        let old_child_name = meta_name_key(
          obj.org_id.get(),
          obj.db_id.get(),
          src_schema.get(),
          name_kind,
          &scoped_name,
        );
        let new_child_name = meta_name_key(
          obj.org_id.get(),
          obj.db_id.get(),
          obj.schema_id.get(),
          name_kind,
          &scoped_name,
        );
        mutation_li.push(CatalogMutation::delete(&old_child_name));
        mutation_li.push(
          CatalogMutation::put(&new_child_name, &obj.object_id.to_be_bytes())
            .with_cond(WriteCond::IfAbsent),
        );
      }
    }
    Ok((mutation_li, next_epoch))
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
    let deadline = budget.effective_deadline_checked()?;
    let txn = self.begin_txn(budget).await?;
    let mutation_li =
      match prepare_delete_table_bundle(&txn, key, pg_oid, meta_del_li, deadline).await {
        Ok(mutation_li) => mutation_li,
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(err);
        }
      };
    self.commit_txn(txn, mutation_li, budget).await?;
    self.cache.remove(key);
    Ok(())
  }
}

async fn append_move_oid_mutations<T: KvTxn>(
  txn: &T,
  src_schema: SchemaId,
  old_meta: &TableMeta,
  meta: &TableMeta,
  deadline: Option<DeadlineMs>,
  mutation_li: &mut Vec<CatalogMutation>,
) -> Result<()> {
  if old_meta.pg_oid != meta.pg_oid {
    if old_meta.pg_oid != 0 {
      mutation_li.push(CatalogMutation::delete(&oid_key(
        meta.org_id.get(),
        meta.db_id.get(),
        old_meta.pg_oid,
      )));
    }
    if meta.pg_oid != 0 {
      mutation_li.push(
        CatalogMutation::put(
          &oid_key(meta.org_id.get(), meta.db_id.get(), meta.pg_oid),
          &oid_value(
            meta.org_id.get(),
            meta.db_id.get(),
            meta.schema_id.get(),
            meta.table_id.get(),
          ),
        )
        .with_cond(WriteCond::IfAbsent),
      );
    }
    return Ok(());
  }
  if meta.pg_oid != 0 {
    let oid_k = oid_key(meta.org_id.get(), meta.db_id.get(), meta.pg_oid);
    let expected_old = oid_value(
      meta.org_id.get(),
      meta.db_id.get(),
      src_schema.get(),
      meta.table_id.get(),
    );
    let oid_cond = match txn.get(&oid_k, deadline).await? {
      None => WriteCond::IfAbsent,
      Some(cur) if cur == expected_old => WriteCond::IfPresent,
      Some(_) => return Err(Error::Kv(KvErr::AlreadyExists)),
    };
    mutation_li.push(
      CatalogMutation::put(
        &oid_k,
        &oid_value(
          meta.org_id.get(),
          meta.db_id.get(),
          meta.schema_id.get(),
          meta.table_id.get(),
        ),
      )
      .with_cond(oid_cond),
    );
  }
  Ok(())
}

async fn prepare_delete_table_bundle<T: KvTxn>(
  txn: &T,
  key: TableKey,
  pg_oid: u32,
  meta_del_li: &[(MetaKind, u64)],
  deadline: Option<DeadlineMs>,
) -> Result<Vec<CatalogMutation>> {
  let (org_id, db_id, schema_id, table_id) = key.typed();
  let obj = obj_key(org_id.get(), db_id.get(), schema_id.get(), table_id.get());
  let mut mutation_li = vec![CatalogMutation::delete(&obj)];
  if let Some(old_raw) = txn.get(&obj, deadline).await? {
    let old_meta = TableMeta::decode_for(
      KeyspaceId::DEFAULT,
      org_id,
      db_id,
      schema_id,
      table_id,
      &old_raw,
    )?;
    mutation_li.push(CatalogMutation::delete(&meta_name_key(
      org_id.get(),
      db_id.get(),
      schema_id.get(),
      CatalogNameKind::Table,
      old_meta.name.as_str(),
    )));
  }
  if pg_oid != 0 {
    mutation_li.push(CatalogMutation::delete(&oid_key(
      org_id.get(),
      db_id.get(),
      pg_oid,
    )));
  }
  for (kind, object_id) in meta_del_li {
    let meta_row_key = meta_object_key(
      kind.table_id(),
      org_id.get(),
      db_id.get(),
      schema_id.get(),
      *object_id,
    );
    if let Some(old_meta_raw) = txn.get(&meta_row_key, deadline).await? {
      let old_obj = MetaObject::decode(&old_meta_raw)?;
      if let Some((name_kind, scoped_name)) =
        table_child_name_key(*kind, table_id.get(), old_obj.name.as_str())
      {
        mutation_li.push(CatalogMutation::delete(&meta_name_key(
          org_id.get(),
          db_id.get(),
          schema_id.get(),
          name_kind,
          &scoped_name,
        )));
      }
    }
    mutation_li.push(CatalogMutation::delete(&meta_row_key));
  }
  Ok(mutation_li)
}

fn table_child_name_key(
  kind: MetaKind,
  table_id: u64,
  name: &str,
) -> Option<(CatalogNameKind, String)> {
  match kind {
    MetaKind::Policy => Some((CatalogNameKind::Policy, table_scoped_name(table_id, name))),
    MetaKind::Trigger => Some((CatalogNameKind::Trigger, table_scoped_name(table_id, name))),
    _ => None,
  }
}
