//! Table and OID point-lookup API.

use anydb_spi_type::{DeadlineMs, KeyspaceId};

use super::*;
use crate::key::parse_obj_key;

impl<B: KvStore> Catalog<B> {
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
    let key = oid_key(target.org_id, target.db_id, oid);
    let value = oid_value(
      target.org_id,
      target.db_id,
      target.schema_id,
      target.table_id,
    );
    // A reverse-OID row is independent state: it never reads the database or
    // schema row, so it must not serialize on the database parent key.
    let mutation_li = vec![CatalogMutation::put(&key, &value).with_cond(WriteCond::IfAbsent)];
    self.mutate(mutation_li, budget).await.map(|_| ())
  }

  /// Resolves a user OID to its exact object key.
  pub async fn lookup_oid(
    &self,
    org_id: u64,
    db_id: u64,
    oid: u32,
    budget: TimeoutBudget,
  ) -> Result<Option<Vec<u8>>> {
    self.get_raw(&oid_key(org_id, db_id, oid), budget).await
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
        Some(WriteCond::IfAbsent),
        budget,
      )
      .await
      .map(|_| ())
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
      .map(|_| ())
  }

  /// Writes one table descriptor and its reverse OID row under one transaction and
  /// returns the epoch the value carries.
  ///
  /// A live descriptor is never published under epoch zero, which the
  /// invalidation stream reserves for a deleted table. An upsert also reads the
  /// stored header so it cannot regress a sequence a peer advanced, while a
  /// create keeps a write-only transaction on the row itself: its `IfAbsent`
  /// precondition already fences a concurrent row.
  pub(super) async fn write_table_with_ext(
    &self,
    meta: &TableMeta,
    catalog_epoch: u64,
    ext_li: &TableExtList,
    cond: Option<WriteCond>,
    budget: TimeoutBudget,
  ) -> Result<u64> {
    validate_table(meta)?;
    validate_table_ext_write(ext_li)?;
    let key = TableKey::new(meta.org_id, meta.db_id, meta.schema_id, meta.table_id);
    let observed = self.cache.observed_epoch(key);
    let mut txn = self.begin_txn(budget).await?;
    let (mutation_li, next_epoch) = match self
      .prepare_write_table_with_ext(&mut txn, (meta, ext_li), (catalog_epoch, cond), budget)
      .await
    {
      Ok(prepared) => prepared,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err);
      }
    };
    self.commit_txn(txn, mutation_li, budget).await?;
    // A committed create or upsert makes any absent hint for this name stale.
    self.cache.name_forget(
      meta.org_id.get(),
      meta.db_id.get(),
      meta.schema_id.get(),
      meta.name.as_str(),
    );
    let _ = self
      .cache
      .put_with_ext_if_fresh(meta.clone(), ext_li.clone(), observed);
    Ok(next_epoch)
  }

  /// Prepares write/upsert mutations inside `txn`; caller rolls back `txn` on any error.
  async fn prepare_write_table_with_ext(
    &self,
    txn: &mut B::Txn,
    (meta, ext_li): (&TableMeta, &TableExtList),
    (catalog_epoch, cond): (u64, Option<WriteCond>),
    budget: TimeoutBudget,
  ) -> Result<(Vec<CatalogMutation>, u64)> {
    let deadline = budget.effective_deadline_checked()?;
    self
      .require_parent_schema(txn, meta.org_id, meta.db_id, meta.schema_id, budget)
      .await?;
    let obj = obj_key(
      meta.org_id.get(),
      meta.db_id.get(),
      meta.schema_id.get(),
      meta.table_id.get(),
    );
    let name_key = meta_name_key(
      meta.org_id.get(),
      meta.db_id.get(),
      meta.schema_id.get(),
      CatalogNameKind::Table,
      meta.name.as_str(),
    );
    let mut old_name_to_delete = None;
    let mut write_name = true;
    let mut old_oid_to_delete = None;
    let mut write_oid = meta.pg_oid != 0;
    let next_epoch = match cond {
      Some(WriteCond::IfAbsent) => catalog_epoch.max(1),
      _ => {
        let old_raw = txn.get(&obj, deadline).await?;
        let mut prior_epoch = 0_u64;
        if let Some(raw) = old_raw.as_deref() {
          let (old_meta, _, old_epoch) = TableMeta::decode_with_ext_epoch_for(
            KeyspaceId::DEFAULT,
            meta.org_id,
            meta.db_id,
            meta.schema_id,
            meta.table_id,
            raw,
          )?;
          prior_epoch = old_epoch;
          if old_meta.name != meta.name {
            old_name_to_delete = Some(meta_name_key(
              meta.org_id.get(),
              meta.db_id.get(),
              meta.schema_id.get(),
              CatalogNameKind::Table,
              old_meta.name.as_str(),
            ));
          } else {
            // The name key already points at this descriptor; rewriting it
            // would collide with its own `IfAbsent` precondition.
            write_name = false;
          }
          if old_meta.pg_oid != meta.pg_oid {
            if old_meta.pg_oid != 0 {
              old_oid_to_delete = Some(oid_key(
                meta.org_id.get(),
                meta.db_id.get(),
                old_meta.pg_oid,
              ));
            }
          } else {
            // The reverse-OID row already points at this descriptor.
            write_oid = false;
          }
        }
        catalog_epoch.max(prior_epoch).max(1)
      }
    };
    let put_obj = CatalogMutation::put(&obj, &meta.encode_with_ext(next_epoch, ext_li)?);
    let entry = match cond {
      Some(cond) => put_obj.with_cond(cond),
      None => put_obj,
    };
    let mut mutation_li = vec![entry];
    if write_name {
      mutation_li.push(
        CatalogMutation::put(&name_key, &meta.table_id.get().to_be_bytes())
          .with_cond(WriteCond::IfAbsent),
      );
    }
    if let Some(old_name_key) = old_name_to_delete {
      mutation_li.push(CatalogMutation::delete(&old_name_key));
    }
    if let Some(old_oid_key) = old_oid_to_delete {
      mutation_li.push(CatalogMutation::delete(&old_oid_key));
    }
    if write_oid {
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
    Ok((mutation_li, next_epoch))
  }

  /// Loads one full table descriptor together with its dialect extensions.
  pub async fn get_table_with_ext(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    table_id: TableId,
    budget: TimeoutBudget,
  ) -> Result<Option<(TableMeta, TableExtList)>> {
    let key = TableKey::new(org_id, db_id, schema_id, table_id);
    if let Some(cached) = self.cache.get_cached(key) {
      return Ok(Some(((*cached.meta).clone(), cached.ext_li.clone())));
    }
    let observed = self.cache.observed_epoch(key);
    let raw = self
      .get_raw(
        &obj_key(org_id.get(), db_id.get(), schema_id.get(), table_id.get()),
        budget,
      )
      .await?;
    let Some(raw) = raw else {
      return Ok(None);
    };
    let (meta, ext_li) = TableMeta::decode_with_ext_for(
      KeyspaceId::DEFAULT,
      org_id,
      db_id,
      schema_id,
      table_id,
      &raw,
    )?;
    let _ = self
      .cache
      .put_with_ext_if_fresh(meta.clone(), ext_li.clone(), observed);
    Ok(Some((meta, ext_li)))
  }

  /// Loads one table descriptor as a shared handle without a deep copy.
  pub async fn get_table_rc(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    table_id: TableId,
    budget: TimeoutBudget,
  ) -> Result<Option<Rc<TableMeta>>> {
    let key = TableKey::new(org_id, db_id, schema_id, table_id);
    if let Some(cached) = self.cache.get_cached(key) {
      return Ok(Some(Rc::clone(&cached.meta)));
    }
    let observed = self.cache.observed_epoch(key);
    let raw = self
      .get_raw(
        &obj_key(org_id.get(), db_id.get(), schema_id.get(), table_id.get()),
        budget,
      )
      .await?;
    let Some(raw) = raw else {
      return Ok(None);
    };
    let (meta, ext_li) = TableMeta::decode_with_ext_for(
      KeyspaceId::DEFAULT,
      org_id,
      db_id,
      schema_id,
      table_id,
      &raw,
    )?;
    let cached = Rc::new(CachedTable::new(meta, ext_li));
    // A concurrent invalidation may reject the install after this load already
    // observed a consistent snapshot. The caller still gets that snapshot, just
    // as `get_table_with_ext` does, instead of a spurious "table not found".
    let _ = self.cache.put_rc_if_fresh(Rc::clone(&cached), observed);
    Ok(Some(Rc::clone(&cached.meta)))
  }

  /// Lists every table descriptor belonging to `(org_id, db_id)`.
  pub async fn list_table_li(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    budget: TimeoutBudget,
  ) -> Result<Vec<TableMeta>> {
    let begin = obj_db_prefix(org_id.get(), db_id.get());
    let end = prefix_end(&begin).ok_or(Error::CorruptKey)?;
    let pair_li = self.scan_raw(begin, end, budget).await?;
    let mut table_li = Vec::with_capacity(pair_li.len());
    for (key, raw) in pair_li {
      let (k_org, k_db, k_schema, k_table) = parse_obj_key(&key).ok_or(Error::CorruptKey)?;
      if k_org != org_id.get() || k_db != db_id.get() {
        return Err(Error::CorruptKey);
      }
      table_li.push(TableMeta::decode_for(
        KeyspaceId::DEFAULT,
        org_id,
        db_id,
        SchemaId::new(k_schema),
        TableId::new(k_table),
        &raw,
      )?);
    }
    Ok(table_li)
  }

  /// Lists every table descriptor together with its dialect extensions inside `(org_id, db_id)`.
  pub async fn list_table_with_ext_li(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    budget: TimeoutBudget,
  ) -> Result<Vec<(TableMeta, TableExtList)>> {
    let ts = self.store_ts_u64(budget).await?;
    let pair_li = self.scan_table_at(org_id, db_id, ts, budget).await?;
    let mut table_li = Vec::with_capacity(pair_li.len());
    for (key, raw) in pair_li {
      let (k_org, k_db, k_schema, k_table) = parse_obj_key(&key).ok_or(Error::CorruptKey)?;
      if k_org != org_id.get() || k_db != db_id.get() {
        return Err(Error::CorruptKey);
      }
      let (meta, ext_li, _) = TableMeta::decode_with_ext_epoch_for(
        KeyspaceId::DEFAULT,
        org_id,
        db_id,
        SchemaId::new(k_schema),
        TableId::new(k_table),
        &raw,
      )?;
      table_li.push((meta, ext_li));
    }
    Ok(table_li)
  }

  /// Lists every table descriptor together with its dialect extensions and the
  /// catalog epoch its value was published under, at an existing snapshot.
  ///
  /// A core that starts cold reads the persisted epoch with the descriptors, so
  /// its next rewrite continues the monotonic sequence instead of restarting it
  /// from zero.
  pub async fn list_table_with_ext_li_at(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    ts: Tso,
    budget: TimeoutBudget,
  ) -> Result<Vec<(TableMeta, TableExtList, u64)>> {
    let pair_li = self.scan_table_at(org_id, db_id, ts.get(), budget).await?;
    let mut table_li = Vec::with_capacity(pair_li.len());
    for (key, raw) in pair_li {
      let (k_org, k_db, k_schema, k_table) = parse_obj_key(&key).ok_or(Error::CorruptKey)?;
      if k_org != org_id.get() || k_db != db_id.get() {
        return Err(Error::CorruptKey);
      }
      let (meta, ext_li, catalog_epoch) = TableMeta::decode_with_ext_epoch_for(
        KeyspaceId::DEFAULT,
        org_id,
        db_id,
        SchemaId::new(k_schema),
        TableId::new(k_table),
        &raw,
      )?;
      table_li.push((meta, ext_li, catalog_epoch));
    }
    Ok(table_li)
  }

  /// Removes the `SYS_META_NAME` index entry of a table if it still points to `key.table_id`.
  ///
  /// Used after online executor table drops where the core table row deletion
  /// went through `DdlExecutor` rather than `Catalog::delete_table_bundle`.
  pub async fn delete_table_name_entry(
    &self,
    key: TableKey,
    name: &str,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let (org_id, db_id, schema_id, table_id) = key.typed();
    let deadline = budget.effective_deadline_checked()?;
    let name_key = meta_name_key(
      org_id.get(),
      db_id.get(),
      schema_id.get(),
      CatalogNameKind::Table,
      name,
    );
    let txn = self.begin_txn(budget).await?;
    let raw = match txn.get(&name_key, deadline).await {
      Ok(Some(raw)) => raw,
      Ok(None) => {
        let _ = txn.rollback().await;
        return Ok(());
      }
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err.into());
      }
    };
    let stored_id = match decode_u64_be(&raw) {
      Ok(id) => id,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err);
      }
    };
    if stored_id != table_id.get() {
      let _ = txn.rollback().await;
      return Ok(());
    }
    self
      .commit_txn(txn, vec![CatalogMutation::delete(&name_key)], budget)
      .await
      .map(|_| ())
  }

  /// Checks via O(1) point lookups whether a table named `name` currently exists in `schema_id`.
  pub async fn table_exists_by_name(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    name: &str,
    budget: TimeoutBudget,
  ) -> Result<bool> {
    let deadline = budget.effective_deadline_checked()?;
    let txn = self.begin_txn(budget).await?;
    let res = table_exists_in_txn(&txn, (org_id, db_id, schema_id), name, deadline).await;
    let _ = txn.rollback().await;
    res
  }

  /// Loads one table descriptor together with its extensions by exact name in O(1) point reads.
  pub async fn get_table_by_name(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    name: &str,
    budget: TimeoutBudget,
  ) -> Result<Option<(TableMeta, TableExtList)>> {
    let deadline = budget.effective_deadline_checked()?;
    let txn = self.begin_txn(budget).await?;
    let res = get_table_in_txn(&txn, (org_id, db_id, schema_id), name, deadline).await;
    let _ = txn.rollback().await;
    res
  }

  /// Scans the descriptor range of one database at `ts`.
  async fn scan_table_at(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    ts: u64,
    budget: TimeoutBudget,
  ) -> Result<Vec<RawPair>> {
    let begin = obj_db_prefix(org_id.get(), db_id.get());
    let end = prefix_end(&begin).ok_or(Error::CorruptKey)?;
    self.scan_at(&begin, &end, ts, budget).await
  }
}

async fn table_exists_in_txn<T: KvTxn>(
  txn: &T,
  (org_id, db_id, schema_id): (OrgId, DatabaseId, SchemaId),
  name: &str,
  deadline: Option<DeadlineMs>,
) -> Result<bool> {
  let name_key = meta_name_key(
    org_id.get(),
    db_id.get(),
    schema_id.get(),
    CatalogNameKind::Table,
    name,
  );
  let Some(raw) = txn.get(&name_key, deadline).await? else {
    return Ok(false);
  };
  let table_id = decode_u64_be(&raw)?;
  let obj = obj_key(org_id.get(), db_id.get(), schema_id.get(), table_id);
  Ok(txn.get(&obj, deadline).await?.is_some())
}

async fn get_table_in_txn<T: KvTxn>(
  txn: &T,
  (org_id, db_id, schema_id): (OrgId, DatabaseId, SchemaId),
  name: &str,
  deadline: Option<DeadlineMs>,
) -> Result<Option<(TableMeta, TableExtList)>> {
  let name_key = meta_name_key(
    org_id.get(),
    db_id.get(),
    schema_id.get(),
    CatalogNameKind::Table,
    name,
  );
  let Some(raw) = txn.get(&name_key, deadline).await? else {
    return Ok(None);
  };
  let table_id = decode_u64_be(&raw)?;
  let obj = obj_key(org_id.get(), db_id.get(), schema_id.get(), table_id);
  let Some(obj_raw) = txn.get(&obj, deadline).await? else {
    return Ok(None);
  };
  let (meta, ext_li, _) = TableMeta::decode_with_ext_epoch_for(
    KeyspaceId::DEFAULT,
    org_id,
    db_id,
    schema_id,
    TableId::new(table_id),
    &obj_raw,
  )?;
  Ok(Some((meta, ext_li)))
}

fn decode_u64_be(raw: &[u8]) -> Result<u64> {
  let bytes: [u8; 8] = raw.try_into().map_err(|_| Error::CorruptValue)?;
  Ok(u64::from_be_bytes(bytes))
}

/// Rejects an unversioned or unknown partition hash descriptor before a write.
pub(super) fn validate_table_ext_write(ext_li: &TableExtList) -> Result<()> {
  if let Some(part) = ext_li.partition() {
    part.validate_write()?;
  }
  Ok(())
}
