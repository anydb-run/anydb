//! Table and OID point-lookup API.

use super::*;
use crate::model::SchemaDiffKind;

/// Magic header identifying an explicit `TRUNCATE` payload inside `SYS_SCHEMA_DIFF`.
const TRUNCATE_DIFF_MAGIC: &[u8; 4] = b"TRNC";
/// Wire format version of an encoded `TRUNCATE` diff payload.
const TRUNCATE_DIFF_VER: u8 = 1;
/// Byte length of one encoded `TRUNCATE` diff payload.
const TRUNCATE_DIFF_LEN: usize = 42;
/// Option bit indicating `TRUNCATE ... CASCADE`.
const TRUNCATE_DIFF_OPT_CASCADE: u8 = 0x01;
/// Option bit indicating `TRUNCATE ... RESTART IDENTITY`.
const TRUNCATE_DIFF_OPT_RESTART_IDENTITY: u8 = 0x02;

/// Decoded fields of an explicit `TRUNCATE` diff payload:
/// `(table_version, old_phys_table_id, new_phys_table_id, pg_oid, cascade, restart_identity)`.
pub type TruncateDiffParts = (u64, i64, i64, u32, bool, bool);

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
    let mutation_li = vec![CatalogMutation::put(&key, &value)];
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
    let deadline = budget.effective_deadline_checked()?;
    let mut txn = self.begin_txn(budget).await?;
    self
      .require_parent_schema(&mut txn, meta.org_id, meta.db_id, meta.schema_id, budget)
      .await?;
    let old_key = TableKey::new(meta.org_id, meta.db_id, src_schema, meta.table_id);
    let new_key = TableKey::new(meta.org_id, meta.db_id, meta.schema_id, meta.table_id);
    let observed = self.cache.observed_epoch(new_key);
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
    let (old_meta, _, old_epoch) = TableMeta::decode_with_ext_epoch(&old_raw)?;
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
    if meta.pg_oid != 0 {
      mutation_li.push(CatalogMutation::put(
        &oid_key(meta.org_id.get(), meta.db_id.get(), meta.pg_oid),
        &oid_value(
          meta.org_id.get(),
          meta.db_id.get(),
          meta.schema_id.get(),
          meta.table_id.get(),
        ),
      ));
    }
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
    let (org_id, db_id, schema_id, table_id) = key.typed();
    let deadline = budget.effective_deadline_checked()?;
    let txn = self.begin_txn(budget).await?;
    let obj = obj_key(org_id.get(), db_id.get(), schema_id.get(), table_id.get());
    let mut mutation_li = vec![CatalogMutation::delete(&obj)];
    if let Some(old_raw) = txn.get(&obj, deadline).await? {
      let old_meta = TableMeta::decode(&old_raw)?;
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
    self.commit_txn(txn, mutation_li, budget).await?;
    self
      .cache
      .remove(TableKey::new(org_id, db_id, schema_id, table_id));
    Ok(())
  }

  /// Writes one table descriptor and its reverse OID row under one transaction and
  /// returns the epoch the value carries.
  ///
  /// A live descriptor is never published under epoch zero, which the
  /// invalidation stream reserves for a deleted table. An upsert also reads the
  /// stored header so it cannot regress a sequence a peer advanced, while a
  /// create keeps a write-only transaction on the row itself: its `IfAbsent`
  /// precondition already fences a concurrent row.
  async fn write_table_with_ext(
    &self,
    meta: &TableMeta,
    catalog_epoch: u64,
    ext_li: &TableExtList,
    cond: Option<WriteCond>,
    budget: TimeoutBudget,
  ) -> Result<u64> {
    validate_table(meta)?;
    validate_table_ext_write(ext_li)?;
    let deadline = budget.effective_deadline_checked()?;
    let mut txn = self.begin_txn(budget).await?;
    self
      .require_parent_schema(&mut txn, meta.org_id, meta.db_id, meta.schema_id, budget)
      .await?;
    let key = TableKey::new(meta.org_id, meta.db_id, meta.schema_id, meta.table_id);
    let observed = self.cache.observed_epoch(key);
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
    let next_epoch = match cond {
      Some(WriteCond::IfAbsent) => catalog_epoch.max(1),
      _ => {
        let old_raw = txn.get(&obj, deadline).await?;
        let mut prior_epoch = 0_u64;
        if let Some(raw) = old_raw.as_deref() {
          let (old_meta, _, old_epoch) = TableMeta::decode_with_ext_epoch(raw)?;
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
    if meta.pg_oid != 0 {
      mutation_li.push(CatalogMutation::put(
        &oid_key(meta.org_id.get(), meta.db_id.get(), meta.pg_oid),
        &oid_value(
          meta.org_id.get(),
          meta.db_id.get(),
          meta.schema_id.get(),
          meta.table_id.get(),
        ),
      ));
    }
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
    let (meta, ext_li) = TableMeta::decode_with_ext(&raw)?;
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
    let (meta, ext_li) = TableMeta::decode_with_ext(&raw)?;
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
    for (_, raw) in pair_li {
      table_li.push(TableMeta::decode(&raw)?);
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
    for (_, raw) in pair_li {
      let (meta, ext_li, _) = TableMeta::decode_with_ext_epoch(&raw)?;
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
    for (_, raw) in pair_li {
      let (meta, ext_li, catalog_epoch) = TableMeta::decode_with_ext_epoch(&raw)?;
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
    let Some(raw) = txn.get(&name_key, deadline).await? else {
      return Ok(());
    };
    if decode_u64_be(&raw)? != table_id.get() {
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
    let (meta, ext_li, _) = TableMeta::decode_with_ext_epoch(&obj_raw)?;
    Ok(Some((meta, ext_li)))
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

  /// Encodes an explicit `TRUNCATE` operation payload for `SYS_SCHEMA_DIFF`.
  ///
  /// Storing the table identity, actual committed `table_version`, retired and
  /// replacement physical table ids, `pg_oid`, and statement options directly in
  /// the atomic schema diff ensures logical replication never guesses truncates
  /// from version numbers or out-of-band markers.
  #[must_use]
  pub fn encode_truncate_diff_payload(
    meta: &TableMeta,
    old_phys_table_id: i64,
    cascade: bool,
    restart_identity: bool,
  ) -> Vec<u8> {
    let opt = (u8::from(cascade) * TRUNCATE_DIFF_OPT_CASCADE)
      | (u8::from(restart_identity) * TRUNCATE_DIFF_OPT_RESTART_IDENTITY);
    let mut out = Vec::with_capacity(TRUNCATE_DIFF_LEN);
    out.extend_from_slice(TRUNCATE_DIFF_MAGIC);
    out.push(TRUNCATE_DIFF_VER);
    out.push(opt);
    out.extend_from_slice(&meta.table_id.get().to_be_bytes());
    out.extend_from_slice(&meta.table_version.to_be_bytes());
    out.extend_from_slice(&old_phys_table_id.to_be_bytes());
    out.extend_from_slice(&meta.phys_table_id.to_be_bytes());
    out.extend_from_slice(&meta.pg_oid.to_be_bytes());
    out
  }

  /// Decodes an explicit `TRUNCATE` operation from `diff.payload`, returning
  /// `(table_version, old_phys_table_id, new_phys_table_id, pg_oid, cascade, restart_identity)`
  /// when `diff` carries a committed physical-table truncate record.
  pub fn decode_truncate_diff(diff: &SchemaDiff) -> Result<Option<TruncateDiffParts>> {
    if diff.payload.is_empty() || !diff.payload.starts_with(TRUNCATE_DIFF_MAGIC) {
      return Ok(None);
    }
    if diff.kind != SchemaDiffKind::Alter {
      return Err(Error::CorruptValue);
    }
    let raw: &[u8; TRUNCATE_DIFF_LEN] = diff
      .payload
      .as_slice()
      .try_into()
      .map_err(|_| Error::CorruptValue)?;
    if raw[4] != TRUNCATE_DIFF_VER {
      return Err(Error::CorruptValue);
    }
    let opt = raw[5];
    if opt & !(TRUNCATE_DIFF_OPT_CASCADE | TRUNCATE_DIFF_OPT_RESTART_IDENTITY) != 0 {
      return Err(Error::CorruptValue);
    }
    let table_id = u64::from_be_bytes([
      raw[6], raw[7], raw[8], raw[9], raw[10], raw[11], raw[12], raw[13],
    ]);
    if table_id != diff.table_id.get() {
      return Err(Error::CorruptValue);
    }
    let table_version = u64::from_be_bytes([
      raw[14], raw[15], raw[16], raw[17], raw[18], raw[19], raw[20], raw[21],
    ]);
    let old_phys = i64::from_be_bytes([
      raw[22], raw[23], raw[24], raw[25], raw[26], raw[27], raw[28], raw[29],
    ]);
    let new_phys = i64::from_be_bytes([
      raw[30], raw[31], raw[32], raw[33], raw[34], raw[35], raw[36], raw[37],
    ]);
    if table_version == 0
      || old_phys < FIRST_USER_PHYS_TABLE_ID
      || new_phys < FIRST_USER_PHYS_TABLE_ID
      || old_phys == new_phys
    {
      return Err(Error::CorruptValue);
    }
    let pg_oid = u32::from_be_bytes([raw[38], raw[39], raw[40], raw[41]]);
    let cascade = opt & TRUNCATE_DIFF_OPT_CASCADE != 0;
    let restart_identity = opt & TRUNCATE_DIFF_OPT_RESTART_IDENTITY != 0;
    Ok(Some((
      table_version,
      old_phys,
      new_phys,
      pg_oid,
      cascade,
      restart_identity,
    )))
  }
}

fn decode_u64_be(raw: &[u8]) -> Result<u64> {
  let bytes: [u8; 8] = raw.try_into().map_err(|_| Error::CorruptValue)?;
  Ok(u64::from_be_bytes(bytes))
}

/// Rejects an unversioned or unknown partition hash descriptor before a write.
fn validate_table_ext_write(ext_li: &TableExtList) -> Result<()> {
  if let Some(part) = ext_li.partition() {
    part.validate_write()?;
  }
  Ok(())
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
