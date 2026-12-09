//! Inbound apply sink backed by one core TiKV client.

use super::*;

type MappedRow = (Handle, Vec<(ColId, OwnedDatum)>);

/// Storage binding of one inbound replication sink.
pub struct InboundSinkStorage {
  /// Local cluster handle used for mock transactions.
  #[cfg(feature = "mock")]
  pub cluster: MockCluster,
  /// Real TiKV client when the sink targets a cluster.
  pub real_client: Option<TiKvClient>,
  /// Resolved keyspace of the target database.
  pub keyspace: KeyspaceCodec,
}

/// Applies replicated changes from a remote publisher straight into local
/// [`TableStore`] with `txn_source = REPL_INBOUND_SOURCE` for loop avoidance.
pub struct EmbedInboundSink {
  #[cfg(feature = "mock")]
  cluster: MockCluster,
  real_client: Option<TiKvClient>,
  #[cfg(feature = "mock")]
  keyspace: KeyspaceCodec,
  dir: Rc<RefCell<TenantCatalog>>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  active_txn: Option<SqlTxn>,
  txn_source: u64,
  oid_map: DynamicOidMap,
  rel_table: HashMap<u32, InboundRelation>,
  last_rel: Option<InboundRelation>,
  tier2: Tier2State,
  auto_id: Rc<AutoIdCache>,
}

/// Encodes the handle of an inbound row from its handle column type.
///
/// Replication must never address a row with a fabricated key: a value that
/// cannot be encoded losslessly into the handle column type is a fault.
fn replay_handle(meta: &TableMeta, hcol: ColId, row: &[(ColId, OwnedDatum)]) -> ReplResult<Handle> {
  let col_ty = meta
    .column(hcol)
    .ok_or_else(|| ReplError::Hook(format!("missing handle column {}", hcol.get())))?
    .pg_type;
  let value = row
    .iter()
    .find(|(cid, _)| *cid == hcol)
    .map_or(&OwnedDatum::Null, |(_, datum)| datum);
  anydb_exec::pk_handle_of_value(value, col_ty)
    .map_err(|err| ReplError::Hook(format!("handle encoding failed: {err}")))
}

/// Encodes the storage handle of one inbound row.
///
/// A declared primary key that cannot be encoded is a replication fault: the
/// synthetic single-column fallback would address a row that never matches the
/// source. Only a genuinely primary-key-less table uses that fallback.
fn inbound_handle(meta: &TableMeta, val_li: &[(ColId, OwnedDatum)]) -> ReplResult<Handle> {
  if let Some(handle) = encode_pk_handle(meta, val_li) {
    return Ok(handle);
  }
  if pk_col_li(meta).is_some() {
    return Err(ReplError::Hook(format!(
      "primary key of \"{}\" cannot be encoded into a row handle",
      meta.name
    )));
  }
  replay_handle(meta, handle_col(meta), val_li)
}

impl EmbedInboundSink {
  /// Creates an inbound sink targeting one `(tenant_id, db_id)` database.
  #[must_use]
  pub fn new(
    storage: InboundSinkStorage,
    dir: Rc<RefCell<TenantCatalog>>,
    tenant_id: TenantId,
    db_id: DatabaseId,
    auto_id: Rc<AutoIdCache>,
  ) -> Self {
    Self {
      #[cfg(feature = "mock")]
      cluster: storage.cluster,
      real_client: storage.real_client,
      #[cfg(feature = "mock")]
      keyspace: storage.keyspace,
      dir,
      tenant_id,
      db_id,
      active_txn: None,
      txn_source: REPL_INBOUND_SOURCE,
      oid_map: DynamicOidMap::new(),
      rel_table: HashMap::default(),
      last_rel: None,
      tier2: Tier2State::new(),
      auto_id,
    }
  }

  /// Attaches shared `Tier2State` so inbound writes route partitions and update GIN indexes.
  #[must_use]
  pub fn with_tier2(mut self, tier2: Tier2State) -> Self {
    self.tier2 = tier2;
    self
  }

  /// Replaces the dynamic extension OID lookup table (seeded from `pg_type`).
  pub fn set_oid_map(&mut self, oid_map: DynamicOidMap) {
    self.oid_map = oid_map;
  }

  pub(crate) fn has_local_table(&self, name: &str) -> bool {
    self
      .dir
      .borrow()
      .table(self.tenant_id, self.db_id, name)
      .is_some()
  }

  fn target_table(&self, rel: &InboundRelation) -> ReplResult<(TableMeta, TableStore)> {
    let meta = {
      let dir = self.dir.borrow();
      dir
        .table(self.tenant_id, self.db_id, &rel.relname)
        .map(|embed| embed.meta.clone())
        .ok_or_else(|| {
          ReplError::Hook(format!(
            "target table \"{}.{}\" not found in local database",
            rel.nspname, rel.relname
          ))
        })?
    };
    let hcol = handle_col(&meta);
    let store =
      TableStore::new(meta.clone(), hcol).map_err(|err| ReplError::Hook(err.to_string()))?;
    Ok((meta, store))
  }

  fn leaf_table_li(&self, parent_name: &str) -> ReplResult<Vec<(TableMeta, TableStore)>> {
    let mut stack = self
      .tier2
      .partition_child_li(self.tenant_id, self.db_id, parent_name);
    let mut meta_li = Vec::new();
    {
      let dir = self.dir.borrow();
      while let Some(route) = stack.pop() {
        if self
          .tier2
          .is_partitioned(self.tenant_id, self.db_id, &route.child_name)
        {
          stack.extend(self.tier2.partition_child_li(
            self.tenant_id,
            self.db_id,
            &route.child_name,
          ));
          continue;
        }
        if let Some(embed) = dir.table(self.tenant_id, self.db_id, &route.child_name) {
          meta_li.push(embed.meta.clone());
        }
      }
    }
    let mut out = Vec::with_capacity(meta_li.len());
    for meta in meta_li {
      let hcol = handle_col(&meta);
      let store =
        TableStore::new(meta.clone(), hcol).map_err(|err| ReplError::Hook(err.to_string()))?;
      out.push((meta, store));
    }
    Ok(out)
  }

  async fn delete_from_leaf_li(
    &mut self,
    relation: &InboundRelation,
    key: &InboundRow,
    parent_table_id: u64,
    leaf_li: &[(TableMeta, TableStore)],
  ) -> ReplResult<()> {
    let handle_li: Vec<Handle> = leaf_li
      .iter()
      .map(|(leaf_meta, _)| self.extract_handle_from_row(relation, key, leaf_meta))
      .collect::<ReplResult<_>>()?;
    let mut gin_deleted = None;
    {
      let txn = self.ensure_txn().await?;
      for ((_, leaf_store), leaf_handle) in leaf_li.iter().zip(handle_li) {
        if leaf_store
          .delete(txn, &leaf_handle)
          .await
          .map_err(|err| ReplError::Hook(err.to_string()))?
        {
          gin_deleted = Some((parent_table_id, leaf_handle));
          break;
        }
      }
    }
    if let Some((table_id, handle)) = gin_deleted {
      let op = self.tier2.gin_op_delete(table_id, &handle);
      self.apply_gin_op(op).await?;
    }
    Ok(())
  }

  fn resolve_write_target(
    &self,
    parent: &TableMeta,
    val_li: &[(ColId, OwnedDatum)],
  ) -> ReplResult<WriteTarget> {
    let mut cur_meta = parent.clone();
    let mut cur_row = val_li.to_vec();
    while self
      .tier2
      .is_partitioned(self.tenant_id, self.db_id, cur_meta.name.as_str())
    {
      let key_col_li = self
        .tier2
        .partition_key_col_li(self.tenant_id, self.db_id, cur_meta.name.as_str())
        .unwrap_or_default();
      let mut key_row: Vec<PartValue> = Vec::with_capacity(key_col_li.len());
      for cid in &key_col_li {
        let datum = cur_row
          .iter()
          .find(|(c, _)| c == cid)
          .map_or(&OwnedDatum::Null, |(_, d)| d);
        let pv = datum_to_part_value(datum).ok_or_else(|| {
          ReplError::Hook(format!(
            "no partition of relation \"{}\" found for row",
            cur_meta.name
          ))
        })?;
        key_row.push(pv);
      }
      let route = self
        .tier2
        .route_partition_row(
          self.tenant_id,
          self.db_id,
          cur_meta.name.as_str(),
          &[key_row],
        )
        .ok_or_else(|| {
          ReplError::Hook(format!(
            "missing partition scheme for \"{}\"",
            cur_meta.name
          ))
        })?
        .map_err(ReplError::Hook)?;
      let child_meta = {
        let dir = self.dir.borrow();
        dir
          .table(self.tenant_id, self.db_id, &route.child_name)
          .map(|embed| embed.meta.clone())
          .ok_or_else(|| {
            ReplError::Hook(format!(
              "partition \"{}\" not found in local database",
              route.child_name
            ))
          })?
      };
      cur_row = remap_row_if_needed(&cur_meta, &child_meta, &cur_row);
      cur_meta = child_meta;
    }
    let hcol = handle_col(&cur_meta);
    let handle = inbound_handle(&cur_meta, &cur_row)?;
    let store =
      TableStore::new(cur_meta.clone(), hcol).map_err(|err| ReplError::Hook(err.to_string()))?;
    Ok((cur_meta, store, handle, cur_row))
  }

  fn ordered_parent_row(parent: &TableMeta, val_li: &[(ColId, OwnedDatum)]) -> Vec<OwnedDatum> {
    parent
      .column_li
      .iter()
      .map(|col| {
        val_li
          .iter()
          .find(|(cid, _)| *cid == col.col_id)
          .map_or(OwnedDatum::Null, |(_, d)| d.clone())
      })
      .collect()
  }

  fn encode_inbound_row(
    relation: &InboundRelation,
    meta: &TableMeta,
    stored: &[(ColId, OwnedDatum)],
  ) -> ReplResult<InboundRow> {
    let mut value_li = Vec::with_capacity(relation.col_li.len());
    let mut binary_li = Vec::with_capacity(relation.col_li.len());
    for col in &relation.col_li {
      let col_id = meta
        .column_li
        .iter()
        .find(|c| !c.dropped && c.name.as_str() == col.name)
        .or_else(|| {
          meta
            .column_li
            .iter()
            .find(|c| !c.dropped && c.name.eq_ignore_ascii_case(&col.name))
        })
        .map(|c| c.col_id);
      let datum = col_id
        .and_then(|cid| stored.iter().find(|(id, _)| *id == cid))
        .map_or(&OwnedDatum::Null, |(_, d)| d);
      if datum.is_null() {
        value_li.push(None);
      } else {
        let mut buf = Vec::new();
        encode_datum_text(datum.as_datum(), &mut buf)
          .map_err(|err| ReplError::Hook(err.to_string()))?;
        value_li.push(Some(buf));
      }
      binary_li.push(false);
    }
    Ok(InboundRow {
      value_li,
      binary_li,
    })
  }

  async fn begin_txn(&self, txn_source: u64) -> ReplResult<SqlTxn> {
    let cfg = SqlTxnCfg::new().with_txn_source(txn_source);
    match &self.real_client {
      Some(client) => SqlTxn::begin_tikv(client.clone(), cfg)
        .await
        .map_err(|err| ReplError::Backend(err.to_string())),
      #[cfg(feature = "mock")]
      None => SqlTxn::begin_mock(self.cluster.clone(), self.keyspace.clone(), cfg)
        .await
        .map_err(|err| ReplError::Backend(err.to_string())),
      #[cfg(not(feature = "mock"))]
      None => Err(ReplError::Backend(String::from(
        "no TiKV client is attached to the inbound sink",
      ))),
    }
  }

  async fn ensure_txn(&mut self) -> ReplResult<&mut SqlTxn> {
    if self.active_txn.is_none() {
      let txn = self.begin_txn(self.txn_source).await?;
      self.active_txn = Some(txn);
    }
    self
      .active_txn
      .as_mut()
      .ok_or_else(|| ReplError::Hook(String::from("missing inbound transaction")))
  }

  /// Applies one staged GIN mutation to the active inbound transaction.
  async fn apply_gin_op(&mut self, op: Option<GinOp>) -> ReplResult<()> {
    let Some(op) = op else {
      return Ok(());
    };
    if self.active_txn.is_none() {
      let txn = self.begin_txn(self.txn_source).await?;
      self.active_txn = Some(txn);
    }
    let Self {
      active_txn,
      tier2,
      auto_id,
      tenant_id,
      db_id,
      ..
    } = self;
    let txn = active_txn
      .as_mut()
      .ok_or_else(|| ReplError::Hook(String::from("missing inbound transaction")))?;
    let budget = txn.budget();
    let mut store = TiKvGinStore::new(txn);
    let alloc = GinDocAllocator::new(auto_id.as_ref());
    let ctx = GinWriteCtx {
      tenant_id: *tenant_id,
      db_id: *db_id,
      // Refill hint only; the subscriber never orders records by wall time.
      now_ms: unix_now_ms(),
      budget,
    };
    tier2
      .gin_apply_op_li(&mut store, &alloc, ctx, vec![op])
      .await
      .map_err(ReplError::Hook)
  }

  fn map_full_row(
    &self,
    relation: &InboundRelation,
    row: &InboundRow,
    meta: &TableMeta,
  ) -> ReplResult<MappedRow> {
    let val_li = self.map_full_values(relation, row, meta)?;
    let handle = inbound_handle(meta, &val_li)?;
    Ok((handle, val_li))
  }

  /// Resolves the full inbound tuple into column values without encoding a handle.
  fn map_full_values(
    &self,
    relation: &InboundRelation,
    row: &InboundRow,
    meta: &TableMeta,
  ) -> ReplResult<Vec<(ColId, OwnedDatum)>> {
    let decoded_li = decode_inbound_row(relation, row, &self.oid_map)?;
    let mut val_li: Vec<(ColId, OwnedDatum)> = Vec::with_capacity(meta.column_li.len());
    for col_meta in &meta.column_li {
      if col_meta.dropped || col_meta.attgenerated != GeneratedKind::None {
        continue;
      }
      let matched = relation
        .col_li
        .iter()
        .enumerate()
        .find(|(_, c)| c.name == col_meta.name.as_str())
        .or_else(|| {
          relation
            .col_li
            .iter()
            .enumerate()
            .find(|(_, c)| c.name.eq_ignore_ascii_case(col_meta.name.as_str()))
        });
      let datum = match matched.and_then(|(idx, _)| decoded_li.get(idx).cloned()) {
        Some(raw_datum) => coerce_for_column(col_meta, raw_datum)
          .map_err(|diag| ReplError::Hook(diag.message.to_string()))?,
        None => col_meta.default_val.clone().unwrap_or(OwnedDatum::Null),
      };
      val_li.push((col_meta.col_id, datum));
    }
    Ok(val_li)
  }

  fn extract_handle_from_row(
    &self,
    relation: &InboundRelation,
    row: &InboundRow,
    meta: &TableMeta,
  ) -> ReplResult<Handle> {
    // A full old row follows the same path as an insert, so composite primary
    // keys produce the same encoded handle on both sides of an UPDATE.
    if row.value_li.len() == relation.col_li.len() {
      return self
        .map_full_row(relation, row, meta)
        .map(|(handle, _)| handle);
    }
    let key_idx_li = relation.key_index_li();
    if key_idx_li.len() != row.value_li.len() {
      return Err(ReplError::Protocol(format!(
        "replica key tuple width {} does not match {} key columns",
        row.value_li.len(),
        key_idx_li.len()
      )));
    }
    let mut key_col_li = Vec::with_capacity(key_idx_li.len());
    for idx in &key_idx_li {
      let col = relation
        .col_li
        .get(*idx)
        .ok_or_else(|| ReplError::Protocol(String::from("missing key column descriptor")))?;
      key_col_li.push(col.clone());
    }
    let key_rel = InboundRelation {
      rel_id: relation.rel_id,
      nspname: relation.nspname.clone(),
      relname: relation.relname.clone(),
      replica_identity: relation.replica_identity,
      col_li: key_col_li,
    };
    let decoded_li = decode_inbound_row(&key_rel, row, &self.oid_map)?;
    let mut val_li: Vec<(ColId, OwnedDatum)> = Vec::with_capacity(decoded_li.len());
    for (key_col, datum) in key_rel.col_li.iter().zip(decoded_li) {
      let Some(target) = meta
        .column_li
        .iter()
        .find(|col| !col.dropped && col.name.eq_ignore_ascii_case(&key_col.name))
      else {
        continue;
      };
      let coerced = coerce_for_column(target, datum)
        .map_err(|diag| ReplError::Hook(diag.message.to_string()))?;
      val_li.push((target.col_id, coerced));
    }
    inbound_handle(meta, &val_li)
  }
}

impl InboundSink for EmbedInboundSink {
  async fn begin(&mut self, txn_source: u64) -> ReplResult<()> {
    self.txn_source = txn_source;
    if let Some(mut prev) = self.active_txn.take() {
      let _ = prev.rollback().await;
    }
    let txn = self.begin_txn(txn_source).await?;
    self.active_txn = Some(txn);
    Ok(())
  }

  async fn commit(&mut self) -> ReplResult<()> {
    if let Some(mut txn) = self.active_txn.take() {
      txn
        .commit()
        .await
        .map_err(|err| ReplError::Backend(err.to_string()))?;
    }
    Ok(())
  }

  async fn abort(&mut self) -> ReplResult<()> {
    if let Some(mut txn) = self.active_txn.take() {
      txn
        .rollback()
        .await
        .map_err(|err| ReplError::Backend(err.to_string()))?;
    }
    Ok(())
  }

  async fn relation(&mut self, relation: &InboundRelation) -> ReplResult<()> {
    self.last_rel = Some(relation.clone());
    self.rel_table.insert(relation.rel_id, relation.clone());
    Ok(())
  }

  async fn insert(&mut self, relation: &InboundRelation, row: &InboundRow) -> ReplResult<()> {
    let (meta, _) = self.target_table(relation)?;
    let val_li = self.map_full_values(relation, row, &meta)?;
    let (_, target_store, write_handle, target_val_li) =
      self.resolve_write_target(&meta, &val_li)?;
    let ord_row = Self::ordered_parent_row(&meta, &val_li);
    let col_pos = col_pos_map(&meta);
    let txn = self.ensure_txn().await?;
    let updated = target_store
      .update(txn, &write_handle, &target_val_li)
      .await
      .map_err(|err| ReplError::Hook(err.to_string()))?;
    if !updated {
      target_store
        .insert(txn, &write_handle, &target_val_li)
        .map_err(|err| ReplError::Hook(err.to_string()))?;
    }
    let op = self
      .tier2
      .gin_op_upsert(meta.table_id.get(), &write_handle, &ord_row, &col_pos);
    self.apply_gin_op(op).await?;
    Ok(())
  }

  async fn update(
    &mut self,
    relation: &InboundRelation,
    old: Option<&InboundRow>,
    row: &InboundRow,
  ) -> ReplResult<()> {
    let (meta, _) = self.target_table(relation)?;
    let val_li = self.map_full_values(relation, row, &meta)?;
    let (_, target_store, new_handle, target_val_li) = self.resolve_write_target(&meta, &val_li)?;
    let old_handle = match old {
      Some(old_row) => Some(self.extract_handle_from_row(relation, old_row, &meta)?),
      None => None,
    };
    let partitioned = self
      .tier2
      .is_partitioned(self.tenant_id, self.db_id, meta.name.as_str());
    let leaf_li = if partitioned {
      self.leaf_table_li(meta.name.as_str())?
    } else {
      Vec::new()
    };
    let ord_row = Self::ordered_parent_row(&meta, &val_li);
    let col_pos = col_pos_map(&meta);
    let updated = {
      let mut prev_deleted = false;
      let txn = self.ensure_txn().await?;
      if !partitioned
        && let Some(ref prev_handle) = old_handle
        && *prev_handle != new_handle
      {
        let _ = target_store
          .delete(txn, prev_handle)
          .await
          .map_err(|err| ReplError::Hook(err.to_string()))?;
        prev_deleted = true;
      }

      let updated = target_store
        .update(txn, &new_handle, &target_val_li)
        .await
        .map_err(|err| ReplError::Hook(err.to_string()))?;
      (updated, prev_deleted)
    };
    let (updated, prev_deleted) = updated;
    if prev_deleted && let Some(ref prev_handle) = old_handle {
      let op = self.tier2.gin_op_delete(meta.table_id.get(), prev_handle);
      self.apply_gin_op(op).await?;
    }

    if !updated {
      if partitioned && let Some(old_row) = old {
        self
          .delete_from_leaf_li(relation, old_row, meta.table_id.get(), &leaf_li)
          .await?;
      }
      let txn = self.ensure_txn().await?;
      target_store
        .insert(txn, &new_handle, &target_val_li)
        .map_err(|err| ReplError::Hook(err.to_string()))?;
    } else if partitioned
      && let Some(old_row) = old
      && let Some(ref prev_handle) = old_handle
      && *prev_handle != new_handle
    {
      self
        .delete_from_leaf_li(relation, old_row, meta.table_id.get(), &leaf_li)
        .await?;
    }
    let op = self
      .tier2
      .gin_op_upsert(meta.table_id.get(), &new_handle, &ord_row, &col_pos);
    self.apply_gin_op(op).await?;
    Ok(())
  }

  async fn delete(&mut self, relation: &InboundRelation, key: &InboundRow) -> ReplResult<()> {
    let (meta, store) = self.target_table(relation)?;
    if self
      .tier2
      .is_partitioned(self.tenant_id, self.db_id, meta.name.as_str())
    {
      let leaf_li = self.leaf_table_li(meta.name.as_str())?;
      return self
        .delete_from_leaf_li(relation, key, meta.table_id.get(), &leaf_li)
        .await;
    }
    let handle = self.extract_handle_from_row(relation, key, &meta)?;
    let txn = self.ensure_txn().await?;
    let _ = store
      .delete(txn, &handle)
      .await
      .map_err(|err| ReplError::Hook(err.to_string()))?;
    let op = self.tier2.gin_op_delete(meta.table_id.get(), &handle);
    self.apply_gin_op(op).await?;
    Ok(())
  }

  async fn truncate(&mut self, rel_id_li: &[u32], _option: u8) -> ReplResult<()> {
    let rel_li: Vec<InboundRelation> = rel_id_li
      .iter()
      .filter_map(|id| self.rel_table.get(id).cloned())
      .collect();
    for rel in rel_li {
      let Ok((meta, store)) = self.target_table(&rel) else {
        continue;
      };
      let parent_table_id = meta.table_id.get();
      let target_li = if self
        .tier2
        .is_partitioned(self.tenant_id, self.db_id, meta.name.as_str())
      {
        self.leaf_table_li(meta.name.as_str())?
      } else {
        vec![(meta, store)]
      };
      let mut deleted_handle_li = Vec::new();
      {
        let txn = self.ensure_txn().await?;
        for (_, tstore) in target_li {
          let proj = tstore.full_projection();
          let pair_li = tstore
            .scan(txn, None, None, u32::MAX, &proj)
            .await
            .map_err(|err| ReplError::Hook(err.to_string()))?;
          for (raw_key, _) in pair_li {
            let handle = tstore
              .decode_row_handle(&raw_key)
              .map_err(|err| ReplError::Hook(err.to_string()))?;
            let _ = tstore
              .delete(txn, &handle)
              .await
              .map_err(|err| ReplError::Hook(err.to_string()))?;
            deleted_handle_li.push(handle);
          }
        }
      }
      for handle in deleted_handle_li {
        let op = self.tier2.gin_op_delete(parent_table_id, &handle);
        self.apply_gin_op(op).await?;
      }
    }
    Ok(())
  }

  async fn read_row(
    &mut self,
    relation: &InboundRelation,
    key: &InboundRow,
  ) -> ReplResult<Option<InboundRow>> {
    let (meta, store) = self.target_table(relation)?;
    if self
      .tier2
      .is_partitioned(self.tenant_id, self.db_id, meta.name.as_str())
    {
      let leaf_li = self.leaf_table_li(meta.name.as_str())?;
      let handle_li: Vec<Handle> = leaf_li
        .iter()
        .map(|(leaf_meta, _)| self.extract_handle_from_row(relation, key, leaf_meta))
        .collect::<ReplResult<_>>()?;
      let txn = self.ensure_txn().await?;
      for ((leaf_meta, leaf_store), leaf_handle) in leaf_li.iter().zip(handle_li) {
        let proj = leaf_store.full_projection();
        if let Some(stored) = leaf_store
          .get(txn, &leaf_handle, &proj)
          .await
          .map_err(|err| ReplError::Hook(err.to_string()))?
        {
          return Ok(Some(Self::encode_inbound_row(
            relation, leaf_meta, &stored,
          )?));
        }
      }
      return Ok(None);
    }
    let handle = self.extract_handle_from_row(relation, key, &meta)?;
    let proj = store.full_projection();
    let txn = self.ensure_txn().await?;
    let Some(stored) = store
      .get(txn, &handle, &proj)
      .await
      .map_err(|err| ReplError::Hook(err.to_string()))?
    else {
      return Ok(None);
    };
    Ok(Some(Self::encode_inbound_row(relation, &meta, &stored)?))
  }

  async fn copy_row(&mut self, raw: &[u8]) -> ReplResult<()> {
    let rel = self.last_rel.clone().ok_or_else(|| {
      ReplError::Protocol(String::from("COPY row arrived before relation metadata"))
    })?;
    if raw.is_empty() {
      return Ok(());
    }
    let trimmed = raw.strip_suffix(b"\n").unwrap_or(raw);
    for raw_line in trimmed.split(|byte| *byte == b'\n') {
      let line = raw_line.strip_suffix(b"\r").unwrap_or(raw_line);
      if line == b"\\." || (line.is_empty() && rel.col_li.len() != 1) {
        continue;
      }
      let inbound_row = parse_text_copy_line(line, rel.col_li.len())?;
      self.insert(&rel, &inbound_row).await?;
    }
    Ok(())
  }

  async fn set_session_replication_role(&mut self, _replica: bool) -> ReplResult<()> {
    Ok(())
  }
}
