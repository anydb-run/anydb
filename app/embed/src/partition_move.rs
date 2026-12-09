//! `MoveHost` adapter driving `anydb_partition::move_row` inside the active DML `SqlTxn`.

use anydb_base::{
  ColId, DatabaseId, LockStrength, LockWait, OwnedDatum, SQLSTATE_SERIALIZATION_FAILURE, TenantId,
  TimeoutBudget,
};
use anydb_catalog::{SchemaFence, TableMeta};
use anydb_engine_spi::SessionIdentity;
use anydb_index::Handle;
use anydb_kv_proto::kvrpcpb::Assertion;
use anydb_partition::{
  Error as AnydbPartitionError, IndexKey, MoveHost, MovePlan, PartitionDirectory, PartitionScheme,
  RowImage, TriggerEvent, UniqueIndexSpec, move_row,
};
use anydb_pg_err::PgDiag;
use anydb_pg_proto::PgResult;
use anydb_store::{Error as StoreError, SqlTxn, TableStore, UsageDelta};

use crate::{
  engine::EngineCtx,
  sql::{
    dml::{col_value, remap_row_if_needed},
    exec_bridge::store_diag,
  },
  tier2::datum_to_part_value,
};

/// Inputs needed to move one row between partitions via [`anydb_partition::move_row`].
pub(crate) struct PartitionMoveReq<'a> {
  pub engine: &'a EngineCtx,
  pub auth: &'a SessionIdentity,
  pub budget: TimeoutBudget,
  pub txn: &'a mut SqlTxn,
  pub parent_meta: &'a TableMeta,
  pub old_store: &'a TableStore,
  pub old_handle: &'a Handle,
  pub old_val_li: &'a [(ColId, OwnedDatum)],
  pub old_raw_opt: Option<&'a [u8]>,
  pub dest_store: &'a TableStore,
  pub new_handle: &'a Handle,
  pub dest_row: &'a [(ColId, OwnedDatum)],
  pub new_val_li: &'a [(ColId, OwnedDatum)],
}

/// Transactional `MoveHost` adapter over the caller's enclosing [`SqlTxn`].
pub(crate) struct EmbedMoveHost<'a> {
  engine: &'a EngineCtx,
  txn: &'a mut SqlTxn,
  tenant_id: TenantId,
  db_id: DatabaseId,
  src_meta: &'a TableMeta,
  dst_meta: &'a TableMeta,
  savepoint_seq: u32,
  savepoint_stack: Vec<String>,
  src_row_len: usize,
}

impl<'a> EmbedMoveHost<'a> {
  fn new(
    engine: &'a EngineCtx,
    txn: &'a mut SqlTxn,
    src_meta: &'a TableMeta,
    dst_meta: &'a TableMeta,
    src_row_len: usize,
  ) -> Self {
    Self {
      engine,
      txn,
      tenant_id: src_meta.tenant_id,
      db_id: src_meta.db_id,
      src_meta,
      dst_meta,
      savepoint_seq: 0,
      savepoint_stack: Vec::new(),
      src_row_len,
    }
  }

  fn scope_for_phys(&self, phys_table_id: i64) -> Option<anydb_base::ScopeId> {
    if phys_table_id == self.src_meta.phys_table_id {
      self.src_meta.scope_id
    } else if phys_table_id == self.dst_meta.phys_table_id {
      self.dst_meta.scope_id
    } else {
      None
    }
  }
}

impl MoveHost for EmbedMoveHost<'_> {
  async fn savepoint(&mut self, _budget: TimeoutBudget) -> anydb_partition::Result<()> {
    if !self.src_meta.tier_policy.allows_write() || !self.dst_meta.tier_policy.allows_write() {
      return Err(AnydbPartitionError::Host("partition tier is read-only"));
    }
    self.savepoint_seq = self.savepoint_seq.saturating_add(1);
    let name = format!("__part_move_{}", self.savepoint_seq);
    self.txn.savepoint(&name).map_err(store_to_part)?;
    self.savepoint_stack.push(name);
    Ok(())
  }

  async fn rollback_to_savepoint(&mut self, _budget: TimeoutBudget) -> anydb_partition::Result<()> {
    let name = self
      .savepoint_stack
      .pop()
      .ok_or(AnydbPartitionError::Host("move savepoint stack underflow"))?;
    self
      .txn
      .rollback_to_savepoint(&name)
      .await
      .map_err(store_to_part)?;
    Ok(())
  }

  async fn release_savepoint(&mut self, _budget: TimeoutBudget) -> anydb_partition::Result<()> {
    let name = self
      .savepoint_stack
      .pop()
      .ok_or(AnydbPartitionError::Host("move savepoint stack underflow"))?;
    self.txn.release_savepoint(&name).map_err(store_to_part)?;
    Ok(())
  }

  async fn verify_catalog_epoch(
    &mut self,
    epoch: u64,
    _budget: TimeoutBudget,
  ) -> anydb_partition::Result<()> {
    let actual = self.engine.db_epoch(self.tenant_id, self.db_id);
    if actual != epoch {
      return Err(AnydbPartitionError::CatalogEpochChanged {
        expected: epoch,
        actual,
      });
    }
    self
      .txn
      .set_schema_fence(SchemaFence::from_meta(self.src_meta));
    self
      .txn
      .set_schema_fence(SchemaFence::from_meta(self.dst_meta));
    Ok(())
  }

  async fn lock_row(
    &mut self,
    _phys_table_id: i64,
    key: &[u8],
    _budget: TimeoutBudget,
  ) -> anydb_partition::Result<Option<Vec<u8>>> {
    self
      .txn
      .get_for_update(key, LockStrength::Update, LockWait::Block)
      .await
      .map_err(store_to_part)
  }

  async fn delete_row(
    &mut self,
    phys_table_id: i64,
    key: &[u8],
    _budget: TimeoutBudget,
  ) -> anydb_partition::Result<()> {
    self
      .txn
      .note_table_write(phys_table_id, self.scope_for_phys(phys_table_id));
    self.txn.delete(key).map_err(store_to_part)?;
    self.txn.record_usage(UsageDelta {
      logical_byte_delta: i64::try_from(self.src_row_len)
        .unwrap_or(i64::MAX)
        .saturating_neg(),
      index_byte_delta: 0,
      row_write_cnt: 1,
    });
    Ok(())
  }

  async fn insert_row(
    &mut self,
    phys_table_id: i64,
    key: &[u8],
    value: &[u8],
    _budget: TimeoutBudget,
  ) -> anydb_partition::Result<()> {
    if overlay_has_live(self.txn, key) {
      return Err(AnydbPartitionError::UniqueViolation(0));
    }
    self
      .txn
      .note_table_write(phys_table_id, self.scope_for_phys(phys_table_id));
    if prior_delete(self.txn, key) {
      self.txn.put(key, value).map_err(store_to_part)?;
    } else {
      self
        .txn
        .put_with_assertion(key, value, Assertion::NotExist)
        .map_err(store_to_part)?;
    }
    self.txn.record_usage(UsageDelta {
      logical_byte_delta: i64::try_from(value.len()).unwrap_or(i64::MAX),
      index_byte_delta: 0,
      row_write_cnt: 1,
    });
    Ok(())
  }

  async fn delete_index(
    &mut self,
    phys_table_id: i64,
    _index_id: i64,
    key: &[u8],
    _budget: TimeoutBudget,
  ) -> anydb_partition::Result<()> {
    self
      .txn
      .note_table_write(phys_table_id, self.scope_for_phys(phys_table_id));
    self.txn.delete(key).map_err(store_to_part)?;
    self.txn.record_usage(UsageDelta {
      logical_byte_delta: 0,
      index_byte_delta: i64::try_from(key.len())
        .unwrap_or(i64::MAX)
        .saturating_neg(),
      row_write_cnt: 0,
    });
    Ok(())
  }

  async fn insert_index(
    &mut self,
    phys_table_id: i64,
    index: &IndexKey,
    assert_not_exist: bool,
    _budget: TimeoutBudget,
  ) -> anydb_partition::Result<()> {
    if assert_not_exist && overlay_has_live(self.txn, &index.key) {
      return Err(AnydbPartitionError::UniqueViolation(index.index_id));
    }
    self
      .txn
      .note_table_write(phys_table_id, self.scope_for_phys(phys_table_id));
    if assert_not_exist && !prior_delete(self.txn, &index.key) {
      self
        .txn
        .put_with_assertion(&index.key, &index.value, Assertion::NotExist)
        .map_err(store_to_part)?;
    } else {
      self
        .txn
        .put(&index.key, &index.value)
        .map_err(store_to_part)?;
    }
    let delta = i64::try_from(index.key.len())
      .unwrap_or(i64::MAX)
      .saturating_add(i64::try_from(index.value.len()).unwrap_or(i64::MAX));
    self.txn.record_usage(UsageDelta {
      logical_byte_delta: 0,
      index_byte_delta: delta,
      row_write_cnt: 0,
    });
    Ok(())
  }

  async fn fire_trigger(
    &mut self,
    _event: TriggerEvent<'_>,
    _budget: TimeoutBudget,
  ) -> anydb_partition::Result<()> {
    // Parent triggers (`BEFORE UPDATE`, `AFTER UPDATE`, and transition captures)
    // are coordinated by the enclosing DML executor without double-firing.
    Ok(())
  }
}

/// Executes one cross-partition row movement inside the active statement transaction.
pub(crate) async fn move_partitioned_row(req: PartitionMoveReq<'_>) -> PgResult<()> {
  let PartitionMoveReq {
    engine,
    auth,
    budget,
    txn,
    parent_meta,
    old_store,
    old_handle,
    old_val_li,
    old_raw_opt,
    dest_store,
    new_handle,
    dest_row,
    new_val_li,
  } = req;
  let dir = engine
    .tier2
    .partition_tree(
      parent_meta.tenant_id,
      parent_meta.db_id,
      parent_meta.name.as_str(),
    )
    .ok_or_else(|| {
      Box::new(PgDiag::new(
        anydb_pg_err::SQLSTATE_UNDEFINED_TABLE,
        format!(
          "partition directory for \"{}\" missing",
          parent_meta.name.as_str()
        ),
      ))
    })?;
  let src_path = find_leaf_path(dir.root(), old_store.meta().table_id.get())
    .ok_or_else(|| part_diag(AnydbPartitionError::InvalidPartitionPath))?;
  let dst_path = find_leaf_path(dir.root(), dest_store.meta().table_id.get())
    .ok_or_else(|| part_diag(AnydbPartitionError::InvalidPartitionPath))?;
  let src_key_li = extract_key_for_path(engine, auth, &dir, &src_path, parent_meta, old_val_li)?;
  let dst_key_li = extract_key_for_path(engine, auth, &dir, &dst_path, parent_meta, new_val_li)?;

  let src_key = old_store.row_key(old_handle);
  let src_raw = match old_raw_opt {
    Some(raw) => raw.to_vec(),
    None => txn
      .get(&src_key)
      .await
      .map_err(store_diag)?
      .ok_or_else(|| {
        Box::new(PgDiag::new(
          SQLSTATE_SERIALIZATION_FAILURE,
          "tuple to be moved was already removed by a concurrent transaction",
        ))
      })?,
  };
  let src_index_li = old_store
    .move_source_index_li(&src_raw, old_handle)
    .map_err(store_diag)?
    .into_iter()
    .map(|(index_id, key)| IndexKey {
      index_id,
      key,
      value: Vec::new(),
      has_null: false,
    })
    .collect();
  let dst_img = dest_store
    .move_dest_image(txn, new_handle, dest_row)
    .map_err(store_diag)?;
  let mut dst_index_li = Vec::with_capacity(dst_img.index_li.len());
  let mut unique_index_li = Vec::new();
  for entry in dst_img.index_li {
    if entry.unique {
      unique_index_li.push(UniqueIndexSpec {
        index_id: entry.index_id,
        key_col_li: entry.key_col_li,
        nulls_not_distinct: entry.nulls_not_distinct,
        partitioned: false,
      });
    }
    dst_index_li.push(IndexKey {
      index_id: entry.index_id,
      key: entry.key,
      value: entry.value,
      has_null: entry.has_null,
    });
  }

  let catalog_epoch = engine.db_epoch(parent_meta.tenant_id, parent_meta.db_id);
  let plan = MovePlan {
    catalog_epoch,
    src_path,
    dst_path,
    src_key_li,
    dst_key_li,
    src_row: RowImage {
      key: src_key,
      value: src_raw.clone(),
      index_li: src_index_li,
    },
    dst_row: RowImage {
      key: dst_img.row_key,
      value: dst_img.raw,
      index_li: dst_index_li,
    },
    unique_index_li,
  };
  let mut host = EmbedMoveHost::new(
    engine,
    txn,
    old_store.meta(),
    dest_store.meta(),
    src_raw.len(),
  );
  let _outcome = move_row(&mut host, &dir, &plan, budget)
    .await
    .map_err(part_diag)?;
  Ok(())
}

fn find_leaf_path(scheme: &PartitionScheme, target_table_id: u64) -> Option<Vec<usize>> {
  for (idx, part) in scheme.part_li().iter().enumerate() {
    if let Some(sub) = part.sub.as_deref() {
      if let Some(mut rest) = find_leaf_path(sub, target_table_id) {
        rest.insert(0, idx);
        return Some(rest);
      }
    } else if part.meta.table_id == target_table_id {
      return Some(vec![idx]);
    }
  }
  None
}

fn extract_key_for_path(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  dir: &PartitionDirectory,
  path: &[usize],
  parent_meta: &TableMeta,
  parent_val_li: &[(ColId, OwnedDatum)],
) -> PgResult<Vec<Vec<anydb_partition::PartValue>>> {
  let mut out = Vec::with_capacity(path.len());
  let mut scheme = dir.root();
  let mut level_meta = parent_meta.clone();
  let mut level_val_li = parent_val_li.to_vec();
  for (depth, &idx) in path.iter().enumerate() {
    let mut tuple = Vec::with_capacity(scheme.key_col_li().len());
    for &cid in scheme.key_col_li() {
      let datum = col_value(&level_val_li, cid);
      let pv = datum_to_part_value(&datum).ok_or_else(|| {
        Box::new(PgDiag::new(
          anydb_pg_err::SQLSTATE_CHECK_VIOLATION,
          format!(
            "no partition of relation \"{}\" found for row",
            level_meta.name.as_str()
          ),
        ))
      })?;
      tuple.push(pv);
    }
    out.push(tuple);
    if depth + 1 < path.len() {
      let part = scheme
        .part_li()
        .get(idx)
        .ok_or_else(|| part_diag(AnydbPartitionError::InvalidPartitionPath))?;
      let child_meta = engine
        .dir
        .borrow()
        .table(auth.tenant_id, auth.db_id, part.meta.name.as_str())
        .map(|e| e.meta.clone())
        .ok_or_else(|| {
          Box::new(PgDiag::new(
            anydb_pg_err::SQLSTATE_UNDEFINED_TABLE,
            format!(
              "child partition \"{}\" does not exist",
              part.meta.name.as_str()
            ),
          ))
        })?;
      level_val_li = remap_row_if_needed(parent_meta, &child_meta, parent_val_li);
      level_meta = child_meta;
      scheme = part
        .sub
        .as_deref()
        .ok_or_else(|| part_diag(AnydbPartitionError::InvalidPartitionPath))?;
    }
  }
  Ok(out)
}

fn prior_delete(txn: &SqlTxn, key: &[u8]) -> bool {
  txn
    .overlay()
    .get(key)
    .and_then(|stack| stack.last())
    .is_some_and(|entry| entry.value.is_none())
}

fn overlay_has_live(txn: &SqlTxn, key: &[u8]) -> bool {
  txn
    .overlay()
    .get(key)
    .and_then(|stack| stack.last())
    .is_some_and(|entry| entry.value.is_some())
}

fn store_to_part(err: StoreError) -> AnydbPartitionError {
  match err {
    StoreError::Kv(kv) => AnydbPartitionError::Kv(kv),
    StoreError::Catalog(cat) => AnydbPartitionError::Catalog(cat),
    StoreError::Tuple(tup) => AnydbPartitionError::Tuple(tup),
    StoreError::Base(base) => AnydbPartitionError::Base(base),
    _ => AnydbPartitionError::Host("table store operation failed during row move"),
  }
}

fn part_diag(err: AnydbPartitionError) -> Box<PgDiag> {
  Box::new(PgDiag::new(err.sqlstate(), err.to_string()))
}
