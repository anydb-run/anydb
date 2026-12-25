//! In-memory `RelTable`, `RelScan`, and `RelTxn` implementations backed by `MemKvStore`.

use std::{cell::RefCell, rc::Rc};

use anydb_mock_kv::{MemKvStore, MemKvTxn};
use anydb_spi_kv::{CommitRes, KeyRange, KvStore, KvTxn, ShardFence};
use anydb_spi_rel::{
  Handle, IndexMeta, PutMode, RelErr, RelResult, RelScan, RelTable, RelTxn, RowBatch,
  RowBatchPushErr, RowBuf, RowBytes, RowRange, SchemaFence, ShardKey, TableMeta,
};
use anydb_spi_type::{ColId, Datum, IndexId, KeyBuf, OwnedDatum, TableId, Tso};

use crate::{
  codec::{
    decode_row, extract_key_li, has_null_owned, tokenize_text, try_encode_key_col,
    try_encode_owned_key_col,
  },
  key::{fts_key, non_unique_index_key, prefix_upper, row_key, row_prefix, unique_index_key},
  state::RelState,
};

/// Compiled key layout handle implementing [`RelTable`].
#[derive(Debug, Clone)]
pub struct MemRelTable {
  meta: TableMeta,
}

impl MemRelTable {
  /// Wraps a table descriptor.
  pub fn new(meta: TableMeta) -> Self {
    Self { meta }
  }
}

impl RelTable for MemRelTable {
  fn meta(&self) -> &TableMeta {
    &self.meta
  }

  fn row_key(&self, shard: &ShardKey, handle: &Handle) -> RelResult<KeyBuf> {
    row_key(
      self.meta.is_colocated(),
      shard.as_slice(),
      self.meta.table_id,
      handle.as_slice(),
    )
  }

  fn index_key(&self, shard: &ShardKey, index: IndexId, col_li: &[Datum<'_>]) -> RelResult<KeyBuf> {
    let mut encoded = Vec::new();
    try_encode_key_col(col_li, &mut encoded)?;
    unique_index_key(
      self.meta.is_colocated(),
      shard.as_slice(),
      self.meta.table_id,
      index,
      &encoded,
    )
  }

  fn row_range(&self, shard: &ShardKey) -> RelResult<KeyRange> {
    let prefix = row_prefix(
      self.meta.is_colocated(),
      shard.as_slice(),
      self.meta.table_id,
    )?;
    let end = prefix_upper(&prefix)?;
    Ok(KeyRange::forward(prefix, end, usize::MAX))
  }
}

/// Owned `(key, value)` entry buffered for a mock scan cursor.
type KvEntry = (Vec<u8>, Vec<u8>);

/// Cursor over a materialized range slice filling reusable [`RowBatch`] buffers.
pub struct MemRelScan {
  shard: Vec<u8>,
  prefix_len: usize,
  row_li: Vec<KvEntry>,
  cursor: usize,
}

impl RelScan for MemRelScan {
  async fn next_batch(&mut self, out: &mut RowBatch, limit: usize) -> RelResult<usize> {
    out.clear();
    if limit == 0 || self.cursor >= self.row_li.len() {
      return Ok(0);
    }
    let end = self.cursor.saturating_add(limit).min(self.row_li.len());
    let mut count = 0usize;
    if let Some(slice) = self.row_li.get(self.cursor..end) {
      for (key, val) in slice {
        let handle = key
          .get(self.prefix_len..)
          .ok_or_else(|| RelErr::TypeMismatch(Box::from("corrupt row key shorter than prefix")))?;
        match out.try_push_row(&self.shard, handle, val) {
          Ok(()) => count += 1,
          Err(RowBatchPushErr::BatchFull) => break,
          Err(RowBatchPushErr::RowTooLarge) => {
            if count == 0 {
              return Err(RelErr::RowTooLarge);
            }
            break;
          }
        }
      }
    }
    self.cursor = self.cursor.saturating_add(count);
    Ok(count)
  }
}

/// Snapshot-isolated mock relational transaction backed by [`MemKvTxn`].
pub struct MemRelTxn {
  kv: MemKvStore,
  state: Rc<RefCell<RelState>>,
  kv_txn: Option<MemKvTxn>,
  fence_li: Vec<ShardFence>,
  start_ts: Tso,
  fence: SchemaFence,
}

impl Drop for MemRelTxn {
  fn drop(&mut self) {
    self.state.borrow_mut().drop_overlay(self.start_ts);
  }
}

impl MemRelTxn {
  pub(crate) fn new(
    kv: MemKvStore,
    state: Rc<RefCell<RelState>>,
    kv_txn: MemKvTxn,
    fence: SchemaFence,
  ) -> Self {
    let start_ts = Tso::new(kv_txn.start_ts());
    Self {
      kv,
      state,
      kv_txn: Some(kv_txn),
      fence_li: Vec::new(),
      start_ts,
      fence,
    }
  }

  fn record_fence(&mut self, key: &[u8]) -> RelResult<()> {
    let fence = self.kv.shard_fence(key)?;
    if !self.fence_li.iter().any(|f| f.shard == fence.shard) {
      self.fence_li.push(fence);
    }
    Ok(())
  }

  fn kv_ref(&self) -> RelResult<&MemKvTxn> {
    self
      .kv_txn
      .as_ref()
      .ok_or_else(|| RelErr::Internal("transaction already finished".into()))
  }

  fn kv_mut(&mut self) -> RelResult<&mut MemKvTxn> {
    self
      .kv_txn
      .as_mut()
      .ok_or_else(|| RelErr::Internal("transaction already finished".into()))
  }

  fn stage_put(&mut self, key: Vec<u8>, val: Vec<u8>) -> RelResult<()> {
    self.record_fence(&key)?;
    let ts = self.start_ts;
    self.kv_mut()?.put(key.clone(), val.clone())?;
    self.state.borrow_mut().stage_overlay_put(ts, key, val);
    Ok(())
  }

  fn stage_delete(&mut self, key: Vec<u8>) -> RelResult<()> {
    self.record_fence(&key)?;
    let ts = self.start_ts;
    self.kv_mut()?.delete(key.clone())?;
    self.state.borrow_mut().stage_overlay_delete(ts, key);
    Ok(())
  }

  async fn check_unique_conflict(
    &self,
    meta: &TableMeta,
    shard: &[u8],
    handle: &[u8],
    decoded: &[(ColId, OwnedDatum)],
  ) -> RelResult<()> {
    let colocated = meta.is_colocated();
    for idx in &meta.index_li {
      if !idx.unique || !idx.state.maintains_write() || idx.kind.is_gin() {
        continue;
      }
      let key_val_li = extract_key_li(decoded, &idx.key_col_li);
      if has_null_owned(&key_val_li) && !idx.null_not_distinct {
        continue;
      }
      let mut key_bytes = Vec::new();
      try_encode_owned_key_col(&key_val_li, &mut key_bytes)?;
      let ukey = unique_index_key(colocated, shard, meta.table_id, idx.index_id, &key_bytes)?;
      if let Some(existing_handle) = self.kv_ref()?.get(ukey.as_slice(), None).await?
        && existing_handle.as_slice() != handle
      {
        return Err(RelErr::UniqueViolation {
          index: idx.index_id,
        });
      }
    }
    Ok(())
  }

  fn stage_index_puts(
    &mut self,
    meta: &TableMeta,
    shard: &[u8],
    handle: &[u8],
    decoded: &[(ColId, OwnedDatum)],
  ) -> RelResult<()> {
    for idx in &meta.index_li {
      if !idx.state.maintains_write() {
        continue;
      }
      self.stage_one_index_write(meta, shard, handle, idx, decoded)?;
    }
    Ok(())
  }

  fn stage_one_index_write(
    &mut self,
    meta: &TableMeta,
    shard: &[u8],
    handle: &[u8],
    idx: &IndexMeta,
    decoded: &[(ColId, OwnedDatum)],
  ) -> RelResult<()> {
    let colocated = meta.is_colocated();
    let table = meta.table_id;
    if idx.kind.is_gin() {
      for col_id in &idx.key_col_li {
        if let Some((_, OwnedDatum::Text(text))) = decoded.iter().find(|(id, _)| id == col_id) {
          for tok in tokenize_text(text) {
            let fkey = fts_key(colocated, shard, table, idx.index_id, &tok, handle)?;
            self.stage_put(fkey.into_vec(), Vec::new())?;
          }
        }
      }
      return Ok(());
    }
    let key_val_li = extract_key_li(decoded, &idx.key_col_li);
    let mut key_bytes = Vec::new();
    try_encode_owned_key_col(&key_val_li, &mut key_bytes)?;
    if idx.unique && (idx.null_not_distinct || !has_null_owned(&key_val_li)) {
      let ukey = unique_index_key(colocated, shard, table, idx.index_id, &key_bytes)?;
      self.stage_put(ukey.into_vec(), handle.to_vec())?;
    } else {
      let nkey = non_unique_index_key(colocated, shard, table, idx.index_id, &key_bytes, handle)?;
      self.stage_put(nkey.into_vec(), Vec::new())?;
    }
    Ok(())
  }

  fn stage_index_deletes(
    &mut self,
    meta: &TableMeta,
    shard: &[u8],
    handle: &[u8],
    decoded: &[(ColId, OwnedDatum)],
  ) -> RelResult<()> {
    let colocated = meta.is_colocated();
    for idx in &meta.index_li {
      if !idx.state.maintains_delete() {
        continue;
      }
      if idx.kind.is_gin() {
        for col_id in &idx.key_col_li {
          if let Some((_, OwnedDatum::Text(text))) = decoded.iter().find(|(id, _)| id == col_id) {
            for tok in tokenize_text(text) {
              let fkey = fts_key(colocated, shard, meta.table_id, idx.index_id, &tok, handle)?;
              self.stage_delete(fkey.into_vec())?;
            }
          }
        }
        continue;
      }
      let key_val_li = extract_key_li(decoded, &idx.key_col_li);
      let mut key_bytes = Vec::new();
      try_encode_owned_key_col(&key_val_li, &mut key_bytes)?;
      if idx.unique && (idx.null_not_distinct || !has_null_owned(&key_val_li)) {
        let ukey = unique_index_key(colocated, shard, meta.table_id, idx.index_id, &key_bytes)?;
        self.stage_delete(ukey.into_vec())?;
      } else {
        let nkey = non_unique_index_key(
          colocated,
          shard,
          meta.table_id,
          idx.index_id,
          &key_bytes,
          handle,
        )?;
        self.stage_delete(nkey.into_vec())?;
      }
    }
    Ok(())
  }
}

impl RelTxn for MemRelTxn {
  type Scan<'a>
    = MemRelScan
  where
    Self: 'a;

  fn start_ts(&self) -> Tso {
    self.start_ts
  }

  async fn get(
    &self,
    table: TableId,
    shard: &ShardKey,
    handle: &Handle,
    col_li: &[ColId],
  ) -> RelResult<Option<RowBuf>> {
    let meta = self.state.borrow().table_meta(table)?;
    let rkey = row_key(
      meta.is_colocated(),
      shard.as_slice(),
      table,
      handle.as_slice(),
    )?;
    match self.kv_ref()?.get(rkey.as_slice(), None).await? {
      Some(val) => {
        let out_val = if col_li.is_empty() {
          val
        } else {
          anydb_spi_rel::project_spi_row(&val, col_li)?
        };
        Ok(Some(RowBuf::from_part(
          shard.as_slice(),
          handle.as_slice(),
          &out_val,
        )?))
      }
      None => Ok(None),
    }
  }

  async fn scan(&self, table: TableId, range: &RowRange) -> RelResult<Self::Scan<'_>> {
    let meta = self.state.borrow().table_meta(table)?;
    let prefix = row_prefix(meta.is_colocated(), range.shard.as_slice(), table)?;
    let prefix_len = prefix.len();
    if range.limit == 0 {
      return Ok(MemRelScan {
        shard: range.shard.as_slice().to_vec(),
        prefix_len,
        row_li: Vec::new(),
        cursor: 0,
      });
    }
    let mut start = prefix.clone();
    start.extend_from_slice(&range.start);
    let end = if range.end.is_empty() {
      prefix_upper(&prefix)?
    } else {
      let mut e = prefix;
      e.extend_from_slice(&range.end);
      e
    };
    let kv_range = if range.reverse {
      KeyRange::reverse(start, end, range.limit)
    } else {
      KeyRange::forward(start, end, range.limit)
    };
    let pair_li = self.kv_ref()?.scan(&kv_range, None).await?;
    let row_li = pair_li.into_iter().map(|p| (p.key, p.val)).collect();
    Ok(MemRelScan {
      shard: range.shard.as_slice().to_vec(),
      prefix_len,
      row_li,
      cursor: 0,
    })
  }

  async fn put(
    &mut self,
    table: TableId,
    shard: &ShardKey,
    row: RowBytes<'_>,
    mode: PutMode,
  ) -> RelResult<()> {
    let meta = self.state.borrow().table_meta(table)?;
    let rkey = row_key(meta.is_colocated(), shard.as_slice(), table, row.handle)?;
    let existing = self.kv_ref()?.get(rkey.as_slice(), None).await?;
    match (mode, existing) {
      (PutMode::Insert, Some(_)) => Err(RelErr::AlreadyExists(
        format!("row handle already exists in table {table}").into(),
      )),
      (PutMode::Update, None) => Err(RelErr::NotFound(
        format!("row handle missing in table {table}").into(),
      )),
      (PutMode::Insert | PutMode::Upsert, None) => {
        let new_cols = decode_row(row.val)?;
        self
          .check_unique_conflict(&meta, shard.as_slice(), row.handle, &new_cols)
          .await?;
        self
          .state
          .borrow_mut()
          .record_shard(table, shard.as_slice());
        self.stage_index_puts(&meta, shard.as_slice(), row.handle, &new_cols)?;
        self.stage_put(rkey.into_vec(), row.val.to_vec())
      }
      (PutMode::Update | PutMode::Upsert, Some(old_val)) => {
        let old_cols = decode_row(&old_val)?;
        let new_cols = decode_row(row.val)?;
        self
          .check_unique_conflict(&meta, shard.as_slice(), row.handle, &new_cols)
          .await?;
        self
          .state
          .borrow_mut()
          .record_shard(table, shard.as_slice());
        self.stage_index_deletes(&meta, shard.as_slice(), row.handle, &old_cols)?;
        self.stage_index_puts(&meta, shard.as_slice(), row.handle, &new_cols)?;
        self.stage_put(rkey.into_vec(), row.val.to_vec())
      }
    }
  }

  async fn delete(&mut self, table: TableId, shard: &ShardKey, handle: &Handle) -> RelResult<()> {
    let meta = self.state.borrow().table_meta(table)?;
    let rkey = row_key(
      meta.is_colocated(),
      shard.as_slice(),
      table,
      handle.as_slice(),
    )?;
    let old_val = self
      .kv_ref()?
      .get(rkey.as_slice(), None)
      .await?
      .ok_or_else(|| RelErr::NotFound(format!("row handle missing in table {table}").into()))?;
    let old_cols = decode_row(&old_val)?;
    self.stage_index_deletes(&meta, shard.as_slice(), handle.as_slice(), &old_cols)?;
    self.stage_delete(rkey.into_vec())
  }

  fn schema_fence(&self) -> SchemaFence {
    self.fence
  }

  async fn commit(mut self) -> RelResult<CommitRes> {
    if self.fence_li.is_empty() {
      self.fence_li.push(self.kv.shard_fence(&[])?);
    }
    let kv_txn = self
      .kv_txn
      .take()
      .ok_or_else(|| RelErr::Internal("transaction already finished".into()))?;
    let res = kv_txn.commit(&self.fence_li, None).await?;
    self.state.borrow_mut().drop_overlay(self.start_ts);
    Ok(res)
  }

  async fn rollback(mut self) -> RelResult<()> {
    let kv_txn = self
      .kv_txn
      .take()
      .ok_or_else(|| RelErr::Internal("transaction already finished".into()))?;
    kv_txn.rollback().await?;
    self.state.borrow_mut().drop_overlay(self.start_ts);
    Ok(())
  }
}
