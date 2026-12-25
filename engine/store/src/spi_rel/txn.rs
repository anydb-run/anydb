//! Per-core `!Send` [`RelTable`], [`RelScan`], and [`RelTxn`] backed by `anydb_spi_kv`.

use std::{cell::RefCell, rc::Rc};

use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvErr, KvStore, KvTxn, ScanStatus, ScanStop, ShardFence, WriteCond,
};
use anydb_spi_rel::{
  Handle, IndexMeta, PutMode, RelErr, RelResult, RelScan, RelTable, RelTxn, RowBatch,
  RowBatchPushErr, RowBuf, RowBytes, RowRange, SchemaFence, ShardKey, TableMeta, project_spi_row,
};
use anydb_spi_type::{ColId, Datum, IndexId, KeyBuf, OwnedDatum, TableId, Tso};

use super::{
  CatalogState,
  codec::{decode_spi_row, extract_key_li, has_null_owned, tokenize_text},
  key::{
    encode_owned_key_col, fts_key, non_unique_index_key, prefix_upper, row_key, row_prefix,
    try_encode_spi_key_col, unique_index_key,
  },
};

/// Compiled physical key layout handle implementing [`RelTable`].
#[derive(Debug, Clone)]
pub struct KvRelTable {
  meta: TableMeta,
}

impl KvRelTable {
  /// Wraps a table descriptor.
  #[inline]
  pub fn new(meta: TableMeta) -> Self {
    Self { meta }
  }
}

impl RelTable for KvRelTable {
  #[inline]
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
    try_encode_spi_key_col(col_li, &mut encoded)?;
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

/// Range scan cursor backed by a single reusable [`KvBatch`] arena.
pub struct KvRelScan<'a, T: KvTxn> {
  kv_txn: &'a T,
  shard: Vec<u8>,
  prefix_len: usize,
  start: Vec<u8>,
  end: Vec<u8>,
  reverse: bool,
  remaining: usize,
  batch: KvBatch,
  cursor: usize,
  has_more: bool,
}

impl<T: KvTxn> KvRelScan<'_, T> {
  async fn refill(&mut self) -> RelResult<()> {
    if !self.has_more || self.remaining == 0 {
      return Ok(());
    }
    self.batch.clear();
    self.cursor = 0;
    let range = KeyRange {
      start: self.start.clone(),
      end: self.end.clone(),
      reverse: self.reverse,
      limit: self.remaining,
    };
    let status = match self.kv_txn.scan_into(&range, &mut self.batch, None).await {
      Ok(status) => status,
      Err(KvErr::RowTooLarge) => return Err(RelErr::RowTooLarge),
      Err(err) => return Err(err.into()),
    };
    match status {
      ScanStatus::Exhausted | ScanStatus::More(ScanStop::Limit) => {
        self.has_more = false;
      }
      ScanStatus::More(ScanStop::BatchFull) => {
        let Some((last_key, _)) = self.batch.iter().last() else {
          return Err(RelErr::Internal(Box::from(
            "scan_into returned BatchFull with empty batch",
          )));
        };
        if self.reverse {
          self.end = last_key.to_vec();
          if self.end <= self.start {
            self.has_more = false;
          }
        } else {
          self.start = last_key.to_vec();
          self.start.push(0);
          if !self.end.is_empty() && self.start >= self.end {
            self.has_more = false;
          }
        }
      }
    }
    Ok(())
  }
}

impl<T: KvTxn> RelScan for KvRelScan<'_, T> {
  async fn next_batch(&mut self, out: &mut RowBatch, limit: usize) -> RelResult<usize> {
    out.clear();
    let want = limit.min(self.remaining);
    if want == 0 {
      return Ok(0);
    }
    let mut written = 0usize;
    while written < want {
      if self.cursor >= self.batch.len() {
        if !self.has_more {
          break;
        }
        if let Err(err) = self.refill().await {
          if written > 0 && matches!(err, RelErr::RowTooLarge) {
            break;
          }
          return Err(err);
        }
        if self.batch.is_empty() {
          break;
        }
      }
      let take_n = want - written;
      let mut batch_pushed = 0usize;
      let mut paused = false;
      for (key, val) in self.batch.iter().skip(self.cursor).take(take_n) {
        let handle = key
          .get(self.prefix_len..)
          .ok_or_else(|| RelErr::TypeMismatch(Box::from("corrupt row key shorter than prefix")))?;
        match out.try_push_row(&self.shard, handle, val) {
          Ok(()) => {
            batch_pushed += 1;
            written += 1;
          }
          Err(RowBatchPushErr::BatchFull) => {
            paused = true;
            break;
          }
          Err(RowBatchPushErr::RowTooLarge) => {
            if written == 0 {
              return Err(RelErr::RowTooLarge);
            }
            paused = true;
            break;
          }
        }
      }
      self.cursor = self.cursor.saturating_add(batch_pushed);
      self.remaining = self.remaining.saturating_sub(batch_pushed);
      if paused {
        break;
      }
    }
    Ok(written)
  }
}

/// Snapshot-isolated per-core `!Send` relational transaction over any [`KvStore`].
pub struct KvRelTxn<S: KvStore> {
  kv: S,
  state: Rc<RefCell<CatalogState>>,
  kv_txn: Option<S::Txn>,
  fence_li: Vec<ShardFence>,
  start_ts: Tso,
  fence: SchemaFence,
}

impl<S: KvStore> Drop for KvRelTxn<S> {
  fn drop(&mut self) {
    self.state.borrow_mut().drop_overlay(self.start_ts);
  }
}

impl<S: KvStore> KvRelTxn<S> {
  pub(crate) fn new(
    kv: S,
    state: Rc<RefCell<CatalogState>>,
    kv_txn: S::Txn,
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

  #[inline]
  fn kv_ref(&self) -> RelResult<&S::Txn> {
    self
      .kv_txn
      .as_ref()
      .ok_or_else(|| RelErr::Internal("transaction already finished".into()))
  }

  #[inline]
  fn kv_mut(&mut self) -> RelResult<&mut S::Txn> {
    self
      .kv_txn
      .as_mut()
      .ok_or_else(|| RelErr::Internal("transaction already finished".into()))
  }

  /// Reads a raw KV key at this transaction's snapshot.
  pub async fn get_raw(&self, key: &[u8]) -> RelResult<Option<Vec<u8>>> {
    Ok(self.kv_ref()?.get(key, None).await?)
  }

  /// Stages a conditional raw KV put and records its shard fence.
  pub fn put_raw_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> RelResult<()> {
    self.record_fence(&key)?;
    self.kv_mut()?.put_cond(key, val, cond)?;
    Ok(())
  }

  fn table_meta(&self, table: TableId) -> RelResult<TableMeta> {
    self.state.borrow().table_meta(table)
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
    let mut key_bytes = Vec::new();
    for idx in &meta.index_li {
      if !idx.unique || !idx.state.maintains_write() || idx.kind.is_gin() {
        continue;
      }
      let key_val_li = extract_key_li(decoded, &idx.key_col_li);
      if has_null_owned(&key_val_li) && !idx.null_not_distinct {
        continue;
      }
      key_bytes.clear();
      encode_owned_key_col(&key_val_li, &mut key_bytes)?;
      let ukey = unique_index_key(colocated, shard, meta.table_id, idx.index_id, &key_bytes)?;
      if let Some(existing) = self.kv_ref()?.get(ukey.as_slice(), None).await?
        && existing.as_slice() != handle
      {
        return Err(RelErr::UniqueViolation {
          index: idx.index_id,
        });
      }
    }
    Ok(())
  }

  fn stage_all_index(
    &mut self,
    meta: &TableMeta,
    shard: &[u8],
    handle: &[u8],
    decoded: &[(ColId, OwnedDatum)],
    is_put: bool,
  ) -> RelResult<()> {
    let colocated = meta.is_colocated();
    let mut key_bytes = Vec::new();
    for idx in &meta.index_li {
      let active = if is_put {
        idx.state.maintains_write()
      } else {
        idx.state.maintains_delete()
      };
      if !active {
        continue;
      }
      if idx.kind.is_gin() {
        for col_id in &idx.key_col_li {
          if let Some((_, OwnedDatum::Text(text))) = decoded.iter().find(|(id, _)| id == col_id) {
            for tok in tokenize_text(text) {
              let fkey = fts_key(colocated, shard, meta.table_id, idx.index_id, &tok, handle)?;
              if is_put {
                self.stage_put(fkey.into_vec(), Vec::new())?;
              } else {
                self.stage_delete(fkey.into_vec())?;
              }
            }
          }
        }
        continue;
      }
      let ctx = IndexKeyCtx {
        colocated,
        shard,
        table: meta.table_id,
        handle,
      };
      let (entry_key, is_unique) = build_index_key(ctx, idx, decoded, &mut key_bytes)?;
      if is_put {
        let val = if is_unique {
          handle.to_vec()
        } else {
          Vec::new()
        };
        self.stage_put(entry_key.into_vec(), val)?;
      } else {
        self.stage_delete(entry_key.into_vec())?;
      }
    }
    Ok(())
  }
}

struct IndexKeyCtx<'a> {
  colocated: bool,
  shard: &'a [u8],
  table: TableId,
  handle: &'a [u8],
}

fn build_index_key(
  ctx: IndexKeyCtx<'_>,
  idx: &IndexMeta,
  decoded: &[(ColId, OwnedDatum)],
  key_bytes: &mut Vec<u8>,
) -> RelResult<(KeyBuf, bool)> {
  let key_val_li = extract_key_li(decoded, &idx.key_col_li);
  key_bytes.clear();
  encode_owned_key_col(&key_val_li, key_bytes)?;
  if idx.unique && (idx.null_not_distinct || !has_null_owned(&key_val_li)) {
    Ok((
      unique_index_key(ctx.colocated, ctx.shard, ctx.table, idx.index_id, key_bytes)?,
      true,
    ))
  } else {
    Ok((
      non_unique_index_key(
        ctx.colocated,
        ctx.shard,
        ctx.table,
        idx.index_id,
        key_bytes,
        ctx.handle,
      )?,
      false,
    ))
  }
}

impl<S: KvStore> RelTxn for KvRelTxn<S> {
  type Scan<'a>
    = KvRelScan<'a, S::Txn>
  where
    Self: 'a;

  #[inline]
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
    let meta = self.table_meta(table)?;
    let rkey = row_key(
      meta.is_colocated(),
      shard.as_slice(),
      table,
      handle.as_slice(),
    )?;
    match self.kv_ref()?.get(rkey.as_slice(), None).await? {
      Some(val) => {
        let projected = if col_li.is_empty() {
          val
        } else {
          project_spi_row(&val, col_li)?
        };
        Ok(Some(RowBuf::from_part(
          shard.as_slice(),
          handle.as_slice(),
          &projected,
        )?))
      }
      None => Ok(None),
    }
  }

  async fn scan(&self, table: TableId, range: &RowRange) -> RelResult<Self::Scan<'_>> {
    let meta = self.table_meta(table)?;
    let prefix = row_prefix(meta.is_colocated(), range.shard.as_slice(), table)?;
    let prefix_len = prefix.len();
    let mut start = prefix.clone();
    start.extend_from_slice(&range.start);
    let end = if range.end.is_empty() {
      prefix_upper(&prefix)?
    } else {
      let mut upper = prefix;
      upper.extend_from_slice(&range.end);
      upper
    };
    if !end.is_empty() && start > end {
      return Err(KvErr::InvalidRange.into());
    }
    let kv_txn = self.kv_ref()?;
    Ok(KvRelScan {
      kv_txn,
      shard: range.shard.as_slice().to_vec(),
      prefix_len,
      start,
      end,
      reverse: range.reverse,
      remaining: range.limit,
      batch: KvBatch::new(),
      cursor: 0,
      has_more: range.limit > 0,
    })
  }

  async fn put(
    &mut self,
    table: TableId,
    shard: &ShardKey,
    row: RowBytes<'_>,
    mode: PutMode,
  ) -> RelResult<()> {
    let meta = self.table_meta(table)?;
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
        let new_col_li = decode_spi_row(row.val)?;
        self
          .check_unique_conflict(&meta, shard.as_slice(), row.handle, &new_col_li)
          .await?;
        self
          .state
          .borrow_mut()
          .record_shard(table, shard.as_slice());
        self.stage_all_index(&meta, shard.as_slice(), row.handle, &new_col_li, true)?;
        self.stage_put(rkey.into_vec(), row.val.to_vec())
      }
      (PutMode::Update | PutMode::Upsert, Some(old_val)) => {
        let old_col_li = decode_spi_row(&old_val)?;
        let new_col_li = decode_spi_row(row.val)?;
        self
          .check_unique_conflict(&meta, shard.as_slice(), row.handle, &new_col_li)
          .await?;
        self
          .state
          .borrow_mut()
          .record_shard(table, shard.as_slice());
        self.stage_all_index(&meta, shard.as_slice(), row.handle, &old_col_li, false)?;
        self.stage_all_index(&meta, shard.as_slice(), row.handle, &new_col_li, true)?;
        self.stage_put(rkey.into_vec(), row.val.to_vec())
      }
    }
  }

  async fn delete(&mut self, table: TableId, shard: &ShardKey, handle: &Handle) -> RelResult<()> {
    let meta = self.table_meta(table)?;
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
    let old_col_li = decode_spi_row(&old_val)?;
    self.stage_all_index(
      &meta,
      shard.as_slice(),
      handle.as_slice(),
      &old_col_li,
      false,
    )?;
    self.stage_delete(rkey.into_vec())
  }

  #[inline]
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
