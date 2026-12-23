//! Per-core `!Send` [`RelTable`], [`RelScan`], and [`RelTxn`] backed by `anydb_spi_kv`.

use std::{cell::RefCell, rc::Rc};

use anydb_spi_kv::{CommitRes, KeyRange, KvBatch, KvStore, KvTxn};
use anydb_spi_rel::{
  Handle, IndexMeta, RelErr, RelResult, RelScan, RelTable, RelTxn, RowBatch, RowBatchPushErr,
  RowBuf, RowBytes, RowRange, SchemaFence, ShardKey, TableMeta, project_spi_row,
};
use anydb_spi_type::{ColId, Datum, IndexId, KeyBuf, OwnedDatum, TableId, Tso};

use super::{
  CatalogState,
  codec::{decode_spi_row, extract_key_li, has_null_owned, tokenize_text},
  key::{
    encode_owned_key_col, encode_spi_key_col, fts_key, non_unique_index_key, prefix_upper,
    row_key, row_prefix, unique_index_key,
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

  fn row_key(&self, shard: &ShardKey, handle: &Handle) -> KeyBuf {
    match row_key(
      self.meta.is_colocated(),
      shard.as_slice(),
      self.meta.table_id,
      handle.as_slice(),
    ) {
      Ok(key) => key,
      Err(_) => KeyBuf::new(),
    }
  }

  fn index_key(&self, shard: &ShardKey, index: IndexId, col_li: &[Datum<'_>]) -> KeyBuf {
    let mut encoded = Vec::new();
    encode_spi_key_col(col_li, &mut encoded);
    match unique_index_key(
      self.meta.is_colocated(),
      shard.as_slice(),
      self.meta.table_id,
      index,
      &encoded,
    ) {
      Ok(key) => key,
      Err(_) => KeyBuf::new(),
    }
  }

  fn row_range(&self, shard: &ShardKey) -> KeyRange {
    let Ok(prefix) = row_prefix(self.meta.is_colocated(), shard.as_slice(), self.meta.table_id)
    else {
      return KeyRange::forward(Vec::new(), Vec::new(), 0);
    };
    let Ok(end) = prefix_upper(&prefix) else {
      return KeyRange::forward(Vec::new(), Vec::new(), 0);
    };
    KeyRange::forward(prefix, end, usize::MAX)
  }
}

/// Range scan cursor backed by a single contiguous [`KvBatch`] arena.
pub struct KvRelScan {
  shard: Vec<u8>,
  prefix_len: usize,
  batch: KvBatch,
  cursor: usize,
}

impl RelScan for KvRelScan {
  async fn next_batch(&mut self, out: &mut RowBatch, limit: usize) -> RelResult<usize> {
    out.clear();
    if limit == 0 || self.cursor >= self.batch.len() {
      return Ok(0);
    }
    let mut written = 0usize;
    for (key, val) in self.batch.iter().skip(self.cursor).take(limit) {
      let handle = key.get(self.prefix_len..).unwrap_or(&[]);
      match out.try_push_row(&self.shard, handle, val) {
        Ok(()) => written += 1,
        Err(RowBatchPushErr::BatchFull) => break,
        Err(RowBatchPushErr::RowTooLarge) => {
          if written == 0 {
            return Err(RelErr::RowTooLarge);
          }
          break;
        }
      }
    }
    self.cursor = self.cursor.saturating_add(written);
    Ok(written)
  }
}

/// Snapshot-isolated per-core `!Send` relational transaction over any [`KvStore`].
pub struct KvRelTxn<S: KvStore> {
  state: Rc<RefCell<CatalogState>>,
  kv_txn: Option<S::Txn>,
  start_ts: Tso,
  fence: SchemaFence,
}

impl<S: KvStore> Drop for KvRelTxn<S> {
  fn drop(&mut self) {
    self.state.borrow_mut().drop_overlay(self.start_ts);
  }
}

impl<S: KvStore> KvRelTxn<S> {
  pub(crate) fn new(state: Rc<RefCell<CatalogState>>, kv_txn: S::Txn, fence: SchemaFence) -> Self {
    let start_ts = Tso::new(kv_txn.start_ts());
    Self {
      state,
      kv_txn: Some(kv_txn),
      start_ts,
      fence,
    }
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

  fn table_meta(&self, table: TableId) -> RelResult<TableMeta> {
    self.state.borrow().table_meta(table)
  }

  fn stage_put(&mut self, key: Vec<u8>, val: Vec<u8>) -> RelResult<()> {
    let ts = self.start_ts;
    self.kv_mut()?.put(key.clone(), val.clone())?;
    self.state.borrow_mut().stage_overlay_put(ts, key, val);
    Ok(())
  }

  fn stage_delete(&mut self, key: Vec<u8>) -> RelResult<()> {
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
      encode_owned_key_col(&key_val_li, &mut key_bytes);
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
  encode_owned_key_col(&key_val_li, key_bytes);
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
  type Scan = KvRelScan;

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

  async fn scan(&self, table: TableId, range: &RowRange) -> RelResult<Self::Scan> {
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
    let kv_range = if range.reverse {
      KeyRange::reverse(start, end, range.limit)
    } else {
      KeyRange::forward(start, end, range.limit)
    };
    let mut batch = KvBatch::new();
    let _status = self.kv_ref()?.scan_into(&kv_range, &mut batch, None).await?;
    Ok(KvRelScan {
      shard: range.shard.as_slice().to_vec(),
      prefix_len,
      batch,
      cursor: 0,
    })
  }

  async fn insert(
    &mut self,
    table: TableId,
    shard: &ShardKey,
    row: RowBytes<'_>,
  ) -> RelResult<()> {
    let meta = self.table_meta(table)?;
    let rkey = row_key(meta.is_colocated(), shard.as_slice(), table, row.handle)?;
    if self.kv_ref()?.get(rkey.as_slice(), None).await?.is_some() {
      return Err(RelErr::AlreadyExists(
        format!("row handle already exists in table {table}").into(),
      ));
    }
    let decoded = decode_spi_row(row.val)?;
    self
      .check_unique_conflict(&meta, shard.as_slice(), row.handle, &decoded)
      .await?;
    self.state.borrow_mut().record_shard(table, shard.as_slice());
    self.stage_all_index(&meta, shard.as_slice(), row.handle, &decoded, true)?;
    self.stage_put(rkey.into_vec(), row.val.to_vec())
  }

  async fn update(
    &mut self,
    table: TableId,
    shard: &ShardKey,
    handle: &Handle,
    row: RowBytes<'_>,
  ) -> RelResult<()> {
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
    let new_col_li = decode_spi_row(row.val)?;
    self
      .check_unique_conflict(&meta, shard.as_slice(), handle.as_slice(), &new_col_li)
      .await?;
    self.stage_all_index(&meta, shard.as_slice(), handle.as_slice(), &old_col_li, false)?;
    self.stage_all_index(&meta, shard.as_slice(), handle.as_slice(), &new_col_li, true)?;
    self.stage_put(rkey.into_vec(), row.val.to_vec())
  }

  async fn delete(
    &mut self,
    table: TableId,
    shard: &ShardKey,
    handle: &Handle,
  ) -> RelResult<()> {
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
    self.stage_all_index(&meta, shard.as_slice(), handle.as_slice(), &old_col_li, false)?;
    self.stage_delete(rkey.into_vec())
  }

  #[inline]
  fn schema_fence(&self) -> SchemaFence {
    self.fence
  }

  async fn commit(mut self) -> RelResult<CommitRes> {
    let kv_txn = self
      .kv_txn
      .take()
      .ok_or_else(|| RelErr::Internal("transaction already finished".into()))?;
    let res = kv_txn.commit(None).await?;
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
