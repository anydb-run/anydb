//! Per-core `!Send` [`RelTable`], [`RelScan`], and [`RelTxn`] backed by `anydb_spi_kv`.

use std::{cell::RefCell, rc::Rc};

use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvErr, KvStore, KvTxn, ScanStatus, ScanStop, ShardFence, WriteCond,
};
use anydb_spi_rel::{
  Handle, HandleLayout, IndexMeta, PutMode, RelErr, RelResult, RelScan, RelTable, RelTxn, RowBatch,
  RowBatchPushErr, RowBuf, RowBytes, RowRange, SchemaFence, ShardKey, SpiRowCodec, TableMeta,
  project_spi_row,
};
use anydb_spi_type::{
  ColId, Datum, DecodedRow, IndexId, KeyBuf, RowCodec, RowScratch, TableId, Tso,
};
use smallvec::SmallVec;

use super::{
  CatalogState,
  codec::{has_null_datum, tokenize_text},
  key::{
    fts_key, non_unique_index_key, prefix_upper, row_key, row_prefix, try_encode_spi_key_col,
    unique_index_key,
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
  txn_id: u64,
  start_ts: Tso,
  fence: SchemaFence,
  row_scratch: RowScratch,
  old_scratch: RowScratch,
  key_scratch: Vec<u8>,
}

impl<S: KvStore> Drop for KvRelTxn<S> {
  fn drop(&mut self) {
    self.state.borrow_mut().drop_overlay(self.txn_id);
  }
}

impl<S: KvStore> KvRelTxn<S> {
  pub(crate) fn new(
    kv: S,
    state: Rc<RefCell<CatalogState>>,
    kv_txn: S::Txn,
    txn_id: u64,
    fence: SchemaFence,
  ) -> Self {
    let start_ts = Tso::new(kv_txn.start_ts());
    Self {
      kv,
      state,
      kv_txn: Some(kv_txn),
      fence_li: Vec::new(),
      txn_id,
      start_ts,
      fence,
      row_scratch: RowScratch::new(),
      old_scratch: RowScratch::new(),
      key_scratch: Vec::new(),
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

  fn stage_row_put(&mut self, key: Vec<u8>, val: Vec<u8>) -> RelResult<()> {
    self.record_fence(&key)?;
    self.kv_mut()?.put(key, val)?;
    Ok(())
  }

  fn stage_row_delete(&mut self, key: Vec<u8>) -> RelResult<()> {
    self.record_fence(&key)?;
    self.kv_mut()?.delete(key)?;
    Ok(())
  }

  fn stage_index_put(&mut self, key: Vec<u8>, val: Vec<u8>) -> RelResult<()> {
    self.record_fence(&key)?;
    let txn_id = self.txn_id;
    self.kv_mut()?.put(key.clone(), val.clone())?;
    self.state.borrow_mut().stage_overlay_put(txn_id, key, val);
    Ok(())
  }

  fn stage_index_delete(&mut self, key: Vec<u8>) -> RelResult<()> {
    self.record_fence(&key)?;
    let txn_id = self.txn_id;
    self.kv_mut()?.delete(key.clone())?;
    self.state.borrow_mut().stage_overlay_delete(txn_id, key);
    Ok(())
  }

  fn prepare_put_index_ops(
    &mut self,
    meta: &TableMeta,
    shard: &[u8],
    handle: &[u8],
    row_val: &[u8],
  ) -> RelResult<(UniqueProbeLi, IndexStageLi)> {
    let decoded = decode_row_into(row_val, &mut self.row_scratch)?;
    let mut probes: UniqueProbeLi = SmallVec::new();
    let mut entries: IndexStageLi = SmallVec::new();
    if meta.index_li.is_empty() {
      return Ok((probes, entries));
    }
    let colocated = meta.is_colocated();
    let fixed8 = matches!(meta.handle, HandleLayout::IntPk(_));
    let mut datums: SmallVec<[Datum<'_>; 8]> = SmallVec::new();
    for idx in &meta.index_li {
      if !idx.state.maintains_write() {
        continue;
      }
      if idx.kind.is_gin() {
        for col_id in &idx.key_col_li {
          if let Some(Datum::Text(text)) = decoded.get(*col_id) {
            for tok in tokenize_text(text) {
              let fkey = fts_key(colocated, shard, meta.table_id, idx.index_id, &tok, handle)?;
              entries.push((fkey, false));
            }
          }
        }
        continue;
      }
      let ctx = IndexKeyCtx {
        colocated,
        fixed8,
        shard,
        table: meta.table_id,
        handle,
      };
      let (entry_key, is_unique) =
        build_index_key_borrowed(ctx, idx, &decoded, &mut datums, &mut self.key_scratch)?;
      if is_unique {
        probes.push((idx.index_id, entry_key.clone()));
      }
      entries.push((entry_key, is_unique));
    }
    Ok((probes, entries))
  }

  fn prepare_old_index_deletes(
    &mut self,
    meta: &TableMeta,
    shard: &[u8],
    handle: &[u8],
    old_val: &[u8],
  ) -> RelResult<SmallVec<[KeyBuf; 4]>> {
    let mut delete_keys: SmallVec<[KeyBuf; 4]> = SmallVec::new();
    let decoded = decode_row_into(old_val, &mut self.old_scratch)?;
    if meta.index_li.is_empty() {
      return Ok(delete_keys);
    }
    let colocated = meta.is_colocated();
    let fixed8 = matches!(meta.handle, HandleLayout::IntPk(_));
    let mut datums: SmallVec<[Datum<'_>; 8]> = SmallVec::new();
    for idx in &meta.index_li {
      if !idx.state.maintains_delete() {
        continue;
      }
      if idx.kind.is_gin() {
        for col_id in &idx.key_col_li {
          if let Some(Datum::Text(text)) = decoded.get(*col_id) {
            for tok in tokenize_text(text) {
              let fkey = fts_key(colocated, shard, meta.table_id, idx.index_id, &tok, handle)?;
              delete_keys.push(fkey);
            }
          }
        }
        continue;
      }
      let ctx = IndexKeyCtx {
        colocated,
        fixed8,
        shard,
        table: meta.table_id,
        handle,
      };
      let (entry_key, _) =
        build_index_key_borrowed(ctx, idx, &decoded, &mut datums, &mut self.key_scratch)?;
      delete_keys.push(entry_key);
    }
    Ok(delete_keys)
  }

  fn stage_prepared_index_puts(&mut self, handle: &[u8], ops: IndexStageLi) -> RelResult<()> {
    for (entry_key, is_unique) in ops {
      let val = if is_unique {
        handle.to_vec()
      } else {
        Vec::new()
      };
      self.stage_index_put(entry_key.into_vec(), val)?;
    }
    Ok(())
  }
}

type UniqueProbeLi = SmallVec<[(IndexId, KeyBuf); 4]>;
type IndexStageLi = SmallVec<[(KeyBuf, bool); 4]>;

fn decode_row_into<'a>(raw: &'a [u8], scratch: &'a mut RowScratch) -> RelResult<DecodedRow<'a>> {
  SpiRowCodec
    .decode_row(&[], raw, &[], scratch)
    .map_err(|err| RelErr::TypeMismatch(err.to_string().into_boxed_str()))
}

fn collect_key_datums<'a>(
  decoded: &DecodedRow<'a>,
  col_li: &[ColId],
  out: &mut SmallVec<[Datum<'a>; 8]>,
) {
  out.clear();
  for &col_id in col_li {
    let datum = match decoded.get(col_id) {
      Some(d) => d,
      None => Datum::Null,
    };
    out.push(datum);
  }
}

struct IndexKeyCtx<'a> {
  colocated: bool,
  fixed8: bool,
  shard: &'a [u8],
  table: TableId,
  handle: &'a [u8],
}

fn build_index_key_borrowed<'a>(
  ctx: IndexKeyCtx<'_>,
  idx: &IndexMeta,
  decoded: &DecodedRow<'a>,
  datums: &mut SmallVec<[Datum<'a>; 8]>,
  key_bytes: &mut Vec<u8>,
) -> RelResult<(KeyBuf, bool)> {
  collect_key_datums(decoded, &idx.key_col_li, datums);
  key_bytes.clear();
  try_encode_spi_key_col(datums, key_bytes)?;
  if idx.unique && (idx.null_not_distinct || !has_null_datum(datums)) {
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
        ctx.fixed8,
        (key_bytes, ctx.handle),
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

  #[inline]
  fn txn_id(&self) -> u64 {
    self.txn_id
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
        let (probes, entries) =
          self.prepare_put_index_ops(&meta, shard.as_slice(), row.handle, row.val)?;
        for (idx_id, ukey) in probes {
          if let Some(existing) = self.kv_ref()?.get(ukey.as_slice(), None).await?
            && existing.as_slice() != row.handle
          {
            return Err(RelErr::UniqueViolation { index: idx_id });
          }
        }
        self.stage_prepared_index_puts(row.handle, entries)?;
        self.stage_row_put(rkey.into_vec(), row.val.to_vec())
      }
      (PutMode::Update | PutMode::Upsert, Some(old_val)) => {
        let delete_keys =
          self.prepare_old_index_deletes(&meta, shard.as_slice(), row.handle, &old_val)?;
        let (probes, entries) =
          self.prepare_put_index_ops(&meta, shard.as_slice(), row.handle, row.val)?;
        for (idx_id, ukey) in probes {
          if let Some(existing) = self.kv_ref()?.get(ukey.as_slice(), None).await?
            && existing.as_slice() != row.handle
          {
            return Err(RelErr::UniqueViolation { index: idx_id });
          }
        }
        for entry_key in delete_keys {
          self.stage_index_delete(entry_key.into_vec())?;
        }
        self.stage_prepared_index_puts(row.handle, entries)?;
        self.stage_row_put(rkey.into_vec(), row.val.to_vec())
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
    let delete_keys =
      self.prepare_old_index_deletes(&meta, shard.as_slice(), handle.as_slice(), &old_val)?;
    for entry_key in delete_keys {
      self.stage_index_delete(entry_key.into_vec())?;
    }
    self.stage_row_delete(rkey.into_vec())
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
    self.state.borrow_mut().drop_overlay(self.txn_id);
    Ok(res)
  }

  async fn rollback(mut self) -> RelResult<()> {
    let kv_txn = self
      .kv_txn
      .take()
      .ok_or_else(|| RelErr::Internal("transaction already finished".into()))?;
    kv_txn.rollback().await?;
    self.state.borrow_mut().drop_overlay(self.txn_id);
    Ok(())
  }
}
