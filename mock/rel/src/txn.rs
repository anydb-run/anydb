//! In-memory `RelTable`, `RelScan`, and `RelTxn` implementations backed by `MemKvStore`.

use std::{cell::RefCell, cmp::Ordering, rc::Rc};

use anydb_mock_kv::{MemKvStore, MemKvTxn};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvErr, KvStore, KvTxn, ScanStatus, ScanStop, ShardFence,
};
use anydb_spi_rel::{
  Handle, HandleLayout, IndexMeta, PutMode, RelErr, RelResult, RelScan, RelTable, RelTxn, RowBatch,
  RowBatchPushErr, RowBuf, RowBytes, RowRange, SchemaFence, ShardKey, TableMeta,
};
use anydb_spi_type::{ColId, Datum, IndexId, KeyBuf, OwnedDatum, TableId, Tso};

use crate::{
  codec::{
    decode_row, extract_key_li, has_null_owned, tokenize_text, try_encode_key_col,
    try_encode_owned_key_col,
  },
  key::{fts_key, non_unique_index_key, prefix_upper, row_key, row_prefix, unique_index_key},
  state::{ActiveKv, KvTxnCell, RelState},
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

/// Streaming cursor over a physical row range backed by a single reusable [`KvBatch`] arena.
pub struct MemRelScan<'a> {
  kv_txn: &'a KvTxnCell,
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

impl MemRelScan<'_> {
  async fn refill(&mut self, fetch_limit: usize) -> RelResult<()> {
    let limit = fetch_limit.min(self.remaining);
    if !self.has_more || limit == 0 {
      return Ok(());
    }
    self.batch.clear();
    self.cursor = 0;
    let range = KeyRange {
      start: self.start.clone(),
      end: self.end.clone(),
      reverse: self.reverse,
      limit,
    };
    let status = {
      let active = ActiveKv::take(self.kv_txn)?;
      match active
        .as_ref()?
        .scan_into(&range, &mut self.batch, None)
        .await
      {
        Ok(status) => status,
        Err(KvErr::RowTooLarge) => return Err(RelErr::RowTooLarge),
        Err(err) => return Err(err.into()),
      }
    };
    match status {
      ScanStatus::Exhausted => {
        self.has_more = false;
      }
      ScanStatus::More(ScanStop::Limit) if limit >= self.remaining => {
        self.has_more = false;
      }
      ScanStatus::More(ScanStop::BatchFull | ScanStop::Limit) => {
        let Some((last_key, _)) = self.batch.iter().last() else {
          return Err(RelErr::Internal(Box::from(
            "scan_into returned continuation with empty batch",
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

impl RelScan for MemRelScan<'_> {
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
        if let Err(err) = self.refill(want - written).await {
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

/// Snapshot-isolated mock relational transaction backed by [`MemKvTxn`].
pub struct MemRelTxn {
  kv: MemKvStore,
  state: Rc<RefCell<RelState>>,
  kv_txn: Rc<KvTxnCell>,
  fence_li: Vec<ShardFence>,
  start_ts: Tso,
  fence: SchemaFence,
}

impl Drop for MemRelTxn {
  fn drop(&mut self) {
    self.state.borrow_mut().drop_overlay(self.start_ts);
  }
}

#[derive(Clone, Copy)]
enum IndexStageOp {
  Put,
  Delete,
}

type EncodedIndexKey = (Vec<u8>, bool, KeyBuf);

#[derive(Clone, Copy)]
struct IndexRowCtx<'a> {
  meta: &'a TableMeta,
  shard: &'a [u8],
  handle: &'a [u8],
}

impl MemRelTxn {
  pub(crate) fn new(
    kv: MemKvStore,
    state: Rc<RefCell<RelState>>,
    kv_txn: MemKvTxn,
    fence: SchemaFence,
  ) -> Self {
    let start_ts = Tso::new(kv_txn.start_ts());
    let kv_txn = Rc::new(RefCell::new(Some(kv_txn)));
    state
      .borrow_mut()
      .register_overlay(start_ts, Rc::downgrade(&kv_txn));
    Self {
      kv,
      state,
      kv_txn,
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

  async fn kv_get(&self, key: &[u8]) -> RelResult<Option<Vec<u8>>> {
    let active = ActiveKv::take(&self.kv_txn)?;
    Ok(active.as_ref()?.get(key, None).await?)
  }

  fn stage_put(&mut self, key: Vec<u8>, val: Vec<u8>) -> RelResult<()> {
    self.record_fence(&key)?;
    let mut guard = self.kv_txn.borrow_mut();
    let kv = guard
      .as_mut()
      .ok_or_else(|| RelErr::Internal("transaction already finished".into()))?;
    Ok(kv.put(key, val)?)
  }

  fn stage_delete(&mut self, key: Vec<u8>) -> RelResult<()> {
    self.record_fence(&key)?;
    let mut guard = self.kv_txn.borrow_mut();
    let kv = guard
      .as_mut()
      .ok_or_else(|| RelErr::Internal("transaction already finished".into()))?;
    Ok(kv.delete(key)?)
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
      if let Some(existing_handle) = self.kv_get(ukey.as_slice()).await?
        && existing_handle.as_slice() != handle
      {
        return Err(RelErr::UniqueViolation {
          index: idx.index_id,
        });
      }
    }
    Ok(())
  }

  fn apply_index_kv(&mut self, op: IndexStageOp, key: Vec<u8>, val: Vec<u8>) -> RelResult<()> {
    match op {
      IndexStageOp::Put => self.stage_put(key, val),
      IndexStageOp::Delete => self.stage_delete(key),
    }
  }

  fn encode_index_kv_key(
    ctx: IndexRowCtx<'_>,
    idx: &IndexMeta,
    decoded: &[(ColId, OwnedDatum)],
  ) -> RelResult<EncodedIndexKey> {
    let colocated = ctx.meta.is_colocated();
    let fixed8 = matches!(ctx.meta.handle, HandleLayout::IntPk(_));
    let table = ctx.meta.table_id;
    let key_val_li = extract_key_li(decoded, &idx.key_col_li);
    let mut key_bytes = Vec::new();
    try_encode_owned_key_col(&key_val_li, &mut key_bytes)?;
    let use_unique = idx.unique && (idx.null_not_distinct || !has_null_owned(&key_val_li));
    let kv_key = if use_unique {
      unique_index_key(colocated, ctx.shard, table, idx.index_id, &key_bytes)?
    } else {
      non_unique_index_key(
        colocated,
        ctx.shard,
        table,
        idx.index_id,
        fixed8,
        (&key_bytes, ctx.handle),
      )?
    };
    Ok((key_bytes, use_unique, kv_key))
  }

  fn collect_gin_tokens(idx: &IndexMeta, decoded: &[(ColId, OwnedDatum)]) -> Vec<String> {
    let mut tokens = Vec::new();
    for col_id in &idx.key_col_li {
      if let Some((_, OwnedDatum::Text(text))) = decoded.iter().find(|(id, _)| id == col_id) {
        tokens.extend(tokenize_text(text));
      }
    }
    tokens.sort();
    tokens.dedup();
    tokens
  }

  fn stage_one_index(
    &mut self,
    ctx: IndexRowCtx<'_>,
    idx: &IndexMeta,
    decoded: &[(ColId, OwnedDatum)],
    op: IndexStageOp,
  ) -> RelResult<()> {
    let colocated = ctx.meta.is_colocated();
    let table = ctx.meta.table_id;
    if idx.kind.is_gin() {
      for tok in Self::collect_gin_tokens(idx, decoded) {
        let fkey = fts_key(colocated, ctx.shard, table, idx.index_id, &tok, ctx.handle)?;
        self.apply_index_kv(op, fkey.into_vec(), Vec::new())?;
      }
      return Ok(());
    }
    let (_, use_unique, kv_key) = Self::encode_index_kv_key(ctx, idx, decoded)?;
    let val = if use_unique && matches!(op, IndexStageOp::Put) {
      ctx.handle.to_vec()
    } else {
      Vec::new()
    };
    self.apply_index_kv(op, kv_key.into_vec(), val)
  }

  fn stage_index_ops(
    &mut self,
    ctx: IndexRowCtx<'_>,
    decoded: &[(ColId, OwnedDatum)],
    op: IndexStageOp,
  ) -> RelResult<()> {
    for idx in &ctx.meta.index_li {
      let active = match op {
        IndexStageOp::Put => idx.state.maintains_write(),
        IndexStageOp::Delete => idx.state.maintains_delete(),
      };
      if active {
        self.stage_one_index(ctx, idx, decoded, op)?;
      }
    }
    Ok(())
  }

  fn stage_index_updates(
    &mut self,
    ctx: IndexRowCtx<'_>,
    old_cols: &[(ColId, OwnedDatum)],
    new_cols: &[(ColId, OwnedDatum)],
  ) -> RelResult<()> {
    let colocated = ctx.meta.is_colocated();
    let table = ctx.meta.table_id;
    for idx in &ctx.meta.index_li {
      let del = idx.state.maintains_delete();
      let put = idx.state.maintains_write();
      if !del && !put {
        continue;
      }
      if !(del && put) {
        let (cols, op) = if del {
          (old_cols, IndexStageOp::Delete)
        } else {
          (new_cols, IndexStageOp::Put)
        };
        self.stage_one_index(ctx, idx, cols, op)?;
        continue;
      }
      if idx.kind.is_gin() {
        let old_tokens = Self::collect_gin_tokens(idx, old_cols);
        let new_tokens = Self::collect_gin_tokens(idx, new_cols);
        if old_tokens == new_tokens {
          continue;
        }
        // Both token slices are sorted and deduplicated by `collect_gin_tokens`.
        let (mut oi, mut ni) = (0usize, 0usize);
        while oi < old_tokens.len() && ni < new_tokens.len() {
          match old_tokens[oi].cmp(&new_tokens[ni]) {
            Ordering::Less => {
              let fkey = fts_key(
                colocated,
                ctx.shard,
                table,
                idx.index_id,
                &old_tokens[oi],
                ctx.handle,
              )?;
              self.stage_delete(fkey.into_vec())?;
              oi += 1;
            }
            Ordering::Greater => {
              let fkey = fts_key(
                colocated,
                ctx.shard,
                table,
                idx.index_id,
                &new_tokens[ni],
                ctx.handle,
              )?;
              self.stage_put(fkey.into_vec(), Vec::new())?;
              ni += 1;
            }
            Ordering::Equal => {
              oi += 1;
              ni += 1;
            }
          }
        }
        for tok in &old_tokens[oi..] {
          let fkey = fts_key(colocated, ctx.shard, table, idx.index_id, tok, ctx.handle)?;
          self.stage_delete(fkey.into_vec())?;
        }
        for tok in &new_tokens[ni..] {
          let fkey = fts_key(colocated, ctx.shard, table, idx.index_id, tok, ctx.handle)?;
          self.stage_put(fkey.into_vec(), Vec::new())?;
        }
        continue;
      }
      let (old_bytes, old_unique, old_key) = Self::encode_index_kv_key(ctx, idx, old_cols)?;
      let (new_bytes, new_unique, new_key) = Self::encode_index_kv_key(ctx, idx, new_cols)?;
      if old_bytes == new_bytes && old_unique == new_unique {
        continue;
      }
      self.stage_delete(old_key.into_vec())?;
      let val = if new_unique {
        ctx.handle.to_vec()
      } else {
        Vec::new()
      };
      self.stage_put(new_key.into_vec(), val)?;
    }
    Ok(())
  }
}

impl RelTxn for MemRelTxn {
  type Scan<'a>
    = MemRelScan<'a>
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
    match self.kv_get(rkey.as_slice()).await? {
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
    let mut start = prefix.clone();
    start.extend_from_slice(&range.start);
    let end = if range.end.is_empty() {
      prefix_upper(&prefix)?
    } else {
      let mut e = prefix;
      e.extend_from_slice(&range.end);
      e
    };
    if !end.is_empty() && start > end {
      return Err(KvErr::InvalidRange.into());
    }
    Ok(MemRelScan {
      kv_txn: &self.kv_txn,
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
    let meta = self.state.borrow().table_meta(table)?;
    let rkey = row_key(meta.is_colocated(), shard.as_slice(), table, row.handle)?;
    let existing = self.kv_get(rkey.as_slice()).await?;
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
        let ctx = IndexRowCtx {
          meta: &meta,
          shard: shard.as_slice(),
          handle: row.handle,
        };
        self.stage_index_ops(ctx, &new_cols, IndexStageOp::Put)?;
        self.stage_put(rkey.into_vec(), row.val.to_vec())
      }
      (PutMode::Update | PutMode::Upsert, Some(old_val)) => {
        let old_cols = decode_row(&old_val)?;
        let new_cols = decode_row(row.val)?;
        self
          .check_unique_conflict(&meta, shard.as_slice(), row.handle, &new_cols)
          .await?;
        let ctx = IndexRowCtx {
          meta: &meta,
          shard: shard.as_slice(),
          handle: row.handle,
        };
        self.stage_index_updates(ctx, &old_cols, &new_cols)?;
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
      .kv_get(rkey.as_slice())
      .await?
      .ok_or_else(|| RelErr::NotFound(format!("row handle missing in table {table}").into()))?;
    let old_cols = decode_row(&old_val)?;
    let ctx = IndexRowCtx {
      meta: &meta,
      shard: shard.as_slice(),
      handle: handle.as_slice(),
    };
    self.stage_index_ops(ctx, &old_cols, IndexStageOp::Delete)?;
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
      .borrow_mut()
      .take()
      .ok_or_else(|| RelErr::Internal("transaction already finished".into()))?;
    let res = kv_txn.commit(&self.fence_li, None).await?;
    self.state.borrow_mut().drop_overlay(self.start_ts);
    Ok(res)
  }

  async fn rollback(self) -> RelResult<()> {
    let kv_txn = self
      .kv_txn
      .borrow_mut()
      .take()
      .ok_or_else(|| RelErr::Internal("transaction already finished".into()))?;
    kv_txn.rollback().await?;
    self.state.borrow_mut().drop_overlay(self.start_ts);
    Ok(())
  }
}
