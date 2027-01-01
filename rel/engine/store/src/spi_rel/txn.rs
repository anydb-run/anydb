//! Per-core `!Send` [`RelTable`], [`RelScan`], and [`RelTxn`] backed by `anydb_spi_kv`.

use std::{cell::RefCell, rc::Rc};

use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvErr, KvStore, KvTxn, ScanStatus, ScanStop, ShardFence, WriteCond,
};
use anydb_spi_rel::{
  Handle, HandleLayout, IndexMeta, PutMode, RelErr, RelResult, RelScan, RelTable, RelTxn, RowBatch,
  RowBatchPushErr, RowBuf, RowBytes, RowRange, SchemaFence, ShardKey, SpiRowCodec, TableKind,
  TableMeta, project_spi_row, project_spi_row_with_aad, static_row_aad_key, try_encode_spi_key_col,
};
use anydb_spi_type::{
  ColId, Datum, DeadlineMs, DecodedRow, IndexId, KeyBuf, KeyspaceId, RowCodec, RowKeyAad,
  RowScratch, TableId, Tso,
};
use smallvec::SmallVec;

use super::{
  CatalogState, KvRelEngine,
  codec::{has_null_datum, tokenize_text},
  key::{fts_key, non_unique_index_key, prefix_upper, row_key, row_prefix, unique_index_key},
};
use crate::{Error, SqlTxn, SsiRelScanReq};

impl<S: KvStore> SqlTxn<S> {
  /// Point-reads one raw system-table key through the active system view,
  /// observing both uncommitted writes staged on this guard and committed state.
  pub async fn get_system_raw(&mut self, key: &[u8]) -> crate::Result<Option<Vec<u8>>> {
    self.system_view().get(key).await
  }
}

impl<S: KvStore + Clone> KvRelEngine<S> {
  /// Removes one reserved static table schema from catalog lookups.
  pub fn unregister_static_table(&self, table: TableId) {
    let mut state = self.state.borrow_mut();
    let _ = Rc::make_mut(&mut state.meta).static_map.remove(&table);
  }
}

/// Compiled physical key layout handle implementing [`RelTable`].
#[derive(Debug)]
pub struct KvRelTable {
  meta: TableMeta,
  scratch: IndexScratch,
}

impl Clone for KvRelTable {
  fn clone(&self) -> Self {
    Self::new(self.meta.clone())
  }
}

impl KvRelTable {
  /// Wraps a table descriptor.
  #[inline]
  pub fn new(meta: TableMeta) -> Self {
    Self {
      meta,
      scratch: IndexScratch::default(),
    }
  }
  /// Stage a row and all its index entries in the caller's SQL write set.
  pub async fn put_sql<S: KvStore>(
    &mut self,
    txn: &mut SqlTxn<S>,
    shard: &ShardKey,
    row: RowBytes<'_>,
    mode: PutMode,
  ) -> RelResult<()> {
    self
      .scratch
      .put(&mut Target::Sql(txn), &self.meta, shard, row, mode)
      .await
  }
  /// Stage a row and its old index deletions in the same SQL write set.
  pub async fn delete_sql<S: KvStore>(
    &mut self,
    txn: &mut SqlTxn<S>,
    shard: &ShardKey,
    handle: &[u8],
  ) -> RelResult<()> {
    self
      .scratch
      .delete(&mut Target::Sql(txn), &self.meta, shard, handle)
      .await
  }
  /// Scan a page of (handle, value) pairs at the SQL statement snapshot.
  /// `start` is the inclusive resume handle, cleared on exhaustion.
  pub async fn scan_sql<S: KvStore>(
    &self,
    txn: &mut SqlTxn<S>,
    shard: &ShardKey,
    start: &mut Vec<u8>,
    limit: usize,
  ) -> RelResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self
      .scan_sql_inner(txn.system_view(), shard, start, limit)
      .await
  }
  /// Scan a page of (handle, value) pairs directly on the primary SQL
  /// transaction rather than `system_view()`, preserving local primary writes
  /// while tracking serializable predicate ranges.
  pub async fn scan_sql_primary<S: KvStore>(
    &self,
    txn: &mut SqlTxn<S>,
    shard: &ShardKey,
    start: &mut Vec<u8>,
    limit: usize,
  ) -> RelResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.scan_sql_inner(txn, shard, start, limit).await
  }
  async fn scan_sql_inner<S: KvStore>(
    &self,
    txn: &mut SqlTxn<S>,
    shard: &ShardKey,
    start: &mut Vec<u8>,
    limit: usize,
  ) -> RelResult<Vec<(Vec<u8>, Vec<u8>)>> {
    if limit == 0 {
      return Ok(Vec::new());
    }
    let mut range = self.row_range(shard)?;
    let prefix_len = range.start.len();
    range.start.extend_from_slice(start);
    let limit = u32::try_from(limit).unwrap_or(u32::MAX);
    let mut rows = txn
      .scan_rel_scoped(SsiRelScanReq {
        colocated: self.meta.is_colocated(),
        shard: shard.as_slice(),
        table_id: self.meta.table_id,
        range: (&range.start, &range.end),
        limit,
        reverse: false,
      })
      .await
      .map_err(rel_error)?;
    for (key, _) in &mut rows {
      if key.len() < prefix_len {
        return Err(RelErr::TypeMismatch("truncated row key".into()));
      }
      key.drain(..prefix_len);
    }
    start.clear();
    if rows.len() == limit as usize
      && let Some((last, _)) = rows.last()
    {
      start.extend_from_slice(last);
      start.push(0);
    }
    Ok(rows)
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
  deadline: Option<DeadlineMs>,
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
    let status = match self
      .kv_txn
      .scan_into(&range, &mut self.batch, self.deadline)
      .await
    {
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
          self.has_more = self.end > self.start;
        } else {
          self.start = last_key.to_vec();
          self.start.push(0);
          self.has_more = self.end.is_empty() || self.start < self.end;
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
          Err(RowBatchPushErr::RowTooLarge) if written == 0 => return Err(RelErr::RowTooLarge),
          Err(RowBatchPushErr::BatchFull | RowBatchPushErr::RowTooLarge) => {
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
  pub(super) kv_txn: S::Txn,
  fence_li: Vec<ShardFence>,
  fence: SchemaFence,
  scratch: IndexScratch,
  pub(super) deadline: Option<DeadlineMs>,
}

impl<S: KvStore> KvRelTxn<S> {
  pub(crate) fn new(
    kv: S,
    state: Rc<RefCell<CatalogState>>,
    kv_txn: S::Txn,
    fence: SchemaFence,
    deadline: Option<DeadlineMs>,
  ) -> Self {
    Self {
      kv,
      state,
      kv_txn,
      fence_li: Vec::new(),
      fence,
      scratch: IndexScratch::default(),
      deadline,
    }
  }
  /// Overrides the KV deadline forwarded by reads, scans, and commit.
  #[must_use]
  pub fn with_deadline(mut self, deadline: Option<DeadlineMs>) -> Self {
    self.deadline = deadline;
    self
  }
  /// Reads a raw KV key at this transaction's snapshot.
  pub async fn get_raw(&self, key: &[u8]) -> RelResult<Option<Vec<u8>>> {
    Ok(self.kv_txn.get(key, self.deadline).await?)
  }
  /// Stages a conditional raw KV put and records its shard fence.
  pub fn put_raw_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> RelResult<()> {
    record_fence(&self.kv, &mut self.fence_li, &key)?;
    self.kv_txn.put_cond(key, val, cond)?;
    Ok(())
  }
  pub(super) fn table_meta(&self, table: TableId) -> RelResult<TableMeta> {
    self.state.borrow().table_meta(table)
  }

  fn writer(&mut self) -> (&mut IndexScratch, Target<'_, S>) {
    (
      &mut self.scratch,
      Target::Kv {
        kv: &self.kv,
        txn: &mut self.kv_txn,
        fence_li: &mut self.fence_li,
        deadline: self.deadline,
      },
    )
  }
}

fn record_fence<S: KvStore>(kv: &S, fence_li: &mut Vec<ShardFence>, key: &[u8]) -> RelResult<()> {
  let fence = kv.shard_fence(key)?;
  if !fence_li.iter().any(|f| f.shard == fence.shard) {
    fence_li.push(fence);
  }
  Ok(())
}

fn rel_error(err: Error) -> RelErr {
  match err {
    Error::Kv(err) => err.into(),
    Error::Serialization(msg) => RelErr::Serialization(msg.into()),
    err => RelErr::Internal(err.to_string().into_boxed_str()),
  }
}

enum Target<'a, S: KvStore> {
  Kv {
    kv: &'a S,
    txn: &'a mut S::Txn,
    fence_li: &'a mut Vec<ShardFence>,
    deadline: Option<DeadlineMs>,
  },
  Sql(&'a mut SqlTxn<S>),
}

impl<S: KvStore> Target<'_, S> {
  async fn get(&mut self, key: &[u8]) -> RelResult<Option<Vec<u8>>> {
    match self {
      Self::Kv { txn, deadline, .. } => Ok(txn.get(key, *deadline).await?),
      Self::Sql(txn) => txn.system_view().get(key).await.map_err(rel_error),
    }
  }

  async fn batch_get(&mut self, keys: &[&[u8]]) -> RelResult<Vec<Option<Vec<u8>>>> {
    match self {
      Self::Kv { txn, deadline, .. } => Ok(txn.batch_get(keys, *deadline).await?),
      Self::Sql(txn) => txn
        .system_view()
        .batch_get_slices(keys)
        .await
        .map_err(rel_error),
    }
  }

  fn stage(
    &mut self,
    meta: &TableMeta,
    shard: &ShardKey,
    key: KeyBuf,
    value: Option<&[u8]>,
  ) -> RelResult<()> {
    match self {
      Self::Kv {
        kv, txn, fence_li, ..
      } => {
        record_fence(*kv, fence_li, key.as_slice())?;
        match value {
          Some(value) => txn.put(key.into_vec(), value.to_vec())?,
          None => txn.delete(key.into_vec())?,
        }
        Ok(())
      }
      Self::Sql(txn) => {
        let k = key.as_slice();
        txn.stage_system(k, value).map_err(rel_error)?;
        txn
          .note_system_rel_write(meta.is_colocated(), shard.as_slice(), meta.table_id, k)
          .map_err(rel_error)
      }
    }
  }
}

#[derive(Debug, Default)]
struct IndexScratch {
  row_scratch: RowScratch,
  key_scratch: Vec<u8>,
}

impl IndexScratch {
  fn collect_index_keys(
    &mut self,
    meta: &TableMeta,
    ctx: IndexKeyCtx<'_>,
    raw: &[u8],
    for_delete: bool,
    mut on_key: impl FnMut(&IndexMeta, KeyBuf, bool),
  ) -> RelResult<()> {
    let decoded = decode_row_into(raw, meta, ctx.shard, ctx.handle, &mut self.row_scratch)?;
    if meta.index_li.is_empty() {
      return Ok(());
    }
    let mut datums: SmallVec<[Datum<'_>; 8]> = SmallVec::new();
    for idx in &meta.index_li {
      let active = if for_delete {
        idx.state.maintains_delete()
      } else {
        idx.state.maintains_write()
      };
      if !active {
        continue;
      }
      if idx.kind.is_gin() {
        for col_id in &idx.key_col_li {
          if let Some(Datum::Text(text)) = decoded.get(*col_id) {
            for tok in tokenize_text(text) {
              let fkey = fts_key(
                ctx.colocated,
                ctx.shard,
                meta.table_id,
                idx.index_id,
                &tok,
                ctx.handle,
              )?;
              on_key(idx, fkey, false);
            }
          }
        }
        continue;
      }
      let (entry_key, is_unique) =
        build_index_key_borrowed(ctx, idx, &decoded, &mut datums, &mut self.key_scratch)?;
      on_key(idx, entry_key, is_unique);
    }
    Ok(())
  }

  fn prepare_old_index_deletes(
    &mut self,
    meta: &TableMeta,
    shard: &[u8],
    handle: &[u8],
    old_val: &[u8],
  ) -> RelResult<SmallVec<[KeyBuf; 4]>> {
    let mut delete_keys: SmallVec<[KeyBuf; 4]> = SmallVec::new();
    let ctx = IndexKeyCtx::new(meta, shard, handle);
    self.collect_index_keys(meta, ctx, old_val, true, |_, entry_key, _| {
      delete_keys.push(entry_key);
    })?;
    Ok(delete_keys)
  }

  async fn put<S: KvStore>(
    &mut self,
    target: &mut Target<'_, S>,
    meta: &TableMeta,
    shard: &ShardKey,
    row: RowBytes<'_>,
    mode: PutMode,
  ) -> RelResult<()> {
    let (coloc, table, s) = (meta.is_colocated(), meta.table_id, shard.as_slice());
    let rkey = row_key(coloc, s, table, row.handle)?;
    let mut probes: UniqueProbeLi = SmallVec::new();
    let mut entries: IndexStageLi = SmallVec::new();
    let ctx = IndexKeyCtx::new(meta, s, row.handle);
    self.collect_index_keys(meta, ctx, row.val, false, |idx, entry_key, is_unique| {
      if is_unique {
        probes.push((idx.index_id, entries.len()));
      }
      entries.push((entry_key, is_unique));
    })?;
    let mut batch_vals = Vec::new();
    let old = if probes.is_empty() {
      target.get(rkey.as_slice()).await?
    } else {
      let mut probe_keys: SmallVec<[&[u8]; 5]> = SmallVec::with_capacity(1 + probes.len());
      probe_keys.push(rkey.as_slice());
      for &(_, idx) in &probes {
        if let Some((ukey, _)) = entries.get(idx) {
          probe_keys.push(ukey.as_slice());
        }
      }
      batch_vals = target.batch_get(&probe_keys).await?;
      if batch_vals.len() != probe_keys.len() {
        return Err(RelErr::Internal(Box::from("batch_get length mismatch")));
      }
      batch_vals.first_mut().and_then(Option::take)
    };
    if mode == PutMode::Insert && old.is_some() {
      return Err(RelErr::AlreadyExists(
        format!("row handle already exists in table {table}").into(),
      ));
    }
    if mode == PutMode::Update && old.is_none() {
      return Err(RelErr::NotFound(
        format!("row handle missing in table {table}").into(),
      ));
    }
    // Validate the stored row before probing new unique keys. A collision
    // must not mask corruption, and neither error may stage an index delete.
    let deletes = match old {
      Some(old) => self.prepare_old_index_deletes(meta, s, row.handle, &old)?,
      None => SmallVec::new(),
    };
    for (&(idx_id, _), existing) in probes.iter().zip(batch_vals.iter().skip(1)) {
      if existing.as_deref().is_some_and(|h| h != row.handle) {
        return Err(RelErr::UniqueViolation { index: idx_id });
      }
    }
    for key in deletes {
      target.stage(meta, shard, key, None)?;
    }
    for (key, unique) in entries {
      let val = if unique { row.handle } else { &[] };
      target.stage(meta, shard, key, Some(val))?;
    }
    target.stage(meta, shard, rkey, Some(row.val))
  }

  async fn delete<S: KvStore>(
    &mut self,
    target: &mut Target<'_, S>,
    meta: &TableMeta,
    shard: &ShardKey,
    handle: &[u8],
  ) -> RelResult<()> {
    let table = meta.table_id;
    let rkey = row_key(meta.is_colocated(), shard.as_slice(), table, handle)?;
    let old = target
      .get(rkey.as_slice())
      .await?
      .ok_or_else(|| RelErr::NotFound(format!("row handle missing in table {table}").into()))?;
    for key in self.prepare_old_index_deletes(meta, shard.as_slice(), handle, &old)? {
      target.stage(meta, shard, key, None)?;
    }
    target.stage(meta, shard, rkey, None)
  }
}

type UniqueProbeLi = SmallVec<[(IndexId, usize); 4]>;
type IndexStageLi = SmallVec<[(KeyBuf, bool); 4]>;

fn decode_row_into<'a>(
  raw: &'a [u8],
  meta: &TableMeta,
  shard: &[u8],
  handle: &[u8],
  scratch: &'a mut RowScratch,
) -> RelResult<DecodedRow<'a>> {
  let decoded = if meta.kind == TableKind::Static {
    let kv_key = static_row_aad_key(meta.table_id, shard, handle)?;
    let aad = RowKeyAad::new(KeyspaceId::default(), kv_key.as_slice());
    SpiRowCodec.decode_row_with_aad(&[], raw, &[], scratch, aad)
  } else {
    SpiRowCodec.decode_row(&[], raw, &[], scratch)
  };
  decoded.map_err(|err| RelErr::TypeMismatch(err.to_string().into_boxed_str()))
}

fn collect_key_datums<'a>(
  decoded: &DecodedRow<'a>,
  col_li: &[ColId],
  out: &mut SmallVec<[Datum<'a>; 8]>,
) {
  out.clear();
  for &col_id in col_li {
    out.push(decoded.get(col_id).unwrap_or(Datum::Null));
  }
}

#[derive(Clone, Copy)]
struct IndexKeyCtx<'a> {
  colocated: bool,
  fixed8: bool,
  shard: &'a [u8],
  table: TableId,
  handle: &'a [u8],
}

impl<'a> IndexKeyCtx<'a> {
  fn new(meta: &TableMeta, shard: &'a [u8], handle: &'a [u8]) -> Self {
    Self {
      colocated: meta.is_colocated(),
      fixed8: matches!(meta.handle, HandleLayout::IntPk(_)),
      shard,
      table: meta.table_id,
      handle,
    }
  }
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
    Tso::new(self.kv_txn.start_ts())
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
    let Some(val) = self.kv_txn.get(rkey.as_slice(), self.deadline).await? else {
      return Ok(None);
    };
    let projected = if col_li.is_empty() {
      val
    } else if meta.kind == TableKind::Static {
      let kv_key = static_row_aad_key(table, shard.as_slice(), handle.as_slice())?;
      let aad = RowKeyAad::new(KeyspaceId::default(), kv_key.as_slice());
      project_spi_row_with_aad(&val, col_li, aad)?
    } else {
      project_spi_row(&val, col_li)?
    };
    Ok(Some(RowBuf::from_part(
      shard.as_slice(),
      handle.as_slice(),
      &projected,
    )?))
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
    Ok(KvRelScan {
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
      deadline: self.deadline,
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
    let (scratch, mut target) = self.writer();
    scratch.put(&mut target, &meta, shard, row, mode).await
  }

  async fn delete(&mut self, table: TableId, shard: &ShardKey, handle: &Handle) -> RelResult<()> {
    let meta = self.table_meta(table)?;
    let (scratch, mut target) = self.writer();
    scratch
      .delete(&mut target, &meta, shard, handle.as_slice())
      .await
  }

  #[inline]
  fn schema_fence(&self) -> SchemaFence {
    self.fence
  }

  async fn commit(mut self) -> RelResult<CommitRes> {
    if self.fence_li.is_empty() {
      self.fence_li.push(self.kv.shard_fence(&[])?);
    }
    Ok(self.kv_txn.commit(&self.fence_li, self.deadline).await?)
  }

  async fn rollback(self) -> RelResult<()> {
    Ok(self.kv_txn.rollback().await?)
  }
}
