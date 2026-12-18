use core::ops::Bound;

use anydb_base::{SqlArray, SqlInterval};
use anydb_index::ScalarValue;
use anydb_plan::ir::{CoveringColSpec, CoveringScanPlan, CoveringSource};
use bigdecimal::BigDecimal;

include!("covering_codec.rs");

/// Maximum handles remembered by the streamed index dedupe window.
const INDEX_DEDUPE_CAP: usize = 4096;

/// Bounded first-seen dedupe for streamed index handles.
struct BoundedDedupe {
  seen: HashSet<Vec<u8>>,
  order: VecDeque<Vec<u8>>,
  cap: usize,
}

impl BoundedDedupe {
  /// Creates a window holding at most `cap` handles.
  fn new(cap: usize) -> Self {
    Self {
      seen: HashSet::default(),
      order: VecDeque::new(),
      cap: cap.max(1),
    }
  }

  /// Records one handle and reports whether it was new inside the window.
  fn insert(&mut self, key: Vec<u8>) -> bool {
    if !self.seen.insert(key.clone()) {
      return false;
    }
    self.order.push_back(key);
    if self.order.len() > self.cap
      && let Some(evicted) = self.order.pop_front()
    {
      self.seen.remove(&evicted);
    }
    true
  }
}

/// Builds a storage handle from the typed key values of one index row.
fn typed_handle(ty_li: &[SqlType], val_li: &[OwnedDatum]) -> Option<Handle> {
  if let ([ty], [val]) = (ty_li, val_li) {
    return pk_handle_of_value(val, *ty).ok();
  }
  let mut buf = IndexKeyBuf::with_capacity(ty_li.len() * 12);
  for (ty, val) in ty_li.iter().zip(val_li) {
    encode_pk_col_bytes(val, *ty, &mut buf)?;
  }
  Some(Handle::Common(buf.into_vec()))
}

/// Returns whether TiKV `IndexScanExecutor` can decode all key columns of `index`.
fn index_supports_copr(table: &TableMeta, index: &IndexMeta) -> bool {
  if table.scope_id.is_some() {
    return false;
  }
  let mut key_type_li = Vec::with_capacity(index.key_col_li.len());
  for &cid in &index.key_col_li {
    let Some(col) = table.column(cid) else {
      return false;
    };
    key_type_li.push(col.pg_type);
  }
  supports_tikv_index_pushdown_type_li(index, &key_type_li)
}

/// Live local index mutation cached for DAG covering merge.
struct CoveringLocalAdd {
  key: Vec<u8>,
  value: Vec<u8>,
  handle_key: Vec<u8>,
}

/// Buffered DAG index entry with already reconstructed covering columns.
struct CoveringDagRow {
  key: Vec<u8>,
  handle_key: Vec<u8>,
  row_val: Vec<OwnedDatum>,
}

/// Scratch and merge state for zero-lookup covering index scans.
struct CoveringExecState {
  plan: CoveringScanPlan,
  key_buf: Vec<ScalarValue>,
  include_buf: Vec<ScalarValue>,
  row_buf: Vec<OwnedDatum>,
  local_add_li: Vec<CoveringLocalAdd>,
  local_pos: usize,
  dag_buf: VecDeque<CoveringDagRow>,
  pending_row_li: VecDeque<Vec<OwnedDatum>>,
}

impl CoveringExecState {
  /// Creates execution state for one validated covering projection plan.
  fn new(plan: CoveringScanPlan) -> Self {
    let col_cnt = plan.col_li.len();
    Self {
      plan,
      key_buf: Vec::new(),
      include_buf: Vec::new(),
      row_buf: Vec::with_capacity(col_cnt),
      local_add_li: Vec::new(),
      local_pos: 0,
      dag_buf: VecDeque::new(),
      pending_row_li: VecDeque::new(),
    }
  }

  /// Clears transient buffers for scan re-execution.
  fn reset(&mut self) {
    self.key_buf.clear();
    self.include_buf.clear();
    self.row_buf.clear();
    self.local_add_li.clear();
    self.local_pos = 0;
    self.dag_buf.clear();
    self.pending_row_li.clear();
  }
}

impl<B: KvClient> IndexLookUpExec<B> {
  /// Attaches a covering projection so execution reads index entries without
  /// touching the base table.
  pub fn with_covering(mut self, plan: CoveringScanPlan) -> Self {
    self.covering = Some(Box::new(CoveringExecState::new(plan)));
    self
  }

  /// Whether this executor runs in zero-lookup covering mode.
  #[inline]
  pub const fn is_covering(&self) -> bool {
    self.covering.is_some()
  }

  /// Pulls one covering chunk from either the pushed DAG or local KV scan.
  async fn next_covering_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    if self
      .limit
      .is_some_and(|limit| self.emitted >= limit as usize)
    {
      return Ok(None);
    }
    if let Some(index) = self.index.as_mut() {
      if index.range_is_empty() {
        index.done = true;
      }
      if index.done {
        return Ok(None);
      }
    }
    if self
      .index
      .as_ref()
      .is_some_and(|index| index.copr.is_some())
    {
      self.prepare_covering_local(ctx).await?;
      if self
        .index
        .as_ref()
        .is_some_and(|index| index.can_use_dag())
      {
        return self.next_covering_dag_chunk(ctx).await;
      }
    }
    self.next_covering_local_chunk(ctx).await
  }

  /// Pulls one chunk from local KV index scan without reading the base table.
  async fn next_covering_local_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    loop {
      ctx.checkpoint().await?;
      if let Some(limit) = self.limit
        && self.emitted >= limit as usize
      {
        return Ok(None);
      }
      let Some(index) = &mut self.index else {
        return Ok(None);
      };
      if index.done {
        return Ok(None);
      }
      if !index.stop.is_empty() && index.start >= index.stop {
        index.done = true;
        return Ok(None);
      }
      let page_size = if self.residual.is_none()
        && let Some(limit) = self.limit
      {
        index
          .page_size
          .min((limit as usize).saturating_sub(self.emitted).max(1))
      } else {
        index.page_size
      }
      .min(DEFAULT_CHUNK_ROW_CNT);
      let meta = self.store.meta();
      let pair_li = {
        let mut txn = ctx.race(self.txn.lock()).await?;
        let lim = u32::try_from(page_size).unwrap_or(u32::MAX);
        ctx
          .race(txn.scan_scoped(
            (meta.phys_table_id, meta.scope_id),
            (&index.start, &index.stop),
            lim,
            index.reverse,
          ))
          .await?
          .map_err(Error::from)?
      };
      let Some((last_key, _)) = pair_li.last() else {
        index.done = true;
        return Ok(None);
      };
      let last_key = last_key.clone();
      let Some(cov) = self.covering.as_deref_mut() else {
        return Err(Error::Invalid("missing covering scan state"));
      };
      let mut chunk = if self.out_ty.is_empty() {
        DataChunk::new(Vec::new())
      } else {
        DataChunk::with_lane_capacity(self.out_ty.clone(), pair_li.len())
      };
      let mut row_cnt = 0usize;
      for (key, value) in pair_li {
        index.spec.decode_covering_bytes_into(
          &key,
          &value,
          (&cov.plan.need_key_pos_li, &cov.plan.need_include_pos_li),
          &mut cov.key_buf,
          &mut cov.include_buf,
        )?;
        if !cov.plan.col_li.is_empty() || self.residual.is_some() {
          materialize_covering_row(
            &cov.plan.col_li,
            &cov.key_buf,
            &cov.include_buf,
            &mut cov.row_buf,
          )?;
          if let Some(residual) = &self.residual
            && !residual.matches_in(&cov.row_buf, ctx)?
          {
            continue;
          }
          if !self.out_ty.is_empty() {
            chunk.push_owned_li(&cov.row_buf)?;
          }
        }
        row_cnt = row_cnt.saturating_add(1);
        if let Some(limit) = self.limit
          && self.emitted.saturating_add(row_cnt) >= limit as usize
        {
          break;
        }
      }
      index.advance_page(last_key);
      if row_cnt == 0 {
        continue;
      }
      self.emitted = self.emitted.saturating_add(row_cnt);
      if self.out_ty.is_empty() {
        return Ok(Some(DataChunk::with_row_cnt(Vec::new(), row_cnt)?));
      }
      return Ok(Some(chunk));
    }
  }

  /// Loads uncommitted local index puts and deletes for DAG covering merge.
  async fn prepare_covering_local<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    if self.index.as_ref().is_none_or(|index| index.local_ready) {
      return Ok(());
    }
    let txn = ctx.race(self.txn.lock()).await?;
    let Some(index) = self.index.as_mut() else {
      return Ok(());
    };
    let Some(cov) = self.covering.as_deref_mut() else {
      return Ok(());
    };
    index.local_ready = true;
    index.local_put = false;
    cov.local_add_li.clear();
    cov.local_pos = 0;
    if let Some(overlay) = txn.overlay() {
      let prefix = index.spec.prefix()?;
      let (spec_start, spec_stop) = index.spec.range()?.to_kv_bounds();
      let start = index.origin_start.as_slice().max(spec_start.as_slice());
      let stop = match (index.origin_stop.is_empty(), spec_stop.is_empty()) {
        (true, true) => &[][..],
        (false, true) => index.origin_stop.as_slice(),
        (true, false) => spec_stop.as_slice(),
        (false, false) => index.origin_stop.as_slice().min(spec_stop.as_slice()),
      };
      // Never hand reversed bounds to `BTreeMap::range`; an empty range has no overlay entries.
      if stop.is_empty() || start < stop {
        let end_bound = if stop.is_empty() {
          Bound::Unbounded
        } else {
          Bound::Excluded(stop)
        };
        for (key_buf, stack) in overlay.range::<[u8], _>((Bound::Included(start), end_bound)) {
          let key_bytes = key_buf.as_slice();
          if !key_bytes.starts_with(&prefix) {
            continue;
          }
          let Some(last) = stack.last() else {
            continue;
          };
          match &last.value {
            Some(val) => {
              let handle_key = if index.dedupe {
                let entry = IndexEntry {
                  key: key_bytes.to_vec(),
                  value: val.clone(),
                };
                index.spec.decode(&entry)?.handle.encode_handle()
              } else {
                index.spec.decode_covering_bytes_into(
                  key_bytes,
                  val,
                  (&cov.plan.need_key_pos_li, &cov.plan.need_include_pos_li),
                  &mut cov.key_buf,
                  &mut cov.include_buf,
                )?;
                Vec::new()
              };
              cov.local_add_li.push(CoveringLocalAdd {
                key: key_bytes.to_vec(),
                value: val.clone(),
                handle_key,
              });
              index.local_put = true;
            }
            None => {
              index.local_del_li.insert(key_bytes.to_vec());
            }
          }
        }
        if index.reverse {
          cov.local_add_li.reverse();
        }
      }
    }
    if !cov.local_add_li.is_empty() || !index.local_del_li.is_empty() {
      index.plan = None;
    }
    Ok(())
  }

  /// Pulls one chunk from a pushed `IndexScan` DAG in covering mode.
  async fn next_covering_dag_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    if let Some(index) = self.index.as_mut() {
      if index.range_is_empty() {
        index.done = true;
      }
      if index.done {
        return Ok(None);
      }
    }
    self.prepare_covering_local(ctx).await?;
    ctx.checkpoint().await?;
    if let Some(limit) = self.limit
      && self.emitted >= limit as usize
    {
      return Ok(None);
    }
    if let Some(chunk) = self.drain_covering_pending()? {
      return Ok(Some(chunk));
    }
    let needs_key = self
      .covering
      .as_ref()
      .is_some_and(|cov| !cov.local_add_li.is_empty())
      || self
        .index
        .as_ref()
        .is_some_and(|index| !index.local_del_li.is_empty());
    if !needs_key {
      return self.pull_covering_clean_dag_chunk(ctx).await;
    }
    self.pull_covering_merged_dag_chunk(ctx).await
  }

  /// Drains buffered rows produced when a single DAG page exceeded chunk width.
  fn drain_covering_pending(&mut self) -> Result<Option<DataChunk>> {
    let Some(cov) = self.covering.as_deref_mut() else {
      return Ok(None);
    };
    if cov.pending_row_li.is_empty() {
      return Ok(None);
    }
    let cap = self.limit.map_or(DEFAULT_CHUNK_ROW_CNT, |lim| {
      DEFAULT_CHUNK_ROW_CNT.min((lim as usize).saturating_sub(self.emitted))
    });
    if cap == 0 {
      cov.pending_row_li.clear();
      return Ok(None);
    }
    let take = cov.pending_row_li.len().min(cap);
    if self.out_ty.is_empty() {
      cov.pending_row_li.drain(..take);
      self.emitted = self.emitted.saturating_add(take);
      return Ok(Some(DataChunk::with_row_cnt(Vec::new(), take)?));
    }
    let mut chunk = DataChunk::with_lane_capacity(self.out_ty.clone(), take);
    for _ in 0..take {
      if let Some(row) = cov.pending_row_li.pop_front() {
        chunk.push_owned_li(&row)?;
      }
    }
    self.emitted = self.emitted.saturating_add(take);
    Ok(Some(chunk))
  }

  /// Streams clean-snapshot covering rows directly from `IndexScan` DAG without handles.
  async fn pull_covering_clean_dag_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    let start_ts = {
      let txn = ctx.race(self.txn.lock()).await?;
      txn.stmt_read_ts()
    };
    let table = self.store.meta().clone();
    loop {
      ctx.checkpoint().await?;
      let txn = Rc::clone(&self.txn);
      let batch = {
        let Some(index) = self.index.as_mut() else {
          return Ok(None);
        };
        index
          .pull_raw_dag_batch(&table, &txn, start_ts, false, ctx)
          .await?
      };
      let Some(batch) = batch else {
        return Ok(None);
      };
      if batch.row_cnt() == 0 {
        continue;
      }
      let Some(cov) = self.covering.as_deref_mut() else {
        return Err(Error::Invalid("missing covering scan state"));
      };
      let mut chunk = if self.out_ty.is_empty() {
        DataChunk::new(Vec::new())
      } else {
        DataChunk::with_lane_capacity(
          self.out_ty.clone(),
          batch.row_cnt().min(DEFAULT_CHUNK_ROW_CNT),
        )
      };
      let mut row_cnt = 0usize;
      for row in batch.row_li_iter() {
        if !cov.plan.col_li.is_empty() || self.residual.is_some() {
          materialize_copr_covering_row(&cov.plan.col_li, &row, &mut cov.row_buf)?;
          if let Some(residual) = &self.residual
            && !residual.matches_in(&cov.row_buf, ctx)?
          {
            continue;
          }
        }
        let total = self
          .emitted
          .saturating_add(row_cnt)
          .saturating_add(cov.pending_row_li.len());
        if let Some(limit) = self.limit
          && total >= limit as usize
        {
          break;
        }
        if row_cnt < DEFAULT_CHUNK_ROW_CNT {
          if !self.out_ty.is_empty() {
            chunk.push_owned_li(&cov.row_buf)?;
          }
          row_cnt = row_cnt.saturating_add(1);
        } else {
          cov.pending_row_li.push_back(cov.row_buf.clone());
        }
      }
      if row_cnt == 0 {
        continue;
      }
      self.emitted = self.emitted.saturating_add(row_cnt);
      if self.out_ty.is_empty() {
        return Ok(Some(DataChunk::with_row_cnt(Vec::new(), row_cnt)?));
      }
      return Ok(Some(chunk));
    }
  }

  /// Merges local index overlay writes with `IndexScan` DAG rows without base-table lookup.
  async fn pull_covering_merged_dag_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    let start_ts = {
      let txn = ctx.race(self.txn.lock()).await?;
      txn.stmt_read_ts()
    };
    let table = self.store.meta().clone();
    loop {
      ctx.checkpoint().await?;
      let txn = Rc::clone(&self.txn);
      let need_pull = self
        .covering
        .as_ref()
        .is_some_and(|cov| cov.dag_buf.is_empty())
        && self.index.as_ref().is_some_and(|index| !index.dag_done);
      if need_pull {
        let batch = {
          let Some(index) = self.index.as_mut() else {
            return Ok(None);
          };
          index
            .pull_raw_dag_batch(&table, &txn, start_ts, true, ctx)
            .await?
        };
        let Some(index) = self.index.as_mut() else {
          return Ok(None);
        };
        let Some(cov) = self.covering.as_deref_mut() else {
          return Err(Error::Invalid("missing covering scan state"));
        };
        match batch {
          Some(batch) => {
            for row in batch.row_li_iter() {
              let Some(handle) = index.row_handle(&row)? else {
                continue;
              };
              let key = index.row_index_key(&row, &handle)?;
              let handle_key = if index.dedupe {
                handle.encode_handle()
              } else {
                Vec::new()
              };
              materialize_copr_covering_row(&cov.plan.col_li, &row, &mut cov.row_buf)?;
              cov.dag_buf.push_back(CoveringDagRow {
                key,
                handle_key,
                row_val: cov.row_buf.clone(),
              });
            }
          }
          None => index.dag_done = true,
        }
      }
      let Some(index) = self.index.as_mut() else {
        return Ok(None);
      };
      let Some(cov) = self.covering.as_deref_mut() else {
        return Err(Error::Invalid("missing covering scan state"));
      };
      let mut chunk = if self.out_ty.is_empty() {
        DataChunk::new(Vec::new())
      } else {
        DataChunk::with_lane_capacity(
          self.out_ty.clone(),
          index.page_size.min(DEFAULT_CHUNK_ROW_CNT),
        )
      };
      let mut row_cnt = 0usize;
      let cap = self.limit.map_or(DEFAULT_CHUNK_ROW_CNT, |lim| {
        DEFAULT_CHUNK_ROW_CNT.min((lim as usize).saturating_sub(self.emitted))
      });
      while row_cnt < cap {
        if cov.dag_buf.is_empty() && !index.dag_done {
          break;
        }
        let (take_local, same_key) = match (
          cov.local_add_li.get(cov.local_pos),
          cov.dag_buf.front().map(|row| row.key.as_slice()),
        ) {
          (Some(local), Some(dag_key)) => {
            let local_key = local.key.as_slice();
            let ordered = if index.reverse {
              local_key >= dag_key
            } else {
              local_key <= dag_key
            };
            (ordered, local_key == dag_key)
          }
          (Some(_), None) => (cov.dag_buf.is_empty() && index.dag_done, false),
          (None, _) => (false, false),
        };
        if take_local {
          if same_key {
            cov.dag_buf.pop_front();
          }
          let Some(local) = cov.local_add_li.get(cov.local_pos) else {
            break;
          };
          cov.local_pos = cov.local_pos.saturating_add(1);
          if index.dedupe && !index.seen.insert(local.handle_key.clone()) {
            continue;
          }
          index.spec.decode_covering_bytes_into(
            &local.key,
            &local.value,
            (&cov.plan.need_key_pos_li, &cov.plan.need_include_pos_li),
            &mut cov.key_buf,
            &mut cov.include_buf,
          )?;
          materialize_covering_row(
            &cov.plan.col_li,
            &cov.key_buf,
            &cov.include_buf,
            &mut cov.row_buf,
          )?;
          if let Some(residual) = &self.residual
            && !residual.matches_in(&cov.row_buf, ctx)?
          {
            continue;
          }
          if !self.out_ty.is_empty() {
            chunk.push_owned_li(&cov.row_buf)?;
          }
          row_cnt = row_cnt.saturating_add(1);
          continue;
        }
        let Some(dag_row) = cov.dag_buf.pop_front() else {
          if index.dag_done {
            break;
          }
          continue;
        };
        if index.local_del_li.contains(&dag_row.key) {
          continue;
        }
        if index.dedupe && !index.seen.insert(dag_row.handle_key) {
          continue;
        }
        if let Some(residual) = &self.residual
          && !residual.matches_in(&dag_row.row_val, ctx)?
        {
          continue;
        }
        if !self.out_ty.is_empty() {
          chunk.push_owned_li(&dag_row.row_val)?;
        }
        row_cnt = row_cnt.saturating_add(1);
      }
      if row_cnt > 0 {
        self.emitted = self.emitted.saturating_add(row_cnt);
        if self.out_ty.is_empty() {
          return Ok(Some(DataChunk::with_row_cnt(Vec::new(), row_cnt)?));
        }
        return Ok(Some(chunk));
      }
      if index.dag_done && cov.local_pos >= cov.local_add_li.len() {
        return Ok(None);
      }
    }
  }
}
