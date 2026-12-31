use anydb_base::{SqlArray, SqlInterval};
use anydb_index::ScalarValue;
use anydb_plan::ir::{CoveringColSpec, CoveringScanPlan, CoveringSource};
use bigdecimal::BigDecimal;

include!("covering_codec.rs");

/// Scratch state for zero-lookup covering index scans.
struct CoveringExecState {
  plan: CoveringScanPlan,
  key_buf: Vec<ScalarValue>,
  include_buf: Vec<ScalarValue>,
  row_buf: Vec<OwnedDatum>,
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
    }
  }

  /// Clears transient buffers for scan re-execution.
  fn reset(&mut self) {
    self.key_buf.clear();
    self.include_buf.clear();
    self.row_buf.clear();
  }
}

impl<B: KvStore> IndexLookUpExec<B> {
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

  /// Physical output order of the streaming index side.
  ///
  /// Covering, two-stage lookup and concurrent batch refill all keep the index
  /// order; only an expression index, whose key is not modelled by the shared
  /// column order contract, and a materialized handle list expose none.
  pub fn scan_order(&self) -> Option<ScanOrder> {
    let index = self.index.as_ref()?;
    index_scan_order(self.store.meta(), &index.meta, index.reverse)
  }

  /// Pulls one chunk from local KV index scan without reading the base table.
  async fn next_covering_chunk<D: SqlDialect, P: SysViewHostSpi>(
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
      if index.range_is_empty() {
        index.done = true;
      }
      if index.done {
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
        ctx.checkpoint().await?;
        let mut txn = self.txn.lease().map_err(Error::from)?;
        let lim = u32::try_from(page_size).map_err(|_| Error::ChunkOverflow)?;
        ctx.record_scan_request();
        ctx
          .race(txn.scan_scoped(
            meta.phys_table_id,
            (&index.start, &index.stop),
            lim,
            index.reverse,
          ))
          .await?
          .map_err(Error::from)?
      };
      if pair_li.is_empty() {
        index.done = true;
        return Ok(None);
      }
      let pair_len = pair_li.len();
      let last_idx = pair_len - 1;
      let budget = self.work_mem.min(ctx.work_mem).max(1);
      let Some(cov) = self.covering.as_deref_mut() else {
        return Err(Error::Invalid("missing covering scan state"));
      };
      let mut last_key = None;
      let mut chunk: Option<DataChunk> = None;
      let mut row_cnt = 0usize;
      for (idx, (key, value)) in pair_li.into_iter().enumerate() {
        let is_last = idx == last_idx;
        let (key, value) = if index.dedupe {
          let entry = IndexEntry { key, value };
          let decoded = index.spec.decode(&entry)?;
          if !index.record_seen(decoded.handle, budget)? {
            if is_last {
              last_key = Some(entry.key);
            }
            continue;
          }
          (entry.key, entry.value)
        } else {
          (key, value)
        };
        index.spec.decode_covering_bytes_into(
          &key,
          &value,
          (&cov.plan.need_key_pos_li, &cov.plan.need_include_pos_li),
          &mut cov.key_buf,
          &mut cov.include_buf,
        )?;
        if is_last {
          last_key = Some(key);
        }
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
            let target = chunk.get_or_insert_with(|| {
              DataChunk::with_lane_capacity(self.out_ty.clone(), pair_len - idx)
            });
            target.push_owned_li(&cov.row_buf)?;
          }
        }
        row_cnt = row_cnt.saturating_add(1);
        if let Some(limit) = self.limit
          && self.emitted.saturating_add(row_cnt) >= limit as usize
        {
          break;
        }
      }
      if let Some(last_key) = last_key {
        index.advance_page(last_key);
      } else {
        index.done = true;
      }
      if row_cnt == 0 {
        continue;
      }
      self.emitted = self.emitted.saturating_add(row_cnt);
      if self.out_ty.is_empty() {
        return Ok(Some(DataChunk::with_row_cnt(Vec::new(), row_cnt)?));
      }
      let Some(chunk) = chunk else {
        return Ok(Some(DataChunk::new(self.out_ty.clone())));
      };
      return Ok(Some(chunk));
    }
  }
}
