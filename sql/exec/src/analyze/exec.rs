use anydb_base::{
  MetaUsageCtx, MetaUsageDelta, SPLITMIX_GAMMA, TimeoutBudget, now_instant, splitmix64,
};
use ordkey::next_key;

/// Maximum rows one bounded storage page pulls while sampling.
const ANALYZE_SCAN_PAGE_ROW: u32 = 4096;

/// Share of the operator budget one sampling page may retain.
const ANALYZE_PAGE_SHARE: usize = 4;

/// Bytes one reservoir slot header costs beyond its value bytes.
const SAMPLE_SLOT_BYTE: usize = size_of::<Vec<u8>>();

/// Byte split of the operator budget between one storage page and the sample.
struct SampleBudget {
  /// Bytes one decoded storage page may retain.
  page_byte: usize,
  /// Bytes the retained sample may occupy.
  sample_byte: usize,
}

impl SampleBudget {
  /// Splits one operator budget into a page share and a sample share.
  fn new(work_mem: usize) -> Self {
    let page_byte = (work_mem / ANALYZE_PAGE_SHARE).max(1);
    Self {
      page_byte,
      sample_byte: work_mem.saturating_sub(page_byte).max(1),
    }
  }
}

/// Bytes one raw scan page occupies before it is decoded.
fn raw_page_byte(pair_li: &[(Vec<u8>, Vec<u8>)]) -> usize {
  pair_li
    .iter()
    .map(|(key, raw)| key.len().saturating_add(raw.len()))
    .fold(0usize, usize::saturating_add)
}

/// Byte-bounded page walk over one analyze scan range.
///
/// A page stops as soon as its byte budget is full, which can happen long
/// before the row limit, so the walk resumes from the continuation flag of the
/// store instead of the number of returned rows.
struct SampleScan {
  phys_table_id: i64,
  cur_begin: Vec<u8>,
  end: Vec<u8>,
  page_byte: usize,
  fetch_cap: u32,
  keyspace_id: Option<KeyspaceId>,
  done: bool,
}

impl SampleScan {
  /// Starts a walk over `[begin, end)` bounded by `page_byte` per page.
  fn new(phys_table_id: i64, begin: Vec<u8>, end: Vec<u8>, page_byte: usize) -> Self {
    Self {
      phys_table_id,
      cur_begin: begin,
      end,
      page_byte,
      fetch_cap: 1,
      keyspace_id: None,
      done: false,
    }
  }

  /// Pulls the next page, or `None` once the range is exhausted.
  ///
  /// The row limit doubles while the widest row of the previous page still fits
  /// the page budget. A narrow leading page therefore cannot drag a full page
  /// of wide rows into memory, and a single oversized row never pins the walk
  /// to one row at a time.
  async fn next_page<B, D, P>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
    txn: &SqlTxnHandle<B>,
  ) -> Result<Option<Vec<(Vec<u8>, Vec<u8>)>>>
  where
    B: KvStore,
    D: SqlDialect,
    P: SysViewHostSpi,
  {
    if self.done {
      return Ok(None);
    }
    if !self.end.is_empty() && self.cur_begin >= self.end {
      self.done = true;
      return Ok(None);
    }
    let range = [(self.cur_begin.clone(), self.end.clone())];
    let page_li = {
      let mut lease = txn.lease().map_err(Error::from)?;
      self.keyspace_id = Some(lease.keyspace_id());
      ctx
        .race(lease.scan_scoped_multi_page(
          self.phys_table_id,
          &range,
          self.fetch_cap,
          self.page_byte,
        ))
        .await?
        .map_err(Error::from)?
    };
    let Some((pair_li, has_more)) = page_li.into_iter().next() else {
      self.done = true;
      return Ok(None);
    };
    let Some((last, _)) = pair_li.last() else {
      self.done = true;
      return Ok(None);
    };
    let next = next_key(last);
    let widest = pair_li
      .iter()
      .map(|(key, raw)| key.len().saturating_add(raw.len()))
      .max()
      .unwrap_or(1)
      .max(1);
    let fit = u32::try_from((self.page_byte / widest).max(1)).unwrap_or(ANALYZE_SCAN_PAGE_ROW);
    self.fetch_cap = self
      .fetch_cap
      .saturating_mul(2)
      .min(fit)
      .clamp(1, ANALYZE_SCAN_PAGE_ROW);
    if !has_more {
      self.done = true;
      return Ok(Some(pair_li));
    }
    self.cur_begin = next;
    Ok(Some(pair_li))
  }
}

/// One half-open logical key range.
type KeyPair = (Vec<u8>, Vec<u8>);

/// `SYS_STATS` pseudo column holding the table-level summary.
pub const TABLE_STAT_COL: i64 = -1;

/// Number of most-common values retained per column or index.
const MCV_CNT: usize = 8;

// Keep scalar keys inline without paying for an index scratch buffer per distinct value.
type SampleKey = smallvec::SmallVec<[u8; 16]>;

/// Executor for one `ANALYZE` request.
pub struct AnalyzeExec<B: KvStore> {
  store: Box<TableStore>,
  txn: SqlTxnHandle<B>,
  plan: AnalyzePlan,
  meta_usage: MetaUsageCtx,
  last_resp: Option<AnalyzeResp>,
}

impl<B: KvStore> AnalyzeExec<B> {
  /// Creates the local analyze operator.
  pub fn new(store: TableStore, txn: SqlTxnHandle<B>, plan: AnalyzePlan) -> Self {
    Self {
      store: Box::new(store),
      txn,
      plan,
      meta_usage: MetaUsageCtx::new(),
      last_resp: None,
    }
  }

  /// Sets the local metadata context collecting published statistics deltas.
  #[must_use]
  pub fn with_meta_usage(mut self, meta_usage: MetaUsageCtx) -> Self {
    self.meta_usage = meta_usage;
    self
  }

  /// Borrows the local metadata context receiving published statistics deltas.
  #[inline]
  pub fn meta_usage(&self) -> &MetaUsageCtx {
    &self.meta_usage
  }

  /// Statistics published by the last pull, if any.
  pub fn last_resp(&self) -> Option<&AnalyzeResp> {
    self.last_resp.as_ref()
  }

  /// Clears the cached response.
  pub fn reset(&mut self) {
    self.last_resp = None;
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    if self.last_resp.is_some() {
      return Ok(None);
    }
    ctx.checkpoint().await?;
    let resp = if let Some(index_id) = self.plan.index_id {
      self.sample_index(ctx, index_id).await?
    } else {
      self.sample_columns(ctx).await?
    };
    self.persist(&resp, ctx).await?;
    self.last_resp = Some(resp);
    Ok(None)
  }

  fn column_kinds(&self) -> Result<Vec<SqlType>> {
    self
      .plan
      .column_id_li
      .iter()
      .map(|id| {
        self
          .store
          .meta()
          .column(*id)
          .map(|col| col.pg_type)
          .ok_or(Error::Analyze("unknown sampled column"))
      })
      .collect()
  }

  async fn peek_last_key<D, P>(
    &self,
    ctx: &mut ExecContext<D, P, B>,
    begin: &[u8],
    end: &[u8],
  ) -> Result<Option<Vec<u8>>>
  where
    D: SqlDialect,
    P: SysViewHostSpi,
  {
    let pair_li = {
      let mut lease = self.txn.lease().map_err(Error::from)?;
      ctx
        .race(lease.scan_scoped(self.store.meta().phys_table_id, (begin, end), 1, true))
        .await?
        .map_err(Error::from)?
    };
    Ok(pair_li.into_iter().next().map(|(k, _)| k))
  }

  async fn scan_jump_page<D, P>(
    &self,
    ctx: &mut ExecContext<D, P, B>,
    win_start: Vec<u8>,
    win_end: Vec<u8>,
    row_cap: u32,
    page_byte: usize,
  ) -> Result<(Vec<(Vec<u8>, Vec<u8>)>, bool)>
  where
    D: SqlDialect,
    P: SysViewHostSpi,
  {
    let range = [(win_start, win_end)];
    let page_li = {
      let mut lease = self.txn.lease().map_err(Error::from)?;
      ctx
        .race(lease.scan_scoped_multi_page(
          self.store.meta().phys_table_id,
          &range,
          row_cap,
          page_byte,
        ))
        .await?
        .map_err(Error::from)?
    };
    Ok(page_li.into_iter().next().unwrap_or((Vec::new(), false)))
  }

  async fn sample_columns<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<AnalyzeResp> {
    let kind_li = self.column_kinds()?;
    let mut sample_cap = self.plan.sample_size.get() as usize;
    let budget = SampleBudget::new(effective_work_mem(ctx.work_mem, ctx));
    let (begin, end) = self.store.row_span(None, None);
    let mut scan = SampleScan::new(
      self.store.meta().phys_table_id,
      begin,
      end.clone(),
      budget.page_byte,
    );
    // Only the analyzed projection of a sampled row is retained, so a wide
    // column outside the plan cannot inflate the sample.
    let mut reservoir: Vec<Vec<OwnedDatum>> = Vec::new();
    let mut sample_byte = 0usize;
    // Charge the sample to the query memory quota so one analyze pass reports
    // its peak and every exit path releases what it charged.
    let mut sample_reserved = ctx.reserve_mem(0)?;
    let mut seen = 0_u64;
    let mut first_key: Option<Vec<u8>> = None;
    let full_scan_cap = (u64::try_from(sample_cap)
      .unwrap_or(u64::MAX)
      .saturating_mul(16))
    .max(ANALYZE_FULL_SCAN_MIN);
    let mut rng = SampleRng::new(self.plan.table_id, None);
    while let Some(pair_li) = scan.next_page(ctx, &self.txn).await? {
      ctx.checkpoint().await?;
      let page_reserved = ctx.reserve_mem(raw_page_byte(&pair_li))?;
      if first_key.is_none()
        && let Some((k, _)) = pair_li.first()
      {
        first_key = Some(k.clone());
      }
      for (key, raw) in pair_li {
        ctx.tick(seen as usize)?;
        // The slot is drawn before decoding so an unselected row is never
        // materialized.
        let Some(slot) =
          reservoir_slot_weighted(reservoir.len(), sample_cap, 1, &mut seen, &mut rng)
        else {
          continue;
        };
        let Some(keyspace_id) = scan.keyspace_id else {
          return Err(Error::Analyze("missing keyspace id for analyze sample"));
        };
        let aad = RowKeyAad::new(keyspace_id, &key);
        let row = self
          .store
          .decode_projected(&raw, &self.plan.column_id_li, aad)
          .map_err(Error::from)?;
        let row_byte = row_work_mem_byte(&row);
        if slot == reservoir.len() {
          sample_byte = sample_byte.saturating_add(row_byte);
          reservoir.push(row);
        } else {
          let released = row_work_mem_byte(&reservoir[slot]);
          sample_byte = sample_byte
            .saturating_sub(released)
            .saturating_add(row_byte);
          reservoir[slot] = row;
        }
        shrink_reservoir(
          &mut reservoir,
          &mut sample_byte,
          &mut sample_cap,
          budget.sample_byte,
          |row| row_work_mem_byte(row),
        )?;
        sample_reserved
          .resize(sample_byte)
          .map_err(|_| Error::WorkMemExceeded)?;
      }
      drop(page_reserved);
      if !scan.done && seen >= full_scan_cap {
        break;
      }
    }
    let mut table_row_cnt = seen;
    if !scan.done
      && let Some(last_key) = self.peek_last_key(ctx, &scan.cur_begin, &end).await?
      && last_key >= scan.cur_begin
    {
      let prefix = common_prefix_len(first_key.as_deref().unwrap_or(&scan.cur_begin), &last_key);
      let windows = build_jump_windows(&scan.cur_begin, &last_key, &end, ANALYZE_JUMP_WINDOW_CNT);
      let win_row_cap = u32::try_from((sample_cap / ANALYZE_JUMP_WINDOW_CNT).max(8))
        .unwrap_or(8)
        .clamp(1, ANALYZE_SCAN_PAGE_ROW);
      let prefix_span = first_key
        .as_deref()
        .map_or(0.0, |fk| key_span_f64(prefix, fk, &scan.cur_begin));
      let rem_span = key_span_f64(prefix, &scan.cur_begin, &last_key).max(1.0);
      let mut rem_fetched = 0_u64;
      let mut covered_span = 0.0_f64;
      let mut tail_seen = seen;
      for (win_start, win_end) in windows {
        ctx.checkpoint().await?;
        let (pair_li, has_more) = self
          .scan_jump_page(
            ctx,
            win_start.clone(),
            win_end.clone(),
            win_row_cap,
            budget.page_byte,
          )
          .await?;
        if pair_li.is_empty() {
          covered_span += key_span_f64(prefix, &win_start, &win_end);
          continue;
        }
        let page_reserved = ctx.reserve_mem(raw_page_byte(&pair_li))?;
        let win_total = key_span_f64(prefix, &win_start, &win_end);
        let weight = if has_more {
          let win_last = pair_li
            .last()
            .map_or(win_start.as_slice(), |(k, _)| k.as_slice());
          let cov = key_span_f64(prefix, &win_start, win_last).max(1.0);
          covered_span += cov;
          ((win_total.max(cov) / cov).round() as u64).max(1)
        } else {
          covered_span += win_total;
          1
        };
        rem_fetched = rem_fetched.saturating_add(pair_li.len() as u64);
        for (key, raw) in pair_li {
          ctx.tick(tail_seen as usize)?;
          let Some(slot) = reservoir_slot_weighted(
            reservoir.len(),
            sample_cap,
            weight,
            &mut tail_seen,
            &mut rng,
          ) else {
            continue;
          };
          let Some(keyspace_id) = scan.keyspace_id else {
            return Err(Error::Analyze("missing keyspace id for analyze sample"));
          };
          let aad = RowKeyAad::new(keyspace_id, &key);
          let row = self
            .store
            .decode_projected(&raw, &self.plan.column_id_li, aad)
            .map_err(Error::from)?;
          let row_byte = row_work_mem_byte(&row);
          if slot == reservoir.len() {
            sample_byte = sample_byte.saturating_add(row_byte);
            reservoir.push(row);
          } else {
            let released = row_work_mem_byte(&reservoir[slot]);
            sample_byte = sample_byte
              .saturating_sub(released)
              .saturating_add(row_byte);
            reservoir[slot] = row;
          }
          shrink_reservoir(
            &mut reservoir,
            &mut sample_byte,
            &mut sample_cap,
            budget.sample_byte,
            |row| row_work_mem_byte(row),
          )?;
          sample_reserved
            .resize(sample_byte)
            .map_err(|_| Error::WorkMemExceeded)?;
        }
        drop(page_reserved);
      }
      let est_rem = if covered_span > 0.0 && rem_fetched > 0 {
        ((rem_fetched as f64) * (rem_span / covered_span)).round() as u64
      } else if prefix_span > 0.0 {
        ((seen as f64) * (rem_span / prefix_span)).round() as u64
      } else {
        rem_fetched
      };
      table_row_cnt = seen.saturating_add(est_rem.max(rem_fetched));
    }
    let mut acc_li: Vec<_> = (0..self.plan.column_id_li.len())
      .map(|_| ColStatAcc::new())
      .collect();
    let sample_row_cnt = reservoir.len() as u64;
    let mut scratch = Vec::new();
    for row in &reservoir {
      for ((acc, datum), &kind) in acc_li.iter_mut().zip(row).zip(&kind_li) {
        match datum {
          OwnedDatum::Null => acc.push(None, None),
          OwnedDatum::TimeTz(..)
          | OwnedDatum::Interval(_)
          | OwnedDatum::Array(_)
          | OwnedDatum::TsVector(_)
          | OwnedDatum::TsQuery(_) => {
            // Non-indexable types have no equality probe key. Count their stored values.
            scratch.clear();
            encode_v2_col(datum, &mut scratch)?;
            acc.sketch.insert(hash64(&scratch));
          }
          _ => {
            let key = frequency_key(datum.as_datum(), kind)?;
            let key = if key.spilled() {
              SampleKey::from_vec(key.into_vec())
            } else {
              SampleKey::from_slice(&key)
            };
            acc.push(Some(key), histogram_value(datum.as_datum()));
          }
        }
      }
    }
    Ok(self.finish(
      table_row_cnt,
      sample_row_cnt,
      kind_li,
      acc_li,
      SampleKey::into_vec,
    ))
  }

  async fn sample_index<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    ctx: &mut ExecContext<D, P, B>,
    index_id: i64,
  ) -> Result<AnalyzeResp> {
    let (begin, end) = self.analyze_prefix(index_id)?;
    let kind_li = self.column_kinds()?;
    let mut sample_cap = self.plan.sample_size.get() as usize;
    let budget = SampleBudget::new(effective_work_mem(ctx.work_mem, ctx));
    let mut scan = SampleScan::new(
      self.store.meta().phys_table_id,
      begin.clone(),
      end.clone(),
      budget.page_byte,
    );
    let mut reservoir: Vec<Vec<u8>> = Vec::new();
    let mut sample_byte = 0usize;
    // Charge the sample to the query memory quota so one analyze pass reports
    // its peak and every exit path releases what it charged.
    let mut sample_reserved = ctx.reserve_mem(0)?;
    let mut seen = 0_u64;
    let mut first_key: Option<Vec<u8>> = None;
    let full_scan_cap = (u64::try_from(sample_cap)
      .unwrap_or(u64::MAX)
      .saturating_mul(16))
    .max(ANALYZE_FULL_SCAN_MIN);
    let mut rng = SampleRng::new(self.plan.table_id, Some(index_id));
    let item_bytes = |k: &Vec<u8>| SAMPLE_SLOT_BYTE.saturating_add(k.len());
    while let Some(pair_li) = scan.next_page(ctx, &self.txn).await? {
      ctx.checkpoint().await?;
      let page_reserved = ctx.reserve_mem(raw_page_byte(&pair_li))?;
      if first_key.is_none()
        && let Some((k, _)) = pair_li.first()
      {
        first_key = Some(k.clone());
      }
      for (key, _) in pair_li {
        ctx.tick(seen as usize)?;
        let Some(slot) =
          reservoir_slot_weighted(reservoir.len(), sample_cap, 1, &mut seen, &mut rng)
        else {
          continue;
        };
        let key_byte = item_bytes(&key);
        if slot == reservoir.len() {
          sample_byte = sample_byte.saturating_add(key_byte);
          reservoir.push(key);
        } else {
          let released = item_bytes(&reservoir[slot]);
          sample_byte = sample_byte
            .saturating_sub(released)
            .saturating_add(key_byte);
          reservoir[slot] = key;
        }
        shrink_reservoir(
          &mut reservoir,
          &mut sample_byte,
          &mut sample_cap,
          budget.sample_byte,
          item_bytes,
        )?;
        sample_reserved
          .resize(sample_byte)
          .map_err(|_| Error::WorkMemExceeded)?;
      }
      drop(page_reserved);
      if !scan.done && seen >= full_scan_cap {
        break;
      }
    }
    let mut table_row_cnt = seen;
    if !scan.done
      && let Some(last_key) = self.peek_last_key(ctx, &scan.cur_begin, &end).await?
      && last_key >= scan.cur_begin
    {
      let prefix = common_prefix_len(first_key.as_deref().unwrap_or(&scan.cur_begin), &last_key);
      let windows = build_jump_windows(&scan.cur_begin, &last_key, &end, ANALYZE_JUMP_WINDOW_CNT);
      let win_row_cap = u32::try_from((sample_cap / ANALYZE_JUMP_WINDOW_CNT).max(8))
        .unwrap_or(8)
        .clamp(1, ANALYZE_SCAN_PAGE_ROW);
      let prefix_span = first_key
        .as_deref()
        .map_or(0.0, |fk| key_span_f64(prefix, fk, &scan.cur_begin));
      let rem_span = key_span_f64(prefix, &scan.cur_begin, &last_key).max(1.0);
      let mut rem_fetched = 0_u64;
      let mut covered_span = 0.0_f64;
      let mut tail_seen = seen;
      for (win_start, win_end) in windows {
        ctx.checkpoint().await?;
        let (pair_li, has_more) = self
          .scan_jump_page(
            ctx,
            win_start.clone(),
            win_end.clone(),
            win_row_cap,
            budget.page_byte,
          )
          .await?;
        if pair_li.is_empty() {
          covered_span += key_span_f64(prefix, &win_start, &win_end);
          continue;
        }
        let page_reserved = ctx.reserve_mem(raw_page_byte(&pair_li))?;
        let win_total = key_span_f64(prefix, &win_start, &win_end);
        let weight = if has_more {
          let win_last = pair_li
            .last()
            .map_or(win_start.as_slice(), |(k, _)| k.as_slice());
          let cov = key_span_f64(prefix, &win_start, win_last).max(1.0);
          covered_span += cov;
          ((win_total.max(cov) / cov).round() as u64).max(1)
        } else {
          covered_span += win_total;
          1
        };
        rem_fetched = rem_fetched.saturating_add(pair_li.len() as u64);
        for (key, _) in pair_li {
          ctx.tick(tail_seen as usize)?;
          let Some(slot) = reservoir_slot_weighted(
            reservoir.len(),
            sample_cap,
            weight,
            &mut tail_seen,
            &mut rng,
          ) else {
            continue;
          };
          let key_byte = item_bytes(&key);
          if slot == reservoir.len() {
            sample_byte = sample_byte.saturating_add(key_byte);
            reservoir.push(key);
          } else {
            let released = item_bytes(&reservoir[slot]);
            sample_byte = sample_byte
              .saturating_sub(released)
              .saturating_add(key_byte);
            reservoir[slot] = key;
          }
          shrink_reservoir(
            &mut reservoir,
            &mut sample_byte,
            &mut sample_cap,
            budget.sample_byte,
            item_bytes,
          )?;
          sample_reserved
            .resize(sample_byte)
            .map_err(|_| Error::WorkMemExceeded)?;
        }
        drop(page_reserved);
      }
      let est_rem = if covered_span > 0.0 && rem_fetched > 0 {
        ((rem_fetched as f64) * (rem_span / covered_span)).round() as u64
      } else if prefix_span > 0.0 {
        ((seen as f64) * (rem_span / prefix_span)).round() as u64
      } else {
        rem_fetched
      };
      table_row_cnt = seen.saturating_add(est_rem.max(rem_fetched));
    }
    let mut acc_li: Vec<_> = self
      .plan
      .column_id_li
      .iter()
      .map(|_| ColStatAcc::new())
      .collect();
    let sample_row_cnt = reservoir.len() as u64;
    for key in &reservoir {
      let mut body = key
        .strip_prefix(begin.as_slice())
        .ok_or(Error::Analyze("wrong index prefix"))?;
      // Borrow exactly one comparable datum at a time. Ignore the row handle tail.
      for (acc, &kind) in acc_li.iter_mut().zip(&kind_li) {
        if kind != SqlType::Bpchar && body.first() == Some(&BYTEA_TAG) {
          // Validate the encoded span without unpacking a temporary byte string.
          let len = key_datum_len(body).map_err(|_| Error::Analyze("invalid index key bytes"))?;
          let (key, tail) = body.split_at(len);
          body = tail;
          acc.push(Some(Cow::Borrowed(key)), None);
          continue;
        }
        let raw = body;
        let datum = decode_key(&mut body).map_err(|_| Error::Analyze("invalid index key datum"))?;
        let key = match &datum {
          KeyDatum::Null => None,
          KeyDatum::Bytea(bytes) if kind == SqlType::Bpchar => {
            let text =
              str::from_utf8(bytes).map_err(|_| Error::Analyze("invalid bpchar index key"))?;
            Some(Cow::Owned(
              frequency_key(Datum::Text(text), kind)?.into_vec(),
            ))
          }
          _ => Some(Cow::Borrowed(&raw[..raw.len() - body.len()])),
        };
        acc.push(key, key_datum_f64(datum));
      }
    }
    Ok(self.finish(
      table_row_cnt,
      sample_row_cnt,
      kind_li,
      acc_li,
      Cow::into_owned,
    ))
  }

  fn finish<K: AsRef<[u8]> + Hash + Ord>(
    &self,
    table_row_cnt: u64,
    sample_row_cnt: u64,
    kind_li: Vec<SqlType>,
    acc_li: Vec<ColStatAcc<K>>,
    into_key: impl Fn(K) -> Vec<u8>,
  ) -> AnalyzeResp {
    let column_li = self
      .plan
      .column_id_li
      .iter()
      .zip(kind_li)
      .zip(acc_li)
      .map(|((col, kind), acc)| {
        acc.finish(
          i64::from(col.get()),
          kind,
          sample_row_cnt,
          self.plan.bucket_cnt,
          &into_key,
        )
      })
      .collect();
    AnalyzeResp {
      table_id: self.plan.table_id,
      row_cnt: table_row_cnt,
      column_li,
    }
  }

  /// Prefix one analyze scan reads.
  fn analyze_prefix(&self, index_id: i64) -> Result<KeyPair> {
    let meta = self.store.meta();
    let index = meta
      .index_li
      .iter()
      .find(|index| i64::try_from(index.index_id.get()).ok() == Some(index_id))
      .ok_or(Error::Analyze(
        "analyzed index is missing from the table metadata",
      ))?;
    let spec = IndexSpec::from_meta(meta.org_id, meta.phys_table_id, index, None, None)?;
    let cols = &self.plan.column_id_li;
    if cols.len() > spec.key_column_cnt()
      || (spec.expr.is_none() && !spec.key_col_li.starts_with(cols))
    {
      return Err(Error::Analyze(
        "analyze columns do not match the index prefix",
      ));
    }
    let begin = spec.prefix()?;
    let end = prefix_end(&begin).ok_or(Error::Analyze("index prefix has no successor"))?;
    Ok((begin, end))
  }

  async fn persist<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    resp: &AnalyzeResp,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    let org_id = self.store.meta().org_id;
    let db_id = self.store.meta().db_id;
    let table_key = stats_key(org_id, db_id, resp.table_id, TABLE_STAT_COL);
    // Keep cross-partition candidates on `last_resp` while persisting at most
    // `MCV_CNT` byte-bounded entries per column into `SYS_STATS`.
    let mut persisted_cols = resp.column_li.clone();
    for col in &mut persisted_cols {
      retain_frequent_bounded(&mut col.mcv_li, MCV_CNT);
    }
    ctx.checkpoint().await?;
    let mut txn = self.txn.lease().map_err(Error::from)?;
    let table_value = try_encode_sample(resp.table_id, resp.row_cnt, &persisted_cols)?;
    let table_old = txn.get(&table_key).await.map_err(Error::from)?;
    let table_delta = stats_meta_delta(&table_key, table_old.as_deref(), &table_value);
    txn.put(&table_key, &table_value).map_err(Error::from)?;
    self.meta_usage.record(org_id, db_id, table_delta);
    for col in &persisted_cols {
      let key = stats_key(org_id, db_id, resp.table_id, col.column_id);
      let value = try_encode_sample(resp.table_id, resp.row_cnt, slice::from_ref(col))?;
      let old = txn.get(&key).await.map_err(Error::from)?;
      let delta = stats_meta_delta(&key, old.as_deref(), &value);
      txn.put(&key, &value).map_err(Error::from)?;
      self.meta_usage.record(org_id, db_id, delta);
    }
    Ok(())
  }
}
