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

/// Deterministic SplitMix64 PRNG for unbiased Algorithm R reservoir sampling.
struct SampleRng(u64);

impl SampleRng {
  fn new(table_id: i64, index_id: Option<i64>) -> Self {
    let mut seed =
      (table_id as u64) ^ (index_id.unwrap_or(-1) as u64).rotate_left(17) ^ SPLITMIX_GAMMA;
    if seed == 0 {
      seed = 0x517c_c1b7_2722_0a95;
    }
    Self(seed)
  }

  fn next_u64(&mut self) -> u64 {
    let state = self.0;
    self.0 = state.wrapping_add(SPLITMIX_GAMMA);
    splitmix64(state)
  }

  fn next_below(&mut self, bound: u64) -> usize {
    if bound <= 1 {
      return 0;
    }
    let limit = u64::MAX - (u64::MAX % bound);
    loop {
      let raw = self.next_u64();
      if raw < limit {
        return (raw % bound) as usize;
      }
    }
  }
}

/// Picks the reservoir slot of one scanned row (Algorithm R).
///
/// The draw depends only on the number of rows already seen, never on the row
/// width, so widening a column outside the sample cannot change which rows are
/// chosen. Callers decode a row only after it is selected.
fn reservoir_slot(len: usize, cap: usize, seen: &mut u64, rng: &mut SampleRng) -> Option<usize> {
  let slot = if len < cap {
    Some(len)
  } else {
    let slot = rng.next_below(seen.saturating_add(1));
    (slot < cap).then_some(slot)
  };
  *seen = seen.saturating_add(1);
  slot
}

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

  async fn sample_columns<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<AnalyzeResp> {
    let kind_li = self.column_kinds()?;
    let sample_cap = self.plan.sample_size.get() as usize;
    let budget = SampleBudget::new(effective_work_mem(ctx.work_mem, ctx));
    let (begin, end) = self.store.row_span(None, None);
    let mut scan = SampleScan::new(
      self.store.meta().phys_table_id,
      begin,
      end,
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
    let mut rng = SampleRng::new(self.plan.table_id, None);
    while let Some(pair_li) = scan.next_page(ctx, &self.txn).await? {
      ctx.checkpoint().await?;
      let page_reserved = ctx.reserve_mem(raw_page_byte(&pair_li))?;
      for (key, raw) in pair_li {
        ctx.tick(seen as usize)?;
        // The slot is drawn before decoding so an unselected row is never
        // materialized.
        let Some(slot) = reservoir_slot(reservoir.len(), sample_cap, &mut seen, &mut rng) else {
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
        let released = reservoir
          .get(slot)
          .map(|prev| row_work_mem_byte(prev))
          .unwrap_or(0);
        let used_byte = sample_byte
          .saturating_sub(released)
          .saturating_add(row_work_mem_byte(&row));
        if used_byte > budget.sample_byte {
          return Err(Error::WorkMemExceeded);
        }
        sample_reserved
          .resize(used_byte)
          .map_err(|_| Error::WorkMemExceeded)?;
        sample_byte = used_byte;
        if slot == reservoir.len() {
          reservoir.push(row);
        } else {
          reservoir[slot] = row;
        }
      }
      drop(page_reserved);
    }
    let mut acc_li: Vec<_> = (0..self.plan.column_id_li.len())
      .map(|_| ColStatAcc::new())
      .collect();
    let row_cnt = reservoir.len() as u64;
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
    Ok(self.finish(row_cnt, kind_li, acc_li, SampleKey::into_vec))
  }

  async fn sample_index<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    ctx: &mut ExecContext<D, P, B>,
    index_id: i64,
  ) -> Result<AnalyzeResp> {
    let (begin, end) = self.analyze_prefix(index_id)?;
    let kind_li = self.column_kinds()?;
    let sample_cap = self.plan.sample_size.get() as usize;
    let budget = SampleBudget::new(effective_work_mem(ctx.work_mem, ctx));
    let mut scan = SampleScan::new(
      self.store.meta().phys_table_id,
      begin.clone(),
      end,
      budget.page_byte,
    );
    let mut reservoir: Vec<Vec<u8>> = Vec::new();
    let mut sample_byte = 0usize;
    // Charge the sample to the query memory quota so one analyze pass reports
    // its peak and every exit path releases what it charged.
    let mut sample_reserved = ctx.reserve_mem(0)?;
    let mut seen = 0_u64;
    let mut rng = SampleRng::new(self.plan.table_id, Some(index_id));
    while let Some(pair_li) = scan.next_page(ctx, &self.txn).await? {
      ctx.checkpoint().await?;
      let page_reserved = ctx.reserve_mem(raw_page_byte(&pair_li))?;
      for (key, _) in pair_li {
        ctx.tick(seen as usize)?;
        let Some(slot) = reservoir_slot(reservoir.len(), sample_cap, &mut seen, &mut rng) else {
          continue;
        };
        let released = reservoir
          .get(slot)
          .map_or(0, |prev| SAMPLE_SLOT_BYTE.saturating_add(prev.len()));
        let used_byte = sample_byte
          .saturating_sub(released)
          .saturating_add(SAMPLE_SLOT_BYTE.saturating_add(key.len()));
        if used_byte > budget.sample_byte {
          return Err(Error::WorkMemExceeded);
        }
        sample_reserved
          .resize(used_byte)
          .map_err(|_| Error::WorkMemExceeded)?;
        sample_byte = used_byte;
        if slot == reservoir.len() {
          reservoir.push(key);
        } else {
          reservoir[slot] = key;
        }
      }
      drop(page_reserved);
    }
    let mut acc_li: Vec<_> = self
      .plan
      .column_id_li
      .iter()
      .map(|_| ColStatAcc::new())
      .collect();
    let row_cnt = reservoir.len() as u64;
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
    Ok(self.finish(row_cnt, kind_li, acc_li, Cow::into_owned))
  }

  fn finish<K: AsRef<[u8]> + Hash + Ord>(
    &self,
    row_cnt: u64,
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
          row_cnt,
          self.plan.bucket_cnt,
          &into_key,
        )
      })
      .collect();
    AnalyzeResp {
      table_id: self.plan.table_id,
      row_cnt,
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

fn stats_meta_delta(key: &[u8], old: Option<&[u8]>, value: &[u8]) -> MetaUsageDelta {
  let byte_delta = match old {
    Some(raw) => value.len() as i64 - raw.len() as i64,
    None => (key.len() + value.len()) as i64,
  };
  MetaUsageDelta::new(byte_delta, 0, 0, 0)
}

impl<B: KvStore> ExecutorMeta for AnalyzeExec<B> {
  fn name(&self) -> &'static str {
    "Analyze"
  }
  fn out_ty(&self) -> &[SqlType] {
    &[]
  }
}

/// Builds the `SYS_STATS` key of one table or column.
///
/// The layout mirrors every other catalog row: `b't' || table_id || b"_r"`
/// followed by big-endian org, database, table and column
/// identifiers. [`TABLE_STAT_COL`] encodes the table-level summary as
/// `u64::MAX` because column identifiers never reach that value.
pub fn stats_table_prefix(org_id: OrgId, db_id: DatabaseId, table_id: i64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_STATS, 4 * size_of::<u64>());
  out.extend_from_slice(&org_id.get().to_be_bytes());
  out.extend_from_slice(&db_id.get().to_be_bytes());
  out.extend_from_slice(&table_id.to_be_bytes());
  out
}

pub fn stats_key(org_id: OrgId, db_id: DatabaseId, table_id: i64, column_id: i64) -> Vec<u8> {
  let mut out = stats_table_prefix(org_id, db_id, table_id);
  out.extend_from_slice(&column_id.to_be_bytes());
  out
}

/// Deletes every `SYS_STATS` row whose key starts with one physical table's prefix.
pub async fn delete_stats_table<B: KvStore>(
  catalog: &anydb_catalog::Catalog<B>,
  org_id: OrgId,
  db_id: DatabaseId,
  table_id: i64,
  budget: TimeoutBudget,
) -> Result<()> {
  let now = now_instant();
  budget.check(now).map_err(Error::from)?;
  let begin = stats_table_prefix(org_id, db_id, table_id);
  let Some(end) = prefix_end(&begin) else {
    return Err(Error::Analyze("SYS_STATS table prefix has no successor"));
  };
  let fence = catalog.backend().shard_fence(&begin)?;
  let deadline = budget.effective_deadline_ms(now)?;
  catalog
    .backend()
    .delete_range(&[fence], &begin, &end, deadline)
    .await?;
  Ok(())
}
