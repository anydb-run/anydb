use std::time::Instant;

use anydb_base::{MetaUsageCtx, MetaUsageDelta, TimeoutBudget};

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
  txn: Rc<Mutex<SqlTxn<B>>>,
  plan: AnalyzePlan,
  meta_usage: MetaUsageCtx,
  last_resp: Option<AnalyzeResp>,
}

impl<B: KvStore> AnalyzeExec<B> {
  /// Creates the local analyze operator.
  pub fn new(store: TableStore, txn: Rc<Mutex<SqlTxn<B>>>, plan: AnalyzePlan) -> Self {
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
    let limit = self.plan.sample_size.get();
    let (keyspace_id, pair_li) = {
      let mut txn = ctx.race(self.txn.lock()).await?;
      let keyspace_id = txn.keyspace_id();
      let pair_li = ctx
        .race(
          self
            .store
            .scan_raw_dir(&mut txn, (None, None), limit, false),
        )
        .await?
        .map_err(Error::from)?;
      (keyspace_id, pair_li)
    };
    let mut acc_li: Vec<_> = (0..self.plan.column_id_li.len())
      .map(|_| ColStatAcc::new())
      .collect();
    let row_cnt = pair_li.len() as u64;
    let mut scratch = Vec::new();
    for (key, raw) in &pair_li {
      let aad = RowKeyAad::new(keyspace_id, key);
      let row = self
        .store
        .decode_projected(raw, &self.plan.column_id_li, aad)
        .map_err(Error::from)?;
      for ((acc, datum), &kind) in acc_li.iter_mut().zip(&row).zip(&kind_li) {
        match datum {
          OwnedDatum::Null => acc.push(None, None),
          OwnedDatum::TimeTz(..) | OwnedDatum::Interval(_) | OwnedDatum::Array(_) => {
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
    let limit = self.plan.sample_size.get();
    let phys_table_id = self.store.meta().phys_table_id;
    let pair_li = {
      let mut txn = ctx.race(self.txn.lock()).await?;
      ctx
        .race(txn.scan_scoped(phys_table_id, (&begin, &end), limit, false))
        .await?
        .map_err(Error::from)?
    };
    let mut acc_li: Vec<_> = self
      .plan
      .column_id_li
      .iter()
      .map(|_| ColStatAcc::new())
      .collect();
    let row_cnt = pair_li.len() as u64;
    for (key, _) in &pair_li {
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
    let mut txn = ctx.race(self.txn.lock()).await?;
    let table_value = encode_sample(resp.table_id, resp.row_cnt, &resp.column_li);
    let table_old = txn.get(&table_key).await.map_err(Error::from)?;
    let table_delta = stats_meta_delta(&table_key, table_old.as_deref(), &table_value);
    txn.put(&table_key, &table_value).map_err(Error::from)?;
    self.meta_usage.record(org_id, db_id, table_delta);
    for col in &resp.column_li {
      let key = stats_key(org_id, db_id, resp.table_id, col.column_id);
      let value = encode_sample(resp.table_id, resp.row_cnt, slice::from_ref(col));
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
  let now = Instant::now();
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
