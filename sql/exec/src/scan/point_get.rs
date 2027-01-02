use anydb_store::ReadShape;
use anydb_tuple::RowKeyAad;

/// Direct point or batch point lookup with residual filtering and row locks.
pub struct PointGetExec<B: KvStore> {
  store: TableStore,
  txn: SqlTxnHandle<B>,
  handle_li: Vec<Handle>,
  projection: Vec<ColId>,
  out_ty: SharedColTy,
  sys_col_li: Vec<SystemColumn>,
  residual: Option<Predicate>,
  lock: Option<(LockStrength, LockWait)>,
  shape: ReadShape,
  done: bool,
  /// Decoded rows waiting for a bounded pull.
  pending_row_li: Vec<DataRow>,
  /// Next row of the pending buffer.
  cursor: usize,
  /// Whether the single lookup already ran.
  fetched: bool,
}

impl<B: KvStore> PointGetExec<B> {
  /// Creates a point lookup.
  pub fn new(
    store: TableStore,
    txn: SqlTxnHandle<B>,
    handle_li: Vec<Handle>,
    projection: Vec<ColId>,
    out_ty: Vec<SqlType>,
  ) -> Self {
    Self {
      store,
      txn,
      handle_li,
      projection,
      out_ty: SharedColTy::from_vec(out_ty),
      sys_col_li: Vec::new(),
      residual: None,
      lock: None,
      shape: ReadShape::Point,
      done: false,
      pending_row_li: Vec::new(),
      cursor: 0,
      fetched: false,
    }
  }

  /// Declares whether the probed handles come from a primary-key equality or
  /// from a predicate (secondary index / full-text candidate list).
  ///
  /// A primary-key probe only depends on the row keys it reads, so it skips
  /// the predicate epoch. A candidate list is a predicate read: its rows can be
  /// inserted or removed concurrently, and it carries no bounded key range, so
  /// the whole scope epoch must stay tracked.
  pub fn with_read_shape(mut self, shape: ReadShape) -> Self {
    self.shape = shape;
    self
  }

  /// Appends implicit PostgreSQL system columns after the user projection.
  pub fn with_sys_col_li(mut self, sys_col_li: Vec<SystemColumn>) -> Self {
    self.sys_col_li = sys_col_li;
    self
  }

  /// Attaches a residual selection that must still be applied locally.
  pub fn with_residual(mut self, residual: Predicate) -> Self {
    self.residual = Some(residual);
    self
  }

  /// Requests `FOR UPDATE` / `FOR SHARE` style pessimistic locks.
  pub fn with_lock(mut self, strength: LockStrength, policy: LockWait) -> Self {
    self.lock = Some((strength, policy));
    self
  }

  /// Re-runs the lookup on the next pull.
  pub fn reset(&mut self) {
    self.done = false;
    self.pending_row_li.clear();
    self.cursor = 0;
    self.fetched = false;
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    if self.done {
      return Ok(None);
    }
    ctx.checkpoint().await?;
    if !self.fetched {
      self.fetched = true;
      self.fetch(ctx).await?;
    }
    if let Some(row_li) = take_row_slice(&mut self.pending_row_li, &mut self.cursor) {
      return Ok(Some(DataChunk::from_owned_row_li_shared(
        &self.out_ty,
        row_li,
      )?));
    }
    self.done = true;
    Ok(None)
  }

  /// Runs the single lookup and decodes every matching row into the pending
  /// buffer; pulls then drain it in [`DEFAULT_CHUNK_ROW_CNT`] batches.
  async fn fetch<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    if let Some((strength, policy)) = self.lock {
      ctx.checkpoint().await?;
      let mut txn = self.txn.lease().map_err(Error::from)?;
      let meta = self.store.meta();
      let phys_table_id = meta.phys_table_id;
      // The pessimistic lock on every probed row already excludes a phantom of
      // that primary key, and `get_for_update` / `batch_get_for_update` record
      // the keys actually acquired in the serializable read set. Declaring the
      // point shape keeps the predicate epoch out of the locking path entirely.
      ctx
        .race(txn.track_read(self.shape, phys_table_id))
        .await?
        .map_err(Error::from)?;
      let decode_spec = LockedDecodeSpec {
        store: &self.store,
        projection: &self.projection,
        sys_col_li: &self.sys_col_li,
        residual: self.residual.as_ref(),
      };
      // Locking and reading share one round trip at every isolation level:
      // `SKIP LOCKED` yields `None` for a held key and the serializable read
      // set only keeps the keys actually acquired.
      let keyspace_id = txn.keyspace_id();
      if let [handle] = self.handle_li.as_slice() {
        let key = self.store.row_key(handle);
        ctx.record_scan_request();
        let Some(raw) = ctx
          .race(txn.get_for_update(&key, strength, policy))
          .await?
          .map_err(Error::from)?
        else {
          return Ok(());
        };
        let aad = RowKeyAad::new(keyspace_id, &key);
        if let Some(row) = decode_and_filter_row(&decode_spec, &raw, aad, 1, &[], ctx)? {
          self.pending_row_li.push(row);
        }
        return Ok(());
      }
      let key_li: Vec<Vec<u8>> = self
        .handle_li
        .iter()
        .map(|handle| self.store.row_key(handle))
        .collect();
      if !key_li.is_empty() {
        ctx.record_scan_request();
      }
      let raw_li = ctx
        .race(txn.batch_get_for_update(&key_li, strength, policy))
        .await?
        .map_err(Error::from)?;
      for (idx, (key, raw)) in key_li.iter().zip(raw_li).enumerate() {
        let Some(raw) = raw else {
          continue;
        };
        let aad = RowKeyAad::new(keyspace_id, key);
        // `ctid` is one-based on both the locked and unlocked paths.
        if let Some(row) = decode_and_filter_row(
          &decode_spec,
          &raw,
          aad,
          u64::try_from(idx.saturating_add(1)).map_err(|_| Error::ChunkOverflow)?,
          &[],
          ctx,
        )? {
          self.pending_row_li.push(row);
        }
      }
      return Ok(());
    }
    let meta = self.store.meta();
    let oid = meta.pg_oid;
    let phys_table_id = meta.phys_table_id;
    if let [handle] = self.handle_li.as_slice() {
      let row_opt = {
        ctx.checkpoint().await?;
        let mut txn = self.txn.lease().map_err(Error::from)?;
        ctx
          .race(txn.track_read(self.shape, phys_table_id))
          .await?
          .map_err(Error::from)?;
        if self.sys_col_li.contains(&SystemColumn::Xmin) {
          let key = self.store.row_key(handle);
          let keyspace_id = txn.keyspace_id();
          ctx.record_scan_request();
          let raw = ctx.race(txn.get(&key)).await?.map_err(Error::from)?;
          match raw {
            Some(raw) => {
              let (mut row, xmin) = self
                .store
                .decode_projected_with_xmin(
                  &raw,
                  &self.projection,
                  RowKeyAad::new(keyspace_id, &key),
                )
                .map_err(Error::from)?;
              append_sys_col(&mut row, &self.sys_col_li, oid, 1, xmin);
              Some(row)
            }
            None => None,
          }
        } else {
          ctx.record_scan_request();
          let mut row_opt = ctx
            .race(
              self
                .store
                .get_projected_row(&mut txn, handle, &self.projection),
            )
            .await?
            .map_err(Error::from)?;
          if let Some(row) = row_opt.as_mut()
            && !self.sys_col_li.is_empty()
          {
            append_sys_col(row, &self.sys_col_li, oid, 1, 0);
          }
          row_opt
        }
      };
      if let Some(row) = row_opt {
        if let Some(residual) = &self.residual {
          let keep = eval_row_async(ctx, |ctx| residual.matches_in(&row, ctx)).await?;
          if !keep {
            return Ok(());
          }
        }
        self.pending_row_li.push(row);
      }
      return Ok(());
    }
    let value_li = {
      ctx.checkpoint().await?;
      let mut txn = self.txn.lease().map_err(Error::from)?;
      // A pure primary-key equality probe only depends on the row keys
      // `batch_get` puts in the serializable read set; commit locks and
      // re-validates exactly those keys, so tracking the table epoch would add
      // one coordination read per bucket and one prewrite lock per bucket for
      // no extra protection.
      ctx
        .race(txn.track_read(self.shape, phys_table_id))
        .await?
        .map_err(Error::from)?;
      let key_li: Vec<Vec<u8>> = self
        .handle_li
        .iter()
        .map(|handle| self.store.row_key(handle))
        .collect();
      let keyspace_id = txn.keyspace_id();
      if !key_li.is_empty() {
        ctx.record_scan_request();
      }
      let raw_li = ctx
        .race(txn.batch_get(&key_li))
        .await?
        .map_err(Error::from)?;
      let mut row_li = Vec::with_capacity(raw_li.len());
      for (key, raw) in key_li.iter().zip(raw_li) {
        row_li.push(match raw {
          Some(raw) => Some(
            self
              .store
              .decode_projected_with_xmin(&raw, &self.projection, RowKeyAad::new(keyspace_id, key))
              .map_err(Error::from)?,
          ),
          None => None,
        });
      }
      row_li
    };
    for (idx, (mut row, xmin)) in value_li.into_iter().flatten().enumerate() {
      append_sys_col(
        &mut row,
        &self.sys_col_li,
        oid,
        u64::try_from(idx + 1).map_err(|_| Error::ChunkOverflow)?,
        xmin,
      );
      if let Some(residual) = &self.residual {
        let keep = eval_row_async(ctx, |ctx| residual.matches_in(&row, ctx)).await?;
        if !keep {
          continue;
        }
      }
      self.pending_row_li.push(row);
    }
    Ok(())
  }
}

/// Values used to materialize implicit PostgreSQL system columns.
#[derive(Debug, Clone, Copy)]
pub(crate) struct SysColVal {
  pub(crate) table_oid: u32,
  pub(crate) row_no: u64,
  pub(crate) xmin: Option<u64>,
  pub(crate) xmax: u64,
}

impl SysColVal {
  /// Builds system-column values for a scanned row.
  #[inline]
  pub(crate) const fn scan(table_oid: u32, row_no: u64, xmin: u64) -> Self {
    Self {
      table_oid,
      row_no,
      xmin: Some(xmin),
      xmax: 0,
    }
  }

  /// Materializes one implicit PostgreSQL system column datum.
  #[inline]
  pub(crate) fn datum(self, sys: SystemColumn) -> OwnedDatum {
    match sys {
      SystemColumn::TableOid => OwnedDatum::Oid(self.table_oid),
      SystemColumn::Xmin => self
        .xmin
        .map_or(OwnedDatum::Null, |xmin| OwnedDatum::Uint4(xmin as u32)),
      SystemColumn::Xmax => OwnedDatum::Uint4(self.xmax as u32),
      SystemColumn::Cmin | SystemColumn::Cmax => OwnedDatum::Uint4(0),
      SystemColumn::Ctid => OwnedDatum::Text(ctid_text(self.row_no)),
    }
  }
}

/// Appends implicit PostgreSQL system columns, or fills `NULL` when `val` is `None`.
pub(crate) fn append_sys_col_opt(
  row: &mut Vec<OwnedDatum>,
  sys_col_li: &[SystemColumn],
  val: Option<SysColVal>,
) {
  let Some(val) = val else {
    row.resize(row.len().saturating_add(sys_col_li.len()), OwnedDatum::Null);
    return;
  };
  row.reserve(sys_col_li.len());
  for &sys in sys_col_li {
    row.push(val.datum(sys));
  }
}

pub(crate) fn append_sys_col(
  row: &mut Vec<OwnedDatum>,
  sys_col_li: &[SystemColumn],
  oid: u32,
  row_no: u64,
  xmin: u64,
) {
  append_sys_col_opt(row, sys_col_li, Some(SysColVal::scan(oid, row_no, xmin)));
}

/// Projects stored columns in `projection` order without cloning when possible.
pub(crate) fn project_row_owned(
  value_li: Vec<(ColId, OwnedDatum)>,
  projection: &[ColId],
) -> DataRow {
  if value_li.len() == projection.len()
    && value_li
      .iter()
      .map(|(id, _)| *id)
      .eq(projection.iter().copied())
  {
    return value_li.into_iter().map(|(_, value)| value).collect();
  }
  let mut out = Vec::with_capacity(projection.len());
  for col in projection {
    let found = value_li
      .iter()
      .find(|(id, _)| id == col)
      .map_or(OwnedDatum::Null, |(_, value)| value.clone());
    out.push(found);
  }
  out
}

/// Projects stored columns in `projection` order.
///
/// `TableStore` returns decoded values in projection order, so the common
/// positional case is one linear pass; the lookup fallback only runs for a
/// caller that mixed in extra columns.
pub fn project_row(value_li: &[(ColId, OwnedDatum)], projection: &[ColId]) -> DataRow {
  if value_li.len() == projection.len() && value_li.iter().map(|(id, _)| id).eq(projection.iter()) {
    return value_li.iter().map(|(_, value)| value.clone()).collect();
  }
  let mut out = Vec::with_capacity(projection.len());
  for col in projection {
    let value = value_li
      .iter()
      .find(|(id, _)| id == col)
      .map_or(OwnedDatum::Null, |(_, value)| value.clone());
    out.push(value);
  }
  out
}

/// Sampling mode of [`TableSampleExec`].
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum SampleMethod {
  /// One row per sampled physical key range.
  Ranges,
  /// Per-row Bernoulli sampling at the given rate.
  Bernoulli(f64),
  /// Whole-range sampling at the given rate; a rejected range issues no scan.
  System(f64),
}

/// `TABLESAMPLE` executor.
///
/// `TABLESAMPLE` pages through the physical key ranges of each table store.
/// `BERNOULLI` filters individual rows by key, `SYSTEM` hashes the start of a
/// whole range and skips rejected ranges without scanning them, and the
/// `REGIONS()` clause reads one row per range.
pub struct TableSampleExec<B: KvStore> {
  store_li: Vec<TableStore>,
  store_idx: usize,
  parent_meta: Option<TableMeta>,
  txn: SqlTxnHandle<B>,
  method: SampleMethod,
  projection: Vec<ColId>,
  out_ty: SharedColTy,
  sys_col_li: Vec<SystemColumn>,
  residual: Option<Predicate>,
  seed: u64,
  /// Physical key ranges of the current store.
  range_li: Vec<KeyPair>,
  /// Caller-injected physical key ranges; empty means one whole-store range.
  inject_range_li: Vec<KeyPair>,
  range_index: usize,
  page_start: Vec<u8>,
  initialized: bool,
  store_ready: bool,
  /// Effective projection of every partition child, keyed by logical table id.
  proj_cache: HashMap<TableId, Rc<[ColId]>>,
}

/// Table-scan pieces moved into a [`TableSampleExec`] during compilation.
pub(crate) struct TableSamplePart<B: KvStore> {
  pub(crate) store_li: Vec<TableStore>,
  pub(crate) parent_meta: Option<TableMeta>,
  pub(crate) txn: SqlTxnHandle<B>,
  pub(crate) projection: Vec<ColId>,
  pub(crate) out_ty: SharedColTy,
  pub(crate) sys_col_li: Vec<SystemColumn>,
  /// Physical key ranges injected by the leaf that built the scan.
  pub(crate) range_li: Vec<KeyPair>,
}
