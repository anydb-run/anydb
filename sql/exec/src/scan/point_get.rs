impl<B: KvClient> PointGetExec<B> {
  /// Creates a point lookup.
  pub fn new(
    store: TableStore,
    txn: Rc<Mutex<SqlTxn<B>>>,
    handle_li: Vec<Handle>,
    projection: Vec<ColId>,
    out_ty: Vec<SqlType>,
  ) -> Self {
    Self {
      store,
      txn,
      handle_li,
      projection,
      out_ty,
      sys_col_li: Vec::new(),
      residual: None,
      lock: None,
      done: false,
    }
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
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    if self.done {
      return Ok(None);
    }
    ctx.checkpoint().await?;
    self.done = true;
    if let Some((strength, policy)) = self.lock {
      let key_li: Vec<Vec<u8>> = self
        .handle_li
        .iter()
        .map(|handle| self.store.row_key(handle))
        .collect();
      let mut txn = ctx.race(self.txn.lock()).await?;
      let is_rc = txn.isolation().is_read_committed();
      if policy == LockWait::SkipLocked || is_rc {
        let meta = self.store.meta();
        let phys_table_id = meta.phys_table_id;
        let scope_id = meta.scope_id;
        if txn.isolation().is_serializable() {
          ctx
            .race(txn.track_epoch(phys_table_id, scope_id))
            .await?
            .map_err(Error::Store)?;
        }
        let decode_spec = LockedDecodeSpec {
          store: &self.store,
          projection: &self.projection,
          sys_col_li: &self.sys_col_li,
          residual: self.residual.as_ref(),
        };
        // One batched lock-and-fetch serves every key: `SKIP LOCKED` still
        // yields `None` for a held key and the serializable read set only keeps
        // the keys actually acquired.
        let raw_li = ctx
          .race(txn.batch_get_for_update(&key_li, strength, policy))
          .await?
          .map_err(Error::Store)?;
        let mut chunk = DataChunk::with_lane_capacity(self.out_ty.clone(), self.handle_li.len());
        let mut row_cnt = 0usize;
        for (idx, raw) in raw_li.into_iter().enumerate() {
          let Some(raw) = raw else {
            continue;
          };
          // `ctid` is one-based on both the locked and unlocked paths.
          if let Some(row) = decode_and_filter_row(
            &decode_spec,
            &raw,
            u64::try_from(idx.saturating_add(1)).unwrap_or(u64::MAX),
            ctx,
          )? {
            chunk.push_owned_li(&row)?;
            row_cnt = row_cnt.saturating_add(1);
          }
        }
        return if row_cnt == 0 { Ok(None) } else { Ok(Some(chunk)) };
      }
      ctx
        .race(txn.lock_key_li(&key_li, strength, policy))
        .await?
        .map_err(Error::Store)?;
    }
    let meta = self.store.meta();
    let oid = meta.pg_oid;
    let phys_table_id = meta.phys_table_id;
    let scope_id = meta.scope_id;
    let value_li = {
      let mut txn = ctx.race(self.txn.lock()).await?;
      if txn.isolation().is_serializable() {
        ctx
          .race(txn.track_epoch(phys_table_id, scope_id))
          .await?
          .map_err(Error::Store)?;
      }
      let key_li: Vec<Vec<u8>> = self
        .handle_li
        .iter()
        .map(|handle| self.store.row_key(handle))
        .collect();
      let raw_li = ctx
        .race(txn.batch_get(&key_li))
        .await?
        .map_err(Error::Store)?;
      let mut row_li = Vec::with_capacity(raw_li.len());
      for raw in raw_li {
        row_li.push(match raw {
          Some(raw) => Some(
            self
              .store
              .decode_projected_with_xmin(&raw, &self.projection)
              .map_err(Error::Store)?,
          ),
          None => None,
        });
      }
      row_li
    };
    let mut chunk = DataChunk::with_lane_capacity(self.out_ty.clone(), value_li.len());
    let mut row_cnt = 0usize;
    for (idx, (mut row, xmin)) in value_li.into_iter().flatten().enumerate() {
      append_sys_col(
        &mut row,
        &self.sys_col_li,
        oid,
        u64::try_from(idx + 1).unwrap_or(u64::MAX),
        xmin,
      );
      if let Some(residual) = &self.residual
        && !residual.matches_in(&row, ctx)?
      {
        continue;
      }
      chunk.push_owned_li(&row)?;
      row_cnt = row_cnt.saturating_add(1);
    }
    if row_cnt == 0 {
      return Ok(None);
    }
    Ok(Some(chunk))
  }
}

fn append_sys_col(
  row: &mut Vec<OwnedDatum>,
  sys_col_li: &[SystemColumn],
  oid: u32,
  row_no: u64,
  xmin: Option<u32>,
) {
  for sys in sys_col_li {
    row.push(match sys {
      SystemColumn::TableOid => OwnedDatum::Oid(oid),
      // A missing row header reports xid 0 instead of fabricating one from the
      // reader timestamp.
      SystemColumn::Xmin => OwnedDatum::Uint4(xmin.unwrap_or(0)),
      SystemColumn::Xmax | SystemColumn::Cmin | SystemColumn::Cmax => OwnedDatum::Uint4(0),
      SystemColumn::Ctid => OwnedDatum::Text(format!("(0,{row_no})").into()),
    });
  }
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
  /// One row per storage region.
  Regions,
  /// Per-row Bernoulli sampling at the given rate.
  Bernoulli(f64),
  /// Whole-region sampling at the given rate.
  System(f64),
}

/// `TABLESAMPLE` executor.
///
/// TiKV 9 has no `TypeTableSample` DAG operator, so the executor splits the
/// table range on cached region boundaries. `REGIONS()` reads one row per
/// region; `BERNOULLI` filters individual rows and `SYSTEM` selects whole
/// regions deterministically from their start key.
pub struct TableSampleExec<B: KvClient = TiKvClient> {
  store: Box<TableStore>,
  txn: Rc<Mutex<SqlTxn<B>>>,
  method: SampleMethod,
  projection: Vec<ColId>,
  out_ty: Vec<SqlType>,
  residual: Option<Predicate>,
  range_li: Vec<KeyPair>,
  range_index: usize,
  page_start: Vec<u8>,
  cached_region: bool,
  initialized: bool,
}
