impl PointGetExec {
  /// Creates a point lookup.
  pub fn new(
    store: TableStore,
    txn: Rc<Mutex<SqlTxn>>,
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

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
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
          start_ts: txn.start_ts(),
        };
        let mut row_li = Vec::with_capacity(self.handle_li.len());
        for (idx, key) in key_li.iter().enumerate() {
          let Some(raw) = ctx
            .race(txn.get_for_update(key, strength, policy))
            .await?
            .map_err(Error::Store)?
          else {
            continue;
          };
          if let Some(row) = decode_and_filter_row(&decode_spec, &raw, idx, ctx)? {
            row_li.push(row);
          }
        }
        return if row_li.is_empty() {
          Ok(None)
        } else {
          Ok(Some(DataChunk::from_row_li(self.out_ty.clone(), row_li)?))
        };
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
    let (value_li, start_ts) = {
      let mut txn = ctx.race(self.txn.lock()).await?;
      if txn.isolation().is_serializable() {
        ctx
          .race(txn.track_epoch(phys_table_id, scope_id))
          .await?
          .map_err(Error::Store)?;
      }
      let ts = txn.start_ts();
      let row_li = if let [single] = self.handle_li.as_slice() {
        let single_opt = ctx
          .race(
            self
              .store
              .get_projected_row(&mut txn, single, &self.projection),
          )
          .await?
          .map_err(Error::Store)?;
        single_opt.map_or_else(Vec::new, |row| vec![Some(row)])
      } else {
        ctx
          .race(
            self
              .store
              .batch_get_projected_row_li(&mut txn, &self.handle_li, &self.projection),
          )
          .await?
          .map_err(Error::Store)?
      };
      (row_li, ts)
    };
    let mut row_li = Vec::with_capacity(value_li.len());
    for (idx, mut row) in value_li.into_iter().flatten().enumerate() {
      append_sys_col(&mut row, &self.sys_col_li, oid, start_ts, idx);
      if let Some(residual) = &self.residual
        && !residual.matches_in(&row, ctx)?
      {
        continue;
      }
      row_li.push(row);
    }
    if row_li.is_empty() {
      return Ok(None);
    }
    Ok(Some(DataChunk::from_row_li(self.out_ty.clone(), row_li)?))
  }
}

fn append_sys_col(
  row: &mut Vec<OwnedDatum>,
  sys_col_li: &[SystemColumn],
  oid: u32,
  start_ts: u64,
  row_idx: usize,
) {
  for sys in sys_col_li {
    row.push(match sys {
      SystemColumn::TableOid => OwnedDatum::Oid(oid),
      SystemColumn::Xmin => OwnedDatum::Int8(i64::try_from(start_ts).unwrap_or(i64::MAX)),
      SystemColumn::Ctid => OwnedDatum::Text(format!("(0,{})", row_idx + 1).into()),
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

/// Extracts active declared primary-key column identifiers from `meta`.
pub fn pk_col_li(meta: &TableMeta) -> Option<&[ColId]> {
  meta
    .constraint_li
    .iter()
    .find(|constraint| constraint.kind == ConstraintKind::PrimaryKey)
    .map(|constraint| constraint.col_li.as_slice())
    .filter(|col_li| {
      !col_li.is_empty()
        && col_li
          .iter()
          .all(|cid| meta.column(*cid).is_some_and(|col| !col.dropped))
    })
}

/// Converts any integer [`OwnedDatum`] into signed 64-bit integer when exact.
pub fn datum_to_i64(val: &OwnedDatum) -> Option<i64> {
  match val {
    OwnedDatum::Int1(v) => Some(i64::from(*v)),
    OwnedDatum::Int2(v) => Some(i64::from(*v)),
    OwnedDatum::Int4(v) => Some(i64::from(*v)),
    OwnedDatum::Int8(v) => Some(*v),
    OwnedDatum::Uint1(v) => Some(i64::from(*v)),
    OwnedDatum::Uint2(v) => Some(i64::from(*v)),
    OwnedDatum::Uint4(v) => Some(i64::from(*v)),
    OwnedDatum::Uint8(v) => i64::try_from(*v).ok(),
    _ => None,
  }
}

/// Sentinel tag appended when a memcomparable common handle is eight bytes,
/// so it can never be mistaken for an `IntHandle`.
const COMMON_HANDLE_SENTINEL: u8 = 0xff;

/// Encodes one primary-key value into the canonical storage [`Handle`].
///
/// Every executor funnels primary keys through this helper so an inserted or
/// copied row is always addressable by point lookups and lookup joins.
/// Integer-like values keep TiKV's native `IntHandle`; every other value uses
/// its memcomparable encoding, with an eight-byte collision guard.
pub fn pk_handle_of_value(value: &OwnedDatum, col_ty: SqlType) -> Result<Handle> {
  if value.is_null() {
    return Err(Error::Invalid("row has no primary key"));
  }
  if let Some(num) = datum_to_i64(value) {
    return Ok(Handle::Int(num));
  }
  let mut buf = IndexKeyBuf::with_capacity(16);
  encode_pk_col_bytes(value, col_ty, &mut buf)
    .ok_or(Error::Invalid("unsupported primary key type"))?;
  if buf.len() == size_of::<i64>() {
    buf.push(COMMON_HANDLE_SENTINEL);
  }
  Ok(Handle::Common(buf.into_vec()))
}

/// Encodes one column value into memcomparable key bytes matching `col_ty`.
pub fn encode_pk_col_bytes(val: &OwnedDatum, col_ty: SqlType, out: &mut IndexKeyBuf) -> Option<()> {
  if val.is_null() {
    return encode_key_col_into(Datum::Null, out).ok();
  }
  let raw_datum = val.as_datum();
  let coerced = match col_ty {
    SqlType::Bool => match datum_to_i64(val) {
      Some(v) => Datum::Bool(v != 0),
      None => raw_datum,
    },
    SqlType::Float4
    | SqlType::Float8
    | SqlType::BinaryFloat
    | SqlType::BinaryDouble => match raw_datum {
      Datum::Float4(v) => Datum::Float8(f64::from(v)),
      Datum::Int1(v) => Datum::Float8(f64::from(v)),
      Datum::Int2(v) => Datum::Float8(f64::from(v)),
      Datum::Int4(v) => Datum::Float8(f64::from(v)),
      Datum::Int8(v) => Datum::Float8(v as f64),
      _ => raw_datum,
    },
    SqlType::Uint1
    | SqlType::Uint2
    | SqlType::Uint4
    | SqlType::Uint8
    | SqlType::Oid
    | SqlType::Set64
    | SqlType::Xid
    | SqlType::Cid => match datum_to_i64(val) {
      Some(v) if v >= 0 => Datum::Uint8(v as u64),
      _ => raw_datum,
    },
    SqlType::Date => match raw_datum {
      Datum::Int4(v) => Datum::Date(v),
      _ => raw_datum,
    },
    _ => raw_datum,
  };
  if encode_key_col_into(coerced, out).is_ok() {
    return Some(());
  }
  let text = datum_text(val);
  encode_key_col_into(Datum::Bytea(text.as_bytes()), out).ok()
}

/// Encodes an already-ordered primary-key tuple (aligning 1-to-1 with `pk_col_li(meta)`)
/// into a storage [`Handle`], or `None` if `meta` has no primary key or any component is invalid.
pub fn encode_pk_handle_ordered(meta: &TableMeta, val_li: &[&OwnedDatum]) -> Option<Handle> {
  let pk_li = pk_col_li(meta)?;
  if val_li.len() != pk_li.len() {
    return None;
  }
  if let [single] = val_li {
    let col_ty = meta
      .column(pk_li[0])
      .map_or(SqlType::Unknown, |col| col.pg_type);
    return pk_handle_of_value(single, col_ty).ok();
  }
  let mut buf = IndexKeyBuf::with_capacity(pk_li.len() * 12);
  for (&cid, &val) in pk_li.iter().zip(val_li) {
    let col_ty = meta.column(cid).map_or(SqlType::Unknown, |col| col.pg_type);
    encode_pk_col_bytes(val, col_ty, &mut buf)?;
  }
  if buf.len() == size_of::<i64>() {
    buf.push(COMMON_HANDLE_SENTINEL);
  }
  Some(Handle::Common(buf.into_vec()))
}

/// Streaming index side of a two-stage lookup.
struct IndexSide {
  spec: IndexSpec,
  start: Vec<u8>,
  stop: Vec<u8>,
  reverse: bool,
  dedupe: bool,
  seen: HashSet<Vec<u8>>,
  page_size: usize,
  max_page_size: usize,
  done: bool,
}

/// Two-stage index lookup: sorted handles feed a bounded `batch_get`.
///
/// The index side can either receive an already materialized handle list or
/// stream key-only index pages itself. Streamed pages ramp their size, dedupe
/// handles in first-seen order and yield one bounded table batch per pull, so a
/// large index never materializes every handle before the first row appears.
pub struct IndexLookUpExec {
  store: Box<TableStore>,
  txn: Rc<Mutex<SqlTxn>>,
  handle_li: Vec<Handle>,
  projection: Vec<ColId>,
  out_ty: Vec<SqlType>,
  residual: Option<Predicate>,
  batch_size: usize,
  limit: Option<u32>,
  emitted: usize,
  cursor: usize,
  index: Option<Box<IndexSide>>,
  pending: Vec<Handle>,
}

impl IndexLookUpExec {
  /// Creates the two-stage executor over a materialized handle list.
  pub fn new(
    store: TableStore,
    txn: Rc<Mutex<SqlTxn>>,
    handle_li: Vec<Handle>,
    projection: Vec<ColId>,
    out_ty: Vec<SqlType>,
  ) -> Self {
    Self {
      store: Box::new(store),
      txn,
      handle_li,
      projection,
      out_ty,
      residual: None,
      batch_size: 256,
      limit: None,
      emitted: 0,
      cursor: 0,
      index: None,
      pending: Vec::new(),
    }
  }

  /// Creates the two-stage executor driven by a streaming index scan.
  pub fn from_index(
    store: TableStore,
    txn: Rc<Mutex<SqlTxn>>,
    index: IndexMeta,
    projection: Vec<ColId>,
    out_ty: Vec<SqlType>,
  ) -> Result<Self> {
    let meta = store.meta();
    let slot_col_li = store.full_projection();
    let magic = EXPR_MAGIC.to_le_bytes();
    let pred = match index.pred_raw.as_deref() {
      Some(raw) if raw.starts_with(&magic) => Some(compile_expr(raw, slot_col_li.clone())?),
      _ => None,
    };
    let expr = match index.expr_raw.as_deref() {
      Some(raw) if raw.starts_with(&magic) => Some(compile_expr(raw, slot_col_li)?),
      _ => None,
    };
    let spec = IndexSpec::from_meta(
      meta.tenant_id,
      meta.phys_table_id,
      meta.scope_id,
      &index,
      pred,
      expr,
    )?;
    let (start, stop) = key_range_pair(&store.index_range(&index)?);
    Ok(Self {
      store: Box::new(store),
      txn,
      handle_li: Vec::new(),
      projection,
      out_ty,
      residual: None,
      batch_size: 256,
      limit: None,
      emitted: 0,
      cursor: 0,
      index: Some(Box::new(IndexSide {
        spec,
        start,
        stop,
        reverse: false,
        dedupe: !index.unique,
        seen: HashSet::default(),
        page_size: 64,
        max_page_size: 1024,
        done: false,
      })),
      pending: Vec::new(),
    })
  }

  /// Restricts the streaming index scan to `[start, stop)` within its prefix.
  pub fn with_range(mut self, start: Vec<u8>, stop: Vec<u8>) -> Self {
    if let Some(index) = &mut self.index {
      index.start = index.start.clone().max(start);
      if !stop.is_empty() && (index.stop.is_empty() || stop < index.stop) {
        index.stop = stop;
      }
      if !index.stop.is_empty() && index.start >= index.stop {
        index.done = true;
      }
    }
    self
  }

  /// Scans the secondary index in descending key order when `reverse` is true.
  pub fn with_reverse(mut self, reverse: bool) -> Self {
    if let Some(index) = &mut self.index {
      index.reverse = reverse;
    }
    self
  }

  /// Caps total emitted rows for pushed `LIMIT` queries; zero emits nothing.
  pub fn with_limit(mut self, limit: u32) -> Self {
    self.limit = Some(limit);
    self
  }

  /// Attaches a residual predicate.
  pub fn with_residual(mut self, residual: Predicate) -> Self {
    self.residual = Some(residual);
    self
  }

  /// Sets the lookup batch size.
  pub const fn with_batch_size(mut self, batch_size: usize) -> Self {
    self.batch_size = batch_size;
    self
  }

  /// Sets the initial and maximum index page sizes.
  pub fn with_index_page(mut self, page_size: usize, max_page_size: usize) -> Self {
    if let Some(index) = &mut self.index {
      index.page_size = page_size.max(1);
      index.max_page_size = max_page_size.max(index.page_size);
    }
    self
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<Option<DataChunk>> {
    loop {
      ctx.checkpoint().await?;
      if let Some(limit) = self.limit
        && self.emitted >= limit as usize
      {
        return Ok(None);
      }
      self.fill_pending(ctx).await?;
      if self.pending.is_empty() {
        return Ok(None);
      }
      let mut take = self.pending.len().min(self.batch_size.max(1));
      if self.residual.is_none()
        && let Some(limit) = self.limit
      {
        take = take.min((limit as usize).saturating_sub(self.emitted));
      }
      let handle_li: Vec<Handle> = self.pending.drain(..take).collect();
      let meta = self.store.meta();
      let value_li = {
        let mut txn = ctx.race(self.txn.lock()).await?;
        ctx
          .race(txn.track_epoch(meta.phys_table_id, meta.scope_id))
          .await?
          .map_err(Error::Store)?;
        ctx
          .race(
            self
              .store
              .batch_get_projected_row_li(&mut txn, &handle_li, &self.projection),
          )
          .await?
          .map_err(Error::Store)?
      };
      let mut row_li = Vec::with_capacity(value_li.len());
      for row in value_li.into_iter().flatten() {
        if let Some(residual) = &self.residual
          && !residual.matches_in(&row, ctx)?
        {
          continue;
        }
        row_li.push(row);
        if let Some(limit) = self.limit
          && self.emitted.saturating_add(row_li.len()) >= limit as usize
        {
          break;
        }
      }
      if row_li.is_empty() {
        continue;
      }
      self.emitted = self.emitted.saturating_add(row_li.len());
      return Ok(Some(DataChunk::from_row_li(self.out_ty.clone(), row_li)?));
    }
  }

  /// Refills the pending handle buffer, either from the preloaded list or from
  /// the streaming index side.
  async fn fill_pending<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<()> {
    if self.index.is_none() {
      if self.pending.is_empty() && self.cursor < self.handle_li.len() {
        let end = (self.cursor + self.batch_size.max(1)).min(self.handle_li.len());
        self
          .pending
          .extend_from_slice(&self.handle_li[self.cursor..end]);
        self.cursor = end;
      }
      return Ok(());
    }
    if !self.pending.is_empty() {
      return Ok(());
    }
    let Some(index) = &mut self.index else {
      return Ok(());
    };
    while self.pending.is_empty() && !index.done {
      ctx.checkpoint().await?;
      if !index.stop.is_empty() && index.start >= index.stop {
        index.done = true;
        break;
      }
      let page_size = if self.residual.is_none()
        && let Some(limit) = self.limit
      {
        index
          .page_size
          .min((limit as usize).saturating_sub(self.emitted).max(1))
      } else {
        index.page_size
      };
      let meta = self.store.meta();
      let pair_li = {
        let mut txn = ctx.race(self.txn.lock()).await?;
        ctx
          .race(txn.track_epoch(meta.phys_table_id, meta.scope_id))
          .await?
          .map_err(Error::Store)?;
        let lim = u32::try_from(page_size).unwrap_or(u32::MAX);
        if index.reverse {
          ctx
            .race(txn.scan_reverse(&index.start, &index.stop, lim))
            .await?
            .map_err(Error::Store)?
        } else {
          ctx
            .race(txn.scan(&index.start, &index.stop, lim))
            .await?
            .map_err(Error::Store)?
        }
      };
      let Some((last_key, _)) = pair_li.last() else {
        index.done = true;
        break;
      };
      let last_key = last_key.clone();
      for (key, value) in pair_li {
        let entry = IndexEntry { key, value };
        let decoded = index.spec.decode(&entry)?;
        let handle = decoded.handle;
        if !index.dedupe || index.seen.insert(handle.encode_handle()) {
          self.pending.push(handle);
        }
      }
      if index.reverse {
        if last_key <= index.start || (!index.stop.is_empty() && last_key >= index.stop) {
          index.done = true;
        } else {
          index.stop = last_key;
        }
      } else {
        let mut next = last_key;
        next.push(0);
        if next <= index.start || (!index.stop.is_empty() && next >= index.stop) {
          index.done = true;
        } else {
          index.start = next;
        }
      }
      index.page_size = (index.page_size.saturating_mul(2)).min(index.max_page_size);
    }
    Ok(())
  }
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
pub struct TableSampleExec {
  store: Box<TableStore>,
  txn: Rc<Mutex<SqlTxn>>,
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
