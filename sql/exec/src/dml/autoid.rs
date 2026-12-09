use core::{cell::Cell, ops::RangeInclusive};

/// Auto-increment cache selected by the executor.
///
/// Every allocation is backed by the durable `SYS_AUTOID` watermark, so a
/// retried statement, a restarted node and a mock test all observe the same
/// uniqueness guarantees.
pub struct AutoIdCache(pub BoundedAutoIdCache<TiKvAutoIdStore<KvBackend>>);

impl AutoIdCache {
  /// Wraps one durable allocator.
  pub const fn new(cache: BoundedAutoIdCache<TiKvAutoIdStore<KvBackend>>) -> Self {
    Self(cache)
  }

  /// Borrows the durable allocator.
  pub const fn inner(&self) -> &BoundedAutoIdCache<TiKvAutoIdStore<KvBackend>> {
    &self.0
  }

  /// Allocates one value.
  pub async fn alloc_one(&self, key: AutoIdKey, kind: AutoIdKind, now_ms: u64) -> Result<i64> {
    let cache = &self.0;
    let value = cache.alloc_one(key, kind, now_ms).await;
    value.map_err(Error::AutoId)
  }

  /// Allocates one value under an explicit statement budget.
  pub async fn alloc_one_budget(
    &self,
    key: AutoIdKey,
    kind: AutoIdKind,
    now_ms: u64,
    budget: TimeoutBudget,
  ) -> Result<i64> {
    let cache = &self.0;
    let value = cache.alloc_one_budget(key, kind, now_ms, budget).await;
    value.map_err(Error::AutoId)
  }

  /// Allocates a contiguous identifier range under an explicit statement budget.
  pub async fn alloc_batch_budget(
    &self,
    key: AutoIdKey,
    kind: AutoIdKind,
    count: u64,
    now_ms: u64,
    budget: TimeoutBudget,
  ) -> Result<RangeInclusive<i64>> {
    let cache = &self.0;
    let value = cache
      .alloc_batch_budget(key, kind, count, now_ms, budget)
      .await;
    value.map_err(Error::AutoId)
  }

  /// Rewrites the durable watermark exactly, including a downward reset.
  pub async fn force_rebase_budget(
    &self,
    key: AutoIdKey,
    kind: AutoIdKind,
    next_val: i64,
    budget: TimeoutBudget,
  ) -> Result<i64> {
    let cache = &self.0;
    let value = cache.force_rebase_budget(key, kind, next_val, budget).await;
    value.map_err(Error::AutoId)
  }

  /// Drops one resident allocation window without touching the durable watermark.
  pub fn invalidate(&self, key: AutoIdKey) -> bool {
    let cache = &self.0;
    cache.invalidate(key)
  }

  /// Advances the watermark under an explicit statement budget.
  pub async fn rebase_budget(
    &self,
    key: AutoIdKey,
    kind: AutoIdKind,
    min_next: i64,
    now_ms: u64,
    budget: TimeoutBudget,
  ) -> Result<i64> {
    let cache = &self.0;
    let value = cache
      .rebase_budget(key, kind, min_next, now_ms, budget)
      .await;
    value.map_err(Error::AutoId)
  }

  /// Reclaims the last unconsumed value.
  pub fn try_rollback_last(&self, key: AutoIdKey, value: i64) -> bool {
    let cache = &self.0;
    cache.try_rollback_last(key, value)
  }

  /// Advances the watermark after an explicit identifier was inserted.
  pub async fn rebase(
    &self,
    key: AutoIdKey,
    kind: AutoIdKind,
    min_next: i64,
    now_ms: u64,
  ) -> Result<i64> {
    let cache = &self.0;
    let value = cache.rebase(key, kind, min_next, now_ms).await;
    value.map_err(Error::AutoId)
  }
}

/// Deferred identity column and its sequence.
pub struct DeferredAutoId {
  /// Cache serving the sequence.
  pub cache: Rc<AutoIdCache>,
  /// Sequence identity.
  pub key: AutoIdKey,
  /// Signed width of the sequence.
  pub kind: AutoIdKind,
  /// Declared column type of the generated identifier.
  pub sql_type: SqlType,
  /// Column slot in the table row.
  pub col: usize,
  /// Whether allocation waits for the arbiter probe.
  pub defer: bool,
  /// Whether an explicit zero asks for a generated identifier.
  pub zero_is_auto: bool,
  /// Number of identifiers allocated through this deferred slot.
  fetch_cnt: Cell<u64>,
}

impl DeferredAutoId {
  /// Number of identifiers allocated through this deferred slot.
  pub fn fetch_cnt(&self) -> u64 {
    self.fetch_cnt.get()
  }

  /// Declares the stored type of the generated identifier.
  #[must_use]
  pub const fn with_sql_type(mut self, sql_type: SqlType) -> Self {
    self.sql_type = sql_type;
    self
  }

  /// Treats an explicit zero as an auto-generation request.
  #[must_use]
  pub const fn with_zero_auto(mut self, zero_is_auto: bool) -> Self {
    self.zero_is_auto = zero_is_auto;
    self
  }
}

/// One unique index whose entries are probed for a conflicting row.
pub(crate) struct UniqueProbe {
  /// Index metadata.
  meta: anydb_catalog::IndexMeta,
  /// Compiled partial predicate.
  pred: Option<ExprPlan>,
  /// Prebuilt index specification shared by every conflict probe.
  spec: IndexSpec,
}

/// Compiles every maintained unique index once, so a conflict probe never
/// parses the catalog expression bytes per row.
pub(crate) fn compile_probe_li(
  store: &TableStore,
  slot_col_li: &[ColId],
) -> Result<Vec<UniqueProbe>> {
  let mut out = Vec::new();
  for index in &store.meta().index_li {
    if !index.unique || !index.state.maintains_write() {
      continue;
    }
    let pred = match index.pred_raw.as_deref() {
      Some(raw) => Some(compile_expr(raw, slot_col_li.to_vec())?),
      None => None,
    };
    let expr = match index.expr_raw.as_deref() {
      Some(raw) => Some(compile_expr(raw, slot_col_li.to_vec())?),
      None => None,
    };
    let meta = store.meta();
    let spec = IndexSpec::from_meta(
      meta.tenant_id,
      meta.phys_table_id,
      meta.scope_id,
      index,
      pred.clone(),
      expr,
    )?;
    out.push(UniqueProbe {
      meta: index.clone(),
      pred,
      spec,
    });
  }
  Ok(out)
}

/// Finds an existing row that collides with `row` on any maintained unique
/// index, returning the colliding index metadata alongside the row when found.
pub(crate) struct ConflictProbe<'a> {
  /// Unique indexes maintained for the target.
  pub probe_li: &'a [UniqueProbe],
  /// Handle of the row being replaced, excluded from its own conflicts.
  pub own_handle: Option<&'a Handle>,
  /// Values and their column identifiers in projection order.
  pub row: (&'a [OwnedDatum], &'a [ColId]),
  /// Whether every probe key is already locked by the caller.
  pub locked: bool,
  /// Values already fetched under one batched pessimistic lock.
  pub prefetch: Option<&'a PrefetchedKeyLi<'a>>,
}

/// Values fetched by one batched conflict prefetch, aligned with their keys.
pub(crate) struct PrefetchedKeyLi<'a> {
  /// Probe keys in the order they were locked.
  pub key_li: &'a [Vec<u8>],
  /// Latest committed value of each key.
  pub raw_li: &'a [Option<Vec<u8>>],
}

pub(crate) async fn unique_conflict<D: SqlDialect, P: SysViewHostSpi>(
  store: &TableStore,
  txn: &mut SqlTxn,
  probe: ConflictProbe<'_>,
  ctx: &mut ExecContext<D, P>,
) -> Result<Option<(Handle, DataRow)>> {
  unique_conflict_detail(store, txn, probe, ctx)
    .await
    .map(|found| found.map(|(handle, fresh, _)| (handle, fresh.row)))
}

/// Builds the index entry keys one row must lock before probing for conflicts.
///
/// A partial index only holds rows satisfying its predicate, so it contributes
/// no key for a row outside the predicate. The returned list is what
/// `InsertExec` locks in one round before re-probing.
pub(crate) fn unique_probe_key_li(
  probe_li: &[UniqueProbe],
  projection: &[ColId],
  value_li: &[OwnedDatum],
) -> Result<Vec<Vec<u8>>> {
  let mut index_row = IndexRow::new();
  for (col, value) in projection.iter().zip(value_li) {
    index_row = index_row.with_field(*col, value.clone());
  }
  let mut out = Vec::with_capacity(probe_li.len());
  for probe in probe_li {
    if let Some(pred) = &probe.pred
      && !pred
        .eval(&index_row)
        .is_ok_and(|value| as_bool(&value).unwrap_or(false))
    {
      continue;
    }
    if let Some(entry) = probe.spec.entry(&index_row, &Handle::Int(0))? {
      out.push(entry.key);
    }
  }
  Ok(out)
}

/// Finds an existing colliding row plus the colliding index's sorted key columns.
///
/// The row is re-read through [`fresh_row`], which locks it at the transaction
/// `for_update_ts`. A plain snapshot read would miss a row committed after
/// `read_ts` under `READ COMMITTED`, letting a concurrent unique insert slip
/// through the probe.
async fn unique_conflict_detail<D: SqlDialect, P: SysViewHostSpi>(
  store: &TableStore,
  txn: &mut SqlTxn,
  probe: ConflictProbe<'_>,
  ctx: &mut ExecContext<D, P>,
) -> Result<Option<(Handle, FreshRow, Vec<ColId>)>> {
  let ConflictProbe {
    probe_li,
    own_handle,
    row,
    locked,
    prefetch,
  } = probe;
  if probe_li.is_empty() {
    return Ok(None);
  }
  let (value_li, projection) = row;
  let probe_handle = own_handle.cloned().unwrap_or(Handle::Int(0));
  let mut index_row = IndexRow::new();
  for (col, value) in projection.iter().zip(value_li) {
    index_row = index_row.with_field(*col, value.clone());
  }
  for probe in probe_li {
    // A partial index only holds rows that satisfy its predicate.
    if let Some(pred) = &probe.pred
      && !pred
        .eval(&index_row)
        .is_ok_and(|value| as_bool(&value).unwrap_or(false))
    {
      continue;
    }
    let Some(entry) = probe.spec.entry(&index_row, &probe_handle)? else {
      continue;
    };
    let Some(raw) = probe_key_get(txn, &entry.key, locked, prefetch, ctx).await? else {
      continue;
    };
    let decoded = probe.spec.decode(&IndexEntry {
      key: entry.key,
      value: raw,
    })?;
    if Some(&decoded.handle) == own_handle {
      continue;
    }
    if let Some(fresh) = fresh_row(store, txn, &decoded.handle, projection, ctx).await? {
      return Ok(Some((
        decoded.handle,
        fresh,
        probe.meta.key_col_li.clone(),
      )));
    }
  }
  Ok(None)
}

/// Reads one probe key, taking a pessimistic lock unless the transaction is
/// fully optimistic, lock-free or the caller already locked every probe key.
async fn probe_key_get<D: SqlDialect, P: SysViewHostSpi>(
  txn: &mut SqlTxn,
  key: &[u8],
  locked: bool,
  prefetch: Option<&PrefetchedKeyLi<'_>>,
  ctx: &mut ExecContext<D, P>,
) -> Result<Option<Vec<u8>>> {
  if let Some(prefetch) = prefetch
    && let Some(position) = prefetch.key_li.iter().position(|item| item == key)
  {
    return Ok(prefetch.raw_li.get(position).cloned().flatten());
  }
  let value = if locked || txn.can_pipeline() {
    ctx.race(txn.get(key)).await?
  } else {
    ctx
      .race(txn.get_for_update(key, LockStrength::Update, LockWait::Block))
      .await?
  };
  value.map_err(Error::Store)
}

/// `ON CONFLICT` action.
#[derive(Clone, Debug)]
pub enum ConflictActionSpec {
  /// `DO NOTHING`.
  Nothing,
  /// `DO UPDATE SET ... [WHERE ...]`.
  Update {
    /// Column and replacement expression.
    set_li: Vec<(usize, ScalarExpr)>,
    /// Conflict `WHERE`.
    where_clause: Option<Predicate>,
  },
  /// `DO SELECT [FOR ...] [WHERE ...]`.
  Select {
    /// Row lock strength.
    lock: Option<LockStrength>,
    /// Conflict `WHERE`.
    where_clause: Option<Predicate>,
  },
}

/// Bound conflict clause.
#[derive(Clone, Debug)]
pub struct ConflictSpec {
  /// Conflict action.
  pub action: ConflictActionSpec,
  /// Row-security filter over `existing || proposed`.
  pub using_filter: Option<Predicate>,
  /// Row-security `WITH CHECK` predicate over the replacement row.
  pub check: Option<Predicate>,
  /// Whether an update that leaves the row unchanged is excluded from the
  /// affected-row count, as MySQL and MariaDB require.
  pub skip_unchanged_update: bool,
  /// Whether a multi-row statement may update the same conflicting row more
  /// than once instead of raising [`Error::DuplicateConflictRow`].
  pub allow_repeat_update: bool,
}

/// `RETURNING` projection.
#[derive(Clone, Debug, Default)]
pub struct ReturningSpec {
  /// Projected items.
  pub item_li: Vec<ScalarExpr>,
  /// Evaluate against the concatenated `OLD || NEW` row.
  ///
  /// The binder lays `NEW` out one table width after `OLD`, so each item
  /// selects exactly one side; plain `RETURNING` leaves this `false`.
  pub old_new: bool,
  /// Implicit system columns appended after the user columns.
  pub sys_col_li: Vec<SystemColumn>,
}

/// Static schema of one `INSERT` target.
#[derive(Clone, Debug)]
pub struct InsertCfg {
  /// Columns present in each input row.
  pub col_li: Vec<ColId>,
  /// Full table column order.
  pub table_col_li: Vec<ColId>,
  /// Primary-key columns in key order (composite keys included).
  pub pk_col_li: Vec<ColId>,
  /// `RETURNING` output types.
  pub out_ty: Vec<SqlType>,
  /// Predicate re-evaluated against the freshly locked row (EPQ).
  pub where_pred: Option<Predicate>,
}

/// One row re-read under the write lock of a data-modification statement.
pub(crate) struct FreshRow {
  /// Latest committed payload returned by the lock.
  pub raw: Vec<u8>,
  /// Decoded `(column, value)` pairs in projection order.
  pub value_li: Vec<(ColId, OwnedDatum)>,
  /// Dense projection-order values.
  pub row: DataRow,
}

/// Decodes one payload already fetched under the write lock.
pub(crate) fn fresh_from_raw(
  store: &TableStore,
  raw: Vec<u8>,
  projection: &[ColId],
) -> Result<FreshRow> {
  let value_li = store.decode(&raw, projection).map_err(Error::Store)?;
  let row = project_row(&value_li, projection);
  Ok(FreshRow { raw, value_li, row })
}

/// Reads one row under a write lock, returning the latest committed payload.
///
/// A pipelined transaction is lock-free, so it keeps its own snapshot; every
/// other transaction uses `get_for_update`, whose `for_update_ts` reveals a
/// concurrent commit that a statement-snapshot read would hide. That is the
/// value `Read Committed` re-evaluates `WHERE`, `SET` and `WITH CHECK` against.
pub(crate) async fn fresh_row<D: SqlDialect, P: SysViewHostSpi>(
  store: &TableStore,
  txn: &mut SqlTxn,
  handle: &Handle,
  projection: &[ColId],
  ctx: &mut ExecContext<D, P>,
) -> Result<Option<FreshRow>> {
  let key = store.row_key(handle);
  let raw = if txn.can_pipeline() {
    ctx.race(txn.get(&key)).await?
  } else {
    ctx
      .race(txn.get_for_update(&key, LockStrength::Update, LockWait::Block))
      .await?
  };
  let Some(raw) = raw.map_err(Error::Store)? else {
    return Ok(None);
  };
  let value_li = store.decode(&raw, projection).map_err(Error::Store)?;
  let row = project_row(&value_li, projection);
  Ok(Some(FreshRow { raw, value_li, row }))
}

/// One row that conflicts with the proposed insert.
pub(crate) struct ConflictHit<'a> {
  /// Bound conflict clause.
  pub spec: &'a ConflictSpec,
  /// Existing conflicting row handle.
  pub handle: &'a Handle,
  /// Latest committed payload of that row, read under the lock.
  pub fresh: &'a FreshRow,
}

/// `INSERT` executor.
pub struct InsertExec {
  out_ty: Vec<SqlType>,
  store: Rc<TableStore>,
  txn: Rc<Mutex<SqlTxn>>,
  input: Box<PhysExec>,
  cfg: Box<InsertCfg>,
  conflict: Option<Box<ConflictSpec>>,
  conflict_target: Option<Vec<ColId>>,
  returning: Option<Box<ReturningSpec>>,
  auto_id: Option<Box<DeferredAutoId>>,
  check: Option<Box<Predicate>>,
  probe_li: Vec<UniqueProbe>,
  touched: HashSet<Vec<u8>>,
  /// Rows that were inserted by the statement.
  inserted_cnt: usize,
  /// Rows replaced by the conflict action of the statement.
  updated_cnt: usize,
  /// First generated identifier that reached the target as a new row.
  first_inserted_auto: Option<i64>,
  done: bool,
}
