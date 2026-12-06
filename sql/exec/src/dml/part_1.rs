use core::ops::RangeInclusive;

/// Auto-increment cache selected by the executor.
pub enum AutoIdCache {
  /// In-memory store used by tests and embedded sessions.
  Mem(BoundedAutoIdCache<MemAutoIdStore>),
  /// TiKV-backed store used by a real deployment.
  TiKv(BoundedAutoIdCache<anydb_autoid::TiKvAutoIdStore<KvBackend>>),
}

impl AutoIdCache {
  /// Allocates one value.
  pub async fn alloc_one(&self, key: AutoIdKey, kind: AutoIdKind, now_ms: u64) -> Result<i64> {
    let value = match self {
      Self::Mem(cache) => cache.alloc_one(key, kind, now_ms).await,
      Self::TiKv(cache) => cache.alloc_one(key, kind, now_ms).await,
    };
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
    let value = match self {
      Self::Mem(cache) => cache.alloc_one_budget(key, kind, now_ms, budget).await,
      Self::TiKv(cache) => cache.alloc_one_budget(key, kind, now_ms, budget).await,
    };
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
    let value = match self {
      Self::Mem(cache) => {
        cache
          .alloc_batch_budget(key, kind, count, now_ms, budget)
          .await
      }
      Self::TiKv(cache) => {
        cache
          .alloc_batch_budget(key, kind, count, now_ms, budget)
          .await
      }
    };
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
    let value = match self {
      Self::Mem(cache) => cache.force_rebase_budget(key, kind, next_val, budget).await,
      Self::TiKv(cache) => cache.force_rebase_budget(key, kind, next_val, budget).await,
    };
    value.map_err(Error::AutoId)
  }

  /// Drops one resident allocation window without touching the durable watermark.
  pub fn invalidate(&self, key: AutoIdKey) -> bool {
    match self {
      Self::Mem(cache) => cache.invalidate(key),
      Self::TiKv(cache) => cache.invalidate(key),
    }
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
    let value = match self {
      Self::Mem(cache) => {
        cache
          .rebase_budget(key, kind, min_next, now_ms, budget)
          .await
      }
      Self::TiKv(cache) => {
        cache
          .rebase_budget(key, kind, min_next, now_ms, budget)
          .await
      }
    };
    value.map_err(Error::AutoId)
  }

  /// Reclaims the last unconsumed value.
  pub fn try_rollback_last(&self, key: AutoIdKey, value: i64) -> bool {
    match self {
      Self::Mem(cache) => cache.try_rollback_last(key, value),
      Self::TiKv(cache) => cache.try_rollback_last(key, value),
    }
  }

  /// Advances the watermark after an explicit identifier was inserted.
  pub async fn rebase(
    &self,
    key: AutoIdKey,
    kind: AutoIdKind,
    min_next: i64,
    now_ms: u64,
  ) -> Result<i64> {
    let value = match self {
      Self::Mem(cache) => cache.rebase(key, kind, min_next, now_ms).await,
      Self::TiKv(cache) => cache.rebase(key, kind, min_next, now_ms).await,
    };
    value.map_err(Error::AutoId)
  }

  /// Creates a memory-backed cache.
  pub fn mem(cfg: AutoIdCfg) -> Result<Self> {
    BoundedAutoIdCache::new(MemAutoIdStore::new(), cfg)
      .map(Self::Mem)
      .map_err(Error::AutoId)
  }
}

/// Deferred identity column and its sequence.
pub struct DeferredAutoId {
  /// Cache serving the sequence.
  pub cache: AutoIdCache,
  /// Sequence identity.
  pub key: AutoIdKey,
  /// Signed width of the sequence.
  pub kind: AutoIdKind,
  /// Column slot in the table row.
  pub col: usize,
  /// Whether allocation waits for the arbiter probe.
  pub defer: bool,
}

impl DeferredAutoId {
  /// Number of durable reservations issued so far, when observable.
  pub fn fetch_cnt(&self) -> u64 {
    match &self.cache {
      AutoIdCache::Mem(cache) => cache.store().fetch_cnt(),
      AutoIdCache::TiKv(_) => 0,
    }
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
pub(crate) async fn unique_conflict<D: SqlDialect, P: SysViewHostSpi>(
  store: &TableStore,
  txn: &mut SqlTxn,
  probe_li: &[UniqueProbe],
  own_handle: Option<&Handle>,
  row: (&[OwnedDatum], &[ColId]),
  ctx: &mut ExecContext<D, P>,
) -> Result<Option<(Handle, DataRow)>> {
  unique_conflict_detail(store, txn, probe_li, own_handle, row, ctx)
    .await
    .map(|found| found.map(|(handle, row, _)| (handle, row)))
}

/// Finds an existing colliding row plus the colliding index's sorted key columns.
async fn unique_conflict_detail<D: SqlDialect, P: SysViewHostSpi>(
  store: &TableStore,
  txn: &mut SqlTxn,
  probe_li: &[UniqueProbe],
  own_handle: Option<&Handle>,
  row: (&[OwnedDatum], &[ColId]),
  ctx: &mut ExecContext<D, P>,
) -> Result<Option<(Handle, DataRow, Vec<ColId>)>> {
  if probe_li.is_empty() {
    return Ok(None);
  }
  let (value_li, projection) = row;
  let probe_handle = own_handle.cloned().unwrap_or(Handle::Int(0));
  let mut index_row = IndexRow::new(probe_handle.encode_handle());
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
    let Some(raw) = probe_key_get(txn, &entry.key, ctx).await? else {
      continue;
    };
    let decoded = probe.spec.decode(&IndexEntry {
      key: entry.key,
      value: raw,
    })?;
    if Some(&decoded.handle) == own_handle {
      continue;
    }
    if let Some(value_li) = ctx
      .race(store.get(txn, &decoded.handle, projection))
      .await?
      .map_err(Error::Store)?
    {
      return Ok(Some((
        decoded.handle,
        project_row(&value_li, projection),
        probe.meta.key_col_li.clone(),
      )));
    }
  }
  Ok(None)
}

/// Reads one probe key, taking a pessimistic lock unless the transaction is
/// fully optimistic and lock-free.
async fn probe_key_get<D: SqlDialect, P: SysViewHostSpi>(
  txn: &mut SqlTxn,
  key: &[u8],
  ctx: &mut ExecContext<D, P>,
) -> Result<Option<Vec<u8>>> {
  let value = if txn.can_pipeline() {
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
}

/// Static schema of one `INSERT` target.
#[derive(Clone, Debug)]
pub struct InsertCfg {
  /// Columns present in each input row.
  pub col_li: Vec<ColId>,
  /// Full table column order.
  pub table_col_li: Vec<ColId>,
  /// Primary-key column.
  pub handle_col: ColId,
  /// `RETURNING` output types.
  pub out_ty: Vec<SqlType>,
}

/// `INSERT` executor.
pub struct InsertExec {
  out_ty: Vec<SqlType>,
  store: Box<TableStore>,
  txn: Rc<Mutex<SqlTxn>>,
  input: Box<PhysExec>,
  cfg: InsertCfg,
  conflict: Option<Box<ConflictSpec>>,
  conflict_target: Option<Vec<ColId>>,
  returning: Option<Box<ReturningSpec>>,
  auto_id: Option<Box<DeferredAutoId>>,
  check: Option<Predicate>,
  probe_li: Vec<UniqueProbe>,
  touched: HashSet<Vec<u8>>,
  done: bool,
}
