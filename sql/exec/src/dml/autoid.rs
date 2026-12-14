use core::{cell::Cell, ops::RangeInclusive};

/// Auto-increment cache selected by the executor.
///
/// Every allocation is backed by the durable `SYS_AUTOID` watermark, so a
/// retried statement, a restarted node and a mock test all observe the same
/// uniqueness guarantees.
pub struct AutoIdCache<B: KvClient = TiKvClient>(pub BoundedAutoIdCache<TiKvAutoIdStore<B>>);

impl<B: KvClient> AutoIdCache<B> {
  /// Wraps one durable allocator.
  pub const fn new(cache: BoundedAutoIdCache<TiKvAutoIdStore<B>>) -> Self {
    Self(cache)
  }

  /// Borrows the durable allocator.
  pub const fn inner(&self) -> &BoundedAutoIdCache<TiKvAutoIdStore<B>> {
    &self.0
  }

  /// Allocates one value.
  pub async fn alloc_one(&self, key: AutoIdKey, kind: AutoIdKind, now_ms: u64) -> Result<i64> {
    let cache = &self.0;
    let value = cache.alloc_one(key, kind, now_ms).await;
    value.map_err(Error::from)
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
    value.map_err(Error::from)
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
    value.map_err(Error::from)
  }

  /// Raises the durable watermark to at least `next_val` and never lowers it.
  pub async fn force_rebase_budget(
    &self,
    key: AutoIdKey,
    kind: AutoIdKind,
    next_val: i64,
    budget: TimeoutBudget,
  ) -> Result<i64> {
    let cache = &self.0;
    let value = cache.force_rebase_budget(key, kind, next_val, budget).await;
    value.map_err(Error::from)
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
    value.map_err(Error::from)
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
    value.map_err(Error::from)
  }
}

/// Deferred identity column and its sequence.
pub struct DeferredAutoId<B: KvClient = TiKvClient> {
  /// Cache serving the sequence.
  pub cache: Rc<AutoIdCache<B>>,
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

impl<B: KvClient> DeferredAutoId<B> {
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
#[derive(Clone)]
pub(crate) struct UniqueProbe {
  /// Index metadata.
  meta: anydb_catalog::IndexMeta,
  /// Compiled partial predicate.
  pred: Option<ExprPlan>,
  /// Prebuilt index specification shared by every conflict probe.
  spec: IndexSpec,
}

impl UniqueProbe {
  /// Index identity, used to select an expression arbiter.
  fn index_id(&self) -> IndexId {
    self.meta.index_id
  }
}

/// Which unique probes an arbiter pass may absorb.
///
/// `ON CONFLICT` first probes only the inferred arbiter: a match there skips
/// the whole insert, so an unrelated constraint that would also conflict is
/// never reached. Only when no arbiter matches does the executor probe the
/// remaining constraints and report `23505`.
#[derive(Clone, Copy)]
pub(crate) enum ArbiterFilter<'a> {
  /// Every probe is an arbiter (targetless `ON CONFLICT`).
  All,
  /// Plain column arbiter: only a plain index over exactly these columns.
  Column(&'a [ColId]),
  /// Expression arbiter: only the inferred index identities.
  Index(&'a [IndexId]),
  /// Every probe except the plain column arbiter.
  NonColumn(&'a [ColId]),
  /// Every probe except the expression arbiter indexes.
  NonIndex(&'a [IndexId]),
}

impl ArbiterFilter<'_> {
  /// Whether `probe` participates in this pass.
  fn admits(self, probe: &UniqueProbe) -> bool {
    match self {
      Self::All => true,
      Self::Column(col_li) => plain_key_matches(probe, col_li),
      Self::Index(index_li) => index_li.contains(&probe.index_id()),
      Self::NonColumn(col_li) => !plain_key_matches(probe, col_li),
      Self::NonIndex(index_li) => !index_li.contains(&probe.index_id()),
    }
  }
}

/// Whether a probe enforces exactly the sorted `col_li` as a plain unique key.
fn plain_key_matches(probe: &UniqueProbe, col_li: &[ColId]) -> bool {
  if probe.meta.expr_raw.is_some() || probe.meta.key_col_li.is_empty() {
    return false;
  }
  if probe.meta.key_col_li.len() != col_li.len() {
    return false;
  }
  let mut key = probe.meta.key_col_li.clone();
  key.sort_unstable();
  key.dedup();
  key.len() == col_li.len() && key.iter().zip(col_li).all(|(key, wanted)| key == wanted)
}

/// Compiles every maintained unique index once, so a conflict probe never
/// parses the catalog expression bytes per row.
pub(crate) fn compile_probe_li(
  store: &TableStore,
  slot_col_li: &[ColId],
) -> Result<Vec<UniqueProbe>> {
  let magic = EXPR_MAGIC.to_le_bytes();
  let mut out = Vec::new();
  for index in &store.meta().index_li {
    if !index.unique || !index.state.maintains_write() {
      continue;
    }
    // A raw SQL-text predicate or expression cannot be compiled as a binary
    // expression plan. Skip that index instead of failing the whole statement.
    if index
      .pred_raw
      .as_deref()
      .is_some_and(|raw| !raw.starts_with(&magic))
      || index
        .expr_raw
        .as_deref()
        .is_some_and(|raw| !raw.starts_with(&magic))
    {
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
    )?
    .with_handle_kind(meta.handle_kind());
    out.push(UniqueProbe {
      meta: index.clone(),
      pred,
      spec,
    });
  }
  Ok(out)
}

/// Whether a maintained unique index cannot be compiled into a conflict probe.
///
/// Such an index keeps raw SQL text for its predicate or expression, so a local
/// duplicate can only be found through the dialect host's partial-unique scan.
/// The plain insert fast path therefore requires a remote probe when this is
/// true and defers to the full conflict path.
pub(crate) fn has_uncompiled_unique(store: &TableStore) -> bool {
  let magic = EXPR_MAGIC.to_le_bytes();
  store.meta().index_li.iter().any(|index| {
    index.unique
      && index.state.maintains_write()
      && (index
        .pred_raw
        .as_deref()
        .is_some_and(|raw| !raw.starts_with(&magic))
        || index
          .expr_raw
          .as_deref()
          .is_some_and(|raw| !raw.starts_with(&magic)))
  })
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
  /// Which probes this pass may absorb or report.
  pub arbiter: ArbiterFilter<'a>,
}

/// Values fetched by one batched conflict prefetch, aligned one-to-one with
/// the probe list of the same pass.
pub(crate) struct PrefetchedKeyLi<'a> {
  /// Latest committed value of each probe key; `None` when the probe produced
  /// no key for the proposed row.
  pub probe_raw_li: &'a [Option<Vec<u8>>],
}

pub(crate) async fn unique_conflict<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  store: &TableStore,
  txn: &mut SqlTxn<B>,
  probe: ConflictProbe<'_>,
  ctx: &mut ExecContext<D, P, B>,
) -> Result<Option<(Handle, DataRow)>> {
  unique_conflict_detail(store, txn, probe, ctx)
    .await
    .map(|found| found.map(|(handle, fresh, _)| (handle, fresh.row)))
}

/// Builds the index entry keys one row must lock before probing for conflicts.
///
/// A partial index only holds rows satisfying its predicate, so it contributes
/// no key for a row outside the predicate. A `NULLS DISTINCT` unique entry that
/// was demoted to a non-unique record is skipped: it must neither be locked as
/// a conflict key nor falsely collide with another `NULL` row.
pub(crate) fn unique_probe_key_li(
  probe_li: &[UniqueProbe],
  projection: &[ColId],
  value_li: &[OwnedDatum],
) -> Result<Vec<Vec<u8>>> {
  Ok(
    unique_probe_key_slot_li(probe_li, projection, value_li)?
      .into_iter()
      .flatten()
      .collect(),
  )
}

/// Builds one optional probe key per maintained index, in probe order.
///
/// The batched prefetch keeps this shape so a later probe can index its raw
/// value by probe position instead of scanning the key list.
pub(crate) fn unique_probe_key_slot_li(
  probe_li: &[UniqueProbe],
  projection: &[ColId],
  value_li: &[OwnedDatum],
) -> Result<Vec<Option<Vec<u8>>>> {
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
      out.push(None);
      continue;
    }
    let Some(entry) = probe.spec.entry(&index_row, &Handle::Int(0))? else {
      out.push(None);
      continue;
    };
    if demoted_entry(probe, &entry) {
      out.push(None);
      continue;
    }
    out.push(Some(entry.key));
  }
  Ok(out)
}

/// Whether a unique index demoted this entry because a key column is `NULL`
/// under `NULLS DISTINCT`.
fn demoted_entry(probe: &UniqueProbe, entry: &IndexEntry) -> bool {
  if probe.spec.include_col_li.is_empty() {
    entry.value.as_slice() == NON_UNIQUE_INDEX_VALUE
  } else {
    entry.value.first() == Some(&LOCAL_INCLUDE_TAG)
  }
}

/// Finds an existing colliding row plus the colliding index's sorted key columns.
///
/// The row is re-read through [`fresh_row`], which locks it at the transaction
/// `for_update_ts`. A plain snapshot read would miss a row committed after
/// `read_ts` under `READ COMMITTED`, letting a concurrent unique insert slip
/// through the probe.
async fn unique_conflict_detail<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  store: &TableStore,
  txn: &mut SqlTxn<B>,
  probe: ConflictProbe<'_>,
  ctx: &mut ExecContext<D, P, B>,
) -> Result<Option<(Handle, FreshRow, Vec<ColId>)>> {
  let ConflictProbe {
    probe_li,
    own_handle,
    row,
    locked,
    prefetch,
    arbiter,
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
  for (position, probe) in probe_li.iter().enumerate() {
    if !arbiter.admits(probe) {
      continue;
    }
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
    if demoted_entry(probe, &entry) {
      continue;
    }
    let raw = match prefetch {
      Some(prefetch) => prefetch.probe_raw_li.get(position).cloned().flatten(),
      None => probe_key_get(txn, &entry.key, locked, ctx).await?,
    };
    let Some(raw) = raw else {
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
async fn probe_key_get<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  txn: &mut SqlTxn<B>,
  key: &[u8],
  locked: bool,
  ctx: &mut ExecContext<D, P, B>,
) -> Result<Option<Vec<u8>>> {
  let value = if locked || txn.can_pipeline() {
    ctx.race(txn.get(key)).await?
  } else {
    ctx
      .race(txn.get_for_update(key, LockStrength::Update, LockWait::Block))
      .await?
  };
  value.map_err(Error::from)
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
  let value_li = store.decode(&raw, projection).map_err(Error::from)?;
  let row = project_row(&value_li, projection);
  Ok(FreshRow { raw, value_li, row })
}

/// Reads one row under a write lock, returning the latest committed payload.
///
/// A pipelined transaction is lock-free, so it keeps its own snapshot; every
/// other transaction uses `get_for_update`, whose `for_update_ts` reveals a
/// concurrent commit that a statement-snapshot read would hide. That is the
/// value `Read Committed` re-evaluates `WHERE`, `SET` and `WITH CHECK` against.
pub(crate) async fn fresh_row<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  store: &TableStore,
  txn: &mut SqlTxn<B>,
  handle: &Handle,
  projection: &[ColId],
  ctx: &mut ExecContext<D, P, B>,
) -> Result<Option<FreshRow>> {
  let key = store.row_key(handle);
  let raw = if txn.can_pipeline() {
    ctx.race(txn.get(&key)).await?
  } else {
    ctx
      .race(txn.get_for_update(&key, LockStrength::Update, LockWait::Block))
      .await?
  };
  let Some(raw) = raw.map_err(Error::from)? else {
    return Ok(None);
  };
  let value_li = store.decode(&raw, projection).map_err(Error::from)?;
  let row = project_row(&value_li, projection);
  Ok(Some(FreshRow { raw, value_li, row }))
}
