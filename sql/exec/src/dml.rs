//! `INSERT ... ON CONFLICT` execution with deferred AutoID allocation.

use core::slice::from_ref;
use std::rc::Rc;

use anydb_autoid::{
  AutoIdCfg, AutoIdErr, AutoIdKey, AutoIdKind, BoundedAutoIdCache, MemAutoIdStore,
};
use anydb_base::{ColId, OwnedDatum, SqlType};
use anydb_index::{ExprPlan, Handle, IndexEntry, IndexSpec, Row as IndexRow, compile_expr};
use anydb_kv::KvBackend;
use anydb_sql_dialect::SqlDialect;
use anydb_sql_ir::MergeMatch;
use anydb_store::{LockStrength, LockWaitPolicy, SqlTxn, TableStore};
use hio::sync::Mutex;
use ihash::{HashMap, HashSet};

use crate::{
  chunk::{DataChunk, DataRow},
  context::ExecContext,
  error::{Error, Result},
  eval::SysViewHostSpi,
  expr::{Predicate, ScalarExpr, as_bool},
  operator::{ExecutorMeta, PhysExec, collect_all_async},
  runtime_filter::canonical_encode,
};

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
  /// Compiled expression key.
  expr: Option<ExprPlan>,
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
    out.push(UniqueProbe {
      meta: index.clone(),
      pred,
      expr,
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
  let (values, projection) = row;
  let meta = store.meta();
  let probe_handle = own_handle.cloned().unwrap_or(Handle::Int(0));
  let mut index_row = IndexRow::new(probe_handle.encode_handle());
  for (col, value) in projection.iter().zip(values) {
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
    let spec = IndexSpec::from_meta(
      meta.tenant_id,
      meta.phys_table_id,
      meta.scope_id,
      &probe.meta,
      probe.pred.clone(),
      probe.expr.clone(),
    )?;
    let Some(entry) = spec.entry(&index_row, &probe_handle)? else {
      continue;
    };
    let Some(raw) = ctx.race(txn.get(&entry.key)).await?.map_err(Error::Store)? else {
      continue;
    };
    let decoded = spec.decode(&IndexEntry {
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

impl InsertExec {
  /// Creates the insert operator.
  ///
  /// Unique index expressions are compiled here so a later conflict probe
  /// never recompiles catalog bytes per row.
  pub fn new(
    store: TableStore,
    txn: Rc<Mutex<SqlTxn>>,
    input: Box<PhysExec>,
    cfg: InsertCfg,
  ) -> Result<Self> {
    let probe_li = compile_probe_li(&store, &store.full_projection())?;
    Ok(Self {
      out_ty: cfg.out_ty.clone(),
      store: Box::new(store),
      txn,
      input,
      cfg,
      conflict: None,
      conflict_target: None,
      returning: None,
      auto_id: None,
      check: None,
      probe_li,
      touched: HashSet::default(),
      done: false,
    })
  }

  /// Attaches an `ON CONFLICT` clause.
  pub fn with_conflict(mut self, conflict: ConflictSpec) -> Self {
    self.conflict = Some(Box::new(conflict));
    self
  }

  /// Restricts `ON CONFLICT` interception to collisions matching `target_col_li`.
  ///
  /// When non-empty, any collision on a different unique index raises `23505`.
  pub fn with_conflict_target(mut self, mut target_col_li: Vec<ColId>) -> Self {
    target_col_li.sort_unstable();
    target_col_li.dedup();
    self.conflict_target = Some(target_col_li);
    self
  }

  /// Attaches a `RETURNING` projection.
  pub fn with_returning(mut self, returning: ReturningSpec) -> Self {
    self.returning = Some(Box::new(returning));
    self
  }

  /// Attaches the row-security `WITH CHECK` predicate of the target table.
  pub fn with_check(mut self, check: Predicate) -> Self {
    self.check = Some(check);
    self
  }

  /// Attaches a deferred identity column.
  pub fn with_auto_id(mut self, auto_id: DeferredAutoId) -> Self {
    self.auto_id = Some(Box::new(auto_id));
    self
  }

  /// Number of durable AutoID reservations issued so far.
  pub fn auto_id_fetch_cnt(&self) -> u64 {
    self.auto_id.as_ref().map_or(0, |auto| auto.fetch_cnt())
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<Option<DataChunk>> {
    if self.done {
      return Ok(None);
    }
    ensure_writable(&self.store)?;
    let projection = self.store.full_projection();
    loop {
      let Some(chunk) = Box::pin(self.input.next_chunk(ctx)).await? else {
        self.done = true;
        return Ok(None);
      };
      let mut returning_row_li = Vec::new();
      for input_row in chunk.into_row_li() {
        ctx.checkpoint().await?;
        let mut value_li = self.supplied_li(&input_row);
        let mut full_row = self.full_row(&value_li);
        let auto_missing = self.auto_id.as_ref().is_some_and(|auto| {
          let auto_col = self.cfg.table_col_li.get(auto.col).copied();
          auto_col.is_none_or(|auto_col| {
            value_li
              .iter()
              .all(|(col, value)| *col != auto_col || value.is_null())
          })
        });
        let defer = self.auto_id.as_ref().is_some_and(|auto| auto.defer);
        let mut allocated = None;
        if !auto_missing || !defer {
          allocated = self
            .allocate_auto_id(&mut value_li, &mut full_row, ctx)
            .await?;
        }
        let probe_handle = self.handle_of(&full_row).ok();
        let conflict = self
          .find_conflict(probe_handle.as_ref(), &full_row, &projection, ctx)
          .await?;
        if let Some((existing_handle, existing_row)) = conflict {
          if let Some(id) = allocated
            && let Some(auto_id) = &self.auto_id
          {
            auto_id.cache.try_rollback_last(auto_id.key, id);
          }
          let Some(conflict_spec) = self.conflict.clone() else {
            return Err(Error::DuplicateKey);
          };
          self
            .apply_conflict(
              &conflict_spec,
              &existing_handle,
              (&existing_row, &full_row),
              &mut returning_row_li,
              ctx,
            )
            .await?;
          continue;
        }
        if auto_missing && defer {
          allocated = self
            .allocate_auto_id(&mut value_li, &mut full_row, ctx)
            .await?;
        }
        if let Some(check) = &self.check
          && !check.matches_in(&full_row, ctx)?
        {
          return Err(Error::PolicyViolation);
        }
        let handle = self.handle_of(&full_row)?;
        let inserted = {
          let mut txn = ctx.race(self.txn.lock()).await?;
          ctx
            .race(async { self.store.insert(&mut txn, &handle, &value_li) })
            .await?
        };
        if let Err(err) = inserted {
          if let Some(id) = allocated
            && let Some(auto_id) = &self.auto_id
          {
            auto_id.cache.try_rollback_last(auto_id.key, id);
          }
          return Err(Error::Store(err));
        }
        let new_row = self
          .fetch_row(&handle, &projection, ctx)
          .await?
          .unwrap_or_else(|| full_row.clone());
        let old_row = vec![OwnedDatum::Null; new_row.len()];
        self.push_returning(&mut returning_row_li, &old_row, &new_row)?;
      }
      if !returning_row_li.is_empty() {
        return Ok(Some(DataChunk::from_row_li(
          self.out_ty.clone(),
          returning_row_li,
        )?));
      }
    }
  }

  /// Pairs the input row with the columns the statement actually supplied.
  fn supplied_li(&self, input_row: &[OwnedDatum]) -> Vec<(ColId, OwnedDatum)> {
    self
      .cfg
      .col_li
      .iter()
      .copied()
      .zip(input_row.iter().cloned())
      .collect()
  }

  /// Materializes the table row, filling omitted columns from the catalog.
  fn full_row(&self, value_li: &[(ColId, OwnedDatum)]) -> DataRow {
    self
      .cfg
      .table_col_li
      .iter()
      .map(|col| {
        value_li
          .iter()
          .rev()
          .find(|(supplied, _)| supplied == col)
          .map(|(_, value)| value.clone())
          .or_else(|| {
            self
              .store
              .meta()
              .column(*col)
              .and_then(|meta| meta.default_val.clone())
          })
          .unwrap_or(OwnedDatum::Null)
      })
      .collect()
  }

  async fn allocate_auto_id<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    value_li: &mut Vec<(ColId, OwnedDatum)>,
    full_row: &mut DataRow,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<Option<i64>> {
    let Some(auto_id) = &mut self.auto_id else {
      return Ok(None);
    };
    let col_id = self
      .cfg
      .table_col_li
      .get(auto_id.col)
      .copied()
      .ok_or(Error::Invalid(
        "identity column is outside the table projection",
      ))?;
    let supplied = value_li
      .iter()
      .rev()
      .find(|(col, _)| *col == col_id)
      .map(|(_, value)| value.clone());
    if let Some(value) = supplied.filter(|value| !value.is_null()) {
      if let Some(id) = as_i64(&value) {
        // `rebase` already advances the slot to `watermark + 1`, so the
        // explicit identifier is the watermark and not one past it.
        ctx
          .race(
            auto_id
              .cache
              .rebase(auto_id.key, auto_id.kind, id, now_ms()),
          )
          .await??;
      }
      return Ok(None);
    }
    let id = ctx
      .race(auto_id.cache.alloc_one(auto_id.key, auto_id.kind, now_ms()))
      .await??;
    if let Some(slot) = value_li.iter_mut().find(|(col, _)| *col == col_id) {
      slot.1 = OwnedDatum::Int8(id);
    } else {
      value_li.push((col_id, OwnedDatum::Int8(id)));
    }
    if let Some(slot) = full_row.get_mut(auto_id.col) {
      *slot = OwnedDatum::Int8(id);
    }
    Ok(Some(id))
  }

  fn handle_of(&self, full_row: &[OwnedDatum]) -> Result<Handle> {
    let value = full_row
      .get(
        self
          .cfg
          .table_col_li
          .iter()
          .position(|col| *col == self.cfg.handle_col)
          .unwrap_or(0),
      )
      .unwrap_or(&OwnedDatum::Null);
    handle_of_datum(value)
  }

  async fn fetch_row<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    handle: &Handle,
    projection: &[ColId],
    ctx: &mut ExecContext<D, P>,
  ) -> Result<Option<DataRow>> {
    let mut txn = ctx.race(self.txn.lock()).await?;
    let value_li = ctx
      .race(self.store.get(&mut txn, handle, projection))
      .await?
      .map_err(Error::Store)?;
    Ok(value_li.map(|value_li| project_row(&value_li, projection)))
  }

  /// Finds an existing row that conflicts on the arbiter primary key or unique
  /// secondary index, rejecting non-arbiter unique violations immediately.
  async fn find_conflict<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    handle: Option<&Handle>,
    full_row: &DataRow,
    projection: &[ColId],
    ctx: &mut ExecContext<D, P>,
  ) -> Result<Option<(Handle, DataRow)>> {
    let arbiter_target = self
      .conflict_target
      .as_deref()
      .filter(|cols| !cols.is_empty());
    let mut txn = ctx.race(self.txn.lock()).await?;
    if let Some(handle) = handle
      && let Some(value_li) = ctx
        .race(self.store.get(&mut txn, handle, projection))
        .await?
        .map_err(Error::Store)?
    {
      if let Some(target_li) = arbiter_target
        && target_li != [self.cfg.handle_col]
      {
        return Err(Error::DuplicateKey);
      }
      return Ok(Some((handle.clone(), project_row(&value_li, projection))));
    }
    let Some((found_handle, found_row, mut key_col_li)) = unique_conflict_detail(
      &self.store,
      &mut txn,
      &self.probe_li,
      None,
      (full_row, projection),
      ctx,
    )
    .await?
    else {
      return Ok(None);
    };
    if let Some(target_li) = arbiter_target {
      key_col_li.sort_unstable();
      key_col_li.dedup();
      if key_col_li.as_slice() != target_li {
        return Err(Error::DuplicateKey);
      }
    }
    Ok(Some((found_handle, found_row)))
  }

  async fn apply_conflict<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    conflict: &ConflictSpec,
    handle: &Handle,
    row_pair: (&[OwnedDatum], &[OwnedDatum]),
    out: &mut Vec<DataRow>,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<()> {
    let (existing_row, proposed_row) = row_pair;
    // The binder places the proposed row after the target row, so
    // `EXCLUDED` slots address the second block exactly as they do in the
    // conflict expressions bound by `bind_on_conflict`.
    let mut combined = Vec::with_capacity(existing_row.len() + proposed_row.len());
    combined.extend_from_slice(existing_row);
    combined.extend_from_slice(proposed_row);
    if let Some(filter) = &conflict.using_filter
      && !filter.matches_in(&combined, ctx)?
    {
      return Err(Error::PolicyViolation);
    }
    match &conflict.action {
      ConflictActionSpec::Nothing => Ok(()),
      ConflictActionSpec::Update {
        set_li,
        where_clause,
      } => {
        if let Some(where_clause) = where_clause
          && !where_clause.matches_in(&combined, ctx)?
        {
          return Ok(());
        }
        let key = self.store.row_key(handle);
        if !self.touched.insert(key) {
          return Err(Error::DuplicateConflictRow);
        }
        let mut updated = existing_row.to_vec();
        for (col, expr) in set_li {
          let value = expr.eval_in(&combined, ctx)?;
          if let Some(slot) = updated.get_mut(*col) {
            *slot = value;
          }
        }
        if let Some(check) = &conflict.check
          && !check.matches_in(&updated, ctx)?
        {
          return Err(Error::PolicyViolation);
        }
        let projection = self.store.full_projection();
        let handle_slot = handle_slot(&projection, self.cfg.handle_col)?;
        let replaced = {
          let mut txn = ctx.race(self.txn.lock()).await?;
          replace_row(
            &ReplaceSpec {
              store: &self.store,
              projection: &projection,
              handle_slot,
            },
            &self.probe_li,
            &mut txn,
            handle,
            &updated,
            ctx,
          )
          .await?
        };
        if !replaced {
          return Ok(());
        }
        self.push_returning(out, existing_row, &updated)
      }
      ConflictActionSpec::Select { lock, where_clause } => {
        let key = self.store.row_key(handle);
        if let Some(strength) = lock {
          let key_li = from_ref(&key);
          let mut txn = ctx.race(self.txn.lock()).await?;
          ctx
            .race(txn.lock_key_li(key_li, *strength, LockWaitPolicy::Wait))
            .await?
            .map_err(Error::Store)?;
        }
        if !self.touched.insert(key) {
          return Err(Error::DuplicateConflictRow);
        }
        // `DO SELECT WHERE` filters the returned row but never releases the
        // lock acquired above.
        if let Some(where_clause) = where_clause
          && !where_clause.matches_in(&combined, ctx)?
        {
          return Ok(());
        }
        self.push_returning(out, existing_row, existing_row)
      }
    }
  }

  fn push_returning(
    &self,
    out: &mut Vec<DataRow>,
    old_row: &[OwnedDatum],
    new_row: &[OwnedDatum],
  ) -> Result<()> {
    push_returning_row(
      out,
      self.returning.as_deref(),
      old_row,
      new_row,
      BareSide::New,
    )
  }
}

impl ExecutorMeta for InsertExec {
  fn name(&self) -> &'static str {
    "Insert"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}

/// Builds a physical handle from one datum.
fn handle_of_datum(value: &OwnedDatum) -> Result<Handle> {
  if let Some(value) = as_i64(value) {
    return Ok(Handle::Int(value));
  }
  match value {
    OwnedDatum::Null => Err(Error::Invalid("row has no primary key")),
    other => Ok(Handle::Common(
      canonical_encode(other, SqlType::Unknown).unwrap_or_default(),
    )),
  }
}

fn project_row(value_li: &[(ColId, OwnedDatum)], projection: &[ColId]) -> DataRow {
  if value_li.len() == projection.len() && value_li.iter().map(|(id, _)| id).eq(projection.iter()) {
    return value_li.iter().map(|(_, value)| value.clone()).collect();
  }
  let mut out = Vec::with_capacity(projection.len());
  for col in projection {
    out.push(
      value_li
        .iter()
        .find(|(id, _)| id == col)
        .map_or(OwnedDatum::Null, |(_, value)| value.clone()),
    );
  }
  out
}

/// Resolves the session GUC `anydb.on_conflict_defer_autoid`.
pub const fn defer_auto_id_default() -> bool {
  true
}

/// Builds one deferred identity descriptor.
pub fn deferred_auto_id(
  cache: AutoIdCache,
  key: AutoIdKey,
  kind: AutoIdKind,
  col: usize,
  defer: bool,
) -> DeferredAutoId {
  DeferredAutoId {
    cache,
    key,
    kind,
    col,
    defer,
  }
}

/// Maps an overflow from the AutoID cache to SQLSTATE `22003`.
pub fn auto_id_overflow(error: &AutoIdErr) -> bool {
  matches!(error, AutoIdErr::Overflow { .. })
}

fn as_i64(value: &OwnedDatum) -> Option<i64> {
  match value {
    OwnedDatum::Int1(value) => Some(i64::from(*value)),
    OwnedDatum::Int2(value) => Some(i64::from(*value)),
    OwnedDatum::Int4(value) => Some(i64::from(*value)),
    OwnedDatum::Int8(value) => Some(*value),
    OwnedDatum::Uint1(value) => Some(i64::from(*value)),
    OwnedDatum::Uint2(value) => Some(i64::from(*value)),
    OwnedDatum::Uint4(value) => Some(i64::from(*value)),
    OwnedDatum::Uint8(value) => i64::try_from(*value).ok(),
    _ => None,
  }
}

fn now_ms() -> u64 {
  u64::try_from(anydb_base::now_us() / 1_000).unwrap_or(0)
}

/// Side a bare `RETURNING` projection reads when `OLD`/`NEW` is not explicit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BareSide {
  /// Read the pre-statement row.
  Old,
  /// Read the post-statement row.
  New,
}

/// Evaluates one `RETURNING` projection over the old and new row.
fn push_returning_row(
  out: &mut Vec<DataRow>,
  returning: Option<&ReturningSpec>,
  old_row: &[OwnedDatum],
  new_row: &[OwnedDatum],
  bare: BareSide,
) -> Result<()> {
  let Some(returning) = returning else {
    return Ok(());
  };
  let item_li = &returning.item_li;
  let mut row = Vec::with_capacity(item_li.len());
  if returning.old_new {
    let mut joined = Vec::with_capacity(old_row.len() + new_row.len());
    joined.extend_from_slice(old_row);
    joined.extend_from_slice(new_row);
    for item in item_li {
      row.push(item.eval(&joined)?);
    }
  } else {
    let source = match bare {
      BareSide::Old => old_row,
      BareSide::New => new_row,
    };
    for item in item_li {
      row.push(item.eval(source)?);
    }
  }
  out.push(row);
  Ok(())
}

/// Rejects a write on a table whose tier policy is read-only.
fn ensure_writable(store: &TableStore) -> Result<()> {
  if store.meta().tier_policy.allows_write() {
    Ok(())
  } else {
    Err(Error::ReadOnlyTier)
  }
}

/// Slot holding the primary-key column inside a projected row.
fn handle_slot(projection: &[ColId], handle_col: ColId) -> Result<usize> {
  projection
    .iter()
    .position(|col| *col == handle_col)
    .ok_or(Error::Invalid("primary key column is not projected"))
}

/// Builds the physical handle of one projected row.
fn handle_of_row(row: &[OwnedDatum], slot: usize) -> Result<Handle> {
  handle_of_datum(row.get(slot).unwrap_or(&OwnedDatum::Null))
}

/// Projects a row into the `(column, value)` pairs the store expects.
fn value_li_of(projection: &[ColId], row: &[OwnedDatum]) -> Vec<(ColId, OwnedDatum)> {
  projection
    .iter()
    .copied()
    .zip(row.iter().cloned())
    .collect()
}

/// Static target of one row replacement.
struct ReplaceSpec<'a> {
  store: &'a TableStore,
  projection: &'a [ColId],
  handle_slot: usize,
}

/// Replaces one row, moving it when the assignments changed the handle.
///
/// Returns `false` when the row no longer exists. A projection narrower than
/// the table is merged over the stored row first, so columns the statement did
/// not write keep their value instead of falling back to the catalog default.
async fn replace_row<D: SqlDialect, P: SysViewHostSpi>(
  spec: &ReplaceSpec<'_>,
  probe_li: &[UniqueProbe],
  txn: &mut SqlTxn,
  old_handle: &Handle,
  new_row: &[OwnedDatum],
  ctx: &mut ExecContext<D, P>,
) -> Result<bool> {
  let full = spec.store.full_projection();
  let (value_li, probe_row) = if spec.projection == full.as_slice() {
    (value_li_of(spec.projection, new_row), new_row.to_vec())
  } else {
    let Some(mut merged) = ctx
      .race(spec.store.get(txn, old_handle, &full))
      .await?
      .map_err(Error::Store)?
    else {
      return Ok(false);
    };
    for (col, value) in spec.projection.iter().zip(new_row) {
      if let Some(slot) = merged.iter_mut().find(|(id, _)| id == col) {
        slot.1 = value.clone();
      }
    }
    let row = merged.iter().map(|(_, value)| value.clone()).collect();
    (merged, row)
  };
  let probe_projection = full.as_slice();
  // A secondary unique key may collide even when the primary key did not
  // change, so both paths probe every maintained unique index once.
  if let Some((conflict, _)) = unique_conflict(
    spec.store,
    txn,
    probe_li,
    Some(old_handle),
    (&probe_row, probe_projection),
    ctx,
  )
  .await?
    && &conflict != old_handle
  {
    return Err(Error::DuplicateKey);
  }
  let new_handle = handle_of_row(new_row, spec.handle_slot)?;
  if &new_handle == old_handle {
    return ctx
      .race(spec.store.update(txn, old_handle, &value_li))
      .await?
      .map_err(Error::Store);
  }
  if ctx
    .race(spec.store.get(txn, &new_handle, &full))
    .await?
    .map_err(Error::Store)?
    .is_some()
  {
    return Err(Error::DuplicateKey);
  }
  let deleted = ctx
    .race(spec.store.delete(txn, old_handle))
    .await?
    .map_err(Error::Store)?;
  if !deleted {
    return Ok(false);
  }
  spec
    .store
    .insert(txn, &new_handle, &value_li)
    .map_err(Error::Store)?;
  Ok(true)
}

/// Static schema of one `UPDATE` target.
#[derive(Clone, Debug)]
pub struct UpdateCfg {
  /// Projected columns in row order; must cover every written column.
  pub projection: Vec<ColId>,
  /// Primary-key column.
  pub handle_col: ColId,
  /// `RETURNING` output types.
  pub out_ty: Vec<SqlType>,
}

impl UpdateCfg {
  /// Builds a configuration over the full table projection.
  pub fn full(store: &TableStore, handle_col: ColId, out_ty: Vec<SqlType>) -> Self {
    Self {
      projection: store.full_projection(),
      handle_col,
      out_ty,
    }
  }
}

/// `UPDATE` executor.
pub struct UpdateExec {
  out_ty: Vec<SqlType>,
  store: Box<TableStore>,
  txn: Rc<Mutex<SqlTxn>>,
  input: Box<PhysExec>,
  cfg: UpdateCfg,
  set_li: Vec<(usize, ScalarExpr)>,
  returning: Option<Box<ReturningSpec>>,
  check: Option<Predicate>,
  probe_li: Vec<UniqueProbe>,
  touched: HashSet<Vec<u8>>,
  done: bool,
}

impl UpdateExec {
  /// Creates the update operator.
  ///
  /// Unique index expressions are compiled once here, so a per-row
  /// replacement never parses the catalog bytes again.
  pub fn new(
    store: TableStore,
    txn: Rc<Mutex<SqlTxn>>,
    input: Box<PhysExec>,
    cfg: UpdateCfg,
  ) -> Result<Self> {
    let probe_li = compile_probe_li(&store, &store.full_projection())?;
    Ok(Self {
      out_ty: cfg.out_ty.clone(),
      store: Box::new(store),
      txn,
      input,
      cfg,
      set_li: Vec::new(),
      returning: None,
      check: None,
      probe_li,
      touched: HashSet::default(),
      done: false,
    })
  }

  /// Attaches the assignments as `(row slot, expression)` pairs.
  pub fn with_assignment_li(mut self, set_li: Vec<(usize, ScalarExpr)>) -> Self {
    self.set_li = set_li;
    self
  }

  /// Attaches the row-security `WITH CHECK` predicate of the target table.
  pub fn with_check(mut self, check: Predicate) -> Self {
    self.check = Some(check);
    self
  }

  /// Attaches a `RETURNING` projection.
  pub fn with_returning(mut self, returning: ReturningSpec) -> Self {
    self.returning = Some(Box::new(returning));
    self
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<Option<DataChunk>> {
    if self.done {
      return Ok(None);
    }
    ensure_writable(&self.store)?;
    let handle_slot = handle_slot(&self.cfg.projection, self.cfg.handle_col)?;
    loop {
      let Some(chunk) = Box::pin(self.input.next_chunk(ctx)).await? else {
        self.done = true;
        return Ok(None);
      };
      let mut out = Vec::new();
      for old_row in chunk.into_row_li() {
        ctx.checkpoint().await?;
        let mut new_row = old_row.clone();
        for (slot, expr) in &self.set_li {
          let value = expr.eval_in(&old_row, ctx)?;
          if let Some(dst) = new_row.get_mut(*slot) {
            *dst = value;
          }
        }
        let old_handle = handle_of_row(&old_row, handle_slot)?;
        if !self.touched.insert(old_handle.encode_handle()) {
          return Err(Error::MultipleUpdateMatch);
        }
        if let Some(check) = &self.check {
          let full = self.store.full_projection();
          let check_row = if self.cfg.projection == full {
            new_row.clone()
          } else {
            let mut merged = {
              let mut txn = ctx.race(self.txn.lock()).await?;
              ctx
                .race(self.store.get(&mut txn, &old_handle, &full))
                .await?
                .map_err(Error::Store)?
                .map(|value_li| project_row(&value_li, &full))
                .unwrap_or_else(|| vec![OwnedDatum::Null; full.len()])
            };
            for (slot, col) in self.cfg.projection.iter().enumerate() {
              if let Some(position) = full.iter().position(|item| item == col)
                && let Some(value) = new_row.get(slot).cloned()
                && let Some(dst) = merged.get_mut(position)
              {
                *dst = value;
              }
            }
            merged
          };
          if !check.matches_in(&check_row, ctx)? {
            return Err(Error::PolicyViolation);
          }
        }
        let updated = {
          let mut txn = ctx.race(self.txn.lock()).await?;
          replace_row(
            &ReplaceSpec {
              store: &self.store,
              projection: &self.cfg.projection,
              handle_slot,
            },
            &self.probe_li,
            &mut txn,
            &old_handle,
            &new_row,
            ctx,
          )
          .await?
        };
        if !updated {
          continue;
        }
        push_returning_row(
          &mut out,
          self.returning.as_deref(),
          &old_row,
          &new_row,
          BareSide::New,
        )?;
      }
      if !out.is_empty() {
        return self.finish(out);
      }
    }
  }

  fn finish(&self, row_li: Vec<DataRow>) -> Result<Option<DataChunk>> {
    if row_li.is_empty() {
      return Ok(None);
    }
    Ok(Some(DataChunk::from_row_li(self.out_ty.clone(), row_li)?))
  }
}

impl ExecutorMeta for UpdateExec {
  fn name(&self) -> &'static str {
    "Update"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}

/// Static schema of one `DELETE` target.
#[derive(Clone, Debug)]
pub struct DeleteCfg {
  /// Projected columns in row order.
  pub projection: Vec<ColId>,
  /// Primary-key column.
  pub handle_col: ColId,
  /// `RETURNING` output types.
  pub out_ty: Vec<SqlType>,
}

impl DeleteCfg {
  /// Builds a configuration over the full table projection.
  pub fn full(store: &TableStore, handle_col: ColId, out_ty: Vec<SqlType>) -> Self {
    Self {
      projection: store.full_projection(),
      handle_col,
      out_ty,
    }
  }
}

/// `DELETE` executor.
pub struct DeleteExec {
  out_ty: Vec<SqlType>,
  store: Box<TableStore>,
  txn: Rc<Mutex<SqlTxn>>,
  input: Box<PhysExec>,
  cfg: DeleteCfg,
  returning: Option<Box<ReturningSpec>>,
  done: bool,
}

impl DeleteExec {
  /// Creates the delete operator.
  pub fn new(
    store: TableStore,
    txn: Rc<Mutex<SqlTxn>>,
    input: Box<PhysExec>,
    cfg: DeleteCfg,
  ) -> Self {
    Self {
      out_ty: cfg.out_ty.clone(),
      store: Box::new(store),
      txn,
      input,
      cfg,
      returning: None,
      done: false,
    }
  }

  /// Attaches a `RETURNING` projection.
  pub fn with_returning(mut self, returning: ReturningSpec) -> Self {
    self.returning = Some(Box::new(returning));
    self
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<Option<DataChunk>> {
    if self.done {
      return Ok(None);
    }
    self.done = true;
    ensure_writable(&self.store)?;
    let handle_slot = handle_slot(&self.cfg.projection, self.cfg.handle_col)?;
    let row_li = collect_all_async(&mut self.input, ctx).await?;
    let mut out = Vec::new();
    for old_row in row_li {
      ctx.checkpoint().await?;
      let handle = handle_of_row(&old_row, handle_slot)?;
      let deleted = {
        let mut txn = ctx.race(self.txn.lock()).await?;
        ctx
          .race(self.store.delete(&mut txn, &handle))
          .await?
          .map_err(Error::Store)?
      };
      if !deleted {
        continue;
      }
      let new_row = vec![OwnedDatum::Null; old_row.len()];
      push_returning_row(
        &mut out,
        self.returning.as_deref(),
        &old_row,
        &new_row,
        BareSide::Old,
      )?;
    }
    if out.is_empty() {
      return Ok(None);
    }
    Ok(Some(DataChunk::from_row_li(self.out_ty.clone(), out)?))
  }
}

impl ExecutorMeta for DeleteExec {
  fn name(&self) -> &'static str {
    "Delete"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}

/// One `MERGE` action.
#[derive(Clone, Debug)]
pub enum MergeActionSpec {
  /// `DO NOTHING`.
  Nothing,
  /// `UPDATE SET ...` over target row slots.
  Update {
    /// Target slot and replacement expression evaluated over target ++ source.
    set_li: Vec<(usize, ScalarExpr)>,
  },
  /// `INSERT (columns) VALUES (...)`.
  Insert {
    /// Target slots receiving a value.
    col_li: Vec<usize>,
    /// Expressions evaluated over the source row.
    value_li: Vec<ScalarExpr>,
  },
  /// `DELETE`.
  Delete,
}

/// Selected `MERGE` action, per-branch `USING` filter, and `WITH CHECK` predicate.
type PickedAction = (MergeActionSpec, Option<Predicate>, Option<Predicate>);

/// One bound `MERGE` `WHEN` clause.
#[derive(Clone, Debug)]
pub struct MergeWhen {
  /// Match side of the clause.
  pub matched: MergeMatch,
  /// Optional `AND` condition.
  pub condition: Option<Predicate>,
  /// Per-branch row-security `USING` predicate evaluated over the target row.
  pub using_filter: Option<Predicate>,
  /// Row-security `WITH CHECK` over the rewritten target row.
  pub check: Option<Predicate>,
  /// Action taken when the clause is selected.
  pub action: MergeActionSpec,
}

/// Static schema of one `MERGE` target.
#[derive(Clone, Debug)]
pub struct MergeCfg {
  /// Projected target columns in row order.
  pub target_projection: Vec<ColId>,
  /// Target primary-key column.
  pub target_handle_col: ColId,
  /// `RETURNING` output types.
  pub out_ty: Vec<SqlType>,
}

impl MergeCfg {
  /// Builds a configuration over the full target projection.
  pub fn full(store: &TableStore, handle_col: ColId, out_ty: Vec<SqlType>) -> Self {
    Self {
      target_projection: store.full_projection(),
      target_handle_col: handle_col,
      out_ty,
    }
  }
}

/// Rows visible to one `MERGE` action.
struct MergeRow<'a> {
  target: Option<&'a DataRow>,
  source: Option<&'a DataRow>,
  combined: &'a [OwnedDatum],
  using_filter: Option<&'a Predicate>,
  check: Option<&'a Predicate>,
}

/// PG 19 `MERGE` executor.
pub struct MergeExec {
  out_ty: Vec<SqlType>,
  store: Box<TableStore>,
  txn: Rc<Mutex<SqlTxn>>,
  target: Box<PhysExec>,
  source: Box<PhysExec>,
  on: Predicate,
  when_li: Vec<MergeWhen>,
  cfg: MergeCfg,
  returning: Option<Box<ReturningSpec>>,
  using_filter: Option<Predicate>,
  branch_using_update: Option<Predicate>,
  branch_using_delete: Option<Predicate>,
  probe_li: Vec<UniqueProbe>,
  done: bool,
}

impl MergeExec {
  /// Creates the merge operator.
  pub fn new(
    store: TableStore,
    txn: Rc<Mutex<SqlTxn>>,
    target: Box<PhysExec>,
    source: Box<PhysExec>,
    on: Predicate,
    cfg: MergeCfg,
  ) -> Self {
    Self {
      out_ty: cfg.out_ty.clone(),
      store: Box::new(store),
      txn,
      target,
      source,
      on,
      when_li: Vec::new(),
      cfg,
      returning: None,
      using_filter: None,
      branch_using_update: None,
      branch_using_delete: None,
      probe_li: Vec::new(),
      done: false,
    }
  }

  /// Attaches the ordered `WHEN` clauses.
  pub fn with_when_li(mut self, when_li: Vec<MergeWhen>) -> Self {
    self.when_li = when_li;
    self
  }

  /// Attaches the row-security `USING` predicate over target rows.
  pub fn with_using_filter(mut self, pred: Predicate) -> Self {
    self.using_filter = Some(pred);
    self
  }

  /// Attaches per-branch `UPDATE`/`DELETE` row-security `USING` predicates.
  pub fn with_branch_using(
    mut self,
    update_using: Option<Predicate>,
    delete_using: Option<Predicate>,
  ) -> Self {
    self.branch_using_update = update_using;
    self.branch_using_delete = delete_using;
    self
  }

  /// Attaches a `RETURNING` projection.
  pub fn with_returning(mut self, returning: ReturningSpec) -> Self {
    self.returning = Some(Box::new(returning));
    self
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<Option<DataChunk>> {
    if self.done {
      return Ok(None);
    }
    self.done = true;
    ensure_writable(&self.store)?;
    if self.probe_li.is_empty() {
      self.probe_li = compile_probe_li(&self.store, &self.store.full_projection())?;
    }
    let handle_slot = handle_slot(&self.cfg.target_projection, self.cfg.target_handle_col)?;
    let target_row_li = collect_all_async(&mut self.target, ctx).await?;
    let target_row_li = match &self.using_filter {
      Some(pred) => {
        let mut visible = Vec::with_capacity(target_row_li.len());
        for row in target_row_li {
          if pred.matches_in(&row, ctx)? {
            visible.push(row);
          }
        }
        visible
      }
      None => target_row_li,
    };
    let source_row_li = collect_all_async(&mut self.source, ctx).await?;
    let mut matched_li = vec![false; target_row_li.len()];
    let mut touched_li = vec![false; target_row_li.len()];
    let mut out = Vec::new();
    let equi = equi_col(&self.on, self.cfg.target_projection.len());
    let mut index: HashMap<Vec<u8>, Vec<usize>> = HashMap::default();
    if let Some((target_col, _)) = equi {
      for (position, row) in target_row_li.iter().enumerate() {
        if let Some(key) = row.get(target_col).and_then(canonical_key) {
          index.entry(key).or_default().push(position);
        }
      }
    }
    for source_row in &source_row_li {
      ctx.checkpoint().await?;
      let mut any_match = false;
      let candidate_li: Vec<usize> = match equi {
        Some((_, source_col)) => source_row
          .get(source_col)
          .and_then(canonical_key)
          .and_then(|key| index.get(&key).cloned())
          .unwrap_or_default(),
        None => (0..target_row_li.len()).collect(),
      };
      for index in candidate_li {
        let Some(target_row) = target_row_li.get(index) else {
          continue;
        };
        let mut combined = target_row.clone();
        combined.extend(source_row.iter().cloned());
        if !self.on.matches_in(&combined, ctx)? {
          continue;
        }
        any_match = true;
        matched_li[index] = true;
        let Some((action, using_filter, check)) =
          self.pick_action(MergeMatch::Matched, &combined)?
        else {
          continue;
        };
        if matches!(
          action,
          MergeActionSpec::Update { .. } | MergeActionSpec::Delete
        ) {
          if touched_li[index] {
            return Err(Error::MultipleMergeMatch);
          }
          touched_li[index] = true;
        }
        self
          .apply_action(
            action,
            MergeRow {
              target: Some(target_row),
              source: Some(source_row),
              combined: &combined,
              using_filter: using_filter.as_ref(),
              check: check.as_ref(),
            },
            handle_slot,
            &mut out,
            ctx,
          )
          .await?;
      }
      if !any_match
        && let Some((action, using_filter, check)) =
          self.pick_action(MergeMatch::NotMatchedByTarget, source_row)?
      {
        self
          .apply_action(
            action,
            MergeRow {
              target: None,
              source: Some(source_row),
              combined: source_row,
              using_filter: using_filter.as_ref(),
              check: check.as_ref(),
            },
            handle_slot,
            &mut out,
            ctx,
          )
          .await?;
      }
    }
    for (index, target_row) in target_row_li.iter().enumerate() {
      if matched_li[index] {
        continue;
      }
      let Some((action, using_filter, check)) =
        self.pick_action(MergeMatch::NotMatchedBySource, target_row)?
      else {
        continue;
      };
      ctx.checkpoint().await?;
      self
        .apply_action(
          action,
          MergeRow {
            target: Some(target_row),
            source: None,
            combined: target_row,
            using_filter: using_filter.as_ref(),
            check: check.as_ref(),
          },
          handle_slot,
          &mut out,
          ctx,
        )
        .await?;
    }
    if out.is_empty() {
      return Ok(None);
    }
    Ok(Some(DataChunk::from_row_li(self.out_ty.clone(), out)?))
  }

  fn pick_action(&self, matched: MergeMatch, row: &[OwnedDatum]) -> Result<Option<PickedAction>> {
    for when in &self.when_li {
      if when.matched != matched {
        continue;
      }
      if let Some(condition) = &when.condition
        && !condition.holds(row)?
      {
        continue;
      }
      return Ok(Some((
        when.action.clone(),
        when.using_filter.clone(),
        when.check.clone(),
      )));
    }
    Ok(None)
  }

  async fn apply_action<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    action: MergeActionSpec,
    row: MergeRow<'_>,
    handle_slot: usize,
    out: &mut Vec<DataRow>,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<()> {
    let check = row.check;
    match action {
      MergeActionSpec::Nothing => {}
      MergeActionSpec::Update { set_li } => {
        let Some(old_row) = row.target else {
          return Ok(());
        };
        if let Some(when_using) = row.using_filter
          && !when_using.matches_in(old_row, ctx)?
        {
          return Err(Error::PolicyViolation);
        }
        if let Some(using_pred) = &self.branch_using_update
          && !using_pred.matches_in(old_row, ctx)?
        {
          return Err(Error::PolicyViolation);
        }
        let mut new_row = old_row.clone();
        for (slot, expr) in &set_li {
          let value = expr.eval_in(row.combined, ctx)?;
          if let Some(dst) = new_row.get_mut(*slot) {
            *dst = value;
          }
        }
        if let Some(check) = check
          && !check.matches_in(&new_row, ctx)?
        {
          return Err(Error::PolicyViolation);
        }
        let old_handle = handle_of_row(old_row, handle_slot)?;
        let updated = {
          let mut txn = ctx.race(self.txn.lock()).await?;
          replace_row(
            &ReplaceSpec {
              store: &self.store,
              projection: &self.cfg.target_projection,
              handle_slot,
            },
            &self.probe_li,
            &mut txn,
            &old_handle,
            &new_row,
            ctx,
          )
          .await?
        };
        if !updated {
          return Ok(());
        }
        push_returning_row(
          out,
          self.returning.as_deref(),
          old_row,
          &new_row,
          BareSide::New,
        )?;
      }
      MergeActionSpec::Delete => {
        let Some(old_row) = row.target else {
          return Ok(());
        };
        if let Some(when_using) = row.using_filter
          && !when_using.matches_in(old_row, ctx)?
        {
          return Err(Error::PolicyViolation);
        }
        if let Some(using_pred) = &self.branch_using_delete
          && !using_pred.matches_in(old_row, ctx)?
        {
          return Err(Error::PolicyViolation);
        }
        let handle = handle_of_row(old_row, handle_slot)?;
        {
          let mut txn = ctx.race(self.txn.lock()).await?;
          ctx
            .race(self.store.delete(&mut txn, &handle))
            .await?
            .map_err(Error::Store)?;
        }
        let new_row = vec![OwnedDatum::Null; old_row.len()];
        push_returning_row(
          out,
          self.returning.as_deref(),
          old_row,
          &new_row,
          BareSide::Old,
        )?;
      }
      MergeActionSpec::Insert { col_li, value_li } => {
        let value_row = row.source.map_or(row.combined, |source| source.as_slice());
        let mut new_row = vec![OwnedDatum::Null; self.cfg.target_projection.len()];
        let mut store_value_li = Vec::with_capacity(col_li.len());
        for (slot, expr) in col_li.iter().zip(&value_li) {
          let value = expr.eval_in(value_row, ctx)?;
          if let Some(dst) = new_row.get_mut(*slot) {
            *dst = value.clone();
          }
          if let Some(col) = self.cfg.target_projection.get(*slot) {
            store_value_li.push((*col, value));
          }
        }
        // Omitted columns take their catalog default, which is what the
        // store writes and what the unique-index probe must see.
        for (slot, col) in self.cfg.target_projection.iter().enumerate() {
          if col_li.contains(&slot) {
            continue;
          }
          if let Some(default) = self
            .store
            .meta()
            .column(*col)
            .and_then(|column| column.default_val.clone())
            && let Some(dst) = new_row.get_mut(slot)
          {
            *dst = default;
          }
        }
        if let Some(check) = check
          && !check.matches_in(&new_row, ctx)?
        {
          return Err(Error::PolicyViolation);
        }
        let handle = handle_of_row(&new_row, handle_slot)?;
        {
          let mut txn = ctx.race(self.txn.lock()).await?;
          let full = self.store.full_projection();
          if ctx
            .race(self.store.get(&mut txn, &handle, &full))
            .await?
            .map_err(Error::Store)?
            .is_some()
          {
            return Err(Error::DuplicateKey);
          }
          if unique_conflict(
            &self.store,
            &mut txn,
            &self.probe_li,
            None,
            (&new_row, &self.cfg.target_projection),
            ctx,
          )
          .await?
          .is_some()
          {
            return Err(Error::DuplicateKey);
          }
          self
            .store
            .insert(&mut txn, &handle, &store_value_li)
            .map_err(Error::Store)?;
        }
        let old_row = vec![OwnedDatum::Null; new_row.len()];
        push_returning_row(
          out,
          self.returning.as_deref(),
          &old_row,
          &new_row,
          BareSide::New,
        )?;
      }
    }
    Ok(())
  }
}

impl ExecutorMeta for MergeExec {
  fn name(&self) -> &'static str {
    "Merge"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}

impl ExecutorMeta for Box<MergeExec> {
  fn name(&self) -> &'static str {
    (**self).name()
  }
  fn out_ty(&self) -> &[SqlType] {
    (**self).out_ty()
  }
}

/// Extracts one equi-join column pair from `target = source`.
fn equi_col(pred: &Predicate, target_width: usize) -> Option<(usize, usize)> {
  let Predicate::Eq(left, right) = pred else {
    return None;
  };
  let (ScalarExpr::Col(left), ScalarExpr::Col(right)) = (left, right) else {
    return None;
  };
  if *left < target_width && *right >= target_width {
    Some((*left, right.saturating_sub(target_width)))
  } else if *right < target_width && *left >= target_width {
    Some((*right, left.saturating_sub(target_width)))
  } else {
    None
  }
}

fn canonical_key(value: &OwnedDatum) -> Option<Vec<u8>> {
  if value.is_null() {
    return None;
  }
  canonical_encode(value, SqlType::Unknown)
}
