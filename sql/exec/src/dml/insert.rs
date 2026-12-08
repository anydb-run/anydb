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
      cfg: Box::new(cfg),
      conflict: None,
      conflict_target: None,
      returning: None,
      auto_id: None,
      check: None,
      probe_li,
      touched: HashSet::default(),
      inserted_cnt: 0,
      updated_cnt: 0,
      first_inserted_auto: None,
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
    self.check = Some(Box::new(check));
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

  /// Rows this statement inserted.
  #[inline]
  pub const fn inserted_cnt(&self) -> usize {
    self.inserted_cnt
  }

  /// Rows this statement replaced through its conflict action.
  #[inline]
  pub const fn updated_cnt(&self) -> usize {
    self.updated_cnt
  }

  /// First generated identifier that was actually inserted as a new row.
  #[inline]
  pub const fn first_inserted_auto_id(&self) -> Option<i64> {
    self.first_inserted_auto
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
    // Materialize the source before mutating the target so a self-referencing
    // `INSERT INTO t SELECT ... FROM t` never observes its own writes.
    let input_row_li = collect_all_async(&mut self.input, ctx).await?;
    ensure_work_mem(
      input_row_li
        .len()
        .saturating_mul(self.cfg.table_col_li.len().max(1))
        .saturating_mul(size_of::<OwnedDatum>()),
      ctx.work_mem,
    )?;
    let mut returning_row_li = Vec::new();
    for input_row in input_row_li {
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
      let host = DmlHost::new(&self.store);
      let defer = self.auto_id.as_ref().is_some_and(|auto| {
        host.defer_auto_id(
          auto,
          self.conflict.as_deref(),
          self.conflict_target.as_deref(),
          &self.cfg.table_col_li,
          &self.cfg.pk_col_li,
        )
      });
      let mut allocated = None;
      if !auto_missing || !defer {
        allocated = self
          .allocate_auto_id(&mut value_li, &mut full_row, ctx)
          .await?;
      }
      let mut conflict = self.find_conflict(&full_row, ctx).await?;
      if conflict.is_none() && auto_missing && defer {
        allocated = self
          .allocate_auto_id(&mut value_li, &mut full_row, ctx)
          .await?;
        // The allocated identity changes the primary key and may change a
        // unique index key, so the arbiter probes must run again on the final
        // row before the insert.
        conflict = self.find_conflict(&full_row, ctx).await?;
      }
      if let Some((existing_handle, fresh)) = conflict {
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
            ConflictHit {
              spec: &conflict_spec,
              handle: &existing_handle,
              fresh: &fresh,
            },
            &full_row,
            &mut returning_row_li,
            ctx,
          )
          .await?;
        continue;
      }
      DmlHost::new(&self.store).validate_row(&self.cfg.table_col_li, &full_row)?;
      if let Some(check) = &self.check
        && !check.matches_in(&full_row, ctx)?
      {
        return Err(Error::PolicyViolation);
      }
      let handle = self.handle_of(&full_row)?;
      let inserted = {
        let mut txn = ctx.race(self.txn.lock()).await?;
        self.store.insert(&mut txn, &handle, &value_li)
      };
      if let Err(err) = inserted {
        if let Some(id) = allocated
          && let Some(auto_id) = &self.auto_id
        {
          auto_id.cache.try_rollback_last(auto_id.key, id);
        }
        return Err(Error::Store(err));
      }
      self.inserted_cnt = self.inserted_cnt.saturating_add(1);
      if self.first_inserted_auto.is_none() {
        self.first_inserted_auto = allocated;
      }
      if self.returning.is_some() {
        // The inserted row is exactly `full_row`; re-reading it would add a
        // round trip without observing any other value.
        let old_row = vec![OwnedDatum::Null; full_row.len()];
        self.push_returning(&mut returning_row_li, &old_row, &full_row, ctx)?;
      }
    }
    if returning_row_li.is_empty() {
      return Ok(None);
    }
    Ok(Some(DataChunk::from_row_li(
      self.out_ty.clone(),
      returning_row_li,
    )?))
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
    let explicit = supplied
      .filter(|value| !value.is_null())
      .filter(|value| !(auto_id.zero_is_auto && is_zero_integer(value)));
    if let Some(value) = explicit {
      if let Some(id) = datum_to_i64(&value) {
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
    auto_id
      .fetch_cnt
      .set(auto_id.fetch_cnt.get().saturating_add(1));
    let datum = auto_datum(auto_id.sql_type, id);
    if let Some(slot) = value_li.iter_mut().find(|(col, _)| *col == col_id) {
      slot.1 = datum.clone();
    } else {
      value_li.push((col_id, datum.clone()));
    }
    if let Some(slot) = full_row.get_mut(auto_id.col) {
      *slot = datum;
    }
    Ok(Some(id))
  }

  fn handle_of(&self, full_row: &[OwnedDatum]) -> Result<Handle> {
    DmlHost::new(&self.store).resolve_handle(
      &self.cfg.table_col_li,
      full_row,
      &self.cfg.pk_col_li,
    )
  }

  /// Locks the primary key and every maintained unique index key of the
  /// proposed row, then re-probes them for a concurrent insert.
  ///
  /// Locking before the probe closes the race between an optimistic probe and
  /// a concurrent committer: the lock either waits for that transaction or
  /// returns its committed index entry.
  async fn find_conflict<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    full_row: &DataRow,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<Option<(Handle, FreshRow)>> {
    let projection = self.store.full_projection();
    let handle = self.handle_of(full_row).ok();
    let mut txn = ctx.race(self.txn.lock()).await?;
    if !txn.can_pipeline() {
      let mut key_li = Vec::with_capacity(1 + self.probe_li.len());
      if let Some(handle) = &handle {
        key_li.push(self.store.row_key(handle));
      }
      key_li.extend(unique_probe_key_li(&self.probe_li, &projection, full_row)?);
      if !key_li.is_empty() {
        ctx
          .race(txn.lock_key_li(&key_li, LockStrength::Update, LockWait::Block))
          .await?
          .map_err(Error::Store)?;
      }
    }
    let arbiter_target = self
      .conflict_target
      .as_deref()
      .filter(|col_li| !col_li.is_empty());
    if let Some(handle) = &handle
      && let Some(fresh) = fresh_row(&self.store, &mut txn, handle, &projection, ctx).await?
    {
      if let Some(target_li) = arbiter_target {
        let mut pk_target = self.cfg.pk_col_li.clone();
        pk_target.sort_unstable();
        pk_target.dedup();
        if target_li != pk_target.as_slice() {
          return Err(Error::DuplicateKey);
        }
      }
      return Ok(Some((handle.clone(), fresh)));
    }
    let Some((found_handle, fresh, mut key_col_li)) = unique_conflict_detail(
      &self.store,
      &mut txn,
      ConflictProbe {
        probe_li: &self.probe_li,
        own_handle: None,
        row: (full_row, &projection),
        locked: false,
      },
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
    Ok(Some((found_handle, fresh)))
  }

  async fn apply_conflict<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    hit: ConflictHit<'_>,
    proposed_row: &[OwnedDatum],
    out: &mut Vec<DataRow>,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<()> {
    let ConflictHit {
      spec: conflict,
      handle,
      fresh,
    } = hit;
    // The lock returned the latest committed payload, so the conflict action
    // is re-evaluated against that row rather than an earlier snapshot read.
    let existing_row = fresh.row.as_slice();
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
        if !conflict.allow_repeat_update && !self.touched.insert(key) {
          return Err(Error::DuplicateConflictRow);
        }
        let mut updated = existing_row.to_vec();
        for (col, expr) in set_li {
          let value = expr.eval_in(&combined, ctx)?;
          if let Some(slot) = updated.get_mut(*col) {
            *slot = value;
          }
        }
        if conflict.skip_unchanged_update && updated.as_slice() == existing_row {
          return Ok(());
        }
        DmlHost::new(&self.store).validate_row(&self.store.full_projection(), &updated)?;
        if let Some(check) = &conflict.check
          && !check.matches_in(&updated, ctx)?
        {
          return Err(Error::PolicyViolation);
        }
        let projection = self.store.full_projection();
        let replaced = {
          let mut txn = ctx.race(self.txn.lock()).await?;
          replace_row(
            &ReplaceSpec {
              store: &self.store,
              projection: &projection,
              pk_col_li: &self.cfg.pk_col_li,
              probe_li: &self.probe_li,
            },
            &mut txn,
            handle,
            &updated,
            fresh,
            ctx,
          )
          .await?
        };
        if !replaced {
          return Ok(());
        }
        self.updated_cnt = self.updated_cnt.saturating_add(1);
        self.push_returning(out, existing_row, &updated, ctx)
      }
      ConflictActionSpec::Select { lock, where_clause } => {
        let key = self.store.row_key(handle);
        if let Some(strength) = lock {
          let key_li = from_ref(&key);
          let mut txn = ctx.race(self.txn.lock()).await?;
          ctx
            .race(txn.lock_key_li(key_li, *strength, LockWait::Block))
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
        self.push_returning(out, existing_row, existing_row, ctx)
      }
    }
  }

  fn push_returning<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    out: &mut Vec<DataRow>,
    old_row: &[OwnedDatum],
    new_row: &[OwnedDatum],
    ctx: &ExecContext<D, P>,
  ) -> Result<()> {
    push_returning_row(
      out,
      self.returning.as_deref(),
      old_row,
      new_row,
      BareSide::New,
      ctx,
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


/// Resolves the session GUC `anydb.on_conflict_defer_autoid`.
pub const fn defer_auto_id_default() -> bool {
  true
}

/// Builds one deferred identity descriptor.
pub fn deferred_auto_id(
  cache: impl Into<Rc<AutoIdCache>>,
  key: AutoIdKey,
  kind: AutoIdKind,
  col: usize,
  defer: bool,
) -> DeferredAutoId {
  DeferredAutoId {
    cache: cache.into(),
    key,
    kind,
    sql_type: SqlType::Int8,
    col,
    defer,
    zero_is_auto: false,
    fetch_cnt: Cell::new(0),
  }
}

fn now_ms() -> u64 {
  u64::try_from(anydb_base::now_us() / 1_000).unwrap_or(0)
}

/// Whether an integer datum carries an explicit zero.
fn is_zero_integer(value: &OwnedDatum) -> bool {
  match value {
    OwnedDatum::Int1(item) => *item == 0,
    OwnedDatum::Int2(item) => *item == 0,
    OwnedDatum::Int4(item) => *item == 0,
    OwnedDatum::Int8(item) => *item == 0,
    OwnedDatum::Uint1(item) => *item == 0,
    OwnedDatum::Uint2(item) => *item == 0,
    OwnedDatum::Uint4(item) => *item == 0,
    OwnedDatum::Uint8(item) => *item == 0,
    _ => false,
  }
}

/// Builds a generated identifier in the declared integer type of its column.
fn auto_datum(sql_type: SqlType, id: i64) -> OwnedDatum {
  match sql_type {
    SqlType::Int1 => i8::try_from(id).map_or(OwnedDatum::Int8(id), OwnedDatum::Int1),
    SqlType::Int2 | SqlType::Year => {
      i16::try_from(id).map_or(OwnedDatum::Int8(id), OwnedDatum::Int2)
    }
    SqlType::Int4 => i32::try_from(id).map_or(OwnedDatum::Int8(id), OwnedDatum::Int4),
    SqlType::Uint1 => u8::try_from(id).map_or(OwnedDatum::Int8(id), OwnedDatum::Uint1),
    SqlType::Uint2 => u16::try_from(id).map_or(OwnedDatum::Int8(id), OwnedDatum::Uint2),
    SqlType::Uint4 => u32::try_from(id).map_or(OwnedDatum::Int8(id), OwnedDatum::Uint4),
    SqlType::Uint8 => u64::try_from(id).map_or(OwnedDatum::Int8(id), OwnedDatum::Uint8),
    _ => OwnedDatum::Int8(id),
  }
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
fn push_returning_row<D: SqlDialect, P: SysViewHostSpi>(
  out: &mut Vec<DataRow>,
  returning: Option<&ReturningSpec>,
  old_row: &[OwnedDatum],
  new_row: &[OwnedDatum],
  bare: BareSide,
  ctx: &ExecContext<D, P>,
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
      row.push(item.eval_in(&joined, ctx)?);
    }
  } else {
    let source = match bare {
      BareSide::Old => old_row,
      BareSide::New => new_row,
    };
    for item in item_li {
      row.push(item.eval_in(source, ctx)?);
    }
  }
  out.push(row);
  Ok(())
}

/// Rejects a SQL NULL in a non-dropped `NOT NULL` column.
///
/// The row is aligned with `projection` by column identifier, never with
/// `meta.column_li` positionally: a table that executed `DROP COLUMN` keeps
/// the dropped slot in the descriptor, so a positional `zip` would validate
/// every value against the wrong column.
fn validate_not_null(store: &TableStore, projection: &[ColId], row: &[OwnedDatum]) -> Result<()> {
  for (col, value) in projection.iter().zip(row) {
    let Some(column) = store.meta().column(*col) else {
      continue;
    };
    if !column.dropped && column.not_null && value.is_null() {
      return Err(Error::Invalid(
        "null value in column violates not-null constraint",
      ));
    }
  }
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

/// Builds the physical handle of one projected row.
///
/// Every declared key column must be present in `projection`; a composite key
/// is encoded in key order so the handle addresses exactly one row.
pub(crate) fn handle_of_row(
  store: &TableStore,
  projection: &[ColId],
  row: &[OwnedDatum],
  pk_col_li: &[ColId],
) -> Result<Handle> {
  let mut val_li = Vec::with_capacity(pk_col_li.len());
  for cid in pk_col_li {
    let slot = projection
      .iter()
      .position(|col| col == cid)
      .ok_or(Error::Invalid("primary key column is not projected"))?;
    val_li.push(
      row
        .get(slot)
        .ok_or(Error::Invalid("primary key column is missing from the row"))?,
    );
  }
  encode_pk_handle_for_col_li(store.meta(), pk_col_li, &val_li)
    .ok_or(Error::Invalid("unsupported primary key type"))
}

/// Projects a row into the `(column, value)` pairs the store expects.
fn value_li_of(projection: &[ColId], row: &[OwnedDatum]) -> Vec<(ColId, OwnedDatum)> {
  projection
    .iter()
    .copied()
    .zip(row.iter().cloned())
    .collect()
}
