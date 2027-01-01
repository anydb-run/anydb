/// Source of one column in the materialized table row.
#[derive(Debug, Clone)]
pub(crate) enum InsertColSource {
  /// Column was supplied at this input-row slot.
  Supplied(usize),
  /// Stored generated column omitted by the statement. Its expression reads
  /// the row being written and has no empty-row scope, so the slot stays
  /// `NULL` until the host refresh derives the value from the assembled row.
  Generated,
  /// Column was omitted; the pair carries the column id and its stored
  /// catalog default (`None` without a default). A textual default is
  /// evaluated through the host per row instead of leaking the raw SQL.
  Default(ColId, Option<OwnedDatum>),
}

/// Inputs passed to conflict resolution for a colliding insert row.
struct InsertConflictReq<'a> {
  existing_handle: Handle,
  fresh: FreshRow,
  full_row: &'a DataRow,
  routed: Option<&'a PartitionTarget>,
}

/// `INSERT` executor.
pub struct InsertExec<B: KvStore> {
  out_ty: Vec<SqlType>,
  store: Rc<TableStore>,
  txn: SqlTxnHandle<B>,
  input: Box<PhysExec<B>>,
  cfg: Box<InsertCfg>,
  conflict: Option<Box<ConflictSpec>>,
  conflict_target: Option<Vec<ColId>>,
  /// Unique indexes inferred for an expression arbiter.
  arbiter_index_li: Vec<IndexId>,
  returning: Option<Box<ReturningSpec>>,
  auto_id: Option<Box<DeferredAutoId<B>>>,
  check: Option<Box<Predicate>>,
  probe_li: Vec<UniqueProbe>,
  /// Precompiled table-column source, aligned with `cfg.table_col_li`.
  col_source: Box<[InsertColSource]>,
  /// Omitted columns whose catalog default calls `nextval`.
  nextval_slot_li: Vec<DefaultNextvalSlot>,
  /// Handles already replaced by this statement's conflict action.
  touched: HashSet<Vec<u8>>,
  /// Handles this statement has already inserted; a later `DO UPDATE` that
  /// reaches one of them must raise `21000`.
  written: HashSet<Vec<u8>>,
  /// Correlated subqueries re-evaluated against each locked row.
  correlated: Option<Box<DmlCorrelatedSubquery<B>>>,
  /// Rows that were inserted by the statement.
  inserted_cnt: usize,
  /// Rows replaced by the conflict action of the statement.
  updated_cnt: usize,
  /// Rows returned by an `ON CONFLICT DO SELECT` action.
  selected_cnt: usize,
  /// First generated identifier that reached the target as a new row.
  first_inserted_auto: Option<i64>,
  /// Materialized source rows, drained one row per pull window.
  source_li: Option<Vec<DataRow>>,
  source_cursor: usize,
  /// Exclusive index up to which `source_li` FK parent keys were prefetched.
  fk_prefetch_until: usize,
  /// `RETURNING` rows waiting for a bounded batch.
  returning_row_li: Vec<DataRow>,
  returning_cursor: usize,
  /// Transaction xid fixed at statement begin.
  cur_xid: u64,
  begun: bool,
  /// Whether the statement-level `BEFORE UPDATE` chain already ran.
  before_update_fired: bool,
  /// Whether the statement-level `AFTER` chain already ran.
  flushed: bool,
  done: bool,
  /// Forces a remote unique probe even for a single-row batch whose earlier
  /// batches already went through the write path.
  force_probe: bool,
  /// Whether a row was written without a remote unique probe, leaving its
  /// prewrite assertion for commit verification.
  unprobed_write: bool,
}

impl<B: KvStore> InsertExec<B> {
  /// Creates the insert operator.
  ///
  /// Unique index expressions are compiled here so a later conflict probe
  /// never recompiles catalog bytes per row.
  pub fn new(
    store: TableStore,
    txn: SqlTxnHandle<B>,
    input: Box<PhysExec<B>>,
    cfg: InsertCfg,
  ) -> Result<Self> {
    let probe_li = compile_probe_li(&store, &store.full_projection())?;
    let col_source = cfg
      .table_col_li
      .iter()
      .map(|col| {
        cfg
          .col_li
          .iter()
          .rposition(|supplied| supplied == col)
          .map_or_else(
            || {
              let column = store.meta().column(*col);
              // A generated column never enters the default channel: its
              // `default_val` is the generation expression, which only the
              // host refresh may evaluate against the assembled row.
              if column.is_some_and(|meta| meta.attgenerated != GeneratedKind::None) {
                return InsertColSource::Generated;
              }
              InsertColSource::Default(*col, column.and_then(|meta| meta.default_val.clone()))
            },
            InsertColSource::Supplied,
          )
      })
      .collect::<Vec<_>>()
      .into_boxed_slice();
    let nextval_slot_li = cfg
      .table_col_li
      .iter()
      .enumerate()
      .filter(|(_, col)| !cfg.col_li.contains(col))
      .filter_map(|(slot, col)| {
        let column = store.meta().column(*col)?;
        if column.attgenerated != GeneratedKind::None {
          return None;
        }
        let Some(OwnedDatum::Text(expr)) = &column.default_val else {
          return None;
        };
        is_nextval_default(expr.as_str()).then(|| (slot, *col, expr.to_string()))
      })
      .collect();
    Ok(Self {
      out_ty: cfg.out_ty.clone(),
      store: Rc::new(store),
      txn,
      input,
      cfg: Box::new(cfg),
      conflict: None,
      conflict_target: None,
      arbiter_index_li: Vec::new(),
      returning: None,
      auto_id: None,
      check: None,
      probe_li,
      col_source,
      nextval_slot_li,
      touched: HashSet::default(),
      written: HashSet::default(),
      correlated: None,
      inserted_cnt: 0,
      updated_cnt: 0,
      selected_cnt: 0,
      first_inserted_auto: None,
      source_li: None,
      source_cursor: 0,
      fk_prefetch_until: 0,
      returning_row_li: Vec::new(),
      returning_cursor: 0,
      cur_xid: 0,
      begun: false,
      before_update_fired: false,
      flushed: false,
      done: false,
      force_probe: false,
      unprobed_write: false,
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

  /// Forces a remote unique probe on the row path.
  #[must_use]
  pub fn with_force_probe(mut self, force_probe: bool) -> Self {
    self.force_probe = force_probe;
    self
  }

  /// Whether any row wrote a prewrite assertion that commit must verify.
  #[inline]
  pub const fn has_unprobed_write(&self) -> bool {
    self.unprobed_write
  }

  /// Installs rows already materialized by the caller instead of pulling an
  /// input operator, so a bounded COPY batch is not copied twice.
  #[must_use]
  pub fn with_source_row_li(mut self, row_li: Vec<DataRow>) -> Self {
    self.source_li = Some(row_li);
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
  pub fn with_auto_id(mut self, auto_id: DeferredAutoId<B>) -> Self {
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

  /// Rows this statement selected through `ON CONFLICT DO SELECT`.
  #[inline]
  pub const fn selected_cnt(&self) -> usize {
    self.selected_cnt
  }

  /// Restarts the input scan and the statement counters.
  pub fn reset(&mut self) -> Result<()> {
    self.input.reset()?;
    self.touched.clear();
    self.written.clear();
    self.inserted_cnt = 0;
    self.updated_cnt = 0;
    self.selected_cnt = 0;
    self.first_inserted_auto = None;
    self.source_li = None;
    self.source_cursor = 0;
    self.fk_prefetch_until = 0;
    self.returning_row_li.clear();
    self.returning_cursor = 0;
    self.cur_xid = 0;
    self.begun = false;
    self.before_update_fired = false;
    self.flushed = false;
    self.done = false;
    self.unprobed_write = false;
    Ok(())
  }

  /// Store handle the statement writes through.
  pub fn store_handle(&self) -> Rc<TableStore> {
    Rc::clone(&self.store)
  }

  /// Pulls the next batch through an explicit host implementation.
  ///
  /// The source materializes once under `work_mem`, rows stream through the
  /// write path one at a time, and `RETURNING` output drains in bounded
  /// batches instead of one chunk the size of the whole statement.
  pub async fn next_chunk_with_host<D: SqlDialect, P: SysViewHostSpi, H: DmlHostSpi<B>>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
    host: &mut H,
  ) -> Result<Option<DataChunk>> {
    if self.done {
      return Ok(None);
    }
    if !self.begun {
      cold_stack(self.begin_stmt(ctx, host)).await?;
    }
    let source_len = self.source_li.as_ref().map_or(0, Vec::len);
    // A multi-row statement may repeat a constrained value within one command,
    // so it keeps the batched remote probe that reports the first collision.
    let multi_insert = source_len > 1;
    let mut out = Vec::new();
    while self.source_cursor < source_len {
      ctx.checkpoint().await?;
      let remaining = source_len.saturating_sub(self.source_cursor);
      if remaining > 1
        && self.conflict.is_none()
        && self.auto_id.is_none()
        && self.nextval_slot_li.is_empty()
        && !self.has_text_default()
        && !host.has_before_insert_trigger()
        && !self.force_probe
        && cold_stack(self.run_insert_batch(ctx, host, &mut out)).await?
      {
        self.returning_row_li.append(&mut out);
        if pending_returning_row(&self.returning_row_li, self.returning_cursor)
          >= DEFAULT_CHUNK_ROW_CNT
        {
          return take_returning_batch(
            &mut self.returning_row_li,
            &mut self.returning_cursor,
            &self.out_ty,
            &mut self.done,
          );
        }
        continue;
      }
      if self.source_cursor >= self.fk_prefetch_until
        && remaining > 1
        && self.conflict.is_none()
        && !host.has_before_insert_trigger()
        && host.fk_enabled()
      {
        cold_stack(self.prefetch_fk_window(host, source_len)).await?;
      }
      let source_li = self
        .source_li
        .as_mut()
        .ok_or(Error::Invalid("insert source is missing"))?;
      let input_row = take(&mut source_li[self.source_cursor]);
      self.source_cursor = self.source_cursor.saturating_add(1);
      let mut value_li = self.supplied_li(&input_row);
      // The streaming `INSERT ... SELECT` path skips the embedding host's
      // materialization loop, so the executor coerces every supplied value
      // here. `VALUES` rows are already coerced and re-coercion is idempotent.
      for (col_id, value) in &mut value_li {
        *value = host.coerce_value(self.store.as_ref(), *col_id, value.clone())?;
      }
      let mut full_row = self.full_row(&value_li, host).await?;
      let default_nextval_li = self.nextval_slot_li.clone();
      let auto_missing = self.auto_id.as_ref().is_some_and(|auto| {
        let auto_col = self.cfg.table_col_li.get(auto.col).copied();
        auto_col.is_none_or(|auto_col| {
          value_li
            .iter()
            .all(|(col, value)| *col != auto_col || value.is_null())
        })
      });
      let defer = self.auto_id.as_ref().is_some_and(|auto| {
        host.defer_auto_id(
          auto,
          self.conflict.as_deref(),
          self.conflict_target.as_deref(),
          &self.cfg.table_col_li,
          &self.cfg.pk_col_li,
        )
      });
      let auto_defer = auto_missing && defer;
      // Defaults that may wait for the arbiter probe keep a `NULL` placeholder
      // while the probe runs; every other nextval default is evaluated before
      // the first probe.
      let mut deferred_default_li = Vec::new();
      let mut eager_default_li = Vec::new();
      for entry in &default_nextval_li {
        if host.defer_default(
          self.conflict.as_deref(),
          self.conflict_target.as_deref(),
          &self.cfg.table_col_li,
          &self.cfg.pk_col_li,
          entry.1,
        ) {
          if let Some(slot) = full_row.get_mut(entry.0) {
            *slot = OwnedDatum::Null;
          }
          deferred_default_li.push((*entry).clone());
        } else {
          eager_default_li.push((*entry).clone());
        }
      }
      // A table with only deferrable defaults must also probe before it
      // consumes a sequence value, even when no identity column is deferred.
      let delayed = auto_defer || !deferred_default_li.is_empty();
      let mut allocated = None;
      let routed;
      let conflict;
      let probed_remote;
      if !delayed {
        if self.auto_id.is_some() {
          allocated = cold_stack(self.allocate_auto_id(&mut value_li, &mut full_row, ctx)).await?;
        }
        if !eager_default_li.is_empty() {
          cold_stack(eval_default_nextval_li(
            &eager_default_li,
            &mut full_row,
            host,
            self.store.as_ref(),
          ))
          .await?;
        }
        let view = (self.store.as_ref(), self.cfg.table_col_li.as_slice());
        if matches!(
          cold_stack(host.before_row(DmlEvent::Insert, &mut full_row, None, view)).await?,
          BeforeOutcome::Skip
        ) {
          if let Some(id) = allocated
            && let Some(auto_id) = &self.auto_id
          {
            auto_id.cache.try_rollback_last(auto_id.key, id);
          }
          continue;
        }
        cold_stack(host.compute_generated_col_li(DmlEvent::Insert, &mut full_row, view)).await?;
        // Routing precedes the probe so the arbiter is read from the child
        // partition the row is actually written to.
        routed = host.route_partition(DmlEvent::Insert, &full_row, view)?;
        // A plain single-row insert skips the remote probe: the local overlay
        // catches an in-transaction duplicate and `Assertion::NotExist` catches
        // a committed one. A routed child keeps the probe because its own
        // unique descriptors may differ from the parent's.
        let probe_remote =
          multi_insert || routed.is_some() || self.conflict.is_some() || self.force_probe;
        probed_remote = probe_remote;
        conflict =
          cold_stack(self.find_conflict(host, &full_row, routed.as_ref(), probe_remote, ctx))
            .await?;
      } else {
        probed_remote = true;
        let Some(prep) = hio_exec::cold_pin(|| {
          self.prepare_delayed_row(
            host,
            ctx,
            DelayedRowReq {
              value_li: &mut value_li,
              full_row,
              eager_default_li: &eager_default_li,
              deferred_default_li: &deferred_default_li,
              auto_defer,
            },
          )
        })
        .await?
        else {
          continue;
        };
        full_row = prep.full_row;
        routed = prep.routed;
        conflict = prep.conflict;
        allocated = prep.allocated;
      }
      if let Some((existing_handle, fresh)) = conflict {
        if let Some(id) = allocated
          && let Some(auto_id) = &self.auto_id
        {
          auto_id.cache.try_rollback_last(auto_id.key, id);
        }
        cold_stack(self.handle_insert_conflict(
          host,
          ctx,
          InsertConflictReq {
            existing_handle,
            fresh,
            full_row: &full_row,
            routed: routed.as_ref(),
          },
          &mut out,
        ))
        .await?;
        self.returning_row_li.append(&mut out);
        if pending_returning_row(&self.returning_row_li, self.returning_cursor)
          >= DEFAULT_CHUNK_ROW_CNT
        {
          return take_returning_batch(
            &mut self.returning_row_li,
            &mut self.returning_cursor,
            &self.out_ty,
            &mut self.done,
          );
        }
        continue;
      }
      if !probed_remote {
        self.unprobed_write = true;
      }
      cold_stack(self.apply_insert_row(
        host,
        ctx,
        ApplyInsertReq {
          full_row: &full_row,
          routed: routed.as_ref(),
          pre_handle: None,
          allocated,
        },
        &mut out,
      ))
      .await?;
      if !out.is_empty() {
        self.returning_row_li.append(&mut out);
        if pending_returning_row(&self.returning_row_li, self.returning_cursor)
          >= DEFAULT_CHUNK_ROW_CNT
        {
          return take_returning_batch(
            &mut self.returning_row_li,
            &mut self.returning_cursor,
            &self.out_ty,
            &mut self.done,
          );
        }
      }
    }
    if !self.flushed {
      self.flushed = true;
      let mut event_li = Vec::with_capacity(2);
      if self.updated_cnt > 0 {
        event_li.push(DmlEvent::Update);
      }
      event_li.push(DmlEvent::Insert);
      cold_stack(host.after_stmt_li(&event_li)).await?;
      return take_returning_batch(
        &mut self.returning_row_li,
        &mut self.returning_cursor,
        &self.out_ty,
        &mut self.done,
      );
    }
    self.done = true;
    take_returning_batch(
      &mut self.returning_row_li,
      &mut self.returning_cursor,
      &self.out_ty,
      &mut self.done,
    )
  }

  /// Initializes statement transaction state and materializes the input rows.
  #[inline(never)]
  async fn begin_stmt<D: SqlDialect, P: SysViewHostSpi, H: DmlHostSpi<B>>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
    host: &mut H,
  ) -> Result<()> {
    self.begun = true;
    ensure_writable(&self.store)?;
    cold_stack(host.before_stmt(DmlEvent::Insert)).await?;
    // Materialize the source before mutating the target so a self-referencing
    // `INSERT INTO t SELECT ... FROM t` never observes its own writes.
    if self.source_li.is_none() {
      let source_li =
        cold_stack(collect_work_mem_async(&mut self.input, ctx, ctx.work_mem)).await?;
      self.source_li = Some(source_li);
    }
    if self.source_li.as_ref().is_some_and(|li| !li.is_empty()) {
      self.cur_xid = {
        ctx.checkpoint().await?;
        let mut txn = self.txn.lease().map_err(Error::from)?;
        ensure_txn_xid(&mut txn).await?
      };
    }
    Ok(())
  }

  /// Prefetches one bounded FK parent-key window for multi-row inserts.
  #[inline(never)]
  async fn prefetch_fk_window<H: DmlHostSpi<B>>(
    &mut self,
    host: &mut H,
    source_len: usize,
  ) -> Result<()> {
    let Some(source_li) = self.source_li.as_ref() else {
      return Ok(());
    };
    let end = self
      .source_cursor
      .saturating_add(INSERT_PROBE_BATCH_ROW_CAP)
      .min(source_len);
    let window: Vec<&[OwnedDatum]> = source_li[self.source_cursor..end]
      .iter()
      .map(Vec::as_slice)
      .collect();
    let view = (self.store.as_ref(), self.cfg.col_li.as_slice());
    cold_stack(host.prefetch_fk_batch(DmlEvent::Insert, &window, view)).await?;
    self.fk_prefetch_until = end;
    Ok(())
  }

  /// Applies `ON CONFLICT` handling and fires statement-level `BEFORE UPDATE` once.
  #[inline(never)]
  async fn handle_insert_conflict<D: SqlDialect, P: SysViewHostSpi, H: DmlHostSpi<B>>(
    &mut self,
    host: &mut H,
    ctx: &mut ExecContext<D, P, B>,
    req: InsertConflictReq<'_>,
    out: &mut Vec<DataRow>,
  ) -> Result<()> {
    let Some(conflict_spec) = self.conflict.clone() else {
      return Err(Error::DuplicateKey);
    };
    if !self.before_update_fired
      && matches!(conflict_spec.action, ConflictActionSpec::Update { .. })
    {
      self.before_update_fired = true;
      cold_stack(host.before_stmt(DmlEvent::Update)).await?;
    }
    hio_exec::cold_pin(|| {
      self.apply_conflict(
        host,
        ConflictApply {
          hit: ConflictHit {
            spec: &conflict_spec,
            handle: &req.existing_handle,
            fresh: &req.fresh,
          },
          proposed_row: req.full_row,
          routed: req.routed,
        },
        out,
        ctx,
      )
    })
    .await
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

  /// Materializes the table row, resolving every omitted column default
  /// through the unified host evaluation instead of storing raw SQL text.
  ///
  /// `DEFAULT nextval(...)` columns stay `NULL` here: the eager or deferred
  /// sequence flow overwrites their slot once the arbiter probe decides.
  #[inline(never)]
  async fn full_row<H: DmlHostSpi<B>>(
    &self,
    value_li: &[(ColId, OwnedDatum)],
    host: &mut H,
  ) -> Result<DataRow> {
    let mut out = Vec::with_capacity(self.col_source.len());
    for source in &self.col_source {
      let value = match source {
        InsertColSource::Supplied(slot) => value_li[*slot].1.clone(),
        InsertColSource::Generated => OwnedDatum::Null,
        InsertColSource::Default(col_id, stored) => {
          let deferred_nextval = self.nextval_slot_li.iter().any(|(_, col, _)| col == col_id);
          if deferred_nextval {
            OwnedDatum::Null
          } else {
            match stored {
              Some(OwnedDatum::Text(_)) => {
                cold_stack(eval_default_cell(
                  host,
                  &self.store,
                  *col_id,
                  stored.as_ref(),
                ))
                .await?
              }
              Some(default) => host.coerce_value(&self.store, *col_id, default.clone())?,
              None => host.coerce_value(&self.store, *col_id, OwnedDatum::Null)?,
            }
          }
        }
      };
      out.push(value);
    }
    Ok(out)
  }

  async fn allocate_auto_id<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    value_li: &mut Vec<(ColId, OwnedDatum)>,
    full_row: &mut DataRow,
    ctx: &mut ExecContext<D, P, B>,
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
        // `rebase_budget` already advances the slot to `watermark + 1`, so the
        // explicit identifier is the watermark and not one past it.
        let budget = ctx.budget;
        ctx
          .race(
            auto_id
              .cache
              .rebase_budget(auto_id.key, auto_id.kind, id, now_ms(), budget),
          )
          .await??;
      }
      return Ok(None);
    }
    let budget = ctx.budget;
    let id = ctx
      .race(
        auto_id
          .cache
          .alloc_one_budget(auto_id.key, auto_id.kind, now_ms(), budget),
      )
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

  async fn push_returning<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    out: &mut Vec<DataRow>,
    old_row: &[OwnedDatum],
    new_row: &[OwnedDatum],
    tail: ReturningTail<'_>,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    push_returning_row(out, self.returning.as_deref(), old_row, new_row, tail, ctx).await
  }
}

include!("insert_batch.rs");

impl<B: KvStore> ExecutorMeta for InsertExec<B> {
  fn name(&self) -> &'static str {
    "Insert"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}
