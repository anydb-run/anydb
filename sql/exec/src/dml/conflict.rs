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

/// One row that conflicts with the proposed insert.
pub(crate) struct ConflictHit<'a> {
  /// Bound conflict clause.
  pub spec: &'a ConflictSpec,
  /// Existing conflicting row handle.
  pub handle: &'a Handle,
  /// Latest committed payload of that row, read under the lock.
  pub fresh: &'a FreshRow,
}

/// One conflict action to apply plus the row context it was probed with.
pub(crate) struct ConflictApply<'a> {
  /// Conflicting row and its bound clause.
  pub hit: ConflictHit<'a>,
  /// Proposed row that triggered the conflict.
  pub proposed_row: &'a [OwnedDatum],
  /// Child partition the proposed row was probed in.
  pub routed: Option<&'a PartitionTarget>,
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
  /// Unique indexes inferred for an expression arbiter.
  arbiter_index_li: Vec<IndexId>,
  returning: Option<Box<ReturningSpec>>,
  auto_id: Option<Box<DeferredAutoId>>,
  check: Option<Box<Predicate>>,
  probe_li: Vec<UniqueProbe>,
  /// Handles already replaced by this statement's conflict action.
  touched: HashSet<Vec<u8>>,
  /// Handles this statement has already inserted; a later `DO UPDATE` that
  /// reaches one of them must raise `21000`.
  written: HashSet<Vec<u8>>,
  /// Correlated subqueries re-evaluated against each locked row.
  correlated: Option<Box<DmlCorrelatedSubquery>>,
  /// Rows that were inserted by the statement.
  inserted_cnt: usize,
  /// Rows replaced by the conflict action of the statement.
  updated_cnt: usize,
  /// First generated identifier that reached the target as a new row.
  first_inserted_auto: Option<i64>,
  done: bool,
}

impl InsertExec {
  /// Restricts `ON CONFLICT` to the unique indexes inferred for an expression
  /// arbiter such as `ON CONFLICT ((lower(email)))`.
  #[must_use]
  pub fn with_arbiter_index_li(mut self, mut index_li: Vec<IndexId>) -> Self {
    index_li.sort_unstable();
    index_li.dedup();
    self.arbiter_index_li = index_li;
    self
  }

  /// Attaches the correlated subqueries re-evaluated against every locked row.
  #[must_use]
  pub fn with_correlated(mut self, corr: DmlCorrelatedSubquery) -> Self {
    self.correlated = Some(Box::new(corr));
    self
  }

  /// Locks the primary key and every maintained unique index key of the
  /// proposed row, then probes the arbiter before any other constraint.
  ///
  /// Locking before the probe closes the race between an optimistic probe and
  /// a concurrent committer: the lock either waits for that transaction or
  /// returns its committed index entry.
  async fn find_conflict<D: SqlDialect, P: SysViewHostSpi, H: DmlHostSpi>(
    &self,
    host: &H,
    full_row: &DataRow,
    routed: Option<&PartitionTarget>,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<Option<(Handle, FreshRow)>> {
    let (store, projection, pk_col_li): (&TableStore, &[ColId], Vec<ColId>) = match routed {
      Some(target) => (
        &target.store,
        target.projection.as_slice(),
        remap_pk_col_li(
          &self.cfg.table_col_li,
          &target.projection,
          &self.cfg.pk_col_li,
        ),
      ),
      None => (
        self.store.as_ref(),
        self.cfg.table_col_li.as_slice(),
        self.cfg.pk_col_li.clone(),
      ),
    };
    // A primary-key-less table gets its handle when the row is finally
    // written, so the probe never allocates a synthetic row id it may discard.
    let handle = if pk_col_li.is_empty() {
      None
    } else if routed.is_some() {
      Some(handle_of_row(store, projection, full_row, &pk_col_li)?)
    } else {
      Some(host.resolve_handle(&self.cfg.table_col_li, full_row, &self.cfg.pk_col_li)?)
    };
    let owned_probe;
    let probe_li = if routed.is_some() {
      owned_probe = compile_probe_li(store, projection)?;
      owned_probe.as_slice()
    } else {
      self.probe_li.as_slice()
    };
    let probe_slot_li = unique_probe_key_slot_li(probe_li, projection, full_row)?;
    let mut key_li = Vec::with_capacity(
      usize::from(handle.is_some()).saturating_add(probe_slot_li.iter().flatten().count()),
    );
    if let Some(handle) = &handle {
      key_li.push(store.row_key(handle));
    }
    key_li.extend(probe_slot_li.iter().flatten().cloned());
    let mut txn = ctx.race(self.txn.lock()).await?;
    // Pin the child descriptor version before any probe or write reaches it.
    if let Some(target) = routed {
      txn.set_schema_fence(target.fence);
    }
    // One batched lock-and-fetch closes the optimistic-probe race and returns
    // the committed payload of every candidate at once.
    let raw_li = if key_li.is_empty() {
      Vec::new()
    } else if txn.can_pipeline() {
      ctx
        .race(txn.batch_get(&key_li))
        .await?
        .map_err(Error::Store)?
    } else {
      ctx
        .race(txn.batch_get_for_update(&key_li, LockStrength::Update, LockWait::Block))
        .await?
        .map_err(Error::Store)?
    };
    let pk_key_cnt = usize::from(handle.is_some());
    let pk_raw = pk_key_cnt
      .eq(&1)
      .then(|| raw_li.first().cloned().flatten())
      .flatten();
    // Align the fetched payloads one-to-one with the probe list: a probe that
    // produced no key contributes a `None` slot but no lock key, so a plain
    // skip would shift every later probe.
    let mut probe_raw_li = Vec::with_capacity(probe_slot_li.len());
    let mut cursor = pk_key_cnt;
    for slot in &probe_slot_li {
      if slot.is_some() {
        probe_raw_li.push(raw_li.get(cursor).cloned().flatten());
        cursor = cursor.saturating_add(1);
      } else {
        probe_raw_li.push(None);
      }
    }
    let prefetch = PrefetchedKeyLi {
      probe_raw_li: &probe_raw_li,
    };
    let column_arbiter = self
      .conflict_target
      .as_deref()
      .filter(|col_li| !col_li.is_empty());
    let mut sorted_pk = pk_col_li.clone();
    sorted_pk.sort_unstable();
    sorted_pk.dedup();
    let pk_arbiter = match column_arbiter {
      None => self.arbiter_index_li.is_empty(),
      Some(col_li) => self.arbiter_index_li.is_empty() && col_li == sorted_pk.as_slice(),
    };
    let arbiter = match column_arbiter {
      Some(col_li) if self.arbiter_index_li.is_empty() => ArbiterFilter::Column(col_li),
      _ if !self.arbiter_index_li.is_empty() => ArbiterFilter::Index(&self.arbiter_index_li),
      _ => ArbiterFilter::All,
    };
    // The arbiter is probed first: a match skips the whole insert, so an
    // unrelated constraint that would also conflict is never reached.
    if pk_arbiter
      && let Some(handle) = &handle
      && let Some(raw) = pk_raw.clone()
    {
      let fresh = fresh_from_raw(store, raw, projection)?;
      return Ok(Some((handle.clone(), fresh)));
    }
    if let Some(found) = unique_conflict_detail(
      store,
      &mut txn,
      ConflictProbe {
        probe_li,
        own_handle: None,
        row: (full_row, projection),
        locked: true,
        prefetch: Some(&prefetch),
        arbiter,
      },
      ctx,
    )
    .await?
    {
      return Ok(Some((found.0, found.1)));
    }
    if column_arbiter.is_none() && self.arbiter_index_li.is_empty() {
      // A targetless conflict clause absorbs any constraint; there is no
      // remaining non-arbiter constraint to report.
      return Ok(None);
    }
    // No arbiter matched. Any other unique violation is a real `23505`.
    if !pk_arbiter
      && handle.is_some()
      && pk_raw.is_some()
    {
      return Err(Error::DuplicateKey);
    }
    let non_arbiter = match column_arbiter {
      Some(col_li) if self.arbiter_index_li.is_empty() => ArbiterFilter::NonColumn(col_li),
      _ if !self.arbiter_index_li.is_empty() => ArbiterFilter::NonIndex(&self.arbiter_index_li),
      _ => ArbiterFilter::All,
    };
    if unique_conflict_detail(
      store,
      &mut txn,
      ConflictProbe {
        probe_li,
        own_handle: None,
        row: (full_row, projection),
        locked: true,
        prefetch: Some(&prefetch),
        arbiter: non_arbiter,
      },
      ctx,
    )
    .await?
    .is_some()
    {
      return Err(Error::DuplicateKey);
    }
    Ok(None)
  }

  async fn apply_conflict<D: SqlDialect, P: SysViewHostSpi, H: DmlHostSpi>(
    &mut self,
    host: &mut H,
    apply: ConflictApply<'_>,
    out: &mut Vec<DataRow>,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<()> {
    let ConflictApply {
      hit,
      proposed_row,
      routed,
    } = apply;
    let ConflictHit {
      spec: conflict,
      handle,
      fresh,
    } = hit;
    let (store, projection, pk_col_li): (&TableStore, &[ColId], Vec<ColId>) = match routed {
      Some(target) => (
        &target.store,
        target.projection.as_slice(),
        remap_pk_col_li(
          &self.cfg.table_col_li,
          &target.projection,
          &self.cfg.pk_col_li,
        ),
      ),
      None => (
        self.store.as_ref(),
        self.cfg.table_col_li.as_slice(),
        self.cfg.pk_col_li.clone(),
      ),
    };
    // Keep the probe list owned so later `self` mutations never overlap a
    // borrow of the executor's cached probes.
    let probe_li = if routed.is_some() {
      compile_probe_li(store, projection)?
    } else {
      self.probe_li.clone()
    };
    // The lock returned the latest committed payload, so the conflict action
    // is re-evaluated against that row rather than an earlier snapshot read.
    let existing_row = fresh.row.as_slice();
    let mut combined = Vec::with_capacity(existing_row.len() + proposed_row.len());
    combined.extend_from_slice(existing_row);
    combined.extend_from_slice(proposed_row);
    if let Some(corr) = &mut self.correlated {
      corr.refresh(ctx, &combined).await?;
    }
    if let Some(filter) = &conflict.using_filter
      && !eval_pred_row(ctx, filter, &combined).await?
    {
      return Err(Error::PolicyViolation);
    }
    let cur_xid = {
      let txn = ctx.race(self.txn.lock()).await?;
      txn_xid(&txn)
    };
    match &conflict.action {
      ConflictActionSpec::Nothing => Ok(()),
      ConflictActionSpec::Update {
        set_li,
        where_clause,
      } => {
        if let Some(where_clause) = where_clause
          && !eval_pred_row(ctx, where_clause, &combined).await?
        {
          return Ok(());
        }
        let key = store.row_key(handle);
        // A row inserted earlier by this same statement cannot be replaced by
        // a later conflicting input; PostgreSQL reports it as a second update.
        if self.written.contains(&key) {
          return Err(Error::MultipleUpdateMatch);
        }
        if !conflict.allow_repeat_update && !self.touched.insert(key) {
          return Err(Error::DuplicateConflictRow);
        }
        let mut updated = existing_row.to_vec();
        for (col, expr) in set_li {
          let value = eval_expr_row(ctx, expr, &combined).await?;
          if let Some(slot) = updated.get_mut(*col) {
            *slot = value;
          }
        }
        if conflict.skip_unchanged_update && updated.as_slice() == existing_row {
          return Ok(());
        }
        if matches!(
          host.before_row(DmlEvent::Update, &mut updated).await?,
          BeforeOutcome::Skip
        ) {
          return Ok(());
        }
        host
          .compute_generated_col_li(DmlEvent::Update, &mut updated)
          .await?;
        if !host
          .validate_check_constraint_li(DmlEvent::Update, &updated)
          .await?
        {
          return Err(Error::Invalid("check constraint violated"));
        }
        host.validate_row(projection, &updated)?;
        if let Some(corr) = &mut self.correlated {
          corr.refresh(ctx, &updated).await?;
        }
        if let Some(check) = &conflict.check
          && !eval_pred_row(ctx, check, &updated).await?
        {
          return Err(Error::PolicyViolation);
        }
        host
          .validate_fk(DmlEvent::Update, Some(existing_row), &updated)
          .await?;
        let dest = host.route_partition(DmlEvent::Update, &updated)?;
        let source_phys = store.meta().phys_table_id;
        let crossing = dest
          .as_ref()
          .is_some_and(|dest| dest.store.meta().phys_table_id != source_phys);
        let dest_store = if crossing {
          let dest = dest.as_ref().ok_or(Error::Invalid("partition route is missing"))?;
          let dest_full = dest.store.full_projection();
          let dest_row = project_into(&dest_full, &dest.projection, &updated, &dest.store);
          let dest_pk = remap_pk_col_li(projection, &dest.projection, &pk_col_li);
          let dest_probe_li = compile_probe_li(&dest.store, &dest_full)?;
          let new_handle = if dest_pk.is_empty() {
            host.resolve_handle(&dest_full, &dest_row, &dest_pk)?
          } else {
            handle_of_row(&dest.store, &dest_full, &dest_row, &dest_pk)?
          };
          let value_li: Vec<(ColId, OwnedDatum)> =
            dest_full.iter().copied().zip(dest_row.iter().cloned()).collect();
          let mut txn = ctx.race(self.txn.lock()).await?;
          txn.set_schema_fence(dest.fence);
          if fresh_row(&dest.store, &mut txn, &new_handle, &dest_full, ctx)
            .await?
            .is_some()
          {
            return Err(Error::DuplicateKey);
          }
          if unique_conflict(
            &dest.store,
            &mut txn,
            ConflictProbe {
              probe_li: &dest_probe_li,
              own_handle: Some(&new_handle),
              row: (&dest_row, &dest_full),
              locked: false,
              prefetch: None,
              arbiter: ArbiterFilter::All,
            },
            ctx,
          )
          .await?
          .is_some()
          {
            return Err(Error::DuplicateKey);
          }
          let deleted = ctx
            .race(store.delete_with_old(&mut txn, handle, Some(&fresh.raw)))
            .await?
            .map_err(Error::Store)?;
          if !deleted {
            return Ok(());
          }
          dest
            .store
            .insert(&mut txn, &new_handle, &value_li)
            .map_err(Error::Store)?;
          host
            .maintain_custom_index(
              DmlEvent::Delete,
              handle,
              store,
              Some(&fresh.row),
              &updated,
            )
            .await?;
          host
            .maintain_custom_index(
              DmlEvent::Insert,
              &new_handle,
              &dest.store,
              None,
              &dest_row,
            )
            .await?;
          &dest.store
        } else {
          let updated_handle = {
            let mut txn = ctx.race(self.txn.lock()).await?;
            replace_row(
              &ReplaceSpec {
                store,
                projection,
                pk_col_li: &pk_col_li,
                probe_li: &probe_li,
              },
              &mut txn,
              handle,
              &updated,
              fresh,
              ctx,
            )
            .await?
          };
          let Some(updated_handle) = updated_handle else {
            return Ok(());
          };
          host
            .maintain_custom_index(
              DmlEvent::Update,
              &updated_handle,
              store,
              Some(existing_row),
              &updated,
            )
            .await?;
          store
        };
        // The replacement succeeded, so the index now reflects a stored row.
        host
          .capture_transition_row(DmlEvent::Update, Some(existing_row), &updated)
          .await?;
        self.updated_cnt = self.updated_cnt.saturating_add(1);
        host
          .after_row(DmlEvent::Update, Some(existing_row), &updated)
          .await?;
        self.push_returning(
          out,
          existing_row,
          &updated,
          ReturningSys {
            table_oid: dest_store.meta().pg_oid,
            xmin: cur_xid,
            xmax: cur_xid,
          },
          ctx,
        )
        .await
      }
      ConflictActionSpec::Select { lock, where_clause } => {
        let key = store.row_key(handle);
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
          && !eval_pred_row(ctx, where_clause, &combined).await?
        {
          return Ok(());
        }
        self.push_returning(
          out,
          existing_row,
          existing_row,
          ReturningSys {
            table_oid: store.meta().pg_oid,
            xmin: cur_xid,
            xmax: 0,
          },
          ctx,
        )
        .await
      }
    }
  }
}

/// Reorders `row` from `from_proj` into the destination `to_proj` order,
/// filling columns the source does not carry from the destination catalog.
fn project_into(
  to_proj: &[ColId],
  from_proj: &[ColId],
  row: &[OwnedDatum],
  store: &TableStore,
) -> DataRow {
  to_proj
    .iter()
    .map(|col| {
      from_proj
        .iter()
        .position(|item| item == col)
        .and_then(|slot| row.get(slot).cloned())
        .or_else(|| {
          store
            .meta()
            .column(*col)
            .and_then(|column| column.default_val.clone())
        })
        .unwrap_or(OwnedDatum::Null)
    })
    .collect()
}
