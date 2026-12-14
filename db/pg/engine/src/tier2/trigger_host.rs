//! Trigger host adapter and row bridge helpers.

use anydb_engine_spi::SessionIdentity;
use anydb_exec::DataRow;
use anydb_pg_err::SQLSTATE_INTERNAL_ERROR;
use anydb_trigger::TransitionIter;

use super::*;

/// Extracts the host failure from one trigger-runner failure.
pub(crate) fn trigger_host_error(err: TriggerError<Tier2Error>) -> Tier2Error {
  match err {
    TriggerError::Host(err) => err,
    // The trigger engine already classifies its faults, so the SQLSTATE of a
    // recursion or cancellation failure must reach the client unchanged.
    TriggerError::Engine(err) => Tier2Error::sql(err.sqlstate(), err.to_string()),
  }
}

/// Host bridging trigger dispatch to compiled PL/pgSQL functions and SQL execution.
pub(crate) struct TriggerHostImpl<'a, B: KvClient> {
  /// Owning tier-2 state, resolving trigger functions through its index.
  pub(crate) state: &'a Tier2State<B>,
  /// Transactional SQL host.
  pub(crate) host: &'a mut EmbedRoutineHost<B>,
  /// Declarative partition registry.
  pub(crate) part_map: &'a RefCell<PartMap>,
  /// Target relation metadata.
  pub(crate) meta: &'a TableMeta,
  /// Number of trigger functions invoked.
  pub(crate) fired: u64,
  /// Cooperative cancellation token of the statement.
  pub(crate) abort: Option<AbortToken>,
  /// Deadline budget of the statement.
  pub(crate) budget: TimeoutBudget,
}

/// Scoped invoker state of one trigger invocation.
///
/// The guard owns every transient mutation of the routine host: the
/// `SECURITY DEFINER` identity switch and the mounted transition-table
/// aliases. [`Drop`] always undoes both, so cancelling the invocation future
/// at an await point or unwinding through a panic restores the invoker state
/// instead of leaking the definer identity into later rows or statements.
struct InvokerGuard<'a, B: KvClient> {
  /// Leased routine host the guarded invocation runs against.
  host: &'a mut EmbedRoutineHost<B>,
  /// Saved invoker identity of an active definer switch.
  saved: Option<(SessionIdentity, bool)>,
  /// Mounted transition-table aliases, unmounted in reverse mount order.
  mounted: Vec<String>,
}

impl<'a, B: KvClient> InvokerGuard<'a, B> {
  /// Mounts the transition tables and enters a definer routine's owner.
  ///
  /// Every partial step is already visible on the guard, so any failure of
  /// the later steps unwinds through the caller's `?` and [`Drop`] rolls the
  /// earlier ones back.
  async fn enter<S: TransitionSpill>(
    host: &'a mut EmbedRoutineHost<B>,
    meta: &TableMeta,
    transition: Option<&TransitionTable<'_, S>>,
    func: &CompiledFunction,
    sig_text: &str,
    budget: TimeoutBudget,
  ) -> Result<Self, Tier2Error> {
    let mut guard = Self {
      host,
      saved: None,
      mounted: Vec::new(),
    };
    guard.mount_transition_li(meta, transition).await?;
    if func.security_definer {
      let saved = (guard.host.auth.clone(), guard.host.bypass_rls);
      let (auth, bypass) = definer_identity(
        guard.host.engine.as_ref(),
        &saved.0,
        sig_text,
        guard.host.stmt_now_micro,
        budget,
      )
      .await
      .map_err(|diag| Tier2Error::sql(diag.sqlstate, diag.message))?;
      guard.saved = Some(saved);
      guard.host.switch_identity(&auth, bypass);
    }
    Ok(guard)
  }

  /// Mounts one transition-table alias pair, recording each alias as soon as
  /// it is mounted so a later failure unmounts the earlier ones.
  async fn mount_transition_li<S: TransitionSpill>(
    &mut self,
    meta: &TableMeta,
    transition: Option<&TransitionTable<'_, S>>,
  ) -> Result<(), Tier2Error> {
    let Some(tbl) = transition else {
      return Ok(());
    };
    if let Some(alias) = tbl.old_alias().map(str::to_owned)
      && let Some(mut iter) = tbl.old_row_iter()
    {
      let row_li = drain_row_li(&mut iter).await?;
      self.host.mount_transition_table(&alias, meta, row_li);
      self.mounted.push(alias);
    }
    if let Some(alias) = tbl.new_alias().map(str::to_owned)
      && let Some(mut iter) = tbl.new_row_iter()
    {
      let row_li = drain_row_li(&mut iter).await?;
      self.host.mount_transition_table(&alias, meta, row_li);
      self.mounted.push(alias);
    }
    Ok(())
  }

  /// Exclusive access to the leased host during the guarded invocation.
  fn host_mut(&mut self) -> &mut EmbedRoutineHost<B> {
    self.host
  }
}

impl<B: KvClient> Drop for InvokerGuard<'_, B> {
  fn drop(&mut self) {
    for alias in self.mounted.drain(..).rev() {
      self.host.unmount_transition_table(&alias);
    }
    if let Some((auth, bypass)) = self.saved.take() {
      self.host.switch_identity(&auth, bypass);
    }
  }
}

impl<B: KvClient> TriggerHostImpl<'_, B> {
  /// Resolves one trigger's compiled function by its registered name.
  fn find_func(&mut self, trigger: &TriggerMeta) -> Result<(String, CompiledFunction), Tier2Error> {
    find_trigger_func(
      self.state,
      self.meta.tenant_id,
      self.meta.db_id,
      trigger.function.as_str(),
    )
    .ok_or_else(|| {
      Tier2Error::message(format!(
        "trigger function \"{}\" does not exist",
        trigger.function
      ))
    })
  }
}

/// Materializes one spill-backed transition iterator into owned rows.
async fn drain_row_li<S: TransitionSpill>(
  iter: &mut TransitionIter<'_, S>,
) -> Result<Vec<DataRow>, Tier2Error> {
  let mut row_li = Vec::new();
  while let Some(item) = iter.next_row().await {
    let img = item.map_err(|err| Tier2Error::message(err.to_string()))?;
    row_li.push(img.into_owned().val_li);
  }
  Ok(row_li)
}

impl<B: KvClient> TriggerHost for TriggerHostImpl<'_, B> {
  type Error = Tier2Error;

  async fn checkpoint(&mut self) -> Result<(), Self::Error> {
    if self.abort.as_ref().is_some_and(AbortToken::is_aborted) {
      return Err(Tier2Error::message(
        "canceling statement due to user request",
      ));
    }
    if let Some(kind) = self.budget.expired_kind(Instant::now()) {
      return Err(Tier2Error::message(kind.message()));
    }
    Ok(())
  }

  async fn eval_when(
    &mut self,
    expr: &str,
    old: Option<&RowImage>,
    new: Option<&RowImage>,
  ) -> Result<bool, Self::Error> {
    let val = self
      .host
      .eval_row_expr(self.meta, expr, old, new)
      .map_err(Tier2Error::from_pl)?;
    Ok(matches!(val, OwnedDatum::Bool(true)))
  }

  async fn invoke_row<S: TransitionSpill>(
    &mut self,
    _meta: &TableMeta,
    trigger: &TriggerMeta,
    _event: Event,
    row: RowView<'_>,
    transition: Option<&TransitionTable<'_, S>>,
  ) -> Result<Option<RowImage>, Self::Error> {
    let (sig_text, func) = self.find_func(trigger)?;
    let cfg = CallCfg {
      top_level: false,
      explicit_txn: self.host.explicit_txn,
      trigger: true,
    };
    let mut guard = InvokerGuard::enter(
      &mut *self.host,
      self.meta,
      transition,
      &func,
      &sig_text,
      self.budget,
    )
    .await?;
    let outcome = if func.ret == RetKind::Trigger {
      let old_rec = row.old.map(|img| row_image_to_record(self.meta, img));
      let new_rec = row.new.map(|img| row_image_to_record(self.meta, img));
      let result = Box::pin(invoke_trigger_async(
        &func,
        guard.host_mut(),
        old_rec,
        new_rec,
        cfg,
      ))
      .await;
      result.map_err(Tier2Error::from_pl).map(|invoked| {
        let image = invoked
          .record
          .map(|rec| record_image(self.meta, row.new.or(row.old), rec));
        self.fired = self.fired.saturating_add(1);
        image
      })
    } else {
      let result = Box::pin(invoke_async(&func, guard.host_mut(), &[], cfg)).await;
      result.map_err(Tier2Error::from_pl).map(|invoked| {
        let suppressed = matches!(
          (func.ret, &invoked.scalar),
          (_, Some(OwnedDatum::Bool(false) | OwnedDatum::Int4(0)))
            | (RetKind::Scalar, Some(OwnedDatum::Null))
        );
        self.fired = self.fired.saturating_add(1);
        if suppressed { None } else { row.new.cloned() }
      })
    };
    drop(guard);
    outcome
  }

  async fn invoke_statement<S: TransitionSpill>(
    &mut self,
    _meta: &TableMeta,
    trigger: &TriggerMeta,
    _event: Event,
    transition: Option<&TransitionTable<'_, S>>,
  ) -> Result<(), Self::Error> {
    let (sig_text, func) = self.find_func(trigger)?;
    let cfg = CallCfg {
      top_level: false,
      explicit_txn: self.host.explicit_txn,
      trigger: true,
    };
    let mut guard = InvokerGuard::enter(
      &mut *self.host,
      self.meta,
      transition,
      &func,
      &sig_text,
      self.budget,
    )
    .await?;
    let result = if func.ret == RetKind::Trigger {
      Box::pin(invoke_trigger_async(
        &func,
        guard.host_mut(),
        None,
        None,
        cfg,
      ))
      .await
    } else {
      Box::pin(invoke_async(&func, guard.host_mut(), &[], cfg)).await
    };
    let outcome = result.map_err(Tier2Error::from_pl).map(|_| {
      self.fired = self.fired.saturating_add(1);
    });
    drop(guard);
    outcome
  }

  async fn recompute_generated(
    &mut self,
    meta: &TableMeta,
    row: &mut RowImage,
  ) -> Result<(), Self::Error> {
    recompute_generated_with_host(meta, row, self.host)
  }

  async fn check_expr(&mut self, expr_raw: &[u8], row: &RowImage) -> Result<bool, Self::Error> {
    // A constraint expression is stored by this engine itself, so bytes that
    // are not UTF-8 mean a corrupt catalog rather than a pass-through check.
    let expr_sql = str::from_utf8(expr_raw).map_err(|_| {
      Tier2Error::sql(
        SQLSTATE_INTERNAL_ERROR,
        "check constraint expression is not valid UTF-8",
      )
    })?;
    let val = self
      .host
      .eval_row_expr(self.meta, expr_sql, None, Some(row))
      .map_err(Tier2Error::from_pl)?;
    Ok(!matches!(val, OwnedDatum::Bool(false)))
  }

  async fn index_entry(
    &mut self,
    _index: &IndexMeta,
    _row: &RowImage,
  ) -> Result<Option<IndexEntry>, Self::Error> {
    Ok(None)
  }

  async fn route_partition(
    &mut self,
    meta: &TableMeta,
    row: &RowImage,
  ) -> Result<Option<TableId>, Self::Error> {
    let part_map = self.part_map.borrow();
    let Some(entry) = part_map.get(&part_key(meta.tenant_id, meta.db_id, meta.name.as_str()))
    else {
      return Ok(None);
    };
    let mut key_tuple = Vec::with_capacity(entry.key_col_li.len());
    for cid in &entry.key_col_li {
      let Some(datum) = row.get(meta, *cid) else {
        return Ok(None);
      };
      let Some(pv) = datum_to_part_value(datum) else {
        return Ok(None);
      };
      key_tuple.push(pv);
    }
    let part = entry
      .dir
      .route(&[key_tuple])
      .map_err(|err| Tier2Error::message(err.to_string()))?;
    Ok(Some(TableId::new(part.table_id)))
  }
}

pub(crate) fn row_image_to_record(meta: &TableMeta, img: &RowImage) -> Record {
  let mut col_li = Vec::new();
  let mut val_li = Vec::new();
  for (ord, col) in meta.column_li.iter().enumerate() {
    if col.dropped {
      continue;
    }
    col_li.push(col.name.as_str().to_ascii_lowercase());
    val_li.push(img.val_li.get(ord).cloned().unwrap_or(OwnedDatum::Null));
  }
  Record {
    col_li: Rc::new(col_li),
    val_li,
  }
}

pub(crate) fn record_image(meta: &TableMeta, base: Option<&RowImage>, rec: Record) -> RowImage {
  let mut val_li = base
    .map(|img| img.val_li.clone())
    .unwrap_or_else(|| vec![OwnedDatum::Null; meta.column_li.len()]);
  if val_li.len() < meta.column_li.len() {
    val_li.resize(meta.column_li.len(), OwnedDatum::Null);
  }
  let live_ord_li = meta
    .column_li
    .iter()
    .enumerate()
    .filter(|(_, col)| !col.dropped)
    .map(|(ord, _)| ord);
  for (ord, val) in live_ord_li.zip(rec.val_li) {
    val_li[ord] = val;
  }
  RowImage::new(val_li)
}

fn find_trigger_func<B: KvClient>(
  state: &Tier2State<B>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  name: &str,
) -> Option<(String, CompiledFunction)> {
  let lower = name.to_ascii_lowercase();
  let (qual, routine) = match lower.rsplit_once('.') {
    Some((s, r)) => (Some(s), r),
    None => (None, lower.as_str()),
  };
  let func_map = state.func_map.borrow();
  let mut best: Option<(FuncSigKey, &CompiledFunction)> = None;
  for key in state.func_sig_candidate_li(tenant_id, db_id, routine) {
    let Some(func) = func_map.get(&(tenant_id, db_id, key.clone())) else {
      continue;
    };
    if let Some(s) = qual
      && key.schema != s
    {
      continue;
    }
    let replace = match &best {
      None => true,
      Some((b_key, b_func)) => {
        let is_trig = func.ret == RetKind::Trigger && b_func.ret != RetKind::Trigger;
        let same_trig = (func.ret == RetKind::Trigger) == (b_func.ret == RetKind::Trigger);
        is_trig
          || (same_trig && qual.is_none() && key.schema == "public" && b_key.schema != "public")
          || (same_trig && key.arg_ty_li.is_empty() && !b_key.arg_ty_li.is_empty())
      }
    };
    if replace {
      best = Some((key, func));
    }
  }
  best.map(|(key, func)| (key.sig_text(), func.clone()))
}
