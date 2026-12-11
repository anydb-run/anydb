//! Trigger host adapter and row bridge helpers.

use anydb_engine_spi::SessionIdentity;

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
  /// Registered routines, scoped by tenant and database.
  pub(crate) func_li: &'a RefCell<FuncMap>,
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

impl<B: KvClient> TriggerHostImpl<'_, B> {
  /// Switches the live host to a definer routine's owner and returns the
  /// caller identity to restore afterwards.
  async fn enter_definer(
    &mut self,
    security_definer: bool,
    sig_text: &str,
  ) -> Result<Option<(SessionIdentity, bool)>, Tier2Error> {
    if !security_definer {
      return Ok(None);
    }
    let saved = (self.host.auth.clone(), self.host.bypass_rls);
    let (auth, bypass) = definer_identity(
      self.host.engine.as_ref(),
      &saved.0,
      sig_text,
      self.host.stmt_now_micro,
      self.budget,
    )
    .await
    .map_err(|diag| Tier2Error::sql(diag.sqlstate, diag.message))?;
    self.host.switch_identity(&auth, bypass);
    Ok(Some(saved))
  }

  /// Restores the invoker identity after a definer routine returns or fails.
  fn leave_definer(&mut self, saved: Option<(SessionIdentity, bool)>) {
    if let Some((auth, bypass)) = saved {
      self.host.switch_identity(&auth, bypass);
    }
  }

  async fn invoke_row_inner(
    &mut self,
    trigger: &TriggerMeta,
    old: Option<&RowImage>,
    new: Option<&RowImage>,
  ) -> Result<Option<RowImage>, Tier2Error> {
    let (sig_text, func) = {
      let func_li = self.func_li.borrow();
      find_trigger_func(
        &func_li,
        self.meta.tenant_id,
        self.meta.db_id,
        trigger.function.as_str(),
      )
      .ok_or_else(|| {
        Tier2Error::message(format!(
          "trigger function \"{}\" does not exist",
          trigger.function
        ))
      })?
    };
    let cfg = CallCfg {
      top_level: false,
      explicit_txn: self.host.explicit_txn,
      trigger: true,
    };
    let saved = self.enter_definer(func.security_definer, &sig_text).await?;
    if func.ret == RetKind::Trigger {
      let old_rec = old.map(|img| row_image_to_record(self.meta, img));
      let new_rec = new.map(|img| row_image_to_record(self.meta, img));
      let result = Box::pin(invoke_trigger_async(
        &func, self.host, old_rec, new_rec, cfg,
      ))
      .await
      .map_err(Tier2Error::from_pl);
      self.leave_definer(saved);
      let result = result?;
      self.fired = self.fired.saturating_add(1);
      return Ok(
        result
          .record
          .map(|rec| record_image(self.meta, new.or(old), rec)),
      );
    }
    let result = Box::pin(invoke_async(&func, self.host, &[], cfg))
      .await
      .map_err(Tier2Error::from_pl);
    self.leave_definer(saved);
    let result = result?;
    self.fired = self.fired.saturating_add(1);
    let suppressed = matches!(
      (func.ret, &result.scalar),
      (_, Some(OwnedDatum::Bool(false) | OwnedDatum::Int4(0)))
        | (RetKind::Scalar, Some(OwnedDatum::Null))
    );
    if suppressed {
      return Ok(None);
    }
    Ok(new.cloned())
  }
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
    let mounted = mount_transition_li(self.host, self.meta, transition).await?;
    let res = self.invoke_row_inner(trigger, row.old, row.new).await;
    unmount_transition_li(self.host, &mounted);
    res
  }

  async fn invoke_statement<S: TransitionSpill>(
    &mut self,
    _meta: &TableMeta,
    trigger: &TriggerMeta,
    _event: Event,
    transition: Option<&TransitionTable<'_, S>>,
  ) -> Result<(), Self::Error> {
    let (sig_text, func) = {
      let func_li = self.func_li.borrow();
      find_trigger_func(
        &func_li,
        self.meta.tenant_id,
        self.meta.db_id,
        trigger.function.as_str(),
      )
      .ok_or_else(|| {
        Tier2Error::message(format!(
          "trigger function \"{}\" does not exist",
          trigger.function
        ))
      })?
    };
    let cfg = CallCfg {
      top_level: false,
      explicit_txn: self.host.explicit_txn,
      trigger: true,
    };
    let saved = self.enter_definer(func.security_definer, &sig_text).await?;
    let mounted = mount_transition_li(self.host, self.meta, transition).await?;
    let res = if func.ret == RetKind::Trigger {
      Box::pin(invoke_trigger_async(&func, self.host, None, None, cfg)).await
    } else {
      Box::pin(invoke_async(&func, self.host, &[], cfg)).await
    };
    unmount_transition_li(self.host, &mounted);
    self.leave_definer(saved);
    res.map_err(Tier2Error::from_pl)?;
    self.fired = self.fired.saturating_add(1);
    Ok(())
  }

  async fn recompute_generated(
    &mut self,
    meta: &TableMeta,
    row: &mut RowImage,
  ) -> Result<(), Self::Error> {
    recompute_generated_with_host(meta, row, self.host)
  }

  async fn check_expr(&mut self, expr_raw: &[u8], row: &RowImage) -> Result<bool, Self::Error> {
    let Ok(expr_sql) = from_utf8(expr_raw) else {
      return Ok(true);
    };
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

pub(crate) async fn mount_transition_li<B: KvClient, S: TransitionSpill>(
  host: &mut EmbedRoutineHost<B>,
  meta: &TableMeta,
  transition: Option<&TransitionTable<'_, S>>,
) -> Result<Vec<String>, Tier2Error> {
  let mut mounted = Vec::new();
  let Some(tbl) = transition else {
    return Ok(mounted);
  };
  if let Some(alias) = tbl.old_alias().map(str::to_owned)
    && let Some(mut iter) = tbl.old_row_iter()
  {
    let mut row_li = Vec::new();
    while let Some(item) = iter.next_row().await {
      let img = item.map_err(|err| Tier2Error::message(err.to_string()))?;
      row_li.push(img.into_owned().val_li);
    }
    host.mount_transition_table(&alias, meta, row_li);
    mounted.push(alias);
  }
  if let Some(alias) = tbl.new_alias().map(str::to_owned)
    && let Some(mut iter) = tbl.new_row_iter()
  {
    let mut row_li = Vec::new();
    while let Some(item) = iter.next_row().await {
      let img = item.map_err(|err| Tier2Error::message(err.to_string()))?;
      row_li.push(img.into_owned().val_li);
    }
    host.mount_transition_table(&alias, meta, row_li);
    mounted.push(alias);
  }
  Ok(mounted)
}

pub(crate) fn unmount_transition_li<B: KvClient>(
  host: &mut EmbedRoutineHost<B>,
  mounted: &[String],
) {
  for alias in mounted {
    host.unmount_transition_table(alias);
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

fn find_trigger_func(
  func_map: &FuncMap,
  tenant_id: TenantId,
  db_id: DatabaseId,
  name: &str,
) -> Option<(String, CompiledFunction)> {
  let lower = name.to_ascii_lowercase();
  let (qual, routine) = match lower.rsplit_once('.') {
    Some((s, r)) => (Some(s), r),
    None => (None, lower.as_str()),
  };
  let mut best: Option<(&FuncSigKey, &CompiledFunction)> = None;
  for ((tid, db, key), func) in func_map {
    if *tid != tenant_id || *db != db_id || key.name != routine {
      continue;
    }
    if let Some(s) = qual
      && key.schema != s
    {
      continue;
    }
    let replace = match best {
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
