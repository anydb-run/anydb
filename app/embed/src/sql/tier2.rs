//! PL/pgSQL routines, `DO` blocks and Tier-2 statements.

use anydb_base::EngineKind;
use anydb_plpgsql::CallCfg;

use super::{param::datum_from_text, prelude::*, tier2_lit::*, *};
use crate::{
  pl_host::{EmbedRoutineHost, HostReq},
  tier2::{HioSpill, SqlCallArgs, StmtTriggerReq, type_pg_oid},
};

/// Inputs to execute one Tier-2 PL/pgSQL, `DO` or live SQL-routine statement.
pub(super) struct Tier2ExecReq<'a> {
  pub(super) text: &'a str,
  pub(super) budget: TimeoutBudget,
  pub(super) abort: &'a AbortToken,
  pub(super) param_li: &'a [OwnedDatum],
  pub(super) result_fmt_li: &'a [FormatCode],
}

/// Inputs to fire a statement trigger phase from an embedded session.
pub(crate) struct SessionStmtTriggerReq<'a> {
  pub(crate) table_id: u64,
  pub(crate) meta: &'a TableMeta,
  pub(crate) event: anydb_trigger::Event,
  pub(crate) timing: anydb_trigger::Timing,
  pub(crate) budget: TimeoutBudget,
  pub(crate) abort: &'a AbortToken,
}

impl EmbedSqlSession {
  /// Runs Tier-2 PL/pgSQL, `LISTEN`/`NOTIFY` and function/procedure registration.
  pub(super) async fn exec_tier2(&mut self, req: Tier2ExecReq<'_>) -> PgResult<bool> {
    let Tier2ExecReq {
      text,
      budget,
      abort,
      param_li,
      result_fmt_li,
    } = req;
    self
      .engine
      .ensure_db_loaded(self.auth.tenant_id, self.auth.db_id, budget)
      .await
      .map_err(store_diag)?;
    if starts_with_kw(text, "DO") || starts_with_ci(text, "DO$") {
      match do_session_plan(text) {
        Some(plan) => Box::pin(self.do_session_run(&plan, budget, abort)).await?,
        None => {
          self.run_pl_routine(text, None, &[], budget, abort).await?;
        }
      }
      self.reset_output();
      self.out_tag = String::from("DO");
      return Ok(true);
    }
    let replace = util::has_kw_prefix(text, &["CREATE", "OR", "REPLACE"]);
    let is_fn = (util::has_kw_prefix(text, &["CREATE", "FUNCTION"])
      || util::has_kw_prefix(text, &["CREATE", "OR", "REPLACE", "FUNCTION"]))
      && is_plpgsql_routine(text);
    let is_proc = !is_fn
      && (util::has_kw_prefix(text, &["CREATE", "PROCEDURE"])
        || util::has_kw_prefix(text, &["CREATE", "OR", "REPLACE", "PROCEDURE"]))
      && is_plpgsql_routine(text);
    if is_fn || is_proc {
      let search_li = util::effective_search_path(Some(&self.guc));
      let default_schema = ddl::default_routine_schema(&self.engine, &self.auth, &search_li);
      let (sig_text, sig) = self
        .engine
        .tier2
        .function_sig_key_in(text, &default_schema)
        .map_err(|err| pg_error(SQLSTATE_FEATURE_NOT_SUPPORTED, err))?;
      let routine_schema_id = ddl::schema_id_for_name(&self.engine, &self.auth, &sig.schema)?;
      ddl::require_schema_create(
        &self.engine,
        &self.auth,
        routine_schema_id,
        &sig.schema,
        budget,
      )
      .await?;
      let pending_exists = self
        .pending_routine_li
        .iter()
        .any(|item| item.sig_text.eq_ignore_ascii_case(&sig_text));
      let local_exists = pending_exists
        || self
          .engine
          .tier2
          .routine_sig_exists(self.auth.tenant_id, self.auth.db_id, &sig);
      // Another node may have persisted this signature in `SYS_META_EXT`
      // without this core observing the invalidation yet.
      let live_object_id = if local_exists {
        None
      } else {
        live_routine_sig_li(
          &self.engine.catalog,
          self.auth.tenant_id,
          self.auth.db_id,
          routine_schema_id,
          budget,
        )
        .await
        .map_err(store_diag)?
        .into_iter()
        .find(|(stored_sig, _)| stored_sig.eq_ignore_ascii_case(&sig_text))
        .map(|(_, object_id)| object_id)
      };
      if !replace && (local_exists || live_object_id.is_some()) {
        return Err(pg_error(
          "42723",
          format!("function \"{sig_text}\" already exists"),
        ));
      }
      if replace && (local_exists || live_object_id.is_some()) {
        ddl::require_routine_replace_owner(&self.engine, &self.auth, &sig_text, budget).await?;
      }
      // Appending keeps savepoint truncation exact: rolling back to a mark
      // before an `OR REPLACE` restores the definition staged before it.
      let entry = PendingRoutine {
        text: text.to_owned(),
        sig_text,
        schema_name: sig.schema,
        schema_id: routine_schema_id,
        live_object_id,
      };
      self.begin_routine_stage(budget).await?;
      self.pending_routine_li.push(entry);
      self.out_tag = String::from(if is_fn {
        "CREATE FUNCTION"
      } else {
        "CREATE PROCEDURE"
      });
      if self.txn_state != TransactionStatus::InTransaction {
        if let Some(txn_rc) = self.txn.take()
          && let Err(err) = pinned(|| self.commit_txn(txn_rc, budget)).await
        {
          self.clear_pending_routine();
          let _ = pinned(|| self.abort_statement()).await;
          return Err(err);
        }
        self.release_xact_advisory().await;
        self.txn_start = None;
        self.txn_state = TransactionStatus::Idle;
      }
      return Ok(true);
    }
    if starts_with_kw(text, "CALL") {
      let name = qualified_routine_name(text)
        .ok_or_else(|| PgDiag::new(SQLSTATE_SYNTAX_ERROR, "missing routine name"))?;
      let search_path = self.expanded_search_path();
      if !self.engine.tier2.has_function_in(
        self.auth.tenant_id,
        self.auth.db_id,
        &name,
        &search_path,
      ) {
        return Err(pg_error(
          SQLSTATE_UNDEFINED_FUNCTION,
          format!("procedure \"{name}\" does not exist"),
        ));
      }
      self
        .run_pl_routine(text, Some(&name), param_li, budget, abort)
        .await?;
      self.out_tag = String::from("CALL");
      return Ok(true);
    }
    if is_simple_select_call(text)
      && let Some(name) = qualified_routine_name(text)
    {
      let search_path = self.expanded_search_path();
      if self.engine.tier2.has_function_in(
        self.auth.tenant_id,
        self.auth.db_id,
        &name,
        &search_path,
      ) {
        let scalar = self
          .run_pl_routine(text, Some(&name), param_li, budget, abort)
          .await?;
        let value = scalar.unwrap_or(OwnedDatum::Null);
        let ty = value_type(&value);
        let col_label = name.rsplit('.').next().unwrap_or(&name).to_owned();
        let mut row_li = vec![vec![value]];
        self.encode_flat_row_li(
          &mut row_li,
          Rc::new(vec![col_label]),
          Rc::new(vec![ty]),
          Rc::new(vec![-1]),
          result_fmt_li,
        )?;
        self.out_tag = String::from("SELECT 1");
        return Ok(true);
      }
      let arity = routine_arg_text_li(text).len();
      if let Some(sql_routine) = self.engine.tier2.resolve_sql_call(
        self.auth.tenant_id,
        self.auth.db_id,
        &name,
        &search_path,
        SqlCallArgs::Arity(arity),
      ) && self
        .sql_routine_needs_live_host(&sql_routine, budget)
        .await?
      {
        self
          .run_sql_routine(SqlRoutineCallReq {
            text,
            name: &name,
            search_path: &search_path,
            budget,
            abort,
            param_li,
            result_fmt_li,
          })
          .await?;
        return Ok(true);
      }
    }
    if starts_with_kw(text, "LISTEN") {
      let channel = ident_after(text, "LISTEN")
        .ok_or_else(|| PgDiag::new(SQLSTATE_SYNTAX_ERROR, "missing channel name"))?;
      self
        .engine
        .tier2
        .listen(
          self.tier2_id,
          self.auth.tenant_id,
          self.auth.db_id,
          &channel,
        )
        .map_err(|err| pg_error(SQLSTATE_SYNTAX_ERROR, err))?;
      self.out_tag = String::from("LISTEN");
      return Ok(true);
    }
    if starts_with_kw(text, "UNLISTEN") {
      let raw = text[9..].trim().trim_end_matches(';').trim();
      let channel = (!raw.eq_ignore_ascii_case("*")).then_some(raw);
      self
        .engine
        .tier2
        .unlisten(self.tier2_id, self.auth.tenant_id, self.auth.db_id, channel)
        .map_err(|err| pg_error(SQLSTATE_SYNTAX_ERROR, err))?;
      self.out_tag = String::from("UNLISTEN");
      return Ok(true);
    }
    if starts_with_kw(text, "NOTIFY") {
      let (channel, payload) =
        parse_notify(text).ok_or_else(|| PgDiag::new(SQLSTATE_SYNTAX_ERROR, "invalid NOTIFY"))?;
      let notification = Notification::new(&channel, &payload)
        .map_err(|err| pg_error(SQLSTATE_SYNTAX_ERROR, err.to_string()))?;
      self
        .notify_buf
        .notify_one(notification)
        .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
      if self.txn_state == TransactionStatus::Idle {
        // The standalone `NOTIFY` owns one implicit statement transaction, so
        // the durable log row commits atomically with the notification instead
        // of a separate error-swallowing auxiliary transaction.
        let txn = pinned(|| self.begin_txn_with(budget, self.default_isolation_level())).await?;
        self.txn = Some(Rc::new(Mutex::new(txn)));
        let Some(txn_rc) = self.txn.take() else {
          return Err(internal("transaction was not started"));
        };
        if let Err(err) = pinned(|| self.commit_txn(txn_rc, budget)).await {
          self.notify_buf.rollback();
          return Err(err);
        }
        let committed = self.notify_buf.commit();
        self.engine.tier2.deliver_from(
          u32::try_from(self.backend_pid()).unwrap_or(0),
          self.auth.tenant_id,
          self.auth.db_id,
          &committed,
        );
      }
      self.out_tag = String::from("NOTIFY");
      return Ok(true);
    }
    Ok(false)
  }

  pub(super) async fn run_pl_routine(
    &mut self,
    text: &str,
    routine: Option<&str>,
    param_li: &[OwnedDatum],
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<Option<OwnedDatum>> {
    let explicit = self.txn_state == TransactionStatus::InTransaction;
    // `CALL proc(args)` must forward its actual argument expressions instead
    // of invoking the routine with an empty argument list. Non-literal
    // expressions are evaluated by the session so `CALL p(1 + 2)` forwards 3.
    // Evaluation runs before the routine transaction is opened: in autocommit
    // mode it owns and commits its own implicit statement transaction.
    let arg_li = match routine {
      Some(_) => {
        self
          .eval_routine_arg_li(text, param_li, budget, abort)
          .await?
      }
      None => Vec::new(),
    };
    if self.txn.is_none() {
      self.txn = Some(Rc::new(Mutex::new(
        self
          .begin_txn_with(budget, self.default_isolation_level())
          .await?,
      )));
    }
    let Some(txn_rc) = self.txn.clone() else {
      return Err(internal("transaction was not started"));
    };
    // Resolve the overloaded PL/pgSQL routine before opening the host so
    // `SECURITY DEFINER` executes strictly under its persisted creator role.
    let resolved_routine = match routine {
      Some(name) => {
        let search_path = self.expanded_search_path();
        let found = self.engine.tier2.resolve_pl_call(
          self.auth.tenant_id,
          self.auth.db_id,
          name,
          &search_path,
          &arg_li,
        );
        let Some((sig_key, compiled)) = found else {
          return Err(pg_error(
            SQLSTATE_UNDEFINED_FUNCTION,
            format!("function \"{name}\" does not exist"),
          ));
        };
        Some((sig_key, compiled))
      }
      None => None,
    };
    let (routine_auth, routine_bypass) = match &resolved_routine {
      Some((sig_key, compiled)) if compiled.security_definer => {
        self.definer_identity(&sig_key.sig_text(), budget).await?
      }
      _ => (self.auth.clone(), self.bypass_rls),
    };
    if routine.is_none()
      && let Ok(parsed_do) = anydb_plpgsql::parse_do(text)
      && parsed_do.body.handler_li.is_empty()
    {
      let ddl_li: Vec<String> = parsed_do
        .body
        .stmt_li
        .iter()
        .filter_map(|stmt| match stmt {
          PlStmt::Sql(sql) => {
            let sql_text = do_sql_text(sql);
            do_sql_is_utility(&sql_text).then_some(sql_text)
          }
          _ => None,
        })
        .collect();
      if !ddl_li.is_empty() {
        ddl::preflight_ddl_li(&self.engine, &routine_auth, &ddl_li)?;
      }
    }
    let mut host = self
      .build_routine_host(txn_rc, routine_auth, routine_bypass, budget, abort)
      .await?;
    let cfg = CallCfg::top_level_call(explicit);
    let eval_guard = SequenceEvalGuard::new(Rc::clone(&self.sequence));
    let scalar = loop {
      let res = match &resolved_routine {
        Some((_, compiled)) => self
          .engine
          .tier2
          .invoke_compiled_with_host(compiled, &arg_li, &mut host, cfg)
          .await
          .map(|cr| cr.scalar),
        None => self
          .engine
          .tier2
          .run_do_with_host(text, &mut host, cfg)
          .await
          .map(|_| None),
      };
      match res {
        Ok(scalar) => break scalar,
        Err(Tier2Error::SequenceRefill) => {
          if let Err(err) = self
            .engine
            .refill_sequence_pending_for(&self.sequence, budget)
            .await
          {
            return Err(pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()));
          }
          self.sequence.borrow_mut().reset_eval_cursor();
        }
        Err(err) => {
          if host.ddl_changed {
            self
              .engine
              .bump_catalog_epoch(self.auth.tenant_id, self.auth.db_id, None);
            self.cached_catalog = None;
          }
          if host.txn_ended || !explicit {
            self.cleanup_aborted_routine_txn(budget).await;
          }
          return Err(Box::new(err.to_diag()));
        }
      }
    };
    drop(eval_guard);
    let host_ended = host.txn_ended;
    if let Err(err) = self
      .finish_host_effects(&host, budget, abort, explicit && !host_ended)
      .await
    {
      if host_ended || !explicit {
        self.cleanup_aborted_routine_txn(budget).await;
      }
      return Err(err);
    }
    if host_ended || !explicit {
      if let Some(rc) = self.txn.take()
        && let Err(err) = self.commit_txn(rc, budget).await
      {
        self.cleanup_aborted_routine_txn(budget).await;
        return Err(err);
      }
      // Transaction-level locks are released only once the commit is durable.
      self.release_xact_advisory().await;
      self.finish_plugin_txn(true, budget).await;
      if !self.notify_buf.is_empty() {
        let committed = self.notify_buf.commit();
        self.engine.tier2.deliver_from(
          u32::try_from(self.backend_pid()).unwrap_or(0),
          self.auth.tenant_id,
          self.auth.db_id,
          &committed,
        );
      }
      self.restore_local_guc();
      self.txn_read_only = false;
      self.explicit_txn = false;
      self.cursor.clear();
      self.txn_start = None;
      self.txn_state = TransactionStatus::Idle;
    }
    Ok(scalar)
  }

  /// Evaluates the argument expressions of one `CALL` / `SELECT fn(...)`.
  ///
  /// Literal and bare `$N` positional parameter arguments resolve directly; any
  /// remaining expression list is evaluated by a one-row `SELECT` with
  /// `param_li` bound so `SELECT fn($1 + 1, $2)` forwards the evaluated values.
  pub(super) async fn eval_routine_arg_li(
    &mut self,
    text: &str,
    param_li: &[OwnedDatum],
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<Vec<OwnedDatum>> {
    let arg_text_li = routine_arg_text_li(text);
    if arg_text_li.is_empty() {
      return Ok(Vec::new());
    }
    let mut out = vec![OwnedDatum::Null; arg_text_li.len()];
    let mut expr_li: Vec<(usize, &str)> = Vec::new();
    for (idx, arg) in arg_text_li.iter().enumerate() {
      if let Some(val) = simple_arg_datum(arg, param_li) {
        out[idx] = val;
      } else {
        expr_li.push((idx, *arg));
      }
    }
    if expr_li.is_empty() {
      return Ok(out);
    }
    let mut sql = String::from("SELECT ");
    for (pos, (_, arg)) in expr_li.iter().enumerate() {
      if pos != 0 {
        sql.push_str(", ");
      }
      sql.push_str(arg);
    }
    if let Err(err) = Box::pin(self.dispatch(DispatchReq {
      sql: &sql,
      budget,
      abort,
      max_row: None,
      param_li: param_li.to_vec(),
      result_fmt_li: &[],
    }))
    .await
    {
      // A failed argument evaluation must not leak partial `SELECT` output
      // into the routine's command tag or result set.
      self.reset_output();
      return Err(err);
    }
    let eval_li = self.take_eval_output();
    for ((idx, _), val) in expr_li.into_iter().zip(eval_li) {
      out[idx] = val;
    }
    Ok(out)
  }

  /// Converts the first row left by [`Self::eval_routine_arg_li`] into datums.
  fn take_eval_output(&mut self) -> Vec<OwnedDatum> {
    let col_cnt = self.col_ty_li.len();
    let mut out = Vec::with_capacity(col_cnt);
    for idx in 0..col_cnt {
      let ty = self.col_ty_li.get(idx).copied().unwrap_or(SqlType::Text);
      let value = match self.out_flat_span_li.get(idx).copied() {
        Some((start, len)) if start != FLAT_NULL_START => self
          .out_flat_buf
          .get(start as usize..(start as usize).saturating_add(len as usize))
          .map_or(OwnedDatum::Null, |raw| datum_from_text(ty, raw)),
        Some(_) => OwnedDatum::Null,
        None => self
          .out_row_li
          .first()
          .and_then(|row| row.get(idx))
          .and_then(|cell| cell.as_deref())
          .map_or(OwnedDatum::Null, |raw| datum_from_text(ty, raw)),
      };
      out.push(value);
    }
    // The evaluation result belongs to the argument list only: clear every
    // buffer so `CALL` keeps its command tag and `SELECT fn(...)` renders the
    // routine's return value instead of the evaluated argument row.
    self.reset_output();
    out
  }

  /// Returns the effective session `search_path`, expanding `$user` to the role name.
  fn expanded_search_path(&self) -> Vec<String> {
    util::effective_search_path(Some(&self.guc))
      .into_iter()
      .map(|entry| {
        if entry == "$user" {
          self.auth.role_name.as_str().to_owned()
        } else {
          entry
        }
      })
      .collect()
  }

  /// Builds a live routine host over `txn_rc`.
  pub(super) async fn build_routine_host(
    &mut self,
    txn_rc: Rc<Mutex<SqlTxn>>,
    auth: SessionIdentity,
    bypass_rls: bool,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<EmbedRoutineHost> {
    let catalog = pinned(|| self.catalog_snapshot(budget)).await?;
    Ok(EmbedRoutineHost::new(HostReq {
      engine: Rc::clone(&self.engine),
      auth,
      login_role_name: self.login_auth.role_name.to_string(),
      bypass_rls,
      catalog,
      txn: txn_rc,
      gin_pending: Rc::clone(&self.gin_pending),
      sequence: Rc::clone(&self.sequence),
      guc: self.guc.clone(),
      guc_update_li: Rc::new(RefCell::new(Vec::new())),
      effect: Rc::new(RefCell::new(EvalEffect::default())),
      listening_channel_li: self.engine.tier2.listening_channel_li(
        self.tier2_id,
        self.auth.tenant_id,
        self.auth.db_id,
      ),
      backend_pid: self.backend_pid(),
      tier2_id: self.tier2_id,
      stmt_now_micro: self.stmt_now_micro,
      budget,
      abort: abort.clone(),
      lock_timeout_ms: self.effective_timeout().lock_ms,
      isolation: self.default_isolation_level(),
      txn_start_ts: 0,
      overlay_empty: false,
    }))
  }

  /// Applies catalog invalidation, notifications, sleep and GUC writes from `host`.
  pub(super) async fn finish_host_effects(
    &mut self,
    host: &EmbedRoutineHost,
    budget: TimeoutBudget,
    abort: &AbortToken,
    allow_local_guc: bool,
  ) -> PgResult<()> {
    if host.ddl_changed {
      self
        .engine
        .bump_catalog_epoch(self.auth.tenant_id, self.auth.db_id, None);
      self.cached_catalog = None;
    }
    let effect = take(&mut *host.effect.borrow_mut());
    self.stage_eval_notify(&effect)?;
    plan_run::delay_abortable(effect.sleep_sec, abort).await?;
    let mut guc_write_li = take(&mut *host.guc_update_li.borrow_mut());
    if !allow_local_guc {
      guc_write_li.retain(|write| !write.is_local);
    }
    self.apply_guc_write_li(guc_write_li, budget).await
  }

  /// Rolls back an active routine/autocommit transaction and resets session state.
  pub(super) async fn cleanup_aborted_routine_txn(&mut self, budget: TimeoutBudget) {
    if let Some(rc) = self.txn.take() {
      let _ = rc.lock().await.rollback().await;
    }
    self.release_xact_advisory().await;
    self.gin_discard();
    self.clear_pending_routine();
    self.notify_buf.rollback();
    self.restore_local_guc();
    self.finish_plugin_txn(false, budget).await;
    self.txn_read_only = false;
    self.explicit_txn = false;
    self.cursor.clear();
    self.txn_start = None;
    self.txn_state = TransactionStatus::Idle;
  }

  /// Fires statement triggers of `event` and `timing` against a live session transaction.
  pub(crate) async fn fire_statement(
    &mut self,
    req: SessionStmtTriggerReq<'_>,
  ) -> Result<u64, String> {
    let SessionStmtTriggerReq {
      table_id,
      meta,
      event,
      timing,
      budget,
      abort,
    } = req;
    let explicit = self.txn_state == TransactionStatus::InTransaction;
    if self.txn.is_none() {
      let txn = self
        .begin_txn_with(budget, self.default_isolation_level())
        .await
        .map_err(|err| err.message)?;
      self.txn = Some(Rc::new(Mutex::new(txn)));
    }
    let Some(txn_rc) = self.txn.clone() else {
      return Err(String::from("transaction was not started"));
    };
    let mut host = self
      .build_routine_host(txn_rc, self.auth.clone(), self.bypass_rls, budget, abort)
      .await
      .map_err(|err| err.message)?;
    let mut spill = HioSpill::default();
    let res = self
      .engine
      .tier2
      .fire_statement_with_host(StmtTriggerReq {
        table_id,
        meta,
        event,
        timing,
        host: &mut host,
        capture: None,
        spill: &mut spill,
        engine: &self.engine,
        budget,
        abort,
      })
      .await;
    let cnt = match res {
      Ok(cnt) => cnt,
      Err(err) => {
        if host.ddl_changed {
          self
            .engine
            .bump_catalog_epoch(self.auth.tenant_id, self.auth.db_id, None);
          self.cached_catalog = None;
        }
        if !explicit {
          self.cleanup_aborted_routine_txn(budget).await;
        }
        return Err(err.to_string());
      }
    };
    if let Err(err) = self
      .finish_host_effects(&host, budget, abort, explicit)
      .await
    {
      if !explicit {
        self.cleanup_aborted_routine_txn(budget).await;
      }
      return Err(err.message.to_string());
    }
    if !explicit && let Some(rc) = self.txn.take() {
      if let Err(err) = self.commit_txn(rc, budget).await {
        self.cleanup_aborted_routine_txn(budget).await;
        return Err(err.message.to_string());
      }
      self.release_xact_advisory().await;
      self.finish_plugin_txn(true, budget).await;
      if !self.notify_buf.is_empty() {
        let committed = self.notify_buf.commit();
        self.engine.tier2.deliver_from(
          u32::try_from(self.backend_pid()).unwrap_or(0),
          self.auth.tenant_id,
          self.auth.db_id,
          &committed,
        );
      }
      self.restore_local_guc();
      self.txn_read_only = false;
      self.explicit_txn = false;
      self.cursor.clear();
      self.txn_start = None;
      self.txn_state = TransactionStatus::Idle;
    }
    Ok(cnt)
  }

  /// Resolves the effective identity and bypass flag of a `SECURITY DEFINER`
  /// routine strictly from its persisted creator `owner_role_id`.
  async fn definer_identity(
    &self,
    sig_text: &str,
    budget: TimeoutBudget,
  ) -> PgResult<(SessionIdentity, bool)> {
    let Some(owner) =
      self
        .engine
        .tier2
        .routine_owner_of(self.auth.tenant_id, self.auth.db_id, sig_text)
    else {
      return Ok((self.auth.clone(), self.bypass_rls));
    };
    let Some(role) = self
      .engine
      .tenant_store()
      .map_err(store_diag)?
      .get_role(self.auth.tenant_id, EngineKind::Pg, owner, budget)
      .await
      .map_err(store_diag)?
    else {
      return Ok((self.auth.clone(), self.bypass_rls));
    };
    let mut auth = self.auth.clone();
    auth.role_id = role.role_id;
    auth.role_name = role.name.clone();
    auth.scope = role.scope;
    auth.is_superuser = role.scope == RoleScope::ClusterSuperuser;
    auth.can_replicate = role.can_replicate;
    auth.role_ceiling = role.timeout_ceiling;
    let bypass = role.bypass_rls || auth.is_superuser;
    Ok((auth, bypass))
  }
}

/// Parameter OIDs and output metadata inferred for one `SELECT pl_fn(...)` call.
pub(super) type PlSelectDesc = (Rc<Vec<u32>>, Rc<Vec<String>>, Rc<Vec<SqlType>>);

impl EmbedSqlSession {
  /// Describes a top-level `SELECT pl_fn(...)` call for Extended Query `Parse`.
  pub(super) fn pl_select_describe(&self, text: &str) -> Option<PlSelectDesc> {
    if !is_simple_select_call(text) {
      return None;
    }
    let name = qualified_routine_name(text)?;
    let search_path = self.expanded_search_path();
    let arg_text_li = routine_arg_text_li(text);
    let probe_li = vec![OwnedDatum::Null; arg_text_li.len()];
    let (sig_key, _) = self.engine.tier2.resolve_pl_call(
      self.auth.tenant_id,
      self.auth.db_id,
      &name,
      &search_path,
      &probe_li,
    )?;
    let max_slot = arg_text_li
      .iter()
      .filter_map(|arg| param_slot_index(arg))
      .map(|idx| idx + 1)
      .max()
      .unwrap_or(0);
    let mut inferred_param_li = vec![0_u32; max_slot];
    for (arg_idx, arg) in arg_text_li.iter().enumerate() {
      if let Some(slot) = param_slot_index(arg)
        && let Some((ty, elem)) = sig_key.arg_ty_li.get(arg_idx)
      {
        inferred_param_li[slot] = type_pg_oid(*ty, *elem);
      }
    }
    let col_label = name.rsplit('.').next().unwrap_or(&name).to_owned();
    Some((
      Rc::new(inferred_param_li),
      Rc::new(vec![col_label]),
      Rc::new(vec![SqlType::Unknown]),
    ))
  }
}
