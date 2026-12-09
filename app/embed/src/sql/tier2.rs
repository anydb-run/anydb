//! PL/pgSQL routines, `DO` blocks and Tier-2 statements.

use core::mem::replace;

use anydb_base::EngineKind;

use super::{param::datum_from_text, prelude::*, tier2_lit::*, *};

impl EmbedSqlSession {
  /// Runs Tier-2 PL/pgSQL, `LISTEN`/`NOTIFY` and function/procedure registration.
  pub(super) async fn exec_tier2(
    &mut self,
    text: &str,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<bool> {
    self
      .engine
      .ensure_db_loaded(self.auth.tenant_id, self.auth.db_id, budget)
      .await
      .map_err(store_diag)?;
    if starts_with_kw(text, "DO") || starts_with_ci(text, "DO$") {
      match do_session_plan(text) {
        Some(plan) => Box::pin(self.do_session_run(&plan, budget, abort)).await?,
        None => {
          self.run_pl_routine(text, None, budget, abort).await?;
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
      let (sig_text, sig) = self
        .engine
        .tier2
        .function_sig_key(text)
        .map_err(|err| pg_error(SQLSTATE_FEATURE_NOT_SUPPORTED, err))?;
      let pending_exists = self
        .pending_routine_li
        .iter()
        .any(|item| item.sig_text.eq_ignore_ascii_case(&sig_text));
      let local_exists = pending_exists
        || self
          .engine
          .tier2
          .routine_sig_exists(self.auth.tenant_id, self.auth.db_id, &sig);
      let routine_schema_id = ddl::schema_id_for_name(&self.engine, &self.auth, &sig.schema)?;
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
      // Appending keeps savepoint truncation exact: rolling back to a mark
      // before an `OR REPLACE` restores the definition staged before it.
      let entry = PendingRoutine {
        text: text.to_owned(),
        sig_text,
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
      let name = routine_name(text)
        .ok_or_else(|| PgDiag::new(SQLSTATE_SYNTAX_ERROR, "missing routine name"))?;
      if !self
        .engine
        .tier2
        .has_function(self.auth.tenant_id, self.auth.db_id, &name)
      {
        return Err(pg_error(
          SQLSTATE_UNDEFINED_FUNCTION,
          format!("procedure \"{name}\" does not exist"),
        ));
      }
      self
        .run_pl_routine(text, Some(&name), budget, abort)
        .await?;
      self.out_tag = String::from("CALL");
      return Ok(true);
    }
    if is_simple_select_call(text)
      && let Some(name) = routine_name(text)
      && self
        .engine
        .tier2
        .has_function(self.auth.tenant_id, self.auth.db_id, &name)
    {
      let scalar = self
        .run_pl_routine(text, Some(&name), budget, abort)
        .await?;
      let value = scalar.unwrap_or(OwnedDatum::Null);
      let ty = value_type(&value);
      self.col_name_li = vec![name];
      self.col_ty_li = vec![ty];
      self.col_tymod_li = vec![-1];
      self.col_fmt_li = vec![FormatCode::Text];
      self.out_row_li = vec![vec![datum_text(&value)]];
      self.out_tag = String::from("SELECT 1");
      return Ok(true);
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
      Some(_) => self.eval_routine_arg_li(text, budget, abort).await?,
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
    // `SECURITY DEFINER` routines execute with the schema owner's privileges
    // instead of the caller's. The catalog records ownership per schema, which
    // is the definer boundary this engine can resolve without a per-routine
    // owner row.
    let (routine_auth, routine_bypass) = match routine {
      Some(name)
        if self.engine.tier2.function_is_security_definer(
          self.auth.tenant_id,
          self.auth.db_id,
          name,
        ) =>
      {
        self.definer_identity(name, budget).await?
      }
      _ => (self.auth.clone(), self.bypass_rls),
    };
    let (res, host_commit, host_rollback, pending_ddl_li) = {
      let mut guard = txn_rc.lock().await;
      let mut host = build_pl_host(
        &self.engine,
        &routine_auth,
        routine_bypass,
        &mut guard,
        dml::PlHostCfg {
          full_snapshot: true,
          budget,
          now_micro: self.stmt_now_micro,
        },
        &self.guc,
      )
      .await?;
      let eval_guard = SequenceEvalGuard::new(Rc::clone(&self.engine.sequence));
      let scalar = loop {
        let res = match routine {
          Some(name) => self
            .engine
            .tier2
            .invoke_function_with_host(
              self.auth.tenant_id,
              self.auth.db_id,
              name,
              &arg_li,
              &mut host,
            )
            .await
            .unwrap_or_else(|| {
              Err(Tier2Error::message(format!(
                "function \"{name}\" does not exist"
              )))
            })
            .map(|cr| cr.scalar),
          None => self
            .engine
            .tier2
            .run_do_with_host(text, &mut host)
            .await
            .map(|_| None),
        };
        match res {
          Ok(scalar) => break scalar,
          Err(Tier2Error::SequenceRefill) => {
            if let Err(err) = self.engine.refill_sequence_pending(budget).await {
              return Err(pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()));
            }
            self.engine.sequence.borrow_mut().reset_eval_cursor();
            // A fresh host discards every staged write and notice from the
            // interrupted attempt before the routine is rerun.
            host = build_pl_host(
              &self.engine,
              &routine_auth,
              routine_bypass,
              &mut guard,
              dml::PlHostCfg {
                full_snapshot: true,
                budget,
                now_micro: self.stmt_now_micro,
              },
              &self.guc,
            )
            .await?;
          }
          Err(err) => return Err(pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string())),
        }
      };
      drop(eval_guard);
      flush_pl_host(
        &self.engine,
        &mut host,
        &mut guard,
        &self.gin_pending,
        budget,
      )
      .await?;
      let pending_ddl_li = if host.txn_rollback {
        Vec::new()
      } else {
        take(&mut host.pending_ddl_li)
      };
      (
        Ok(scalar),
        host.txn_commit,
        host.txn_rollback,
        pending_ddl_li,
      )
    };
    if !host_rollback && !pending_ddl_li.is_empty() {
      // `SECURITY DEFINER` routines must run their queued utility statements
      // with the definer identity, not the caller's.
      let caller_auth = replace(&mut self.auth, routine_auth.clone());
      // In autocommit mode `dispatch` would otherwise commit after the first
      // queued DDL, leaving earlier DML and DDL durable if a later one fails.
      // Defer the commit until every queued statement has succeeded.
      self.defer_autocommit = true;
      // Catalog writes of a DDL are durable immediately, so reject
      // deterministic duplicate or malformed statements before any of them
      // runs. Otherwise an earlier DDL would survive a later failure.
      let mut ddl_err = ddl::preflight_ddl_li(&self.engine, &routine_auth, &pending_ddl_li).err();
      if ddl_err.is_none() {
        for ddl_sql in pending_ddl_li {
          if let Err(diag) = Box::pin(self.dispatch(DispatchReq {
            sql: &ddl_sql,
            budget,
            abort,
            max_row: None,
            param_li: Vec::new(),
            result_fmt_li: &[],
          }))
          .await
          {
            ddl_err = Some(diag);
            break;
          }
        }
      }
      self.defer_autocommit = false;
      self.auth = caller_auth;
      if let Some(diag) = ddl_err {
        // In autocommit mode the routine transaction is still open, so a
        // failed DDL must roll back the preceding DML as one statement.
        if !explicit {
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
          self.cursor.clear();
          self.txn_start = None;
          self.txn_state = TransactionStatus::Idle;
        }
        return Err(diag);
      }
    }
    if host_rollback {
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
    } else if host_commit || !explicit {
      if let Some(rc) = self.txn.take()
        && let Err(err) = self.commit_txn(rc, budget).await
      {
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
        return Err(err);
      }
      // Transaction-level locks are released only once the commit is durable.
      self.release_xact_advisory().await;
      if host_commit || !explicit {
        if host_commit {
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
    }
    res
  }

  /// Evaluates the argument expressions of one `CALL` / `SELECT fn(...)`.
  ///
  /// Literal arguments keep their parsed datum; any expression is evaluated by
  /// a one-row `SELECT`, so `CALL p(1 + 2)` forwards `3` instead of dropping
  /// the argument list.
  async fn eval_routine_arg_li(
    &mut self,
    text: &str,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<Vec<OwnedDatum>> {
    let arg_text_li = routine_arg_text_li(text);
    if arg_text_li.is_empty() {
      return Ok(Vec::new());
    }
    if arg_text_li.iter().all(|arg| looks_literal(arg))
      && let Some(literal_li) = literal_arg_li(&arg_text_li)
    {
      return Ok(literal_li);
    }
    let mut sql = String::from("SELECT ");
    for (idx, arg) in arg_text_li.iter().enumerate() {
      if idx != 0 {
        sql.push_str(", ");
      }
      sql.push_str(arg);
    }
    if let Err(err) = Box::pin(self.dispatch(DispatchReq {
      sql: &sql,
      budget,
      abort,
      max_row: None,
      param_li: Vec::new(),
      result_fmt_li: &[],
    }))
    .await
    {
      // A failed argument evaluation must not leak partial `SELECT` output
      // into the routine's command tag or result set.
      self.reset_output();
      return Err(err);
    }
    Ok(self.take_eval_output())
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

  /// Resolves the effective identity and bypass flag of a `SECURITY DEFINER`
  /// routine from the owner of the schema that stores it.
  async fn definer_identity(
    &self,
    name: &str,
    budget: TimeoutBudget,
  ) -> PgResult<(SessionIdentity, bool)> {
    let schema_name = self
      .engine
      .tier2
      .function_schema_name(self.auth.tenant_id, self.auth.db_id, name)
      .unwrap_or_else(|| String::from("public"));
    let owner = {
      let dir = self.engine.dir.borrow();
      dir
        .schema(self.auth.tenant_id, self.auth.db_id, &schema_name)
        .map(|schema| schema.owner_role_id)
    };
    let Some(owner) = owner else {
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

  /// Executes a `DO` block whose body only needs conditional and SQL
  /// statements, routing each SQL statement through the session so utility
  /// statements observe and mutate the real catalog.
  pub(super) async fn do_session_run(
    &mut self,
    plan: &DoPlan,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<()> {
    let explicit = self.txn_state == TransactionStatus::InTransaction;
    if self.txn.is_none() {
      let txn = self
        .begin_txn_with(budget, self.default_isolation_level())
        .await?;
      self.txn = Some(Rc::new(Mutex::new(txn)));
    }
    if !explicit {
      self.txn_state = TransactionStatus::InTransaction;
    }
    let outcome = Box::pin(self.do_stmt_run(plan, &plan.stmt_li, budget, abort)).await;
    match outcome {
      Ok(()) => {
        if !explicit {
          if let Some(txn_rc) = self.txn.take()
            && let Err(err) = pinned(|| self.commit_txn(txn_rc, budget)).await
          {
            self.release_xact_advisory().await;
            self.gin_discard();
            self.clear_pending_routine();
            self.notify_buf.rollback();
            self.restore_local_guc();
            self.finish_plugin_txn(false, budget).await;
            self.txn_read_only = false;
            self.cursor.clear();
            self.txn_start = None;
            self.txn_state = TransactionStatus::Idle;
            return Err(err);
          }
          self.release_xact_advisory().await;
          self.finish_plugin_txn(true, budget).await;
          self.restore_local_guc();
          self.txn_read_only = false;
          self.cursor.clear();
          self.txn_start = None;
          self.txn_state = TransactionStatus::Idle;
        }
        Ok(())
      }
      Err(diag) => {
        if !explicit {
          let _ = pinned(|| self.abort_statement()).await;
        }
        Err(diag)
      }
    }
  }

  /// Runs a supported `DO` statement list.
  pub(super) async fn do_stmt_run(
    &mut self,
    plan: &DoPlan,
    stmt_li: &[PlStmt],
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<()> {
    for stmt in stmt_li {
      match stmt {
        PlStmt::Null => {}
        PlStmt::Sql(sql) => {
          let text = do_sql_text(sql);
          if text.trim().is_empty() {
            continue;
          }
          Box::pin(self.dispatch(DispatchReq {
            sql: &text,
            budget,
            abort,
            max_row: None,
            param_li: Vec::new(),
            result_fmt_li: &[],
          }))
          .await?;
        }
        PlStmt::If { branch_li, else_li } => {
          let mut matched = false;
          for (cond, body) in branch_li {
            if self.do_cond_eval(plan, cond, budget, abort).await? {
              Box::pin(self.do_stmt_run(plan, body, budget, abort)).await?;
              matched = true;
              break;
            }
          }
          if !matched {
            Box::pin(self.do_stmt_run(plan, else_li, budget, abort)).await?;
          }
        }
        _ => {
          return Err(pg_error(SQLSTATE_FEATURE_NOT_SUPPORTED, "DO statement"));
        }
      }
    }
    Ok(())
  }

  /// Evaluates one `IF` condition through the session and returns its truth.
  pub(super) async fn do_cond_eval(
    &mut self,
    plan: &DoPlan,
    cond: &PlExprAst,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<bool> {
    let expr_text = cond.span.slice(plan.body_src.as_str());
    let sql = format!("SELECT ({expr_text})");
    Box::pin(self.dispatch(DispatchReq {
      sql: &sql,
      budget,
      abort,
      max_row: None,
      param_li: Vec::new(),
      result_fmt_li: &[],
    }))
    .await?;
    // Planned query results are packed into the flat output buffers; only
    // maintenance statements fill the row vector.
    let cell = self
      .out_flat_span_li
      .first()
      .filter(|(start, _)| *start != FLAT_NULL_START)
      .and_then(|(start, len)| {
        self
          .out_flat_buf
          .get(*start as usize..start.saturating_add(*len) as usize)
      })
      .or_else(|| {
        self
          .out_row_li
          .first()
          .and_then(|row| row.first())
          .and_then(|value| value.as_deref())
      });
    Ok(matches!(cell, Some(b"t" | b"true" | b"TRUE" | b"1")))
  }
}
/// One `DO` block executed through the session statement dispatcher.
pub(super) struct DoPlan {
  body_src: String,
  stmt_li: Vec<PlStmt>,
}

/// Parses a `DO` block that the session dispatcher can run directly.
///
/// Only declaration-free blocks built from `IF` and plain SQL statements are
/// eligible, and at least one SQL statement must be a utility command. Every
/// other block goes through the synchronous PL/pgSQL host unchanged.
pub(super) fn do_session_plan(text: &str) -> Option<DoPlan> {
  let func = parse_do(text).ok()?;
  if func.kind != PlFunctionKind::Do
    || !func.body.decl_li.is_empty()
    || !func.body.handler_li.is_empty()
    || !do_stmt_supported(&func.body.stmt_li)
    || !do_stmt_has_ddl(&func.body.stmt_li)
  {
    return None;
  }
  Some(DoPlan {
    body_src: func.body_src,
    stmt_li: func.body.stmt_li,
  })
}

/// Whether every statement is an `IF` or a plain SQL statement without `INTO`.
pub(super) fn do_stmt_supported(stmt_li: &[PlStmt]) -> bool {
  stmt_li.iter().all(|stmt| match stmt {
    PlStmt::Null => true,
    PlStmt::Sql(sql) => sql.into.is_none(),
    PlStmt::If { branch_li, else_li } => {
      branch_li.iter().all(|(_, body)| do_stmt_supported(body)) && do_stmt_supported(else_li)
    }
    _ => false,
  })
}

/// Whether any reachable statement is a utility command.
pub(super) fn do_stmt_has_ddl(stmt_li: &[PlStmt]) -> bool {
  stmt_li.iter().any(|stmt| match stmt {
    PlStmt::Sql(sql) => do_sql_is_utility(&do_sql_text(sql)),
    PlStmt::If { branch_li, else_li } => {
      branch_li.iter().any(|(_, body)| do_stmt_has_ddl(body)) || do_stmt_has_ddl(else_li)
    }
    _ => false,
  })
}

/// Renders one PL/pgSQL SQL statement with its original token spelling.
pub(super) fn do_sql_text(sql: &PlSqlAst) -> String {
  let mut out = String::new();
  for piece in &sql.piece_li {
    let raw = match piece {
      PlSqlPiece::Raw(raw) => raw.as_str(),
      PlSqlPiece::Var { text, .. } => text.as_str(),
    };
    if raw.is_empty() {
      continue;
    }
    if !out.is_empty() {
      out.push(' ');
    }
    out.push_str(raw);
  }
  out
}

/// Whether SQL text starts a utility command.
pub(super) fn do_sql_is_utility(text: &str) -> bool {
  [
    "CREATE", "ALTER", "DROP", "GRANT", "REVOKE", "REASSIGN", "TRUNCATE",
  ]
  .iter()
  .any(|kw| util::has_kw_prefix(text, &[*kw]))
}
