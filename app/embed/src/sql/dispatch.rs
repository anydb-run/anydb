//! Simple-statement dispatch and maintenance command handling.

use core::cell::Cell;

use super::{prelude::*, tier2::Tier2ExecReq, *};

impl EmbedSqlSession {
  /// Executes one simple statement against the embedded engine.
  pub(super) async fn dispatch(&mut self, req: DispatchReq<'_>) -> PgResult<()> {
    Box::pin(async move {
      let DispatchReq {
        sql,
        budget,
        abort,
        max_row,
        param_li,
        result_fmt_li,
      } = req;
      let stripped = strip_comment(sql);
      let text = stripped.trim().trim_end_matches(';').trim();
      // `now()` is fixed for the whole statement, including every row a DML
      // statement evaluates.
      self.stmt_now_micro = now_us();
      self.reset_output();
      self.sync_plugin_scope();
      if text.is_empty() {
        return Ok(());
      }
      // Every statement resolves names against its own database, so a cold
      // session lazily loads exactly that scope before dispatch continues.
      self
        .engine
        .ensure_db_loaded(self.auth.tenant_id, self.auth.db_id, budget)
        .await
        .map_err(store_diag)?;
      if eq_kw(text, "COMMIT") || eq_kw(text, "END") || starts_with_kw(text, "COMMIT") {
        return pinned(|| self.exec_commit(budget)).await;
      }
      if util::has_kw_prefix(text, &["ROLLBACK", "TO"]) {
        return pinned(|| self.exec_rollback_to(text)).await;
      }
      if eq_kw(text, "ROLLBACK") || eq_kw(text, "ABORT") || starts_with_kw(text, "ROLLBACK") {
        return pinned(|| self.exec_rollback()).await;
      }

      if self.txn_state == TransactionStatus::FailedTransaction {
        return Err(failed_txn_diag());
      }

      if self.txn_read_only
        && self.txn_state == TransactionStatus::InTransaction
        && statement_writes(text)
      {
        return Err(pg_error(
          "25006",
          "cannot execute a write statement in a read-only transaction",
        ));
      }

      if util::has_kw_prefix(text, &["SET", "CONSTRAINTS"])
        || command_starts(text, "SET CONSTRAINTS")
      {
        // This engine enforces immediate constraints already, so both
        // `DEFERRED` and `IMMEDIATE` leave the session unchanged.
        self.out_tag = String::from("SET CONSTRAINTS");
        return Ok(());
      }
      if starts_with_kw(text, "SET") {
        return pinned(|| self.exec_set(text, budget)).await;
      }
      if starts_with_kw(text, "RESET") {
        return self.exec_reset(text);
      }
      if starts_with_kw(text, "SHOW") {
        return self.exec_show(text);
      }
      if command_starts(text, "DISCARD") {
        let arg = text
          .get(7..)
          .unwrap_or_default()
          .trim()
          .trim_end_matches(';')
          .trim();
        if arg.eq_ignore_ascii_case("PLANS") || arg.eq_ignore_ascii_case("ALL") {
          self.plan_cache = None;
          self.plan_cache_epoch = 0;
        }
        if arg.eq_ignore_ascii_case("ALL") {
          if self.explicit_txn || self.txn_state == TransactionStatus::FailedTransaction {
            return Err(pg_error(
              "25001",
              "DISCARD ALL cannot run inside a transaction block",
            ));
          }
          // A pooled connection must not inherit any state from its previous
          // owner: prepared statements, portals, cursors, GUCs, local GUC
          // undo, advisory locks and LISTEN registrations.
          self.prepared.clear();
          self.portal.clear();
          self.cursor.clear();
          let session_authorization = self.guc.get("session_authorization").cloned();
          self.guc.clear();
          if let Some(value) = session_authorization {
            self
              .guc
              .insert(String::from("session_authorization"), value);
          }
          self.session_timeout = TimeoutCfg::default();
          self.defer_autoid = self.engine.on_conflict_defer_autoid;
          self.default_isolation = None;
          self.local_guc_undo_li.clear();
          self.guc_savepoint_li.clear();
          self.pending_routine_li.clear();
          self.routine_savepoint_li.clear();
          self.txn_read_only = false;
          self.explicit_txn = false;
          self
            .engine
            .tier2
            .unlisten(self.tier2_id, self.auth.tenant_id, self.auth.db_id, None)
            .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err))?;
          let _ = self
            .engine
            .advisory
            .release_all(
              self.auth.tenant_id.get(),
              self.auth.db_id.get(),
              self.advisory_session(),
              TimeoutBudget::empty(),
            )
            .await;
          self.engine.lock_wake.signal();
          self.notify_buf.rollback();
          self.reset_output();
        }
        self.out_tag = String::from("DISCARD");
        return Ok(());
      }
      if command_starts(text, "ANALYZE") || command_starts(text, "ANALYSE") {
        return pinned(|| self.exec_analyze(text, budget, abort)).await;
      }
      // These commands are accepted for protocol compatibility. `VACUUM`,
      // `REINDEX` and `CLUSTER` are no-ops: TiKV MVCC garbage collection and
      // index maintenance run automatically, so there is no local heap to
      // rewrite. `COMMENT` is parsed but the embedded catalog stores no
      // comments, so the tag is returned without a catalog write.
      for (kw, tag) in [
        ("REINDEX", "REINDEX"),
        ("VACUUM", "VACUUM"),
        ("CLUSTER", "CLUSTER"),
        ("COMMENT", "COMMENT"),
      ] {
        if command_starts(text, kw) {
          self.out_tag = String::from(tag);
          return Ok(());
        }
      }
      if eq_kw(text, "BEGIN")
        || starts_with_kw(text, "BEGIN")
        || util::has_kw_prefix(text, &["START", "TRANSACTION"])
      {
        return pinned(|| self.exec_begin(text, budget)).await;
      }
      if starts_with_kw(text, "SAVEPOINT") {
        return pinned(|| self.exec_savepoint(text)).await;
      }
      if starts_with_kw(text, "RELEASE") {
        return pinned(|| self.exec_release(text)).await;
      }
      if starts_with_kw(text, "DECLARE") {
        return pinned(|| self.exec_declare(text, budget, abort)).await;
      }
      if starts_with_kw(text, "FETCH") {
        return self.exec_fetch(text, false);
      }
      if starts_with_kw(text, "MOVE") {
        return self.exec_fetch(text, true);
      }
      if starts_with_kw(text, "CLOSE") {
        return self.exec_close(text);
      }

      if starts_with_kw(text, "WITH")
        && pinned(|| {
          self.exec_cte_dml(CteDmlReq {
            text,
            budget,
            abort,
            max_row,
            param_li: param_li.clone(),
            result_fmt_li,
          })
        })
        .await?
      {
        return Ok(());
      }

      if is_tier2_candidate(text) {
        match pinned(|| {
          self.exec_tier2(Tier2ExecReq {
            text,
            budget,
            abort,
            param_li: &param_li,
            result_fmt_li,
          })
        })
        .await
        {
          Ok(true) => return Ok(()),
          Ok(false) => {}
          Err(diag) => {
            let _ = pinned(|| self.abort_statement()).await;
            return Err(diag);
          }
        }
      }

      if let Some(res) = try_exec_repl_pub_query(&self.engine, &self.auth, text) {
        self.col_name_li = res.col_name_li;
        self.col_tymod_li = vec![-1; res.col_ty_li.len()];
        self.col_ty_li = res.col_ty_li;
        self.col_fmt_li = res.col_fmt_li;
        self.out_row_li = res.row_li;
        self.out_tag = res.tag;
        return Ok(());
      }

      if is_ddl_keyword(text) {
        let catalog = pinned(|| self.catalog_snapshot(budget)).await?;
        let explicit = self.txn_state == TransactionStatus::InTransaction;
        if self.txn.is_none() {
          self.txn = Some(Rc::new(Mutex::new(
            pinned(|| self.begin_txn_with(budget, self.default_isolation_level())).await?,
          )));
        }
        let ddl_guc_update_li = Rc::new(RefCell::new(Vec::new()));
        let ddl_outcome = {
          let txn_rc = self.txn.clone();
          let mut overlay_empty = true;
          let mut txn_start_ts = 0_u64;
          if let Some(rc) = txn_rc.as_ref() {
            let guard = rc.lock().await;
            overlay_empty = guard.overlay().is_empty();
            txn_start_ts = guard.start_ts();
          }
          let ddl_effect = Rc::new(RefCell::new(EvalEffect::default()));
          let bridge_owned = txn_rc.as_ref().map(|rc| BridgeCtx {
            engine: self.engine.as_ref(),
            engine_rc: Rc::clone(&self.engine),
            auth: &self.auth,
            auth_clone: self.auth.clone(),
            login_role_name: self.login_auth.role_name.as_str(),
            bypass_rls: self.bypass_rls,
            txn: Rc::clone(rc),
            overlay_empty,
            txn_start_ts,
            stmt_now_micro: self.stmt_now_micro,
            gin_pending: Rc::clone(&self.gin_pending),
            sequence: Rc::clone(&self.sequence),
            gin_pushdown_ok: false,
            catalog: Some(Rc::clone(&catalog)),
            transition_table_map: None,
            guc: &self.guc,
            guc_update_li: Rc::clone(&ddl_guc_update_li),
            budget,
            lock_timeout_ms: self.effective_timeout().lock_ms,
            abort,
            backend_pid: self.backend_pid(),
            pending_sql_cpu_us: 0,
            usage_snapshot: OnceCell::new(),
            effect: ddl_effect,
            stale_schema: Cell::new(false),
            listening_channel_li: self.engine.tier2.listening_channel_li(
              self.tier2_id,
              self.auth.tenant_id,
              self.auth.db_id,
            ),
            tier2_id: self.tier2_id,
          });
          Box::pin(try_exec_ddl(
            ddl::PluginDdl {
              engine: &self.engine,
              auth: &self.auth,
              txn: self.plugin_txn.as_ref(),
              budget,
            },
            txn_rc,
            catalog.as_ref(),
            bridge_owned.as_ref(),
            text,
            explicit,
          ))
          .await
        };
        match ddl_outcome {
          Ok(Some(tag)) => {
            if !explicit && !self.defer_autocommit {
              if let Some(txn_rc) = self.txn.take()
                && let Err(err) = pinned(|| self.commit_txn(txn_rc, budget)).await
              {
                self.gin_discard();
                self.clear_pending_routine();
                let _ = pinned(|| self.abort_statement()).await;
                return Err(err);
              }
              self.release_xact_advisory().await;
            }
            let guc_write_li = take(&mut *ddl_guc_update_li.borrow_mut());
            self.apply_guc_write_li(guc_write_li, budget).await?;
            // Publish the new epoch only after the storage commit succeeded.
            self
              .engine
              .bump_catalog_epoch(self.auth.tenant_id, self.auth.db_id, None);
            self.cached_catalog = None;
            self.out_tag = tag;
            return Ok(());
          }
          Ok(None) => {}
          Err(diag) => {
            let _ = pinned(|| self.abort_statement()).await;
            return Err(diag);
          }
        }
      }

      let this = &mut *self;
      let outcome = pinned(move || {
        this.exec_planned(DispatchReq {
          sql: text,
          budget,
          abort,
          max_row,
          param_li,
          result_fmt_li,
        })
      })
      .await;
      if outcome.is_err() && self.txn_state == TransactionStatus::InTransaction {
        let _ = pinned(|| self.abort_statement()).await;
      }
      outcome
    })
    .await
  }
}
