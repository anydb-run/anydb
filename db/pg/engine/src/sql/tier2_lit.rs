//! Literal argument parsing and folding for direct SQL routine invocations.

use core::{cell::Cell, mem::take};

use anydb_expr::{ExprNode, FuncId};
use anydb_pg_parser::parse;
use anydb_pg_plpgsql::{
  Error as PlError, FunctionKind as PlFunctionKind, SqlAst as PlSqlAst, SqlPiece as PlSqlPiece,
  parse_do,
};
use anydb_plan::{Slot, TableFunc};
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::{CapMask, TenantPlaneSpi};

use super::{
  exec_bridge::internal,
  prelude::value_type,
  routine_arg::{ParsedRoutineArg, routine_param_name_li},
  text::is_ddl_stmt,
  *,
};
use crate::{
  engine::core_state::LiveHostCacheKey,
  pl_host::EmbedRoutineHost,
  tier2::{SqlRoutine, check_execute, definer_identity},
};

const PROBE_REPARSE: usize = 0;
const PROBE_DO_PARSE: usize = 1;
const PROBE_SQL_BIND: usize = 2;
const PROBE_SQL_HIT: usize = 3;

thread_local! {
  static TIER2_PROBE: Cell<[u64; 4]> = const { Cell::new([0; 4]) };
}

fn bump_probe(idx: usize) {
  TIER2_PROBE.with(|slot| {
    let mut cur = slot.get();
    cur[idx] = cur[idx].saturating_add(1);
    slot.set(cur);
  });
}

pub(super) fn record_tier2_reparse() {
  bump_probe(PROBE_REPARSE);
}

/// One `DO` block executed through the session statement dispatcher.
pub(super) struct DoPlan {
  pub(super) body_src: String,
  pub(super) stmt_li: Vec<PlStmt>,
}

/// Parsed outcome of a `DO` block, parsed at most once per statement.
pub(super) enum ClassifiedDo {
  Session(DoPlan),
  Pl(Vec<String>),
}

/// Parses a `DO` block once and classifies it as either a direct session plan
/// or a compiled PL/pgSQL block with pre-extracted DDL preflight SQL.
pub(super) fn classify_do(text: &str) -> ClassifiedDo {
  bump_probe(PROBE_DO_PARSE);
  let Ok(mut func) = parse_do(text) else {
    return ClassifiedDo::Pl(Vec::new());
  };
  if func.kind == PlFunctionKind::Do
    && func.body.decl_li.is_empty()
    && func.body.handler_li.is_empty()
    && do_stmt_supported(&func.body.stmt_li)
    && do_stmt_has_ddl(&func.body.stmt_li)
  {
    return ClassifiedDo::Session(DoPlan {
      body_src: func.body_src,
      stmt_li: take(&mut func.body.stmt_li),
    });
  }
  let preflight_ddl_li = if func.body.handler_li.is_empty() {
    func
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
      .collect()
  } else {
    Vec::new()
  };
  ClassifiedDo::Pl(preflight_ddl_li)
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

/// Whether SQL text parses as a DDL/utility statement.
pub(super) fn do_sql_is_utility(text: &str) -> bool {
  let Ok(parsed) = parse(text) else {
    return false;
  };
  parsed
    .stmt_li
    .first()
    .is_some_and(|&id| is_ddl_stmt(parsed.stmt(id)))
}

/// Inputs to invoke one live `LANGUAGE sql` routine through the session host.
pub(super) struct SqlRoutineCallReq<'a> {
  pub(super) name: &'a str,
  pub(super) search_path: &'a [String],
  pub(super) parsed_arg_li: &'a [ParsedRoutineArg<'a>],
  pub(super) evaluated_arg_li: Option<Vec<OwnedDatum>>,
  pub(super) budget: TimeoutBudget,
  pub(super) abort: &'a AbortToken,
  pub(super) param_li: &'a [OwnedDatum],
  pub(super) result_fmt_li: &'a [FormatCode],
}

fn is_pure_sql_udf_node(node: &PlanNode) -> bool {
  match node {
    PlanNode::SingleRow
    | PlanNode::Values(_)
    | PlanNode::Project { .. }
    | PlanNode::Filter { .. }
    | PlanNode::Limit { .. }
    | PlanNode::Aggregate(_) => true,
    PlanNode::TableFunc(tf) => tf.func != TableFunc::ExtSrf,
    _ => false,
  }
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> EmbedSqlSession<B, P> {
  /// Resets per-core Tier-2 parse and SQL-routine host classification counters.
  pub fn reset_tier2_probe(&self) {
    TIER2_PROBE.with(|slot| slot.set([0; 4]));
  }

  /// Returns `(tier2_reparse_cnt, do_parse_cnt, sql_bind_cnt, sql_cache_hit_cnt)`.
  pub fn tier2_probe_snapshot(&self) -> (u64, u64, u64, u64) {
    TIER2_PROBE.with(|slot| {
      let s = slot.get();
      (
        s[PROBE_REPARSE],
        s[PROBE_DO_PARSE],
        s[PROBE_SQL_BIND],
        s[PROBE_SQL_HIT],
      )
    })
  }

  /// Evaluates a list of SQL expression slices in one `SELECT` batch and
  /// decodes the resulting row into datums while preserving clean output state.
  pub(super) async fn eval_select_expr_li(
    &mut self,
    expr_li: &[&str],
    param_li: &[OwnedDatum],
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<Vec<OwnedDatum>> {
    let mut sql = String::from("SELECT ");
    for (pos, expr) in expr_li.iter().enumerate() {
      if pos != 0 {
        sql.push_str(", ");
      }
      sql.push_str(expr);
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
      // A failed sub-expression evaluation must not leak partial `SELECT`
      // output into the outer routine's command tag or result set.
      self.reset_output();
      return Err(err);
    }
    Ok(self.take_eval_output())
  }

  /// Returns whether a scalar `LANGUAGE sql` routine accesses relations, runs
  /// multiple statements, or uses planner nodes outside synchronous `SqlUdfEval`.
  pub(super) async fn sql_routine_needs_live_host(
    &mut self,
    routine: &SqlRoutine,
    budget: TimeoutBudget,
  ) -> PgResult<bool> {
    if routine.returns_set {
      return Ok(false);
    }
    let (org_id, db_id) = self.scope_ids();
    let db_epoch = self.engine.db_epoch(org_id, db_id);
    let org_epoch = self.engine.sys_org_epoch();
    let search_li = util::effective_search_path(Some(&self.guc.map));
    let tz = self.effective_time_zone();
    let can_cache = !self.plan.has_temp_table && self.txn.index_overlay.borrow().is_empty();
    let cache_key = can_cache.then(|| LiveHostCacheKey {
      org_id: org_id.get(),
      db_id: db_id.get(),
      db_epoch,
      org_epoch,
      role_id: self.identity.auth.principal_id.get(),
      is_superuser: self.identity.auth.is_superuser,
      bypass_rls: self.identity.bypass_rls,
      sig: routine.sig_key(),
      search_path: search_li.clone(),
      time_zone: tz.clone(),
    });
    let cached = cache_key
      .as_ref()
      .and_then(|key| self.engine.core.live_host_decision(key, &routine.exec_body));
    if let Some(needs_live) = cached {
      bump_probe(PROBE_SQL_HIT);
      return Ok(needs_live);
    }

    let catalog = pinned(|| self.catalog_snapshot(budget)).await?;
    let path_ref_li: Vec<&str> = search_li.iter().map(String::as_str).collect();
    let bind_ctx = BindContext::new(
      org_id,
      db_id,
      self.identity.auth.db_name.as_ref(),
      self.identity.auth.principal_name.as_ref(),
    )
    .with_search_path(&path_ref_li)
    .with_time_zone(&tz);
    let role_ctx = RoleContext {
      role_id: RoleId::new(self.identity.auth.principal_id.get()),
      is_superuser: self.identity.auth.is_superuser,
      bypass_rls: self.identity.bypass_rls,
      cap_mask: if self.identity.auth.is_superuser {
        CapMask::ALL
      } else {
        CapMask::from_raw(0)
      },
    };
    bump_probe(PROBE_SQL_BIND);
    let mut needs_live = false;
    let mut stmt_cnt = 0_usize;
    for stmt in util::split_sql_stmt_li(&routine.exec_body) {
      let trimmed = stmt.trim();
      if trimmed.is_empty() {
        continue;
      }
      stmt_cnt += 1;
      if stmt_cnt > 1 {
        needs_live = true;
        break;
      }
      let Ok(plan) = bind_sql(catalog.as_ref(), bind_ctx.clone(), role_ctx, trimmed) else {
        needs_live = true;
        break;
      };
      if plan.stmt_kind() != StmtKind::Select
        || !plan.dml_cte_li.is_empty()
        || plan
          .slot_li
          .iter()
          .any(|slot| matches!(slot, Slot::Subquery(_) | Slot::Window(_)))
        || !plan.node_li.iter().all(is_pure_sql_udf_node)
        || plan.expr_node_li.iter().any(|node| {
          matches!(
            node,
            ExprNode::FuncCall { id, .. }
              if matches!(id, FuncId::Notify | FuncId::Sleep) || id.is_sys_func()
          )
        })
      {
        needs_live = true;
        break;
      }
    }
    if let Some(key) = cache_key {
      self
        .engine
        .core
        .store_live_host_decision(key, &routine.exec_body, needs_live);
    }
    Ok(needs_live)
  }

  async fn cleanup_routine_host_err(
    &mut self,
    host: &mut EmbedRoutineHost<B, P>,
    explicit: bool,
    budget: TimeoutBudget,
  ) {
    if host.ddl_changed.get() {
      let (org_id, db_id) = self.scope_ids();
      self.engine.bump_catalog_epoch(org_id, db_id, None);
      self.plan.cached_catalog = None;
    }
    if explicit {
      let _ = host.rollback_live_sp().await;
    } else if let Err(cleanup_err) = self.reset_txn_after_abort(budget, true).await {
      log::debug!("aborted routine cleanup reported: {cleanup_err:?}");
    }
  }

  /// Executes a table/DML `LANGUAGE sql` call on the live transaction host.
  pub(super) async fn run_sql_routine(&mut self, req: SqlRoutineCallReq<'_>) -> PgResult<()> {
    let SqlRoutineCallReq {
      name,
      search_path,
      parsed_arg_li,
      evaluated_arg_li,
      budget,
      abort,
      param_li,
      result_fmt_li,
    } = req;
    let explicit = self.txn.state == TransactionStatus::InTransaction;
    let (org_id, db_id) = self.scope_ids();
    let arg_li = match evaluated_arg_li {
      Some(arg_li) => arg_li,
      None => {
        let named_name_li: Vec<String> = parsed_arg_li
          .iter()
          .filter_map(|arg| match arg {
            ParsedRoutineArg::Named { name, .. } => Some(name.as_str().to_owned()),
            ParsedRoutineArg::Positional(_) => None,
          })
          .collect();
        let param_name_li = if named_name_li.is_empty() {
          Vec::new()
        } else {
          let named_ref_li: Vec<&str> = named_name_li.iter().map(String::as_str).collect();
          let sql_cand_li = self.engine.tier2.sql_call_candidate_li(
            org_id,
            db_id,
            name,
            search_path,
            parsed_arg_li.len(),
          );
          routine_param_name_li(&[], &sql_cand_li, &named_ref_li).ok_or_else(|| {
            pg_error(
              SQLSTATE_UNDEFINED_FUNCTION,
              format!("function \"{name}\" does not exist"),
            )
          })?
        };
        self
          .eval_parsed_routine_arg_li_named(parsed_arg_li, &param_name_li, param_li, budget, abort)
          .await?
      }
    };
    let Some(routine) =
      self
        .engine
        .tier2
        .resolve_sql_call(org_id, db_id, name, search_path, &arg_li)
    else {
      return Err(pg_error(
        SQLSTATE_UNDEFINED_FUNCTION,
        format!("function \"{name}\" does not exist"),
      ));
    };
    // The caller's `EXECUTE` privilege is checked before the definer identity
    // is resolved, so ownership never authorizes a strict NULL call either.
    check_execute(&self.engine, &self.identity.auth, &routine.sig_text())?;
    let value = if routine.strict && arg_li.iter().any(OwnedDatum::is_null) {
      OwnedDatum::Null
    } else {
      if self.txn.shared.is_none() {
        self.txn.shared = Some(SqlTxnOwner::new(
          self
            .begin_txn_with(budget, self.default_isolation_level())
            .await?,
        ));
      }
      let Some(txn_handle) = self.txn.shared.as_ref().map(SqlTxnOwner::handle) else {
        return Err(internal("transaction was not started"));
      };
      let (routine_auth, routine_bypass) = if routine.security_definer {
        definer_identity(
          &self.engine,
          &self.identity.auth,
          &routine.sig_key().sig_text(),
          self.env.stmt_now_micro,
          budget,
        )
        .await?
      } else {
        (self.identity.auth.clone(), self.identity.bypass_rls)
      };
      let mut host = self
        .build_routine_host(
          txn_handle.clone(),
          routine_auth,
          routine_bypass,
          budget,
          abort,
        )
        .await?;
      #[cfg(feature = "cron")]
      let _cron_txn = self
        .engine
        .cron
        .bind_txn(self.cron_key(), txn_handle.clone());
      let _mail_txn =
        self
          .engine
          .mail
          .bind_txn(self.mail_key(), txn_handle, self.identity.auth.clone());
      if explicit {
        host
          .push_live_sp()
          .await
          .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
      }
      let eval_guard = self.engine.eval_guard(&self.sequence);
      let mut last_datum = OwnedDatum::Null;
      let mut exec_err = None;
      for stmt in util::split_sql_stmt_li(&routine.exec_body) {
        let trimmed = stmt.trim();
        if trimmed.is_empty() {
          continue;
        }
        loop {
          match host.execute_sql(trimmed, &arg_li).await {
            Ok(outcome) => {
              last_datum = outcome.first_datum();
              break;
            }
            Err(PlError::SequenceRefill) => {
              if let Err(err) = host.refill_sequence_pending().await {
                exec_err = Some(Box::new(Tier2Error::from_pl(err).to_diag()));
                break;
              }
            }
            Err(err) => {
              exec_err = Some(Box::new(Tier2Error::from_pl(err).to_diag()));
              break;
            }
          }
        }
        if exec_err.is_some() {
          break;
        }
      }
      drop(eval_guard);
      if let Some(diag) = exec_err {
        self
          .cleanup_routine_host_err(&mut host, explicit, budget)
          .await;
        return Err(diag);
      }
      if explicit {
        host
          .release_live_sp()
          .await
          .map_err(|err| Box::new(Tier2Error::from_pl(err).to_diag()))?;
      }
      if let Err(err) = self
        .finish_host_effects(&host, budget, abort, explicit)
        .await
      {
        self
          .cleanup_routine_host_err(&mut host, explicit, budget)
          .await;
        return Err(err);
      }
      if !explicit && self.txn.shared.is_some() {
        self
          .finish_autocommit_txn(txn::control::AutocommitFinishReq {
            budget,
            abort,
            fence_li: &[],
            fence_armed: false,
            fast_committed: false,
            clear_cursors: true,
          })
          .await?;
      }
      last_datum
    };
    let ty = if routine.ret_ty != SqlType::Unknown {
      routine.ret_ty
    } else {
      value_type(&value)
    };
    let col_label = name.rsplit('.').next().unwrap_or(name).to_owned();
    let mut row_li = vec![vec![value]];
    self.encode_flat_row_li(
      &mut row_li,
      Rc::new(vec![col_label]),
      Rc::new(vec![ty]),
      Rc::new(vec![-1]),
      result_fmt_li,
    )?;
    self.output.out_tag = String::from("SELECT 1");
    Ok(())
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
    let explicit = self.txn.state == TransactionStatus::InTransaction;
    if self.txn.shared.is_none() {
      let txn = self
        .begin_txn_with(budget, self.default_isolation_level())
        .await?;
      self.txn.shared = Some(SqlTxnOwner::new(txn));
    }
    if !explicit {
      self.txn.state = TransactionStatus::InTransaction;
    }
    let outcome = Box::pin(self.do_stmt_run(plan, &plan.stmt_li, budget, abort)).await;
    match outcome {
      Ok(()) => {
        if !explicit {
          pinned(|| {
            self.finish_autocommit_txn(txn::control::AutocommitFinishReq {
              budget,
              abort,
              fence_li: &[],
              fence_armed: false,
              fast_committed: false,
              clear_cursors: true,
            })
          })
          .await?;
        }
        Ok(())
      }
      Err(diag) => {
        if !explicit {
          // Restore Idle before aborting so an autocommit DO failure rolls
          // back instead of trapping the session in FailedTransaction.
          self.txn.state = TransactionStatus::Idle;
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
    let expr_text = format!("({})", cond.span.slice(plan.body_src.as_str()));
    let eval_li = self
      .eval_select_expr_li(&[expr_text.as_str()], &[], budget, abort)
      .await?;
    Ok(match eval_li.first() {
      Some(OwnedDatum::Bool(val)) => *val,
      Some(OwnedDatum::Int4(val)) => *val == 1,
      Some(OwnedDatum::Int8(val)) => *val == 1,
      Some(OwnedDatum::Text(val)) => matches!(val.as_str(), "t" | "true" | "TRUE" | "1"),
      _ => false,
    })
  }
}
