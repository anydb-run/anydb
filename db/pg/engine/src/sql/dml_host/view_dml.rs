//! View `INSTEAD OF` row-trigger execution.
//!
//! Views are not base tables, so the shared DML operators never see them. This
//! module intercepts a single-table `INSERT`, `UPDATE` or `DELETE` whose target
//! view carries an `INSTEAD OF` row trigger, builds the `OLD`/`NEW` images
//! against the view column shape and drives `TriggerRunner::instead_of_row`.

use core::cell::{Cell, OnceCell};
#[cfg(not(feature = "cron"))]
use core::marker::PhantomData;
use std::rc::Rc;

use anydb_base::{
  ColId, DatabaseId, OidMap, OrgId, OwnedDatum, RoleId, TableId, TierPolicy, TimeoutBudget,
};
#[cfg(feature = "cron")]
use anydb_base::{
  SQLSTATE_INTERNAL_ERROR, SQLSTATE_INVALID_PARAMETER_VALUE, SQLSTATE_LOCK_NOT_AVAILABLE,
  SQLSTATE_PROGRAM_LIMIT_EXCEEDED, SQLSTATE_SERIALIZATION_FAILURE, SQLSTATE_UNDEFINED_OBJECT,
};
use anydb_catalog::{ColumnMeta, ReplicaIdentity, TableMeta};
use anydb_exec::DataRow;
use anydb_expr::EvalEffect;
use anydb_pg_binder::{ResolvedRelationKind, resolve_relation_target};
use anydb_pg_err::{SQLSTATE_SYNTAX_ERROR, SQLSTATE_UNDEFINED_COLUMN};
use anydb_pg_parser::{Alias, AstArena, Expr, ExprAstId, Node, NodeList, Parsed, Stmt, StmtId};
use anydb_pg_proto::{FormatCode, TransactionStatus};
use anydb_plan::{BindContext, CatalogView, ViewMeta};
#[cfg(feature = "cron")]
use anydb_spi_cron::CronErr;
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::{SessionIdentity, TenantPlaneSpi};
use anydb_spi_type::SqlType;
use anydb_sql_dialect::PgDialect;
use anydb_store::{SqlTxn, SqlTxnOwner};
use anydb_trigger::{Event, Level, RowImage, Timing, TriggerSet};
use hio_sync::AbortToken;
use ihash::HashMap;

use super::*;
#[cfg(feature = "cron")]
use crate::static_rel::CRON_RUN_DETAILS_VIEW_ID;
use crate::{
  EmbedSqlSession,
  engine::{
    EmbedCatalog, EngineCtx, ObjAclKind, PRIV_DELETE, PRIV_INSERT, PRIV_SELECT, PRIV_UPDATE,
    ViewEntry,
  },
  pl_host::{ColumnDesc, EmbedRoutineHost, RoutineTrampoline, SqlOutcome},
  sql::{
    diag::{internal, store_error_diag},
    exec_bridge::{BridgeCtx, ObjPrivReq, check_obj_priv},
    format::command_tag,
    plan_run::delay_abortable,
    txn::control::CommitError,
    util::effective_search_path,
  },
  static_rel::{cron_view_entries, mail_view_entries},
  tier2::{AfterTriggerState, InsteadOfRowReq, view_trigger_rel_id},
};

#[cfg(feature = "cron")]
mod cron_delete;
mod exec;
mod pl;
mod priv_check;
mod resolve;
mod returning;
mod write;

#[cfg(feature = "cron")]
pub(crate) use cron_delete::try_exec_pl_cron_run_details_delete;
pub(crate) use pl::try_exec_pl_view_dml;
use priv_check::view_required_priv;
pub(crate) use resolve::view_dml_describe_sql;
use resolve::{ResolvedView, ViewResolveCtx};
use returning::ReturningPlan;
use write::{view_delete, view_insert, view_update};

/// Execution inputs of one view DML statement.
pub(in crate::sql) struct ViewDmlReq<'a> {
  pub(in crate::sql) parsed: &'a Parsed<'a>,
  pub(in crate::sql) stmt_id: StmtId,
  pub(in crate::sql) sql: &'a str,
  pub(in crate::sql) param_li: &'a [OwnedDatum],
  pub(in crate::sql) budget: TimeoutBudget,
  pub(in crate::sql) abort: &'a AbortToken,
  pub(in crate::sql) result_fmt_li: &'a [FormatCode],
}

enum ViewDmlKind<'a> {
  InsteadOf {
    required: u16,
    trigger_set: Rc<TriggerSet>,
    #[cfg(not(feature = "cron"))]
    _marker: PhantomData<&'a ()>,
  },
  #[cfg(feature = "cron")]
  CronRunDetailsDelete { param_li: &'a [OwnedDatum] },
}

/// Resolved view target and execution inputs of one view DML statement.
struct ViewDmlRunReq<'a> {
  parsed: &'a Parsed<'a>,
  stmt_id: StmtId,
  sql: &'a str,
  view_meta: &'a ViewMeta,
  meta: TableMeta,
  from_sql: String,
  #[cfg(feature = "cron")]
  query_sql: String,
  event: Event,
  kind: ViewDmlKind<'a>,
  returning_li: NodeList,
  budget: TimeoutBudget,
  abort: &'a AbortToken,
  result_fmt_li: &'a [FormatCode],
}

/// Shared inputs of one view write handler.
struct ViewWriteCtx<'a, B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> {
  bridge: &'a BridgeCtx<'a, B, P>,
  catalog: &'a Rc<EmbedCatalog>,
  meta: &'a TableMeta,
  relation_sql: &'a str,
  parsed: &'a Parsed<'a>,
  sql: &'a str,
  trigger_set: &'a TriggerSet,
  host: &'a mut EmbedRoutineHost<B, P>,
  returning: &'a ReturningPlan,
  out_rows: &'a mut Vec<DataRow>,
  affected: &'a mut usize,
  budget: TimeoutBudget,
  abort: &'a AbortToken,
}

/// Inputs of one `INSTEAD OF` row trigger invocation.
struct ViewFireReq<'a, B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> {
  bridge: &'a BridgeCtx<'a, B, P>,
  meta: &'a TableMeta,
  set: &'a TriggerSet,
  event: Event,
  old: Option<&'a RowImage>,
  new: Option<RowImage>,
  host: &'a mut EmbedRoutineHost<B, P>,
  budget: TimeoutBudget,
  abort: &'a AbortToken,
}

/// Evaluates a parsed row statement against a view's trigger set.
impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> EmbedSqlSession<B, P> {
  /// Handles a DML statement whose target is a view with an `INSTEAD OF` row
  /// trigger. Returns `false` so callers fall back to the regular binder path
  /// when the statement does not match that shape.
  pub(in crate::sql) async fn try_exec_view_dml(&mut self, req: ViewDmlReq<'_>) -> PgResult<bool> {
    let ViewDmlReq {
      parsed,
      stmt_id,
      sql,
      param_li,
      budget,
      abort,
      result_fmt_li,
    } = req;
    let (event, relation, alias, returning_li) = match parsed.stmt(stmt_id) {
      Stmt::Insert(insert) => (
        Event::Insert,
        insert.relation,
        insert.alias.as_ref(),
        insert.returning_li,
      ),
      Stmt::Update(update) => (
        Event::Update,
        update.relation,
        update.alias.as_ref(),
        update.returning_li,
      ),
      Stmt::Delete(delete) => (
        Event::Delete,
        delete.relation,
        delete.alias.as_ref(),
        delete.returning_li,
      ),
      _ => return Ok(false),
    };
    let catalog = pinned(|| self.catalog_snapshot(budget)).await?;
    let Some(view) = self.resolve_view_target(&catalog, &parsed.arena, relation, alias) else {
      return Ok(false);
    };
    #[cfg(feature = "cron")]
    if event == Event::Delete && view.entry_meta.view_id == CRON_RUN_DETAILS_VIEW_ID {
      let ResolvedView {
        entry_meta,
        meta,
        from_sql,
        query_sql,
        ..
      } = view;
      self
        .run_view_dml(ViewDmlRunReq {
          parsed,
          stmt_id,
          sql,
          view_meta: &entry_meta,
          meta,
          from_sql,
          query_sql,
          event,
          kind: ViewDmlKind::CronRunDetailsDelete { param_li },
          returning_li,
          budget,
          abort,
          result_fmt_li,
        })
        .await?;
      return Ok(true);
    }
    #[cfg(not(feature = "cron"))]
    let _ = param_li;
    let required = view_required_priv(parsed, stmt_id, &view.meta, event);
    let rel_id = view_trigger_rel_id(
      OrgId::new(self.identity.auth.tenant_id.get()),
      DatabaseId::new(self.identity.auth.db_id.get()),
      view.entry_meta.view_id,
    );
    let Some(trigger_set) = self.engine.tier2.trigger_set(rel_id) else {
      return Ok(false);
    };
    if !trigger_set.mask().has(Timing::InsteadOf, Level::Row, event) {
      return Ok(false);
    }
    let ResolvedView {
      entry_meta,
      meta,
      from_sql,
      #[cfg(feature = "cron")]
      query_sql,
      ..
    } = view;
    self
      .run_view_dml(ViewDmlRunReq {
        parsed,
        stmt_id,
        sql,
        view_meta: &entry_meta,
        meta,
        from_sql,
        #[cfg(feature = "cron")]
        query_sql,
        event,
        kind: ViewDmlKind::InsteadOf {
          required,
          trigger_set,
          #[cfg(not(feature = "cron"))]
          _marker: PhantomData,
        },
        returning_li,
        budget,
        abort,
        result_fmt_li,
      })
      .await?;
    Ok(true)
  }

  async fn run_view_dml(&mut self, req: ViewDmlRunReq<'_>) -> PgResult<()> {
    let ViewDmlRunReq {
      parsed,
      stmt_id,
      sql,
      view_meta,
      meta,
      from_sql,
      #[cfg(feature = "cron")]
      query_sql,
      event,
      kind,
      returning_li,
      budget,
      abort,
      result_fmt_li,
    } = req;
    let explicit = self.txn.state == TransactionStatus::InTransaction;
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
    #[cfg(feature = "cron")]
    let _cron_txn = self
      .engine
      .cron
      .bind_txn(self.cron_key(), txn_handle.clone());
    let _mail_txn = self.engine.mail.bind_txn(
      self.mail_key(),
      txn_handle.clone(),
      self.identity.auth.clone(),
    );
    let (overlay_empty, stmt_read_ts) = {
      let mut guard = match txn_handle.lease() {
        Ok(guard) => guard,
        Err(err) => {
          self.abort_failed_view_dml(explicit).await;
          return Err(store_error_diag(err));
        }
      };
      guard.set_budget(budget);
      guard.set_lock_wait_ms(self.effective_timeout().lock_ms);
      let snap_res = if explicit {
        guard.begin_stmt_snapshot().await
      } else {
        guard.pin_autocommit_snapshot().await
      };
      if let Err(err) = snap_res {
        drop(guard);
        self.abort_failed_view_dml(explicit).await;
        return Err(store_error_diag(err));
      }
      (
        guard.overlay().is_none_or(|overlay| overlay.is_empty()),
        guard.stmt_read_ts(),
      )
    };
    let catalog = match pinned(|| self.catalog_snapshot(budget)).await {
      Ok(catalog) => catalog,
      Err(err) => {
        self.abort_failed_view_dml(explicit).await;
        return Err(err);
      }
    };
    let eval_effect = Rc::new(RefCell::new(EvalEffect::default()));
    eval_effect
      .borrow_mut()
      .set_time_zone_name(&self.effective_time_zone());
    let guc_update_li = Rc::new(RefCell::new(Vec::new()));
    let bridge = BridgeCtx {
      engine: self.engine.as_ref(),
      engine_rc: Rc::clone(&self.engine),
      auth: &self.identity.auth,
      outer_superuser: self.identity.auth.is_superuser,
      login_role_name: self.identity.login_auth.principal_name.as_ref(),
      bypass_rls: self.identity.bypass_rls,
      txn: txn_handle.clone(),
      index_overlay: &self.txn.index_overlay,
      overlay_empty,
      explicit_txn: explicit,
      txn_start_ts: stmt_read_ts,
      stmt_now_micro: self.env.stmt_now_micro,
      gin_pending: Rc::clone(&self.txn.gin_pending),
      hnsw_pending: Rc::clone(&self.txn.hnsw_pending),
      fk_ref_cache: Rc::clone(&self.txn.fk_ref_cache),
      sequence: Rc::clone(&self.sequence),
      gin_pushdown_ok: false,
      catalog: Some(Rc::clone(&catalog)),
      transition_table_map: None,
      after_trigger: Rc::clone(&self.txn.after_trigger),
      guc: &self.guc.map,
      guc_update_li: Rc::clone(&guc_update_li),
      budget,
      lock_timeout_ms: self.effective_timeout().lock_ms,
      abort,
      backend_pid: self.backend_pid(),
      usage_snapshot: OnceCell::new(),
      effect: Rc::clone(&eval_effect),
      stale_schema: Cell::new(false),
      listening_channel_li: self.engine.tier2.listening_channel_li(
        self.env.tier2_id,
        OrgId::new(self.identity.auth.tenant_id.get()),
        DatabaseId::new(self.identity.auth.db_id.get()),
      ),
      tier2_id: self.env.tier2_id,
      trampoline: RoutineTrampoline::default(),
    };
    let Some(mut host) = bridge.routine_host() else {
      drop(bridge);
      self.abort_failed_view_dml(explicit).await;
      return Err(internal("routine host is unavailable"));
    };
    let mut rows: Vec<DataRow> = Vec::new();
    let returning = ReturningPlan::new(parsed, &meta, returning_li);
    let mut affected = 0usize;
    let outcome = match kind {
      ViewDmlKind::InsteadOf {
        required,
        trigger_set,
        ..
      } => {
        let priv_req = ObjPrivReq {
          kind: ObjAclKind::View,
          obj_id: u64::from(view_meta.view_id),
          schema_id: view_meta.schema_id,
          required,
          name: view_meta.name.as_str(),
          kind_label: "view",
        };
        let priv_check = check_obj_priv(
          self.engine.as_ref(),
          &self.identity.auth,
          Some(catalog.as_ref()),
          &priv_req,
          u32::try_from(self.backend_pid())
            .ok()
            .filter(|pid| *pid != 0),
        );
        let mut write_ctx = ViewWriteCtx {
          bridge: &bridge,
          catalog: &catalog,
          meta: &meta,
          relation_sql: &from_sql,
          parsed,
          sql,
          trigger_set: &trigger_set,
          host: &mut host,
          returning: &returning,
          out_rows: &mut rows,
          affected: &mut affected,
          budget,
          abort,
        };
        match priv_check {
          Err(err) => Err(err),
          Ok(()) => match parsed.stmt(stmt_id) {
            Stmt::Insert(insert) => view_insert(&mut write_ctx, insert).await,
            Stmt::Update(update) => view_update(&mut write_ctx, update).await,
            Stmt::Delete(delete) => view_delete(&mut write_ctx, delete).await,
            _ => Ok(()),
          },
        }
      }
      #[cfg(feature = "cron")]
      ViewDmlKind::CronRunDetailsDelete { param_li } => match parsed.stmt(stmt_id) {
        Stmt::Delete(delete) => {
          cron_delete::run_cron_run_details_delete_core(cron_delete::CronRunDeleteReq {
            bridge: &bridge,
            catalog: &catalog,
            view_meta: &meta,
            query_sql: &query_sql,
            parsed,
            delete,
            sql,
            param_li,
            host: &host,
          })
          .await
          .map(|(cnt, out)| {
            affected = cnt;
            rows = out;
          })
        }
        _ => Ok(()),
      },
    };
    drop(host);
    drop(bridge);
    let (pair, outcome) = match txn_handle.lease() {
      Ok(mut guard) => (guard.detach_stmt_snapshot(), outcome),
      Err(err) => ((None, None), outcome.and(Err(store_error_diag(err)))),
    };
    SqlTxn::<B>::rollback_stmt_txn_pair(pair).await;
    if let Err(err) = outcome {
      self.abort_failed_view_dml(explicit).await;
      return Err(err);
    }
    let (staged, sleep_sec) = {
      let effect = eval_effect.borrow();
      (self.stage_eval_notify(&effect), effect.sleep_sec)
    };
    let pre_commit_res = match staged {
      Ok(()) if sleep_sec.is_finite() && sleep_sec > 0.0 => {
        pinned(|| delay_abortable(sleep_sec, abort, budget)).await
      }
      Ok(()) => Ok(()),
      Err(err) => Err(err),
    };
    if let Err(err) = pre_commit_res {
      self.abort_failed_view_dml(explicit).await;
      return Err(err);
    }
    let mut guc_write_li = guc_update_li.borrow_mut().drain(..).collect::<Vec<_>>();
    if !explicit {
      guc_write_li.retain(|write| !write.is_local);
    }
    if !guc_write_li.is_empty()
      && let Err(err) = pinned(|| self.apply_guc_write_li(guc_write_li, budget)).await
    {
      self.abort_failed_view_dml(explicit).await;
      return Err(err);
    }
    if !explicit {
      if self.txn.after_trigger.borrow().has_pending_deferred()
        && let Err(err) = pinned(|| self.flush_deferred_triggers(budget, abort)).await
      {
        self.abort_failed_view_dml(explicit).await;
        return Err(err);
      }
      AfterTriggerState::clear_all(&self.txn.after_trigger).await;
      if let Some(txn_owner) = self.txn.shared.take() {
        let dirty = !self.txn.notify_buf.is_empty()
          || !self.txn.gin_pending.borrow().is_empty()
          || !self.txn.hnsw_pending.borrow().is_empty()
          || !self.txn.pending_routine_li.is_empty();
        let lease_pristine = txn_owner
          .lease()
          .map(|guard| guard.is_autocommit_read_pristine());
        let pristine = !dirty
          && match lease_pristine {
            Ok(pristine) => pristine,
            Err(err) => {
              let _ = pinned(|| txn_owner.rollback()).await;
              self.release_xact_advisory().await;
              self.gin_discard();
              self.clear_pending_routine();
              self.txn.notify_buf.rollback();
              return Err(store_error_diag(err));
            }
          };
        if !pristine {
          match pinned(|| self.commit_txn(txn_owner, budget)).await {
            Ok(_) => {}
            Err(CommitError::PreCommit(err)) => {
              self.release_xact_advisory().await;
              self.gin_discard();
              self.clear_pending_routine();
              self.txn.notify_buf.rollback();
              return Err(err);
            }
            Err(CommitError::PostCommit { outcome: _, err }) => {
              self.finish_committed_session(false).await;
              if let Err(lock_err) =
                pinned(|| self.release_table_locks_durable(TimeoutBudget::empty())).await
              {
                log::warn!("view DML table lock release failed: {lock_err:?}");
              }
              return Err(err);
            }
          }
        }
      }
      if self.engine.cluster.advisory.held_cnt() > 0 {
        self.release_xact_advisory().await;
      }
      if !self.txn.notify_buf.is_empty() {
        let committed = self.txn.notify_buf.commit();
        self.engine.tier2.deliver_from(
          u32::try_from(self.backend_pid()).unwrap_or(0),
          OrgId::new(self.identity.auth.tenant_id.get()),
          DatabaseId::new(self.identity.auth.db_id.get()),
          &committed,
        );
      }
    }
    self.output.out_tag = match event {
      Event::Insert => command_tag("INSERT 0", affected),
      Event::Update => command_tag("UPDATE", affected),
      Event::Delete => command_tag("DELETE", affected),
      _ => String::new(),
    };
    if returning.is_empty() {
      self.clear_flat_rows();
      self.output.col_tymod_li = None;
      self.output.col_fmt_li.clear();
      return Ok(());
    }
    let (name_li, ty_li, mod_li) = returning.layout(&rows);
    self.encode_flat_row_li(
      &mut rows,
      Rc::new(name_li),
      Rc::new(ty_li),
      Rc::new(mod_li),
      result_fmt_li,
    )
  }

  /// Detaches any active statement snapshot and resets failed view DML state.
  async fn abort_failed_view_dml(&mut self, explicit: bool) {
    if let Some(txn_owner) = self.txn.shared.as_ref()
      && let Ok(mut guard) = txn_owner.lease()
    {
      let pair = guard.detach_stmt_snapshot();
      drop(guard);
      SqlTxn::<B>::rollback_stmt_txn_pair(pair).await;
    }
    if explicit {
      self.txn.state = TransactionStatus::FailedTransaction;
      return;
    }
    if let Some(txn_owner) = self.txn.shared.take() {
      let _ = pinned(|| txn_owner.rollback()).await;
    }
    self.release_xact_advisory().await;
    self.gin_discard();
    self.clear_pending_routine();
    self.txn.notify_buf.rollback();
    AfterTriggerState::clear_all(&self.txn.after_trigger).await;
    self.txn.start = None;
    self.txn.state = TransactionStatus::Idle;
  }

  fn resolve_view_target(
    &self,
    catalog: &EmbedCatalog,
    arena: &AstArena<'_>,
    relation: NodeList,
    alias: Option<&Alias<'_>>,
  ) -> Option<ResolvedView> {
    let resolve_ctx =
      ViewResolveCtx::new(&self.engine, catalog, &self.identity.auth, &self.guc.map);
    resolve::resolve_view_target(&resolve_ctx, arena, relation, alias)
  }
}

#[cfg(feature = "cron")]
fn datum_to_i64(datum: &OwnedDatum) -> Option<i64> {
  Some(match datum {
    OwnedDatum::Int1(v) => i64::from(*v),
    OwnedDatum::Int2(v) => i64::from(*v),
    OwnedDatum::Int4(v) => i64::from(*v),
    OwnedDatum::Int8(v) => *v,
    OwnedDatum::Uint1(v) => i64::from(*v),
    OwnedDatum::Uint2(v) => i64::from(*v),
    OwnedDatum::Uint4(v) => i64::from(*v),
    OwnedDatum::Uint8(v) => i64::try_from(*v).ok()?,
    _ => return None,
  })
}

#[cfg(feature = "cron")]
fn cron_err_diag(err: CronErr) -> Box<PgDiag> {
  match err {
    CronErr::InvalidExpr(msg) => pg_error(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      format!("invalid schedule: {msg}"),
    ),
    CronErr::InvalidTz => pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, "invalid timezone offset"),
    CronErr::InvalidParam(msg) => pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, msg.to_string()),
    CronErr::JobNotFound => pg_error(SQLSTATE_UNDEFINED_OBJECT, "cron job not found"),
    CronErr::EpochFenced | CronErr::ClaimFenced => pg_error(
      SQLSTATE_SERIALIZATION_FAILURE,
      "cron lease fenced by a newer generation",
    ),
    CronErr::ClaimExhausted => pg_error(
      SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
      "cron claim generation exhausted",
    ),
    CronErr::KeyLocked => pg_error(SQLSTATE_LOCK_NOT_AVAILABLE, "cron key is locked"),
    CronErr::Store(msg) => pg_error(SQLSTATE_INTERNAL_ERROR, format!("cron store error: {msg}")),
    CronErr::Target(msg) => pg_error(SQLSTATE_INTERNAL_ERROR, format!("cron target error: {msg}")),
    _ => pg_error(SQLSTATE_INTERNAL_ERROR, "cron operation failed"),
  }
}

/// Collects identifier parts from a qualified relation list.
fn node_list_idents(arena: &anydb_pg_parser::AstArena<'_>, list: NodeList) -> Option<Vec<String>> {
  let mut out = Vec::new();
  for &id in arena.list_slice(list) {
    let Node::Ident(ident) = arena.node(id) else {
      return None;
    };
    out.push(ident.as_str().to_owned());
  }
  (!out.is_empty()).then_some(out)
}

/// View column ordinal for one column name.
fn column_ordinal(meta: &TableMeta, name: &str) -> PgResult<usize> {
  meta
    .column_li
    .iter()
    .position(|col| !col.dropped && col.name.as_str().eq_ignore_ascii_case(name))
    .ok_or_else(|| {
      pg_error(
        SQLSTATE_UNDEFINED_COLUMN,
        format!("column \"{name}\" does not exist"),
      )
    })
}

/// Column name of one assignment target expression.
fn assignment_column(parsed: &Parsed<'_>, target: ExprAstId) -> PgResult<String> {
  let Expr::ColumnRef { field_li, .. } = parsed.expr(target) else {
    return Err(pg_error(
      SQLSTATE_SYNTAX_ERROR,
      "unsupported assignment target",
    ));
  };
  for &id in parsed.arena.list_slice(*field_li).iter().rev() {
    if let Node::Ident(ident) = parsed.arena.node(id) {
      return Ok(ident.as_str().to_owned());
    }
  }
  Err(pg_error(
    SQLSTATE_SYNTAX_ERROR,
    "unsupported assignment target",
  ))
}
