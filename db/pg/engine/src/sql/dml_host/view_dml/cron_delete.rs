//! `DELETE FROM cron.job_run_details` routing over paged `anydb.cron_run` cleanup.

use core::cell::{Cell, OnceCell};
use std::rc::Rc;

use anydb_base::{OidMap, OwnedDatum, SQLSTATE_INTERNAL_ERROR, SQLSTATE_SYNTAX_ERROR};
use anydb_exec::DataRow;
use anydb_pg_parser::{DeleteStmt, Parsed, Stmt};
use anydb_pg_proto::{PgResult, pg_error};
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::TenantPlaneSpi;
use anydb_spi_type::TenantId;
use anydb_sql_dialect::PgDialect;
use anydb_store::{IsolationLevel, SqlTxn, SqlTxnCfg, SqlTxnHandle, SqlTxnOwner};
use anydb_trigger::RowImage;

use super::{
  exec::run_select_params,
  resolve::{ViewResolveCtx, resolve_view_target},
  returning::{ReturningPlan, ReturningProjReq},
  *,
};
use crate::{
  engine::EmbedCatalog,
  pl_host::{ColumnDesc, EmbedRoutineHost, RoutineTrampoline, SqlOutcome},
  sql::{diag::store_error_diag, exec_bridge::BridgeCtx, format::command_tag},
  static_rel::CRON_RUN_DETAILS_VIEW_ID,
};

const CRON_DELETE_PAGE_KEYS: usize = 1024;

/// Builds a bridge bound to an independent autocommit page transaction.
fn bridge_with_txn<'b, B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  bridge: &'b BridgeCtx<'_, B, P>,
  txn: SqlTxnHandle<B>,
  txn_start_ts: u64,
) -> BridgeCtx<'b, B, P> {
  BridgeCtx {
    engine: bridge.engine,
    engine_rc: Rc::clone(&bridge.engine_rc),
    auth: bridge.auth,
    outer_superuser: bridge.outer_superuser,
    login_role_name: bridge.login_role_name,
    bypass_rls: bridge.bypass_rls,
    txn,
    index_overlay: bridge.index_overlay,
    overlay_empty: true,
    explicit_txn: false,
    txn_start_ts,
    stmt_now_micro: bridge.stmt_now_micro,
    gin_pending: Rc::clone(&bridge.gin_pending),
    hnsw_pending: Rc::clone(&bridge.hnsw_pending),
    fk_ref_cache: Rc::clone(&bridge.fk_ref_cache),
    sequence: Rc::clone(&bridge.sequence),
    gin_pushdown_ok: false,
    catalog: bridge.catalog.clone(),
    transition_table_map: bridge.transition_table_map.clone(),
    after_trigger: Rc::clone(&bridge.after_trigger),
    guc: bridge.guc,
    guc_update_li: Rc::clone(&bridge.guc_update_li),
    budget: bridge.budget,
    lock_timeout_ms: bridge.lock_timeout_ms,
    abort: bridge.abort,
    backend_pid: bridge.backend_pid,
    usage_snapshot: OnceCell::new(),
    effect: Rc::clone(&bridge.effect),
    stale_schema: Cell::new(false),
    listening_channel_li: bridge.listening_channel_li.clone(),
    tier2_id: bridge.tier2_id,
    trampoline: RoutineTrampoline::default(),
  }
}

struct CronPageQueryReq<'a> {
  query_sql: &'a str,
  alias: &'a str,
  select_list: &'a str,
  where_sql: Option<&'a str>,
  inner_pred: Option<&'a str>,
  extra_params: Vec<OwnedDatum>,
  base_params: &'a [OwnedDatum],
  order: &'a str,
  limit: usize,
}

fn build_cron_page_query(req: CronPageQueryReq<'_>) -> (String, Vec<OwnedDatum>) {
  let mut query = format!(
    "SELECT {} FROM ({}) AS {}",
    req.select_list, req.query_sql, req.alias
  );
  let mut pred_li = Vec::new();
  if let Some(inner_pred) = req.inner_pred {
    pred_li.push(format!("({inner_pred})"));
  }
  if let Some(where_sql) = req.where_sql {
    pred_li.push(format!("({where_sql})"));
  }
  if !pred_li.is_empty() {
    query.push_str(" WHERE ");
    query.push_str(&pred_li.join(" AND "));
  }
  query.push_str(" ORDER BY ");
  query.push_str(req.order);
  query.push_str(&format!(" LIMIT {}", req.limit));
  let mut params = req.base_params.to_vec();
  params.extend(req.extra_params);
  (query, params)
}

struct CronPageExecResult {
  page_len: usize,
  exhausted: bool,
  last_cursor: Option<(i64, i64)>,
  affected: usize,
}

struct CronPageRunReq<'a, 'b, B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> {
  bridge: &'a BridgeCtx<'b, B, P>,
  catalog: &'a Rc<EmbedCatalog>,
  view_meta: &'a TableMeta,
  query_sql: &'a str,
  parsed: &'a Parsed<'a>,
  sql: &'a str,
  param_li: &'a [OwnedDatum],
  host: &'a EmbedRoutineHost<B, P>,
  returning: &'a ReturningPlan,
  select_list: &'a str,
  alias: &'a str,
  where_sql: Option<&'a str>,
  job_idx: usize,
  run_idx: usize,
  status_idx: usize,
  tenant_id: TenantId,
  cursor: Option<(i64, i64)>,
  out_rows: &'a mut Vec<DataRow>,
}

async fn execute_cron_page<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  req: CronPageRunReq<'_, '_, B, P>,
) -> PgResult<CronPageExecResult> {
  let base_n = req.param_li.len();
  let order = format!("{}.jobid, {}.runid", req.alias, req.alias);
  let mut page = if let Some((last_job, last_run)) = req.cursor {
    let pred_same_job = format!(
      "{}.jobid = ${} AND {}.runid > ${}",
      req.alias,
      base_n + 1,
      req.alias,
      base_n + 2
    );
    let (query, params) = build_cron_page_query(CronPageQueryReq {
      query_sql: req.query_sql,
      alias: req.alias,
      select_list: req.select_list,
      where_sql: req.where_sql,
      inner_pred: Some(&pred_same_job),
      extra_params: vec![OwnedDatum::Int8(last_job), OwnedDatum::Int8(last_run)],
      base_params: req.param_li,
      order: &order,
      limit: CRON_DELETE_PAGE_KEYS,
    });
    run_select_params(req.bridge, req.catalog, &query, params).await?
  } else {
    let (query, params) = build_cron_page_query(CronPageQueryReq {
      query_sql: req.query_sql,
      alias: req.alias,
      select_list: req.select_list,
      where_sql: req.where_sql,
      inner_pred: None,
      extra_params: Vec::new(),
      base_params: req.param_li,
      order: &order,
      limit: CRON_DELETE_PAGE_KEYS,
    });
    run_select_params(req.bridge, req.catalog, &query, params).await?
  };
  if let Some((last_job, _)) = req.cursor
    && page.len() < CRON_DELETE_PAGE_KEYS
  {
    let pred_later_job = format!("{}.jobid > ${}", req.alias, base_n + 1);
    let (query, params) = build_cron_page_query(CronPageQueryReq {
      query_sql: req.query_sql,
      alias: req.alias,
      select_list: req.select_list,
      where_sql: req.where_sql,
      inner_pred: Some(&pred_later_job),
      extra_params: vec![OwnedDatum::Int8(last_job)],
      base_params: req.param_li,
      order: &order,
      limit: CRON_DELETE_PAGE_KEYS - page.len(),
    });
    let mut more = run_select_params(req.bridge, req.catalog, &query, params).await?;
    page.append(&mut more);
  }
  let page_len = page.len();
  let exhausted = page_len < CRON_DELETE_PAGE_KEYS;
  let mut last_cursor = None;
  type CronKeyRow = ((u64, i64), DataRow);
  let mut key_rows: Vec<CronKeyRow> = Vec::new();
  for row in page {
    let raw_job = row
      .get(req.job_idx)
      .and_then(datum_to_i64)
      .ok_or_else(|| pg_error(SQLSTATE_INTERNAL_ERROR, "cron run page missing jobid"))?;
    let raw_run = row
      .get(req.run_idx)
      .and_then(datum_to_i64)
      .ok_or_else(|| pg_error(SQLSTATE_INTERNAL_ERROR, "cron run page missing runid"))?;
    last_cursor = Some((raw_job, raw_run));
    let Ok(job_id) = u64::try_from(raw_job) else {
      continue;
    };
    let running = matches!(
      row.get(req.status_idx),
      Some(OwnedDatum::Text(status)) if status.as_str() == "running"
    );
    if running {
      continue;
    }
    key_rows.push(((job_id, raw_run), row));
  }
  let mut affected = 0usize;
  if !key_rows.is_empty() {
    let keys: Vec<(u64, i64)> = key_rows.iter().map(|(key, _)| *key).collect();
    let service = req.bridge.engine.cron.service_for(req.bridge.txn.clone());
    let deleted_set = service
      .delete_run_by_keys(req.tenant_id, &keys)
      .await
      .map_err(cron_err_diag)?;
    affected = deleted_set.len();
    if !req.returning.is_empty() {
      for (key, row) in key_rows {
        if !deleted_set.contains(&key) {
          continue;
        }
        let old = RowImage::new(row);
        req.returning.project(ReturningProjReq {
          parsed: req.parsed,
          sql: req.sql,
          meta: req.view_meta,
          host: req.host,
          old: Some(&old),
          new: None,
          out_rows: &mut *req.out_rows,
        })?;
      }
    }
  }
  Ok(CronPageExecResult {
    page_len,
    exhausted,
    last_cursor,
    affected,
  })
}

async fn begin_cron_page_txn<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  bridge: &BridgeCtx<'_, B, P>,
) -> PgResult<(SqlTxnOwner<B>, u64)> {
  let cfg = SqlTxnCfg::new()
    .with_keyspace_id(bridge.engine.store.keyspace.id())
    .with_budget(bridge.budget)
    .with_isolation(IsolationLevel::ReadCommitted)
    .with_lock_wait_ms(bridge.lock_timeout_ms)
    .with_rc_check_ts(bridge.engine.runtime.enable_rc_check_ts)
    .with_owner(Some(bridge.auth.principal_id.get()));
  let mut txn = SqlTxn::begin(bridge.engine.backend.clone(), cfg)
    .await
    .map_err(store_error_diag)?;
  bridge.engine.attach_schema_validator(&mut txn);
  txn.set_budget(bridge.budget);
  txn.set_lock_wait_ms(bridge.lock_timeout_ms);
  txn
    .pin_autocommit_snapshot()
    .await
    .map_err(store_error_diag)?;
  if bridge.engine.store.split_system {
    txn
      .open_system_snapshot(&bridge.engine.store.sys_backend)
      .await
      .map_err(store_error_diag)?;
  }
  let read_ts = txn.stmt_read_ts();
  Ok((SqlTxnOwner::new(txn), read_ts))
}

/// Input bundle for executing `DELETE FROM cron.job_run_details` in bounded pages.
pub(super) struct CronRunDeleteReq<'a, B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> {
  pub(super) bridge: &'a BridgeCtx<'a, B, P>,
  pub(super) catalog: &'a Rc<EmbedCatalog>,
  pub(super) view_meta: &'a TableMeta,
  pub(super) query_sql: &'a str,
  pub(super) parsed: &'a Parsed<'a>,
  pub(super) delete: &'a DeleteStmt<'a>,
  pub(super) sql: &'a str,
  pub(super) param_li: &'a [OwnedDatum],
  pub(super) host: &'a EmbedRoutineHost<B, P>,
}

/// Executes `DELETE FROM cron.job_run_details` through bounded primary-key pages.
pub(super) async fn run_cron_run_details_delete_core<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  req: CronRunDeleteReq<'_, B, P>,
) -> PgResult<(usize, Vec<DataRow>)> {
  let CronRunDeleteReq {
    bridge,
    catalog,
    view_meta,
    query_sql,
    parsed,
    delete,
    sql,
    param_li,
    host,
  } = req;
  if !delete.using_li.is_empty() {
    return Err(pg_error(
      SQLSTATE_SYNTAX_ERROR,
      "DELETE ... USING is not supported on cron.job_run_details",
    ));
  }
  let tenant_id = TenantId::new(bridge.auth.tenant_id.get())
    .ok_or_else(|| pg_error(SQLSTATE_INTERNAL_ERROR, "tenant id must be non-zero"))?;
  let returning = ReturningPlan::new(parsed, view_meta, delete.returning_li);
  let view_pos = |name: &str| {
    view_meta
      .column_li
      .iter()
      .position(|col| col.name.as_str().eq_ignore_ascii_case(name))
  };
  let (job_idx, run_idx, status_idx) = if returning.is_empty() {
    (0, 1, 2)
  } else {
    (
      view_pos("jobid")
        .ok_or_else(|| pg_error(SQLSTATE_INTERNAL_ERROR, "cron view missing jobid"))?,
      view_pos("runid")
        .ok_or_else(|| pg_error(SQLSTATE_INTERNAL_ERROR, "cron view missing runid"))?,
      view_pos("status")
        .ok_or_else(|| pg_error(SQLSTATE_INTERNAL_ERROR, "cron view missing status"))?,
    )
  };
  let alias_name = delete
    .alias
    .as_ref()
    .map_or("job_run_details", |alias| alias.name.as_str());
  let alias = anydb_gen::quote_ident::<PgDialect>(alias_name);
  let select_list = if returning.is_empty() {
    format!("{alias}.jobid, {alias}.runid, {alias}.status")
  } else {
    format!("{alias}.*")
  };
  let where_sql = delete
    .where_clause
    .map(|where_id| parsed.expr(where_id).span().slice(sql).to_owned());
  let mut cursor: Option<(i64, i64)> = None;
  let mut affected = 0usize;
  let mut out_rows = Vec::new();
  loop {
    let page = if bridge.explicit_txn {
      let req = CronPageRunReq {
        bridge,
        catalog,
        view_meta,
        query_sql,
        parsed,
        sql,
        param_li,
        host,
        returning: &returning,
        select_list: &select_list,
        alias: &alias,
        where_sql: where_sql.as_deref(),
        job_idx,
        run_idx,
        status_idx,
        tenant_id,
        cursor,
        out_rows: &mut out_rows,
      };
      execute_cron_page(req).await?
    } else {
      let (owner, read_ts) = begin_cron_page_txn(bridge).await?;
      let handle = owner.handle();
      let page_bridge = bridge_with_txn(bridge, handle, read_ts);
      let page_res = {
        let req = CronPageRunReq {
          bridge: &page_bridge,
          catalog,
          view_meta,
          query_sql,
          parsed,
          sql,
          param_li,
          host,
          returning: &returning,
          select_list: &select_list,
          alias: &alias,
          where_sql: where_sql.as_deref(),
          job_idx,
          run_idx,
          status_idx,
          tenant_id,
          cursor,
          out_rows: &mut out_rows,
        };
        execute_cron_page(req).await
      };
      match page_res {
        Ok(page) => {
          let outcome = owner.commit().await.map_err(store_error_diag)?;
          bridge
            .engine
            .record_txn_usage(&outcome.usage, bridge.auth, outcome.commit_ts);
          page
        }
        Err(err) => {
          let _ = owner.rollback().await;
          return Err(err);
        }
      }
    };
    affected += page.affected;
    if let Some(last_cursor) = page.last_cursor {
      cursor = Some(last_cursor);
    }
    if page.page_len == 0 || page.exhausted {
      break;
    }
  }
  Ok((affected, out_rows))
}

/// Handles `DELETE FROM cron.job_run_details` invoked inside PL/pgSQL.
pub(crate) async fn try_exec_pl_cron_run_details_delete<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  host: &EmbedRoutineHost<B, P>,
  bridge: &BridgeCtx<'_, B, P>,
  catalog: &Rc<EmbedCatalog>,
  sql: &str,
  param_li: &[OwnedDatum],
) -> PgResult<Option<SqlOutcome>> {
  let Ok(parsed) = anydb_pg_parser::parse(sql) else {
    return Ok(None);
  };
  let Some(&stmt_id) = parsed.stmt_li.first().filter(|_| parsed.stmt_li.len() == 1) else {
    return Ok(None);
  };
  let Stmt::Delete(delete) = parsed.stmt(stmt_id) else {
    return Ok(None);
  };
  let resolve_ctx = ViewResolveCtx::new(bridge.engine, catalog, bridge.auth, bridge.guc);
  let Some(view) = resolve_view_target(
    &resolve_ctx,
    &parsed.arena,
    delete.relation,
    delete.alias.as_ref(),
  )
  .filter(|view| view.entry_meta.view_id == CRON_RUN_DETAILS_VIEW_ID) else {
    return Ok(None);
  };
  let returning = ReturningPlan::new(&parsed, &view.meta, delete.returning_li);
  let (affected, row_li) = run_cron_run_details_delete_core(CronRunDeleteReq {
    bridge,
    catalog,
    view_meta: &view.meta,
    query_sql: &view.query_sql,
    parsed: &parsed,
    delete,
    sql,
    param_li,
    host,
  })
  .await?;
  let tag = command_tag("DELETE", affected);
  if returning.is_empty() {
    return Ok(Some(SqlOutcome::tagged(tag)));
  }
  let (name_li, ty_li, _) = returning.layout(&row_li);
  let column_li = name_li
    .into_iter()
    .zip(ty_li)
    .map(|(name, ty)| ColumnDesc {
      name,
      type_oid: OidMap::oid(ty).get(),
    })
    .collect();
  Ok(Some(SqlOutcome {
    tag,
    column_li,
    row_li,
  }))
}
