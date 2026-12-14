//! MariaDB statement execution over the shared SQL and storage layers.
//!
//! One `COM_QUERY` or `COM_STMT_EXECUTE` statement is parsed by
//! `db/mariadb/parser`, bound by `sql/plan<MariaDbDialect>`, executed by
//! `sql/exec<MariaDbDialect>` and stored by `engine/store`. MariaDB's
//! two-level namespace, implicit-commit DDL and `AUTO_INCREMENT` sequencing
//! are the only engine-specific policies on top of that shared pipeline.

mod coerce;
mod ddl;
mod dml;
mod privilege;
pub(crate) mod program;
pub(crate) mod select;
pub(crate) mod show;
mod user;
pub(crate) mod util;

use std::{rc::Rc, time::Instant};

use anydb_base::{DatabaseId, PrivFlag, RoleId, SqlType, TenantId, TimeoutBudget, UsageSlice};
use anydb_catalog::DatabaseMeta;
use anydb_exec::ddl_implicit_commit;
use anydb_kv::KvClient;
use anydb_mariadb_sysview::MariaDbSysView;
use anydb_sql_dialect::{MariaDbDialect, SessionVarStore, TxnIsolation};
use anydb_sql_ir::{
  DdlAction, FromItem, IrExpr, IrStmt, JoinCondition, ObjectName, QueryStmt, SetExpr, TxnStmt,
};
use anydb_store::{IsolationLevel, SqlTxn, SqlTxnCfg};
use hio::sync::Mutex;
use hio_sync::AbortToken;
pub(crate) use program::{parse_statement, run_call};
pub(crate) use util::{placeholder_pos_li, substitute_param_li};

use crate::{
  acl::is_admin,
  engine::{Directory, MariaDbEngine, SqlErr},
  error::{Error, Result},
  exec::util::datum_raw,
  session::{MariaDbSession, store},
};

/// Owned result of one executed statement.
#[derive(Debug, Clone, Default)]
pub struct Outcome {
  /// Result column names.
  pub col_name_li: Vec<String>,
  /// Result column types, parallel to `col_name_li`.
  pub col_type_li: Vec<SqlType>,
  /// Result rows; `None` is SQL `NULL`.
  pub row_li: Vec<Vec<Option<Vec<u8>>>>,
  /// Whether the statement produced a result set.
  pub has_row_set: bool,
  /// Affected row count of the statement.
  pub affected_row_cnt: u64,
  /// First generated `AUTO_INCREMENT` value.
  pub last_insert_id: u64,
}

/// Session, catalog and transaction handles shared by every executor.
pub(crate) struct QueryCtx<'a, B: KvClient> {
  /// Owning listener engine.
  pub engine: &'a MariaDbEngine<B>,
  /// Catalog snapshot of this listener.
  pub dir: &'a Directory,
  /// Tenant owning the session.
  pub tenant_id: TenantId,
  /// Current database.
  pub db: &'a DatabaseMeta,
  /// Authenticated user name.
  pub user: &'a str,
  /// Authenticated role.
  pub role_id: RoleId,
  /// Peer host of the connection.
  pub host: &'a str,
  /// Whether the caller is administratively privileged.
  pub is_admin: bool,
  /// Driver connection identifier.
  pub connection_id: u64,
  /// Session billing counters.
  pub usage: &'a UsageSlice,
  /// Session variables.
  pub var: &'a SessionVarStore<MariaDbDialect>,
  /// Active storage transaction.
  pub txn: &'a Rc<Mutex<SqlTxn<B>>>,
  /// Statement deadline budget.
  pub budget: TimeoutBudget,
  /// Session cancellation token.
  pub abort: &'a AbortToken,
}

/// Executes one parsed statement.
pub(crate) async fn run<B: KvClient>(
  session: &mut MariaDbSession<B>,
  stmt: &IrStmt,
  raw: &str,
  abort: &AbortToken,
) -> Result<Outcome> {
  let engine = session.engine()?;
  engine.status().record_query(stmt);
  let host = session.peer_host.as_deref().unwrap_or("%");
  engine.acl_mut().ensure_login(&session.identity, host);
  match stmt {
    IrStmt::Transaction(txn_stmt) => run_txn(session, txn_stmt).await,
    IrStmt::Ddl(ddl_stmt) => {
      let engine = session.engine()?.clone();
      let implicit = ddl_implicit_commit::<MariaDbDialect>();
      if implicit {
        implicit_commit(session).await?;
      }
      let outcome = run_ddl(&engine, session, &ddl_stmt.action, raw).await?;
      if implicit {
        implicit_commit(session).await?;
      }
      Ok(outcome)
    }
    IrStmt::Select(query) => {
      let (engine, db, budget) = prepare_select(session, query, abort).await?;
      let dir = engine.directory_snapshot();
      let txn = txn_for(session, &engine, budget).await?;
      privilege::require_stmt(session, &engine, stmt, PrivFlag::SELECT)?;
      let outcome = {
        let ctx = QueryCtx::<B> {
          engine: &engine,
          dir: &dir,
          tenant_id: session.identity.tenant_id,
          db: &db,
          user: session.identity.role_name.as_str(),
          role_id: session.identity.role_id,
          host: session.peer_host.as_deref().unwrap_or("%"),
          is_admin: is_admin(&session.identity),
          connection_id: session.connection_id,
          usage: &session.usage,
          var: &session.var,
          txn: &txn,
          budget,
          abort,
        };
        let (col_name_li, col_type_li, row_li) = select::materialize(&ctx, stmt).await?;
        let row_li = row_li
          .iter()
          .map(|row| row.iter().map(datum_raw).collect())
          .collect();
        Outcome {
          col_name_li,
          col_type_li,
          row_li,
          has_row_set: true,
          affected_row_cnt: 0,
          last_insert_id: 0,
        }
      };
      finish_autocommit(session, &txn, true).await?;
      Ok(outcome)
    }
    IrStmt::Insert(insert) => {
      let (engine, db, budget) = prepare(session, abort).await?;
      let dir = engine.directory_snapshot();
      let txn = txn_for(session, &engine, budget).await?;
      privilege::require_stmt(session, &engine, stmt, PrivFlag::INSERT)?;
      let result = {
        let ctx = QueryCtx::<B> {
          engine: &engine,
          dir: &dir,
          tenant_id: session.identity.tenant_id,
          db: &db,
          user: session.identity.role_name.as_str(),
          role_id: session.identity.role_id,
          host: session.peer_host.as_deref().unwrap_or("%"),
          is_admin: is_admin(&session.identity),
          connection_id: session.connection_id,
          usage: &session.usage,
          var: &session.var,
          txn: &txn,
          budget,
          abort,
        };
        dml::run_insert(&ctx, insert).await
      };
      finish_autocommit(session, &txn, result.is_ok()).await?;
      let out = result?;
      Ok(Outcome {
        affected_row_cnt: out.affected_row_cnt,
        last_insert_id: out.last_insert_id,
        ..Outcome::default()
      })
    }
    IrStmt::Update(update) => {
      let (engine, db, budget) = prepare(session, abort).await?;
      let dir = engine.directory_snapshot();
      let txn = txn_for(session, &engine, budget).await?;
      privilege::require_stmt(session, &engine, stmt, PrivFlag::UPDATE)?;
      let result = {
        let ctx = QueryCtx::<B> {
          engine: &engine,
          dir: &dir,
          tenant_id: session.identity.tenant_id,
          db: &db,
          user: session.identity.role_name.as_str(),
          role_id: session.identity.role_id,
          host: session.peer_host.as_deref().unwrap_or("%"),
          is_admin: is_admin(&session.identity),
          connection_id: session.connection_id,
          usage: &session.usage,
          var: &session.var,
          txn: &txn,
          budget,
          abort,
        };
        dml::run_update(&ctx, update).await
      };
      finish_autocommit(session, &txn, result.is_ok()).await?;
      let out = result?;
      Ok(Outcome {
        affected_row_cnt: out.affected_row_cnt,
        ..Outcome::default()
      })
    }
    IrStmt::Delete(delete) => {
      let (engine, db, budget) = prepare(session, abort).await?;
      let dir = engine.directory_snapshot();
      let txn = txn_for(session, &engine, budget).await?;
      privilege::require_stmt(session, &engine, stmt, PrivFlag::DELETE)?;
      let result = {
        let ctx = QueryCtx::<B> {
          engine: &engine,
          dir: &dir,
          tenant_id: session.identity.tenant_id,
          db: &db,
          user: session.identity.role_name.as_str(),
          role_id: session.identity.role_id,
          host: session.peer_host.as_deref().unwrap_or("%"),
          is_admin: is_admin(&session.identity),
          connection_id: session.connection_id,
          usage: &session.usage,
          var: &session.var,
          txn: &txn,
          budget,
          abort,
        };
        dml::run_delete(&ctx, delete).await
      };
      finish_autocommit(session, &txn, result.is_ok()).await?;
      let out = result?;
      Ok(Outcome {
        affected_row_cnt: out.affected_row_cnt,
        ..Outcome::default()
      })
    }
    IrStmt::Merge(_) => Err(Error::from(SqlErr::new(
      1235,
      "42000",
      "MERGE is not supported by MariaDB",
    ))),
    IrStmt::CreateRoutine(def) => {
      program::create_routine(session, def, raw).await?;
      Ok(Outcome::default())
    }
    IrStmt::DropRoutine {
      kind,
      name_li,
      if_exists,
    } => {
      program::drop_routine(session, *kind, name_li, *if_exists).await?;
      Ok(Outcome::default())
    }
    IrStmt::Call(call) => {
      let mut outcome_li = program::run_call(session, call, abort).await?;
      Ok(outcome_li.pop().unwrap_or_default())
    }
    IrStmt::CreateTrigger(def) => {
      program::create_trigger(session, def, raw).await?;
      Ok(Outcome::default())
    }
    IrStmt::DropTrigger { name_li, if_exists } => {
      program::drop_trigger(session, name_li, *if_exists).await?;
      Ok(Outcome::default())
    }
    IrStmt::Comment(_) | IrStmt::Synonym(_) => Err(Error::from(SqlErr::new(
      1235,
      "42000",
      "COMMENT and SYNONYM are not supported by MariaDB",
    ))),
    IrStmt::Show(show) => show::run(session, show).await,
    IrStmt::Set(set) => {
      session.apply_set(set)?;
      Ok(Outcome::default())
    }
    IrStmt::Use(use_stmt) => {
      use_database(session, use_stmt.database.as_str()).await?;
      Ok(Outcome::default())
    }
  }
}

/// Dispatches one DDL action, routing account statements to the ACL store.
async fn run_ddl<B: KvClient>(
  engine: &MariaDbEngine<B>,
  session: &mut MariaDbSession<B>,
  action: &DdlAction,
  raw: &str,
) -> Result<Outcome> {
  match action {
    DdlAction::CreateUser { .. }
    | DdlAction::AlterUser { .. }
    | DdlAction::DropUser { .. }
    | DdlAction::Grant { .. }
    | DdlAction::Revoke { .. }
    | DdlAction::FlushPrivileges => user::run(engine, session, action),
    _ => {
      privilege::require_ddl(session, engine, action)?;
      ddl::run(engine, session, action, raw).await
    }
  }
}

/// Switches the session database to an existing or system database.
pub(crate) async fn use_database<B: KvClient>(
  session: &mut MariaDbSession<B>,
  name: &str,
) -> Result<()> {
  let engine = session.engine()?.clone();
  let budget = session.statement_budget(Instant::now());
  engine
    .ensure_tenant(session.identity.tenant_id, budget)
    .await?;
  if MariaDbSysView::is_system_schema(name) {
    let sys_id =
      MariaDbSysView::system_schema_of(name).unwrap_or_else(MariaDbSysView::system_schema_id);
    let canonical = MariaDbSysView::system_schema_name_of(name).unwrap_or(name);
    session.identity.db_id = DatabaseId::new(sys_id.get());
    session.set_database(canonical);
    return Ok(());
  }
  let Some(db) = engine.database(session.identity.tenant_id, name) else {
    return Err(Error::from(SqlErr::new(
      1049,
      "42000",
      format!("Unknown database '{name}'"),
    )));
  };
  session.identity.db_id = db.db_id;
  session.set_database(name);
  Ok(())
}

/// Builds a detached descriptor for a virtual MariaDB system schema so
/// statements against `information_schema` / `mysql` / `performance_schema`
/// never materialize user database rows in TiKV.
fn synthetic_system_db(schema: &str) -> DatabaseMeta {
  DatabaseMeta {
    db_id: DatabaseId::new(
      MariaDbSysView::system_schema_of(schema)
        .unwrap_or_else(MariaDbSysView::system_schema_id)
        .get(),
    ),
    name: MariaDbSysView::system_schema_name_of(schema)
      .unwrap_or(schema)
      .into(),
    ..DatabaseMeta::default()
  }
}

/// Resolves the engine, active or system-fallback database, and budget for a query.
async fn prepare_select<B: KvClient>(
  session: &mut MariaDbSession<B>,
  query: &QueryStmt,
  abort: &AbortToken,
) -> Result<(Rc<MariaDbEngine<B>>, DatabaseMeta, TimeoutBudget)> {
  if !session.database().is_empty() {
    return prepare(session, abort).await;
  }
  if !has_only_qualified_tables(query) {
    return Err(no_database_err());
  }
  let engine = session.engine()?.clone();
  let budget = session.statement_budget(Instant::now());
  engine
    .ensure_tenant(session.identity.tenant_id, budget)
    .await?;
  Ok((
    engine,
    synthetic_system_db(MariaDbSysView::system_schema_name()),
    budget,
  ))
}

fn has_only_qualified_tables(query: &QueryStmt) -> bool {
  let mut table_cnt = 0usize;
  let mut all_qualified = true;
  visit_query_tables(query, &mut table_cnt, &mut all_qualified);
  all_qualified && table_cnt > 0
}

fn visit_query_tables(query: &QueryStmt, table_cnt: &mut usize, all_qualified: &mut bool) {
  if let Some(with) = &query.with {
    for cte in &with.cte_li {
      if let IrStmt::Select(nested) = &*cte.query {
        visit_query_tables(nested, table_cnt, all_qualified);
      }
    }
  }
  visit_set_tables(&query.body, table_cnt, all_qualified);
  for item in &query.order_by_li {
    visit_expr_tables(&item.expr, table_cnt, all_qualified);
  }
}

fn visit_set_tables(body: &SetExpr, table_cnt: &mut usize, all_qualified: &mut bool) {
  match body {
    SetExpr::Select(core) => {
      for item in &core.item_li {
        visit_expr_tables(&item.expr, table_cnt, all_qualified);
      }
      for from in &core.from_li {
        visit_from_tables(from, table_cnt, all_qualified);
      }
      if let Some(pred) = &core.where_clause {
        visit_expr_tables(pred, table_cnt, all_qualified);
      }
      if let Some(having) = &core.having {
        visit_expr_tables(having, table_cnt, all_qualified);
      }
    }
    SetExpr::SetOp { left, right, .. } => {
      visit_set_tables(left, table_cnt, all_qualified);
      visit_set_tables(right, table_cnt, all_qualified);
    }
    SetExpr::Values(row_li) => {
      for row in row_li {
        for expr in row {
          visit_expr_tables(expr, table_cnt, all_qualified);
        }
      }
    }
  }
}

fn visit_from_tables(item: &FromItem, table_cnt: &mut usize, all_qualified: &mut bool) {
  match item {
    FromItem::Table { name, .. } => check_qualified_name(name, table_cnt, all_qualified),
    FromItem::Subquery { query, .. } => visit_query_tables(query, table_cnt, all_qualified),
    FromItem::FuncCall { arg_li, .. } => {
      for arg in arg_li {
        visit_expr_tables(arg, table_cnt, all_qualified);
      }
    }
    FromItem::Join {
      left,
      right,
      condition,
      ..
    } => {
      visit_from_tables(left, table_cnt, all_qualified);
      visit_from_tables(right, table_cnt, all_qualified);
      if let JoinCondition::On(expr) = condition {
        visit_expr_tables(expr, table_cnt, all_qualified);
      }
    }
  }
}

fn visit_expr_tables(expr: &IrExpr, table_cnt: &mut usize, all_qualified: &mut bool) {
  match expr {
    IrExpr::Unary { expr, .. }
    | IrExpr::Cast { expr, .. }
    | IrExpr::IsNull { expr, .. }
    | IrExpr::Prior { expr } => visit_expr_tables(expr, table_cnt, all_qualified),
    IrExpr::Binary { left, right, .. } => {
      visit_expr_tables(left, table_cnt, all_qualified);
      visit_expr_tables(right, table_cnt, all_qualified);
    }
    IrExpr::Like {
      expr,
      pattern,
      escape,
      ..
    } => {
      visit_expr_tables(expr, table_cnt, all_qualified);
      visit_expr_tables(pattern, table_cnt, all_qualified);
      if let Some(esc) = escape {
        visit_expr_tables(esc, table_cnt, all_qualified);
      }
    }
    IrExpr::Between {
      expr, low, high, ..
    } => {
      visit_expr_tables(expr, table_cnt, all_qualified);
      visit_expr_tables(low, table_cnt, all_qualified);
      visit_expr_tables(high, table_cnt, all_qualified);
    }
    IrExpr::Case {
      operand,
      when_li,
      else_expr,
    } => {
      if let Some(op) = operand {
        visit_expr_tables(op, table_cnt, all_qualified);
      }
      for clause in when_li {
        visit_expr_tables(&clause.when, table_cnt, all_qualified);
        visit_expr_tables(&clause.then, table_cnt, all_qualified);
      }
      if let Some(fallback) = else_expr {
        visit_expr_tables(fallback, table_cnt, all_qualified);
      }
    }
    IrExpr::InList { expr, item_li, .. } => {
      visit_expr_tables(expr, table_cnt, all_qualified);
      for item in item_li {
        visit_expr_tables(item, table_cnt, all_qualified);
      }
    }
    IrExpr::FuncCall(call) => {
      for arg in &call.arg_li {
        visit_expr_tables(arg, table_cnt, all_qualified);
      }
    }
    IrExpr::InSubquery { expr, query, .. } => {
      visit_expr_tables(expr, table_cnt, all_qualified);
      visit_query_tables(query, table_cnt, all_qualified);
    }
    IrExpr::Exists { query, .. } | IrExpr::Subquery(query) => {
      visit_query_tables(query, table_cnt, all_qualified);
    }
    _ => {}
  }
}

fn check_qualified_name(name: &ObjectName, table_cnt: &mut usize, all_qualified: &mut bool) {
  *table_cnt = table_cnt.saturating_add(1);
  if name.part_li.len() < 2 {
    *all_qualified = false;
  }
}

/// Resolves the engine, current database and statement budget.
async fn prepare<B: KvClient>(
  session: &mut MariaDbSession<B>,
  abort: &AbortToken,
) -> Result<(Rc<MariaDbEngine<B>>, DatabaseMeta, TimeoutBudget)> {
  if abort.is_aborted() {
    return Err(Error::Canceled);
  }
  let engine = session.engine()?.clone();
  let budget = session.statement_budget(Instant::now());
  let name = session.database().to_owned();
  if name.is_empty() {
    return Err(no_database_err());
  }
  if MariaDbSysView::is_system_schema(&name) {
    engine
      .ensure_tenant(session.identity.tenant_id, budget)
      .await?;
    let db = synthetic_system_db(&name);
    session.identity.db_id = db.db_id;
    return Ok((engine, db, budget));
  }
  let db = engine
    .ensure_database(session.identity.tenant_id, &name, budget)
    .await?;
  engine
    .ensure_namespace(session.identity.tenant_id, &db, budget)
    .await?;
  session.identity.db_id = db.db_id;
  Ok((engine, db, budget))
}

/// Native `1046` failure of a statement that needs a selected database.
fn no_database_err() -> Error {
  Error::from(SqlErr::new(1046, "3D000", "No database selected"))
}

/// Returns the session transaction, starting an autocommit one when absent.
async fn txn_for<B: KvClient>(
  session: &mut MariaDbSession<B>,
  engine: &MariaDbEngine<B>,
  budget: TimeoutBudget,
) -> Result<Rc<Mutex<SqlTxn<B>>>> {
  if let Some(txn) = &session.txn {
    return Ok(Rc::clone(txn));
  }
  let cfg = txn_cfg(session, budget);
  let txn = SqlTxn::begin(engine.backend().clone(), cfg)
    .await
    .map_err(|_| Error::Protocol("storage transaction failed"))?;
  let txn = Rc::new(Mutex::new(txn));
  session.txn = Some(Rc::clone(&txn));
  Ok(txn)
}

/// Rebuilds the storage transaction configuration from the session state.
fn txn_cfg<B: KvClient>(session: &MariaDbSession<B>, budget: TimeoutBudget) -> SqlTxnCfg {
  let setting = store::txn_setting(&session.var);
  SqlTxnCfg::new()
    .with_isolation(isolation_level(setting.isolation))
    .with_budget(budget)
    .with_lock_wait_ms(setting.lock_wait_ms)
}

/// Maps one portable isolation level onto its storage counterpart.
fn isolation_level(isolation: TxnIsolation) -> IsolationLevel {
  match isolation {
    TxnIsolation::ReadCommitted => IsolationLevel::ReadCommitted,
    TxnIsolation::RepeatableRead | TxnIsolation::Default => IsolationLevel::RepeatableRead,
    TxnIsolation::Serializable => IsolationLevel::Serializable,
  }
}

/// Handles one transaction-control statement.
async fn run_txn<B: KvClient>(session: &mut MariaDbSession<B>, stmt: &TxnStmt) -> Result<Outcome> {
  match stmt {
    TxnStmt::Begin { .. } => {
      let engine = session.engine()?.clone();
      implicit_commit(session).await?;
      let budget = session.statement_budget(Instant::now());
      let cfg = txn_cfg(session, budget);
      let txn = SqlTxn::begin(engine.backend().clone(), cfg)
        .await
        .map_err(|_| Error::Protocol("storage transaction failed"))?;
      session.txn = Some(Rc::new(Mutex::new(txn)));
      session.in_txn = true;
    }
    TxnStmt::Commit => {
      commit_session(session).await?;
    }
    TxnStmt::Rollback => {
      rollback_session(session).await?;
    }
    TxnStmt::Savepoint(_) | TxnStmt::ReleaseSavepoint(_) | TxnStmt::RollbackToSavepoint(_) => {}
  }
  Ok(Outcome::default())
}

/// Commits and drops the active transaction.
async fn commit_session<B: KvClient>(session: &mut MariaDbSession<B>) -> Result<()> {
  let Some(txn) = session.txn.take() else {
    session.in_txn = false;
    return Ok(());
  };
  session.in_txn = false;
  txn
    .lock()
    .await
    .commit()
    .await
    .map_err(|err| Error::from(SqlErr::internal(format!("commit failed: {err}"))))?;
  Ok(())
}

/// Rolls back and drops the active transaction.
async fn rollback_session<B: KvClient>(session: &mut MariaDbSession<B>) -> Result<()> {
  let Some(txn) = session.txn.take() else {
    session.in_txn = false;
    return Ok(());
  };
  session.in_txn = false;
  txn
    .lock()
    .await
    .rollback()
    .await
    .map_err(|err| Error::from(SqlErr::internal(format!("rollback failed: {err}"))))?;
  Ok(())
}

/// Applies the implicit pre-DDL commit of MariaDB.
async fn implicit_commit<B: KvClient>(session: &mut MariaDbSession<B>) -> Result<()> {
  if session.txn.is_some() {
    commit_session(session).await?;
  }
  session.in_txn = false;
  Ok(())
}

/// Keeps an explicit transaction open and commits one autocommit statement.
async fn finish_autocommit<B: KvClient>(
  session: &mut MariaDbSession<B>,
  txn: &Rc<Mutex<SqlTxn<B>>>,
  success: bool,
) -> Result<()> {
  if session.in_txn {
    return Ok(());
  }
  if !session.autocommit() {
    if success {
      // `SET autocommit = 0` keeps the statement transaction open until an
      // explicit `COMMIT`, `ROLLBACK` or an implicit-commit DDL statement.
      session.txn = Some(Rc::clone(txn));
      session.in_txn = true;
    } else {
      let _ = txn.lock().await.rollback().await;
      session.txn = None;
    }
    return Ok(());
  }
  if success {
    txn
      .lock()
      .await
      .commit()
      .await
      .map_err(|err| Error::from(SqlErr::internal(format!("commit failed: {err}"))))?;
  } else {
    let _ = txn.lock().await.rollback().await;
  }
  session.txn = None;
  Ok(())
}
