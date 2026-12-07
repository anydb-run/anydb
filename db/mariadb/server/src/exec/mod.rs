//! MariaDB statement execution over the shared SQL and storage layers.
//!
//! One `COM_QUERY` or `COM_STMT_EXECUTE` statement is parsed by
//! `db/mariadb/parser`, bound by `sql/plan<MariaDbDialect>`, executed by
//! `sql/exec<MariaDbDialect>` and stored by `engine/store`. MariaDB's
//! two-level namespace, implicit-commit DDL and `AUTO_INCREMENT` sequencing
//! are the only engine-specific policies on top of that shared pipeline.

mod ddl;
mod dml;
pub(crate) mod select;
mod util;

use std::{rc::Rc, time::Instant};

use anydb_base::{RoleId, TenantId, TimeoutBudget};
use anydb_catalog::DatabaseMeta;
use anydb_exec::ddl_implicit_commit;
use anydb_sql_dialect::MariaDbDialect;
use anydb_sql_ir::{IrStmt, TxnStmt};
use anydb_store::SqlTxn;
use hio::sync::Mutex;
use hio_sync::AbortToken;
pub(crate) use util::substitute_params;

use crate::{
  engine::{Directory, MariaDbEngine, SqlErr},
  error::{Error, Result},
  exec::util::datum_bytes,
  session::MariaDbSession,
};

/// Owned result of one executed statement.
#[derive(Debug, Clone, Default)]
pub(crate) struct Outcome {
  /// Result column names.
  pub col_name_li: Vec<String>,
  /// Result rows; `None` is SQL `NULL`.
  pub row_li: Vec<Vec<Option<Vec<u8>>>>,
  /// Whether the statement produced a result set.
  pub has_row_set: bool,
  /// Affected row count of the statement.
  pub affected_rows: u64,
  /// First generated `AUTO_INCREMENT` value.
  pub last_insert_id: u64,
}

/// Session, catalog and transaction handles shared by every executor.
pub(crate) struct QueryCtx<'a> {
  /// Owning listener engine.
  pub engine: &'a MariaDbEngine,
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
  /// Active storage transaction.
  pub txn: &'a Rc<Mutex<SqlTxn>>,
  /// Statement deadline budget.
  pub budget: TimeoutBudget,
  /// Session cancellation token.
  pub abort: &'a AbortToken,
}

/// Executes one parsed statement.
pub(crate) async fn run(
  session: &mut MariaDbSession,
  stmt: &IrStmt,
  raw: &str,
  abort: &AbortToken,
) -> Result<Outcome> {
  match stmt {
    IrStmt::Transaction(txn_stmt) => run_txn(session, txn_stmt).await,
    IrStmt::Ddl(ddl_stmt) => {
      let engine = session.engine()?.clone();
      let implicit = ddl_implicit_commit::<MariaDbDialect>();
      if implicit {
        implicit_commit(session).await?;
      }
      let outcome = ddl::run(&engine, session, &ddl_stmt.action, raw).await?;
      if implicit {
        implicit_commit(session).await?;
      }
      Ok(outcome)
    }
    IrStmt::Select(_) => {
      let (engine, db, budget) = prepare(session, abort).await?;
      let dir = engine.directory_snapshot();
      let txn = txn_for(session, &engine).await?;
      let outcome = {
        let ctx = QueryCtx {
          engine: &engine,
          dir: &dir,
          tenant_id: session.identity.tenant_id,
          db: &db,
          user: session.identity.role_name.as_str(),
          role_id: session.identity.role_id,
          txn: &txn,
          budget,
          abort,
        };
        let (col_name_li, _, row_li) = select::materialize(&ctx, stmt).await?;
        let row_li = row_li
          .iter()
          .map(|row| row.iter().map(datum_bytes).collect())
          .collect();
        Outcome {
          col_name_li,
          row_li,
          has_row_set: true,
          affected_rows: 0,
          last_insert_id: 0,
        }
      };
      finish_autocommit(session, &txn, true).await?;
      Ok(outcome)
    }
    IrStmt::Insert(insert) => {
      let (engine, db, budget) = prepare(session, abort).await?;
      let dir = engine.directory_snapshot();
      let txn = txn_for(session, &engine).await?;
      let result = {
        let ctx = QueryCtx {
          engine: &engine,
          dir: &dir,
          tenant_id: session.identity.tenant_id,
          db: &db,
          user: session.identity.role_name.as_str(),
          role_id: session.identity.role_id,
          txn: &txn,
          budget,
          abort,
        };
        dml::run_insert(&ctx, insert).await
      };
      finish_autocommit(session, &txn, result.is_ok()).await?;
      let out = result?;
      Ok(Outcome {
        affected_rows: out.affected_rows,
        last_insert_id: out.last_insert_id,
        ..Outcome::default()
      })
    }
    IrStmt::Update(update) => {
      let (engine, db, budget) = prepare(session, abort).await?;
      let dir = engine.directory_snapshot();
      let txn = txn_for(session, &engine).await?;
      let result = {
        let ctx = QueryCtx {
          engine: &engine,
          dir: &dir,
          tenant_id: session.identity.tenant_id,
          db: &db,
          user: session.identity.role_name.as_str(),
          role_id: session.identity.role_id,
          txn: &txn,
          budget,
          abort,
        };
        dml::run_update(&ctx, update).await
      };
      finish_autocommit(session, &txn, result.is_ok()).await?;
      let out = result?;
      Ok(Outcome {
        affected_rows: out.affected_rows,
        ..Outcome::default()
      })
    }
    IrStmt::Delete(delete) => {
      let (engine, db, budget) = prepare(session, abort).await?;
      let dir = engine.directory_snapshot();
      let txn = txn_for(session, &engine).await?;
      let result = {
        let ctx = QueryCtx {
          engine: &engine,
          dir: &dir,
          tenant_id: session.identity.tenant_id,
          db: &db,
          user: session.identity.role_name.as_str(),
          role_id: session.identity.role_id,
          txn: &txn,
          budget,
          abort,
        };
        dml::run_delete(&ctx, delete).await
      };
      finish_autocommit(session, &txn, result.is_ok()).await?;
      let out = result?;
      Ok(Outcome {
        affected_rows: out.affected_rows,
        ..Outcome::default()
      })
    }
    IrStmt::Merge(_) => Err(Error::from(SqlErr::new(
      1235,
      "42000",
      "MERGE is not supported by MariaDB",
    ))),
    IrStmt::Show(_) => Ok(Outcome::default()),
  }
}

/// Switches the session database to an existing one.
pub(crate) async fn use_database(session: &mut MariaDbSession, name: &str) -> Result<()> {
  let engine = session.engine()?.clone();
  if engine.database(session.identity.tenant_id, name).is_none() {
    return Err(Error::from(SqlErr::new(
      1049,
      "42000",
      format!("Unknown database '{name}'"),
    )));
  }
  session.set_database(name);
  Ok(())
}

/// Resolves the engine, current database and statement budget.
async fn prepare(
  session: &mut MariaDbSession,
  abort: &AbortToken,
) -> Result<(Rc<MariaDbEngine>, DatabaseMeta, TimeoutBudget)> {
  if abort.is_aborted() {
    return Err(Error::Canceled);
  }
  let engine = session.engine()?.clone();
  let budget = session.statement_budget(Instant::now());
  let name = if session.database().is_empty() {
    "test"
  } else {
    session.database()
  };
  let db = engine
    .ensure_database(session.identity.tenant_id, name, budget)
    .await?;
  Ok((engine, db, budget))
}

/// Returns the session transaction, starting an autocommit one when absent.
async fn txn_for(
  session: &mut MariaDbSession,
  engine: &MariaDbEngine,
) -> Result<Rc<Mutex<SqlTxn>>> {
  if let Some(txn) = &session.txn {
    return Ok(Rc::clone(txn));
  }
  let txn = Rc::new(Mutex::new(engine.begin().await?));
  session.txn = Some(Rc::clone(&txn));
  Ok(txn)
}

/// Handles one transaction-control statement.
async fn run_txn(session: &mut MariaDbSession, stmt: &TxnStmt) -> Result<Outcome> {
  match stmt {
    TxnStmt::Begin { .. } => {
      let engine = session.engine()?.clone();
      implicit_commit(session).await?;
      let txn = engine.begin().await?;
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
async fn commit_session(session: &mut MariaDbSession) -> Result<()> {
  if let Some(txn) = session.txn.take() {
    txn
      .lock()
      .await
      .commit()
      .await
      .map_err(|err| Error::from(SqlErr::internal(format!("commit failed: {err}"))))?;
  }
  session.in_txn = false;
  Ok(())
}

/// Rolls back and drops the active transaction.
async fn rollback_session(session: &mut MariaDbSession) -> Result<()> {
  if let Some(txn) = session.txn.take() {
    txn
      .lock()
      .await
      .rollback()
      .await
      .map_err(|err| Error::from(SqlErr::internal(format!("rollback failed: {err}"))))?;
  }
  session.in_txn = false;
  Ok(())
}

/// Applies the implicit pre-DDL commit of MariaDB.
async fn implicit_commit(session: &mut MariaDbSession) -> Result<()> {
  if session.txn.is_some() {
    commit_session(session).await?;
  }
  session.in_txn = false;
  Ok(())
}

/// Keeps an explicit transaction open and commits one autocommit statement.
async fn finish_autocommit(
  session: &mut MariaDbSession,
  txn: &Rc<Mutex<SqlTxn>>,
  success: bool,
) -> Result<()> {
  if session.in_txn {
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
