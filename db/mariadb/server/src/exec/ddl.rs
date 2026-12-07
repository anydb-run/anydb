//! MariaDB DDL dispatch.
//!
//! `CREATE DATABASE` lowers to `DdlAction::CreateSchema` because MariaDB maps
//! a database onto its single schema. Every statement here relies on the
//! implicit pre-DDL commit already applied by the dispatcher.

use std::time::Instant;

use anydb_base::TimeoutBudget;
use anydb_catalog::DatabaseMeta;
use anydb_sql_ir::DdlAction;

use crate::{
  engine::{CreateTableReq, MariaDbEngine, SqlErr, object_name_tail},
  error::{Error, Result},
  exec::{
    Outcome,
    util::{auto_increment_column, table_engine},
  },
  session::MariaDbSession,
};

/// Executes one DDL action.
pub(crate) async fn run(
  engine: &MariaDbEngine,
  session: &mut MariaDbSession,
  action: &DdlAction,
  raw: &str,
) -> Result<Outcome> {
  let budget = session.statement_budget(Instant::now());
  match action {
    DdlAction::CreateSchema {
      name,
      if_not_exists,
    } => {
      let target = object_name_tail(name);
      engine
        .create_database(session.identity.tenant_id, target, *if_not_exists, budget)
        .await?;
    }
    DdlAction::DropSchema {
      name, if_exists, ..
    } => {
      let target = object_name_tail(name);
      engine
        .drop_database(session.identity.tenant_id, target, *if_exists, budget)
        .await?;
      if session.database() == target {
        // A session cannot keep a dropped database selected: the next
        // unqualified statement must report `1046` instead of recreating it.
        session.clear_database();
      }
    }
    DdlAction::CreateTable {
      table,
      def,
      if_not_exists,
    } => {
      let db = current_db(engine, session, budget).await?;
      let name = object_name_tail(table);
      let engine_name = table_engine(raw);
      let auto_col = auto_increment_column(raw);
      let req = CreateTableReq {
        tenant_id: session.identity.tenant_id,
        db: &db,
        name,
        def,
        auto_col: auto_col.as_deref(),
        engine_name: &engine_name,
        if_not_exists: *if_not_exists,
        owner: session.identity.role_id,
      };
      engine.create_table(&req, budget).await?;
    }
    DdlAction::DropTable {
      table_li,
      if_exists,
      ..
    } => {
      let db = current_db(engine, session, budget).await?;
      for table in table_li {
        let name = object_name_tail(table);
        engine.drop_table(&db, name, *if_exists, budget).await?;
      }
    }
    DdlAction::Truncate { .. } => {}
    _ => {
      return Err(Error::from(SqlErr::new(
        1235,
        "42000",
        "This version of MariaDB doesn't yet support requested feature",
      )));
    }
  }
  Ok(Outcome::default())
}

/// Resolves or creates the session database.
async fn current_db(
  engine: &MariaDbEngine,
  session: &MariaDbSession,
  budget: TimeoutBudget,
) -> Result<DatabaseMeta> {
  let name = session.database();
  if name.is_empty() {
    return Err(Error::from(SqlErr::new(
      1046,
      "3D000",
      "No database selected",
    )));
  }
  engine
    .ensure_database(session.identity.tenant_id, name, budget)
    .await
    .map_err(Error::from)
}
