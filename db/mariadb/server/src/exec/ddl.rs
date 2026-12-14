//! MariaDB DDL dispatch.
//!
//! `CREATE DATABASE` lowers to `DdlAction::CreateSchema` because MariaDB maps
//! a database onto its single schema. Every statement here relies on the
//! implicit pre-DDL commit already applied by the dispatcher.

use std::time::Instant;

use anydb_base::TimeoutBudget;
use anydb_catalog::DatabaseMeta;
use anydb_kv::KvClient;
use anydb_sql_ir::{DdlAction, ObjectName};

use crate::{
  engine::{CreateTableReq, MariaDbEngine, SqlErr, object_name_tail},
  error::{Error, Result},
  exec::{
    Outcome, program,
    util::{auto_increment_column, table_engine},
  },
  session::MariaDbSession,
};

/// Executes one DDL action.
pub(crate) async fn run<B: KvClient>(
  engine: &MariaDbEngine<B>,
  session: &mut MariaDbSession<B>,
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
      let db = target_db(engine, session, table, budget).await?;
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
      for table in table_li {
        let db = target_db(engine, session, table, budget).await?;
        let name = object_name_tail(table);
        engine
          .drop_table(session.identity.tenant_id, &db, name, *if_exists, budget)
          .await?;
      }
    }
    DdlAction::CreateView {
      name,
      def,
      if_not_exists,
    } => {
      program::create_view(session, name, raw, def.or_replace, *if_not_exists).await?;
    }
    DdlAction::DropView {
      view_li, if_exists, ..
    } => {
      program::drop_view(session, view_li, *if_exists).await?;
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

/// Resolves the database a table object belongs to.
///
/// A qualified `CREATE TABLE other_db.t` or `DROP TABLE other_db.t` targets
/// the named database, exactly like the privilege check already assumed; an
/// unqualified object uses the session database. Keeping this resolution
/// shared with the checker prevents a statement authorized for one database
/// from operating on another.
async fn target_db<B: KvClient>(
  engine: &MariaDbEngine<B>,
  session: &MariaDbSession<B>,
  name: &ObjectName,
  budget: TimeoutBudget,
) -> Result<DatabaseMeta> {
  let qualified = name.part_li.len() > 1;
  let db_name = if qualified {
    name.part_li.get(name.part_li.len() - 2).map_or_else(
      || session.database().to_owned(),
      |part| part.as_str().to_owned(),
    )
  } else {
    session.database().to_owned()
  };
  if db_name.is_empty() {
    return Err(Error::from(SqlErr::new(
      1046,
      "3D000",
      "No database selected",
    )));
  }
  if qualified {
    // A qualified target must already exist; unlike the selected database it
    // cannot be created as a side effect of `CREATE` or `DROP ... IF EXISTS`.
    return engine
      .database(session.identity.tenant_id, &db_name)
      .ok_or_else(|| unknown_database_err(&db_name));
  }
  engine
    .ensure_database(session.identity.tenant_id, &db_name, budget)
    .await
    .map_err(Error::from)
}

/// Native `1049` diagnostic of one unknown qualified database.
fn unknown_database_err(name: &str) -> Error {
  Error::from(SqlErr::new(
    1049,
    "42000",
    format!("Unknown database '{name}'"),
  ))
}
