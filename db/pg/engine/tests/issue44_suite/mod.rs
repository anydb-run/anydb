//! Integration verification for Issue 44: unified `sql/exec` + pushdown execution,
//! full DDL/DML/RLS/extended-query support, Tier-2 runtime (PL/pgSQL savepoints,
//! row triggers, partition row-move, FTS/GIN), and non-mock cluster/repl/GC readiness.

use std::{
  error,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{Oid, RoleScope, TimeoutBudget, TimeoutCeiling};
use anydb_kv_mock::MockTiKvClient;
use anydb_pg_engine::{EmbedSqlSession, EngineCtx, auth::auth_lookup};
use anydb_pg_proto::{
  AuthLookup, BindReq, CopyOutStep, ExecOutput, FormatCode, SqlSessionSpi, TransactionStatus,
};
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;
use hio_sync::AbortSource;

use crate::support;

type TestResult = Result<(), Box<dyn error::Error>>;

fn diag(error: Box<anydb_pg_err::PgDiag>) -> Box<dyn error::Error> {
  format!("{} ({})", error.message, error.sqlstate).into()
}

fn diag_code(error: Box<anydb_pg_err::PgDiag>) -> String {
  error.sqlstate.to_owned()
}

async fn new_seeded_engine() -> Result<
  (
    Rc<EngineCtx<MockTiKvClient>>,
    AuthLookup,
    anydb_tenant::TenantMeta,
    anydb_catalog::DatabaseMeta,
    anydb_tenant::TenantRole,
  ),
  Box<dyn error::Error>,
> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
  let (tenant, database, role) = engine
    .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
    .await?;
  Ok((
    engine,
    auth_lookup(tenant.clone(), database.clone(), role.clone()),
    tenant,
    database,
    role,
  ))
}

async fn new_session() -> Result<
  (
    Rc<EngineCtx<MockTiKvClient>>,
    EmbedSqlSession<MockTiKvClient>,
  ),
  Box<dyn error::Error>,
> {
  let (engine, lookup, ..) = new_seeded_engine().await?;
  let session = EmbedSqlSession::new(Rc::clone(&engine), lookup.identity);
  Ok((engine, session))
}

async fn run_rows(
  session: &mut EmbedSqlSession<MockTiKvClient>,
  sql: &str,
) -> Result<Vec<Vec<Option<Vec<u8>>>>, Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let out = session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(diag)?;
  let Some(last) = out.into_iter().last() else {
    return Ok(Vec::new());
  };
  match last {
    ExecOutput::RowSet(batch) => Ok(
      batch
        .row_li
        .iter()
        .map(|row| row.iter().map(|cell| cell.map(<[u8]>::to_vec)).collect())
        .collect(),
    ),
    ExecOutput::Command { .. } | ExecOutput::CopyIn { .. } | ExecOutput::CopyOut { .. } => {
      Ok(Vec::new())
    }
  }
}

async fn exec_ok(
  session: &mut EmbedSqlSession<MockTiKvClient>,
  sql: &str,
) -> Result<String, Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let out = session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(diag)?;
  if matches!(out.last(), Some(ExecOutput::CopyOut(_))) {
    drop(out);
    loop {
      match session
        .next_copy_out(TimeoutBudget::empty(), &abort.token())
        .await
        .map_err(diag)?
      {
        CopyOutStep::Chunk(_) => {}
        CopyOutStep::Done(tag) => return Ok(tag),
      }
    }
  }
  match out.into_iter().last() {
    Some(ExecOutput::Command { cmd_tag }) => Ok(cmd_tag.into_owned()),
    Some(ExecOutput::CopyOut(_)) => Ok(String::new()),
    Some(ExecOutput::CopyIn { .. }) => Ok(String::from("COPY")),
    Some(ExecOutput::RowSet(batch)) => Ok(batch.cmd_tag.into_owned()),
    None => Ok(String::new()),
  }
}

async fn exec_err(
  session: &mut EmbedSqlSession<MockTiKvClient>,
  sql: &str,
) -> Box<anydb_pg_err::PgDiag> {
  let abort = AbortSource::new();
  session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .expect_err(sql)
}

mod ddl_catalog;
mod dml_portal;
mod query_semantics;
mod regressions;
mod rls;
mod tier2;
