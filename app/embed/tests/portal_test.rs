//! Extended-protocol portal limits and command/rowset separation.

use std::{error, rc::Rc};

use anydb::{AnyDbConfig, EmbedSqlSession, EngineCtx, auth::auth_lookup};
use anydb_base::{TimeoutBudget, TimeoutCeiling};
use anydb_pg_proto::{BindReq, ExecOutput, SqlSessionSpi, borrowed_param_li, format_code_li};
use hio::MockRuntime;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn error::Error>>;

fn sql<T>(out: anydb_pg_proto::PgResult<T>) -> Result<T, Box<dyn error::Error>> {
  out.map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

#[test]
fn zero_max_row_means_unlimited_not_empty() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(EngineCtx::new_mock(&AnyDbConfig::default())?);
    let (tenant, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = auth_lookup(tenant, database, role).identity.clone();
    let mut session = EmbedSqlSession::new(engine, auth);
    sql(
      session
        .parse(
          "s",
          "SELECT 1 AS one",
          &[],
          TimeoutBudget::empty(),
          &AbortSource::new().token(),
        )
        .await,
    )?;
    sql(
      session
        .bind(BindReq {
          portal: "p",
          stmt: "s",
          param_format_li: &format_code_li(&[]),
          param_val_li: &borrowed_param_li(&[]),
          result_format_li: &format_code_li(&[]),
        })
        .await,
    )?;
    let abort = AbortSource::new();
    let out = sql(
      session
        .execute_portal("p", 0, TimeoutBudget::empty(), &abort.token())
        .await,
    )?;
    match out {
      ExecOutput::RowSet(batch) => {
        assert_eq!(batch.row_li.len(), 1);
        assert!(!batch.suspended);
        assert_eq!(batch.col_li.len(), 1);
      }
      other => panic!("expected a row set, got {other:?}"),
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn command_after_select_does_not_reuse_columns() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(EngineCtx::new_mock(&AnyDbConfig::default())?);
    let (tenant, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = auth_lookup(tenant, database, role).identity.clone();
    let mut session = EmbedSqlSession::new(engine, auth);
    let abort = AbortSource::new();
    let token = abort.token();
    let first = sql(
      session
        .execute_simple("SELECT 1", TimeoutBudget::empty(), &token)
        .await,
    )?;
    assert!(matches!(first.as_slice(), [ExecOutput::RowSet(_)]));
    let second = sql(
      session
        .execute_simple("SET search_path = public", TimeoutBudget::empty(), &token)
        .await,
    )?;
    match second.as_slice() {
      [ExecOutput::Command { cmd_tag }] => assert_eq!(cmd_tag, "SET"),
      other => panic!("expected a command, got {other:?}"),
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
