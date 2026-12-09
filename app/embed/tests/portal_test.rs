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

#[test]
fn portal_streams_incrementally_and_sync_respects_explicit_txn() -> TestResult {
  use anydb_pg_proto::TransactionStatus;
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

    // Create source rows, then stream 5 rows 2-at-a-time through a portal.
    sql(
      session
        .execute_simple(
          "CREATE TABLE p_items (id int8 PRIMARY KEY); INSERT INTO p_items VALUES (1),(2),(3),(4),(5);",
          TimeoutBudget::empty(),
          &token,
        )
        .await,
    )?;

    sql(session.execute_simple("BEGIN", TimeoutBudget::empty(), &token).await)?;
    assert_eq!(session.txn_status(), TransactionStatus::InTransaction);

    sql(
      session
        .parse(
          "s_stream",
          "SELECT id FROM p_items ORDER BY id",
          &[],
          TimeoutBudget::empty(),
          &token,
        )
        .await,
    )?;
    sql(
      session
        .bind(BindReq {
          portal: "p_stream",
          stmt: "s_stream",
          param_format_li: &format_code_li(&[]),
          param_val_li: &borrowed_param_li(&[]),
          result_format_li: &format_code_li(&[]),
        })
        .await,
    )?;

    let batch1 = sql(
      session
        .execute_portal("p_stream", 2, TimeoutBudget::empty(), &token)
        .await,
    )?;
    match batch1 {
      ExecOutput::RowSet(b) => {
        assert_eq!(b.row_li.len(), 2);
        assert!(b.suspended, "first 2-row fetch must suspend the portal");
      }
      other => panic!("expected first suspended RowSet, got {other:?}"),
    }

    // Explicit `BEGIN` transaction survives `sync(true)` / `sync(false)`.
    sql(session.sync(false).await)?;
    assert_eq!(session.txn_status(), TransactionStatus::InTransaction);

    let batch2 = sql(
      session
        .execute_portal("p_stream", 2, TimeoutBudget::empty(), &token)
        .await,
    )?;
    match batch2 {
      ExecOutput::RowSet(b) => {
        assert_eq!(b.row_li.len(), 2);
        assert!(b.suspended, "second 2-row fetch must suspend with 1 row left");
      }
      other => panic!("expected second suspended RowSet, got {other:?}"),
    }

    let batch3 = sql(
      session
        .execute_portal("p_stream", 2, TimeoutBudget::empty(), &token)
        .await,
    )?;
    match batch3 {
      ExecOutput::RowSet(b) => {
        assert_eq!(b.row_li.len(), 1);
        assert!(!b.suspended, "final 1-row fetch must complete the portal");
      }
      other => panic!("expected final RowSet, got {other:?}"),
    }

    sql(session.execute_simple("COMMIT", TimeoutBudget::empty(), &token).await)?;
    assert_eq!(session.txn_status(), TransactionStatus::Idle);

    // Implicit pipeline batch: `sync(false)` rolls back uncommitted DML and clears portal.
    sql(session.begin_simple_batch(TimeoutBudget::empty(), &token).await)?;
    sql(
      session
        .execute_simple("INSERT INTO p_items VALUES (99)", TimeoutBudget::empty(), &token)
        .await,
    )?;
    sql(session.sync(false).await)?;
    assert_eq!(session.txn_status(), TransactionStatus::Idle);

    let verify = sql(
      session
        .execute_simple("SELECT count(*) FROM p_items", TimeoutBudget::empty(), &token)
        .await,
    )?;
    match verify.as_slice() {
      [ExecOutput::RowSet(b)] => {
        assert_eq!(b.row_li[0][0], Some(b"5".as_slice()));
      }
      other => panic!("expected count rowset, got {other:?}"),
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
