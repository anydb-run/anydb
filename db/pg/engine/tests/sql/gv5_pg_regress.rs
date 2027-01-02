//! Regression tests for Wave B6a `db/pg/engine` fixes (`GV5_08`, `GV5_41`, `GV5_43`, `GV5_46`, `GV5_76`).

use core::{future::poll_fn, task::Poll};
use std::{error, rc::Rc};

use anydb_base::{TimeoutBudget, TimeoutCeiling};
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, QueryOutcome, auth::try_auth_lookup};
use anydb_pg_err::{SQLSTATE_DUPLICATE_PSTATEMENT, SQLSTATE_PROGRAM_LIMIT_EXCEEDED};
use anydb_pg_proto::{ExecOutput, RowBatch, SimpleStreamStart, SqlSessionSpi};
use anydb_spi_tenant::SessionIdentity;
use hio::MockRuntime;
use hio_exec::{Either, select};
use hio_sync::AbortSource;

use crate::{
  simple::{exec, try_exec},
  support,
};

type TestResult = Result<(), Box<dyn error::Error>>;

async fn seed_engine_with_identity() -> Result<
  (
    Rc<support::MockEngine>,
    support::MockSession,
    SessionIdentity,
  ),
  Box<dyn error::Error>,
> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
  let (org, db, role) = engine
    .seed("gv5_org", "gv5_db", "alice", TimeoutCeiling::default())
    .await?;
  let identity = try_auth_lookup(org, db, role)
    .expect("seeded tenant and role must be non-zero")
    .identity;
  let session = EmbedSqlSession::new(Rc::clone(&engine), identity.clone());
  Ok((engine, session, identity))
}

async fn seed_engine_and_session()
-> Result<(Rc<support::MockEngine>, support::MockSession), Box<dyn error::Error>> {
  let (engine, session, _) = seed_engine_with_identity().await?;
  Ok((engine, session))
}

fn cell(out: &QueryOutcome, row: usize, col: usize) -> String {
  out
    .row_li
    .get(row)
    .and_then(|r| r.get(col))
    .and_then(|c| c.as_deref())
    .map_or_else(
      || String::from("NULL"),
      |raw| String::from_utf8_lossy(raw).into_owned(),
    )
}

fn batch_cell(batch: &RowBatch<'_>, row: usize, col: usize) -> String {
  batch
    .row_li
    .get(row)
    .and_then(|r| r.get(col))
    .copied()
    .flatten()
    .map_or_else(
      || String::from("NULL"),
      |raw| String::from_utf8_lossy(raw).into_owned(),
    )
}

#[test]
fn gv5_76_vector_typmod_over_max_dim_rejected_and_commented_select_runs() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_, mut s) = seed_engine_and_session().await?;
    let err = try_exec(&mut s, "CREATE TABLE v_over (v vector(16001))")
      .await
      .expect_err("vector dimension over VECTOR_MAX_DIM must fail");
    assert_eq!(err.sqlstate, SQLSTATE_PROGRAM_LIMIT_EXCEEDED);

    exec(&mut s, "CREATE TABLE v_ok (v vector(16000))").await?;
    let out = exec(&mut s, "/* leading comment */ SELECT 42").await?;
    assert_eq!(cell(&out, 0, 0), "42");
    Ok(())
  })
}

#[test]
fn gv5_08_wire_parse_does_not_overwrite_sql_prepare() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_, mut s) = seed_engine_and_session().await?;
    exec(&mut s, "PREPARE s_sql AS SELECT 1").await?;
    let abort = AbortSource::new();
    let err = s
      .parse(
        "s_sql",
        "SELECT 1",
        &[],
        TimeoutBudget::empty(),
        &abort.token(),
      )
      .await
      .expect_err("wire parse colliding with SQL PREPARE must fail");
    assert_eq!(err.sqlstate, SQLSTATE_DUPLICATE_PSTATEMENT);
    exec(&mut s, "DEALLOCATE ALL").await?;
    Ok(())
  })
}

#[test]
fn gv5_43_cursor_preserved_when_fetch_cancelled() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_, mut s) = seed_engine_and_session().await?;
    exec(&mut s, "CREATE TABLE cur_t (id int PRIMARY KEY)").await?;
    exec(&mut s, "INSERT INTO cur_t VALUES (1), (2), (3)").await?;
    exec(&mut s, "BEGIN").await?;
    exec(
      &mut s,
      "DECLARE c SCROLL CURSOR FOR SELECT id FROM cur_t ORDER BY id",
    )
    .await?;

    let first = exec(&mut s, "FETCH 1 FROM c").await?;
    assert_eq!(cell(&first, 0, 0), "1");

    let abort = AbortSource::new();
    let budget = TimeoutBudget::empty();
    let tok = abort.token();
    let mut yielded = false;
    let outcome = select(
      Box::pin(s.execute_simple("FETCH 1 FROM c", budget, &tok)),
      poll_fn(|cx| {
        if !yielded {
          yielded = true;
          cx.waker().wake_by_ref();
          Poll::Pending
        } else {
          Poll::Ready(())
        }
      }),
    )
    .await;
    // Whether the first poll completed row 2 or yielded mid-fetch and dropped,
    // cursor `c` must remain registered and continue fetching cleanly.
    let expected = match outcome {
      Either::Left(res) => {
        let mut out = res.map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
        let Some(ExecOutput::RowSet(batch)) = out.pop() else {
          return Err("expected RowSet from FETCH 1".into());
        };
        assert_eq!(batch_cell(&batch, 0, 0), "2");
        "3"
      }
      Either::Right(()) => "2",
    };

    let next = exec(&mut s, "FETCH 1 FROM c").await?;
    assert_eq!(cell(&next, 0, 0), expected);
    exec(&mut s, "CLOSE c").await?;
    exec(&mut s, "COMMIT").await?;
    Ok(())
  })
}

#[test]
fn gv5_41_simple_stream_reap_releases_table_locks() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (engine, mut s1, identity) = seed_engine_with_identity().await?;
    let mut s2 = EmbedSqlSession::new(Rc::clone(&engine), identity);
    exec(
      &mut s1,
      "CREATE TABLE stream_lock_t (id int PRIMARY KEY, pad text)",
    )
    .await?;
    let pad = "x".repeat(512);
    for i in 0..256 {
      exec(
        &mut s1,
        &format!("INSERT INTO stream_lock_t VALUES ({i}, '{pad}')"),
      )
      .await?;
    }

    let abort = AbortSource::new();
    let budget = TimeoutBudget::empty();
    let tok = abort.token();
    let started = s1
      .execute_simple_stream("SELECT id, pad FROM stream_lock_t", budget, &tok)
      .await
      .expect("start simple stream");
    let is_streaming = matches!(started, SimpleStreamStart::Streaming { .. });
    drop(started);
    assert!(is_streaming, "expected large result set to stream");

    // Abandon the parked stream by running a new simple query on `s1`.
    let one = exec(&mut s1, "SELECT 1").await?;
    assert_eq!(cell(&one, 0, 0), "1");

    // Reaping the parked stream must have released `s1`'s AccessShare lock.
    exec(&mut s2, "DROP TABLE stream_lock_t").await?;
    Ok(())
  })
}

#[test]
fn gv5_46_explicit_txn_ddl_refreshes_touched_table_only() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_, mut s) = seed_engine_and_session().await?;
    exec(&mut s, "CREATE TABLE ddl_t1 (a int PRIMARY KEY)").await?;
    exec(&mut s, "CREATE TABLE ddl_t2 (a int PRIMARY KEY)").await?;
    exec(&mut s, "BEGIN").await?;
    exec(&mut s, "ALTER TABLE ddl_t1 ADD COLUMN b int").await?;
    exec(&mut s, "INSERT INTO ddl_t1 (a, b) VALUES (1, 9)").await?;
    let out = exec(&mut s, "SELECT a, b FROM ddl_t1").await?;
    assert_eq!(cell(&out, 0, 0), "1");
    assert_eq!(cell(&out, 0, 1), "9");
    exec(&mut s, "COMMIT").await?;
    Ok(())
  })
}
