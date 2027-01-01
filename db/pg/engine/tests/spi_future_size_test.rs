//! Regression tests for `SqlSessionSpi::parse` future size boxing and
//! `IN(1025)` extended-query protocol execution safety.

use core::mem::size_of_val;
use std::{error::Error, rc::Rc};

use anydb_base::{Oid, TimeoutBudget, TimeoutCeiling};
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, auth::try_auth_lookup};
use anydb_pg_proto::{BindReq, ExecOutput, FormatCode, PgResult, SqlSessionSpi};
use hio::MockRuntime;
use hio_sync::AbortSource;

#[path = "support/mod.rs"]
mod support;

type TestResult = Result<(), Box<dyn Error>>;
type SimSession = support::MockSession;

fn map_pg<T>(res: PgResult<T>) -> Result<T, String> {
  res.map_err(|diag| format!("{}: {}", diag.sqlstate, diag.message))
}

fn check_spi_future_sizes(sess: &mut SimSession) {
  let budget = TimeoutBudget::empty();
  let abort = AbortSource::new().token();
  let oids = [Oid::new(23)];

  let parse_bytes = {
    let fut = sess.parse("size_probe", "SELECT $1::int4", &oids, budget, &abort);
    size_of_val(&fut)
  };
  assert!(
    parse_bytes <= 4096,
    "EmbedSqlSession::parse future exceeded 4096 bytes: {parse_bytes}"
  );

  let stream_bytes = {
    let fut = sess.execute_simple_stream("SELECT 1", budget, &abort);
    size_of_val(&fut)
  };
  assert!(
    stream_bytes <= 4096,
    "EmbedSqlSession::execute_simple_stream future exceeded 4096 bytes: {stream_bytes}"
  );

  let stream_flat_bytes = {
    let fut = sess.execute_simple_stream_flat("SELECT 1", budget, &abort);
    size_of_val(&fut)
  };
  assert!(
    stream_flat_bytes <= 4096,
    "EmbedSqlSession::execute_simple_stream_flat future exceeded 4096 bytes: {stream_flat_bytes}"
  );

  let chunk_bytes = {
    let fut = sess.next_simple_chunk(budget, &abort);
    size_of_val(&fut)
  };
  assert!(
    chunk_bytes <= 4096,
    "EmbedSqlSession::next_simple_chunk future exceeded 4096 bytes: {chunk_bytes}"
  );

  let copy_in_bytes = {
    let fut = sess.copy_in_data(b"", budget, &abort);
    size_of_val(&fut)
  };
  assert!(
    copy_in_bytes <= 4096,
    "EmbedSqlSession::copy_in_data future exceeded 4096 bytes: {copy_in_bytes}"
  );

  let copy_out_bytes = {
    let fut = sess.next_copy_out(budget, &abort);
    size_of_val(&fut)
  };
  assert!(
    copy_out_bytes <= 4096,
    "EmbedSqlSession::next_copy_out future exceeded 4096 bytes: {copy_out_bytes}"
  );

  let abort_bytes = {
    let fut = sess.abort_and_rollback();
    size_of_val(&fut)
  };
  assert!(
    abort_bytes <= 4096,
    "EmbedSqlSession::abort_and_rollback future exceeded 4096 bytes: {abort_bytes}"
  );

  let close_stmt_bytes = {
    let fut = sess.close_stmt("size_probe");
    size_of_val(&fut)
  };
  assert!(
    close_stmt_bytes <= 4096,
    "EmbedSqlSession::close_stmt future exceeded 4096 bytes: {close_stmt_bytes}"
  );

  let close_portal_bytes = {
    let fut = sess.close_portal("size_portal");
    size_of_val(&fut)
  };
  assert!(
    close_portal_bytes <= 4096,
    "EmbedSqlSession::close_portal future exceeded 4096 bytes: {close_portal_bytes}"
  );
}

async fn seed_in_1025_table(sess: &mut SimSession) -> Result<(), String> {
  let budget = TimeoutBudget::empty();
  let abort = AbortSource::new().token();
  map_pg(
    sess
      .execute_simple(
        "CREATE TABLE spi_in_items (id int PRIMARY KEY, v int);",
        budget,
        &abort,
      )
      .await,
  )?;

  let mut start = 1usize;
  while start <= 1025 {
    let end = (start + 249).min(1025);
    let mut sql = String::from("INSERT INTO spi_in_items (id, v) VALUES ");
    for id in start..=end {
      if id > start {
        sql.push(',');
      }
      sql.push_str(&format!("({id}, {})", id * 10));
    }
    sql.push(';');
    map_pg(sess.execute_simple(&sql, budget, &abort).await)?;
    start = end + 1;
  }
  Ok(())
}

async fn run_in_1025_extended(
  sess: &mut SimSession,
  stmt: &str,
  portal: &str,
  sql: &str,
) -> Result<Vec<String>, String> {
  let budget = TimeoutBudget::empty();
  let abort = AbortSource::new().token();
  let param_oid_li = vec![Oid::new(23); 1025];
  map_pg(sess.parse(stmt, sql, &param_oid_li, budget, &abort).await)?;

  let param_raw_li: Vec<Vec<u8>> = (1..=1025).map(|i| i.to_string().into_bytes()).collect();
  let param_val_li: Vec<Option<&[u8]>> = param_raw_li.iter().map(|b| Some(b.as_slice())).collect();
  let param_fmt_li = vec![FormatCode::Text; 1025];
  map_pg(
    sess
      .bind(BindReq {
        portal,
        stmt,
        param_format_li: &param_fmt_li,
        param_val_li: &param_val_li,
        result_format_li: &[],
      })
      .await,
  )?;

  let out = map_pg(sess.execute_portal(portal, 0, budget, &abort).await)?;
  let mut ids = Vec::with_capacity(1025);
  match out {
    ExecOutput::RowSet(batch) => {
      assert!(
        !batch.suspended,
        "execute_portal(max_row=0) must not suspend"
      );
      for row in batch.row_li {
        let cell = row
          .first()
          .and_then(|val| val.as_ref())
          .ok_or_else(|| String::from("unexpected NULL id cell"))?;
        ids.push(String::from_utf8_lossy(cell).into_owned());
      }
    }
    other => return Err(format!("unexpected output variant: {other:?}")),
  }
  map_pg(sess.sync(true).await)?;
  Ok(ids)
}

#[test]
fn parse_future_size_is_pointer_bounded_and_in_1025_extended_succeeds() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let engine = instance.engine_handle();
    let (org, db, role) = engine
      .seed(
        "spi_fut_org",
        "spi_fut_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await?;
    let auth = try_auth_lookup(org, db, role)?.identity;
    let mut sess = EmbedSqlSession::new(Rc::clone(&engine), auth);

    check_spi_future_sizes(&mut sess);
    seed_in_1025_table(&mut sess).await?;

    let mut placeholders = String::new();
    for idx in 1..=1025 {
      if idx > 1 {
        placeholders.push_str(", ");
      }
      placeholders.push('$');
      placeholders.push_str(&idx.to_string());
    }
    let query = format!("SELECT id FROM spi_in_items WHERE id IN ({placeholders}) ORDER BY id");
    let expected: Vec<String> = (1..=1025).map(|i| i.to_string()).collect();

    let first_rows = run_in_1025_extended(&mut sess, "in_1025", "p_in_1", &query).await?;
    assert_eq!(first_rows, expected);

    // Re-prepare the same 1025-parameter query to exercise the fast path too.
    let second_rows = run_in_1025_extended(&mut sess, "in_1025", "p_in_2", &query).await?;
    assert_eq!(second_rows, expected);

    instance.shutdown().await?;
    Ok::<(), Box<dyn Error>>(())
  }))?;
  Ok(())
}
