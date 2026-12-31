//! Regression checks ensuring duplicate primary/unique key errors always emit
//! PostgreSQL `23505` with `"duplicate key value violates unique constraint"` on
//! both single-row unprobed inserts and multi-row/probed DML paths.

use std::{error::Error, rc::Rc};

use anydb_base::{PgDiag, TimeoutBudget, TimeoutCeiling};
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, auth::try_auth_lookup};
use anydb_pg_proto::SqlSessionSpi;
use hio::MockRuntime;
use hio_sync::AbortSource;

#[path = "support/mod.rs"]
mod support;

type TestResult = Result<(), Box<dyn Error>>;

async fn exec_ok(sess: &mut support::MockSession, sql: &str) -> TestResult {
  let abort = AbortSource::new();
  sess
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
  Ok(())
}

async fn exec_err(sess: &mut support::MockSession, sql: &str) -> Result<PgDiag, Box<dyn Error>> {
  let abort = AbortSource::new();
  match sess
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
  {
    Ok(_) => Err(format!("expected statement failure for {sql}").into()),
    Err(diag) => Ok(*diag),
  }
}

#[test]
fn duplicate_key_single_row_and_unique_index_emit_pg_duplicate_key_message() -> TestResult {
  let rt = MockRuntime::new()?;
  let (pk_diag, uidx_diag, upd_diag) = rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let lookup = try_auth_lookup(org, db, role)?;
    let mut sess = EmbedSqlSession::new(engine, lookup.identity);

    exec_ok(
      &mut sess,
      "CREATE TABLE slt_user (id int PRIMARY KEY, name text NOT NULL, score int NOT NULL)",
    )
    .await?;
    exec_ok(
      &mut sess,
      "CREATE UNIQUE INDEX slt_user_name_uidx ON slt_user (name)",
    )
    .await?;
    exec_ok(
      &mut sess,
      "INSERT INTO slt_user (id, name, score) VALUES (1, 'alice', 30), (2, 'bob', 20)",
    )
    .await?;

    // Plain single-row insert hits `StoreError::Kv(KvErr::AlreadyExists)` via `Assertion::NotExist`.
    let pk_diag = exec_err(
      &mut sess,
      "INSERT INTO slt_user (id, name, score) VALUES (1, 'dave', 10)",
    )
    .await?;
    // Plain single-row insert colliding on unique secondary index.
    let uidx_diag = exec_err(
      &mut sess,
      "INSERT INTO slt_user (id, name, score) VALUES (3, 'alice', 15)",
    )
    .await?;
    // Update colliding on primary key.
    let upd_diag = exec_err(&mut sess, "UPDATE slt_user SET id = 1 WHERE id = 2").await?;

    Ok::<_, Box<dyn Error>>((pk_diag, uidx_diag, upd_diag))
  }))?;

  for diag in [&pk_diag, &uidx_diag, &upd_diag] {
    assert_eq!(diag.sqlstate, "23505");
    assert!(
      diag
        .message
        .contains("duplicate key value violates unique constraint"),
      "unexpected duplicate-key diagnostic: {}",
      diag.message
    );
  }
  Ok(())
}
