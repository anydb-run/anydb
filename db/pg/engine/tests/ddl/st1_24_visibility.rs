//! Transactional type changes must stay private alongside the rows they rewrite.

use std::{error, rc::Rc};

use anydb_catalog::obj_key;
use anydb_pg_engine::{EmbedSqlSession, PgOrgAuth};
use anydb_spi_kv::{KeyRange, KvStore, KvTxn};
use anydb_spi_type::SqlType;
use anydb_store::{index_range, row_range};
use hio::MockRuntime;

use crate::{
  auth::login,
  ddl::new_session,
  ddl_error::run_err,
  ddl_query::{cell, run},
  dir_meta,
  support::MockSession,
};

type TestResult = Result<(), Box<dyn error::Error>>;
type Session = MockSession;

const CREATE: &str = "CREATE TABLE w(id bigint PRIMARY KEY, a integer, f float4, b integer)";
const SEED: &str = "INSERT INTO w VALUES (1, -3, 1.25, 5)";
const INDEX: &str = "CREATE INDEX w_b ON w(b)";
const WIDEN: &str = "ALTER TABLE w ALTER COLUMN a TYPE bigint";
const INSERT: &str = "INSERT INTO w VALUES (2, 4294967297, -2.5, 7)";
const FIRST: &str = "SELECT a,f,b FROM w WHERE b=5";
const SECOND: &str = "SELECT a,f,b FROM w WHERE b=7";
const OLD: [&str; 3] = ["-3", "1.25", "5"];
const NEW: [&str; 3] = ["4294967297", "-2.5", "7"];
const HAS_INDEX: &str = "SELECT count(*) FROM pg_class WHERE relname='w_b'";
const TYPE: &str = "SELECT format_type(atttypid, atttypmod) FROM pg_attribute \
  WHERE attrelid='public.w'::regclass AND attname='a'";

async fn check(session: &mut Session, sql: &str, expected: &[&str]) -> TestResult {
  let out = run(session, sql).await?;
  assert_eq!(out.row_li.len(), 1, "{sql}");
  assert_eq!(out.row_li[0].len(), expected.len(), "{sql}");
  for (col, value) in expected.iter().enumerate() {
    assert_eq!(cell(&out, 0, col), *value, "{sql} column {col}");
  }
  Ok(())
}

#[test]
fn st1_24_savepoint_restores_layout_and_keeps_prior_index() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, mut session, org, db) = new_session().await?;
    for sql in [CREATE, SEED, "BEGIN", INDEX, "SAVEPOINT before_type"] {
      run(&mut session, sql).await?;
    }
    let epoch = engine.db_epoch(org, db);
    run(&mut session, WIDEN).await?;
    check(&mut session, TYPE, &["bigint"]).await?;
    check(&mut session, FIRST, &OLD).await?;
    run(&mut session, INSERT).await?;
    check(&mut session, SECOND, &NEW).await?;
    run(&mut session, "ROLLBACK TO SAVEPOINT before_type").await?;
    check(&mut session, TYPE, &["integer"]).await?;
    check(&mut session, HAS_INDEX, &["1"]).await?;
    check(&mut session, FIRST, &OLD).await?;
    check(&mut session, "SELECT count(*) FROM w", &["1"]).await?;
    assert_eq!(engine.db_epoch(org, db), epoch);
    run(&mut session, "INSERT INTO w VALUES (2, 9, -2.5, 7)").await?;
    run(&mut session, "COMMIT").await?;
    assert_eq!(engine.db_epoch(org, db), epoch + 1);
    check(&mut session, TYPE, &["integer"]).await?;
    check(&mut session, HAS_INDEX, &["1"]).await?;
    check(&mut session, FIRST, &OLD).await?;
    check(&mut session, SECOND, &["9", "-2.5", "7"]).await
  }))
}

#[test]
fn st1_24_index_and_widening_publish_together() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, mut writer, org, db) = new_session().await?;
    run(&mut writer, CREATE).await?;
    run(&mut writer, SEED).await?;
    let auth = PgOrgAuth::new(Rc::clone(&engine), Some("acme"));
    let identity = login(&auth, "acme", "alice", "acme_db").await?;
    let mut reader = EmbedSqlSession::new(Rc::clone(&engine), identity);
    check(&mut reader, FIRST, &OLD).await?;
    let base = dir_meta(&engine, org, db, "w").ok_or("missing w")?;
    let obj = obj_key(
      org.get(),
      db.get(),
      base.schema_id.get(),
      base.table_id.get(),
    );
    let (start, end) = row_range(base.phys_table_id).to_kv_bounds();
    let range = KeyRange::forward(start, end, 3);
    let kv = engine.kv_backend();
    let descriptor = kv
      .get(&obj, None, None)
      .await?
      .ok_or("missing descriptor")?;
    let rows = kv.scan(&range, None, None).await?;
    assert_eq!(rows.len(), 1);
    let epoch = engine.db_epoch(org, db);
    for sql in ["BEGIN", INDEX, WIDEN, INSERT] {
      run(&mut writer, sql).await?;
    }
    check(&mut writer, HAS_INDEX, &["1"]).await?;
    check(&mut writer, TYPE, &["bigint"]).await?;
    check(&mut writer, FIRST, &OLD).await?;
    check(&mut writer, SECOND, &NEW).await?;
    assert_eq!(engine.db_epoch(org, db), epoch);
    assert_eq!(dir_meta(&engine, org, db, "w").as_ref(), Some(&base));

    // ACCESS EXCLUSIVE blocks a second SQL scan. Inspect the committed layout
    // in a fresh snapshot and verify the other session's catalog independently.
    check(&mut reader, HAS_INDEX, &["0"]).await?;
    check(&mut reader, TYPE, &["integer"]).await?;
    run(&mut reader, "BEGIN").await?;
    let diag = run_err(&mut reader, "LOCK TABLE w IN ACCESS SHARE MODE NOWAIT").await?;
    assert_eq!(diag.sqlstate, "55P03");
    run(&mut reader, "ROLLBACK").await?;
    let snapshot = kv.begin(None).await?;
    assert_eq!(snapshot.get(&obj, None).await?, Some(descriptor));
    assert_eq!(snapshot.scan(&range, None).await?, rows);
    snapshot.rollback().await?;

    run(&mut writer, "COMMIT").await?;
    assert_eq!(engine.db_epoch(org, db), epoch + 1);
    check(&mut reader, HAS_INDEX, &["1"]).await?;
    check(&mut reader, TYPE, &["bigint"]).await?;
    check(&mut reader, FIRST, &OLD).await?;
    check(&mut reader, SECOND, &NEW).await?;
    let meta = dir_meta(&engine, org, db, "w").ok_or("missing w")?;
    let idx = meta
      .index_li
      .iter()
      .find(|idx| idx.name.as_str() == "w_b")
      .ok_or("missing w_b")?;
    let (start, end) =
      index_range(meta.phys_table_id, i64::try_from(idx.index_id.get())?).to_kv_bounds();
    let keys = kv
      .scan(&KeyRange::forward(start, end, 3), None, None)
      .await?;
    assert_eq!(keys.len(), 2);
    Ok(())
  }))
}

#[test]
fn st1_24_float_widening_preserves_adjacent_column_and_new_precision() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, mut session, org, db) = new_session().await?;
    for sql in [CREATE, SEED, "ALTER TABLE w ALTER COLUMN f TYPE float8"] {
      run(&mut session, sql).await?;
    }
    let meta = dir_meta(&engine, org, db, "w").ok_or("missing w")?;
    assert!(
      meta
        .column_li
        .iter()
        .any(|col| col.name.as_str() == "f" && col.pg_type == SqlType::Float8)
    );
    check(&mut session, FIRST, &OLD).await?;
    // This value is exact in float8 but rounds to a different value in float4.
    run(
      &mut session,
      "UPDATE w SET f=16777217.25::float8 WHERE id=1",
    )
    .await?;
    check(&mut session, FIRST, &["-3", "16777217.25", "5"]).await
  }))
}
