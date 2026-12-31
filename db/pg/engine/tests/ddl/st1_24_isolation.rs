//! Type rewrites must exclude concurrent writers and cover rows newer than the caller's snapshot.

use std::{error, rc::Rc};

use anydb_base::TimeoutBudget;
use anydb_catalog::obj_key;
use anydb_pg_engine::{EmbedSqlSession, PgOrgAuth};
use anydb_pg_proto::SqlSessionSpi;
use anydb_spi_kv::{KeyRange, KvStore};
use anydb_spi_type::SqlType;
use anydb_store::row_range;
use hio::MockRuntime;
use hio_sync::AbortSource;

use crate::{
  auth::login,
  ddl::new_session,
  ddl_error::run_err,
  ddl_query::{cell, run},
  dir_meta,
  support::{MockEngine, MockSession},
};

type TestResult = Result<(), Box<dyn error::Error>>;
type Session = MockSession;

const CREATE: &str = "CREATE TABLE w(id bigint PRIMARY KEY, a integer, b integer)";
const SEED: &str = "INSERT INTO w VALUES (1,-3,5)";
const LOCK_WRITE: &str = "LOCK TABLE w IN ROW EXCLUSIVE MODE NOWAIT";

async fn peer(engine: &Rc<MockEngine>) -> Result<Session, Box<dyn error::Error>> {
  let auth = PgOrgAuth::new(Rc::clone(engine), Some("acme"));
  let identity = login(&auth, "acme", "alice", "acme_db").await?;
  Ok(EmbedSqlSession::new(Rc::clone(engine), identity))
}

async fn check_rows(session: &mut Session, second: &str) -> TestResult {
  let out = run(session, "SELECT id,a,b FROM w ORDER BY id").await?;
  assert_eq!(out.row_li.len(), 2);
  for (row, expected) in [["1", "-3", "5"], ["2", second, "7"]]
    .into_iter()
    .enumerate()
  {
    for (col, value) in expected.into_iter().enumerate() {
      assert_eq!(cell(&out, row, col), value);
    }
  }
  Ok(())
}

#[test]
fn st1_24_trigger_holds_target_lock_until_outer_commit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, mut caller, ..) = new_session().await?;
    let mut writer = peer(&engine).await?;
    for sql in [
      CREATE,
      SEED,
      "CREATE TABLE source_t(id bigint PRIMARY KEY)",
      "CREATE FUNCTION widen_row() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
       ALTER TABLE w ALTER COLUMN a TYPE bigint; RETURN NEW; END $$",
      "CREATE TRIGGER widen_before BEFORE INSERT ON source_t \
       FOR EACH ROW EXECUTE FUNCTION widen_row()",
      "BEGIN",
      "INSERT INTO source_t VALUES (1)",
    ] {
      run(&mut caller, sql).await?;
    }

    // The caller must not touch w directly before these probes.
    for lock in [LOCK_WRITE, "LOCK TABLE w IN ACCESS SHARE MODE NOWAIT"] {
      run(&mut writer, "BEGIN").await?;
      let diag = run_err(&mut writer, lock).await?;
      assert_eq!(diag.sqlstate, "55P03", "{lock}");
      run(&mut writer, "ROLLBACK").await?;
    }
    run(&mut caller, "COMMIT").await?;
    for sql in [
      "BEGIN",
      LOCK_WRITE,
      "INSERT INTO w VALUES (2,4294967297,7)",
      "COMMIT",
    ] {
      run(&mut writer, sql).await?;
    }
    let source = run(&mut writer, "SELECT id FROM source_t").await?;
    assert_eq!(source.row_li.len(), 1);
    assert_eq!(cell(&source, 0, 0), "1");
    check_rows(&mut caller, "4294967297").await
  }))
}

#[test]
fn st1_24_repeatable_read_rewrite_covers_later_insert_or_serializes() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, mut ddl, org, db) = new_session().await?;
    let mut writer = peer(&engine).await?;
    for sql in [
      CREATE,
      SEED,
      "CREATE TABLE anchor_t(id bigint PRIMARY KEY)",
      "INSERT INTO anchor_t VALUES (1)",
      "BEGIN ISOLATION LEVEL REPEATABLE READ",
    ] {
      run(&mut ddl, sql).await?;
    }
    // Pin and verify the snapshot without taking a table lock on w.
    let anchor = "SELECT id FROM anchor_t ORDER BY id";
    let first = run(&mut ddl, anchor).await?;
    assert_eq!(first.row_li.len(), 1);
    assert_eq!(cell(&first, 0, 0), "1");
    for sql in [
      "BEGIN",
      "INSERT INTO anchor_t VALUES (2)",
      "INSERT INTO w VALUES (2,91,7)",
      "COMMIT",
    ] {
      run(&mut writer, sql).await?;
    }
    assert_eq!(run(&mut writer, anchor).await?.row_li.len(), 2);
    assert_eq!(run(&mut ddl, anchor).await?.row_li, first.row_li);
    check_rows(&mut writer, "91").await?;

    let table = || dir_meta(&engine, org, db, "w").ok_or("missing w");
    let base = table()?;
    let obj = obj_key(
      org.get(),
      db.get(),
      base.schema_id.get(),
      base.table_id.get(),
    );
    let (start, end) = row_range(base.phys_table_id).to_kv_bounds();
    let range = KeyRange::forward(start, end, 3);
    let kv = engine.kv_backend();
    let before = kv.scan(&range, None, None).await?;
    assert_eq!(before.len(), 2);
    let descriptor = kv
      .get(&obj, None, None)
      .await?
      .ok_or("missing descriptor")?;
    let epoch = engine.db_epoch(org, db);

    // Both statement-time and commit-time serialization checks are valid.
    let abort = AbortSource::new();
    let mut committed = true;
    for sql in ["ALTER TABLE w ALTER COLUMN a TYPE bigint", "COMMIT"] {
      let error = ddl
        .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
        .await
        .err();
      if let Some(diag) = error {
        assert_eq!(diag.sqlstate, "40001", "{sql}: {}", diag.message);
        run(&mut ddl, "ROLLBACK").await?;
        committed = false;
        break;
      }
    }
    let after = kv.scan(&range, None, None).await?;
    let live = table()?;
    if committed {
      assert_eq!(engine.db_epoch(org, db), epoch + 1);
      assert!(
        live
          .column_li
          .iter()
          .any(|col| col.name.as_str() == "a" && col.pg_type == SqlType::Int8)
      );
      assert_ne!(
        kv.get(&obj, None, None).await?.ok_or("lost descriptor")?,
        descriptor
      );
      assert_eq!(after.len(), before.len());
      for (old, new) in before.iter().zip(&after) {
        assert_eq!(new.key, old.key);
        assert_ne!(new.val, old.val, "row missed by rewrite: {:?}", new.key);
      }
    } else {
      assert_eq!(engine.db_epoch(org, db), epoch);
      assert_eq!(live, base);
      assert_eq!(kv.get(&obj, None, None).await?, Some(descriptor));
      assert_eq!(after, before);
    }
    check_rows(&mut writer, "91").await?;
    check_rows(&mut ddl, "91").await
  }))
}
