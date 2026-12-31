//! A routine reload must see its own type change without leaking the layout to peers.

use std::{error, rc::Rc};

use anydb_catalog::obj_key;
use anydb_pg_engine::{EmbedSqlSession, PgOrgAuth};
use anydb_pg_proto::SqlSessionSpi;
use anydb_spi_kv::{KeyRange, KvStore, KvTxn};
use anydb_spi_type::SqlType;
use anydb_store::row_range;
use hio::MockRuntime;

use crate::{
  auth::login,
  ddl::new_session,
  ddl_query::{cell, run},
  dir_meta,
};

type TestResult = Result<(), Box<dyn error::Error>>;
const CREATE: &str = "CREATE TABLE w(id bigint PRIMARY KEY, a integer, b integer)";
const SEED: &str = "INSERT INTO w VALUES (1, -3, 5)";
const READ: &str = "SELECT a,b FROM w ORDER BY id";
const TEMP: &str = "CREATE TEMP TABLE scratch(id bigint PRIMARY KEY, n bigint)";

#[test]
fn st1_24_routine_reloads_staged_layout_before_insert() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, mut writer, org, db) = new_session().await?;
    writer.set_backend_pid(3301);
    let auth = PgOrgAuth::new(Rc::clone(&engine), Some("acme"));
    let identity = login(&auth, "acme", "alice", "acme_db").await?;
    let mut reader = EmbedSqlSession::new(Rc::clone(&engine), identity);
    reader.set_backend_pid(3302);
    for sql in [
      CREATE,
      SEED,
      TEMP,
      "CREATE PROCEDURE widen_w() LANGUAGE plpgsql AS $$ BEGIN \
       CREATE INDEX w_b ON w(b); \
       ALTER TABLE w ALTER COLUMN a TYPE bigint; \
       INSERT INTO w VALUES (2,4294967297,7); \
       INSERT INTO scratch SELECT id,a FROM w WHERE b=7; \
       COMMIT; END; $$",
    ] {
      run(&mut writer, sql).await?;
    }
    // Force a private catalog without a staged descriptor in the second session.
    run(&mut reader, TEMP).await?;
    run(&mut reader, "INSERT INTO scratch VALUES (1,17)").await?;
    let before = run(&mut reader, READ).await?;
    assert_eq!(before.row_li.len(), 1);
    assert_eq!(cell(&before, 0, 0), "-3");
    let base = dir_meta(&engine, org, db, "w").ok_or("missing w")?;
    let key = obj_key(
      org.get(),
      db.get(),
      base.schema_id.get(),
      base.table_id.get(),
    );
    let (start, end) = row_range(base.phys_table_id).to_kv_bounds();
    let range = KeyRange::forward(start, end, 3);
    let kv = engine.kv_backend();
    let snapshot = kv.begin(None).await?;
    let bytes = snapshot
      .get(&key, None)
      .await?
      .ok_or("missing descriptor")?;
    let rows = snapshot.scan(&range, None).await?;
    assert_eq!(rows.len(), 1);
    run(&mut writer, "CALL widen_w()").await?;
    assert_eq!(snapshot.get(&key, None).await?, Some(bytes));
    assert_eq!(snapshot.scan(&range, None).await?, rows);
    snapshot.rollback().await?;

    let live = dir_meta(&engine, org, db, "w").ok_or("missing w")?;
    assert!(live.table_version > base.table_version);
    assert!(live.index_li.iter().any(|idx| idx.name.as_str() == "w_b"));
    assert!(
      live
        .column_li
        .iter()
        .any(|col| col.name.as_str() == "a" && col.pg_type == SqlType::Int8)
    );
    for (session, expected) in [(&mut writer, "4294967297"), (&mut reader, "17")] {
      let local = run(session, "SELECT n FROM scratch").await?;
      assert_eq!(local.row_li.len(), 1);
      assert_eq!(cell(&local, 0, 0), expected);
      let out = run(session, READ).await?;
      assert_eq!(out.row_li.len(), 2);
      assert_eq!(cell(&out, 0, 0), "-3");
      assert_eq!(cell(&out, 0, 1), "5");
      assert_eq!(cell(&out, 1, 0), "4294967297");
      assert_eq!(cell(&out, 1, 1), "7");
    }
    Ok(())
  }))
}

#[test]
fn st1_24_routine_rollback_discards_private_layout() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, mut session, org, db) = new_session().await?;
    for sql in [
      CREATE,
      SEED,
      "CREATE PROCEDURE rollback_w() LANGUAGE plpgsql AS $$ BEGIN \
       ALTER TABLE w ALTER COLUMN a TYPE bigint; \
       INSERT INTO w VALUES (2,4294967297,7); \
       ROLLBACK; \
       INSERT INTO w VALUES (2,9,11); END; $$",
    ] {
      run(&mut session, sql).await?;
    }
    let base = dir_meta(&engine, org, db, "w").ok_or("missing w")?;
    run(&mut session, "CALL rollback_w()").await?;
    assert_eq!(dir_meta(&engine, org, db, "w").as_ref(), Some(&base));
    let out = run(&mut session, READ).await?;
    assert_eq!(out.row_li.len(), 2);
    assert_eq!(cell(&out, 0, 0), "-3");
    assert_eq!(cell(&out, 0, 1), "5");
    assert_eq!(cell(&out, 1, 0), "9");
    assert_eq!(cell(&out, 1, 1), "11");
    Ok(())
  }))
}
