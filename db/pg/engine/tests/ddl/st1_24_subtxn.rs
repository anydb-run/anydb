//! Rolling back the only staged descriptor must also retire its private schema fence.

use std::error;

use anydb_catalog::{obj_key, schema_ver_key};
use anydb_spi_kv::KvStore;
use hio::MockRuntime;

use crate::{
  ddl::new_session,
  ddl_query::{cell, run},
  dir_meta,
};

type TestResult = Result<(), Box<dyn error::Error>>;
type SubtxnOutcome = Result<(String, Vec<String>), Box<dyn error::Error>>;

const PROCEDURE: &str = "CREATE PROCEDURE undo_type() LANGUAGE plpgsql AS $$
  BEGIN
    BEGIN
      ALTER TABLE w ALTER COLUMN a TYPE bigint;
      INSERT INTO w VALUES (2,4294967297);
      RAISE EXCEPTION 'undo widening';
    EXCEPTION WHEN raise_exception THEN
      INSERT INTO w VALUES (2,9);
    END;
  END;
$$";
const TYPE_QUERY: &str = "SELECT format_type(atttypid,atttypmod) FROM pg_attribute \
  WHERE attrelid='public.w'::regclass AND attname='a'";

#[test]
fn st1_24_exception_discards_the_only_private_fence() -> TestResult {
  let (ty, vals) = verify(true)?;
  assert_eq!(ty, "integer");
  assert_eq!(vals, vec![String::from("-3"), String::from("9")]);
  Ok(())
}

#[test]
fn st1_24_savepoint_discards_the_only_private_fence() -> TestResult {
  let (ty, vals) = verify(false)?;
  assert_eq!(ty, "integer");
  assert_eq!(vals, vec![String::from("-3"), String::from("9")]);
  Ok(())
}

fn verify(routine: bool) -> SubtxnOutcome {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, mut session, org, db) = new_session().await?;
    run(
      &mut session,
      "CREATE TABLE w(id bigint PRIMARY KEY, a integer)",
    )
    .await?;
    run(&mut session, "INSERT INTO w VALUES (1,-3)").await?;
    run(
      &mut session,
      "CREATE TABLE baseline_t(k bigint PRIMARY KEY, n integer)",
    )
    .await?;
    run(&mut session, "CREATE INDEX baseline_n ON baseline_t(n)").await?;
    if routine {
      run(&mut session, PROCEDURE).await?;
    }
    let base = dir_meta(&engine, org, db, "w").ok_or("missing w")?;
    let obj = obj_key(
      org.get(),
      db.get(),
      base.schema_id.get(),
      base.table_id.get(),
    );
    let ver = schema_ver_key(org.get(), db.get());
    let kv = engine.kv_backend();
    let descriptor = kv
      .get_versioned(&obj, None, None)
      .await?
      .ok_or("missing descriptor")?;
    let schema = kv
      .get_versioned(&ver, None, None)
      .await?
      .ok_or("missing version")?;

    // No earlier in-transaction index build may supply a surviving base fence.
    run(&mut session, "BEGIN").await?;
    if routine {
      run(&mut session, "CALL undo_type()").await?;
    } else {
      run(&mut session, "SAVEPOINT before_type").await?;
      run(&mut session, "ALTER TABLE w ALTER COLUMN a TYPE bigint").await?;
      run(&mut session, "INSERT INTO w VALUES (2,4294967297)").await?;
      let wide = run(&mut session, "SELECT a FROM w WHERE id=2").await?;
      assert_eq!(cell(&wide, 0, 0), "4294967297");
      run(&mut session, "ROLLBACK TO SAVEPOINT before_type").await?;
      run(&mut session, "RELEASE SAVEPOINT before_type").await?;
      run(&mut session, "INSERT INTO w VALUES (2,9)").await?;
    }
    let restored = run(&mut session, TYPE_QUERY).await?;
    assert_eq!(cell(&restored, 0, 0), "integer");
    run(&mut session, "COMMIT").await?;
    assert_eq!(dir_meta(&engine, org, db, "w").as_ref(), Some(&base));
    assert_eq!(kv.get_versioned(&obj, None, None).await?, Some(descriptor));
    assert_eq!(kv.get_versioned(&ver, None, None).await?, Some(schema));
    let rows = run(&mut session, "SELECT a FROM w ORDER BY id").await?;
    assert_eq!(rows.row_li.len(), 2);
    let vals = vec![cell(&rows, 0, 0).to_owned(), cell(&rows, 1, 0).to_owned()];
    assert_eq!(vals, ["-3", "9"]);
    Ok((cell(&restored, 0, 0).to_owned(), vals))
  }))
}
