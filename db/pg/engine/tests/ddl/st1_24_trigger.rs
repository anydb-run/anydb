//! A row trigger and its caller must stage descriptor changes in the same transaction.

use std::error;

use anydb_catalog::obj_key;
use anydb_spi_kv::{KeyRange, KvStore};
use anydb_spi_type::SqlType;
use anydb_store::row_range;
use hio::MockRuntime;

use crate::{
  ddl::new_session,
  ddl_query::{cell, run},
  dir_meta,
};

type TestResult = Result<(), Box<dyn error::Error>>;
type TriggerOutcome = Result<(usize, u64, SqlType), Box<dyn error::Error>>;

#[test]
fn st1_24_trigger_widening_commits_with_caller() -> TestResult {
  assert_eq!(verify_trigger(true)?, (2, 1, SqlType::Int8));
  Ok(())
}

#[test]
fn st1_24_trigger_widening_rolls_back_with_caller() -> TestResult {
  assert_eq!(verify_trigger(false)?, (1, 0, SqlType::Int4));
  Ok(())
}

fn verify_trigger(commit: bool) -> TriggerOutcome {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, mut session, org, db) = new_session().await?;
    for sql in [
      "CREATE TABLE w(id bigint PRIMARY KEY, a integer, b integer)",
      "INSERT INTO w VALUES (1,-3,5)",
      "CREATE TABLE source_t(id bigint PRIMARY KEY)",
      "CREATE FUNCTION widen_row() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
       ALTER TABLE w ALTER COLUMN a TYPE bigint; RETURN NEW; END $$",
      "CREATE TRIGGER widen_before BEFORE INSERT ON source_t \
       FOR EACH ROW EXECUTE FUNCTION widen_row()",
    ] {
      run(&mut session, sql).await?;
    }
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
    assert_eq!(before.len(), 1);
    let descriptor = kv
      .get(&obj, None, None)
      .await?
      .ok_or("missing descriptor")?;
    let epoch = engine.db_epoch(org, db);
    run(&mut session, "BEGIN").await?;
    run(&mut session, "INSERT INTO source_t VALUES (1)").await?;
    // Only the trigger host has issued DDL. A subsequent caller statement
    // must bind a value outside int4 without publishing the new layout.
    run(&mut session, "INSERT INTO w VALUES (2,4294967297,7)").await?;
    let read = "SELECT a,b FROM w ORDER BY id";
    let private = run(&mut session, read).await?;
    assert_eq!(private.row_li.len(), 2);
    assert_eq!(cell(&private, 0, 0), "-3");
    assert_eq!(cell(&private, 0, 1), "5");
    assert_eq!(cell(&private, 1, 0), "4294967297");
    assert_eq!(cell(&private, 1, 1), "7");
    assert_eq!(engine.db_epoch(org, db), epoch);
    assert_eq!(table()?, base);
    assert_eq!(kv.scan(&range, None, None).await?, before);
    assert_eq!(kv.get(&obj, None, None).await?.as_ref(), Some(&descriptor));

    run(&mut session, if commit { "COMMIT" } else { "ROLLBACK" }).await?;
    let source = run(&mut session, "SELECT id FROM source_t").await?;
    assert_eq!(source.row_li.len(), usize::from(commit));
    let after = run(&mut session, read).await?;
    if commit {
      assert_eq!(cell(&source, 0, 0), "1");
      assert_eq!(engine.db_epoch(org, db), epoch + 1);
      let live = table()?;
      assert!(live.table_version > base.table_version);
      assert!(
        live
          .column_li
          .iter()
          .any(|col| col.name.as_str() == "a" && col.pg_type == SqlType::Int8)
      );
      let published = kv.get(&obj, None, None).await?.ok_or("lost descriptor")?;
      assert_ne!(published, descriptor);
      assert_eq!(after.row_li, private.row_li);
    } else {
      assert_eq!(engine.db_epoch(org, db), epoch);
      assert_eq!(table()?, base);
      assert_eq!(kv.scan(&range, None, None).await?, before);
      assert_eq!(kv.get(&obj, None, None).await?, Some(descriptor));
      assert_eq!(after.row_li.len(), 1);
      assert_eq!(cell(&after, 0, 0), "-3");
      assert_eq!(cell(&after, 0, 1), "5");
    }
    let col_a_ty = table()?
      .column_li
      .iter()
      .find(|col| col.name.as_str() == "a")
      .ok_or("missing a")?
      .pg_type;
    let epoch_delta = engine.db_epoch(org, db) - epoch;
    Ok((after.row_li.len(), epoch_delta, col_a_ty))
  }))
}
