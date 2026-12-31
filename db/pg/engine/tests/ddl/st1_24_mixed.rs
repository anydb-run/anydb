//! A widened row and every action in its ALTER TABLE share one commit point.

use std::error;

use anydb_catalog::{SchemaVerState, obj_key, schema_diff_key, schema_ver_key};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_spi_kv::{KeyRange, KvStore, VersionedVal};
use anydb_store::{index_range, row_range};
use hio::MockRuntime;

use crate::{
  ddl::new_session,
  ddl_error::run_err,
  ddl_query::{cell, run},
  dir_meta,
  support::MockSession,
};

type TestResult<T = ()> = Result<T, Box<dyn error::Error>>;
type Session = MockSession;

const CREATE: &str = "CREATE TABLE w(id bigint PRIMARY KEY, a integer, b integer)";
const SET_REQUIRED: &str = "ALTER TABLE w ALTER COLUMN a TYPE bigint, ALTER COLUMN b SET NOT NULL";
const ADD_LAST: &str = "ALTER TABLE w ALTER COLUMN a TYPE bigint, ADD COLUMN c integer DEFAULT 17";
const ADD_FIRST: &str = "ALTER TABLE w ADD COLUMN c integer DEFAULT 17, ALTER COLUMN a TYPE bigint";

#[derive(Clone, Copy)]
enum Finish {
  Commit,
  Rollback,
}

struct MixedOutcome {
  row_cnt: usize,
  index_cnt: usize,
  published: bool,
}

async fn versioned(kv: &ScopedMemKvStore, key: &[u8]) -> TestResult<VersionedVal> {
  Ok(
    kv.get_versioned(key, None, None)
      .await?
      .ok_or("missing committed key")?,
  )
}

async fn check_layout(session: &mut Session, ddl: Option<&str>) -> TestResult {
  let added = matches!(ddl, Some(ADD_FIRST | ADD_LAST));
  let attr = run(
    session,
    "SELECT attname, format_type(atttypid, atttypmod), attnotnull FROM pg_attribute \
     WHERE attrelid='public.w'::regclass AND attnum>0 AND NOT attisdropped ORDER BY attnum",
  )
  .await?;
  assert_eq!(attr.row_li.len(), if added { 4 } else { 3 });
  assert_eq!(cell(&attr, 1, 0), "a");
  assert_eq!(
    cell(&attr, 1, 1),
    if ddl.is_some() { "bigint" } else { "integer" }
  );
  assert_eq!(cell(&attr, 2, 0), "b");
  assert_eq!(
    cell(&attr, 2, 2),
    if ddl == Some(SET_REQUIRED) { "t" } else { "f" }
  );
  if added {
    assert_eq!(cell(&attr, 3, 0), "c");
    assert_eq!(cell(&attr, 3, 1), "integer");
  }
  let sql = if added {
    "SELECT a,b,c FROM w ORDER BY id"
  } else {
    "SELECT a,b FROM w ORDER BY id"
  };
  let out = run(session, sql).await?;
  assert_eq!(out.row_li.len(), if ddl.is_some() { 2 } else { 1 });
  assert_eq!(cell(&out, 0, 0), "-3");
  assert_eq!(cell(&out, 0, 1), "5");
  if ddl.is_some() {
    assert_eq!(cell(&out, 1, 0), "4294967297");
    assert_eq!(cell(&out, 1, 1), "7");
  }
  if added {
    assert_eq!(cell(&out, 0, 2), "17");
    assert_eq!(cell(&out, 1, 2), "17");
  }
  Ok(())
}

fn verify(ddl: &str, finish: Finish) -> TestResult<MixedOutcome> {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, mut session, org, db) = new_session().await?;
    for sql in [
      CREATE,
      "CREATE INDEX w_b ON w(b)",
      "INSERT INTO w VALUES (1,-3,5)",
    ] {
      run(&mut session, sql).await?;
    }
    let base = dir_meta(&engine, org, db, "w").ok_or("missing w")?;
    let idx = base
      .index_li
      .iter()
      .find(|idx| idx.name.as_str() == "w_b")
      .ok_or("missing w_b")?;
    let obj = obj_key(
      org.get(),
      db.get(),
      base.schema_id.get(),
      base.table_id.get(),
    );
    let ver = schema_ver_key(org.get(), db.get());
    let (start, end) = row_range(base.phys_table_id).to_kv_bounds();
    let rows = KeyRange::forward(start, end, 3);
    let (start, end) =
      index_range(base.phys_table_id, i64::try_from(idx.index_id.get())?).to_kv_bounds();
    let keys = KeyRange::forward(start, end, 3);
    let kv = engine.kv_backend();
    let descriptor = versioned(&kv, &obj).await?;
    let version = versioned(&kv, &ver).await?;
    let next = SchemaVerState::decode(Some(&version.val))?
      .db_ver
      .ok_or("missing schema version")?
      .version
      + 1;
    let diff = schema_diff_key(org.get(), db.get(), next);
    let before = kv.scan(&rows, None, None).await?;
    let index = kv.scan(&keys, None, None).await?;
    assert_eq!(before.len(), 1);
    assert_eq!(index.len(), 1);
    let old_row = versioned(&kv, &before[0].key).await?;

    run(&mut session, "BEGIN").await?;
    run(&mut session, ddl).await?;
    // An independent catalog publication would survive an outer rollback.
    assert_eq!(versioned(&kv, &obj).await?, descriptor);
    assert_eq!(versioned(&kv, &ver).await?, version);
    assert!(kv.get(&diff, None, None).await?.is_none());
    assert_eq!(dir_meta(&engine, org, db, "w").as_ref(), Some(&base));
    run(
      &mut session,
      "INSERT INTO w(id,a,b) VALUES (2,4294967297,7)",
    )
    .await?;
    check_layout(&mut session, Some(ddl)).await?;
    assert_eq!(kv.scan(&rows, None, None).await?, before);
    assert_eq!(kv.scan(&keys, None, None).await?, index);
    match finish {
      Finish::Rollback => {
        run(&mut session, "ROLLBACK").await?;
        assert_eq!(versioned(&kv, &obj).await?, descriptor);
        assert_eq!(versioned(&kv, &ver).await?, version);
        assert!(kv.get(&diff, None, None).await?.is_none());
        assert_eq!(versioned(&kv, &before[0].key).await?, old_row);
        let rolled_rows = kv.scan(&rows, None, None).await?;
        let rolled_keys = kv.scan(&keys, None, None).await?;
        assert_eq!(rolled_rows, before);
        assert_eq!(rolled_keys, index);
        check_layout(&mut session, None).await?;
        Ok(MixedOutcome {
          row_cnt: rolled_rows.len(),
          index_cnt: rolled_keys.len(),
          published: false,
        })
      }
      Finish::Commit => {
        run(&mut session, "COMMIT").await?;
        check_layout(&mut session, Some(ddl)).await?;
        let published = versioned(&kv, &obj).await?;
        let changed = versioned(&kv, &ver).await?;
        assert_eq!(
          SchemaVerState::decode(Some(&changed.val))?
            .db_ver
            .ok_or("missing new schema version")?
            .version,
          next
        );
        assert_eq!(changed.version, published.version);
        assert_eq!(versioned(&kv, &diff).await?.version, published.version);
        let stored = kv.scan(&rows, None, None).await?;
        let row_cnt = stored.len();
        assert_eq!(row_cnt, 2);
        for row in stored {
          assert_eq!(versioned(&kv, &row.key).await?.version, published.version);
        }
        let updated = kv.scan(&keys, None, None).await?;
        let index_cnt = updated.len();
        assert_eq!(index_cnt, 2);
        let inserted = updated
          .iter()
          .find(|entry| entry.key != index[0].key)
          .ok_or("missing new index entry")?;
        assert_eq!(
          versioned(&kv, &inserted.key).await?.version,
          published.version
        );
        Ok(MixedOutcome {
          row_cnt,
          index_cnt,
          published: published.version != descriptor.version,
        })
      }
    }
  }))
}

#[test]
fn st1_24_mixed_not_null_rollback() -> TestResult {
  let out = verify(SET_REQUIRED, Finish::Rollback)?;
  assert!(!out.published);
  assert_eq!((out.row_cnt, out.index_cnt), (1, 1));
  Ok(())
}

#[test]
fn st1_24_mixed_not_null_commit() -> TestResult {
  let out = verify(SET_REQUIRED, Finish::Commit)?;
  assert!(out.published);
  assert_eq!((out.row_cnt, out.index_cnt), (2, 2));
  Ok(())
}

#[test]
fn st1_24_mixed_add_after_type_rollback() -> TestResult {
  let out = verify(ADD_LAST, Finish::Rollback)?;
  assert!(!out.published);
  assert_eq!((out.row_cnt, out.index_cnt), (1, 1));
  Ok(())
}

#[test]
fn st1_24_mixed_add_after_type_commit() -> TestResult {
  let out = verify(ADD_LAST, Finish::Commit)?;
  assert!(out.published);
  assert_eq!((out.row_cnt, out.index_cnt), (2, 2));
  Ok(())
}

#[test]
fn st1_24_mixed_add_before_type_rollback() -> TestResult {
  let out = verify(ADD_FIRST, Finish::Rollback)?;
  assert!(!out.published);
  assert_eq!((out.row_cnt, out.index_cnt), (1, 1));
  Ok(())
}

#[test]
fn st1_24_mixed_add_before_type_commit() -> TestResult {
  let out = verify(ADD_FIRST, Finish::Commit)?;
  assert!(out.published);
  assert_eq!((out.row_cnt, out.index_cnt), (2, 2));
  Ok(())
}

#[test]
fn st1_24_mixed_late_null_failure_preserves_old_row() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, mut session, org, db) = new_session().await?;
    run(&mut session, CREATE).await?;
    run(&mut session, "INSERT INTO w VALUES (1,-3,NULL)").await?;
    let base = dir_meta(&engine, org, db, "w").ok_or("missing w")?;
    let (start, end) = row_range(base.phys_table_id).to_kv_bounds();
    let rows = KeyRange::forward(start, end, 2);
    let kv = engine.kv_backend();
    let before = kv.scan(&rows, None, None).await?;
    assert_eq!(before.len(), 1);
    run(&mut session, "BEGIN").await?;
    assert_eq!(run_err(&mut session, SET_REQUIRED).await?.sqlstate, "23502");
    run(&mut session, "ROLLBACK").await?;
    assert_eq!(dir_meta(&engine, org, db, "w").as_ref(), Some(&base));
    assert_eq!(kv.scan(&rows, None, None).await?, before);
    let out = run(&mut session, "SELECT a,b FROM w").await?;
    assert_eq!(out.row_li.len(), 1);
    assert_eq!(cell(&out, 0, 0), "-3");
    assert_eq!(cell(&out, 0, 1), "NULL");
    Ok(())
  }))
}
