//! A later ALTER must preserve both the widened layout and row security.

use std::{error, rc::Rc};

use anydb_catalog::{obj_key, schema_ver_key};
use anydb_pg_engine::{EmbedSqlSession, PgOrgAuth};
use anydb_spi_kv::{KeyRange, KvStore};
use anydb_store::row_range;
use hio::MockRuntime;

use crate::{
  auth::login,
  ddl::new_session,
  ddl_query::{cell, run},
  dir_meta,
  support::MockSession,
};

type TestResult<T = ()> = Result<T, Box<dyn error::Error>>;
type Session = MockSession;

const CREATE: &str = "CREATE TABLE w(id bigint PRIMARY KEY, a integer, b integer)";
const SEED: &str = "INSERT INTO w VALUES (1,-3,5)";
const TYPE_FIRST: &str = "ALTER TABLE w ALTER COLUMN a TYPE bigint, ENABLE ROW LEVEL SECURITY";
const RLS_FIRST: &str = "ALTER TABLE w ENABLE ROW LEVEL SECURITY, ALTER COLUMN a TYPE bigint";
const TYPE_ONLY: &str = "ALTER TABLE w ALTER COLUMN a TYPE bigint";
const RLS_ONLY: &str = "ALTER TABLE w ENABLE ROW LEVEL SECURITY";
const REQUIRED: &str = "ALTER TABLE w ALTER COLUMN b SET NOT NULL";

#[derive(Clone, Copy)]
enum Finish {
  Commit,
  Rollback,
}

struct ActionOutcome {
  rls_enabled: bool,
  row_cnt: usize,
  schema_published: bool,
}

async fn catalog(session: &mut Session, ty: &str, rls: &str, required: &str) -> TestResult {
  let class = run(
    session,
    "SELECT relrowsecurity FROM pg_class WHERE relname='w'",
  )
  .await?;
  assert_eq!(class.row_li.len(), 1);
  assert_eq!(cell(&class, 0, 0), rls);
  let attr = run(
    session,
    "SELECT attname,format_type(atttypid,atttypmod),attnotnull FROM pg_attribute \
     WHERE attrelid='public.w'::regclass AND attnum>0 AND NOT attisdropped ORDER BY attnum",
  )
  .await?;
  assert_eq!(attr.row_li.len(), 3);
  assert_eq!(cell(&attr, 1, 0), "a");
  assert_eq!(cell(&attr, 1, 1), ty);
  assert_eq!(cell(&attr, 2, 0), "b");
  assert_eq!(cell(&attr, 2, 2), required);
  Ok(())
}

async fn check_data(session: &mut Session, inserted: bool) -> TestResult {
  let out = run(session, "SELECT a,b FROM w ORDER BY id").await?;
  assert_eq!(out.row_li.len(), if inserted { 2 } else { 1 });
  assert_eq!(cell(&out, 0, 0), "-3");
  assert_eq!(cell(&out, 0, 1), "5");
  if inserted {
    assert_eq!(cell(&out, 1, 0), "4294967297");
    assert_eq!(cell(&out, 1, 1), "7");
  }
  Ok(())
}

fn verify(first: &str, finish: Finish) -> TestResult<ActionOutcome> {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, mut writer, org, db) = new_session().await?;
    run(&mut writer, CREATE).await?;
    run(&mut writer, "CREATE INDEX w_b ON w(b)").await?;
    run(&mut writer, SEED).await?;
    let auth = PgOrgAuth::new(Rc::clone(&engine), Some("acme"));
    let identity = login(&auth, "acme", "alice", "acme_db").await?;
    let mut reader = EmbedSqlSession::new(Rc::clone(&engine), identity);
    catalog(&mut reader, "integer", "f", "f").await?;
    let base = dir_meta(&engine, org, db, "w").ok_or("missing w")?;
    let obj = obj_key(
      org.get(),
      db.get(),
      base.schema_id.get(),
      base.table_id.get(),
    );
    let ver = schema_ver_key(org.get(), db.get());
    let (start, end) = row_range(base.phys_table_id).to_kv_bounds();
    let range = KeyRange::forward(start, end, 3);
    let kv = engine.kv_backend();
    let descriptor = kv
      .get_versioned(&obj, None, None)
      .await?
      .ok_or("missing w")?;
    let schema = kv
      .get_versioned(&ver, None, None)
      .await?
      .ok_or("missing schema")?;
    let before = kv.scan(&range, None, None).await?;
    assert_eq!(before.len(), 1);
    let unchanged = async || -> TestResult {
      assert_eq!(dir_meta(&engine, org, db, "w").as_ref(), Some(&base));
      assert_eq!(
        kv.get_versioned(&obj, None, None).await?.as_ref(),
        Some(&descriptor)
      );
      assert_eq!(
        kv.get_versioned(&ver, None, None).await?.as_ref(),
        Some(&schema)
      );
      assert_eq!(kv.scan(&range, None, None).await?, before);
      Ok(())
    };

    run(&mut writer, "BEGIN").await?;
    run(&mut writer, first).await?;
    unchanged().await?;
    if first == TYPE_ONLY {
      catalog(&mut writer, "bigint", "f", "f").await?;
      run(&mut writer, RLS_ONLY).await?;
      unchanged().await?;
    }
    catalog(&mut writer, "bigint", "t", "f").await?;
    catalog(&mut reader, "integer", "f", "f").await?;
    run(&mut writer, REQUIRED).await?;
    run(&mut writer, "INSERT INTO w VALUES (2,4294967297,7)").await?;
    catalog(&mut writer, "bigint", "t", "t").await?;
    check_data(&mut writer, true).await?;
    catalog(&mut reader, "integer", "f", "f").await?;
    unchanged().await?;
    match finish {
      Finish::Rollback => {
        run(&mut writer, "ROLLBACK").await?;
        unchanged().await?;
        catalog(&mut writer, "integer", "f", "f").await?;
        catalog(&mut reader, "integer", "f", "f").await?;
        check_data(&mut reader, false).await?;
        let meta = dir_meta(&engine, org, db, "w").ok_or("missing w")?;
        let row_cnt = kv.scan(&range, None, None).await?.len();
        Ok(ActionOutcome {
          rls_enabled: meta.rls,
          row_cnt,
          schema_published: false,
        })
      }
      Finish::Commit => {
        run(&mut writer, "COMMIT").await?;
        catalog(&mut reader, "bigint", "t", "t").await?;
        check_data(&mut reader, true).await?;
        let meta = dir_meta(&engine, org, db, "w").ok_or("lost w")?;
        assert!(meta.rls);
        let published = kv.get_versioned(&obj, None, None).await?.ok_or("lost w")?;
        assert_ne!(published.version, descriptor.version);
        let updated = kv.scan(&range, None, None).await?;
        let row_cnt = updated.len();
        assert_eq!(row_cnt, 2);
        for row in updated {
          let stored = kv
            .get_versioned(&row.key, None, None)
            .await?
            .ok_or("lost row")?;
          assert_eq!(stored.version, published.version);
        }
        Ok(ActionOutcome {
          rls_enabled: meta.rls,
          row_cnt,
          schema_published: published.version != descriptor.version,
        })
      }
    }
  }))
}

#[test]
fn st1_24_type_then_rls_commit() -> TestResult {
  let out = verify(TYPE_FIRST, Finish::Commit)?;
  assert!(out.rls_enabled && out.schema_published);
  assert_eq!(out.row_cnt, 2);
  Ok(())
}

#[test]
fn st1_24_type_then_rls_rollback() -> TestResult {
  let out = verify(TYPE_FIRST, Finish::Rollback)?;
  assert!(!out.rls_enabled && !out.schema_published);
  assert_eq!(out.row_cnt, 1);
  Ok(())
}

#[test]
fn st1_24_rls_then_type_commit() -> TestResult {
  let out = verify(RLS_FIRST, Finish::Commit)?;
  assert!(out.rls_enabled && out.schema_published);
  assert_eq!(out.row_cnt, 2);
  Ok(())
}

#[test]
fn st1_24_rls_then_type_rollback() -> TestResult {
  let out = verify(RLS_FIRST, Finish::Rollback)?;
  assert!(!out.rls_enabled && !out.schema_published);
  assert_eq!(out.row_cnt, 1);
  Ok(())
}

#[test]
fn st1_24_separate_rls_after_type_commit() -> TestResult {
  let out = verify(TYPE_ONLY, Finish::Commit)?;
  assert!(out.rls_enabled && out.schema_published);
  assert_eq!(out.row_cnt, 2);
  Ok(())
}

#[test]
fn st1_24_separate_rls_after_type_rollback() -> TestResult {
  let out = verify(TYPE_ONLY, Finish::Rollback)?;
  assert!(!out.rls_enabled && !out.schema_published);
  assert_eq!(out.row_cnt, 1);
  Ok(())
}

#[test]
fn st1_24_single_add_keeps_online_backfill() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_, mut session, ..) = new_session().await?;
    for sql in [
      CREATE,
      SEED,
      "INSERT INTO w VALUES (2,9,7)",
      "CREATE SEQUENCE w_seq START 1",
      "ALTER TABLE w ADD COLUMN n bigint DEFAULT nextval('w_seq')",
      "INSERT INTO w(id,a,b) VALUES (3,11,13)",
    ] {
      run(&mut session, sql).await?;
    }
    let out = run(&mut session, "SELECT a,n FROM w ORDER BY id").await?;
    assert_eq!(out.row_li.len(), 3);
    for (row, (a, n)) in [("-3", "1"), ("9", "2"), ("11", "3")]
      .into_iter()
      .enumerate()
    {
      assert_eq!(cell(&out, row, 0), a);
      assert_eq!(cell(&out, row, 1), n);
    }
    Ok(())
  }))
}

#[test]
fn st1_24_multi_add_keeps_metadata_only_default() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, mut session, org, db) = new_session().await?;
    run(&mut session, CREATE).await?;
    run(&mut session, SEED).await?;
    let base = dir_meta(&engine, org, db, "w").ok_or("missing w")?;
    let (start, end) = row_range(base.phys_table_id).to_kv_bounds();
    let range = KeyRange::forward(start, end, 2);
    let kv = engine.kv_backend();
    let before = kv.scan(&range, None, None).await?;
    assert_eq!(before.len(), 1);
    run(
      &mut session,
      "ALTER TABLE w ADD COLUMN c integer DEFAULT 17, ADD COLUMN d bigint DEFAULT 23",
    )
    .await?;
    assert_eq!(kv.scan(&range, None, None).await?, before);
    run(&mut session, "INSERT INTO w(id,a,b) VALUES (2,9,7)").await?;
    let out = run(&mut session, "SELECT a,c,d FROM w ORDER BY id").await?;
    assert_eq!(out.row_li.len(), 2);
    for (row, a) in ["-3", "9"].into_iter().enumerate() {
      assert_eq!(cell(&out, row, 0), a);
      assert_eq!(cell(&out, row, 1), "17");
      assert_eq!(cell(&out, row, 2), "23");
    }
    Ok(())
  }))
}
