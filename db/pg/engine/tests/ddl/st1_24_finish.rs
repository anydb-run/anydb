//! Autocommit routine exits and implicit batch rollback must retire private DDL state.

use std::{error, rc::Rc};

use anydb_base::TimeoutBudget;
use anydb_catalog::obj_key;
use anydb_pg_engine::{EmbedSqlSession, PgOrgAuth};
use anydb_pg_proto::SqlSessionSpi;
use anydb_spi_kv::KvStore;
use hio::MockRuntime;
use hio_sync::AbortSource;

use crate::{
  auth::login,
  ddl::new_session,
  ddl_error::run_err,
  ddl_query::{cell, run},
  dir_meta,
};

type TestResult = Result<(), Box<dyn error::Error>>;
const CREATE: &str = "CREATE TABLE w(id bigint PRIMARY KEY, a integer, b integer)";
const SEED: &str = "INSERT INTO w VALUES (1,-3,5)";
const ALTER: &str = "ALTER TABLE w ALTER COLUMN a TYPE bigint";
const READ: &str = "SELECT a,b FROM w ORDER BY id";
const TYPE_QUERY: &str = "SELECT format_type(atttypid,atttypmod) FROM pg_attribute \
  WHERE attrelid='public.w'::regclass AND attname='a'";

struct CallUnlockSummary {
  lock_tag: String,
  col_type: String,
  row_cnt: usize,
  col_a: String,
  col_b: String,
}

#[test]
fn st1_24_standalone_call_unlocks_before_return() -> TestResult {
  let summary = check_call(false)?;
  assert_eq!(summary.lock_tag, "LOCK TABLE");
  assert_eq!(summary.col_type, "bigint");
  assert_eq!(summary.row_cnt, 1);
  assert_eq!(
    (summary.col_a.as_str(), summary.col_b.as_str()),
    ("-3", "5")
  );
  Ok(())
}

#[test]
fn st1_24_failed_call_unlocks_before_return() -> TestResult {
  let summary = check_call(true)?;
  assert_eq!(summary.lock_tag, "LOCK TABLE");
  assert_eq!(summary.col_type, "integer");
  assert_eq!(summary.row_cnt, 1);
  assert_eq!(
    (summary.col_a.as_str(), summary.col_b.as_str()),
    ("-3", "5")
  );
  Ok(())
}

fn check_call(fail: bool) -> Result<CallUnlockSummary, Box<dyn error::Error>> {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, mut caller, ..) = new_session().await?;
    let auth = PgOrgAuth::new(Rc::clone(&engine), Some("acme"));
    let login = login(&auth, "acme", "alice", "acme_db").await?;
    let mut peer = EmbedSqlSession::new(Rc::clone(&engine), login);
    caller.set_backend_pid(3311);
    peer.set_backend_pid(3312);
    for sql in [CREATE, SEED] {
      run(&mut caller, sql).await?;
    }
    let tail = if fail {
      "RAISE EXCEPTION 'abort after alter';"
    } else {
      ""
    };
    let proc =
      format!("CREATE PROCEDURE widen_w() LANGUAGE plpgsql AS $$ BEGIN {ALTER}; {tail} END; $$");
    run(&mut caller, &proc).await?;
    if fail {
      assert_eq!(
        run_err(&mut caller, "CALL widen_w()").await?.sqlstate,
        "P0001"
      );
    } else {
      run(&mut caller, "CALL widen_w()").await?;
    }
    // No statement on the original session may perform a delayed unlock.
    run(&mut peer, "BEGIN").await?;
    let lock_out = run(&mut peer, "LOCK TABLE w IN ACCESS SHARE MODE NOWAIT").await?;
    run(&mut peer, "COMMIT").await?;
    let ty = run(&mut peer, TYPE_QUERY).await?;
    let col_type = cell(&ty, 0, 0);
    assert_eq!(col_type, if fail { "integer" } else { "bigint" });
    let out = run(&mut peer, READ).await?;
    assert_eq!(out.row_li.len(), 1);
    let col_a = cell(&out, 0, 0);
    let col_b = cell(&out, 0, 1);
    assert_eq!(col_a, "-3");
    assert_eq!(col_b, "5");
    Ok(CallUnlockSummary {
      lock_tag: lock_out.tag,
      col_type,
      row_cnt: out.row_li.len(),
      col_a,
      col_b,
    })
  }))
}

#[test]
fn st1_24_sync_rollback_discards_private_descriptor() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, mut session, org, db) = new_session().await?;
    for sql in [CREATE, SEED, "CREATE TABLE other_t(k bigint PRIMARY KEY)"] {
      run(&mut session, sql).await?;
    }
    let base = dir_meta(&engine, org, db, "w").ok_or("missing w")?;
    let key = obj_key(
      org.get(),
      db.get(),
      base.schema_id.get(),
      base.table_id.get(),
    );
    let kv = engine.kv_backend();
    let before = kv
      .get_versioned(&key, None, None)
      .await?
      .ok_or("missing descriptor")?;
    let abort = AbortSource::new();
    session
      .begin_simple_batch(TimeoutBudget::empty(), &abort.token())
      .await
      .map_err(|diag| diag.message.to_string())?;
    run(&mut session, ALTER).await?;
    run(&mut session, "INSERT INTO w VALUES (2,4294967297,7)").await?;
    assert_eq!(cell(&run(&mut session, READ).await?, 1, 0), "4294967297");
    session
      .sync(false)
      .await
      .map_err(|diag| diag.message.to_string())?;

    // The storage rollback alone does not prove that the session forgot its staged layout.
    let ty = run(&mut session, TYPE_QUERY).await?;
    assert_eq!(cell(&ty, 0, 0), "integer");
    let out = run(&mut session, READ).await?;
    assert_eq!(out.row_li.len(), 1);
    assert_eq!(cell(&out, 0, 0), "-3");
    assert_eq!(cell(&out, 0, 1), "5");
    run(&mut session, "INSERT INTO other_t VALUES (1)").await?;
    assert_eq!(dir_meta(&engine, org, db, "w"), Some(base));
    assert_eq!(kv.get_versioned(&key, None, None).await?, Some(before));
    Ok(())
  }))
}
