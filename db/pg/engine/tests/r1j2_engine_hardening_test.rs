//! Regression coverage for the `r1j2` engine hardening pass.
//!
//! The suite pins parent-side foreign-key enforcement, strict `ALTER TABLE`
//! diagnostics, `SET NOT NULL` backfill checks, PL timeout propagation and
//! paged DML reads that no longer rely on a `u32::MAX` scan limit.

mod support;
use std::{
  error,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{DatabaseId, TenantId, TimeoutBudget};
use anydb_kv_mock::MockTiKvClient;
use anydb_pg_engine::{EmbedSqlSession, EngineCtx, QueryOutcome, auth::auth_lookup, own_output};
use anydb_pg_err::PgDiag;
use anydb_pg_proto::SqlSessionSpi;
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn error::Error>>;

async fn new_session() -> Result<
  (
    Rc<EngineCtx<MockTiKvClient>>,
    EmbedSqlSession<MockTiKvClient>,
    TenantId,
    DatabaseId,
  ),
  Box<dyn error::Error>,
> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
  let (tenant, database, role) = engine
    .seed("acme", "acme_db", "alice", Default::default())
    .await?;
  let tenant_id = tenant.tenant_id;
  let db_id = database.db_id;
  let auth = auth_lookup(tenant, database, role).identity.clone();
  let session = EmbedSqlSession::new(Rc::clone(&engine), auth);
  Ok((engine, session, tenant_id, db_id))
}

async fn run(
  session: &mut EmbedSqlSession<MockTiKvClient>,
  sql_text: &str,
) -> Result<QueryOutcome, Box<dyn error::Error>> {
  run_budget(session, sql_text, TimeoutBudget::empty()).await
}

async fn run_budget(
  session: &mut EmbedSqlSession<MockTiKvClient>,
  sql_text: &str,
  budget: TimeoutBudget,
) -> Result<QueryOutcome, Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let out = session
    .execute_simple(sql_text, budget, &abort.token())
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
  Ok(
    out
      .into_iter()
      .next()
      .map_or_else(QueryOutcome::default, own_output),
  )
}

async fn run_err(
  session: &mut EmbedSqlSession<MockTiKvClient>,
  sql_text: &str,
) -> Result<Box<PgDiag>, String> {
  let abort = AbortSource::new();
  match session
    .execute_simple(sql_text, TimeoutBudget::empty(), &abort.token())
    .await
  {
    Ok(_) => Err(format!("expected query to fail: {sql_text}")),
    Err(diag) => Ok(diag),
  }
}

fn cell(out: &QueryOutcome, row: usize, col: usize) -> String {
  out.row_li[row][col].as_ref().map_or_else(
    || String::from("NULL"),
    |bytes| String::from_utf8_lossy(bytes).into_owned(),
  )
}

async fn scalar(
  session: &mut EmbedSqlSession<MockTiKvClient>,
  query: &str,
) -> Result<String, Box<dyn error::Error>> {
  let out = run(session, query).await?;
  Ok(cell(&out, 0, 0))
}

#[test]
fn parent_delete_and_update_reject_referencing_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session, _tenant, _db) = new_session().await?;
    for sql_text in [
      "CREATE TABLE fk_parent (id int8 PRIMARY KEY, code text)",
      "CREATE TABLE fk_child (id int8 PRIMARY KEY, pid int8 REFERENCES fk_parent(id))",
      "INSERT INTO fk_parent VALUES (1, 'a'), (2, 'b')",
      "INSERT INTO fk_child VALUES (1, 1), (2, 2)",
    ] {
      run(&mut session, sql_text).await?;
    }

    let delete = run_err(&mut session, "DELETE FROM fk_parent WHERE id = 1").await?;
    assert_eq!(delete.sqlstate, "23503");
    let update = run_err(&mut session, "UPDATE fk_parent SET id = 10 WHERE id = 1").await?;
    assert_eq!(update.sqlstate, "23503");
    let orphan = run_err(&mut session, "INSERT INTO fk_child VALUES (3, 99)").await?;
    assert_eq!(orphan.sqlstate, "23503");

    // An unkeyed update stays writable; only the referenced key is restricted.
    run(&mut session, "UPDATE fk_parent SET code = 'A' WHERE id = 1").await?;
    run(&mut session, "DELETE FROM fk_child WHERE pid = 1").await?;
    run(&mut session, "DELETE FROM fk_parent WHERE id = 1").await?;
    assert_eq!(
      scalar(&mut session, "SELECT count(*) FROM fk_parent").await?,
      "1"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn alter_table_missing_objects_and_unknown_clauses_fail() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session, _tenant, _db) = new_session().await?;
    run(
      &mut session,
      "CREATE TABLE strict_alter (id int8 PRIMARY KEY, v int8)",
    )
    .await?;

    assert_eq!(
      run_err(
        &mut session,
        "ALTER TABLE strict_alter ALTER COLUMN absent SET NOT NULL"
      )
      .await?
      .sqlstate,
      "42703"
    );
    assert_eq!(
      run_err(&mut session, "ALTER TABLE strict_alter DROP COLUMN absent")
        .await?
        .sqlstate,
      "42703"
    );
    assert_eq!(
      run_err(
        &mut session,
        "ALTER TABLE strict_alter DROP CONSTRAINT absent"
      )
      .await?
      .sqlstate,
      "42704"
    );
    assert_eq!(
      run_err(
        &mut session,
        "ALTER TABLE strict_alter ENABLE TRIGGER absent"
      )
      .await?
      .sqlstate,
      "0A000"
    );
    assert_eq!(
      run_err(
        &mut session,
        "CREATE STATISTICS st ON id, v FROM strict_alter"
      )
      .await?
      .sqlstate,
      "0A000"
    );
    assert_eq!(
      run_err(
        &mut session,
        "ALTER TENANT acme SET (statement_timeout = '1s')"
      )
      .await?
      .sqlstate,
      "0A000"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn set_not_null_checks_existing_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session, _tenant, _db) = new_session().await?;
    for sql_text in [
      "CREATE TABLE nn_probe (id int8 PRIMARY KEY, v int8)",
      "INSERT INTO nn_probe VALUES (1, NULL)",
    ] {
      run(&mut session, sql_text).await?;
    }
    assert_eq!(
      run_err(
        &mut session,
        "ALTER TABLE nn_probe ALTER COLUMN v SET NOT NULL"
      )
      .await?
      .sqlstate,
      "23502"
    );
    run(&mut session, "UPDATE nn_probe SET v = 0 WHERE id = 1").await?;
    run(
      &mut session,
      "ALTER TABLE nn_probe ALTER COLUMN v SET NOT NULL",
    )
    .await?;
    assert_eq!(
      run_err(&mut session, "INSERT INTO nn_probe VALUES (2, NULL)")
        .await?
        .sqlstate,
      "23502"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn alter_column_type_validates_stored_values() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session, _tenant, _db) = new_session().await?;
    for sql_text in [
      "CREATE TABLE type_probe (id int8 PRIMARY KEY, v text)",
      "INSERT INTO type_probe VALUES (1, 'abc')",
    ] {
      run(&mut session, sql_text).await?;
    }
    let err = run_err(
      &mut session,
      "ALTER TABLE type_probe ALTER COLUMN v TYPE int8",
    )
    .await?;
    assert!(
      matches!(err.sqlstate, "22P02" | "42804" | "22023"),
      "unexpected sqlstate {}",
      err.sqlstate
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn pl_timeout_is_not_swallowed_by_when_others() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session, _tenant, _db) = new_session().await?;
    run(
      &mut session,
      "CREATE FUNCTION pl_spin() RETURNS int LANGUAGE plpgsql AS $$ \
       BEGIN \
         LOOP PERFORM 1; END LOOP; \
       EXCEPTION WHEN OTHERS THEN RETURN 42; \
       END $$",
    )
    .await?;
    let budget = TimeoutBudget::new(
      Some(Instant::now() + Duration::from_millis(150)),
      None,
      None,
    );
    let err = run_budget(&mut session, "SELECT pl_spin()", budget)
      .await
      .expect_err("the loop must be cancelled");
    let text = format!("{err}");
    assert!(text.contains("57014"), "unexpected diagnostic: {text}");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn paged_dml_reads_cover_more_than_one_page() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session, _tenant, _db) = new_session().await?;
    run(
      &mut session,
      "CREATE TABLE paged_dml (id int8 PRIMARY KEY, v int8)",
    )
    .await?;
    run(
      &mut session,
      "INSERT INTO paged_dml SELECT g, g FROM generate_series(1, 2100) AS g",
    )
    .await?;
    assert_eq!(
      scalar(&mut session, "SELECT count(*) FROM paged_dml").await?,
      "2100"
    );
    run(&mut session, "UPDATE paged_dml SET v = v + 1").await?;
    assert_eq!(
      scalar(&mut session, "SELECT min(v) FROM paged_dml").await?,
      "2"
    );
    // A primary-key range wider than one page must not truncate the target.
    run(&mut session, "DELETE FROM paged_dml WHERE id <= 1500").await?;
    assert_eq!(
      scalar(&mut session, "SELECT count(*) FROM paged_dml").await?,
      "600"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
