//! Stage 5 SQL compute seal: splitter pushdown, DAG statistics, composite
//! primary keys and trigger/savepoint cooperation through the executor bridge.

use std::{error, rc::Rc};

use anydb::{AnyDbConfig, EmbedSqlSession, EngineCtx, auth::auth_lookup};
use anydb_base::{TimeoutBudget, TimeoutCeiling};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use hio::MockRuntime;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn error::Error>>;
/// One decoded result row: one optional encoded cell per column.
type EncodedRow = Vec<Option<Vec<u8>>>;

fn diag(error: Box<anydb_pg_err::PgDiag>) -> Box<dyn error::Error> {
  format!("{} ({})", error.message, error.sqlstate).into()
}

async fn new_session() -> Result<EmbedSqlSession, Box<dyn error::Error>> {
  let engine = Rc::new(EngineCtx::new_mock(&AnyDbConfig::default())?);
  let (tenant, database, role) = engine
    .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
    .await?;
  let lookup = auth_lookup(tenant, database, role);
  Ok(EmbedSqlSession::new(engine, lookup.identity))
}

async fn run_row_li(
  session: &mut EmbedSqlSession,
  sql: &str,
) -> Result<Vec<EncodedRow>, Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let out = session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(diag)?;
  let Some(last) = out.into_iter().last() else {
    return Ok(Vec::new());
  };
  match last {
    ExecOutput::RowSet(batch) => Ok(
      batch
        .row_li
        .iter()
        .map(|row| row.iter().map(|cell| cell.map(<[u8]>::to_vec)).collect())
        .collect(),
    ),
    ExecOutput::Command { .. } | ExecOutput::CopyIn { .. } | ExecOutput::CopyOut { .. } => {
      Ok(Vec::new())
    }
  }
}

async fn exec_ok(session: &mut EmbedSqlSession, sql: &str) -> Result<(), Box<dyn error::Error>> {
  let abort = AbortSource::new();
  session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(diag)?;
  Ok(())
}

fn text_li(row_li: &[EncodedRow]) -> Vec<String> {
  row_li
    .iter()
    .filter_map(|row| row.first().and_then(|cell| cell.as_deref()))
    .map(|raw| String::from_utf8_lossy(raw).into_owned())
    .collect()
}

#[test]
fn explain_tikv_renders_splitter_pushdown_and_analyze_statistics() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut session = new_session().await?;
    exec_ok(
      &mut session,
      "CREATE TABLE metrics (id int8 PRIMARY KEY, name text, score int4)",
    )
    .await?;
    exec_ok(
      &mut session,
      "INSERT INTO metrics VALUES (1, 'a', 10), (2, 'b', 20), (3, 'c', 30)",
    )
    .await?;
    assert_eq!(
      run_row_li(&mut session, "SELECT pg_typeof(1)").await?,
      vec![vec![Some(b"integer".to_vec())]]
    );
    assert_eq!(
      run_row_li(&mut session, "SELECT pg_typeof(NULL::text)").await?,
      vec![vec![Some(b"text".to_vec())]]
    );

    let tikv_li = text_li(
      &run_row_li(
        &mut session,
        "EXPLAIN (TIKV) SELECT id, score FROM metrics WHERE score >= 20",
      )
      .await?,
    );
    assert!(
      tikv_li.iter().any(|line| line.contains("TableScan")),
      "planned DAG must expose its scan: {tikv_li:?}"
    );
    assert!(
      tikv_li.iter().any(|line| line.contains("Selection")),
      "planned DAG must expose the pushed predicate: {tikv_li:?}"
    );

    let analyze_li = text_li(
      &run_row_li(
        &mut session,
        "EXPLAIN (ANALYZE, TIKV) SELECT id FROM metrics WHERE score >= 20 ORDER BY id",
      )
      .await?,
    );
    assert!(
      analyze_li
        .iter()
        .any(|line| line.contains("Execution Time") || line.contains("actual")),
      "analyzed DAG must render runtime timing: {analyze_li:?}"
    );
    assert!(
      analyze_li.iter().any(|line| line.contains("TableScan")),
      "analyzed DAG must keep the coprocessor plan: {analyze_li:?}"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn composite_primary_key_crud_and_upsert() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut session = new_session().await?;
    exec_ok(
      &mut session,
      "CREATE TABLE comp (a int4, b int4, v text, PRIMARY KEY (a, b))",
    )
    .await?;
    exec_ok(
      &mut session,
      "INSERT INTO comp VALUES (1, 1, 'x'), (1, 2, 'y'), (2, 1, 'z')",
    )
    .await?;
    exec_ok(
      &mut session,
      "UPDATE comp SET v = 'u' WHERE a = 1 AND b = 2",
    )
    .await?;
    assert_eq!(
      run_row_li(&mut session, "SELECT v FROM comp WHERE a = 1 AND b = 2").await?,
      vec![vec![Some(b"u".to_vec())]]
    );
    exec_ok(
      &mut session,
      "INSERT INTO comp VALUES (1, 2, 'w') ON CONFLICT (a, b) DO UPDATE SET v = EXCLUDED.v",
    )
    .await?;
    assert_eq!(
      run_row_li(&mut session, "SELECT a, b, v FROM comp ORDER BY a, b").await?,
      vec![
        vec![
          Some(b"1".to_vec()),
          Some(b"1".to_vec()),
          Some(b"x".to_vec())
        ],
        vec![
          Some(b"1".to_vec()),
          Some(b"2".to_vec()),
          Some(b"w".to_vec())
        ],
        vec![
          Some(b"2".to_vec()),
          Some(b"1".to_vec()),
          Some(b"z".to_vec())
        ],
      ]
    );
    exec_ok(&mut session, "DELETE FROM comp WHERE a = 1 AND b = 1").await?;
    assert_eq!(
      run_row_li(&mut session, "SELECT count(*) FROM comp").await?,
      vec![vec![Some(b"2".to_vec())]]
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn row_trigger_and_routine_savepoint_share_one_transaction() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut session = new_session().await?;
    exec_ok(
      &mut session,
      "CREATE TABLE items (id int8 PRIMARY KEY, tag text)",
    )
    .await?;
    exec_ok(
      &mut session,
      "CREATE TABLE item_audit (id int8, tag text)",
    )
    .await?;
    exec_ok(
      &mut session,
      "CREATE FUNCTION item_row_trg() RETURNS trigger LANGUAGE plpgsql AS $$ \
       BEGIN NEW.tag = 'tagged'; RETURN NEW; END $$",
    )
    .await?;
    exec_ok(
      &mut session,
      "CREATE FUNCTION item_stmt_trg() RETURNS trigger LANGUAGE plpgsql AS $$ \
       BEGIN INSERT INTO item_audit SELECT id, tag FROM new_rows; RETURN NULL; END $$",
    )
    .await?;
    exec_ok(
      &mut session,
      "CREATE TRIGGER item_before BEFORE INSERT ON items FOR EACH ROW EXECUTE FUNCTION item_row_trg()",
    )
    .await?;
    exec_ok(
      &mut session,
      "CREATE TRIGGER item_after AFTER INSERT ON items REFERENCING NEW TABLE AS new_rows \
       FOR EACH STATEMENT EXECUTE FUNCTION item_stmt_trg()",
    )
    .await?;
    exec_ok(&mut session, "INSERT INTO items VALUES (1, 'raw')").await?;
    assert_eq!(
      run_row_li(&mut session, "SELECT id, tag FROM items ORDER BY id").await?,
      vec![vec![Some(b"1".to_vec()), Some(b"tagged".to_vec())]]
    );
    assert_eq!(
      run_row_li(&mut session, "SELECT id, tag FROM item_audit ORDER BY id").await?,
      vec![vec![Some(b"1".to_vec()), Some(b"tagged".to_vec())]]
    );

    // A routine savepoint rolls its inner block back without touching the
    // outer statement, and the same session keeps firing row triggers.
    exec_ok(&mut session, "CREATE TABLE pl_log (v int8)").await?;
    exec_ok(
      &mut session,
      "CREATE FUNCTION savepoint_demo() RETURNS int LANGUAGE plpgsql AS $$ \
       BEGIN \
         INSERT INTO pl_log VALUES (10); \
         BEGIN \
           INSERT INTO pl_log VALUES (20); \
           RAISE EXCEPTION 'rollback inner'; \
         EXCEPTION WHEN OTHERS THEN \
           INSERT INTO pl_log VALUES (30); \
         END; \
         RETURN 1; \
       END $$",
    )
    .await?;
    let _ = run_row_li(&mut session, "SELECT savepoint_demo()").await?;
    assert_eq!(
      run_row_li(&mut session, "SELECT v FROM pl_log ORDER BY v").await?,
      vec![
        vec![Some(b"10".to_vec())],
        vec![Some(b"30".to_vec())],
      ]
    );
    exec_ok(&mut session, "INSERT INTO items VALUES (2, 'plain')").await?;
    assert_eq!(
      run_row_li(&mut session, "SELECT tag FROM items WHERE id = 2").await?,
      vec![vec![Some(b"tagged".to_vec())]]
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
