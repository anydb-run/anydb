//! SQLancer oracle regressions: correlated subqueries in aggregate arguments
//! and `IN (subquery)` numeric coercion.

use std::{error, rc::Rc};

use anydb::{AnyDbConfig, EmbedSqlSession, EngineCtx};
use anydb_base::TimeoutCeiling;
use anydb_diff_tier1::{execute, text_row_li, value};
use anydb_pg_spi::{AuthLookup, SessionAuth};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

async fn new_session() -> Result<EmbedSqlSession, Box<dyn error::Error>> {
  let engine = Rc::new(EngineCtx::new_mock(&AnyDbConfig::default())?);
  let (tenant, database, role) = engine
    .seed(
      "sqlancer",
      "sqlancer_db",
      "alice",
      TimeoutCeiling::default(),
    )
    .await?;
  Ok(EmbedSqlSession::new(
    engine,
    SessionAuth::new(&AuthLookup::new(tenant, database, role)),
  ))
}

async fn run(
  session: &mut EmbedSqlSession,
  sql: &str,
) -> Result<Vec<Vec<String>>, Box<dyn error::Error>> {
  let out = value(execute(session, sql).await)?;
  Ok(text_row_li(&out))
}

async fn exec_ok(session: &mut EmbedSqlSession, sql: &str) -> TestResult {
  value(execute(session, sql).await)?;
  Ok(())
}

async fn fixture(session: &mut EmbedSqlSession) -> TestResult {
  for sql in [
    "CREATE TABLE agg_t (id int4, v int4)",
    "CREATE TABLE agg_u (id int4)",
    "INSERT INTO agg_t VALUES (1, 10), (2, 20), (3, 30), (4, NULL)",
    "INSERT INTO agg_u VALUES (1), (3)",
  ] {
    exec_ok(session, sql).await?;
  }
  Ok(())
}

#[test]
fn aggregate_argument_correlated_subqueries() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut session = new_session().await?;
    fixture(&mut session).await?;

    // The aggregate argument contains a correlated EXISTS. It must be
    // evaluated once per input row instead of reading an empty shared slot.
    assert_eq!(
      run(
        &mut session,
        "SELECT SUM(CAST(EXISTS (SELECT 1 FROM agg_u u WHERE u.id = t.id) AS int4)) \
         FROM agg_t t",
      )
      .await?,
      vec![vec![String::from("2")]]
    );
    assert_eq!(
      run(
        &mut session,
        "SELECT SUM(CAST((t.id IN (SELECT u.id FROM agg_u u WHERE u.id IS NOT NULL)) AS int4)) \
         FROM agg_t t",
      )
      .await?,
      vec![vec![String::from("2")]]
    );
    assert_eq!(
      run(
        &mut session,
        "SELECT SUM(CAST((SELECT max(u.id) FROM agg_u u) AS int4)) FROM agg_t t",
      )
      .await?,
      vec![vec![String::from("12")]]
    );
    assert_eq!(
      run(
        &mut session,
        "SELECT t.id, SUM(CAST(EXISTS (SELECT 1 FROM agg_u u WHERE u.id = t.id) AS int4)) \
         FROM agg_t t GROUP BY t.id ORDER BY t.id",
      )
      .await?,
      vec![
        vec![String::from("1"), String::from("1")],
        vec![String::from("2"), String::from("0")],
        vec![String::from("3"), String::from("1")],
        vec![String::from("4"), String::from("0")],
      ]
    );
    Ok(())
  })
}

#[test]
fn tlp_aggregate_partitions_recombine() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut session = new_session().await?;
    fixture(&mut session).await?;

    assert_eq!(
      run(&mut session, "SELECT SUM(v) FROM agg_t").await?,
      vec![vec![String::from("60")]]
    );
    assert_eq!(
      run(
        &mut session,
        "SELECT SUM(agg0) FROM (\
           SELECT SUM(v) AS agg0 FROM agg_t WHERE id > 1 \
           UNION ALL \
           SELECT SUM(v) AS agg0 FROM agg_t WHERE NOT (id > 1) \
           UNION ALL \
           SELECT SUM(v) AS agg0 FROM agg_t WHERE (id > 1) IS NULL\
         ) AS parts",
      )
      .await?,
      vec![vec![String::from("60")]]
    );
    Ok(())
  })
}

#[test]
fn in_subquery_numeric_coercion() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut session = new_session().await?;
    fixture(&mut session).await?;

    for (sql, expected) in [
      ("SELECT 2.0 IN (SELECT 1)", "f"),
      ("SELECT 2.0 IN (SELECT 2)", "t"),
      ("SELECT (SELECT 2.0) IN (SELECT 2)", "t"),
      ("SELECT 2::int8 IN (SELECT 2::int4)", "t"),
      ("SELECT 3::int8 IN (SELECT 2::int4)", "f"),
      (
        "SELECT t.id::numeric IN (SELECT u.id FROM agg_u u) FROM agg_t t WHERE t.id = 3",
        "t",
      ),
      (
        "SELECT t.id IN (SELECT u.id::int8 FROM agg_u u) FROM agg_t t WHERE t.id = 2",
        "f",
      ),
    ] {
      assert_eq!(
        run(&mut session, sql).await?,
        vec![vec![String::from(expected)]],
        "{sql}"
      );
    }
    Ok(())
  })
}
