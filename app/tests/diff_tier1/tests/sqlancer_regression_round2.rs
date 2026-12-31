//! SQLancer round-2 regressions: expression spans, range/inet casts,
//! `SIMILAR TO`, maintenance statements and planner guard rails.

mod test_support;

use std::rc::Rc;

use anydb_base::TimeoutCeiling;
use anydb_diff_tier1::{execute, fail, text_row_li, value};
use anydb_pg_engine::{AnyDbConfig, auth::try_auth_lookup};
use hio::MockRuntime;
use test_support::TestError;

type TestResult = Result<(), TestError>;

async fn new_session() -> Result<test_support::MockSession, TestError> {
  let engine = Rc::new(test_support::mock_engine(&AnyDbConfig::default())?);
  let (org, database, role) = engine
    .seed(
      "sqlancer",
      "sqlancer_db",
      "alice",
      TimeoutCeiling::default(),
    )
    .await?;
  Ok(test_support::MockSession::new(
    engine,
    try_auth_lookup(org, database, role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity
      .clone(),
  ))
}

async fn run(
  session: &mut test_support::MockSession,
  sql: &str,
) -> Result<Vec<Vec<String>>, TestError> {
  let out = value(execute(session, sql).await)?;
  Ok(text_row_li(&out))
}

async fn exec_ok(session: &mut test_support::MockSession, sql: &str) -> TestResult {
  value(execute(session, sql).await)?;
  Ok(())
}

#[test]
fn similar_to_uses_sql_wildcards() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(Box::pin(async {
    let mut session = new_session().await?;
    for (sql, expected) in [
      ("SELECT 'abc' SIMILAR TO 'a%'", "t"),
      ("SELECT 'abc' SIMILAR TO '_b_'", "t"),
      ("SELECT 'abc' SIMILAR TO 'a.c'", "f"),
      ("SELECT 'b' SIMILAR TO 'a|b'", "t"),
      ("SELECT 'abc' NOT SIMILAR TO 'a%'", "f"),
    ] {
      assert_eq!(
        run(&mut session, sql).await?,
        vec![vec![String::from(expected)]],
        "{sql}"
      );
    }
    Ok::<(), TestError>(())
  }))
}

#[test]
fn inet_accepts_bare_addresses() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(Box::pin(async {
    let mut session = new_session().await?;
    assert_eq!(
      run(&mut session, "SELECT '1.2.3.4'::inet").await?,
      vec![vec![String::from("1.2.3.4")]]
    );
    assert_eq!(
      run(&mut session, "SELECT '10.0.0.1/24'::inet").await?,
      vec![vec![String::from("10.0.0.1/24")]]
    );
    Ok::<(), TestError>(())
  }))
}

#[test]
fn check_constraint_keeps_parenthesized_cast() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(Box::pin(async {
    let mut session = new_session().await?;
    exec_ok(
      &mut session,
      "CREATE TABLE paren_check (c0 int8, CHECK ((- (paren_check.c0))::boolean))",
    )
    .await?;
    exec_ok(&mut session, "INSERT INTO paren_check VALUES (5)").await?;
    assert_eq!(
      run(&mut session, "SELECT c0 FROM paren_check").await?,
      vec![vec![String::from("5")]]
    );
    Ok::<(), TestError>(())
  }))
}

#[test]
fn exclude_constraint_accepts_storage_before_where() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(Box::pin(async {
    let mut session = new_session().await?;
    let create_out = value(
      execute(
        &mut session,
        "CREATE TABLE excluded (c0 boolean, \
         EXCLUDE (c0 text_ops WITH =) WITH (fillfactor=75) WHERE (excluded.c0))",
      )
      .await,
    )?;
    assert_eq!(create_out.tag, "CREATE TABLE");
    let insert_out = value(execute(&mut session, "INSERT INTO excluded VALUES (true)").await)?;
    assert_eq!(insert_out.tag, "INSERT 0 1");
    assert_eq!(
      run(&mut session, "SELECT c0 FROM excluded").await?,
      vec![vec![String::from("t")]]
    );
    Ok::<(), TestError>(())
  }))
}

#[test]
fn enormous_limit_does_not_overflow_the_heap() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(Box::pin(async {
    let mut session = new_session().await?;
    assert_eq!(
      run(&mut session, "SELECT 1 LIMIT 9223372036854775807").await?,
      vec![vec![String::from("1")]]
    );
    Ok::<(), TestError>(())
  }))
}

#[test]
fn bit_literals_shift_as_exact_integers() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(Box::pin(async {
    let mut session = new_session().await?;
    for (sql, expected) in [
      ("SELECT B'101' << B'110'", "320"),
      ("SELECT B'101' & B'011'", "1"),
      ("SELECT B'101' >> B'11111111'", "0"),
    ] {
      assert_eq!(
        run(&mut session, sql).await?,
        vec![vec![String::from(expected)]],
        "{sql}"
      );
    }
    Ok::<(), TestError>(())
  }))
}

#[test]
fn range_literals_round_trip_as_text() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(Box::pin(async {
    let mut session = new_session().await?;
    assert_eq!(
      run(&mut session, "SELECT '[1,2]'::int4range").await?,
      vec![vec![String::from("[1,2]")]]
    );
    assert_eq!(
      run(&mut session, "SELECT CAST('[1,2]'::int4range AS varchar)").await?,
      vec![vec![String::from("[1,2]")]]
    );
    Ok::<(), TestError>(())
  }))
}

#[test]
fn to_char_applies_numeric_and_temporal_templates() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(Box::pin(async {
    let mut session = new_session().await?;
    for (sql, expected) in [
      ("SELECT to_char(42, '999')", "  42"),
      ("SELECT to_char(42, 'FM999')", "42"),
      ("SELECT to_char(1234.5, '9999.99')", " 1234.50"),
      (
        "SELECT to_char(timestamp '2024-01-02 03:04:05', 'YYYY-MM-DD HH24:MI:SS')",
        "2024-01-02 03:04:05",
      ),
      (
        "SELECT to_char(date '2024-01-02', 'YYYY/MM/DD')",
        "2024/01/02",
      ),
    ] {
      assert_eq!(
        run(&mut session, sql).await?,
        vec![vec![String::from(expected)]],
        "{sql}"
      );
    }
    Ok::<(), TestError>(())
  }))
}

#[test]
fn money_casts_and_columns_round_trip() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(Box::pin(async {
    let mut session = new_session().await?;
    assert_eq!(
      run(&mut session, "SELECT CAST('12.5' AS money)::text").await?,
      vec![vec![String::from("12.5")]]
    );
    assert_eq!(
      run(&mut session, "SELECT CAST(1.5 AS money)::numeric").await?,
      vec![vec![String::from("1.5")]]
    );
    exec_ok(&mut session, "CREATE TABLE money_t (c0 money)").await?;
    exec_ok(
      &mut session,
      "INSERT INTO money_t VALUES (CAST(1.5 AS money))",
    )
    .await?;
    assert_eq!(
      run(&mut session, "SELECT c0::numeric FROM money_t").await?,
      vec![vec![String::from("1.5")]]
    );
    Ok::<(), TestError>(())
  }))
}

#[test]
fn check_constraint_sees_system_functions() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(Box::pin(async {
    let mut session = new_session().await?;
    let create_out = value(
      execute(
        &mut session,
        "CREATE TABLE sys_check (c0 int8, \
         CHECK (current_database() = 'sqlancer_db'))",
      )
      .await,
    )?;
    assert_eq!(create_out.tag, "CREATE TABLE");
    let insert_out = value(execute(&mut session, "INSERT INTO sys_check VALUES (1)").await)?;
    assert_eq!(insert_out.tag, "INSERT 0 1");
    assert_eq!(
      run(&mut session, "SELECT c0, current_database() FROM sys_check").await?,
      vec![vec![String::from("1"), String::from("sqlancer_db")]]
    );
    Ok::<(), TestError>(())
  }))
}

#[test]
fn maintenance_statements_are_accepted() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(Box::pin(async {
    let mut session = new_session().await?;
    let create_out = value(execute(&mut session, "CREATE TABLE maintained (c0 int8)").await)?;
    assert_eq!(create_out.tag, "CREATE TABLE");
    for (sql, expected_tag) in [
      ("ANALYZE", "ANALYZE"),
      ("VACUUM", "VACUUM"),
      ("REINDEX DATABASE sqlancer_db", "REINDEX"),
      ("CLUSTER", "CLUSTER"),
      ("DISCARD ALL", "DISCARD ALL"),
      ("SET CONSTRAINTS ALL IMMEDIATE", "SET CONSTRAINTS"),
      ("LISTEN channel", "LISTEN"),
      ("UNLISTEN channel", "UNLISTEN"),
      ("NOTIFY channel", "NOTIFY"),
      ("COMMENT ON TABLE maintained IS 'kept'", "COMMENT"),
    ] {
      let out = value(execute(&mut session, sql).await)?;
      assert_eq!(out.tag, expected_tag, "{sql}");
    }
    Ok::<(), TestError>(())
  }))
}

#[test]
fn pg_indexes_and_statistic_ext_are_queryable() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(Box::pin(async {
    let mut session = new_session().await?;
    exec_ok(&mut session, "CREATE TABLE indexed (c0 int8)").await?;
    exec_ok(&mut session, "CREATE INDEX indexed_i0 ON indexed (c0)").await?;
    assert_eq!(
      run(
        &mut session,
        "SELECT indexname FROM pg_indexes WHERE tablename = 'indexed'",
      )
      .await?,
      vec![vec![String::from("indexed_i0")]]
    );
    assert!(
      run(&mut session, "SELECT stxname FROM pg_statistic_ext")
        .await?
        .is_empty()
    );
    Ok::<(), TestError>(())
  }))
}

#[test]
fn pg_am_exposes_the_heap_table_method() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(Box::pin(async {
    let mut session = new_session().await?;
    assert_eq!(
      run(&mut session, "SELECT amname FROM pg_am WHERE amtype = 't'").await?,
      vec![vec![String::from("heap")]]
    );
    Ok::<(), TestError>(())
  }))
}

#[test]
fn generated_columns_are_computed_and_guarded() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(Box::pin(async {
    let mut session = new_session().await?;
    exec_ok(
      &mut session,
      "CREATE TABLE generated (c0 int8 GENERATED ALWAYS AS (-1695897698) STORED, c1 bool)",
    )
    .await?;
    exec_ok(&mut session, "INSERT INTO generated (c1) VALUES (true)").await?;
    assert_eq!(
      run(&mut session, "SELECT c0, c1 FROM generated").await?,
      vec![vec![String::from("-1695897698"), String::from("t")]]
    );
    exec_ok(&mut session, "UPDATE generated SET c1 = false").await?;
    let diag = fail(execute(&mut session, "UPDATE generated SET c0 = -5").await)
      .map_err(|err| err.to_string())?;
    assert!(
      diag.message.contains("can only be updated to DEFAULT"),
      "{}",
      diag.message
    );
    Ok::<(), TestError>(())
  }))
}

#[test]
fn generated_column_self_reference_is_rejected() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(Box::pin(async {
    let mut session = new_session().await?;
    let diag = fail(
      execute(
        &mut session,
        "CREATE TABLE bad_generated (c0 int8 GENERATED ALWAYS AS (bad_generated.c0) STORED)",
      )
      .await,
    )
    .map_err(|err| err.to_string())?;
    assert!(
      diag.message.contains("generated column"),
      "{}",
      diag.message
    );
    Ok::<(), TestError>(())
  }))
}

#[test]
fn composite_primary_key_null_reports_not_null() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(Box::pin(async {
    let mut session = new_session().await?;
    exec_ok(
      &mut session,
      "CREATE TABLE composite_key (c0 text, c1 bool, c2 text, PRIMARY KEY (c0, c1))",
    )
    .await?;
    let diag = fail(execute(&mut session, "INSERT INTO composite_key (c2) VALUES ('x')").await)
      .map_err(|err| err.to_string())?;
    assert!(
      diag.message.contains("violates not-null constraint"),
      "{}",
      diag.message
    );
    Ok::<(), TestError>(())
  }))
}

#[test]
fn dropping_a_column_removes_its_table_check() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(Box::pin(async {
    let mut session = new_session().await?;
    exec_ok(
      &mut session,
      "CREATE TABLE drop_check (c0 bool, c1 text, CHECK (drop_check.c0))",
    )
    .await?;
    exec_ok(&mut session, "ALTER TABLE drop_check DROP COLUMN c0").await?;
    exec_ok(&mut session, "INSERT INTO drop_check (c1) VALUES ('kept')").await?;
    assert_eq!(
      run(&mut session, "SELECT c1 FROM drop_check").await?,
      vec![vec![String::from("kept")]]
    );
    Ok::<(), TestError>(())
  }))
}

#[test]
fn like_rewrites_generated_column_references() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(Box::pin(async {
    let mut session = new_session().await?;
    exec_ok(
      &mut session,
      "CREATE TABLE like_src (c0 int8, c1 text, \
       c2 int8 GENERATED ALWAYS AS (like_src.c0) STORED)",
    )
    .await?;
    exec_ok(
      &mut session,
      "CREATE TABLE like_dst (LIKE like_src INCLUDING GENERATED)",
    )
    .await?;
    exec_ok(
      &mut session,
      "INSERT INTO like_dst (c0, c1) VALUES (7, 'x')",
    )
    .await?;
    assert_eq!(
      run(&mut session, "SELECT c0, c2 FROM like_dst").await?,
      vec![vec![String::from("7"), String::from("7")]]
    );
    Ok::<(), TestError>(())
  }))
}

#[test]
fn forward_join_reference_reports_the_from_clause_error() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(Box::pin(async {
    let mut session = new_session().await?;
    let diag = fail(
      execute(
        &mut session,
        "SELECT * FROM pg_class c JOIN pg_type t ON pg_database.datname = c.relname",
      )
      .await,
    )
    .map_err(|err| err.to_string())?;
    assert!(
      diag.message.contains("missing FROM-clause entry for table"),
      "{}",
      diag.message
    );
    Ok::<(), TestError>(())
  }))
}
