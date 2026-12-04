//! Issue 06: `LANGUAGE sql` routines, expression parity and advisory locks.

use std::error;

use anydb::{AnyDbConfig, AnyDbInstance, QueryOutcome};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

async fn run(
  session: &mut anydb::SessionHandle,
  statement: &str,
) -> Result<QueryOutcome, Box<dyn error::Error>> {
  session
    .execute(statement)
    .await
    .map_err(|diag| format!("{statement}: {} ({})", diag.message, diag.sqlstate).into())
}

fn cell(out: &QueryOutcome, row: usize, col: usize) -> String {
  out
    .row_li
    .get(row)
    .and_then(|line| line.get(col))
    .and_then(|value| value.clone())
    .map_or_else(String::new, |raw| {
      String::from_utf8_lossy(&raw).into_owned()
    })
}

#[test]
fn language_sql_scalar_and_set_returning_functions() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = AnyDbInstance::new(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    let out = run(
      &mut session,
      "CREATE FUNCTION sum_two(a int, b int) RETURNS int LANGUAGE sql AS 'SELECT a + b'",
    )
    .await?;
    assert_eq!(out.tag, "CREATE FUNCTION");

    let out = run(
      &mut session,
      "SELECT proname, prolang FROM pg_proc WHERE proname = 'sum_two'",
    )
    .await?;
    assert_eq!(out.row_li.len(), 1);
    assert_eq!(cell(&out, 0, 0), "sum_two");
    assert_eq!(cell(&out, 0, 1), "14");

    let out = run(&mut session, "SELECT sum_two(2, 3)").await?;
    assert_eq!(cell(&out, 0, 0), "5");

    let out = run(&mut session, "SELECT sum_two(4, 5) AS total").await?;
    assert_eq!(cell(&out, 0, 0), "9");
    assert_eq!(out.col_li.first().map(String::as_str), Some("total"));

    let out = run(
      &mut session,
      "CREATE FUNCTION nums(n int) RETURNS SETOF int LANGUAGE sql AS 'SELECT generate_series(1, n)'",
    )
    .await?;
    assert_eq!(out.tag, "CREATE FUNCTION");

    let out = run(&mut session, "SELECT * FROM nums(3)").await?;
    assert_eq!(out.row_li.len(), 3);
    assert_eq!(cell(&out, 0, 0), "1");
    assert_eq!(cell(&out, 2, 0), "3");

    let out = run(
      &mut session,
      "CREATE FUNCTION add_pos(a int, b int) RETURNS int LANGUAGE sql AS 'SELECT $1 + $2'",
    )
    .await?;
    assert_eq!(out.tag, "CREATE FUNCTION");
    let out = run(&mut session, "SELECT add_pos(3, 4)").await?;
    assert_eq!(cell(&out, 0, 0), "7");

    let out = run(
      &mut session,
      "CREATE OR REPLACE FUNCTION add_pos(a int, b int) RETURNS int LANGUAGE sql AS 'SELECT $1 * $2'",
    )
    .await?;
    assert_eq!(out.tag, "CREATE FUNCTION");
    let out = run(&mut session, "SELECT add_pos(3, 4)").await?;
    assert_eq!(cell(&out, 0, 0), "12");

    let out = run(&mut session, "DROP FUNCTION IF EXISTS missing_fn").await?;
    assert_eq!(out.tag, "DROP FUNCTION");

    let out = run(&mut session, "DROP FUNCTION sum_two").await?;
    assert_eq!(out.tag, "DROP FUNCTION");
    let out = run(
      &mut session,
      "SELECT count(*) FROM pg_proc WHERE proname = 'sum_two'",
    )
    .await?;
    assert_eq!(cell(&out, 0, 0), "0");
    assert!(run(&mut session, "SELECT sum_two(1, 2)").await.is_err());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn jsonb_and_array_expression_parity() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = AnyDbInstance::new(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    let out = run(
      &mut session,
      "SELECT '2024-01-01 12:00:00+00'::timestamptz AT TIME ZONE 'Asia/Shanghai'",
    )
    .await?;
    assert_eq!(cell(&out, 0, 0), "2024-01-01 20:00:00");

    let out = run(&mut session, "SELECT (ARRAY[10, 20, 30])[2]").await?;
    assert_eq!(cell(&out, 0, 0), "20");
    let out = run(&mut session, "SELECT (ARRAY[10, 20, 30])[2:3]").await?;
    assert_eq!(cell(&out, 0, 0), "{20,30}");

    let out = run(
      &mut session,
      "SELECT ('{\"a\":{\"b\":42}}'::jsonb)['a']['b']",
    )
    .await?;
    assert_eq!(cell(&out, 0, 0), "42");

    let out = run(&mut session, "SELECT jsonb_build_object('a', 1, 'b', 2)").await?;
    assert_eq!(cell(&out, 0, 0), r#"{"a":1,"b":2}"#);
    let out = run(&mut session, "SELECT jsonb_build_array(1, 2, 3)").await?;
    assert_eq!(cell(&out, 0, 0), "[1,2,3]");

    let out = run(
      &mut session,
      "SELECT jsonb_set('{\"a\":1}'::jsonb, '{a}', to_jsonb(7))",
    )
    .await?;
    assert_eq!(cell(&out, 0, 0), r#"{"a":7}"#);
    let out = run(
      &mut session,
      "SELECT jsonb_strip_nulls('{\"a\":1,\"b\":null}'::jsonb)",
    )
    .await?;
    assert_eq!(cell(&out, 0, 0), r#"{"a":1}"#);

    let out = run(
      &mut session,
      "SELECT * FROM jsonb_array_elements('[1,2,3]'::jsonb)",
    )
    .await?;
    assert_eq!(out.row_li.len(), 3);
    assert_eq!(cell(&out, 1, 0), "2");
    let out = run(
      &mut session,
      "SELECT * FROM jsonb_object_keys('{\"a\":1,\"b\":2}'::jsonb)",
    )
    .await?;
    assert_eq!(out.row_li.len(), 2);
    let out = run(
      &mut session,
      "SELECT * FROM jsonb_each_text('{\"a\":1}'::jsonb)",
    )
    .await?;
    assert_eq!(cell(&out, 0, 0), "a");
    assert_eq!(cell(&out, 0, 1), "1");
    let out = run(&mut session, "SELECT * FROM jsonb_each('{\"a\":1}'::jsonb)").await?;
    assert_eq!(cell(&out, 0, 0), "a");
    assert_eq!(cell(&out, 0, 1), "1");
    let out = run(
      &mut session,
      "SELECT * FROM jsonb_array_elements_text('[1,2]'::jsonb)",
    )
    .await?;
    assert_eq!(out.row_li.len(), 2);
    assert_eq!(cell(&out, 1, 0), "2");

    let out = run(&mut session, "SELECT string_to_array('a,b,c', ',')").await?;
    assert_eq!(cell(&out, 0, 0), "{a,b,c}");
    let out = run(&mut session, "SELECT array_to_string(ARRAY['x','y'], '-')").await?;
    assert_eq!(cell(&out, 0, 0), "x-y");
    let out = run(&mut session, "SELECT array_position(ARRAY[10, 20], 20)").await?;
    assert_eq!(cell(&out, 0, 0), "2");
    let out = run(&mut session, "SELECT array_positions(ARRAY[1, 2, 2], 2)").await?;
    assert_eq!(cell(&out, 0, 0), "{2,3}");
    let out = run(&mut session, "SELECT array_remove(ARRAY[1, 2, 1], 1)").await?;
    assert_eq!(cell(&out, 0, 0), "{2}");

    let out = run(&mut session, "SELECT width_bucket(5.0, 0.0, 10.0, 4)").await?;
    assert_eq!(cell(&out, 0, 0), "3");
    let out = run(
      &mut session,
      "SELECT date_bin(interval '15 minutes', timestamp '2024-01-01 00:17:00', \
       timestamp '2024-01-01 00:00:00')",
    )
    .await?;
    assert_eq!(cell(&out, 0, 0), "2024-01-01 00:15:00+00");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn jsonb_aggregates() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = AnyDbInstance::new(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;
    run(&mut session, "CREATE TABLE jb (id int, k text)").await?;
    run(&mut session, "INSERT INTO jb VALUES (1, 'a'), (2, 'b')").await?;

    let out = run(&mut session, "SELECT jsonb_agg(id) FROM jb").await?;
    assert_eq!(cell(&out, 0, 0), "[1,2]");
    let out = run(&mut session, "SELECT jsonb_object_agg(k, id) FROM jb").await?;
    assert_eq!(cell(&out, 0, 0), r#"{"a":1,"b":2}"#);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn advisory_locks_coordinate_sessions() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = AnyDbInstance::new(AnyDbConfig::default()).await?;
    let mut first = instance.session()?;
    let mut second = instance.session()?;

    let out = run(&mut first, "SELECT pg_advisory_lock(42)").await?;
    assert_eq!(cell(&out, 0, 0), "t");
    let out = run(&mut second, "SELECT pg_try_advisory_lock(42)").await?;
    assert_eq!(cell(&out, 0, 0), "f");

    let out = run(&mut first, "SELECT pg_advisory_unlock(42)").await?;
    assert_eq!(cell(&out, 0, 0), "t");
    let out = run(&mut second, "SELECT pg_try_advisory_lock(42)").await?;
    assert_eq!(cell(&out, 0, 0), "t");
    run(&mut second, "SELECT pg_advisory_unlock_all()").await?;

    let out = run(&mut first, "SELECT pg_advisory_lock(7, 9)").await?;
    assert_eq!(cell(&out, 0, 0), "t");
    let out = run(&mut second, "SELECT pg_try_advisory_lock(7, 9)").await?;
    assert_eq!(cell(&out, 0, 0), "f");
    run(&mut first, "SELECT pg_advisory_unlock_all()").await?;

    run(&mut first, "BEGIN").await?;
    run(&mut first, "SELECT pg_advisory_xact_lock(11)").await?;
    let out = run(&mut second, "SELECT pg_try_advisory_lock(11)").await?;
    assert_eq!(cell(&out, 0, 0), "f");
    run(&mut first, "COMMIT").await?;
    let out = run(&mut second, "SELECT pg_try_advisory_lock(11)").await?;
    assert_eq!(cell(&out, 0, 0), "t");
    run(&mut second, "SELECT pg_advisory_unlock_all()").await?;

    run(&mut first, "BEGIN").await?;
    let out = run(&mut first, "SELECT pg_try_advisory_xact_lock(13)").await?;
    assert_eq!(cell(&out, 0, 0), "t");
    let out = run(&mut second, "SELECT pg_try_advisory_lock(13)").await?;
    assert_eq!(cell(&out, 0, 0), "f");
    run(&mut first, "ROLLBACK").await?;
    let out = run(&mut second, "SELECT pg_try_advisory_lock(13)").await?;
    assert_eq!(cell(&out, 0, 0), "t");
    run(&mut second, "SELECT pg_advisory_unlock_all()").await?;

    run(&mut first, "SELECT pg_advisory_lock(99)").await?;
    drop(first);
    let out = run(&mut second, "SELECT pg_try_advisory_lock(99)").await?;
    assert_eq!(cell(&out, 0, 0), "t");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
