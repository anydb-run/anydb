//! Issue 07g2b: Umami analytics query regressions.
//!
//! Covers calendar truncation, `concat` over non-text arguments, window keys
//! and aggregate lanes in one projection, and predicate pushdown below a
//! correlated lateral JSONB expansion.

mod support;
use anydb_pg_engine::QueryOutcome;
use anydb_pg_proto::PgResult;
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;

type TestResult = Result<(), String>;

fn sql<T>(out: PgResult<T>) -> Result<T, String> {
  out.map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))
}

fn first_text(out: &QueryOutcome) -> String {
  out
    .row_li
    .first()
    .and_then(|row| row.first())
    .map_or_else(String::new, |cell| {
      cell
        .as_ref()
        .map_or_else(String::new, |raw| String::from_utf8_lossy(raw).into_owned())
    })
}

fn cell_text(out: &QueryOutcome, row: usize, col: usize) -> String {
  out
    .row_li
    .get(row)
    .and_then(|row| row.get(col))
    .and_then(Option::as_ref)
    .map_or_else(String::new, |raw| String::from_utf8_lossy(raw).into_owned())
}

macro_rules! run {
  ($session:expr, $query:expr $(,)?) => {
    sql($session.execute($query).await)
  };
}

#[test]
fn truncation_and_concat_render_text() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default())
      .await
      .map_err(|error| error.to_string())?;
    let mut session = instance.session().map_err(|error| error.to_string())?;
    for (query, want) in [
      (
        "SELECT date_trunc('month', timestamp '2024-01-03 12:34:56')",
        "2024-01-01 00:00:00",
      ),
      (
        "SELECT date_trunc('year', timestamp '2024-01-03 12:34:56')",
        "2024-01-01 00:00:00",
      ),
      (
        "SELECT date_trunc('quarter', timestamp '2024-05-03 12:34:56')",
        "2024-04-01 00:00:00",
      ),
      (
        "SELECT (date_trunc('month', timestamptz '2024-01-31 20:30:00+00', \
         'Asia/Shanghai') = timestamptz '2024-02-01 00:00:00+08')::text",
        "true",
      ),
      (
        "SELECT concat(extract(dow from date '2024-01-07'), ':', \
         to_char(timestamp '2024-01-07 13:05:00', 'HH24'))",
        "0:13",
      ),
      ("SELECT concat(1, '-', 1.5::numeric)", "1-1.5"),
      ("SELECT concat_ws('-', 1, true)", "1-true"),
    ] {
      assert_eq!(first_text(&run!(&mut session, query)?), want, "{query}");
    }
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn window_key_and_aggregate_lane() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default())
      .await
      .map_err(|error| error.to_string())?;
    let mut session = instance.session().map_err(|error| error.to_string())?;
    sql(
      session
        .execute("CREATE TABLE wk (g int, x text, v int)")
        .await,
    )?;
    sql(
      session
        .execute(
          "INSERT INTO wk VALUES (1, '', 1), (1, 'b', 2), (1, 'a', 3), \
           (2, '', 4), (2, 'b', 5), (2, 'a', 6)",
        )
        .await,
    )?;
    // The window ORDER BY is a CASE expression and PARTITION BY is lower(x),
    // so both keys need the binder's input projection.
    let out = run!(
      &mut session,
      "SELECT g, x, row_number() OVER (PARTITION BY g \
       ORDER BY CASE WHEN x <> '' THEN 0 ELSE 1 END, x) FROM wk ORDER BY g, 3",
    )?;
    assert_eq!(out.row_li.len(), 6);
    assert_eq!(cell_text(&out, 0, 1), "a");
    assert_eq!(cell_text(&out, 1, 1), "b");
    assert_eq!(cell_text(&out, 2, 1), "");
    assert_eq!(cell_text(&out, 3, 1), "a");
    assert_eq!(cell_text(&out, 4, 1), "b");
    assert_eq!(cell_text(&out, 5, 1), "");

    let out = run!(
      &mut session,
      "SELECT g, count(*) AS c, (sum(count(*)) OVER ())::bigint AS total \
       FROM wk GROUP BY g ORDER BY g",
    )?;
    assert_eq!(out.row_li.len(), 2);
    for row in 0..2 {
      assert_eq!(cell_text(&out, row, 1), "3");
      assert_eq!(cell_text(&out, row, 2), "6");
    }
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn lateral_filter_pushes_below_json_expansion() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default())
      .await
      .map_err(|error| error.to_string())?;
    let mut session = instance.session().map_err(|error| error.to_string())?;
    sql(
      session
        .execute("CREATE TABLE ld (id int, data_type int, payload text)")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO ld VALUES (1, 1, 'not json'), (2, 5, '[\"a\",\"b\"]')")
        .await,
    )?;
    // The first row is not JSON; the WHERE conjunct must run before the
    // correlated table function, as PostgreSQL does.
    let out = run!(
      &mut session,
      "SELECT x.value FROM ld CROSS JOIN LATERAL \
       jsonb_array_elements_text(ld.payload::jsonb) AS x(value) \
       WHERE ld.data_type = 5 ORDER BY x.value",
    )?;
    assert_eq!(out.row_li.len(), 2);
    assert_eq!(first_text(&out), "a");
    assert_eq!(cell_text(&out, 1, 0), "b");
    Ok::<(), String>(())
  })?;
  Ok(())
}
