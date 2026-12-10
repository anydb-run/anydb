//! Issue 07g1a: interval cascades, session-zone `date_part`, ordered-set
//! aggregates, empty grouping sets and implicit `LATERAL` regressions.

use anydb_pg_engine::{AnyDbInstance, QueryOutcome};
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

macro_rules! run {
  ($session:expr, $query:expr $(,)?) => {
    sql($session.execute($query).await)
  };
}

#[test]
fn interval_fraction_cascade_and_division() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let instance = AnyDbInstance::new(AnyDbConfig::default())
      .await
      .map_err(|error| error.to_string())?;
    let mut session = instance.session().map_err(|error| error.to_string())?;
    for (query, want) in [
      (
        "SELECT (interval '1 day' / 2 = interval '12 hours')::text",
        "true",
      ),
      (
        "SELECT (interval '1 month' * 0.5 = interval '15 days')::text",
        "true",
      ),
      (
        "SELECT (interval '1 month' / 3 = interval '10 days')::text",
        "true",
      ),
      (
        "SELECT (interval '1 month' * 0.25 = interval '8 days')::text",
        "true",
      ),
    ] {
      assert_eq!(first_text(&run!(&mut session, query)?), want, "{query}");
    }
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn date_part_and_extract_follow_the_session_zone() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let instance = AnyDbInstance::new(AnyDbConfig::default())
      .await
      .map_err(|error| error.to_string())?;
    let mut session = instance.session().map_err(|error| error.to_string())?;
    run!(&mut session, "SET timezone = 'Asia/Shanghai'")?;
    for (query, want) in [
      (
        "SELECT (date_part('hour', timestamptz '2024-01-01 20:30:00+00') = 4)::text",
        "true",
      ),
      (
        "SELECT (date_part('hour', timestamp '2024-01-01 20:30:00') = 20)::text",
        "true",
      ),
      (
        "SELECT (extract(hour FROM timestamptz '2024-01-01 20:30:00+00') = 4)::text",
        "true",
      ),
      (
        "SELECT (extract(julian FROM timestamp '2000-01-01 00:00:00') = 2451545)::text",
        "true",
      ),
      (
        "SELECT (extract(julian FROM timestamp '2000-01-01 12:00:00') = 2451545.5)::text",
        "true",
      ),
      (
        "SELECT (extract(milliseconds FROM timestamp '2024-01-01 00:00:30.5005') = 30500.5)::text",
        "true",
      ),
      (
        "SELECT (extract(epoch FROM timetz '12:00:00+05:30') = 23400)::text",
        "true",
      ),
      (
        "SELECT (date_trunc('centuries', timestamp '2000-06-01') = timestamp '1901-01-01')::text",
        "true",
      ),
      (
        "SELECT (date_trunc('millennia', timestamp '2000-06-01') = timestamp '1001-01-01')::text",
        "true",
      ),
    ] {
      assert_eq!(first_text(&run!(&mut session, query)?), want, "{query}");
    }
    // A time-zone field on a timezone-less value is rejected.
    assert!(
      sql(
        session
          .execute("SELECT extract(timezone FROM timestamp '2024-01-01')")
          .await
      )
      .is_err()
    );
    for (query, want) in [
      (
        "SELECT (timestamptz '2024-01-01 00:00:00+00' AT TIME ZONE 'UTC+8' \
         = timestamp '2024-01-01 08:00:00')::text",
        "true",
      ),
      (
        "SELECT (timestamptz '2024-01-01 00:00:00+00' AT TIME ZONE 'GMT-5' \
         = timestamp '2023-12-31 19:00:00')::text",
        "true",
      ),
    ] {
      assert_eq!(first_text(&run!(&mut session, query)?), want, "{query}");
    }
    // A `date` promotes to `timestamptz` at midnight in the session zone.
    for (zone, instant) in [
      ("+08:00", "2024-01-01 00:00:00+08"),
      ("-08:00", "2024-01-01 00:00:00-08"),
    ] {
      run!(&mut session, &format!("SET timezone = '{zone}'"))?;
      let query =
        format!("SELECT (date_trunc('day', date '2024-01-01') = timestamptz '{instant}')::text");
      assert_eq!(
        first_text(&run!(&mut session, &query)?),
        "true",
        "{query} under {zone}"
      );
    }
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn table_projection_uses_the_session_zone_without_a_sys_host() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let instance = AnyDbInstance::new(AnyDbConfig::default())
      .await
      .map_err(|error| error.to_string())?;
    let mut session = instance.session().map_err(|error| error.to_string())?;
    run!(&mut session, "CREATE TABLE tzv (ts timestamptz)",)?;
    run!(
      &mut session,
      "INSERT INTO tzv VALUES (timestamptz '2024-01-01 00:00:00+00')",
    )?;
    run!(&mut session, "SET timezone = '+05:30'")?;
    let query = "SELECT (extract(hour FROM ts) = 5)::text FROM tzv";
    assert_eq!(first_text(&run!(&mut session, query)?), "true", "{query}");
    assert_eq!(
      first_text(&run!(&mut session, "SELECT ts FROM tzv")?),
      "2024-01-01 05:30:00+05:30"
    );
    let query = "SELECT '{{\"2024-01-01 00:00:00+00\",\"2024-01-01 01:00:00+00\"},\
                  {\"2024-01-01 02:00:00+00\",\"2024-01-01 03:00:00+00\"}}'::timestamptz[]";
    assert_eq!(
      first_text(&run!(&mut session, query)?),
      "{{\"2024-01-01 05:30:00+05:30\",\"2024-01-01 06:30:00+05:30\"},\
       {\"2024-01-01 07:30:00+05:30\",\"2024-01-01 08:30:00+05:30\"}}",
      "{query}"
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn cached_plan_is_invalidated_by_set_time_zone() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let instance = AnyDbInstance::new(AnyDbConfig::default())
      .await
      .map_err(|error| error.to_string())?;
    let mut session = instance.session().map_err(|error| error.to_string())?;
    let query = "SELECT (date_part('hour', timestamptz '2024-01-01 20:30:00+00') = 20)::text";
    run!(&mut session, "SET timezone = 'UTC'")?;
    assert_eq!(first_text(&run!(&mut session, query)?), "true");
    run!(&mut session, "SET timezone = 'Asia/Shanghai'")?;
    let query = "SELECT (date_part('hour', timestamptz '2024-01-01 20:30:00+00') = 4)::text";
    assert_eq!(first_text(&run!(&mut session, query)?), "true");
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn ordered_set_aggregates_honor_direction_and_interval() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let instance = AnyDbInstance::new(AnyDbConfig::default())
      .await
      .map_err(|error| error.to_string())?;
    let mut session = instance.session().map_err(|error| error.to_string())?;
    run!(&mut session, "CREATE TABLE pc (x float8)")?;
    run!(&mut session, "INSERT INTO pc VALUES (1), (2), (3), (4)")?;
    for (query, want) in [
      (
        "SELECT (percentile_cont(0.5) WITHIN GROUP (ORDER BY x) = 2.5)::text FROM pc",
        "true",
      ),
      (
        "SELECT (percentile_cont(0.25) WITHIN GROUP (ORDER BY x DESC) = 3.25)::text FROM pc",
        "true",
      ),
      (
        "SELECT (percentile_disc(0.5) WITHIN GROUP (ORDER BY x) = 2)::text FROM pc",
        "true",
      ),
      (
        "SELECT (percentile_disc(0.5) WITHIN GROUP (ORDER BY x DESC) = 3)::text FROM pc",
        "true",
      ),
      (
        "SELECT (percentile_cont(NULL) WITHIN GROUP (ORDER BY x) IS NULL)::text FROM pc",
        "true",
      ),
    ] {
      assert_eq!(first_text(&run!(&mut session, query)?), want, "{query}");
    }
    run!(&mut session, "CREATE TABLE piv (v interval)")?;
    run!(
      &mut session,
      "INSERT INTO piv VALUES (interval '1 day'), (interval '3 days')",
    )?;
    let query = "SELECT (percentile_cont(0.5) WITHIN GROUP (ORDER BY v) = interval '2 days')::text \
                 FROM piv";
    assert_eq!(first_text(&run!(&mut session, query)?), "true", "{query}");
    // An out-of-range direct argument fails even with no input rows.
    assert!(
      sql(
        session
          .execute("SELECT percentile_cont(1.5) WITHIN GROUP (ORDER BY x) FROM pc WHERE false")
          .await
      )
      .is_err()
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn duplicate_empty_grouping_sets_are_preserved() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let instance = AnyDbInstance::new(AnyDbConfig::default())
      .await
      .map_err(|error| error.to_string())?;
    let mut session = instance.session().map_err(|error| error.to_string())?;
    run!(&mut session, "CREATE TABLE gs (dept int, region int)")?;
    run!(&mut session, "INSERT INTO gs VALUES (1, 10), (2, 20)")?;
    let query = "SELECT count(*) FROM (SELECT 1 FROM gs GROUP BY GROUPING SETS ((), ())) s";
    assert_eq!(first_text(&run!(&mut session, query)?), "2", "{query}");
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn lateral_table_functions_are_implicit() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let instance = AnyDbInstance::new(AnyDbConfig::default())
      .await
      .map_err(|error| error.to_string())?;
    let mut session = instance.session().map_err(|error| error.to_string())?;
    for (query, want) in [
      (
        "SELECT count(*) FROM (VALUES (1), (2)) v(x), LATERAL unnest(ARRAY[v.x, v.x + 1]) u",
        "4",
      ),
      (
        "SELECT count(*) FROM (VALUES (1), (2)) v(x), unnest(ARRAY[v.x, v.x + 1]) u",
        "4",
      ),
      (
        "SELECT count(*) FROM (VALUES (1), (2)) v(x), generate_series(1, v.x) g",
        "3",
      ),
    ] {
      assert_eq!(first_text(&run!(&mut session, query)?), want, "{query}");
    }
    Ok::<(), String>(())
  })?;
  Ok(())
}
