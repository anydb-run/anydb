//! Regression test for `LG5_27`: PL nested calls and internal SPI queries
//! share the same `pl_host::util::bind_context` helper for search_path and timezone.

use std::{error, rc::Rc};

use anydb_base::{TimeoutBudget, TimeoutCeiling};
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, auth::try_auth_lookup};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use hio::MockRuntime;
use hio_sync::AbortSource;

#[path = "support/mod.rs"]
mod support;

type TestResult = Result<(), Box<dyn error::Error>>;

async fn exec_ok(sess: &mut support::MockSession, sql: &str) -> TestResult {
  let abort = AbortSource::new();
  sess
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(|d| format!("{} ({})", d.message, d.sqlstate))?;
  Ok(())
}

async fn scalar_text(
  sess: &mut support::MockSession,
  sql: &str,
) -> Result<String, Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let mut out = sess
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(|d| format!("{} ({})", d.message, d.sqlstate))?;
  let Some(ExecOutput::RowSet(batch)) = out.pop() else {
    return Err(format!("expected RowSet for {sql}").into());
  };
  let Some(cell) = batch
    .row_li
    .first()
    .and_then(|r| r.first())
    .and_then(Option::as_deref)
  else {
    return Err(format!("expected non-null cell for {sql}").into());
  };
  Ok(String::from_utf8_lossy(cell).into_owned())
}

#[test]
fn lg5_27_search_path_and_timezone_consistent_across_pl_and_spi() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, role) = engine
      .seed("lg527_org", "lg527_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = try_auth_lookup(org, db, role)?.identity;
    let mut s = EmbedSqlSession::new(engine, auth);

    exec_ok(&mut s, "CREATE SCHEMA s1").await?;
    exec_ok(&mut s, "CREATE SCHEMA s2").await?;
    exec_ok(&mut s, "CREATE TABLE s1.items (tag text)").await?;
    exec_ok(&mut s, "CREATE TABLE s2.items (tag text)").await?;
    exec_ok(&mut s, "INSERT INTO s1.items VALUES ('from_s1')").await?;
    exec_ok(&mut s, "INSERT INTO s2.items VALUES ('from_s2')").await?;

    exec_ok(
      &mut s,
      "CREATE FUNCTION public.read_spi() RETURNS text LANGUAGE plpgsql AS $$ \
       DECLARE v text; \
       BEGIN \
         SELECT tag INTO v FROM items LIMIT 1; \
         RETURN v; \
       END; $$",
    )
    .await?;
    exec_ok(
      &mut s,
      "CREATE FUNCTION public.read_nested() RETURNS text LANGUAGE plpgsql AS $$ \
       BEGIN \
         RETURN public.read_spi(); \
       END; $$",
    )
    .await?;
    exec_ok(
      &mut s,
      "CREATE FUNCTION public.fmt_tz() RETURNS text LANGUAGE plpgsql AS $$ \
       DECLARE v text; \
       BEGIN \
         SELECT extract(hour FROM TIMESTAMPTZ '2026-01-01 00:00:00+00')::text INTO v; \
         RETURN v; \
       END; $$",
    )
    .await?;

    exec_ok(&mut s, "SET search_path TO s1, public").await?;
    assert_eq!(
      scalar_text(&mut s, "SELECT public.read_spi()").await?,
      "from_s1"
    );
    assert_eq!(
      scalar_text(&mut s, "SELECT public.read_nested()").await?,
      "from_s1"
    );

    exec_ok(&mut s, "SET search_path TO s2, public").await?;
    assert_eq!(
      scalar_text(&mut s, "SELECT public.read_spi()").await?,
      "from_s2"
    );
    assert_eq!(
      scalar_text(&mut s, "SELECT public.read_nested()").await?,
      "from_s2"
    );

    // Default timezone is UTC; explicit setting must be seen by internal SPI.
    assert_eq!(scalar_text(&mut s, "SELECT public.fmt_tz()").await?, "0");
    exec_ok(&mut s, "SET timezone TO 'Asia/Shanghai'").await?;
    assert_eq!(scalar_text(&mut s, "SELECT public.fmt_tz()").await?, "8");
    Ok(())
  }))
}
