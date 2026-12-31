//! GV1_38 cross-module regressions for COMMENT ON targets and CALL named arguments.

use anydb_base::TimeoutBudget;
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use hio::MockRuntime;
use hio_sync::AbortSource;
use pl_sql::{exec_all as exec, exec_err, sql};
use review::cell;

use crate::{pl_sql, review, support};

type TestResult = Result<(), String>;

async fn build() -> Result<support::MockSession, String> {
  review::build("gv138", "gv138_db").await
}

async fn exec_tag(session: &mut support::MockSession, text: &str) -> Result<String, String> {
  let abort = AbortSource::new();
  let token = abort.token();
  let mut out = sql(
    session
      .execute_simple(text, TimeoutBudget::empty(), &token)
      .await,
  )?;
  match out.pop() {
    Some(ExecOutput::Command { cmd_tag }) => Ok(cmd_tag.into_owned()),
    other => Err(format!("expected command tag for `{text}`, got {other:?}")),
  }
}

#[test]
fn comment_on_variants_validate_and_render() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(Box::pin(async {
    let mut s = build().await?;
    exec(&mut s, "CREATE TABLE gv1_38_t (a int)").await?;
    exec(&mut s, "CREATE INDEX gv1_38_idx ON gv1_38_t (a)").await?;
    exec(&mut s, "CREATE VIEW gv1_38_v AS SELECT a FROM gv1_38_t").await?;
    exec(
      &mut s,
      "CREATE FUNCTION gv1_38_fn(a int) RETURNS int LANGUAGE sql AS 'SELECT a'",
    )
    .await?;
    for stmt in [
      "COMMENT ON TABLE public.gv1_38_t IS 't'",
      "COMMENT ON COLUMN public.gv1_38_t.a IS 'c'",
      "COMMENT ON COLUMN public.gv1_38_t.a IS NULL",
      "COMMENT ON INDEX public.gv1_38_idx IS 'idx'",
      "COMMENT ON VIEW public.gv1_38_v IS 'v'",
      "COMMENT ON MATERIALIZED VIEW public.gv1_38_v IS 'mv'",
      "COMMENT ON FOREIGN TABLE public.gv1_38_t IS 'ft'",
      "COMMENT ON FUNCTION gv1_38_fn(int4) IS 'fn'",
      "COMMENT ON CAST (text AS int4) IS 'cast'",
      "COMMENT ON TEXT SEARCH CONFIGURATION pg_catalog.english IS 'ts'",
      "COMMENT ON LARGE OBJECT 42 IS 'lo'",
      "COMMENT ON SCHEMA public IS 'pub'",
      "COMMENT ON DATABASE gv138_db IS 'db'",
    ] {
      assert_eq!(exec_tag(&mut s, stmt).await?, "COMMENT", "{stmt}");
    }
    for (stmt, expected_state) in [
      ("COMMENT ON TABLE public.missing_tbl IS 'x'", "42P01"),
      (
        "COMMENT ON COLUMN public.gv1_38_t.missing_col IS 'x'",
        "42703",
      ),
      ("COMMENT ON VIEW public.missing_view IS 'x'", "42P01"),
      ("COMMENT ON INDEX public.missing_idx IS 'x'", "42704"),
      ("COMMENT ON SCHEMA missing_schema IS 'x'", "3F000"),
      ("COMMENT ON DATABASE missing_db IS 'x'", "3D000"),
    ] {
      assert_eq!(exec_err(&mut s, stmt).await?, expected_state, "{stmt}");
    }
    Ok::<(), String>(())
  }))?;
  Ok(())
}

#[test]
fn call_named_arguments_bind_by_parameter_name() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(Box::pin(async {
    let mut s = build().await?;
    exec(&mut s, "CREATE TABLE gv1_38_log (x int, y int)").await?;
    exec(
      &mut s,
      "CREATE PROCEDURE gv1_38_proc(x int, y int) LANGUAGE plpgsql AS \
       $$ BEGIN INSERT INTO gv1_38_log VALUES (x, y); END $$",
    )
    .await?;
    exec(&mut s, "TRUNCATE gv1_38_log").await?;
    assert_eq!(
      exec_tag(&mut s, "CALL gv1_38_proc(y => 2, x => 1)").await?,
      "CALL"
    );
    assert_eq!(
      cell(&mut s, "SELECT x::text || ',' || y::text FROM gv1_38_log").await?,
      "1,2"
    );
    exec(&mut s, "TRUNCATE gv1_38_log").await?;
    assert_eq!(
      exec_tag(&mut s, "CALL gv1_38_proc(3, y => 4)").await?,
      "CALL"
    );
    assert_eq!(
      cell(
        &mut s,
        "SELECT x::text || ',' || y::text FROM gv1_38_log ORDER BY x DESC LIMIT 1"
      )
      .await?,
      "3,4"
    );
    exec(&mut s, "TRUNCATE gv1_38_log").await?;
    assert_eq!(
      exec_tag(&mut s, "CALL gv1_38_proc(y => 6 + 2, x => 1 + 1)").await?,
      "CALL"
    );
    assert_eq!(
      cell(
        &mut s,
        "SELECT x::text || ',' || y::text FROM gv1_38_log ORDER BY x DESC LIMIT 1"
      )
      .await?,
      "2,8"
    );
    assert_eq!(
      exec_err(&mut s, "CALL gv1_38_proc(nope => 1, x => 2)").await?,
      "42883"
    );
    assert_eq!(
      exec_err(&mut s, "CALL gv1_38_proc(x => 1, x => 2)").await?,
      "42883"
    );
    assert_eq!(
      exec_err(&mut s, "CALL gv1_38_proc(x => 1, 2)").await?,
      "42883"
    );
    Ok::<(), String>(())
  }))?;
  Ok(())
}
