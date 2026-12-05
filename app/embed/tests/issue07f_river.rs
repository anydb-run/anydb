//! Regression tests for the River job queue compatibility surface.

use std::{error, rc::Rc};

use anydb::{AnyDbConfig, EmbedSqlSession, EngineCtx};
use anydb_base::{TimeoutBudget, TimeoutCeiling};
use anydb_pg_spi::{AuthLookup, ExecOutput, RowBatch, SessionAuth, SqlSessionSpi};
use hio::MockRuntime;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn error::Error>>;

async fn new_session() -> Result<(Rc<EngineCtx>, EmbedSqlSession), Box<dyn error::Error>> {
  let engine = Rc::new(EngineCtx::new_mock(&AnyDbConfig::default())?);
  let (tenant, database, role) = engine
    .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
    .await?;
  let auth = SessionAuth::new(&AuthLookup::new(tenant, database, role));
  let session = EmbedSqlSession::new(Rc::clone(&engine), auth);
  Ok((engine, session))
}

async fn run_sql<'a>(
  session: &'a mut EmbedSqlSession,
  text: &str,
) -> Result<RowBatch<'a>, Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let mut out = session
    .execute_simple(text, TimeoutBudget::new(None, None, None), &abort.token())
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
  let output = out
    .pop()
    .ok_or_else(|| Box::<dyn error::Error>::from("statement produced no output"))?;
  match output {
    ExecOutput::RowSet(batch) => Ok(batch),
    ExecOutput::Command { cmd_tag } => Ok(RowBatch {
      col_li: Vec::new(),
      row_li: Vec::new(),
      cmd_tag,
      suspended: false,
    }),
    _ => Err(Box::<dyn error::Error>::from("unexpected COPY output")),
  }
}

fn cell_text(out: &RowBatch<'_>, row: usize, col: usize) -> String {
  let bytes = out.row_li[row][col].unwrap_or_default();
  String::from_utf8_lossy(bytes).into_owned()
}

#[test]
fn do_block_quoted_language_and_scalar_subquery() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session) = new_session().await?;
    run_sql(&mut session, "CREATE TABLE river_do_probe (id int8 PRIMARY KEY)").await?;
    run_sql(
      &mut session,
      "DO\n$body$\nBEGIN\n  IF (SELECT to_regclass('public.river_do_probe') IS NOT NULL) THEN\n    ALTER TABLE public.river_do_probe RENAME TO river_do_probe_old;\n  END IF;\nEND;\n$body$\nLANGUAGE 'plpgsql';",
    )
    .await?;
    let renamed = run_sql(
      &mut session,
      "SELECT to_regclass('public.river_do_probe_old')",
    )
    .await?;
    assert_eq!(renamed.row_li.len(), 1);
    assert!(renamed.row_li[0][0].is_some(), "DO body did not rename");
    Ok(())
  })
}

#[test]
fn do_block_creates_and_drops_tables() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session) = new_session().await?;
    run_sql(
      &mut session,
      "DO $body$ BEGIN CREATE TABLE river_ddl_probe (id int8 PRIMARY KEY); INSERT INTO river_ddl_probe VALUES (1); DROP TABLE river_ddl_probe; END $body$ LANGUAGE 'plpgsql';",
    )
    .await?;
    let gone = run_sql(&mut session, "SELECT to_regclass('public.river_ddl_probe')").await?;
    assert!(
      gone.row_li[0][0].is_none(),
      "DO body did not drop the table"
    );
    Ok(())
  })
}

#[test]
fn unnest_projects_one_row_per_element() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session) = new_session().await?;
    let out = run_sql(
      &mut session,
      "SELECT unnest(ARRAY[10, 20, 30]::int4[]) AS value",
    )
    .await?;
    let value_li: Vec<String> = (0..out.row_li.len())
      .map(|row| cell_text(&out, row, 0))
      .collect();
    assert_eq!(value_li, vec!["10", "20", "30"]);
    Ok(())
  })
}

#[test]
fn array_columns_round_trip_concrete_types() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session) = new_session().await?;
    run_sql(
      &mut session,
      "CREATE TABLE river_array_probe (tags varchar(255)[], errors jsonb[])",
    )
    .await?;
    run_sql(
      &mut session,
      "INSERT INTO river_array_probe VALUES (ARRAY['a','b']::varchar(255)[], ARRAY['{}'::jsonb])",
    )
    .await?;
    let out = run_sql(
      &mut session,
      "SELECT tags::text, array_length(errors, 1) FROM river_array_probe",
    )
    .await?;
    assert_eq!(cell_text(&out, 0, 0), "{a,b}");
    assert_eq!(cell_text(&out, 0, 1), "1");
    let appended = run_sql(
      &mut session,
      "SELECT array_append(errors, '{\"e\":1}'::jsonb)::text FROM river_array_probe",
    )
    .await?;
    assert_eq!(cell_text(&appended, 0, 0), "{\"{}\",\"{\\\"e\\\":1}\"}");
    Ok(())
  })
}

#[test]
fn alter_column_default_applies_to_omitted_columns() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session) = new_session().await?;
    run_sql(
      &mut session,
      "CREATE TABLE river_default_probe (id int8, name text)",
    )
    .await?;
    run_sql(
      &mut session,
      "ALTER TABLE river_default_probe ALTER COLUMN name SET DEFAULT 'default'",
    )
    .await?;
    run_sql(
      &mut session,
      "INSERT INTO river_default_probe (id) VALUES (1)",
    )
    .await?;
    let out = run_sql(&mut session, "SELECT name FROM river_default_probe").await?;
    assert_eq!(cell_text(&out, 0, 0), "default");
    Ok(())
  })
}

#[test]
fn make_interval_nextval_and_bits() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session) = new_session().await?;
    run_sql(
      &mut session,
      "CREATE TABLE river_seq_probe (id bigserial PRIMARY KEY)",
    )
    .await?;
    let out = run_sql(
      &mut session,
      "SELECT nextval('public.river_seq_probe_id_seq'::regclass), 1::bit(8)::text, get_bit(1::bit(8), 7), (now() + make_interval(secs => 60)) > now()",
    )
    .await?;
    assert_eq!(cell_text(&out, 0, 0), "1");
    assert_eq!(cell_text(&out, 0, 1), "00000001");
    assert_eq!(cell_text(&out, 0, 2), "1");
    assert_eq!(cell_text(&out, 0, 3), "t");
    Ok(())
  })
}

#[test]
fn jsonb_exists_and_concat() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session) = new_session().await?;
    let out = run_sql(
      &mut session,
      "SELECT '{\"a\":1}'::jsonb ? 'a', ('{\"a\":1}'::jsonb || '{\"b\":2}'::jsonb)::text",
    )
    .await?;
    assert_eq!(cell_text(&out, 0, 0), "t");
    assert_eq!(cell_text(&out, 0, 1), "{\"a\":1,\"b\":2}");
    Ok(())
  })
}
