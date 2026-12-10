//! `07h1a`: `SET LOCAL SCHEMA ''`, JSON record table functions, named RPC
//! arguments and real `EXPLAIN (FORMAT JSON)` cost fields.

mod support;

use std::{rc::Rc, str::from_utf8};

use anydb_base::{EngineKind, TimeoutBudget, TimeoutCeiling};
use anydb_engine_spi::{EngineAuthSpi, EngineLoginReq};
use anydb_kv_mock::MockTiKvClient;
use anydb_pg_engine::{EmbedSqlSession, PgTenantAuth};
use anydb_pg_proto::{ExecOutput, PgResult, SqlSessionSpi};
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;
use hio_sync::AbortSource;

type TestResult = Result<(), String>;

fn sql<T>(out: PgResult<T>) -> Result<T, String> {
  out.map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))
}

async fn exec(session: &mut EmbedSqlSession<MockTiKvClient>, text: &str) -> Result<(), String> {
  let abort = AbortSource::new();
  let token = abort.token();
  sql(
    session
      .execute_simple(text, TimeoutBudget::empty(), &token)
      .await,
  )?;
  Ok(())
}

async fn exec_err(
  session: &mut EmbedSqlSession<MockTiKvClient>,
  text: &str,
) -> Result<String, String> {
  let abort = AbortSource::new();
  let token = abort.token();
  match session
    .execute_simple(text, TimeoutBudget::empty(), &token)
    .await
  {
    Ok(_) => Err(format!("expected failure: {text}")),
    Err(diag) => Ok(diag.sqlstate.to_owned()),
  }
}

async fn row_li(
  session: &mut EmbedSqlSession<MockTiKvClient>,
  query: &str,
) -> Result<Vec<Vec<Option<String>>>, String> {
  let abort = AbortSource::new();
  let token = abort.token();
  let mut out = sql(
    session
      .execute_simple(query, TimeoutBudget::empty(), &token)
      .await,
  )?;
  let Some(ExecOutput::RowSet(batch)) = out.pop() else {
    return Ok(Vec::new());
  };
  Ok(
    batch
      .row_li
      .iter()
      .map(|row| {
        row
          .iter()
          .map(|cell| {
            cell
              .as_ref()
              .and_then(|raw| from_utf8(raw).ok())
              .map(str::to_owned)
          })
          .collect()
      })
      .collect(),
  )
}

async fn cell(
  session: &mut EmbedSqlSession<MockTiKvClient>,
  query: &str,
) -> Result<String, String> {
  Ok(
    row_li(session, query)
      .await?
      .first()
      .and_then(|row| row.first())
      .and_then(Option::as_deref)
      .unwrap_or_default()
      .to_owned(),
  )
}

async fn login(
  auth: &PgTenantAuth<MockTiKvClient>,
  tenant: &str,
  role: &str,
  db: &str,
) -> Result<anydb_engine_spi::SessionIdentity, String> {
  let abort = AbortSource::new();
  let req = EngineLoginReq {
    engine: EngineKind::Pg,
    role_name: role,
    database_name: db,
    tenant_hint: Some(tenant),
    sni_host: None,
    is_tls: false,
    default_tenant: Some(tenant),
  };
  auth
    .resolve_auth(&req, TimeoutBudget::empty(), &abort.token())
    .await
    .map(|lookup| lookup.identity)
    .map_err(|err| format!("{err:?}"))
}

async fn build() -> Result<EmbedSqlSession<MockTiKvClient>, String> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default()).map_err(|e| e.to_string())?);
  engine
    .seed("h1a", "h1a_db", "admin", TimeoutCeiling::default())
    .await
    .map_err(|e| e.to_string())?;
  let auth = PgTenantAuth::new(Rc::clone(&engine), 0, Some("h1a")).map_err(|e| e.to_string())?;
  let id = login(&auth, "h1a", "admin", "h1a_db").await?;
  Ok(EmbedSqlSession::new(engine, id))
}

#[test]
fn local_schema_empty_clears_and_rolls_back() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut s = build().await?;
    exec(&mut s, "SET SCHEMA 'public'").await?;
    assert_eq!(cell(&mut s, "SHOW search_path").await?, "public");
    exec(&mut s, "BEGIN").await?;
    exec(&mut s, "SET LOCAL SCHEMA ''").await?;
    assert_eq!(cell(&mut s, "SHOW search_path").await?, "");
    exec(&mut s, "ROLLBACK").await?;
    assert_eq!(cell(&mut s, "SHOW search_path").await?, "public");
    assert_eq!(exec_err(&mut s, "SET SCHEMA public").await?, "42601");
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn explain_json_reports_plan_rows() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut s = build().await?;
    let text = cell(&mut s, "EXPLAIN (FORMAT JSON) SELECT 1").await?;
    assert!(text.contains("\"Plan Rows\""), "{text}");
    assert!(text.contains("\"Total Cost\""), "{text}");
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn json_record_functions_map_columns_and_rows() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut s = build().await?;
    let row = row_li(
      &mut s,
      "SELECT a, b FROM json_to_record('{\"a\":1,\"b\":\"x\"}') AS t(a int, b text)",
    )
    .await?;
    assert_eq!(
      row,
      vec![vec![Some(String::from("1")), Some(String::from("x"))]]
    );
    let row = row_li(
      &mut s,
      "SELECT a FROM jsonb_to_recordset('[{\"a\":1},{\"a\":2}]') AS t(a int)",
    )
    .await?;
    assert_eq!(
      row,
      vec![vec![Some(String::from("1"))], vec![Some(String::from("2"))]]
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn json_each_preserves_object_order_and_json_literals() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut s = build().await?;
    let row = row_li(
      &mut s,
      "SELECT key, value FROM json_each('{\"b\":2,\"a\":1}')",
    )
    .await?;
    assert_eq!(
      row,
      vec![
        vec![Some(String::from("b")), Some(String::from("2"))],
        vec![Some(String::from("a")), Some(String::from("1"))],
      ]
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn reg_catalog_casts_resolve_and_render_names() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut s = build().await?;
    assert_eq!(
      cell(&mut s, "SELECT 'pg_class'::regclass::text").await?,
      "pg_class"
    );
    assert_eq!(
      cell(&mut s, "SELECT 'public'::regnamespace::text").await?,
      "public"
    );
    assert_eq!(
      cell(&mut s, "SELECT '{public}'::regnamespace[]::text[]").await?,
      "{public}"
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn named_rpc_arguments_reorder_by_parameter_name() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut s = build().await?;
    exec(
      &mut s,
      "CREATE FUNCTION rpc_add(a int, b int) RETURNS int LANGUAGE sql AS 'SELECT a + b'",
    )
    .await?;
    assert_eq!(cell(&mut s, "SELECT rpc_add(b => 2, a => 40)").await?, "42");
    assert_eq!(
      exec_err(&mut s, "SELECT rpc_add(nope => 1, a => 2)").await?,
      "42883"
    );
    assert_eq!(
      exec_err(&mut s, "SELECT rpc_add(a => 1, 2)").await?,
      "42883"
    );
    Ok::<(), String>(())
  })?;
  Ok(())
}
