//! PostgREST schema-cache and response primitives.

#[path = "support/pl_sql.rs"]
mod pl_sql;
mod support;

use std::rc::Rc;

use anydb_base::{EngineKind, TimeoutBudget, TimeoutCeiling};
use anydb_engine_spi::{EngineAuthSpi, EngineLoginReq};
use anydb_kv_mock::MockTiKvClient;
use anydb_pg_engine::{EmbedSqlSession, PgTenantAuth};
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;
use hio_sync::AbortSource;
use pl_sql::{cell_str, exec_all};

type TestResult = Result<(), String>;

const _: () = {
  let _ = pl_sql::exec_err;
};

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
    .seed("postgrest", "main_db", "admin", TimeoutCeiling::default())
    .await
    .map_err(|e| e.to_string())?;
  let auth =
    PgTenantAuth::new(Rc::clone(&engine), 0, Some("postgrest")).map_err(|e| e.to_string())?;
  let admin = login(&auth, "postgrest", "admin", "main_db").await?;
  Ok(EmbedSqlSession::new(engine, admin))
}

async fn cell(
  session: &mut EmbedSqlSession<MockTiKvClient>,
  query: &str,
) -> Result<String, String> {
  cell_str(session, query)
    .await?
    .ok_or_else(|| format!("no row for {query}"))
}

#[test]
fn array_agg_builds_a_real_array() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut session = build().await?;
    assert_eq!(
      cell(
        &mut session,
        "SELECT array_length(array_agg(n), 1) FROM (VALUES (1), (2), (3)) v(n)"
      )
      .await?,
      "3"
    );
    assert_eq!(
      cell(
        &mut session,
        "SELECT (array_agg(n ORDER BY n))[2] FROM (VALUES (2), (1), (3)) v(n)"
      )
      .await?,
      "2"
    );
    assert_eq!(
      cell(
        &mut session,
        "SELECT (array_agg(name ORDER BY name))[1] FROM (VALUES ('b'), ('a')) v(name)"
      )
      .await?,
      "a"
    );
    Ok(())
  })
}

#[test]
fn row_values_render_and_aggregate() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut session = build().await?;
    assert_eq!(
      cell(&mut session, "SELECT row(1, 'a')::text").await?,
      "(1,a)"
    );
    assert_eq!(
      cell(
        &mut session,
        "SELECT t::text FROM (SELECT 1 AS a, 'x' AS b) t"
      )
      .await?,
      "(1,x)"
    );
    assert_eq!(
      cell(
        &mut session,
        "SELECT array_length(array_agg(row(n, n * 2)), 1) \
         FROM (VALUES (1), (2)) v(n)"
      )
      .await?,
      "2"
    );
    Ok(())
  })
}

#[test]
fn catalog_helpers_and_format_lower_correctly() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut session = build().await?;
    assert_eq!(cell(&mut session, "SELECT format('%s', 7)").await?, "7");
    assert_eq!(
      cell(
        &mut session,
        "SELECT format('nextval(%L)', 'pg_class'::regclass)"
      )
      .await?,
      "nextval('pg_class')"
    );
    assert_eq!(
      cell(
        &mut session,
        "SELECT information_schema._pg_char_max_length(1043::oid, 24)"
      )
      .await?,
      "20"
    );
    assert!(
      cell_str(
        &mut session,
        "SELECT information_schema._pg_char_max_length(1043::oid, 2)"
      )
      .await?
      .is_none()
    );
    assert_eq!(
      cell(
        &mut session,
        "SELECT DISTINCT ON (key) replace('abc', 'b', 'x') AS key \
         FROM (SELECT 1) s"
      )
      .await?,
      "axc"
    );
    Ok(())
  })
}

#[test]
fn nested_lateral_reads_two_enclosing_levels() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut session = build().await?;
    exec_all(
      &mut session,
      "CREATE TABLE p (id int4); \
       CREATE TABLE q (v int4); \
       INSERT INTO p VALUES (1); \
       INSERT INTO q VALUES (1), (2);",
    )
    .await?;
    assert_eq!(
      cell(
        &mut session,
        "SELECT x.c FROM p a \
         LEFT JOIN LATERAL ( \
           SELECT c FROM (SELECT count(*) c FROM q b WHERE b.v = a.id) z \
         ) x ON TRUE WHERE a.id = 1"
      )
      .await?,
      "1"
    );
    Ok(())
  })
}

#[test]
fn json_set_returning_functions_expand_in_projection() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut session = build().await?;
    assert_eq!(
      cell(
        &mut session,
        "SELECT count(*) FROM (SELECT json_array_elements('[1, 2]'::json) AS x) s"
      )
      .await?,
      "2"
    );
    assert_eq!(
      cell(
        &mut session,
        "SELECT count(*) FROM (SELECT json_object_keys('{\"a\":1,\"b\":2}'::json) AS k) s"
      )
      .await?,
      "2"
    );
    Ok(())
  })
}

#[test]
fn any_column_privilege_names_every_binder_arm() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let mut session = build().await?;
    exec_all(&mut session, "CREATE TABLE perm_t (id int4);").await?;
    assert_eq!(
      cell(
        &mut session,
        "SELECT has_any_column_privilege('perm_t'::regclass, 'SELECT')"
      )
      .await?,
      "t"
    );
    Ok(())
  })
}
