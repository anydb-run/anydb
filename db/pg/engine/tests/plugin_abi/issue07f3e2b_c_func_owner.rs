//! Regression coverage for the issue 07f3e2b C-function DDL authorization:
//! - the schema owner and a superuser may replace or drop a C function
//! - a role holding `CREATE` on another schema cannot replace or drop it
//! - an unqualified statement resolved through `search_path` cannot bypass the
//!   schema-owner boundary

use std::{
  path::{Path, PathBuf},
  rc::Rc,
};

use anydb_base::TimeoutCeiling;
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, PgOrgAuth};
use anydb_plugin_core::PluginSet;
use auth::login;
use hio::MockRuntime;
use pl_sql::{cell_str, exec_all, exec_err};

use crate::{
  auth, fixture_path, pl_sql,
  support::{self, MockEngine, MockSession, TestPlane},
};

type TestResult = Result<(), String>;

struct Fixture {
  engine: Rc<MockEngine>,
  auth: PgOrgAuth<ScopedMemKvStore, TestPlane>,
  admin: MockSession,
  org: String,
}

/// Builds an engine with the compiled C fixture on its native search path.
async fn build(org: &str) -> Result<Fixture, String> {
  let so_path = fixture_path::fixture_so_path().ok_or_else(|| String::from("missing C fixture"))?;
  let so_path = so_path
    .to_str()
    .ok_or_else(|| String::from("fixture path is not UTF-8"))?
    .to_owned();
  let native_dir: PathBuf = Path::new(&so_path)
    .parent()
    .ok_or_else(|| String::from("fixture path has no parent"))?
    .to_path_buf();
  let engine =
    Rc::new(support::mock_engine(&AnyDbConfig::default()).map_err(|err| err.to_string())?);
  engine
    .apply_plugin_set(&PluginSet::new().with_native_dir(native_dir))
    .map_err(|err| err.to_string())?;
  let _ = engine
    .seed(org, "main_db", "admin", TimeoutCeiling::default())
    .await
    .map_err(|err| err.to_string())?;
  let auth = PgOrgAuth::new(Rc::clone(&engine), Some(org));
  let admin_id = login(&auth, org, "admin", "main_db").await?;
  Ok(Fixture {
    admin: EmbedSqlSession::new(Rc::clone(&engine), admin_id),
    engine,
    auth,
    org: org.to_owned(),
  })
}

async fn session(
  engine: &Rc<MockEngine>,
  auth: &PgOrgAuth<ScopedMemKvStore, TestPlane>,
  org: &str,
  role: &str,
) -> Result<MockSession, String> {
  let id = login(auth, org, role, "main_db").await?;
  Ok(EmbedSqlSession::new(Rc::clone(engine), id))
}

const ROLE_SETUP: &str = r#"
CREATE ROLE alice LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;
CREATE ROLE bob LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;
GRANT CONNECT ON DATABASE main_db TO alice, bob;
CREATE SCHEMA c_s;
CREATE SCHEMA bypass_s;
ALTER SCHEMA c_s OWNER TO alice;
ALTER SCHEMA bypass_s OWNER TO bob;
GRANT USAGE, CREATE ON SCHEMA c_s TO bob;
"#;

fn c_func_sql(schema: &str, so_path: &str) -> String {
  format!(
    "CREATE OR REPLACE FUNCTION {schema}.c_probe(int4, int4) RETURNS int4 AS '{so_path}', 'add_mul' LANGUAGE C STRICT"
  )
}

fn c_func_unqualified_sql(so_path: &str) -> String {
  format!(
    "CREATE OR REPLACE FUNCTION c_probe(int4, int4) RETURNS int4 AS '{so_path}', 'add_mul' LANGUAGE C STRICT"
  )
}

#[test]
fn c_function_ddl_uses_schema_owner_boundary() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(Box::pin(async {
    let org = "rev07f3e2b_cfunc";
    let f = build(org).await?;
    let mut admin = f.admin;
    exec_all(&mut admin, ROLE_SETUP).await?;
    let so_path = fixture_path::fixture_so_path()
      .and_then(|path| path.to_str().map(str::to_owned))
      .ok_or_else(|| String::from("missing C fixture"))?;
    let mut alice = session(&f.engine, &f.auth, org, "alice").await?;
    // Non-superuser roles cannot create C functions even in their own schema (GV6_65).
    assert_eq!(
      exec_err(&mut alice, &c_func_sql("c_s", &so_path)).await?,
      "42501"
    );
    exec_all(&mut admin, &c_func_sql("c_s", &so_path)).await?;
    let baseline = cell_str(&mut admin, "SELECT c_probe(2, 3);")
      .await?
      .ok_or_else(|| String::from("c_probe returned no row"))?;

    let mut bob = session(&f.engine, &f.auth, &f.org, "bob").await?;
    // Bob owns `bypass_s`, so without superuser or schema ownership his
    // qualified/unqualified C-function DDL must be rejected.
    assert_eq!(
      exec_err(&mut bob, &c_func_sql("bypass_s", &so_path)).await?,
      "42501"
    );
    // An unqualified replace resolves the target schema from `search_path`.
    exec_all(&mut bob, "SET search_path = bypass_s, c_s;").await?;
    assert_eq!(
      exec_err(&mut bob, &c_func_unqualified_sql(&so_path)).await?,
      "42501"
    );
    // An unqualified drop resolves the first schema that holds the function.
    assert_eq!(
      exec_err(&mut bob, "DROP FUNCTION c_probe(int4, int4);").await?,
      "42501"
    );
    assert_eq!(
      cell_str(&mut admin, "SELECT c_probe(2, 3);")
        .await?
        .as_deref(),
      Some(baseline.as_str())
    );

    // Superuser maintenance replace keeps the function usable while non-superuser
    // schema owner replacement remains denied.
    exec_all(&mut admin, &c_func_sql("c_s", &so_path)).await?;
    assert_eq!(
      exec_err(&mut alice, &c_func_sql("c_s", &so_path)).await?,
      "42501"
    );
    assert_eq!(
      cell_str(&mut admin, "SELECT c_probe(2, 3);")
        .await?
        .as_deref(),
      Some(baseline.as_str())
    );

    // Bob's drop attempt is denied; schema owner Alice drops cleanly.
    assert_eq!(
      exec_err(&mut bob, "DROP FUNCTION c_s.c_probe(int4, int4);").await?,
      "42501"
    );
    exec_all(&mut alice, "DROP FUNCTION c_s.c_probe(int4, int4);").await?;
    assert_eq!(
      exec_err(&mut admin, "SELECT c_probe(2, 3);").await?,
      "42883"
    );

    // A superuser may recreate and drop the function.
    exec_all(&mut admin, &c_func_sql("c_s", &so_path)).await?;
    exec_all(&mut admin, "DROP FUNCTION c_s.c_probe(int4, int4);").await?;
    assert_eq!(
      exec_err(&mut admin, "SELECT c_probe(2, 3);").await?,
      "42883"
    );
    Ok::<(), String>(())
  }))?;
  Ok(())
}

#[test]
fn qualified_c_function_creates_with_empty_search_path() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(Box::pin(async {
    let org = "rev07f3e2c_cfunc";
    let f = build(org).await?;
    let mut admin = f.admin;
    exec_all(&mut admin, "CREATE SCHEMA c_s;").await?;
    let so_path = fixture_path::fixture_so_path()
      .and_then(|path| path.to_str().map(str::to_owned))
      .ok_or_else(|| String::from("missing C fixture"))?;
    exec_all(&mut admin, "SET search_path = '';").await?;
    exec_all(&mut admin, &c_func_sql("c_s", &so_path)).await?;
    // The explicit schema owns the routine, so dropping it by that name works
    // even though `search_path` selects nothing.
    exec_all(&mut admin, "DROP FUNCTION c_s.c_probe(int4, int4);").await?;
    // An unqualified target still needs a selected schema.
    assert_eq!(
      exec_err(&mut admin, &c_func_unqualified_sql(&so_path)).await?,
      "3F000"
    );
    Ok::<(), String>(())
  }))?;
  Ok(())
}
