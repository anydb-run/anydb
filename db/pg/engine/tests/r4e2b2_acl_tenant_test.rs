//! Regression coverage for the r4e2b2 scope:
//! - `GRANT ... ALL ... IN SCHEMA` dispatches on the structured AST
//! - `DROP TENANT` tears down the tenant databases and control-plane rows

mod support;

use std::{error, rc::Rc};

use anydb_base::TimeoutBudget;
use anydb_pg_engine::{EmbedSqlSession, auth::auth_lookup};
use anydb_pg_proto::SqlSessionSpi;
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;
use hio_sync::AbortSource;
use support::mock_engine;

type TestResult = Result<(), Box<dyn error::Error>>;

fn diag(error: Box<anydb_pg_err::PgDiag>) -> String {
  format!("{} ({})", error.message, error.sqlstate)
}

#[test]
fn grant_dispatch_consumes_the_structured_scope() {
  let source = include_str!("../src/sql/ddl/acl_owner.rs");
  for needle in [
    "all functions in schema",
    "all tables in schema",
    " in schema ",
  ] {
    assert!(
      !source.contains(needle),
      "GRANT dispatch must not branch on the raw SQL substring {needle:?}"
    );
  }
  assert!(
    source.contains("all_in_schema"),
    "GRANT dispatch must consume the structured all_in_schema family"
  );
}

#[test]
fn drop_tenant_removes_databases_and_metadata() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(mock_engine(&cfg)?);
    let (admin_tenant, admin_db, admin_role) = engine
      .seed("tenant_admin", "admin_db", "admin", Default::default())
      .await?;
    let (victim, victim_db, _victim_role) = engine
      .seed("tenant_victim", "victim_db", "victim", Default::default())
      .await?;
    let mut session = EmbedSqlSession::new(
      Rc::clone(&engine),
      auth_lookup(admin_tenant, admin_db, admin_role).identity,
    );
    session
      .execute_simple(
        "DROP TENANT tenant_victim;",
        TimeoutBudget::empty(),
        &AbortSource::new().token(),
      )
      .await
      .map_err(diag)?;
    let store = engine.tenant_store()?;
    assert!(
      store
        .get_tenant(victim.tenant_id, TimeoutBudget::empty())
        .await?
        .is_none(),
      "DROP TENANT must delete the tenant metadata row"
    );
    assert!(
      engine
        .probe()
        .kv
        .get_database(victim.tenant_id, victim_db.db_id, TimeoutBudget::empty())
        .await?
        .is_none(),
      "DROP TENANT must delete every database of the tenant"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
