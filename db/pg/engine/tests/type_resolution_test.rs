//! Declaration-time type resolution: catalog enums and built-in ranges are
//! accepted, while an unknown name is rejected with `42704` instead of being
//! silently rewritten to `text`.

mod support;

use std::{error, rc::Rc};

use anydb_base::{DatabaseId, TenantId, TimeoutBudget};
use anydb_kv_mock::MockTiKvClient;
use anydb_pg_engine::{EmbedSqlSession, EngineCtx, auth::auth_lookup};
use anydb_pg_err::PgDiag;
use anydb_pg_proto::SqlSessionSpi;
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn error::Error>>;
type Session = (
  Rc<EngineCtx<MockTiKvClient>>,
  EmbedSqlSession<MockTiKvClient>,
  TenantId,
  DatabaseId,
);

async fn new_session() -> Result<Session, Box<dyn error::Error>> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
  let (tenant, database, role) = engine
    .seed("acme", "acme_db", "alice", Default::default())
    .await?;
  let (tenant_id, db_id) = (tenant.tenant_id, database.db_id);
  let auth = auth_lookup(tenant, database, role).identity.clone();
  Ok((
    Rc::clone(&engine),
    EmbedSqlSession::new(engine, auth),
    tenant_id,
    db_id,
  ))
}

async fn run(
  session: &mut EmbedSqlSession<MockTiKvClient>,
  text: &str,
) -> Result<(), Box<dyn error::Error>> {
  let abort = AbortSource::new();
  session
    .execute_simple(text, TimeoutBudget::empty(), &abort.token())
    .await
    .map(|_| ())
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

async fn run_err(
  session: &mut EmbedSqlSession<MockTiKvClient>,
  text: &str,
) -> Result<Box<PgDiag>, String> {
  let abort = AbortSource::new();
  match session
    .execute_simple(text, TimeoutBudget::empty(), &abort.token())
    .await
  {
    Ok(_) => Err(format!("expected query to fail: {text}")),
    Err(diag) => Ok(diag),
  }
}

#[test]
fn unknown_declared_type_is_rejected_and_catalog_types_resolve() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_engine, mut session, _tenant_id, _db_id) = new_session().await?;
    assert_eq!(
      run_err(&mut session, "CREATE TABLE bad_type (x notarealtype)")
        .await?
        .sqlstate,
      "42704"
    );
    // A catalog enum is a valid declaration even though the static map has no
    // entry for its name.
    run(&mut session, "CREATE TYPE mood AS ENUM ('sad', 'ok')").await?;
    run(&mut session, "CREATE TABLE with_enum (m mood)").await?;
    // Built-in ranges are an explicit part of the static map.
    run(&mut session, "CREATE TABLE with_range (r int4range)").await?;
    Ok(())
  })
}
