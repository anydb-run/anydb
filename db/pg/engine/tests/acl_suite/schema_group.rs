//! Multiple application schemas share one existing database and ordinary SQL roles.

use std::{error, rc::Rc};

use anydb_base::{DatabaseId, SchemaId, TimeoutCeiling};
use anydb_catalog::CatalogInvalidation;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, PgOrgAuth};
use anydb_rel_sys::{CredentialRow, GrantRow};
use anydb_spi_rel::{RelIndex, RelRow, RelTxn, ShardKey};
use anydb_spi_type::{Datum, EngineId, IndexId};
use hio::MockRuntime;
use hio_chan::mpmc;

use super::login;
use crate::{
  pl_sql::{cell_str, exec_all, exec_err},
  support::{MockEngine, MockSession as Session, SimEngine, mock_engine},
};

type Engine = Rc<MockEngine>;
type TestResult = Result<(), Box<dyn error::Error>>;

async fn connect(engine: &Engine, user: &str) -> Result<Session, String> {
  let auth = PgOrgAuth::new(Rc::clone(engine), Some("acme"));
  let identity = login(&auth, "acme", user, "app").await?;
  Ok(EmbedSqlSession::new(Rc::clone(engine), identity))
}

async fn setup() -> Result<(Engine, Session), Box<dyn error::Error>> {
  let engine = Rc::new(mock_engine(&AnyDbConfig::default())?);
  engine
    .seed("acme", "app", "admin", TimeoutCeiling::default())
    .await?;
  let mut admin = connect(&engine, "admin").await?;
  exec_all(
    &mut admin,
    "
    REVOKE CONNECT, TEMPORARY ON DATABASE app FROM PUBLIC;
    REVOKE CREATE ON SCHEMA public FROM PUBLIC;
    CREATE ROLE alice LOGIN;
    CREATE ROLE bob LOGIN;
    CREATE ROLE carol LOGIN;
    GRANT CONNECT ON DATABASE app TO alice, bob, carol;
  ",
  )
  .await?;
  for site in ["site_1", "site_2"] {
    exec_all(&mut admin, &format!("
      CREATE SCHEMA {site};
      CREATE ROLE {site}_read NOLOGIN;
      CREATE ROLE {site}_write NOLOGIN;
      CREATE TABLE {site}.app_user (id u64 PRIMARY KEY, name varchar(255) NOT NULL);
      INSERT INTO {site}.app_user VALUES ('1','{site}');
      GRANT USAGE ON SCHEMA {site} TO {site}_read, {site}_write;
      GRANT SELECT ON ALL TABLES IN SCHEMA {site} TO {site}_read;
      GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA {site} TO {site}_write;
      ALTER DEFAULT PRIVILEGES IN SCHEMA {site} GRANT SELECT ON TABLES TO {site}_read;
      ALTER DEFAULT PRIVILEGES IN SCHEMA {site} GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO {site}_write;
      CREATE TABLE {site}.app_event (id u64 PRIMARY KEY, name varchar(255) NOT NULL);
      INSERT INTO {site}.app_event VALUES ('1','{site}');
    ")).await?;
  }
  exec_all(
    &mut admin,
    "
    GRANT site_1_write TO alice;
    GRANT site_1_read TO bob;
    GRANT site_2_write TO carol;
  ",
  )
  .await?;
  Ok((engine, admin))
}

#[test]
fn application_schemas_isolate_existing_and_future_tables() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let (engine, mut admin) = setup().await?;
    let peer = Rc::new(engine.clone_core(&AnyDbConfig::default())?);
    let mut alice = connect(&peer, "alice").await?;
    let mut bob = connect(&peer, "bob").await?;
    let mut carol = connect(&peer, "carol").await?;
    for table in ["app_user", "app_event"] {
      let target = format!("site_1.{table}");
      let sql = format!("SELECT name FROM {target} WHERE id='1'");
      assert_eq!(cell_str(&mut bob, &sql).await?.as_deref(), Some("site_1"));
      assert_eq!(exec_err(&mut carol, &sql).await?, "42501");
      let other = format!("SELECT name FROM site_2.{table} WHERE id='1'");
      assert_eq!(
        cell_str(&mut carol, &other).await?.as_deref(),
        Some("site_2")
      );
      assert_eq!(exec_err(&mut alice, &other).await?, "42501");
      for stmt in [
        format!("INSERT INTO {target} VALUES ('2','guest')"),
        format!("UPDATE {target} SET name='changed' WHERE id='2'"),
        format!("DELETE FROM {target} WHERE id='2'"),
      ] {
        assert_eq!(exec_err(&mut bob, &stmt).await?, "42501", "{stmt}");
        assert_eq!(exec_err(&mut carol, &stmt).await?, "42501", "{stmt}");
        exec_all(&mut alice, &stmt).await?;
      }
      assert_eq!(cell_str(&mut alice, &sql).await?.as_deref(), Some("site_1"));
    }
    for sql in [
      "CREATE TABLE site_1.bad (id u64 PRIMARY KEY)",
      "ALTER TABLE site_1.app_user ADD COLUMN invalid text",
      "CREATE TEMP TABLE bad (id u64 PRIMARY KEY)",
      "CREATE SCHEMA stray",
      "DROP TABLE site_1.app_user",
    ] {
      assert_eq!(exec_err(&mut alice, sql).await?, "42501", "{sql}");
    }
    exec_all(
      &mut admin,
      "REVOKE site_1_write FROM alice; REVOKE CONNECT ON DATABASE app FROM bob",
    )
    .await?;
    let fresh = Rc::new(engine.clone_core(&AnyDbConfig::default())?);
    let mut alice = connect(&fresh, "alice").await?;
    assert_eq!(
      exec_err(&mut alice, "SELECT * FROM site_1.app_user").await?,
      "42501"
    );
    assert!(connect(&fresh, "bob").await.is_err());
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn login_search_path_uses_database_scoped_default() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let (engine, mut admin) = setup().await?;
    exec_all(
      &mut admin,
      "
      ALTER ROLE alice IN DATABASE app SET search_path TO site_1, public;
      ALTER ROLE carol IN DATABASE app SET search_path TO site_2, public;
    ",
    )
    .await?;
    let peer = Rc::new(engine.clone_core(&AnyDbConfig::default())?);
    for (user, site) in [("alice", "site_1"), ("carol", "site_2")] {
      let mut session = connect(&peer, user).await?;
      let sql = "SELECT name FROM app_user WHERE id='1'";
      assert_eq!(cell_str(&mut session, sql).await?.as_deref(), Some(site));
      exec_all(&mut session, "SET search_path TO public; RESET search_path").await?;
      assert_eq!(cell_str(&mut session, sql).await?.as_deref(), Some(site));
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn defaults_merge_by_setting_and_reset_by_scope() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let (engine, mut admin) = setup().await?;
    exec_all(
      &mut admin,
      r#"
      ALTER ROLE alice SET search_path TO "Fallback", public;
      ALTER ROLE alice IN DATABASE app SET role TO site_1_write;
      ALTER ROLE alice IN DATABASE app SET search_path TO site_1, public;
    "#,
    )
    .await?;
    let mut session = connect(&engine, "alice").await?;
    assert_eq!(
      cell_str(&mut session, "SELECT current_user")
        .await?
        .as_deref(),
      Some("site_1_write")
    );
    assert_eq!(
      cell_str(&mut session, "SHOW search_path").await?.as_deref(),
      Some("site_1, public")
    );
    exec_all(
      &mut admin,
      "ALTER ROLE alice IN DATABASE app RESET search_path",
    )
    .await?;
    exec_all(&mut session, "SET search_path TO public; RESET ALL").await?;
    assert_eq!(
      cell_str(&mut session, "SHOW search_path").await?.as_deref(),
      Some("site_1, public")
    );
    let peer = Rc::new(engine.clone_core(&AnyDbConfig::default())?);
    let mut changed = connect(&peer, "alice").await?;
    assert_eq!(
      cell_str(&mut changed, "SELECT current_user")
        .await?
        .as_deref(),
      Some("site_1_write")
    );
    assert_eq!(
      cell_str(&mut changed, "SHOW search_path").await?.as_deref(),
      Some(r#""Fallback", public"#)
    );
    exec_all(
      &mut admin,
      "
      ALTER ROLE alice IN DATABASE app SET search_path TO site_1, public;
      ALTER ROLE alice IN DATABASE app RESET role;
    ",
    )
    .await?;
    let peer = Rc::new(engine.clone_core(&AnyDbConfig::default())?);
    let mut changed = connect(&peer, "alice").await?;
    assert_eq!(
      cell_str(&mut changed, "SELECT current_user")
        .await?
        .as_deref(),
      Some("alice")
    );
    assert_eq!(
      cell_str(&mut changed, "SHOW search_path").await?.as_deref(),
      Some("site_1, public")
    );
    exec_all(&mut admin, "ALTER ROLE alice IN DATABASE app RESET ALL").await?;
    let mut reset = connect(&engine, "alice").await?;
    assert_eq!(
      cell_str(&mut reset, "SHOW search_path").await?.as_deref(),
      Some(r#""Fallback", public"#)
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn login_defaults_preserve_credentials_and_grants() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let (engine, mut admin) = setup().await?;
    exec_all(&mut admin, "ALTER ROLE admin PASSWORD 'fixture-only'").await?;
    let tenant = admin.auth().tenant_id;
    let role = admin.auth().principal_id.get();
    let read = async || {
      let txn = engine
        .rel_catalog()
        .begin(
          tenant,
          DatabaseId::new(0),
          SchemaId::new(0),
          CredentialRow::TABLE,
        )
        .await?;
      let credential = txn
        .lookup(
          CredentialRow::TABLE,
          &ShardKey::from_u64(tenant.get()),
          IndexId::new(1),
          &[
            Datum::Uint8(tenant.get()),
            Datum::Uint8(role),
            Datum::Uint2(EngineId::PG.get()),
          ],
        )
        .await?;
      let grant = GrantRow::lookup(&txn, tenant.get(), None, role)
        .await?
        .ok_or("missing admin grant")?;
      txn.rollback().await?;
      Ok::<_, Box<dyn error::Error>>((credential, grant))
    };
    let before = read().await?;
    assert_eq!(before.0.len(), 1);
    for sql in [
      "ALTER ROLE admin SET search_path TO public",
      "ALTER ROLE admin IN DATABASE app SET role TO site_1_write",
      "ALTER ROLE admin IN DATABASE app RESET ALL",
      "ALTER ROLE admin RESET search_path",
      "ALTER ROLE admin RESET ALL",
    ] {
      exec_all(&mut admin, sql).await?;
      assert_eq!(read().await?, before, "{sql}");
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn scoped_reset_is_local_and_reaches_warm_login_cache() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let (engine, mut admin) = setup().await?;
    exec_all(
      &mut admin,
      "
      ALTER ROLE alice SET search_path TO public;
      ALTER ROLE alice IN DATABASE app SET search_path TO site_1;
      ALTER ROLE alice IN DATABASE app SET role TO site_1_write;
    ",
    )
    .await?;
    let peer = Rc::new(engine.clone_core(&AnyDbConfig::default())?);
    let mut before = connect(&peer, "alice").await?;
    assert_eq!(
      cell_str(&mut before, "SHOW search_path").await?.as_deref(),
      Some("site_1")
    );
    let mut alice = connect(&engine, "alice").await?;
    exec_all(&mut alice, "RESET ROLE").await?;
    let (tx, rx) = mpmc::bounded_async::<CatalogInvalidation>(8);
    engine.set_invalidation_tx(tx);
    exec_all(&mut alice, "ALTER ROLE alice IN DATABASE app RESET ALL").await?;
    let msg = rx
      .try_recv()
      .map_err(|_| "missing role setting invalidation")?;
    assert_eq!(
      msg,
      CatalogInvalidation::schema(admin.auth().tenant_id.get(), 0, 0)
    );
    peer.apply_invalidation(msg);
    let mut after = connect(&peer, "alice").await?;
    assert_eq!(
      cell_str(&mut after, "SHOW search_path").await?.as_deref(),
      Some("public")
    );
    assert_eq!(
      cell_str(&mut after, "SELECT current_user")
        .await?
        .as_deref(),
      Some("alice")
    );
    for sql in [
      "ALTER ROLE alice IN DATABASE app SET statement_timeout TO '2s'",
      "ALTER ROLE alice IN DATABASE app RESET transaction_timeout",
      "ALTER ROLE alice IN DATABASE app SET lock_timeout TO DEFAULT",
      "ALTER ROLE alice IN DATABASE app RESET idle_session_timeout",
      "ALTER ROLE alice IN DATABASE app RESET idle_in_transaction_session_timeout",
    ] {
      assert_eq!(exec_err(&mut admin, sql).await?, "0A000", "{sql}");
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
