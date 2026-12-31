//! Session role transitions: the login `BYPASSRLS` baseline survives a startup
//! role, and `SET LOCAL ROLE` rollback keeps `SHOW role` consistent.

use std::rc::Rc;

use anydb_base::TimeoutCeiling;
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, PgOrgAuth};
use hio::MockRuntime;

use super::login;
use crate::{
  pl_sql::{cell_str, exec_all, exec_err},
  support::{MockEngine, MockSession, TestPlane, mock_engine},
};

type TestResult = Result<(), String>;

const ORG: &str = "rev07f3e3_session_role";

type Fixture = (
  Rc<MockEngine>,
  MockSession,
  PgOrgAuth<ScopedMemKvStore, TestPlane>,
);

async fn build() -> Result<Fixture, String> {
  let engine = Rc::new(mock_engine(&AnyDbConfig::default()).map_err(|e| e.to_string())?);
  engine
    .seed(ORG, "main_db", "admin", TimeoutCeiling::default())
    .await
    .map_err(|e| e.to_string())?;
  let auth = PgOrgAuth::new(Rc::clone(&engine), Some(ORG));
  let admin_id = login(&auth, ORG, "admin", "main_db").await?;
  let admin = EmbedSqlSession::new(Rc::clone(&engine), admin_id);
  Ok((engine, admin, auth))
}

#[test]
fn reset_role_and_set_role_none_drop_the_startup_bypass() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(Box::pin(async {
    let (engine, mut admin, auth) = build().await?;
    exec_all(
      &mut admin,
      r#"
      CREATE TABLE rls_t (id int8 PRIMARY KEY);
      INSERT INTO rls_t VALUES (1), (2), (3);
      ALTER TABLE rls_t ENABLE ROW LEVEL SECURITY;
      CREATE POLICY p_sel ON rls_t FOR SELECT USING (id > 1);
      CREATE ROLE bp BYPASSRLS NOLOGIN;
      CREATE ROLE sess_u LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;
      GRANT CONNECT ON DATABASE main_db TO sess_u;
      GRANT USAGE ON SCHEMA public TO sess_u;
      GRANT SELECT ON rls_t TO bp;
      GRANT bp TO sess_u;
      ALTER ROLE sess_u SET role = bp;
      "#,
    )
    .await?;

    let sess_id = login(&auth, ORG, "sess_u", "main_db").await?;
    let mut sess = EmbedSqlSession::new(Rc::clone(&engine), sess_id);
    // The startup role bypasses RLS and sees every row.
    assert_eq!(
      cell_str(&mut sess, "SELECT count(*) FROM rls_t")
        .await?
        .as_deref(),
      Some("3")
    );
    exec_all(&mut sess, "SET ROLE NONE").await?;
    assert_eq!(
      cell_str(&mut sess, "SELECT current_user").await?.as_deref(),
      Some("sess_u")
    );
    assert_eq!(
      cell_str(&mut sess, "SELECT count(*) FROM rls_t")
        .await?
        .as_deref(),
      Some("2"),
      "SET ROLE NONE must restore the login role's row-security visibility"
    );

    exec_all(&mut sess, "SET ROLE bp").await?;
    assert_eq!(
      cell_str(&mut sess, "SELECT count(*) FROM rls_t")
        .await?
        .as_deref(),
      Some("3")
    );
    exec_all(&mut sess, "RESET ROLE").await?;
    assert_eq!(
      cell_str(&mut sess, "SELECT count(*) FROM rls_t")
        .await?
        .as_deref(),
      Some("2"),
      "RESET ROLE must fall back to the login role's BYPASSRLS privilege"
    );
    Ok(())
  }))
}

#[test]
fn set_local_role_rollback_restores_show_role() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(Box::pin(async {
    let (_engine, mut admin, _auth) = build().await?;
    let setting = "SELECT current_setting('is_superuser')";
    assert_eq!(cell_str(&mut admin, setting).await?.as_deref(), Some("on"));
    for sql in [
      "SET is_superuser = off",
      "SET is_superuser = DEFAULT",
      "RESET is_superuser",
      "SELECT set_config('is_superuser', 'off', false)",
    ] {
      assert_eq!(exec_err(&mut admin, sql).await?, "55P02", "{sql}");
    }
    exec_all(&mut admin, "CREATE ROLE local_r NOLOGIN").await?;
    exec_all(&mut admin, "BEGIN").await?;
    exec_all(&mut admin, "SET LOCAL ROLE local_r").await?;
    assert_eq!(cell_str(&mut admin, setting).await?.as_deref(), Some("off"));
    assert_eq!(
      cell_str(&mut admin, "SHOW is_superuser").await?.as_deref(),
      Some("off")
    );
    assert_eq!(
      cell_str(&mut admin, "SHOW role").await?.as_deref(),
      Some("local_r")
    );
    exec_all(&mut admin, "ROLLBACK").await?;
    assert_eq!(cell_str(&mut admin, setting).await?.as_deref(), Some("on"));
    assert_eq!(
      cell_str(&mut admin, "SHOW role").await?.as_deref(),
      Some(""),
      "ROLLBACK must restore the previous SHOW role value"
    );
    assert_eq!(
      cell_str(&mut admin, "SELECT current_user")
        .await?
        .as_deref(),
      Some("admin")
    );
    Ok(())
  }))
}

#[test]
fn definer_keeps_outer_role_setting() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(Box::pin(async {
    let (_engine, mut admin, _auth) = build().await?;
    exec_all(
      &mut admin,
      r#"
      CREATE ROLE reporter NOLOGIN;
      CREATE FUNCTION role_probe() RETURNS text LANGUAGE sql SECURITY DEFINER
        AS $$ SELECT current_setting('is_superuser') $$;
      GRANT USAGE ON SCHEMA public TO reporter;
      GRANT EXECUTE ON FUNCTION role_probe() TO reporter;
      "#,
    )
    .await?;
    exec_all(&mut admin, "SELECT set_config('role', 'reporter', false)").await?;
    let setting = "SELECT current_setting('is_superuser')";
    assert_eq!(cell_str(&mut admin, setting).await?.as_deref(), Some("off"));
    assert_eq!(
      cell_str(&mut admin, "SELECT role_probe()")
        .await?
        .as_deref(),
      Some("off")
    );
    exec_all(&mut admin, "RESET ROLE").await?;
    assert_eq!(cell_str(&mut admin, setting).await?.as_deref(), Some("on"));
    Ok(())
  }))
}

#[test]
fn readonly_identity_setting_is_per_session_and_read_only() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(Box::pin(async {
    let (engine, mut admin, auth) = build().await?;
    exec_all(
      &mut admin,
      r#"
      CREATE ROLE plain_u LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;
      GRANT CONNECT ON DATABASE main_db TO plain_u;
      GRANT USAGE ON SCHEMA public TO plain_u;
      "#,
    )
    .await?;
    let setting_li = [
      "SELECT current_setting('Is_SuperUser')",
      "SHOW Is_SuperUser",
    ];
    for sql in setting_li {
      assert_eq!(
        cell_str(&mut admin, sql).await?.as_deref(),
        Some("on"),
        "{sql}"
      );
    }
    let plain_id = login(&auth, ORG, "plain_u", "main_db").await?;
    let mut plain = EmbedSqlSession::new(Rc::clone(&engine), plain_id);
    for sql in setting_li {
      assert_eq!(
        cell_str(&mut plain, sql).await?.as_deref(),
        Some("off"),
        "{sql}"
      );
    }
    let reject_li = [
      "SET is_superuser = on",
      "SET Is_SuperUser = DEFAULT",
      "RESET Is_SuperUser",
      "SELECT set_config('Is_SuperUser', 'on', false)",
    ];
    for session in [&mut admin, &mut plain] {
      for sql in reject_li {
        assert_eq!(exec_err(session, sql).await?, "55P02", "{sql}");
      }
    }
    // A role switch only changes the connection that issued it, and a fresh
    // login derives the setting from its own login role again.
    exec_all(&mut admin, "SET ROLE plain_u").await?;
    let setting = "SELECT current_setting('is_superuser')";
    assert_eq!(cell_str(&mut admin, setting).await?.as_deref(), Some("off"));
    assert_eq!(
      cell_str(&mut plain, setting).await?.as_deref(),
      Some("off"),
      "sibling session must keep its own setting"
    );
    let fresh_admin_id = login(&auth, ORG, "admin", "main_db").await?;
    let mut fresh_admin = EmbedSqlSession::new(Rc::clone(&engine), fresh_admin_id);
    assert_eq!(
      cell_str(&mut fresh_admin, setting).await?.as_deref(),
      Some("on"),
      "reconnect must not inherit another session's role switch"
    );
    exec_all(&mut admin, "RESET ROLE").await?;
    assert_eq!(cell_str(&mut admin, setting).await?.as_deref(), Some("on"));
    Ok(())
  }))
}
