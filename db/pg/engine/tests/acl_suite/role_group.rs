//! Exercise the per-database role groups used by the JS provisioning driver.

use std::{error, rc::Rc};

use anydb_base::TimeoutCeiling;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, PgOrgAuth};
use hio::MockRuntime;

use super::login;
use crate::{
  pl_sql::{cell_str, exec_all, exec_err},
  support::{MockEngine, MockSession as Session, SimEngine, TestPlane, mock_engine},
};

type Engine = Rc<MockEngine>;
type TestResult = Result<(), Box<dyn error::Error>>;

async fn connect(engine: &Engine, user: &str, db: &str) -> Result<Session, String> {
  let auth = PgOrgAuth::new(Rc::clone(engine), Some("acme"));
  let identity = login(&auth, "acme", user, db).await?;
  Ok(EmbedSqlSession::new(Rc::clone(engine), identity))
}

async fn provision(engine: &Engine, admin: &mut Session, db: &str, id: u64) -> TestResult {
  let group = format!("srv_d_{id}");
  exec_all(
    admin,
    &format!(
      "
    CREATE ROLE {group}_owner NOLOGIN;
    CREATE ROLE {group}_read NOLOGIN;
    CREATE ROLE {group}_write NOLOGIN;
    CREATE DATABASE {db} OWNER {group}_owner ALLOW_CONNECTIONS false;
  "
    ),
  )
  .await?;
  assert!(connect(engine, "admin", db).await.is_err());
  exec_all(
    admin,
    &format!(
      "
    REVOKE ALL ON DATABASE {db} FROM PUBLIC;
    GRANT TEMPORARY ON DATABASE {db} TO {group}_write;
    ALTER DATABASE {db} ALLOW_CONNECTIONS true;
  "
    ),
  )
  .await?;
  let mut setup = connect(engine, "admin", db).await?;
  exec_all(&mut setup, &format!("
    BEGIN;
    CREATE EXTENSION IF NOT EXISTS anydb_pgext SCHEMA public;
    REVOKE CREATE ON SCHEMA public FROM PUBLIC;
    GRANT CREATE, USAGE ON SCHEMA public TO {group}_write;
    GRANT USAGE ON SCHEMA public TO {group}_read;
    ALTER DEFAULT PRIVILEGES FOR ROLE {group}_write IN SCHEMA public GRANT SELECT ON TABLES TO {group}_read;
    GRANT SELECT ON ALL TABLES IN SCHEMA public TO {group}_read;
    SET LOCAL ROLE {group}_write;
    CREATE TEMP TABLE srv_check (id u64 PRIMARY KEY) ON COMMIT DROP;
    INSERT INTO srv_check VALUES ('18446744073709551615');
  ")).await?;
  assert_eq!(
    cell_str(&mut setup, "SELECT id::text FROM srv_check")
      .await?
      .as_deref(),
    Some("18446744073709551615")
  );
  exec_all(&mut setup, "COMMIT").await?;
  Ok(())
}

async fn assign(admin: &mut Session, db: &str, id: u64, user: &str, access: &str) -> TestResult {
  let group = format!("srv_d_{id}");
  exec_all(
    admin,
    &format!(
      "
    REVOKE {group}_write, {group}_read FROM {user};
    GRANT CONNECT ON DATABASE {db} TO {user};
    GRANT {group}_{access} TO {user} WITH INHERIT FALSE, SET TRUE;
    ALTER ROLE {user} IN DATABASE {db} SET role TO {group}_{access};
  "
    ),
  )
  .await?;
  Ok(())
}

#[test]
fn tenant_role_groups_follow_database_and_revoke() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(mock_engine(&cfg)?);
    engine
      .seed("acme", "control", "admin", TimeoutCeiling::default())
      .await?;
    let mut admin = connect(&engine, "admin", "control").await?;
    provision(&engine, &mut admin, "blog", 1).await?;
    provision(&engine, &mut admin, "notes", 2).await?;
    exec_all(
      &mut admin,
      "
      CREATE ROLE alice NOLOGIN NOINHERIT;
      CREATE ROLE bob NOLOGIN NOINHERIT;
      ALTER ROLE alice LOGIN;
      ALTER ROLE bob LOGIN;
    ",
    )
    .await?;
    assign(&mut admin, "blog", 1, "alice", "write").await?;
    assign(&mut admin, "blog", 1, "bob", "read").await?;
    assign(&mut admin, "notes", 2, "bob", "write").await?;
    let mut alice = connect(&engine, "alice", "blog").await?;
    assert!(connect(&engine, "alice", "notes").await.is_err());
    assert_eq!(
      cell_str(&mut alice, "SELECT current_user")
        .await?
        .as_deref(),
      Some("srv_d_1_write")
    );
    exec_all(
      &mut alice,
      "CREATE TABLE public.post (id u64 PRIMARY KEY); INSERT INTO public.post VALUES ('1');",
    )
    .await?;
    let peer = Rc::new(engine.clone_core(&cfg)?);
    let mut bob = connect(&peer, "bob", "blog").await?;
    assert_eq!(
      cell_str(&mut bob, "SELECT current_user").await?.as_deref(),
      Some("srv_d_1_read")
    );
    assert_eq!(
      cell_str(&mut bob, "SELECT id::text FROM public.post")
        .await?
        .as_deref(),
      Some("1")
    );
    for sql in [
      "INSERT INTO public.post VALUES ('2')",
      "CREATE TABLE public.denied (id u64 PRIMARY KEY)",
      "CREATE TEMP TABLE denied (id u64 PRIMARY KEY)",
      "SET ROLE srv_d_1_write",
    ] {
      assert_eq!(exec_err(&mut bob, sql).await?, "42501", "{sql}");
    }
    exec_all(&mut bob, "RESET ROLE").await?;
    assert_eq!(
      exec_err(&mut bob, "SELECT * FROM public.post").await?,
      "42501"
    );
    exec_all(
      &mut bob,
      "SET ROLE srv_d_1_read; SELECT * FROM public.post;",
    )
    .await?;
    let mut notes = connect(&peer, "bob", "notes").await?;
    exec_all(
      &mut notes,
      "CREATE TABLE public.memo (id u64 PRIMARY KEY); INSERT INTO public.memo VALUES ('3');",
    )
    .await?;
    exec_all(
      &mut admin,
      "
      REVOKE srv_d_1_write, srv_d_1_read FROM bob;
      REVOKE CONNECT ON DATABASE blog FROM bob;
      ALTER ROLE bob IN DATABASE blog RESET role;
    ",
    )
    .await?;
    let fresh = Rc::new(engine.clone_core(&cfg)?);
    assert!(connect(&fresh, "bob", "blog").await.is_err());
    let mut retained = connect(&fresh, "bob", "notes").await?;
    exec_all(&mut retained, "INSERT INTO public.memo VALUES ('4')").await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn inherit_and_set_options_are_independent() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(mock_engine(&cfg)?);
    engine
      .seed("acme", "blog", "admin", TimeoutCeiling::default())
      .await?;
    let mut admin = connect(&engine, "admin", "blog").await?;
    exec_all(&mut admin, "CREATE ROLE bob LOGIN NOINHERIT").await?;
    assert!(connect(&engine, "bob", "blog").await.is_err());
    exec_all(
      &mut admin,
      "
      CREATE ROLE readers NOLOGIN;
      GRANT CONNECT ON DATABASE blog TO bob;
      GRANT USAGE ON SCHEMA public TO bob, readers;
      CREATE TABLE public.post (id int8 PRIMARY KEY);
      GRANT SELECT ON public.post TO readers;
      GRANT readers TO bob;
      ALTER ROLE bob INHERIT;
      GRANT readers TO bob;
    ",
    )
    .await?;
    let peer = Rc::new(engine.clone_core(&cfg)?);
    let mut bob = connect(&peer, "bob", "blog").await?;
    // CONNECT does not implicitly grant TEMPORARY on a new database.
    assert_eq!(
      cell_str(&mut bob, "SELECT has_database_privilege('blog','TEMP')")
        .await?
        .as_deref(),
      Some("f")
    );
    assert_eq!(
      exec_err(&mut bob, "CREATE TEMP TABLE denied (id int8)").await?,
      "42501"
    );
    // Changing the default must not alter an existing membership.
    assert_eq!(
      exec_err(&mut bob, "SELECT * FROM public.post").await?,
      "42501"
    );
    assert_eq!(exec_err(&mut bob, "DROP OWNED BY readers").await?, "42501");
    exec_all(&mut bob, "SET ROLE readers; SELECT * FROM public.post;").await?;

    exec_all(
      &mut admin,
      "GRANT readers TO bob WITH INHERIT TRUE, SET FALSE",
    )
    .await?;
    let peer = Rc::new(engine.clone_core(&cfg)?);
    let mut bob = connect(&peer, "bob", "blog").await?;
    exec_all(&mut bob, "SELECT * FROM public.post").await?;
    assert_eq!(exec_err(&mut bob, "SET ROLE readers").await?, "42501");
    assert_eq!(
      exec_err(
        &mut bob,
        "ALTER ROLE bob IN DATABASE blog SET role TO readers"
      )
      .await?,
      "42501"
    );

    exec_all(
      &mut admin,
      "
      REVOKE INHERIT OPTION FOR readers FROM bob;
      GRANT readers TO bob WITH SET TRUE;
      REVOKE SET OPTION FOR readers FROM bob;
    ",
    )
    .await?;
    let peer = Rc::new(engine.clone_core(&cfg)?);
    let mut bob = connect(&peer, "bob", "blog").await?;
    assert_eq!(exec_err(&mut bob, "SET ROLE readers").await?, "42501");
    assert_eq!(
      exec_err(&mut bob, "SELECT * FROM public.post").await?,
      "42501"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn backend_activity_tracks_login_oid_across_set_role_and_pid_rebinding() -> TestResult {
  use anydb_pg_engine::{KvOpener, cdc_feed::BackgroundCdcFeed};
  use anydb_pg_proto::SqlSessionSpi;

  MockRuntime::new()?.block_on(Box::pin(async {
    let engine = Rc::new(mock_engine(&AnyDbConfig::default())?);
    engine
      .seed("acme", "control", "admin", TimeoutCeiling::default())
      .await?;
    let mut admin = connect(&engine, "admin", "control").await?;
    exec_all(
      &mut admin,
      "CREATE ROLE reader NOLOGIN;
       CREATE ROLE alice LOGIN;
       GRANT CONNECT ON DATABASE control TO alice;
       GRANT reader TO alice;
       ALTER ROLE alice IN DATABASE control SET role TO reader",
    )
    .await?;
    let auth = PgOrgAuth::new(Rc::clone(&engine), Some("acme"));
    let identity = login(&auth, "acme", "alice", "control").await?;
    let mut alice = KvOpener::<_, TestPlane, BackgroundCdcFeed>::new(Rc::clone(&engine))
      .open_session(&identity, false)
      .await
      .map_err(|diag| diag.message.to_string())?;
    let oid = cell_str(
      &mut admin,
      "SELECT oid::text FROM pg_roles WHERE rolname='alice'",
    )
    .await?
    .ok_or("missing login oid")?;
    assert_ne!(oid, "0");
    assert_eq!(
      cell_str(&mut alice, "SELECT current_user")
        .await?
        .as_deref(),
      Some("reader")
    );
    for pid in [None, Some(1_234_567)] {
      if let Some(pid) = pid {
        alice.set_backend_pid(pid);
      }
      assert_eq!(
        cell_str(
          &mut admin,
          "SELECT usesysid::text FROM pg_stat_activity WHERE usename='alice'"
        )
        .await?
        .as_ref(),
        Some(&oid)
      );
    }
    // A dropped login's existing backend still has its original login identity.
    exec_all(
      &mut admin,
      "REVOKE CONNECT ON DATABASE control FROM alice; DROP ROLE alice",
    )
    .await?;
    assert_eq!(
      cell_str(
        &mut admin,
        &format!(
          "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usesysid={oid}::oid"
        )
      )
      .await?
      .as_deref(),
      Some("t")
    );
    assert!(alice.is_terminated());
    assert!(!admin.is_terminated());
    Ok(())
  }))
}
