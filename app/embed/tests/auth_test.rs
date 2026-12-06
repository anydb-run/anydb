//! Catalog-backed login routing and connection admission.

use std::{
  error,
  time::{Duration, Instant},
};

use anydb::{
  AnyDbConfig, EmbedAuthLookup, EngineCtx, SlotCoordinatorRx, auth::auth_lookup,
  run_slot_coordinator_until, slot_coordinator_channel,
};
use anydb_base::{
  EngineKind, Error as BaseError, RoleId, RoleScope, TimeoutBudget, TimeoutCeiling,
};
use anydb_engine_spi::{EngineAuthSpi, EngineLoginReq};
use anydb_pg_proto::AuthLookup;
use hio::{MockRuntime, chan::mpmc, spawn_local, time::sleep};
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn error::Error>>;

async fn lookup(auth: &EmbedAuthLookup, req: &EngineLoginReq<'_>) -> Result<AuthLookup, BaseError> {
  let abort = AbortSource::new();
  let token = abort.token();
  auth.resolve_auth(req, TimeoutBudget::empty(), &token).await
}

fn login_req<'a>(
  role: &'a str,
  database: &'a str,
  hint: Option<&'a str>,
  sni: Option<&'a str>,
) -> EngineLoginReq<'a> {
  EngineLoginReq {
    engine: EngineKind::Pg,
    role_name: role,
    database_name: database,
    tenant_hint: hint,
    sni_host: sni,
    is_tls: sni.is_some(),
    default_tenant: Some("acme"),
  }
}

#[test]
fn login_routes_select_the_expected_tenant() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = EngineCtx::new_mock(&AnyDbConfig::default())?;
    engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = EmbedAuthLookup::new(engine.catalog.clone(), engine.dir.clone(), Some("acme"));

    let default = lookup(&auth, &login_req("alice", "acme_db", None, None)).await?;
    assert_eq!(default.identity.tenant_name.as_str(), "acme");
    assert_eq!(default.identity.role_name.as_str(), "alice");
    assert_eq!(default.identity.tenant_ceiling.statement_ms, 0);

    let hint = lookup(&auth, &login_req("alice", "acme_db", Some("acme"), None)).await?;
    assert_eq!(hint.identity.tenant_name.as_str(), "acme");

    let compound = lookup(&auth, &login_req("alice@acme", "acme_db", None, None)).await?;
    assert_eq!(compound.identity.role_name.as_str(), "alice");

    let sni = lookup(
      &auth,
      &login_req("alice", "acme_db", None, Some("acme.example.com")),
    )
    .await?;
    assert_eq!(sni.identity.tenant_name.as_str(), "acme");
    let resolved = login_req("alice", "acme_db", None, Some("acme.example.com")).resolve();
    assert_eq!(resolved.tenant_name, Some("acme"));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn unknown_tenant_is_rejected_with_28000() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = EngineCtx::new_mock(&AnyDbConfig::default())?;
    engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = EmbedAuthLookup::new(engine.catalog.clone(), engine.dir.clone(), None);
    let err = lookup(&auth, &login_req("alice", "acme_db", Some("ghost"), None))
      .await
      .expect_err("unknown tenant must fail");
    assert_eq!(err.sqlstate(), "28000");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn connection_slots_respect_the_tenant_cap() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = EngineCtx::new_mock(&AnyDbConfig::default())?;
    let (tenant, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let mut capped = tenant.clone();
    capped.max_conn = 1;
    engine
      .catalog
      .register_tenant(&capped, TimeoutBudget::empty())
      .await?;
    let auth = EmbedAuthLookup::new(engine.catalog.clone(), engine.dir.clone(), Some("acme"));
    let cap_lookup = auth_lookup(capped.clone(), database.clone(), role.clone());
    let abort = AbortSource::new();
    let token = abort.token();
    let first = auth
      .acquire_conn_lease(&cap_lookup, TimeoutBudget::empty(), &token)
      .await
      .expect("first slot");
    let err = auth
      .acquire_conn_lease(&cap_lookup, TimeoutBudget::empty(), &token)
      .await
      .expect_err("the second slot exceeds the cap");
    assert!(matches!(err, BaseError::LimitExceeded(_)));
    auth.release_conn_lease(first).await.expect("release");
    assert!(
      auth
        .acquire_conn_lease(&cap_lookup, TimeoutBudget::empty(), &token)
        .await
        .is_ok()
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn non_login_role_is_rejected() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = EngineCtx::new_mock(&AnyDbConfig::default())?;
    let (tenant, database, _role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let group = anydb_catalog::RoleMeta {
      role_id: RoleId::new(77),
      tenant_id: tenant.tenant_id,
      pg_oid: 9001,
      name: "grp".into(),
      scope: RoleScope::DatabaseScoped,
      allowed_db_id: Some(database.db_id),
      can_login: false,
      can_create_db: false,
      can_create_role: false,
      bypass_rls: false,
      can_replicate: false,
      conn_limit: -1,
      valid_until_us: None,
      scram_verifier: None,
      timeout_ceiling: TimeoutCeiling::default(),
    };
    engine
      .catalog
      .create_role(&group, TimeoutBudget::empty())
      .await?;
    let auth = EmbedAuthLookup::new(engine.catalog.clone(), engine.dir.clone(), Some("acme"));
    let err = lookup(&auth, &login_req("grp", "acme_db", None, None))
      .await
      .expect_err("a group role cannot log in");
    assert_eq!(err.sqlstate(), "28000");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

/// Builds a resolver whose tenant admits exactly one connection, plus its
/// coordinator receiver and the capped lookup.
async fn capped_auth()
-> Result<(EmbedAuthLookup, AuthLookup, SlotCoordinatorRx), Box<dyn error::Error>> {
  let engine = EngineCtx::new_mock(&AnyDbConfig::default())?;
  let (tenant, database, role) = engine
    .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
    .await?;
  let mut capped = tenant.clone();
  capped.max_conn = 1;
  engine
    .catalog
    .register_tenant(&capped, TimeoutBudget::empty())
    .await?;
  let (tx, rx) = slot_coordinator_channel(8);
  let auth =
    EmbedAuthLookup::new(engine.catalog.clone(), engine.dir.clone(), Some("acme")).with_slot_tx(tx);
  Ok((auth, auth_lookup(capped, database, role), rx))
}

/// Runs the coordinator and proves the cap-one slot is free again.
async fn assert_slot_free(
  auth: &EmbedAuthLookup,
  lookup: &AuthLookup,
  rx: SlotCoordinatorRx,
) -> Result<(), Box<dyn error::Error>> {
  let (close, stop_rx) = mpmc::null_async();
  let coord = spawn_local(run_slot_coordinator_until(rx, stop_rx));
  let abort = AbortSource::new();
  let mut lease = None;
  for _ in 0..200 {
    match auth
      .acquire_conn_lease(lookup, TimeoutBudget::empty(), &abort.token())
      .await
    {
      Ok(found) => {
        lease = Some(found);
        break;
      }
      Err(_) => sleep(Duration::from_millis(1)).await,
    }
  }
  let lease = lease.expect("the cancelled acquire leaked its slot");
  auth.release_conn_lease(lease).await?;
  drop(close);
  let _ = coord.await;
  Ok(())
}

#[test]
fn cancelled_acquire_returns_the_reserved_slot() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (auth, lookup, rx) = capped_auth().await?;
    let abort = AbortSource::new();
    let token = abort.token();
    let spawned = auth.clone_shared();
    let task_lookup = lookup.clone();
    let pending = spawn_local(async move {
      spawned
        .acquire_conn_lease(&task_lookup, TimeoutBudget::empty(), &token)
        .await
    });
    // Let the acquire queue its command, then cancel while it waits for a reply.
    sleep(Duration::from_millis(10)).await;
    abort.abort();
    assert!(pending.await.expect("join").is_err());
    assert_slot_free(&auth, &lookup, rx).await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn timed_out_acquire_returns_the_reserved_slot() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (auth, lookup, rx) = capped_auth().await?;
    let abort = AbortSource::new();
    let token = abort.token();
    let budget = TimeoutBudget::new(Some(Instant::now() + Duration::from_millis(20)), None, None);
    let spawned = auth.clone_shared();
    let task_lookup = lookup.clone();
    let pending = spawn_local(async move {
      spawned
        .acquire_conn_lease(&task_lookup, budget, &token)
        .await
    });
    assert!(pending.await.expect("join").is_err());
    assert_slot_free(&auth, &lookup, rx).await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
