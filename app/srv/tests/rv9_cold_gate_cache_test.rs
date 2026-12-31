//! Integration test verifying real `TenantPlane` cold `gate_cache` hydration
//! when `meta_cache` is warm during `resolve_auth`.

use std::{error, rc::Rc};

use anydb_base::TimeoutCeiling;
use anydb_mock_kv::spi::MockKvCluster;
use anydb_pg_engine::{AnyDbConfig, EngineCtx, PgOrgAuth};
use anydb_spi_tenant::{EngineAuthSpi, EngineLoginReq};
use anydb_spi_type::{EngineId, TenantId};
use anydb_tenant::TenantPlane;
use hio::MockRuntime;
use hio_sync::AbortSource;

#[path = "pg_tenant_support/mod.rs"]
mod support;

type TestResult = Result<(), Box<dyn error::Error>>;

#[test]
fn resolve_auth_loads_gate_when_meta_cache_is_warm_and_gate_cache_is_empty() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let cluster = MockKvCluster::new();
    let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
    let store = cluster.scoped(keyspace.clone());

    // Warm the shared keyspace with one tenant, database, and login role.
    let warm_plane = Rc::new(TenantPlane::new(store.clone())?);
    let warm_engine = Rc::new(EngineCtx::from_backend_with_keyspace_and_plane(
      store.clone(),
      keyspace.clone(),
      warm_plane,
      &cfg,
    )?);
    let (org, _db, _alice) = warm_engine
      .seed("cold_org", "cold_db", "alice", TimeoutCeiling::default())
      .await?;
    let tid = TenantId::new(org.tenant_id).ok_or("non-zero tenant")?;

    // Build a cold sibling core with its own fresh tenant plane over the same store.
    let cold_plane = Rc::new(TenantPlane::new(store)?);
    let cold_engine = Rc::new(EngineCtx::from_backend_with_keyspace_and_plane(
      warm_engine.kv_backend(),
      keyspace,
      cold_plane,
      &cfg,
    )?);
    let cold_auth = PgOrgAuth::new(Rc::clone(&cold_engine), Some("cold_org"));

    // Hydrate only metadata so `meta_cache` is warm while `gate_cache` stays empty.
    let loaded_meta = cold_auth.plane().load_tenant(tid).await?;
    assert!(
      loaded_meta.is_some(),
      "cold tenant metadata must load from the shared store"
    );
    assert!(
      cold_auth.plane().cached_tenant(tid).is_some(),
      "meta cache must be warm before resolve_auth"
    );
    assert!(
      cold_auth.plane().cached_gate_if_present(tid).is_none(),
      "gate cache must be empty before resolve_auth"
    );

    let abort = AbortSource::new();
    let token = abort.token();
    let lookup = cold_auth
      .resolve_auth(
        &EngineLoginReq {
          engine_id: EngineId::PG,
          principal_name: "alice",
          database_name: "cold_db",
          tenant_hint: Some("cold_org"),
          sni_host: None,
          is_tls: false,
          default_tenant: None,
        },
        None,
        &token,
      )
      .await?;

    assert_eq!(lookup.identity.tenant_id, tid);
    assert!(
      cold_auth.plane().cached_gate_if_present(tid).is_some(),
      "resolve_auth must hydrate the cold gate cache from warm metadata"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
