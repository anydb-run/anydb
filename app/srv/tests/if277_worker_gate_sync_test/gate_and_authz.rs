//! Gate rejection, CDC gap fail-closed, stale cache reload, and authorization sync tests for IF277.

use core::error;
use std::rc::Rc;

use anydb_base::{TimeoutCeiling, Tso};
use anydb_catalog::CatalogInvalidation;
use anydb_cdc::CdcChangeBatch;
use anydb_mock_kv::spi::MockKvCluster;
use anydb_pg_engine::{AnyDbBuilder, AnyDbConfig, AnyDbInstance, EngineCtx, PgOrgAuth};
use anydb_spi_tenant::{AuthorizeSyncReq, EngineAuthSpi, TenantErr, TenantPlaneSpi};
use anydb_spi_type::{EngineId, EngineMask, KeyspaceSlot, TenantId};
use anydb_tenant::TenantPlane;
use hio::Runtime;
use hio_sync::AbortSource;

use super::support::{
  DelayKvStore, GapFeed, TestResult, arm_next_feed_err, delay_ms, login_req, push_gap_batch,
  reset_gap_feed, seed_authz_fixture,
};

#[test]
fn if277_suspended_and_blocked_tenant_still_rejected_with_gate_blocked() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let cfg = AnyDbConfig::default();
    let keyspace = cluster.register_keyspace(&cfg.shared.keyspace)?;
    let raw = cluster.scoped(keyspace.clone());
    let worker_store = DelayKvStore::new(raw.clone(), 0);
    let worker_plane = Rc::new(TenantPlane::new(worker_store.clone())?);
    let worker = Rc::new(EngineCtx::from_backend_with_keyspace_and_plane(
      worker_store,
      keyspace,
      worker_plane,
      &cfg,
    )?);
    let (org, db, _role) = worker
      .seed(
        "if277_block_org",
        "if277_block_db",
        "carol",
        TimeoutCeiling::default(),
      )
      .await?;
    let tid = TenantId::new(org.tenant_id).ok_or("zero tenant")?;
    let auth = PgOrgAuth::new(Rc::clone(&worker), Some(org.name.as_str()));
    let abort = AbortSource::new();
    let token = abort.token();
    let req = login_req(org.name.as_str(), db.name.as_str(), "carol", true);

    // Warm the local gate slot before mutating tenant policy externally.
    let pre_lookup = auth.resolve_auth(&req, None, &token).await?;
    let pre_lease = auth.acquire_conn_lease(&pre_lookup, None, &token).await?;
    auth.release_conn_lease(pre_lease).await?;

    let admin = TenantPlane::new(raw)?;
    admin.set_suspended(TenantId::ROOT, tid, true).await?;
    // Even if an earlier `resolve_auth` succeeded, `acquire_conn_lease` must reject.
    assert!(matches!(
      auth.acquire_conn_lease(&pre_lookup, None, &token).await,
      Err(TenantErr::GateBlocked)
    ));
    // A tenant change invalidates gate metadata, not only the PG database cache.
    worker.apply_invalidation(CatalogInvalidation::org(tid.get()));
    assert!(matches!(
      auth.resolve_auth(&req, None, &token).await,
      Err(TenantErr::GateBlocked)
    ));

    // Blocking PG in `engine_mask` must also fail closed on both auth and lease acquisition.
    admin.set_suspended(TenantId::ROOT, tid, false).await?;
    admin
      .mutate_tenant(TenantId::ROOT, tid, |meta| {
        meta.engine_mask =
          EngineMask::ALL.raw() & !EngineMask::one(EngineId::PG).expect("pg bit").raw();
      })
      .await?;
    worker.apply_invalidation(CatalogInvalidation::org(tid.get()));
    assert!(matches!(
      auth.resolve_auth(&req, None, &token).await,
      Err(TenantErr::GateBlocked)
    ));
    assert!(matches!(
      auth.acquire_conn_lease(&pre_lookup, None, &token).await,
      Err(TenantErr::GateBlocked)
    ));

    // Restoring PG and requiring TLS must reject plaintext while admitting TLS.
    admin
      .mutate_tenant(TenantId::ROOT, tid, |meta| {
        meta.engine_mask = EngineMask::ALL.raw();
        meta.require_tls = true;
      })
      .await?;
    worker.apply_invalidation(CatalogInvalidation::org(tid.get()));
    let plain = login_req(org.name.as_str(), db.name.as_str(), "carol", false);
    assert!(matches!(
      auth.resolve_auth(&plain, None, &token).await,
      Err(TenantErr::GateBlocked)
    ));
    let tls_lookup = auth.resolve_auth(&req, None, &token).await?;
    let tls_lease = auth.acquire_conn_lease(&tls_lookup, None, &token).await?;
    auth.release_conn_lease(tls_lease).await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn if277_open_cdc_gap_without_sync_still_rejects_resolve_and_lease() -> TestResult {
  reset_gap_feed();
  Runtime::new()?.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let cfg = AnyDbConfig::default();
    let keyspace = cluster.register_keyspace(&cfg.shared.keyspace)?;
    let store = DelayKvStore::new(cluster.scoped(keyspace.clone()), 0);
    let plane = Rc::new(TenantPlane::new(store.clone())?);
    let engine = EngineCtx::from_backend_with_keyspace_and_plane(store, keyspace, plane, &cfg)?;
    let mut instance: AnyDbInstance<DelayKvStore, TenantPlane<DelayKvStore>, GapFeed> =
      AnyDbBuilder::new(cfg)
        .build_with_engine(engine, Tso::ZERO)
        .await?;
    let engine = instance.engine_handle();
    let (org, db, _role) = engine
      .seed(
        "if277_gap_org",
        "if277_gap_db",
        "dave",
        TimeoutCeiling::default(),
      )
      .await?;
    let auth = PgOrgAuth::new(Rc::clone(&engine), Some(org.name.as_str()));
    let abort = AbortSource::new();
    let token = abort.token();
    let req = login_req(org.name.as_str(), db.name.as_str(), "dave", true);

    let baseline_lookup = auth.resolve_auth(&req, None, &token).await?;
    let baseline_lease = auth
      .acquire_conn_lease(&baseline_lookup, None, &token)
      .await?;
    auth.release_conn_lease(baseline_lease).await?;

    // Induce a CDC reconnect gap (`!can_refresh_gate()`) and wait past the 50ms stale limit.
    arm_next_feed_err();
    assert!(instance.infra_tick().await.is_err());
    // An open CDC gap must reject immediately, before the 50ms stale window elapses.
    assert!(matches!(
      auth.resolve_auth(&req, None, &token).await,
      Err(TenantErr::GateBlocked)
    ));
    assert!(matches!(
      auth
        .acquire_conn_lease(&baseline_lookup, None, &token)
        .await,
      Err(TenantErr::GateBlocked)
    ));
    delay_ms(55).await;
    assert!(auth.plane().gate_is_stale());

    assert!(matches!(
      auth.resolve_auth(&req, None, &token).await,
      Err(TenantErr::GateBlocked)
    ));
    assert!(matches!(
      auth
        .acquire_conn_lease(&baseline_lookup, None, &token)
        .await,
      Err(TenantErr::GateBlocked)
    ));

    // Once the CDC feed delivers a batch again, the gap closes and auth recovers.
    push_gap_batch(CdcChangeBatch {
      slot: KeyspaceSlot::Sys,
      resolved_ts: Tso::new(1),
      change_li: Vec::new(),
    });
    instance.infra_tick().await?;
    assert!(!auth.plane().gate_is_stale());

    let recovered = auth.resolve_auth(&req, None, &token).await?;
    let lease = auth.acquire_conn_lease(&recovered, None, &token).await?;
    auth.release_conn_lease(lease).await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn if277_stale_cache_hit_reloads_authoritative_gate_without_invalidation() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let cfg = AnyDbConfig::default();
    let keyspace = cluster.register_keyspace(&cfg.shared.keyspace)?;
    let raw = cluster.scoped(keyspace.clone());
    let worker_store = DelayKvStore::new(raw.clone(), 0);
    let worker_plane = Rc::new(TenantPlane::new(worker_store.clone())?);
    let worker = Rc::new(EngineCtx::from_backend_with_keyspace_and_plane(
      worker_store,
      keyspace,
      worker_plane,
      &cfg,
    )?);
    let (org, db, _role) = worker
      .seed(
        "if277_stale_org",
        "if277_stale_db",
        "erin",
        TimeoutCeiling::default(),
      )
      .await?;
    let tid = TenantId::new(org.tenant_id).ok_or("zero tenant")?;
    let auth = PgOrgAuth::new(Rc::clone(&worker), Some(org.name.as_str()));
    let abort = AbortSource::new();
    let token = abort.token();
    let req = login_req(org.name.as_str(), db.name.as_str(), "erin", true);

    // Warm the gate cache, then freeze the tenant directly in storage without
    // marking the local cache dirty.
    let pre_lookup = auth.resolve_auth(&req, None, &token).await?;
    let pre_lease = auth.acquire_conn_lease(&pre_lookup, None, &token).await?;
    auth.release_conn_lease(pre_lease).await?;
    let admin = TenantPlane::new(raw)?;
    admin.set_suspended(TenantId::ROOT, tid, true).await?;

    // Crossing the 50ms freshness bound must trigger an authoritative gate re-check.
    delay_ms(55).await;
    assert!(auth.plane().gate_is_stale());
    assert!(matches!(
      auth.resolve_auth(&req, None, &token).await,
      Err(TenantErr::GateBlocked)
    ));
    assert!(matches!(
      auth.acquire_conn_lease(&pre_lookup, None, &token).await,
      Err(TenantErr::GateBlocked)
    ));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn if277_authorize_with_sync_admits_delayed_read_and_rejects_gap_or_suspension() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let cfg = AnyDbConfig::default();
    let keyspace = cluster.register_keyspace(&cfg.shared.keyspace)?;
    let delay_store = DelayKvStore::new(cluster.scoped(keyspace), 55);
    let plane = TenantPlane::new(delay_store)?;
    let (tid, resource_id, session) = seed_authz_fixture(&plane, "if277-sync-org").await?;
    let cap = session.cap_mask;
    let abort = AbortSource::new();
    let token = abort.token();

    // Cross the 50ms stale bound: only a certified CDC drain may admit the request.
    delay_ms(55).await;
    assert!(plane.gate_is_stale());
    assert!(
      !plane
        .authorize(&session, resource_id, cap, None, &token)
        .await?,
      "uncertified stale gate must fail closed"
    );
    let sync_req = || AuthorizeSyncReq {
      session: &session,
      resource_id,
      cap,
      deadline: None,
      abort: &token,
    };
    assert!(
      !TenantPlaneSpi::authorize_with_sync(&plane, sync_req(), || false).await?,
      "uncertified stale gate must fail closed on the sync path too"
    );
    assert!(
      TenantPlaneSpi::authorize_with_sync(&plane, sync_req(), || true).await?,
      "certified sync must admit despite the 55ms tenant row read latency"
    );

    plane.set_suspended(TenantId::ROOT, tid, true).await?;
    assert!(
      !TenantPlaneSpi::authorize_with_sync(&plane, sync_req(), || true).await?,
      "a suspended tenant must stay rejected even with a certified sync"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn if277_pg_org_auth_authorize_wires_cdc_sync() -> TestResult {
  reset_gap_feed();
  Runtime::new()?.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let cfg = AnyDbConfig::default();
    let keyspace = cluster.register_keyspace(&cfg.shared.keyspace)?;
    let store = DelayKvStore::new(cluster.scoped(keyspace.clone()), 0);
    let plane = Rc::new(TenantPlane::new(store.clone())?);
    let engine =
      EngineCtx::from_backend_with_keyspace_and_plane(store.clone(), keyspace, plane, &cfg)?;
    let mut inst: AnyDbInstance<DelayKvStore, TenantPlane<DelayKvStore>, GapFeed> =
      AnyDbBuilder::new(cfg)
        .build_with_engine(engine, Tso::ZERO)
        .await?;
    let engine = inst.engine_handle();
    let plane = engine.tenant_plane();
    let (tid, resource_id, session) = seed_authz_fixture(plane, "if277-authz").await?;
    let cap = session.cap_mask;
    let auth = PgOrgAuth::new(Rc::clone(&engine), Some("if277-authz"));
    let token = AbortSource::new().token();
    store.tenant_read_delay_ms.set(55);
    delay_ms(55).await;
    assert!(auth.plane().gate_is_stale());
    assert!(
      auth
        .authorize(&session, resource_id, cap, None, &token)
        .await?
    );
    arm_next_feed_err();
    assert!(inst.infra_tick().await.is_err());
    delay_ms(55).await;
    assert!(
      !auth
        .authorize(&session, resource_id, cap, None, &token)
        .await?
    );
    push_gap_batch(CdcChangeBatch {
      slot: KeyspaceSlot::Sys,
      resolved_ts: Tso::new(1),
      change_li: Vec::new(),
    });
    inst.infra_tick().await?;
    assert!(
      auth
        .authorize(&session, resource_id, cap, None, &token)
        .await?
    );
    plane.set_suspended(TenantId::ROOT, tid, true).await?;
    assert!(
      !auth
        .authorize(&session, resource_id, cap, None, &token)
        .await?
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
