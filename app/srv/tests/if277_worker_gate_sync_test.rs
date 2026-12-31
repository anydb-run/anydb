//! Regression tests for IF277:
//! - Stale worker-core `TenantPlane` and slow uncached tenant loads (`>= 50ms`)
//!   across `resolve_auth` and `acquire_conn_lease` must admit legitimate first
//!   connections and DDL/DML writes on cold start and retained-volume restart.
//! - Genuine tenant suspensions, blocked engines, TLS mismatches, dirty worker
//!   gate caches, and open CDC gaps must continue to fail closed with `GateBlocked`.

#[path = "if277_worker_gate_sync_test/gate_and_authz.rs"]
mod gate_and_authz;
#[path = "if277_worker_gate_sync_test/support.rs"]
mod support;

use core::error;
use std::rc::Rc;

use anydb_base::TimeoutCeiling;
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_pg_engine::{AnyDbConfig, EngineCtx, KvOpener, PgOrgAuth};
use anydb_spi_tenant::EngineAuthSpi;
use anydb_tenant::TenantPlane;
use hio::Runtime;
use hio_sync::AbortSource;
use support::{DelayKvStore, TestResult, delay_ms, diag, exec_rows, login_req};

#[test]
fn if277_cold_worker_delayed_tenant_read_and_scram_gap_admits_create_table() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let cfg = AnyDbConfig::default();
    let keyspace = cluster.register_keyspace(&cfg.shared.keyspace)?;

    // Worker 1 seeds the org, database, and login role.
    let seed_store = cluster.scoped(keyspace.clone());
    let seed_plane = Rc::new(TenantPlane::new(seed_store.clone())?);
    let seed_worker = Rc::new(EngineCtx::from_backend_with_keyspace_and_plane(
      seed_store,
      keyspace.clone(),
      seed_plane,
      &cfg,
    )?);
    let (org, db, _role) = seed_worker
      .seed(
        "if277_cold_org",
        "if277_cold_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await?;

    // Worker 2 boots cold with a >= 55ms tenant row read latency (exceeding the 50ms stale bound).
    let delay_store = DelayKvStore::new(cluster.scoped(keyspace.clone()), 55);
    let delay_plane = Rc::new(TenantPlane::new(delay_store.clone())?);
    let worker_2 = Rc::new(EngineCtx::from_backend_with_keyspace_and_plane(
      delay_store.clone(),
      keyspace,
      delay_plane,
      &cfg,
    )?);
    let auth = PgOrgAuth::new(Rc::clone(&worker_2), Some(org.name.as_str()));

    // Exceed the 50ms initial CDC window before the first connection arrives.
    delay_ms(55).await;
    assert!(auth.plane().gate_is_stale());

    let abort = AbortSource::new();
    let token = abort.token();
    let req = login_req(org.name.as_str(), db.name.as_str(), "alice", true);
    let lookup = auth.resolve_auth(&req, None, &token).await?;

    // Simulate a slow SCRAM handshake crossing the 50ms stale boundary between auth and lease.
    delay_ms(55).await;
    let reads_before = delay_store.tenant_read_cnt.get();
    let lease = auth.acquire_conn_lease(&lookup, None, &token).await?;
    assert!(
      delay_store.tenant_read_cnt.get() > reads_before,
      "lease acquisition must perform the authoritative uncached tenant read"
    );

    let opener = KvOpener::<DelayKvStore, TenantPlane<DelayKvStore>>::new(Rc::clone(&worker_2));
    let mut session = opener
      .open_session(&lookup.identity, lookup.bypass_rls)
      .await
      .map_err(diag)?;
    exec_rows(
      &mut session,
      "CREATE TABLE t_cold (id INT PRIMARY KEY, v TEXT);",
    )
    .await?;
    exec_rows(&mut session, "INSERT INTO t_cold VALUES (1, 'ok');").await?;
    let rows = exec_rows(&mut session, "SELECT v FROM t_cold WHERE id = 1;").await?;
    assert_eq!(rows, vec![vec![Some(b"ok".to_vec())]]);

    auth.release_conn_lease(lease).await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn if277_retained_volume_restart_first_connection_and_write_read_succeeds() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let cfg = AnyDbConfig::default();
    let keyspace = cluster.register_keyspace(&cfg.shared.keyspace)?;

    let (org_name, db_name) = {
      let boot1_store = cluster.scoped(keyspace.clone());
      let boot1_plane = Rc::new(TenantPlane::new(boot1_store.clone())?);
      let boot1 = Rc::new(EngineCtx::from_backend_with_keyspace_and_plane(
        boot1_store,
        keyspace.clone(),
        boot1_plane,
        &cfg,
      )?);
      let (org, db, _role) = boot1
        .seed(
          "if277_restart_org",
          "if277_restart_db",
          "bob",
          TimeoutCeiling::default(),
        )
        .await?;
      let auth1 = PgOrgAuth::new(Rc::clone(&boot1), Some(org.name.as_str()));
      let abort = AbortSource::new();
      let req = login_req(org.name.as_str(), db.name.as_str(), "bob", false);
      let lookup = auth1.resolve_auth(&req, None, &abort.token()).await?;
      let lease = auth1
        .acquire_conn_lease(&lookup, None, &abort.token())
        .await?;
      let mut sess =
        KvOpener::<ScopedMemKvStore, TenantPlane<ScopedMemKvStore>>::new(Rc::clone(&boot1))
          .open_session(&lookup.identity, lookup.bypass_rls)
          .await
          .map_err(diag)?;
      exec_rows(
        &mut sess,
        "CREATE TABLE persisted (id INT PRIMARY KEY, note TEXT);",
      )
      .await?;
      exec_rows(&mut sess, "INSERT INTO persisted VALUES (42, 'retained');").await?;
      auth1.release_conn_lease(lease).await?;
      (org.name, db.name)
    };

    // Simulate node restart against the retained storage volume with cold caches and 55ms KV read.
    let delay_store = DelayKvStore::new(cluster.scoped(keyspace.clone()), 55);
    let delay_plane = Rc::new(TenantPlane::new(delay_store.clone())?);
    let boot2 = Rc::new(EngineCtx::from_backend_with_keyspace_and_plane(
      delay_store,
      keyspace,
      delay_plane,
      &cfg,
    )?);
    let auth2 = PgOrgAuth::new(Rc::clone(&boot2), Some(org_name.as_str()));
    delay_ms(55).await;

    let abort = AbortSource::new();
    let req = login_req(org_name.as_str(), db_name.as_str(), "bob", false);
    let lookup = auth2.resolve_auth(&req, None, &abort.token()).await?;
    let lease = auth2
      .acquire_conn_lease(&lookup, None, &abort.token())
      .await?;
    let mut sess = KvOpener::<DelayKvStore, TenantPlane<DelayKvStore>>::new(Rc::clone(&boot2))
      .open_session(&lookup.identity, lookup.bypass_rls)
      .await
      .map_err(diag)?;
    let rows = exec_rows(&mut sess, "SELECT note FROM persisted WHERE id = 42;").await?;
    assert_eq!(rows, vec![vec![Some(b"retained".to_vec())]]);
    exec_rows(
      &mut sess,
      "CREATE TABLE after_restart (id INT PRIMARY KEY, flag TEXT);",
    )
    .await?;
    exec_rows(&mut sess, "INSERT INTO after_restart VALUES (7, 'ready');").await?;
    let rows2 = exec_rows(&mut sess, "SELECT flag FROM after_restart WHERE id = 7;").await?;
    assert_eq!(rows2, vec![vec![Some(b"ready".to_vec())]]);
    auth2.release_conn_lease(lease).await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
