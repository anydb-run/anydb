//! Relocated RV19_03 PG org auth disconnect grace sweep regression test.

use anydb_spi_type::EngineId;

use super::*;

#[test]
fn rv19_03_pg_org_auth_sweeps_disconnect_grace_on_real_runtime() {
  use anydb_base::TimeoutCeiling;
  use anydb_mock_kv::spi::MockKvCluster;
  use anydb_pg_engine::{AnyDbConfig, EngineCtx, PgOrgAuth};
  use anydb_spi_tenant::{EngineAuthSpi, EngineLoginReq, LeasePlaneHost};
  use anydb_spi_type::EngineMask;
  use hio::Runtime;
  use hio_sync::AbortSource;

  Runtime::new().expect("rt").block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let kv = cluster
      .scoped_by_name("rv19_03_pg_org_auth")
      .expect("store");
    let plane = Rc::new(anydb_tenant::TenantPlane::new(kv.clone()).expect("tenant plane"));
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(EngineCtx::from_backend_with_plane(kv, plane, &cfg).expect("engine ctx"));
    engine
      .tenant_plane()
      .bootstrap_root(EngineMask::ALL)
      .await
      .expect("bootstrap");
    engine
      .seed("default", "anydb", "anydb", TimeoutCeiling::default())
      .await
      .expect("seed");
    let auth = Rc::new(PgOrgAuth::new(Rc::clone(&engine), Some("default")));
    auth.lease_plane().set_grace_ms(120);
    let stop = Shutdown::new();
    spawn_lease_renew_task(Rc::clone(&auth), "pg", &stop);
    sleep(Duration::from_millis(20)).await;

    let abort_src = AbortSource::new();
    let lookup = auth
      .resolve_auth(
        &EngineLoginReq {
          engine_id: EngineId::PG,
          principal_name: "anydb",
          database_name: "anydb",
          tenant_hint: None,
          sni_host: None,
          is_tls: false,
          default_tenant: None,
        },
        None,
        &abort_src.token(),
      )
      .await
      .expect("resolve");
    let lease = auth
      .acquire_conn_lease(&lookup, None, &abort_src.token())
      .await
      .expect("acquire");
    assert_eq!(auth.active_lease_cnt(), 1);

    auth.release_conn_lease(lease).await.expect("release");
    assert_eq!(auth.lease_plane().pending_grace_cnt(), 1);

    // Wait beyond 120ms grace window; the production `PgOrgAuth` bridge sweeps without manual flush.
    for _ in 0..30 {
      if auth.active_lease_cnt() == 0 && auth.lease_plane().pending_grace_cnt() == 0 {
        break;
      }
      sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(auth.lease_plane().pending_grace_cnt(), 0);
    assert_eq!(auth.active_lease_cnt(), 0);

    stop.trigger();
    sleep(Duration::from_millis(10)).await;
  }));
}
