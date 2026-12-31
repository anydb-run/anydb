//! An idle feed does not imply that tenant changes have finished applying.

use core::time::Duration;

use anydb_pg_engine::PgOrgAuth;
use anydb_spi_tenant::{EngineAuthSpi, EngineLoginReq, TenantErr};
use anydb_spi_type::EngineId;
use hio_exec::sleep;

use super::*;

#[test]
fn r14_in_flight_gate_cannot_be_refreshed_by_heartbeat_or_login() -> TestResult {
  BATCH_QUEUE.with(|q| q.borrow_mut().clear());
  Runtime::new()?.block_on(Box::pin(async {
    let (mut instance, ctrl, raw) = ctrl_instance(AnyDbConfig::default()).await?;
    let engine = instance.engine_handle();
    let (org, ..) = engine
      .seed("gate_org", "gate_db", "admin", TimeoutCeiling::default())
      .await?;
    let tid = TenantId::new(org.tenant_id).ok_or("zero tenant")?;
    let plane = engine.tenant_plane();
    assert!(!plane.load_gate(tid).await?.suspended);
    let admin = TenantPlane::new(raw)?;
    admin.set_suspended(TenantId::ROOT, tid, true).await?;
    ctrl.pause_next.set(true);
    push_batch(tenant_put_batch(tid.get(), Tso::new(100)));
    instance.infra_tick().await?;
    ctrl.hit_notify.notified().await;

    // The feed advances beyond the freeze while its tenant read is still paused.
    sleep(Duration::from_millis(55)).await;
    push_batch(empty_batch(Tso::new(200)));
    instance.infra_tick().await?;
    assert!(!plane.cached_gate(tid).suspended);
    assert!(plane.gate_is_stale());
    let auth = PgOrgAuth::new(Rc::clone(&engine), Some("gate_org"));
    let req = EngineLoginReq {
      engine_id: EngineId::PG,
      principal_name: "admin",
      database_name: "gate_db",
      tenant_hint: Some("gate_org"),
      sni_host: None,
      is_tls: true,
      default_tenant: None,
    };
    let abort = AbortSource::new();
    assert!(matches!(
      auth.resolve_auth(&req, None, &abort.token()).await,
      Err(TenantErr::GateBlocked)
    ));
    assert!(plane.gate_is_stale());

    ctrl.resume_notify.notify_one();
    for _ in 0..128 {
      if !plane.gate_is_stale() {
        break;
      }
      yield_now().await;
    }
    assert!(!plane.gate_is_stale());
    assert!(plane.cached_gate(tid).suspended);

    // Once drained, a real idle heartbeat may renew the gate again.
    sleep(Duration::from_millis(55)).await;
    assert!(plane.gate_is_stale());
    push_batch(empty_batch(Tso::new(201)));
    instance.infra_tick().await?;
    assert!(!plane.gate_is_stale());
    assert!(plane.cached_gate(tid).suspended);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
