//! Epoch monotonic cache guard and certified CDC sync regression tests.

use core::{
  hint::spin_loop,
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::{error::Error, thread::sleep, time::Duration};

use anydb_rel_sys::{TenantRow, TenantRowKey};
use anydb_spi_rel::{RelKey, RelRow, RelTable};
use anydb_spi_tenant::{AuthorizeSyncReq, CapMask, ConnLeaseReq};
use anydb_spi_type::{EngineId, EngineMask, PrincipalId, ResourceId, TenantId};
use anydb_tenant::TenantPlane;
use hio_sync::AbortSource;

use crate::helpers::{HookKvStore, block_on, session};

type Plane = TenantPlane<HookKvStore>;
type TestResult<T = ()> = Result<T, Box<dyn Error>>;

fn tenant_colocated_key(plane: &Plane, tenant_id: TenantId) -> TestResult<Vec<u8>> {
  let table = plane.rel().table_handle(TenantRow::TABLE)?;
  let pk = TenantRowKey {
    tenant_id: tenant_id.get(),
  };
  Ok(table.row_key(&pk.shard_key(), &pk.to_handle())?.into_vec())
}

#[test]
fn gv3_32_stale_cdc_snapshot_cannot_override_newer_suspended_gate() -> TestResult {
  block_on(Box::pin(async {
    let kv = HookKvStore::new();
    let admin = TenantPlane::new(kv.clone())?;
    admin.bootstrap_root(EngineMask::ALL).await?;
    let created = admin
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "gv3-32", None)
      .await?;
    let target = TenantId::new(created.tenant_id).ok_or("zero tenant id")?;
    for _ in 0..4 {
      admin.mutate_tenant(TenantId::ROOT, target, |_| {}).await?;
    }
    let remote = TenantPlane::new(kv.clone())?;
    assert!(!remote.load_gate(target).await?.suspended);
    let _ = remote.load_rules(target).await?;
    let cached = remote
      .cached_tenant(target)
      .ok_or("missing cached tenant")?;
    assert_eq!(cached.epoch, 5);

    // Start an old CDC projection for epoch 5 and suspend it in the rule scan.
    let key = tenant_colocated_key(&remote, target)?;
    let key_li = [key.as_slice()];
    kv.state
      .suspend_rule_scan_on_call
      .set(kv.state.rule_scan_calls.get() + 1);
    let mut old_fut = pin!(remote.apply_cdc_keys(&key_li));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(matches!(old_fut.as_mut().poll(&mut cx), Poll::Pending));

    // Commit a newer suspended state and project it before the old snapshot resumes.
    let updated = admin.set_suspended(TenantId::ROOT, target, true).await?;
    assert_eq!(updated.epoch, 6);
    assert!(updated.suspended);
    assert_eq!(remote.apply_cdc_keys(&key_li).await?, 1);
    assert!(remote.cached_gate(target).suspended);
    let cached = remote
      .cached_tenant(target)
      .ok_or("missing cached tenant")?;
    assert_eq!(cached.epoch, 6);

    kv.state.suspend_rule_scan_on_call.set(0);
    let stale_applied = loop {
      match old_fut.as_mut().poll(&mut cx) {
        Poll::Ready(res) => break res?,
        Poll::Pending => spin_loop(),
      }
    };
    assert_eq!(stale_applied, 0);
    assert!(remote.cached_gate(target).suspended);
    let cached = remote
      .cached_tenant(target)
      .ok_or("missing cached tenant")?;
    assert_eq!(cached.epoch, 6);
    Ok(())
  }))
}

#[test]
fn gv3_32_stalled_cdc_auth_does_not_advance_last_cdc_sync() -> TestResult {
  block_on(Box::pin(async {
    let kv = HookKvStore::new();
    let plane = TenantPlane::new(kv)?;
    plane.bootstrap_root(EngineMask::ALL).await?;
    let created = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "gv3-32-sync", None)
      .await?;
    let target = TenantId::new(created.tenant_id).ok_or("zero tenant id")?;
    plane.set_stale_limit(Duration::from_millis(1));
    sleep(Duration::from_millis(5));
    assert!(plane.gate_is_stale());

    let abort = AbortSource::new();
    let token = abort.token();
    let req = ConnLeaseReq {
      engine_id: EngineId::PG,
      tenant_id: target,
      principal_id: PrincipalId::new(1).ok_or("zero principal id")?,
    };
    let lease = plane
      .acquire_conn_lease_with_req(req, None, &token, || true)
      .await?;
    assert_eq!(lease.tenant_id(), target);
    assert!(plane.gate_is_stale());

    let auth_session = session(target, 1, EngineId::PG);
    let resource_id = ResourceId::new(9_999).ok_or("zero resource id")?;
    let allowed = plane
      .authorize_with_sync(
        AuthorizeSyncReq {
          session: &auth_session,
          resource_id,
          cap: CapMask::ALL,
          deadline: None,
          abort: &token,
        },
        || true,
      )
      .await?;
    assert!(!allowed);
    assert!(plane.gate_is_stale());

    let authoritative = plane
      .acquire_conn_lease_authoritative(req, None, &token, || false)
      .await?;
    assert_eq!(authoritative.tenant_id(), target);
    assert!(plane.gate_is_stale());
    Ok(())
  }))
}
