//! Atomic multi-scope release, cancellation and shutdown handle retention.

pub mod support;
use std::{error, rc::Rc};

use anydb_base::{EngineKind, LeaseOwnerId, NodeId, OrgId, TimeoutBudget};
use anydb_engine_spi::EngineAuthSpi;
use anydb_org::{ConnLeaseScope, EnabledEngineSet, OrgPlane};
use hio::MockRuntime;
use hio_sync::AbortSource;
use support::*;

type TestResult = Result<(), Box<dyn error::Error>>;
type GatePlane = OrgPlane<NoopLoader, GateStore>;

fn gate_plane(gate: &Rc<GateState>) -> Result<GatePlane, Box<dyn error::Error>> {
  let node_id = NodeId::new(1).expect("non-zero");
  Ok(OrgPlane::with_store(
    8,
    NoopLoader,
    GateStore::new(Rc::clone(gate)),
    node_id,
    LeaseOwnerId::default(),
  )?)
}

fn scope_pair() -> (ConnLeaseScope, ConnLeaseScope) {
  let org_id = OrgId::new(7);
  (
    ConnLeaseScope::Org { org_id },
    ConnLeaseScope::Engine {
      org_id,
      engine: EngineKind::Pg,
    },
  )
}

#[test]
fn multi_scope_release_attempts_every_layer_after_one_error() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let gate = GateState::new();
    let plane = gate_plane(&gate)?;
    plane.set_disconnect_grace_ms(0);
    plane.install_snapshot(snapshot(EnabledEngineSet::ALL, false, 8, 4, -1));
    let abort = AbortSource::new();
    let token = abort.token();
    let lookup = plane.resolve_login(&req(EngineKind::Pg, "app@acme", "1", false))?;
    let lease = plane
      .acquire_conn_lease(&lookup, TimeoutBudget::empty(), &token)
      .await?;
    let (org_scope, engine_scope) = scope_pair();
    gate.fail_release_on(org_scope);

    assert!(plane.release_conn_lease(lease).await.is_err());
    // The failed org layer must not stop the engine layer from releasing.
    assert_eq!(gate.release_cnt.get(), 2);
    assert!(
      gate
        .slice_of(engine_scope, NodeId::new(1).expect("non-zero"))
        .is_none()
    );
    assert_eq!(
      plane.lease_slice(org_scope),
      gate.slice_of(org_scope, NodeId::new(1).expect("non-zero"))
    );
    assert!(plane.lease_slice(engine_scope).is_none());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn aborted_grace_sweep_keeps_the_slice_handle() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let gate = GateState::new();
    let plane = gate_plane(&gate)?;
    plane.install_snapshot(snapshot(EnabledEngineSet::ALL, false, 8, 4, -1));
    let abort = AbortSource::new();
    let token = abort.token();
    let lookup = plane.resolve_login(&req(EngineKind::Pg, "app@acme", "1", false))?;
    let lease = plane
      .acquire_conn_lease(&lookup, TimeoutBudget::empty(), &token)
      .await?;
    let (org_scope, _) = scope_pair();
    // The positive grace defers the release, so the sweep below owns it.
    plane.release_conn_lease(lease).await?;
    assert_eq!(gate.release_cnt.get(), 0);
    plane.set_disconnect_grace_ms(0);
    gate.pause_on(PausePhase::Release, org_scope);

    let (swept, ()) = hio::join(
      plane.flush_disconnect_grace(TimeoutBudget::empty(), &abort.token()),
      async {
        gate.entered.notified().await;
        abort.abort();
      },
    )
    .await;
    assert!(swept.is_err());
    // Cancellation drops the remote call before it deleted the row, so the
    // local handle must survive for the next sweep.
    assert!(plane.lease_slice(org_scope).is_some());
    assert!(
      gate
        .slice_of(org_scope, NodeId::new(1).expect("non-zero"))
        .is_some()
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn shutdown_attempts_every_layer_and_keeps_failed_handles() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let gate = GateState::new();
    let plane = gate_plane(&gate)?;
    plane.install_snapshot(snapshot(EnabledEngineSet::ALL, false, 8, 4, -1));
    let abort = AbortSource::new();
    let token = abort.token();
    let lookup = plane.resolve_login(&req(EngineKind::Pg, "app@acme", "1", false))?;
    let _lease = plane
      .acquire_conn_lease(&lookup, TimeoutBudget::empty(), &token)
      .await?;
    let (org_scope, engine_scope) = scope_pair();
    gate.fail_release_on(org_scope);

    assert!(plane.stop(TimeoutBudget::empty(), &token).await.is_err());
    assert_eq!(gate.release_cnt.get(), 2);
    let node_id = NodeId::new(1).expect("non-zero");
    assert!(gate.slice_of(engine_scope, node_id).is_none());
    assert!(gate.slice_of(org_scope, node_id).is_some());
    assert!(plane.lease_slice(org_scope).is_some());
    assert!(plane.lease_slice(engine_scope).is_none());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
