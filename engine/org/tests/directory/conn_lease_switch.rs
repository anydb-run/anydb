//! Connection lease layer-switching, rollback and renewal retry tests.

use std::time::{Duration, Instant};

use anydb_base::{
  DatabaseId, EngineKind, Error as BaseError, NodeId, OrgId, RoleId, TimeoutBudget, TimeoutCeiling,
  TimeoutKind, Tso,
};
use anydb_engine_spi::EngineAuthSpi;
use anydb_org::{
  ConnLeaseScope, DatabasePolicy, EnabledEngineSet, Error, LEASE_RENEW_MARGIN_MS, LEASE_TTL_MS,
};
use hio::MockRuntime;
use hio_sync::AbortSource;

use super::conn_lease::{gate_plane, pg_scope_li};
use crate::support::*;

type TestResult = Result<(), BaseError>;

#[test]
fn every_layer_switched_after_an_unlimited_lease_keeps_its_counter() -> TestResult {
  let org_id = OrgId::new(7);
  let db_id = DatabaseId::new(1);
  let role_id = RoleId::new(11);

  for layer in 0..4_usize {
    let plane = local_plane(4)?;
    plane.install_snapshot(snapshot(EnabledEngineSet::ALL, false, 0, 0, -1));
    let unlimited = plane.acquire_conn(EngineKind::Pg, org_id, db_id, role_id, 0)?;

    let (max_conn, allocation_cap, role_limit, db_cap) = match layer {
      0 => (1, 0, -1, 0),
      1 => (0, 1, -1, 0),
      2 => (0, 0, -1, 1),
      _ => (0, 0, 1, 0),
    };
    plane.install_snapshot(snapshot_at(
      Tso::new(200),
      EnabledEngineSet::ALL,
      false,
      max_conn,
      allocation_cap,
      role_limit,
    ));
    plane.set_now_ms(1);
    let scope = match layer {
      0 => ConnLeaseScope::Org { org_id },
      1 => ConnLeaseScope::Engine {
        org_id,
        engine: EngineKind::Pg,
      },
      2 => ConnLeaseScope::Database {
        org_id,
        engine: EngineKind::Pg,
        db_id,
      },
      _ => ConnLeaseScope::Role {
        org_id,
        engine: EngineKind::Pg,
        role_id,
      },
    };
    plane.install_conn_slice(lease_slice(scope, 1, 1_000));

    let finite = plane.acquire_conn(EngineKind::Pg, org_id, db_id, role_id, db_cap)?;
    assert!(
      plane
        .acquire_conn(EngineKind::Pg, org_id, db_id, role_id, db_cap)
        .is_err(),
      "layer {layer} must reject a second connection"
    );
    plane.release_conn(unlimited)?;
    assert!(
      plane
        .acquire_conn(EngineKind::Pg, org_id, db_id, role_id, db_cap)
        .is_err(),
      "releasing an unlimited lease must not free layer {layer}"
    );
    plane.release_conn(finite)?;
    assert!(
      plane
        .acquire_conn(EngineKind::Pg, org_id, db_id, role_id, db_cap)
        .is_ok(),
      "layer {layer} must free its counter when the finite lease exits"
    );
  }
  Ok(())
}

#[test]
fn unlimited_leases_on_other_databases_and_roles_leave_the_scope_intact() -> TestResult {
  let plane = local_plane(4)?;
  let org_id = OrgId::new(7);
  let db_id = DatabaseId::new(1);
  let role_id = RoleId::new(11);

  let mut unlimited = snapshot(EnabledEngineSet::ALL, false, 0, 0, -1);
  let mut second_role = unlimited.role_li[0].clone();
  second_role.role_id = RoleId::new(12);
  unlimited.role_li.push(second_role);
  plane.install_snapshot(unlimited);
  let other_db = plane.acquire_conn(EngineKind::Pg, org_id, DatabaseId::new(2), role_id, 0)?;
  let other_role = plane.acquire_conn(EngineKind::Pg, org_id, db_id, RoleId::new(12), 0)?;
  let target = plane.acquire_conn(EngineKind::Pg, org_id, db_id, role_id, 0)?;

  // Tighten only the target database and role scopes.
  plane.install_snapshot(snapshot_at(
    Tso::new(200),
    EnabledEngineSet::ALL,
    false,
    0,
    0,
    1,
  ));
  plane.set_now_ms(1);
  plane.install_conn_slice(lease_slice(
    ConnLeaseScope::Database {
      org_id,
      engine: EngineKind::Pg,
      db_id,
    },
    1,
    1_000,
  ));
  plane.install_conn_slice(lease_slice(
    ConnLeaseScope::Role {
      org_id,
      engine: EngineKind::Pg,
      role_id,
    },
    1,
    1_000,
  ));
  let finite = plane.acquire_conn(EngineKind::Pg, org_id, db_id, role_id, 1)?;

  plane.release_conn(other_db)?;
  plane.release_conn(other_role)?;
  plane.release_conn(target)?;
  assert!(
    plane
      .acquire_conn(EngineKind::Pg, org_id, db_id, role_id, 1)
      .is_err()
  );
  plane.release_conn(finite)?;
  assert!(
    plane
      .acquire_conn(EngineKind::Pg, org_id, db_id, role_id, 1)
      .is_ok()
  );
  Ok(())
}

#[test]
fn a_failed_finite_acquisition_leaves_the_earlier_lease_releasable() -> TestResult {
  let plane = local_plane(4)?;
  let org_id = OrgId::new(7);
  let db_id = DatabaseId::new(1);
  let role_id = RoleId::new(11);

  plane.install_snapshot(snapshot(EnabledEngineSet::ALL, false, 0, 0, -1));
  let unlimited = plane.acquire_conn(EngineKind::Pg, org_id, db_id, role_id, 0)?;

  // The org layer passes, then the database layer has no grant and fails
  // the acquisition before any counter is incremented.
  plane.install_snapshot(snapshot_at(
    Tso::new(200),
    EnabledEngineSet::ALL,
    false,
    2,
    0,
    -1,
  ));
  plane.set_now_ms(1);
  plane.install_conn_slice(lease_slice(ConnLeaseScope::Org { org_id }, 2, 1_000));
  assert!(matches!(
    plane.acquire_conn(EngineKind::Pg, org_id, db_id, role_id, 1),
    Err(Error::ConnLimitExceeded { cap: 0, .. })
  ));

  // The failed attempt must not hold an org slot or poison A's release.
  let first = plane.acquire_conn(EngineKind::Pg, org_id, db_id, role_id, 0)?;
  let second = plane.acquire_conn(EngineKind::Pg, org_id, db_id, role_id, 0)?;
  assert!(matches!(
    plane.acquire_conn(EngineKind::Pg, org_id, db_id, role_id, 0),
    Err(Error::ConnLimitExceeded { cap: 2, .. })
  ));
  plane.release_conn(unlimited)?;
  plane.release_conn(first)?;
  plane.release_conn(second)?;
  Ok(())
}

#[test]
fn releasing_an_unlimited_lease_keeps_the_new_slice_resident() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let plane = local_plane(4)?;
    let org_id = OrgId::new(7);
    let db_id = DatabaseId::new(1);
    let role_id = RoleId::new(11);
    let scope = ConnLeaseScope::Org { org_id };

    plane.install_snapshot(snapshot(EnabledEngineSet::ALL, false, 0, 0, -1));
    let unlimited = plane.acquire_conn(EngineKind::Pg, org_id, db_id, role_id, 0)?;
    plane.install_snapshot(snapshot_at(
      Tso::new(200),
      EnabledEngineSet::ALL,
      false,
      1,
      0,
      -1,
    ));
    plane.set_now_ms(1);
    plane.install_conn_slice(lease_slice(scope, 1, 1_000));
    let finite = plane.acquire_conn(EngineKind::Pg, org_id, db_id, role_id, 0)?;

    // The unlimited token owns no layer, so its idle release must neither free
    // the counter nor flush the slice that the finite connection owns.
    plane.release_conn_lease(unlimited).await?;
    assert!(plane.lease_slice(scope).is_some());
    assert!(matches!(
      plane.acquire_conn(EngineKind::Pg, org_id, db_id, role_id, 0),
      Err(Error::ConnLimitExceeded { cap: 1, .. })
    ));

    plane.release_conn_lease(finite).await?;
    assert!(
      plane
        .acquire_conn(EngineKind::Pg, org_id, db_id, role_id, 0)
        .is_ok()
    );
    Ok::<(), BaseError>(())
  })?;
  Ok(())
}

#[test]
fn a_rejected_zero_role_layer_never_reserves_a_slice() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let plane = local_plane(4)?;
    // The org layer grants, but the role cap is known to be zero before any
    // remote call. A previous implementation reserved the org slice and then
    // left it resident forever.
    plane.install_snapshot(snapshot(EnabledEngineSet::ALL, false, 1, 0, 0));
    plane.set_now_ms(1);
    let request = req(EngineKind::Pg, "app@acme", "1", false);
    let abort = AbortSource::new();
    let token = abort.token();
    let lookup = plane
      .resolve_auth(&request, TimeoutBudget::empty(), &token)
      .await?;
    assert!(matches!(
      plane
        .acquire_conn_lease(&lookup, TimeoutBudget::empty(), &token)
        .await,
      Err(BaseError::LimitExceeded(_))
    ));
    let org_scope = ConnLeaseScope::Org {
      org_id: OrgId::new(7),
    };
    assert!(plane.lease_slice(org_scope).is_none());
    plane
      .flush_disconnect_grace(TimeoutBudget::empty(), &token)
      .await?;
    assert_eq!(plane.resident_scope_cnt(), 0);
    Ok::<(), BaseError>(())
  })?;
  Ok(())
}

#[test]
fn a_later_layer_rejection_returns_the_earlier_slice() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let gate = GateState::new();
    let hog = gate_plane(&gate, 2)?;
    let plane = gate_plane(&gate, 1)?;
    hog.set_disconnect_grace_ms(0);
    plane.set_disconnect_grace_ms(0);
    // The peer consumes the single engine slot while leaving org quota.
    hog.install_snapshot(snapshot(EnabledEngineSet::ALL, false, 2, 1, -1));
    plane.install_snapshot(snapshot(EnabledEngineSet::ALL, false, 64, 1, -1));
    let request = req(EngineKind::Pg, "app@acme", "1", false);
    let abort = AbortSource::new();
    let token = abort.token();
    let hog_lookup = hog
      .resolve_auth(&request, TimeoutBudget::empty(), &token)
      .await?;
    let hog_lease = hog
      .acquire_conn_lease(&hog_lookup, TimeoutBudget::empty(), &token)
      .await?;
    let lookup = plane
      .resolve_auth(&request, TimeoutBudget::empty(), &token)
      .await?;
    let node1 = NodeId::new(1).expect("non-zero node id");
    let node2 = NodeId::new(2).expect("non-zero node id");
    let org_scope = ConnLeaseScope::Org {
      org_id: OrgId::new(7),
    };
    let engine_scope = ConnLeaseScope::Engine {
      org_id: OrgId::new(7),
      engine: EngineKind::Pg,
    };
    // Retrying the same rejection must be idempotent and leave no row behind.
    for _ in 0..8 {
      assert!(matches!(
        plane
          .acquire_conn_lease(&lookup, TimeoutBudget::empty(), &token)
          .await,
        Err(BaseError::LimitExceeded(_))
      ));
      plane
        .flush_disconnect_grace(TimeoutBudget::empty(), &token)
        .await?;
      assert_eq!(plane.resident_scope_cnt(), 0);
      assert!(plane.lease_slice(org_scope).is_none());
      assert!(gate.slice_of(org_scope, node1).is_none());
    }
    // The peer grant stays untouched.
    assert!(gate.slice_of(engine_scope, node2).is_some());
    hog.release_conn_lease(hog_lease).await?;
    // With the peer gone the returned quota is granted to this node again.
    let lease = plane
      .acquire_conn_lease(&lookup, TimeoutBudget::empty(), &token)
      .await?;
    plane.release_conn_lease(lease).await?;
    plane
      .flush_disconnect_grace(TimeoutBudget::empty(), &token)
      .await?;
    assert_eq!(plane.resident_scope_cnt(), 0);
    Ok::<(), BaseError>(())
  })?;
  Ok(())
}

#[test]
fn cancellation_at_each_layer_returns_the_acquired_slices() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let gate = GateState::new();
    let plane = gate_plane(&gate, 1)?;
    plane.set_disconnect_grace_ms(0);
    plane.install_snapshot(snapshot(EnabledEngineSet::ALL, false, 8, 8, 8));
    let request = req(EngineKind::Pg, "app@acme", "1", false);
    let policy = DatabasePolicy::new(DatabaseId::new(1), TimeoutCeiling::default(), 8);
    let lookup = plane.resolve_login_with_db(&request, policy)?;
    let node1 = NodeId::new(1).expect("non-zero node id");
    for scope in pg_scope_li() {
      let abort = AbortSource::new();
      let token = abort.token();
      gate.pause_on(PausePhase::Reserve, scope);
      let (result, ()) = hio::join(
        plane.acquire_conn_lease(&lookup, TimeoutBudget::empty(), &token),
        async {
          gate.entered.notified().await;
          abort.abort();
        },
      )
      .await;
      assert!(
        matches!(result, Err(BaseError::Canceled)),
        "scope {scope:?} must report cancellation"
      );
      plane
        .flush_disconnect_grace(TimeoutBudget::empty(), &token)
        .await?;
      assert_eq!(
        plane.resident_scope_cnt(),
        0,
        "scope {scope:?} must leave no resident row"
      );
      for other in pg_scope_li() {
        assert!(
          gate.slice_of(other, node1).is_none(),
          "scope {scope:?} must return {other:?}"
        );
      }
    }
    Ok::<(), BaseError>(())
  })?;
  Ok(())
}

#[test]
fn a_timeout_at_a_later_layer_returns_the_earlier_slices() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let gate = GateState::new();
    let plane = gate_plane(&gate, 1)?;
    plane.set_disconnect_grace_ms(0);
    plane.install_snapshot(snapshot(EnabledEngineSet::ALL, false, 8, 8, -1));
    let request = req(EngineKind::Pg, "app@acme", "1", false);
    let lookup = plane.resolve_login(&request)?;
    let abort = AbortSource::new();
    let token = abort.token();
    let engine_scope = ConnLeaseScope::Engine {
      org_id: OrgId::new(7),
      engine: EngineKind::Pg,
    };
    gate.pause_on(PausePhase::Reserve, engine_scope);
    let budget = TimeoutBudget::new(Some(Instant::now() + Duration::from_millis(10)), None, None);
    assert!(matches!(
      plane.acquire_conn_lease(&lookup, budget, &token).await,
      Err(BaseError::Timeout(TimeoutKind::Statement))
    ));
    plane
      .flush_disconnect_grace(TimeoutBudget::empty(), &token)
      .await?;
    assert_eq!(plane.resident_scope_cnt(), 0);
    let node1 = NodeId::new(1).expect("non-zero node id");
    for scope in pg_scope_li() {
      assert!(gate.slice_of(scope, node1).is_none());
    }
    Ok::<(), BaseError>(())
  })?;
  Ok(())
}

#[test]
fn a_failed_return_is_retried_by_the_next_sweep() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let gate = GateState::new();
    let hog = gate_plane(&gate, 2)?;
    let plane = gate_plane(&gate, 1)?;
    hog.set_disconnect_grace_ms(0);
    plane.set_disconnect_grace_ms(0);
    hog.install_snapshot(snapshot(EnabledEngineSet::ALL, false, 2, 1, -1));
    plane.install_snapshot(snapshot(EnabledEngineSet::ALL, false, 64, 1, -1));
    let request = req(EngineKind::Pg, "app@acme", "1", false);
    let abort = AbortSource::new();
    let token = abort.token();
    let hog_lookup = hog
      .resolve_auth(&request, TimeoutBudget::empty(), &token)
      .await?;
    let hog_lease = hog
      .acquire_conn_lease(&hog_lookup, TimeoutBudget::empty(), &token)
      .await?;
    let lookup = plane
      .resolve_auth(&request, TimeoutBudget::empty(), &token)
      .await?;
    let org_scope = ConnLeaseScope::Org {
      org_id: OrgId::new(7),
    };
    let node1 = NodeId::new(1).expect("non-zero node id");
    gate.fail_release_on(org_scope);
    assert!(matches!(
      plane
        .acquire_conn_lease(&lookup, TimeoutBudget::empty(), &token)
        .await,
      Err(BaseError::LimitExceeded(_))
    ));
    // The backend rejected the return, so the handle stays scheduled.
    assert!(plane.lease_slice(org_scope).is_some());
    assert_eq!(plane.resident_scope_cnt(), 1);
    plane
      .flush_disconnect_grace(TimeoutBudget::empty(), &token)
      .await?;
    assert_eq!(plane.resident_scope_cnt(), 0);
    assert!(gate.slice_of(org_scope, node1).is_none());
    hog.release_conn_lease(hog_lease).await?;
    let lease = plane
      .acquire_conn_lease(&lookup, TimeoutBudget::empty(), &token)
      .await?;
    plane.release_conn_lease(lease).await?;
    Ok::<(), BaseError>(())
  })?;
  Ok(())
}

#[test]
fn a_shared_slice_still_renews_while_one_holder_remains() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let gate = GateState::new();
    let plane = gate_plane(&gate, 1)?;
    plane.set_disconnect_grace_ms(0);
    plane.install_snapshot(snapshot(EnabledEngineSet::ALL, false, 8, 4, -1));
    let request = req(EngineKind::Pg, "app@acme", "1", false);
    let abort = AbortSource::new();
    let token = abort.token();
    let lookup = plane
      .resolve_auth(&request, TimeoutBudget::empty(), &token)
      .await?;
    let first = plane
      .acquire_conn_lease(&lookup, TimeoutBudget::empty(), &token)
      .await?;
    let second = plane
      .acquire_conn_lease(&lookup, TimeoutBudget::empty(), &token)
      .await?;
    let org_scope = ConnLeaseScope::Org {
      org_id: OrgId::new(7),
    };
    let shared = plane.lease_slice(org_scope).expect("org slice");
    plane.release_conn_lease(second).await?;
    // One holder remains, so the shared slice must not be flushed.
    assert_eq!(plane.lease_slice(org_scope), Some(shared));
    gate.now_ms.set(LEASE_TTL_MS - LEASE_RENEW_MARGIN_MS + 1);
    let renewed = plane
      .renew_active_lease_li(TimeoutBudget::empty(), &token)
      .await?;
    assert_eq!(renewed, 0);
    let kept_slice = plane.lease_slice(org_scope).expect("heartbeat org slice");
    assert_eq!(kept_slice.expires_at_ms, u64::MAX);
    plane.release_conn_lease(first).await?;
    Ok::<(), BaseError>(())
  })?;
  Ok(())
}
