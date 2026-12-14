//! Connection leases, quota slices and per-role accounting.

pub mod support;
use std::{
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{
  DatabaseId, EngineKind, Error as BaseError, LeaseOwnerId, NodeId, RoleId, TenantId,
  TimeoutBudget, TimeoutCeiling, TimeoutKind, Tso,
};
use anydb_engine_spi::{ConnLease, EngineAuthSpi};
use anydb_tenant::{
  ConnLeaseScope, DatabasePolicy, EnabledEngineSet, Error, LEASE_RENEW_MARGIN_MS, LEASE_TTL_MS,
  TenantPlane,
};
use hio::MockRuntime;
use hio_sync::AbortSource;
use support::*;

type TestResult = Result<(), BaseError>;
type GatePlane = TenantPlane<NoopLoader, GateStore>;

/// Creates one plane of the gated store with an explicit node identity.
fn gate_plane(gate: &Rc<GateState>, node: u64) -> Result<GatePlane, BaseError> {
  Ok(TenantPlane::with_store(
    8,
    NoopLoader,
    GateStore::new(Rc::clone(gate)),
    NodeId::new(node).expect("non-zero node id"),
    LeaseOwnerId::default(),
  )?)
}

/// Four quota scopes of one Pg connection.
fn pg_scope_li() -> [ConnLeaseScope; 4] {
  let tenant_id = TenantId::new(7);
  [
    ConnLeaseScope::Tenant { tenant_id },
    ConnLeaseScope::Engine {
      tenant_id,
      engine: EngineKind::Pg,
    },
    ConnLeaseScope::Database {
      tenant_id,
      engine: EngineKind::Pg,
      db_id: DatabaseId::new(1),
    },
    ConnLeaseScope::Role {
      tenant_id,
      engine: EngineKind::Pg,
      role_id: RoleId::new(11),
    },
  ]
}

#[test]
fn connection_cap_takes_the_smallest_tenant_allocation_and_role_layer() -> TestResult {
  let plane = local_plane(4)?;
  // tenant 3, allocation 2, role unlimited -> cap 2.
  plane.install_snapshot(snapshot(EnabledEngineSet::ALL, false, 3, 2, -1));
  let tenant_id = TenantId::new(7);
  let db_id = DatabaseId::new(1);
  let role_id = RoleId::new(11);
  plane.set_now_ms(1);
  plane.install_conn_slice(lease_slice(ConnLeaseScope::Tenant { tenant_id }, 3, 1_000));
  plane.install_conn_slice(lease_slice(
    ConnLeaseScope::Engine {
      tenant_id,
      engine: EngineKind::Pg,
    },
    2,
    1_000,
  ));

  let first = plane.acquire_conn(EngineKind::Pg, tenant_id, db_id, role_id, 0)?;
  let second = plane.acquire_conn(EngineKind::Pg, tenant_id, db_id, role_id, 0)?;
  assert!(matches!(
    plane.acquire_conn(EngineKind::Pg, tenant_id, db_id, role_id, 0),
    Err(Error::ConnLimitExceeded {
      cap: 2,
      used: 2,
      ..
    })
  ));

  plane.release_conn(second)?;
  assert!(
    plane
      .acquire_conn(EngineKind::Pg, tenant_id, db_id, role_id, 0)
      .is_ok()
  );
  plane.release_conn(first)?;
  Ok(())
}

#[test]
fn tenant_cap_is_shared_across_every_engine() -> TestResult {
  let plane = local_plane(4)?;
  plane.install_snapshot(snapshot(EnabledEngineSet::ALL, false, 1, 0, -1));
  let tenant_id = TenantId::new(7);
  let db_id = DatabaseId::new(1);
  let role_id = RoleId::new(11);
  plane.set_now_ms(1);
  plane.install_conn_slice(lease_slice(ConnLeaseScope::Tenant { tenant_id }, 1, 1_000));

  let first = plane.acquire_conn(EngineKind::Pg, tenant_id, db_id, role_id, 0)?;
  assert!(matches!(
    plane.acquire_conn(EngineKind::MariaDb, tenant_id, db_id, role_id, 0),
    Err(Error::ConnLimitExceeded { cap: 1, .. })
  ));
  plane.release_conn(first)?;
  assert!(
    plane
      .acquire_conn(EngineKind::MariaDb, tenant_id, db_id, role_id, 0)
      .is_ok()
  );
  Ok(())
}

#[test]
fn engine_cap_is_counted_per_engine() -> TestResult {
  let plane = local_plane(4)?;
  plane.install_snapshot(snapshot(EnabledEngineSet::ALL, false, 0, 1, -1));
  let tenant_id = TenantId::new(7);
  let db_id = DatabaseId::new(1);
  let role_id = RoleId::new(11);
  plane.set_now_ms(1);
  for engine in [EngineKind::Pg, EngineKind::MariaDb] {
    plane.install_conn_slice(lease_slice(
      ConnLeaseScope::Engine { tenant_id, engine },
      1,
      1_000,
    ));
  }

  let pg = plane.acquire_conn(EngineKind::Pg, tenant_id, db_id, role_id, 0)?;
  assert!(matches!(
    plane.acquire_conn(EngineKind::Pg, tenant_id, db_id, role_id, 0),
    Err(Error::ConnLimitExceeded { cap: 1, .. })
  ));
  // Another engine owns an independent allocation counter.
  let maria = plane.acquire_conn(EngineKind::MariaDb, tenant_id, db_id, role_id, 0)?;
  plane.release_conn(maria)?;
  plane.release_conn(pg)?;
  Ok(())
}

#[test]
fn role_connection_limit_tightens_an_unlimited_tenant() -> TestResult {
  let plane = local_plane(4)?;
  plane.install_snapshot(snapshot(EnabledEngineSet::ALL, false, 0, 0, 1));
  let tenant_id = TenantId::new(7);
  let db_id = DatabaseId::new(1);
  let role_id = RoleId::new(11);
  plane.set_now_ms(1);
  plane.install_conn_slice(lease_slice(
    ConnLeaseScope::Role {
      tenant_id,
      engine: EngineKind::MariaDb,
      role_id,
    },
    1,
    1_000,
  ));

  let lease = plane.acquire_conn(EngineKind::MariaDb, tenant_id, db_id, role_id, 0)?;
  assert!(matches!(
    plane.acquire_conn(EngineKind::MariaDb, tenant_id, db_id, role_id, 0),
    Err(Error::ConnLimitExceeded { cap: 1, .. })
  ));
  plane.release_conn(lease)?;
  assert!(
    plane
      .acquire_conn(EngineKind::MariaDb, tenant_id, db_id, role_id, 0)
      .is_ok()
  );
  Ok(())
}

#[test]
fn zero_role_connection_limit_forbids_every_connection() -> TestResult {
  let plane = local_plane(4)?;
  let snap = snapshot(EnabledEngineSet::ALL, false, 0, 0, 0);
  assert_eq!(snap.conn_cap(EngineKind::Pg, None), None);
  assert_eq!(snap.conn_cap(EngineKind::Pg, snap.role_li.first()), Some(0));
  plane.install_snapshot(snap);
  let tenant_id = TenantId::new(7);
  let db_id = DatabaseId::new(1);
  let role_id = RoleId::new(11);

  assert!(matches!(
    plane.acquire_conn(EngineKind::Pg, tenant_id, db_id, role_id, 0),
    Err(Error::ConnLimitExceeded {
      cap: 0,
      used: 0,
      ..
    })
  ));
  Ok(())
}

#[test]
fn disabled_engine_and_revoked_role_cannot_acquire_a_lease() -> TestResult {
  let plane = local_plane(4)?;
  let mut only_pg = EnabledEngineSet::NONE;
  only_pg.insert(EngineKind::Pg);
  plane.install_snapshot(snapshot(only_pg, false, 0, 0, -1));
  let tenant_id = TenantId::new(7);
  let db_id = DatabaseId::new(1);
  let role_id = RoleId::new(11);

  assert!(matches!(
    plane.acquire_conn(EngineKind::Valkey, tenant_id, db_id, role_id, 0),
    Err(Error::EngineDisabled { .. })
  ));

  // The role may be revoked between login and lease acquisition.
  let mut revoked = snapshot(EnabledEngineSet::ALL, false, 0, 0, -1);
  for role in &mut revoked.role_li {
    role.can_login = false;
  }
  plane.install_snapshot(revoked);
  assert!(matches!(
    plane.acquire_conn(EngineKind::Pg, tenant_id, db_id, role_id, 0),
    Err(Error::RoleNotAuthorized)
  ));
  Ok(())
}

#[test]
fn double_release_is_reported_as_underflow() -> TestResult {
  let plane = local_plane(4)?;
  // A finite tenant layer owns a resident counter and slice, so the first
  // release leaves the row behind and the second one is detected.
  plane.install_snapshot(snapshot(EnabledEngineSet::ALL, false, 1, 0, -1));
  let tenant_id = TenantId::new(7);
  let db_id = DatabaseId::new(1);
  let role_id = RoleId::new(11);
  plane.set_now_ms(1);
  plane.install_conn_slice(lease_slice(ConnLeaseScope::Tenant { tenant_id }, 1, 1_000));
  let lease = plane.acquire_conn(EngineKind::Pg, tenant_id, db_id, role_id, 0)?;
  plane.release_conn(lease)?;
  let stale = ConnLease::new(EngineKind::Pg, tenant_id, db_id, role_id);
  assert!(matches!(
    plane.release_conn(stale),
    Err(Error::LeaseUnderflow)
  ));
  Ok(())
}

#[test]
fn unlimited_layers_keep_no_connection_row() -> TestResult {
  let plane = local_plane(4)?;
  // Every layer is unlimited: no counter and no slice is involved.
  plane.install_snapshot(snapshot(EnabledEngineSet::ALL, false, 0, 0, -1));
  let tenant_id = TenantId::new(7);
  let role_id = RoleId::new(11);

  let mut lease_li = Vec::new();
  for db in 0..1_024_u64 {
    lease_li.push(plane.acquire_conn(
      EngineKind::Pg,
      tenant_id,
      DatabaseId::new(db),
      role_id,
      0,
    )?);
  }
  assert_eq!(
    plane.resident_scope_cnt(),
    0,
    "an unlimited connection must not allocate a scope row"
  );
  assert_eq!(plane.active_lease_cnt(), 0);

  for lease in lease_li {
    plane.release_conn(lease)?;
  }
  assert_eq!(plane.resident_scope_cnt(), 0);
  Ok(())
}

#[test]
fn finite_layers_only_allocate_their_own_rows() -> TestResult {
  let plane = local_plane(4)?;
  // Only the tenant layer is finite; the engine, database and role layers are
  // unlimited, so a thousand distinct databases still own one tenant row.
  plane.install_snapshot(snapshot(EnabledEngineSet::ALL, false, 2_048, 0, -1));
  let tenant_id = TenantId::new(7);
  plane.set_now_ms(1);
  plane.install_conn_slice(lease_slice(
    ConnLeaseScope::Tenant { tenant_id },
    2_048,
    1_000,
  ));
  let mut lease_li = Vec::new();
  for db in 0..1_024_u64 {
    lease_li.push(plane.acquire_conn(
      EngineKind::Pg,
      tenant_id,
      DatabaseId::new(db),
      RoleId::new(11),
      0,
    )?);
  }
  assert_eq!(plane.resident_scope_cnt(), 1);
  for lease in lease_li {
    plane.release_conn(lease)?;
  }
  Ok(())
}

#[test]
fn role_cap_is_accounted_per_role() -> TestResult {
  let mut snapshot = snapshot(EnabledEngineSet::ALL, false, 0, 0, 1);
  let mut second = snapshot.role_li[0].clone();
  second.role_id = RoleId::new(12);
  snapshot.role_li.push(second);
  let plane = local_plane(4)?;
  plane.install_snapshot(snapshot);
  let tenant_id = TenantId::new(7);
  let db_id = DatabaseId::new(1);
  plane.set_now_ms(1);
  for role_id in [RoleId::new(11), RoleId::new(12)] {
    plane.install_conn_slice(lease_slice(
      ConnLeaseScope::Role {
        tenant_id,
        engine: EngineKind::Pg,
        role_id,
      },
      1,
      1_000,
    ));
  }

  let first = plane.acquire_conn(EngineKind::Pg, tenant_id, db_id, RoleId::new(11), 0)?;
  let other = plane.acquire_conn(EngineKind::Pg, tenant_id, db_id, RoleId::new(12), 0)?;
  assert!(
    plane
      .acquire_conn(EngineKind::Pg, tenant_id, db_id, RoleId::new(11), 0)
      .is_err()
  );
  plane.release_conn(other)?;
  assert!(
    plane
      .acquire_conn(EngineKind::Pg, tenant_id, db_id, RoleId::new(11), 0)
      .is_err()
  );
  plane.release_conn(first)?;
  assert!(
    plane
      .acquire_conn(EngineKind::Pg, tenant_id, db_id, RoleId::new(11), 0)
      .is_ok()
  );
  Ok(())
}

#[test]
fn node_quota_slice_caps_a_finite_engine_until_it_expires() -> TestResult {
  let plane = local_plane(4)?;
  plane.install_snapshot(snapshot(EnabledEngineSet::ALL, false, 0, 8, -1));
  let tenant_id = TenantId::new(7);
  let db_id = DatabaseId::new(1);
  let role_id = RoleId::new(11);
  let scope = ConnLeaseScope::Engine {
    tenant_id,
    engine: EngineKind::Pg,
  };
  plane.install_conn_slice(lease_slice(scope, 1, 10));
  plane.set_now_ms(1);

  let lease = plane.acquire_conn(EngineKind::Pg, tenant_id, db_id, role_id, 0)?;
  assert!(matches!(
    plane.acquire_conn(EngineKind::Pg, tenant_id, db_id, role_id, 0),
    Err(Error::ConnLimitExceeded { cap: 1, .. })
  ));
  plane.release_conn(lease)?;

  // An expired slice never falls back to the cluster-level allocation cap.
  plane.set_now_ms(11);
  assert!(matches!(
    plane.acquire_conn(EngineKind::Pg, tenant_id, db_id, role_id, 0),
    Err(Error::ConnLimitExceeded { cap: 0, .. })
  ));
  plane.install_conn_slice(lease_slice(scope, 1, 20));
  assert!(
    plane
      .acquire_conn(EngineKind::Pg, tenant_id, db_id, role_id, 0)
      .is_ok()
  );
  Ok(())
}

#[test]
fn distributed_plane_rejects_a_connection_without_a_slice() -> TestResult {
  let plane = TenantPlane::with_store(
    4,
    NoopLoader,
    LocalLeaseStore::new(),
    NodeId::new(1).expect("non-zero"),
    LeaseOwnerId::default(),
  )?;
  plane.install_snapshot(snapshot(EnabledEngineSet::ALL, false, 0, 4, -1));
  plane.set_now_ms(1);
  let tenant_id = TenantId::new(7);
  let db_id = DatabaseId::new(1);
  let role_id = RoleId::new(11);

  assert!(matches!(
    plane.acquire_conn(EngineKind::Pg, tenant_id, db_id, role_id, 0),
    Err(Error::ConnLimitExceeded { cap: 0, .. })
  ));

  let scope = ConnLeaseScope::Engine {
    tenant_id,
    engine: EngineKind::Pg,
  };
  plane.install_conn_slice(lease_slice(scope, 2, 100));
  let first = plane.acquire_conn(EngineKind::Pg, tenant_id, db_id, role_id, 0)?;
  let second = plane.acquire_conn(EngineKind::Pg, tenant_id, db_id, role_id, 0)?;
  assert!(matches!(
    plane.acquire_conn(EngineKind::Pg, tenant_id, db_id, role_id, 0),
    Err(Error::ConnLimitExceeded { cap: 2, .. })
  ));
  plane.release_conn(second)?;
  plane.release_conn(first)?;
  Ok(())
}

#[test]
fn distributed_plane_reserves_a_slice_on_demand() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let plane = TenantPlane::with_store(
      4,
      NoopLoader,
      LocalLeaseStore::new(),
      NodeId::new(1).expect("non-zero"),
      LeaseOwnerId::default(),
    )?;
    plane.install_snapshot(snapshot(EnabledEngineSet::ALL, false, 0, 2, -1));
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
    assert!(matches!(
      plane
        .acquire_conn_lease(&lookup, TimeoutBudget::empty(), &token)
        .await,
      Err(BaseError::LimitExceeded(_))
    ));
    plane.release_conn_lease(first).await?;
    plane.release_conn_lease(second).await?;
    Ok::<(), BaseError>(())
  })?;
  Ok(())
}

#[test]
fn db_cap_is_enforced_through_resolve_login_with_db() -> TestResult {
  let plane = local_plane(4)?;
  plane.install_snapshot(snapshot(EnabledEngineSet::ALL, false, 0, 0, -1));
  let request = req(EngineKind::Valkey, "app@acme", "3", false);
  let policy = DatabasePolicy::new(DatabaseId::new(3), TimeoutCeiling::default(), 1);
  let lookup = plane.resolve_login_with_db(&request, policy)?;
  assert_eq!(lookup.identity.db_id, DatabaseId::new(3));
  assert_eq!(lookup.db_cap, 1);

  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let abort = AbortSource::new();
    let token = abort.token();
    let first = plane
      .acquire_conn_lease(&lookup, TimeoutBudget::empty(), &token)
      .await?;
    assert!(matches!(
      plane
        .acquire_conn_lease(&lookup, TimeoutBudget::empty(), &token)
        .await,
      Err(BaseError::LimitExceeded(_))
    ));
    plane.release_conn_lease(first).await?;
    Ok::<(), BaseError>(())
  })?;
  Ok(())
}

#[test]
fn sync_acquire_conn_checks_the_database_layer() -> TestResult {
  let plane = local_plane(4)?;
  plane.install_snapshot(snapshot(EnabledEngineSet::ALL, false, 0, 0, -1));
  let tenant_id = TenantId::new(7);
  let role_id = RoleId::new(11);
  let db_id = DatabaseId::new(3);
  plane.set_now_ms(1);
  for db_id in [DatabaseId::new(3), DatabaseId::new(4)] {
    plane.install_conn_slice(lease_slice(
      ConnLeaseScope::Database {
        tenant_id,
        engine: EngineKind::Pg,
        db_id,
      },
      1,
      1_000,
    ));
  }
  let first = plane.acquire_conn(EngineKind::Pg, tenant_id, db_id, role_id, 1)?;
  assert!(matches!(
    plane.acquire_conn(EngineKind::Pg, tenant_id, db_id, role_id, 1),
    Err(Error::ConnLimitExceeded { cap: 1, .. })
  ));
  plane.release_conn(first)?;
  assert!(
    plane
      .acquire_conn(EngineKind::Pg, tenant_id, DatabaseId::new(4), role_id, 1)
      .is_ok()
  );
  Ok(())
}

#[test]
fn releasing_an_unlimited_lease_does_not_consume_the_new_quota() -> TestResult {
  let plane = local_plane(4)?;
  let tenant_id = TenantId::new(7);
  let db_id = DatabaseId::new(1);
  let role_id = RoleId::new(11);

  // Every layer is unlimited when A is acquired, so A owns no counter.
  plane.install_snapshot(snapshot(EnabledEngineSet::ALL, false, 0, 0, -1));
  let a = plane.acquire_conn(EngineKind::Pg, tenant_id, db_id, role_id, 0)?;
  assert_eq!(plane.resident_scope_cnt(), 0);

  // Tighten the tenant layer and grant exactly one connection to B.
  plane.install_snapshot(snapshot_at(
    Tso::new(200),
    EnabledEngineSet::ALL,
    false,
    1,
    0,
    -1,
  ));
  plane.set_now_ms(1);
  plane.install_conn_slice(lease_slice(ConnLeaseScope::Tenant { tenant_id }, 1, 1_000));
  let b = plane.acquire_conn(EngineKind::Pg, tenant_id, db_id, role_id, 0)?;
  assert!(matches!(
    plane.acquire_conn(EngineKind::Pg, tenant_id, db_id, role_id, 0),
    Err(Error::ConnLimitExceeded { cap: 1, .. })
  ));

  // A's token records that it counted no layer, so releasing it must leave
  // B's tenant counter intact.
  plane.release_conn(a)?;
  assert!(matches!(
    plane.acquire_conn(EngineKind::Pg, tenant_id, db_id, role_id, 0),
    Err(Error::ConnLimitExceeded { cap: 1, .. })
  ));

  plane.release_conn(b)?;
  let c = plane.acquire_conn(EngineKind::Pg, tenant_id, db_id, role_id, 0)?;
  plane.release_conn(c)?;
  Ok(())
}

#[test]
fn releasing_the_finite_lease_first_returns_only_its_own_layer() -> TestResult {
  let plane = local_plane(4)?;
  let tenant_id = TenantId::new(7);
  let db_id = DatabaseId::new(1);
  let role_id = RoleId::new(11);

  plane.install_snapshot(snapshot(EnabledEngineSet::ALL, false, 0, 0, -1));
  let unlimited = plane.acquire_conn(EngineKind::Pg, tenant_id, db_id, role_id, 0)?;
  plane.install_snapshot(snapshot_at(
    Tso::new(200),
    EnabledEngineSet::ALL,
    false,
    1,
    0,
    -1,
  ));
  plane.set_now_ms(1);
  plane.install_conn_slice(lease_slice(ConnLeaseScope::Tenant { tenant_id }, 1, 1_000));
  let finite = plane.acquire_conn(EngineKind::Pg, tenant_id, db_id, role_id, 0)?;

  // The finite lease exits first and frees the only slot.
  plane.release_conn(finite)?;
  let next = plane.acquire_conn(EngineKind::Pg, tenant_id, db_id, role_id, 0)?;
  // Releasing the old unlimited lease must not free the slot that `next` now
  // owns.
  plane.release_conn(unlimited)?;
  assert!(matches!(
    plane.acquire_conn(EngineKind::Pg, tenant_id, db_id, role_id, 0),
    Err(Error::ConnLimitExceeded { cap: 1, .. })
  ));
  plane.release_conn(next)?;
  Ok(())
}

#[test]
fn every_layer_switched_after_an_unlimited_lease_keeps_its_counter() -> TestResult {
  let tenant_id = TenantId::new(7);
  let db_id = DatabaseId::new(1);
  let role_id = RoleId::new(11);

  for layer in 0..4_usize {
    let plane = local_plane(4)?;
    plane.install_snapshot(snapshot(EnabledEngineSet::ALL, false, 0, 0, -1));
    let unlimited = plane.acquire_conn(EngineKind::Pg, tenant_id, db_id, role_id, 0)?;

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
      0 => ConnLeaseScope::Tenant { tenant_id },
      1 => ConnLeaseScope::Engine {
        tenant_id,
        engine: EngineKind::Pg,
      },
      2 => ConnLeaseScope::Database {
        tenant_id,
        engine: EngineKind::Pg,
        db_id,
      },
      _ => ConnLeaseScope::Role {
        tenant_id,
        engine: EngineKind::Pg,
        role_id,
      },
    };
    plane.install_conn_slice(lease_slice(scope, 1, 1_000));

    let finite = plane.acquire_conn(EngineKind::Pg, tenant_id, db_id, role_id, db_cap)?;
    assert!(
      plane
        .acquire_conn(EngineKind::Pg, tenant_id, db_id, role_id, db_cap)
        .is_err(),
      "layer {layer} must reject a second connection"
    );
    plane.release_conn(unlimited)?;
    assert!(
      plane
        .acquire_conn(EngineKind::Pg, tenant_id, db_id, role_id, db_cap)
        .is_err(),
      "releasing an unlimited lease must not free layer {layer}"
    );
    plane.release_conn(finite)?;
    assert!(
      plane
        .acquire_conn(EngineKind::Pg, tenant_id, db_id, role_id, db_cap)
        .is_ok(),
      "layer {layer} must free its counter when the finite lease exits"
    );
  }
  Ok(())
}

#[test]
fn unlimited_leases_on_other_databases_and_roles_leave_the_scope_intact() -> TestResult {
  let plane = local_plane(4)?;
  let tenant_id = TenantId::new(7);
  let db_id = DatabaseId::new(1);
  let role_id = RoleId::new(11);

  let mut unlimited = snapshot(EnabledEngineSet::ALL, false, 0, 0, -1);
  let mut second_role = unlimited.role_li[0].clone();
  second_role.role_id = RoleId::new(12);
  unlimited.role_li.push(second_role);
  plane.install_snapshot(unlimited);
  let other_db = plane.acquire_conn(EngineKind::Pg, tenant_id, DatabaseId::new(2), role_id, 0)?;
  let other_role = plane.acquire_conn(EngineKind::Pg, tenant_id, db_id, RoleId::new(12), 0)?;
  let target = plane.acquire_conn(EngineKind::Pg, tenant_id, db_id, role_id, 0)?;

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
      tenant_id,
      engine: EngineKind::Pg,
      db_id,
    },
    1,
    1_000,
  ));
  plane.install_conn_slice(lease_slice(
    ConnLeaseScope::Role {
      tenant_id,
      engine: EngineKind::Pg,
      role_id,
    },
    1,
    1_000,
  ));
  let finite = plane.acquire_conn(EngineKind::Pg, tenant_id, db_id, role_id, 1)?;

  plane.release_conn(other_db)?;
  plane.release_conn(other_role)?;
  plane.release_conn(target)?;
  assert!(
    plane
      .acquire_conn(EngineKind::Pg, tenant_id, db_id, role_id, 1)
      .is_err()
  );
  plane.release_conn(finite)?;
  assert!(
    plane
      .acquire_conn(EngineKind::Pg, tenant_id, db_id, role_id, 1)
      .is_ok()
  );
  Ok(())
}

#[test]
fn a_failed_finite_acquisition_leaves_the_earlier_lease_releasable() -> TestResult {
  let plane = local_plane(4)?;
  let tenant_id = TenantId::new(7);
  let db_id = DatabaseId::new(1);
  let role_id = RoleId::new(11);

  plane.install_snapshot(snapshot(EnabledEngineSet::ALL, false, 0, 0, -1));
  let unlimited = plane.acquire_conn(EngineKind::Pg, tenant_id, db_id, role_id, 0)?;

  // The tenant layer passes, then the database layer has no grant and fails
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
  plane.install_conn_slice(lease_slice(ConnLeaseScope::Tenant { tenant_id }, 2, 1_000));
  assert!(matches!(
    plane.acquire_conn(EngineKind::Pg, tenant_id, db_id, role_id, 1),
    Err(Error::ConnLimitExceeded { cap: 0, .. })
  ));

  // The failed attempt must not hold a tenant slot or poison A's release.
  let first = plane.acquire_conn(EngineKind::Pg, tenant_id, db_id, role_id, 0)?;
  let second = plane.acquire_conn(EngineKind::Pg, tenant_id, db_id, role_id, 0)?;
  assert!(matches!(
    plane.acquire_conn(EngineKind::Pg, tenant_id, db_id, role_id, 0),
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
    let tenant_id = TenantId::new(7);
    let db_id = DatabaseId::new(1);
    let role_id = RoleId::new(11);
    let scope = ConnLeaseScope::Tenant { tenant_id };

    plane.install_snapshot(snapshot(EnabledEngineSet::ALL, false, 0, 0, -1));
    let unlimited = plane.acquire_conn(EngineKind::Pg, tenant_id, db_id, role_id, 0)?;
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
    let finite = plane.acquire_conn(EngineKind::Pg, tenant_id, db_id, role_id, 0)?;

    // The unlimited token owns no layer, so its idle release must neither free
    // the counter nor flush the slice that the finite connection owns.
    plane.release_conn_lease(unlimited).await?;
    assert!(plane.lease_slice(scope).is_some());
    assert!(matches!(
      plane.acquire_conn(EngineKind::Pg, tenant_id, db_id, role_id, 0),
      Err(Error::ConnLimitExceeded { cap: 1, .. })
    ));

    plane.release_conn_lease(finite).await?;
    assert!(
      plane
        .acquire_conn(EngineKind::Pg, tenant_id, db_id, role_id, 0)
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
    // The tenant layer grants, but the role cap is known to be zero before any
    // remote call. A previous implementation reserved the tenant slice and then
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
    let tenant_scope = ConnLeaseScope::Tenant {
      tenant_id: TenantId::new(7),
    };
    assert!(plane.lease_slice(tenant_scope).is_none());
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
    // The peer consumes the single engine slot while leaving tenant quota.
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
    let tenant_scope = ConnLeaseScope::Tenant {
      tenant_id: TenantId::new(7),
    };
    let engine_scope = ConnLeaseScope::Engine {
      tenant_id: TenantId::new(7),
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
      assert!(plane.lease_slice(tenant_scope).is_none());
      assert!(gate.slice_of(tenant_scope, node1).is_none());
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
      tenant_id: TenantId::new(7),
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
    let tenant_scope = ConnLeaseScope::Tenant {
      tenant_id: TenantId::new(7),
    };
    let node1 = NodeId::new(1).expect("non-zero node id");
    gate.fail_release_on(tenant_scope);
    assert!(matches!(
      plane
        .acquire_conn_lease(&lookup, TimeoutBudget::empty(), &token)
        .await,
      Err(BaseError::LimitExceeded(_))
    ));
    // The backend rejected the return, so the handle stays scheduled.
    assert!(plane.lease_slice(tenant_scope).is_some());
    assert_eq!(plane.resident_scope_cnt(), 1);
    plane
      .flush_disconnect_grace(TimeoutBudget::empty(), &token)
      .await?;
    assert_eq!(plane.resident_scope_cnt(), 0);
    assert!(gate.slice_of(tenant_scope, node1).is_none());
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
    let tenant_scope = ConnLeaseScope::Tenant {
      tenant_id: TenantId::new(7),
    };
    let shared = plane.lease_slice(tenant_scope).expect("tenant slice");
    plane.release_conn_lease(second).await?;
    // One holder remains, so the shared slice must not be flushed.
    assert_eq!(plane.lease_slice(tenant_scope), Some(shared));
    gate.now_ms.set(LEASE_TTL_MS - LEASE_RENEW_MARGIN_MS + 1);
    let renewed = plane
      .renew_active_lease_li(TimeoutBudget::empty(), &token)
      .await?;
    assert_eq!(renewed, 2);
    let renewed_slice = plane
      .lease_slice(tenant_scope)
      .expect("renewed tenant slice");
    assert_eq!(
      renewed_slice.expires_at_ms,
      gate.now_ms.get() + LEASE_TTL_MS
    );
    plane.release_conn_lease(first).await?;
    Ok::<(), BaseError>(())
  })?;
  Ok(())
}
