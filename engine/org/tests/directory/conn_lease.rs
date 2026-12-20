//! Connection leases, quota slices and per-role accounting.

use std::rc::Rc;

use anydb_base::{
  DatabaseId, EngineKind, Error as BaseError, LeaseOwnerId, NodeId, OrgId, RoleId, TimeoutBudget,
  TimeoutCeiling, Tso,
};
use anydb_engine_spi::{ConnLease, EngineAuthSpi};
use anydb_org::{ConnLeaseScope, DatabasePolicy, EnabledEngineSet, Error, OrgPlane};
use hio::MockRuntime;
use hio_sync::AbortSource;

use crate::support::*;

type TestResult = Result<(), BaseError>;
type GatePlane = OrgPlane<NoopLoader, GateStore>;

/// Creates one plane of the gated store with an explicit node identity.
pub(super) fn gate_plane(gate: &Rc<GateState>, node: u64) -> Result<GatePlane, BaseError> {
  Ok(OrgPlane::with_store(
    8,
    NoopLoader,
    GateStore::new(Rc::clone(gate)),
    NodeId::new(node).expect("non-zero node id"),
    LeaseOwnerId::default(),
  )?)
}

/// Four quota scopes of one Pg connection.
pub(super) fn pg_scope_li() -> [ConnLeaseScope; 4] {
  let org_id = OrgId::new(7);
  [
    ConnLeaseScope::Org { org_id },
    ConnLeaseScope::Engine {
      org_id,
      engine: EngineKind::Pg,
    },
    ConnLeaseScope::Database {
      org_id,
      engine: EngineKind::Pg,
      db_id: DatabaseId::new(1),
    },
    ConnLeaseScope::Role {
      org_id,
      engine: EngineKind::Pg,
      role_id: RoleId::new(11),
    },
  ]
}

#[test]
fn connection_cap_takes_the_smallest_org_allocation_and_role_layer() -> TestResult {
  let plane = local_plane(4)?;
  // org 3, allocation 2, role unlimited -> cap 2.
  plane.install_snapshot(snapshot(EnabledEngineSet::ALL, false, 3, 2, -1));
  let org_id = OrgId::new(7);
  let db_id = DatabaseId::new(1);
  let role_id = RoleId::new(11);
  plane.set_now_ms(1);
  plane.install_conn_slice(lease_slice(ConnLeaseScope::Org { org_id }, 3, 1_000));
  plane.install_conn_slice(lease_slice(
    ConnLeaseScope::Engine {
      org_id,
      engine: EngineKind::Pg,
    },
    2,
    1_000,
  ));

  let first = plane.acquire_conn(EngineKind::Pg, org_id, db_id, role_id, 0)?;
  let second = plane.acquire_conn(EngineKind::Pg, org_id, db_id, role_id, 0)?;
  assert!(matches!(
    plane.acquire_conn(EngineKind::Pg, org_id, db_id, role_id, 0),
    Err(Error::ConnLimitExceeded {
      cap: 2,
      used: 2,
      ..
    })
  ));

  plane.release_conn(second)?;
  assert!(
    plane
      .acquire_conn(EngineKind::Pg, org_id, db_id, role_id, 0)
      .is_ok()
  );
  plane.release_conn(first)?;
  Ok(())
}

#[test]
fn org_cap_is_shared_across_every_engine() -> TestResult {
  let plane = local_plane(4)?;
  plane.install_snapshot(snapshot(EnabledEngineSet::ALL, false, 1, 0, -1));
  let org_id = OrgId::new(7);
  let db_id = DatabaseId::new(1);
  let role_id = RoleId::new(11);
  plane.set_now_ms(1);
  plane.install_conn_slice(lease_slice(ConnLeaseScope::Org { org_id }, 1, 1_000));

  let first = plane.acquire_conn(EngineKind::Pg, org_id, db_id, role_id, 0)?;
  assert!(matches!(
    plane.acquire_conn(EngineKind::MariaDb, org_id, db_id, role_id, 0),
    Err(Error::ConnLimitExceeded { cap: 1, .. })
  ));
  plane.release_conn(first)?;
  assert!(
    plane
      .acquire_conn(EngineKind::MariaDb, org_id, db_id, role_id, 0)
      .is_ok()
  );
  Ok(())
}

#[test]
fn engine_cap_is_counted_per_engine() -> TestResult {
  let plane = local_plane(4)?;
  plane.install_snapshot(snapshot(EnabledEngineSet::ALL, false, 0, 1, -1));
  let org_id = OrgId::new(7);
  let db_id = DatabaseId::new(1);
  let role_id = RoleId::new(11);
  plane.set_now_ms(1);
  for engine in [EngineKind::Pg, EngineKind::MariaDb] {
    plane.install_conn_slice(lease_slice(
      ConnLeaseScope::Engine { org_id, engine },
      1,
      1_000,
    ));
  }

  let pg = plane.acquire_conn(EngineKind::Pg, org_id, db_id, role_id, 0)?;
  assert!(matches!(
    plane.acquire_conn(EngineKind::Pg, org_id, db_id, role_id, 0),
    Err(Error::ConnLimitExceeded { cap: 1, .. })
  ));
  // Another engine owns an independent allocation counter.
  let maria = plane.acquire_conn(EngineKind::MariaDb, org_id, db_id, role_id, 0)?;
  plane.release_conn(maria)?;
  plane.release_conn(pg)?;
  Ok(())
}

#[test]
fn role_connection_limit_tightens_an_unlimited_org() -> TestResult {
  let plane = local_plane(4)?;
  plane.install_snapshot(snapshot(EnabledEngineSet::ALL, false, 0, 0, 1));
  let org_id = OrgId::new(7);
  let db_id = DatabaseId::new(1);
  let role_id = RoleId::new(11);
  plane.set_now_ms(1);
  plane.install_conn_slice(lease_slice(
    ConnLeaseScope::Role {
      org_id,
      engine: EngineKind::MariaDb,
      role_id,
    },
    1,
    1_000,
  ));

  let lease = plane.acquire_conn(EngineKind::MariaDb, org_id, db_id, role_id, 0)?;
  assert!(matches!(
    plane.acquire_conn(EngineKind::MariaDb, org_id, db_id, role_id, 0),
    Err(Error::ConnLimitExceeded { cap: 1, .. })
  ));
  plane.release_conn(lease)?;
  assert!(
    plane
      .acquire_conn(EngineKind::MariaDb, org_id, db_id, role_id, 0)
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
  let org_id = OrgId::new(7);
  let db_id = DatabaseId::new(1);
  let role_id = RoleId::new(11);

  assert!(matches!(
    plane.acquire_conn(EngineKind::Pg, org_id, db_id, role_id, 0),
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
  let org_id = OrgId::new(7);
  let db_id = DatabaseId::new(1);
  let role_id = RoleId::new(11);

  assert!(matches!(
    plane.acquire_conn(EngineKind::Valkey, org_id, db_id, role_id, 0),
    Err(Error::EngineDisabled { .. })
  ));

  // The role may be revoked between login and lease acquisition.
  let mut revoked = snapshot(EnabledEngineSet::ALL, false, 0, 0, -1);
  for role in &mut revoked.role_li {
    role.can_login = false;
  }
  plane.install_snapshot(revoked);
  assert!(matches!(
    plane.acquire_conn(EngineKind::Pg, org_id, db_id, role_id, 0),
    Err(Error::RoleNotAuthorized)
  ));
  Ok(())
}

#[test]
fn double_release_is_reported_as_underflow() -> TestResult {
  let plane = local_plane(4)?;
  // A finite org layer owns a resident counter and slice, so the first
  // release leaves the row behind and the second one is detected.
  plane.install_snapshot(snapshot(EnabledEngineSet::ALL, false, 1, 0, -1));
  let org_id = OrgId::new(7);
  let db_id = DatabaseId::new(1);
  let role_id = RoleId::new(11);
  plane.set_now_ms(1);
  plane.install_conn_slice(lease_slice(ConnLeaseScope::Org { org_id }, 1, 1_000));
  let lease = plane.acquire_conn(EngineKind::Pg, org_id, db_id, role_id, 0)?;
  plane.release_conn(lease)?;
  let stale = ConnLease::new(EngineKind::Pg, org_id, db_id, role_id);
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
  let org_id = OrgId::new(7);
  let role_id = RoleId::new(11);

  let mut lease_li = Vec::new();
  for db in 0..1_024_u64 {
    lease_li.push(plane.acquire_conn(EngineKind::Pg, org_id, DatabaseId::new(db), role_id, 0)?);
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
  // Only the org layer is finite; the engine, database and role layers are
  // unlimited, so a thousand distinct databases still own one org row.
  plane.install_snapshot(snapshot(EnabledEngineSet::ALL, false, 2_048, 0, -1));
  let org_id = OrgId::new(7);
  plane.set_now_ms(1);
  plane.install_conn_slice(lease_slice(ConnLeaseScope::Org { org_id }, 2_048, 1_000));
  let mut lease_li = Vec::new();
  for db in 0..1_024_u64 {
    lease_li.push(plane.acquire_conn(
      EngineKind::Pg,
      org_id,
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
  let org_id = OrgId::new(7);
  let db_id = DatabaseId::new(1);
  plane.set_now_ms(1);
  for role_id in [RoleId::new(11), RoleId::new(12)] {
    plane.install_conn_slice(lease_slice(
      ConnLeaseScope::Role {
        org_id,
        engine: EngineKind::Pg,
        role_id,
      },
      1,
      1_000,
    ));
  }

  let first = plane.acquire_conn(EngineKind::Pg, org_id, db_id, RoleId::new(11), 0)?;
  let other = plane.acquire_conn(EngineKind::Pg, org_id, db_id, RoleId::new(12), 0)?;
  assert!(
    plane
      .acquire_conn(EngineKind::Pg, org_id, db_id, RoleId::new(11), 0)
      .is_err()
  );
  plane.release_conn(other)?;
  assert!(
    plane
      .acquire_conn(EngineKind::Pg, org_id, db_id, RoleId::new(11), 0)
      .is_err()
  );
  plane.release_conn(first)?;
  assert!(
    plane
      .acquire_conn(EngineKind::Pg, org_id, db_id, RoleId::new(11), 0)
      .is_ok()
  );
  Ok(())
}

#[test]
fn node_quota_slice_caps_a_finite_engine_until_it_expires() -> TestResult {
  let plane = local_plane(4)?;
  plane.install_snapshot(snapshot(EnabledEngineSet::ALL, false, 0, 8, -1));
  let org_id = OrgId::new(7);
  let db_id = DatabaseId::new(1);
  let role_id = RoleId::new(11);
  let scope = ConnLeaseScope::Engine {
    org_id,
    engine: EngineKind::Pg,
  };
  plane.install_conn_slice(lease_slice(scope, 1, 10));
  plane.set_now_ms(1);

  let lease = plane.acquire_conn(EngineKind::Pg, org_id, db_id, role_id, 0)?;
  assert!(matches!(
    plane.acquire_conn(EngineKind::Pg, org_id, db_id, role_id, 0),
    Err(Error::ConnLimitExceeded { cap: 1, .. })
  ));
  plane.release_conn(lease)?;

  // An expired slice never falls back to the cluster-level allocation cap.
  plane.set_now_ms(11);
  assert!(matches!(
    plane.acquire_conn(EngineKind::Pg, org_id, db_id, role_id, 0),
    Err(Error::ConnLimitExceeded { cap: 0, .. })
  ));
  plane.install_conn_slice(lease_slice(scope, 1, 20));
  assert!(
    plane
      .acquire_conn(EngineKind::Pg, org_id, db_id, role_id, 0)
      .is_ok()
  );
  Ok(())
}

#[test]
fn distributed_plane_rejects_a_connection_without_a_slice() -> TestResult {
  let plane = OrgPlane::with_store(
    4,
    NoopLoader,
    LocalLeaseStore::new(),
    NodeId::new(1).expect("non-zero"),
    LeaseOwnerId::default(),
  )?;
  plane.install_snapshot(snapshot(EnabledEngineSet::ALL, false, 0, 4, -1));
  plane.set_now_ms(1);
  let org_id = OrgId::new(7);
  let db_id = DatabaseId::new(1);
  let role_id = RoleId::new(11);

  assert!(matches!(
    plane.acquire_conn(EngineKind::Pg, org_id, db_id, role_id, 0),
    Err(Error::ConnLimitExceeded { cap: 0, .. })
  ));

  let scope = ConnLeaseScope::Engine {
    org_id,
    engine: EngineKind::Pg,
  };
  plane.install_conn_slice(lease_slice(scope, 2, 100));
  let first = plane.acquire_conn(EngineKind::Pg, org_id, db_id, role_id, 0)?;
  let second = plane.acquire_conn(EngineKind::Pg, org_id, db_id, role_id, 0)?;
  assert!(matches!(
    plane.acquire_conn(EngineKind::Pg, org_id, db_id, role_id, 0),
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
    let plane = OrgPlane::with_store(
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
  let org_id = OrgId::new(7);
  let role_id = RoleId::new(11);
  let db_id = DatabaseId::new(3);
  plane.set_now_ms(1);
  for db_id in [DatabaseId::new(3), DatabaseId::new(4)] {
    plane.install_conn_slice(lease_slice(
      ConnLeaseScope::Database {
        org_id,
        engine: EngineKind::Pg,
        db_id,
      },
      1,
      1_000,
    ));
  }
  let first = plane.acquire_conn(EngineKind::Pg, org_id, db_id, role_id, 1)?;
  assert!(matches!(
    plane.acquire_conn(EngineKind::Pg, org_id, db_id, role_id, 1),
    Err(Error::ConnLimitExceeded { cap: 1, .. })
  ));
  plane.release_conn(first)?;
  assert!(
    plane
      .acquire_conn(EngineKind::Pg, org_id, DatabaseId::new(4), role_id, 1)
      .is_ok()
  );
  Ok(())
}

#[test]
fn releasing_an_unlimited_lease_does_not_consume_the_new_quota() -> TestResult {
  let plane = local_plane(4)?;
  let org_id = OrgId::new(7);
  let db_id = DatabaseId::new(1);
  let role_id = RoleId::new(11);

  // Every layer is unlimited when A is acquired, so A owns no counter.
  plane.install_snapshot(snapshot(EnabledEngineSet::ALL, false, 0, 0, -1));
  let a = plane.acquire_conn(EngineKind::Pg, org_id, db_id, role_id, 0)?;
  assert_eq!(plane.resident_scope_cnt(), 0);

  // Tighten the org layer and grant exactly one connection to B.
  plane.install_snapshot(snapshot_at(
    Tso::new(200),
    EnabledEngineSet::ALL,
    false,
    1,
    0,
    -1,
  ));
  plane.set_now_ms(1);
  plane.install_conn_slice(lease_slice(ConnLeaseScope::Org { org_id }, 1, 1_000));
  let b = plane.acquire_conn(EngineKind::Pg, org_id, db_id, role_id, 0)?;
  assert!(matches!(
    plane.acquire_conn(EngineKind::Pg, org_id, db_id, role_id, 0),
    Err(Error::ConnLimitExceeded { cap: 1, .. })
  ));

  // A's token records that it counted no layer, so releasing it must leave
  // B's org counter intact.
  plane.release_conn(a)?;
  assert!(matches!(
    plane.acquire_conn(EngineKind::Pg, org_id, db_id, role_id, 0),
    Err(Error::ConnLimitExceeded { cap: 1, .. })
  ));

  plane.release_conn(b)?;
  let c = plane.acquire_conn(EngineKind::Pg, org_id, db_id, role_id, 0)?;
  plane.release_conn(c)?;
  Ok(())
}

#[test]
fn releasing_the_finite_lease_first_returns_only_its_own_layer() -> TestResult {
  let plane = local_plane(4)?;
  let org_id = OrgId::new(7);
  let db_id = DatabaseId::new(1);
  let role_id = RoleId::new(11);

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
  plane.install_conn_slice(lease_slice(ConnLeaseScope::Org { org_id }, 1, 1_000));
  let finite = plane.acquire_conn(EngineKind::Pg, org_id, db_id, role_id, 0)?;

  // The finite lease exits first and frees the only slot.
  plane.release_conn(finite)?;
  let next = plane.acquire_conn(EngineKind::Pg, org_id, db_id, role_id, 0)?;
  // Releasing the old unlimited lease must not free the slot that `next` now
  // owns.
  plane.release_conn(unlimited)?;
  assert!(matches!(
    plane.acquire_conn(EngineKind::Pg, org_id, db_id, role_id, 0),
    Err(Error::ConnLimitExceeded { cap: 1, .. })
  ));
  plane.release_conn(next)?;
  Ok(())
}

