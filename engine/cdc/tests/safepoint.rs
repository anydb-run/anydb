//! Stable PD 9 GC barrier identifiers and lease lifecycle.

use std::error;

use anydb_base::{EngineKind, KeyspaceSlot, Tso};
use anydb_cdc::{Error, SAFE_POINT_TTL_S, SafePointRegistration, service_id_wide};
use anydb_kv::{GcCoordinator, GcPd, MockCluster};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

#[test]
fn service_id_is_keyspace_slot_and_node_namespaced() -> TestResult {
  let cluster = MockCluster::new();
  let keyspace = cluster.codec("anydb")?;
  let slot_li = [
    KeyspaceSlot::Sys,
    KeyspaceSlot::Engine(EngineKind::Pg),
    KeyspaceSlot::Engine(EngineKind::MariaDb),
    KeyspaceSlot::Engine(EngineKind::Oracle),
    KeyspaceSlot::Engine(EngineKind::Valkey),
  ];
  for slot in slot_li {
    for slot_id in 0..3_u64 {
      let registration = SafePointRegistration::new(&keyspace, slot, slot_id, 7);
      let expected = format!(
        "anydb_ks{}_{}_node_7_slot_{slot_id}",
        keyspace.id().get(),
        slot.suffix()
      );
      assert_eq!(registration.service_id(), expected.as_str());
      assert_eq!(registration.slot(), slot);
      assert_eq!(registration.slot_id(), slot_id);
      assert_eq!(registration.node_nonce(), 7);
      assert!(SafePointRegistration::is_namespaced(
        keyspace.id().get(),
        registration.service_id()
      ));
      assert!(GcCoordinator::validate_service_id(
        keyspace.id().get(),
        registration.service_id()
      ));
      assert!(!SafePointRegistration::is_namespaced(
        keyspace.id().get() + 1,
        registration.service_id()
      ));
      assert!(!SafePointRegistration::is_namespaced(
        keyspace.id().get(),
        "foreign"
      ));
    }
  }
  // PostgreSQL replication slots key their barrier by a 64-bit slot hash.
  let wide = service_id_wide(keyspace.id().get(), EngineKind::Pg, 42);
  assert_eq!(wide, format!("anydb_ks{}_pg_slot_42", keyspace.id().get()));
  assert!(SafePointRegistration::is_namespaced(
    keyspace.id().get(),
    &wide
  ));
  Ok(())
}

#[test]
fn node_nonce_keeps_subscriber_apart() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let keyspace = cluster.codec("anydb")?;
    let a = SafePointRegistration::new(&keyspace, KeyspaceSlot::Engine(EngineKind::Pg), 0, 1);
    let b = SafePointRegistration::new(&keyspace, KeyspaceSlot::Engine(EngineKind::Pg), 0, 2);
    assert_ne!(a.service_id(), b.service_id());
    a.arm_default(&cluster, Tso::new(100)).await?;
    b.arm_default(&cluster, Tso::new(200)).await?;
    // Releasing one node's barrier must keep the other node's protection.
    assert_eq!(a.release(&cluster).await?, Tso::new(200));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn arm_renew_and_release_pin_the_minimum() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let keyspace = cluster.codec("anydb")?;
    let low = SafePointRegistration::new(&keyspace, KeyspaceSlot::Engine(EngineKind::Pg), 0, 1);
    let high =
      SafePointRegistration::new(&keyspace, KeyspaceSlot::Engine(EngineKind::Valkey), 1, 1);

    assert_eq!(
      low.arm_default(&cluster, Tso::new(100)).await?,
      Tso::new(100)
    );
    assert_eq!(
      high.arm(&cluster, Tso::new(200), SAFE_POINT_TTL_S).await?,
      Tso::new(100)
    );
    assert_eq!(
      low.arm(&cluster, Tso::new(50), SAFE_POINT_TTL_S).await?,
      Tso::new(50)
    );
    assert_eq!(high.release(&cluster).await?, Tso::new(50));
    assert_eq!(low.release(&cluster).await?, Tso::new(0));

    assert!(matches!(
      low.arm(&cluster, Tso::new(10), 0).await,
      Err(Error::InvalidSafePointTtl)
    ));
    assert!(matches!(
      low.arm(&cluster, Tso::new(10), -1).await,
      Err(Error::InvalidSafePointTtl)
    ));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn a_safe_point_behind_the_gc_bound_is_rejected() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let keyspace = cluster.codec("anydb")?;
    cluster
      .advance_txn_safe_point(keyspace.id().get(), 300)
      .await?;
    let registration =
      SafePointRegistration::new(&keyspace, KeyspaceSlot::Engine(EngineKind::Pg), 0, 1);
    assert!(matches!(
      registration.arm_default(&cluster, Tso::new(200)).await,
      Err(Error::SafePointBehindGc {
        requested: 200,
        min_safe_point: 300
      })
    ));
    // The failed pre-check must not leave a dirty barrier behind.
    assert!(
      cluster
        .get_gc_state(keyspace.id().get())
        .await?
        .barrier_li
        .is_empty()
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn a_zero_or_invalid_safe_point_is_rejected_before_pd_is_touched() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let keyspace = cluster.codec("anydb")?;
    let registration =
      SafePointRegistration::new(&keyspace, KeyspaceSlot::Engine(EngineKind::Pg), 0, 1);
    assert!(matches!(
      registration
        .arm(&cluster, Tso::ZERO, SAFE_POINT_TTL_S)
        .await,
      Err(Error::ZeroSafePoint)
    ));
    assert!(matches!(
      registration.arm(&cluster, Tso::new(100), 0).await,
      Err(Error::InvalidSafePointTtl)
    ));
    assert!(
      cluster
        .get_gc_state(keyspace.id().get())
        .await?
        .barrier_li
        .is_empty()
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn mock_gc_pd_keeps_lease_per_keyspace() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    cluster.add_keyspace("other");
    let first = cluster.codec("anydb")?;
    let second = cluster.codec("other")?;
    let a = SafePointRegistration::new(&first, KeyspaceSlot::Engine(EngineKind::Pg), 0, 1);
    let b = SafePointRegistration::new(&second, KeyspaceSlot::Engine(EngineKind::Pg), 0, 1);
    a.arm_default(&cluster, Tso::new(10)).await?;
    b.arm_default(&cluster, Tso::new(20)).await?;
    assert_eq!(
      cluster.get_gc_state(first.id().get()).await?.gc_safe_point,
      0,
      "GC barriers must not mutate the GC safe point"
    );
    assert_eq!(a.release(&cluster).await?, Tso::new(0));
    assert_eq!(b.release(&cluster).await?, Tso::new(0));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
