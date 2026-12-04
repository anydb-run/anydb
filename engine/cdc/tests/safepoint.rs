//! Stable PD `ServiceSafePointV2` identifiers and lease lifecycle.

use std::error;

use anydb_base::{EngineKind, Tso};
use anydb_cdc::{Error, SAFE_POINT_TTL_S, SafePointRegistration};
use anydb_kv::{GcCoordinator, GcPd, MockCluster};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

#[test]
fn service_id_is_keyspace_and_engine_namespaced() -> TestResult {
  let cluster = MockCluster::new();
  let keyspace = cluster.codec("anydb")?;
  for engine in EngineKind::ALL {
    for slot in 0..3_u16 {
      let registration = SafePointRegistration::new(&keyspace, engine, slot);
      let expected = format!("anydb_ks{}_{engine}_slot_{slot}", keyspace.id().get());
      assert_eq!(registration.service_id(), expected.as_bytes());
      assert!(registration.validate().is_ok());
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
    }
  }
  Ok(())
}

#[test]
fn arm_renew_and_release_pin_the_minimum() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let keyspace = cluster.codec("anydb")?;
    let low = SafePointRegistration::new(&keyspace, EngineKind::Pg, 0);
    let high = SafePointRegistration::new(&keyspace, EngineKind::Valkey, 1);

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
fn mock_gc_pd_keeps_lease_per_keyspace() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    cluster.add_keyspace("other");
    let first = cluster.codec("anydb")?;
    let second = cluster.codec("other")?;
    let a = SafePointRegistration::new(&first, EngineKind::Pg, 0);
    let b = SafePointRegistration::new(&second, EngineKind::Pg, 0);
    a.arm_default(&cluster, Tso::new(10)).await?;
    b.arm_default(&cluster, Tso::new(20)).await?;
    assert_eq!(
      cluster.get_gc_safe_point_v2(first.id().get()).await?,
      0,
      "service leases must not mutate the GC safe point"
    );
    assert_eq!(a.release(&cluster).await?, Tso::new(0));
    assert_eq!(b.release(&cluster).await?, Tso::new(0));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
