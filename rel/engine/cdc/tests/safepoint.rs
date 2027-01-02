//! Pure `HlcTs` GC safe-point barriers, `Tso` mapping, and keyspace range validation checks.

use std::{error, time::Instant};

use anydb_base::Tso;
use anydb_cdc::{
  Error, GcSafePoint, SAFE_POINT_TTL_S, SafePointRegistration, hlc_to_tso, tso_to_hlc,
  validate_keyspace_range,
};
use anydb_spi_type::{EngineId, KeyspaceCodec, KeyspaceId, KeyspaceSlot};
use hlc_clock::HlcTs;

type TestResult = Result<(), Box<dyn error::Error>>;

#[test]
fn service_id_is_keyspace_slot_and_node_namespaced() -> TestResult {
  let keyspace = KeyspaceCodec::new(KeyspaceId::new(1)?, "anydb");
  let slot_li = [
    KeyspaceSlot::Sys,
    KeyspaceSlot::Engine(EngineId::PG),
    KeyspaceSlot::Engine(EngineId::MARIADB),
    KeyspaceSlot::Engine(EngineId::ORACLE),
    KeyspaceSlot::Engine(EngineId::VALKEY),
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
      SafePointRegistration::validate_service_id(keyspace.id().get(), registration.service_id())?;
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
  for bad in [
    "anydb_ks01_pg_node_1_slot_0",
    "anydb_ks+1_pg_node_1_slot_0",
    "anydb_ks1_",
    "anydb_ks1_bad id",
    "anydb_ks1_bad\0id",
  ] {
    assert!(matches!(
      SafePointRegistration::validate_service_id(1, bad),
      Err(Error::InvalidServiceId)
    ));
  }
  Ok(())
}

#[test]
fn tso_and_hlc_round_trip() -> TestResult {
  for logical in [0_u32, 77, ((1_u32 << 18) - 1)] {
    let tso = Tso::compose(12_345, u64::from(logical))?;
    let hlc = tso_to_hlc(tso);
    assert_eq!(hlc, HlcTs::new(12_345, logical));
    assert_eq!(hlc_to_tso(hlc)?, tso);
  }

  let overflow = HlcTs::new(100, 1 << 18);
  assert!(matches!(
    hlc_to_tso(overflow),
    Err(anydb_base::Error::Tso(_))
  ));
  Ok(())
}

#[test]
fn node_nonce_arm_renew_and_release_pin_the_minimum() -> TestResult {
  let keyspace = KeyspaceCodec::new(KeyspaceId::new(1)?, "anydb");
  let mut gc = GcSafePoint::new(keyspace.id().get());
  let low = SafePointRegistration::new(&keyspace, KeyspaceSlot::Engine(EngineId::PG), 0, 1);
  let high = SafePointRegistration::new(&keyspace, KeyspaceSlot::Engine(EngineId::VALKEY), 1, 1);

  let t100 = Tso::compose(100, 0)?;
  let t200 = Tso::compose(200, 0)?;
  let t50 = Tso::compose(50, 0)?;
  assert_eq!(low.arm_default(&mut gc, t100)?, t100);
  assert_eq!(high.arm(&mut gc, t200, SAFE_POINT_TTL_S)?, t200);
  assert_eq!(gc.barrier_floor(Instant::now()), Some(tso_to_hlc(t100)));

  assert_eq!(low.arm(&mut gc, t50, SAFE_POINT_TTL_S)?, t50);
  assert_eq!(gc.barrier_floor(Instant::now()), Some(tso_to_hlc(t50)));

  assert_eq!(high.release(&mut gc)?, t50);
  assert_eq!(low.release(&mut gc)?, Tso::ZERO);

  assert!(matches!(
    low.arm(&mut gc, t100, 0),
    Err(Error::InvalidSafePointTtl)
  ));
  assert!(matches!(
    low.arm(&mut gc, Tso::ZERO, SAFE_POINT_TTL_S),
    Err(Error::ZeroSafePoint)
  ));
  Ok(())
}

#[test]
fn safe_point_floor_clamps_advance_and_rejects_behind_floor() -> TestResult {
  let keyspace = KeyspaceCodec::new(KeyspaceId::new(1)?, "anydb");
  let mut gc = GcSafePoint::new(keyspace.id().get());
  let now = Instant::now();
  let reg = SafePointRegistration::new(&keyspace, KeyspaceSlot::Engine(EngineId::PG), 0, 1);
  let t150 = Tso::compose(150, 0)?;
  let t200 = Tso::compose(200, 0)?;
  let t100 = Tso::compose(100, 0)?;
  reg.arm_default(&mut gc, t150)?;

  // Target 200 is clamped by the 150 barrier.
  assert_eq!(
    gc.advance_gc_safe_point(tso_to_hlc(t200), now),
    tso_to_hlc(t150)
  );
  assert_eq!(gc.txn_safe_point(), tso_to_hlc(t150));
  assert_eq!(gc.gc_safe_point(), tso_to_hlc(t150));

  // Registering behind the floor fails cleanly.
  assert!(matches!(
    reg.arm_default(&mut gc, t100),
    Err(Error::SafePointBehindFloor { .. })
  ));

  assert_eq!(reg.release(&mut gc)?, Tso::ZERO);
  Ok(())
}

#[test]
fn validate_keyspace_range_accepts_non_empty_and_rejects_inverted_bounds() -> TestResult {
  let keyspace = KeyspaceCodec::new(KeyspaceId::new(1)?, "anydb");
  validate_keyspace_range(&keyspace, b"a", b"c")?;
  validate_keyspace_range(&keyspace, b"", b"")?;

  assert!(matches!(
    validate_keyspace_range(&keyspace, b"a", b"a"),
    Err(Error::Type(_))
  ));
  assert!(matches!(
    validate_keyspace_range(&keyspace, b"c", b"a"),
    Err(Error::Type(_))
  ));
  Ok(())
}
