use anydb_base::{EngineKind, KeyspaceId, KeyspaceSlot, Tso};
use anydb_cdc::SafePointRegistration;
use anydb_valkey_repl::{BarrierState, Error, SnapshotBarrier};
use anydb_valkey_store::ValkeyKeyspace;

fn keyspace() -> ValkeyKeyspace {
  ValkeyKeyspace::new(KeyspaceId::new(6).unwrap(), "valkey")
}

#[test]
fn barrier_lifecycle_pins_advances_and_releases() {
  let mut barrier = SnapshotBarrier::new(&keyspace(), 9, 42, Tso::new(100)).unwrap();
  assert_eq!(barrier.state(), BarrierState::Idle);
  assert!(!barrier.is_pinned());
  barrier.pin().unwrap();
  assert_eq!(barrier.state(), BarrierState::Pinned);
  assert!(barrier.is_pinned());
  assert_eq!(barrier.pinned_ts(), Tso::new(100));
  barrier.advance(Tso::new(200)).unwrap();
  assert_eq!(barrier.pinned_ts(), Tso::new(200));
  assert!(matches!(
    barrier.advance(Tso::new(150)),
    Err(Error::Barrier(_))
  ));
  assert!(matches!(barrier.advance(Tso::ZERO), Err(Error::Barrier(_))));
  assert!(matches!(barrier.pin(), Err(Error::Barrier(_))));
  barrier.release().unwrap();
  assert_eq!(barrier.state(), BarrierState::Released);
  barrier.release().unwrap();
  assert!(matches!(
    barrier.advance(Tso::new(300)),
    Err(Error::Barrier(_))
  ));
}

#[test]
fn cancel_releases_only_an_armed_barrier() {
  let mut barrier = SnapshotBarrier::new(&keyspace(), 9, 42, Tso::new(100)).unwrap();
  assert!(matches!(barrier.cancel(), Err(Error::Barrier(_))));
  barrier.pin().unwrap();
  barrier.cancel().unwrap();
  assert_eq!(barrier.state(), BarrierState::Released);
  assert!(!barrier.is_pinned());
}

#[test]
fn registration_is_keyspace_slot_and_node_namespaced() {
  let keyspace = keyspace();
  let barrier = SnapshotBarrier::new(&keyspace, 9, 42, Tso::new(100)).unwrap();
  let registration = barrier.registration();
  assert_eq!(registration.keyspace_id(), 6);
  assert_eq!(registration.slot_id(), 9);
  assert_eq!(registration.node_nonce(), 42);
  assert_eq!(registration.engine(), Some(EngineKind::Valkey));
  assert_eq!(
    registration.slot(),
    KeyspaceSlot::Engine(EngineKind::Valkey)
  );
  assert!(registration.service_id().contains("valkey"));
  assert!(SafePointRegistration::is_namespaced(
    6,
    registration.service_id()
  ));
  assert!(!SafePointRegistration::is_namespaced(
    7,
    registration.service_id()
  ));
  assert!(registration.matches(keyspace.codec(), KeyspaceSlot::Engine(EngineKind::Valkey)));

  let other = SnapshotBarrier::new(&keyspace, 9, 43, Tso::new(100)).unwrap();
  assert_ne!(
    registration.service_id(),
    other.registration().service_id(),
    "two compute nodes must not share a barrier id"
  );
}

#[test]
fn zero_watermark_is_rejected_before_pin() {
  assert!(matches!(
    SnapshotBarrier::new(&keyspace(), 9, 42, Tso::ZERO),
    Err(Error::Barrier(_))
  ));
}

#[test]
fn registration_handoff_advances_and_releases_real_safe_points() {
  let keyspace = keyspace();
  let registration = SafePointRegistration::new(
    keyspace.codec(),
    KeyspaceSlot::Engine(EngineKind::Valkey),
    9,
    42,
  );
  let mut barrier = SnapshotBarrier::from_registration(registration.clone(), Tso::new(10)).unwrap();
  assert_eq!(barrier.registration(), &registration);
  barrier.pin().unwrap();
  assert_eq!(barrier.advance(Tso::new(20)).unwrap(), Tso::new(20));
  assert_eq!(barrier.safe_point(), Tso::new(20));
  assert_eq!(barrier.release().unwrap(), registration);
  assert_eq!(barrier.into_registration(), registration);
}

#[test]
fn foreign_or_zero_watermark_registrations_are_rejected() {
  let keyspace = keyspace();
  let sys = SafePointRegistration::new(keyspace.codec(), KeyspaceSlot::Sys, 1, 2);
  assert!(matches!(
    SnapshotBarrier::from_registration(sys, Tso::new(1)),
    Err(Error::Barrier(_))
  ));
  let valkey = SafePointRegistration::new(
    keyspace.codec(),
    KeyspaceSlot::Engine(EngineKind::Valkey),
    1,
    2,
  );
  assert!(matches!(
    SnapshotBarrier::from_registration(valkey, Tso::ZERO),
    Err(Error::Barrier(_))
  ));
}
