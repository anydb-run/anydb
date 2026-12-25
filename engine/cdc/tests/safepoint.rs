//! Pure `HlcTs` GC safe-point barriers, `Tso` mapping, and `delete_range` barrier checks.

use std::{error, time::Instant};

use anydb_base::Tso;
use anydb_cdc::{
  Error, GcSafePoint, SAFE_POINT_TTL_S, SafePointLease, SafePointRegistration, hlc_to_tso,
  service_id_wide, tso_to_hlc,
};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_spi_kv::{KvStore, WriteCond, WriteItem, WriteOp};
use anydb_spi_type::{EngineId, KeyspaceCodec, KeyspaceId, KeyspaceSlot};
use hio::MockRuntime;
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
  let wide = service_id_wide(keyspace.id().get(), EngineId::PG, 42);
  assert_eq!(wide, format!("anydb_ks{}_pg_slot_42", keyspace.id().get()));
  assert!(SafePointRegistration::is_namespaced(
    keyspace.id().get(),
    &wide
  ));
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

  let mut lease = SafePointLease::new(reg.clone(), t200, SAFE_POINT_TTL_S, 0);
  lease.renew_if_due(&mut gc)?;
  assert_eq!(gc.barrier_floor(Instant::now()), Some(tso_to_hlc(t200)));
  assert_eq!(reg.release(&mut gc)?, Tso::ZERO);
  Ok(())
}

#[test]
fn delete_range_respects_keyspace_bounds() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let ks1 = cluster.register_keyspace("ks1")?;
    let ks2 = cluster.register_keyspace("ks2")?;
    let store = cluster.store();

    let k1a = ks1.pack_key(b"a");
    let k1b = ks1.pack_key(b"b");
    let k2a = ks2.pack_key(b"a");
    let fence_li = [
      store.shard_fence(&k1a)?,
      store.shard_fence(&k1b)?,
      store.shard_fence(&k2a)?,
    ];
    store
      .write_batch(
        &fence_li,
        &[
          WriteItem {
            key: k1a,
            op: WriteOp::Put(b"1".to_vec()),
            cond: WriteCond::IfAbsent,
          },
          WriteItem {
            key: k1b,
            op: WriteOp::Put(b"2".to_vec()),
            cond: WriteCond::IfAbsent,
          },
          WriteItem {
            key: k2a,
            op: WriteOp::Put(b"keep".to_vec()),
            cond: WriteCond::IfAbsent,
          },
        ],
        None,
      )
      .await?;

    let gc = GcSafePoint::new(ks1.id().get());
    assert!(matches!(
      gc.delete_range(&store, &ks2, b"", b"", None).await,
      Err(Error::SafePointMismatch)
    ));
    let removed = gc.delete_range(&store, &ks1, b"a", b"c", None).await?;
    assert_eq!(removed, 2);
    assert_eq!(store.get(&ks1.pack_key(b"a"), None, None).await?, None);
    assert_eq!(
      store.get(&ks2.pack_key(b"a"), None, None).await?,
      Some(b"keep".to_vec())
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
