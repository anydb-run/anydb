//! Stable PD 9 GC barrier identifiers and lease lifecycle.

use std::{
  cell::{Cell, RefCell},
  error,
};

use anydb_base::{EngineKind, KeyspaceSlot, TimeoutBudget, Tso};
use anydb_cdc::{Error, SAFE_POINT_TTL_S, SafePointRegistration, service_id_wide};
use anydb_kv::{
  GcBarrier, GcCoordinator, GcLeaseGuard, GcLeaseStamp, GcLockCfg, GcPd, GcResolveReq, GcState,
  KvError, KvResult, TxnSafePointAdvance,
};
use anydb_kv_mock::{MemoryGcLockStore, MockCluster, MockTiKvClient};
use anydb_kv_proto::kvrpcpb;
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

#[derive(Debug, Clone, Copy, Default)]
struct AllowLeaseGuard;

impl GcLeaseGuard for AllowLeaseGuard {
  async fn verify_lease(&self, _stamp: GcLeaseStamp, _budget: TimeoutBudget) -> KvResult<bool> {
    Ok(true)
  }
}

/// PD stand-in that rejects a barrier below its transaction safe point.
struct StrictGcPd {
  txn_safe_point: u64,
  set_cnt: Cell<u32>,
  barrier_li: RefCell<Vec<GcBarrier>>,
}

impl GcPd for StrictGcPd {
  async fn get_gc_state(&self, _keyspace_id: u32) -> KvResult<GcState> {
    Ok(GcState {
      is_keyspace_level_gc: true,
      txn_safe_point: self.txn_safe_point,
      gc_safe_point: self.txn_safe_point,
      barrier_li: self.barrier_li.borrow().clone(),
    })
  }

  async fn advance_txn_safe_point(
    &self,
    _keyspace_id: u32,
    target: u64,
  ) -> KvResult<TxnSafePointAdvance> {
    Ok(TxnSafePointAdvance {
      old_txn_safe_point: self.txn_safe_point,
      new_txn_safe_point: target,
      blocker_description: String::new(),
    })
  }

  async fn set_gc_barrier(
    &self,
    _keyspace_id: u32,
    barrier_id: &str,
    barrier_ts: u64,
    ttl_second: i64,
  ) -> KvResult<GcBarrier> {
    self.set_cnt.set(self.set_cnt.get().saturating_add(1));
    if barrier_ts < self.txn_safe_point {
      return Err(KvError::RegionError("safe point behind the gc bound"));
    }
    let barrier = GcBarrier {
      barrier_id: barrier_id.to_owned(),
      barrier_ts,
      ttl_second,
    };
    self.barrier_li.borrow_mut().push(barrier.clone());
    Ok(barrier)
  }

  async fn delete_gc_barrier(&self, keyspace_id: u32, barrier_id: &str) -> KvResult<()> {
    GcCoordinator::validate_service_id(keyspace_id, barrier_id)?;
    self
      .barrier_li
      .borrow_mut()
      .retain(|barrier| barrier.barrier_id != barrier_id);
    Ok(())
  }
}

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
      GcCoordinator::validate_service_id(keyspace.id().get(), registration.service_id())?;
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
    // A lost delete response may cause the same release to be retried.
    assert_eq!(a.release(&cluster).await?, Tso::new(200));
    assert!(
      cluster
        .delete_gc_barrier(keyspace.id().get() + 1, b.service_id())
        .await
        .is_err()
    );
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
      Tso::new(200)
    );
    // The returned value is the installed barrier; the keyspace floor still
    // pins the minimum of every registration.
    assert_eq!(
      cluster
        .get_gc_state(keyspace.id().get())
        .await?
        .barrier_floor(),
      100
    );
    assert_eq!(
      low.arm(&cluster, Tso::new(50), SAFE_POINT_TTL_S).await?,
      Tso::new(50)
    );
    assert_eq!(
      cluster
        .get_gc_state(keyspace.id().get())
        .await?
        .barrier_floor(),
      50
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
fn arm_is_one_atomic_pd_request() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let keyspace = cluster.codec("anydb")?;
    let registration =
      SafePointRegistration::new(&keyspace, KeyspaceSlot::Engine(EngineKind::Pg), 0, 1);

    // PD rejects the barrier inside the single set request.
    let strict = StrictGcPd {
      txn_safe_point: 300,
      set_cnt: Cell::new(0),
      barrier_li: RefCell::new(Vec::new()),
    };
    assert!(matches!(
      registration.arm_default(&strict, Tso::new(200)).await,
      Err(Error::Kv(_))
    ));
    assert_eq!(strict.set_cnt.get(), 1, "arm must issue one set request");
    // A rejected single request leaves no barrier behind.
    assert!(
      strict
        .get_gc_state(keyspace.id().get())
        .await?
        .barrier_li
        .is_empty()
    );

    let accepting = StrictGcPd {
      txn_safe_point: 0,
      set_cnt: Cell::new(0),
      barrier_li: RefCell::new(Vec::new()),
    };
    assert_eq!(
      registration.arm_default(&accepting, Tso::new(200)).await?,
      Tso::new(200)
    );
    assert_eq!(accepting.set_cnt.get(), 1);
    let state = accepting.get_gc_state(keyspace.id().get()).await?;
    assert_eq!(state.barrier_li.len(), 1);
    assert_eq!(state.barrier_li[0].barrier_ts, 200);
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

#[test]
fn cdc_barrier_clamps_txn_safe_point_and_lock_resolution_max_version() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let keyspace = cluster.codec("anydb")?;
    let kv = MockTiKvClient::new(cluster.clone(), keyspace.clone());
    let reg = SafePointRegistration::new(&keyspace, KeyspaceSlot::Engine(EngineKind::Pg), 0, 1);
    reg.arm_default(&cluster, Tso::new(150)).await?;

    kv.seed_lock(b"k149", b"k149", 149, 0, kvrpcpb::Op::Put);
    kv.seed_lock(b"k150", b"k150", 150, 0, kvrpcpb::Op::Put);
    kv.seed_lock(b"k151", b"k151", 151, 0, kvrpcpb::Op::Put);

    let coord = GcCoordinator::new(&keyspace, 9);
    let report = coord
      .advance_and_resolve_locks(
        &cluster,
        &kv,
        200,
        60,
        GcResolveReq {
          actual_txn_safe_point: 0,
          stamp: GcLeaseStamp {
            keyspace_id: keyspace.id().get(),
            owner_id: [0_u8; 16],
            lease_epoch: 0,
          },
          guard: &AllowLeaseGuard,
          store: &MemoryGcLockStore::new(),
          range_start: Vec::new(),
          range_end: Vec::new(),
          cfg: GcLockCfg::default(),
          budget: TimeoutBudget::empty(),
          abort: None,
        },
      )
      .await?;

    assert_eq!(report.advance.new_txn_safe_point, 150);
    assert_eq!(cluster.gc_safe_point(keyspace.id().get()), 0);
    let proof = report.proof.ok_or("expected completion proof")?;
    assert_eq!(proof.max_version, 149);
    let kept = cluster.lock_ts_li(keyspace.prefix());
    assert_eq!(kept.len(), 2);
    assert!(kept.iter().all(|(_, ts)| *ts >= 150));

    let _ = reg.release(&cluster).await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
