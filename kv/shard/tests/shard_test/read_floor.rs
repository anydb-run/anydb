//! Shard-level reader protection floors, roster coverage proofs, and cross-epoch migration tests.

use anydb_kv_shard::{
  CoverageMember, CoverageRoster, GcFloorProof, MemberSafeReport, ReaderRegReq,
};
use hio::spawn_local;

use super::*;

fn member(node: u64, core_id: u32, keyspace_id: u32) -> CoverageMember {
  CoverageMember {
    node_id: NodeId(node),
    core_id,
    keyspace_id,
  }
}

fn report(
  m: CoverageMember,
  epoch: Epoch,
  coverage_ver: u64,
  oldest_ms: Option<u64>,
  safe_ms: u64,
  observed_at_ms: u64,
) -> MemberSafeReport {
  MemberSafeReport {
    member: m,
    owner_epoch: epoch,
    coverage_ver,
    oldest_active_ts: oldest_ms.map(|ms| HlcTs::new(ms, 0)),
    safe_upper_ts: HlcTs::new(safe_ms, 0),
    observed_at_ms,
    ttl_ms: 500,
  }
}

fn pair_reports(
  m1: CoverageMember,
  m2: CoverageMember,
  epoch: Epoch,
  ver: u64,
  safe_ms: u64,
  ts: u64,
) -> [MemberSafeReport; 2] {
  [
    report(m1, epoch, ver, None, safe_ms, ts),
    report(m2, epoch, ver, None, safe_ms, ts),
  ]
}

fn roster(coverage_ver: u64, member_li: &[CoverageMember]) -> CoverageRoster {
  CoverageRoster {
    coverage_ver,
    member_li: member_li.to_vec(),
  }
}

fn reg_req(
  shard: ShardId,
  epoch: Epoch,
  reader_id: u64,
  m: CoverageMember,
  ms: u64,
) -> ReaderRegReq {
  ReaderRegReq {
    shard,
    epoch,
    reader_id,
    member: m,
    read_ts: HlcTs::new(ms, 0),
    ttl_ms: 400,
  }
}

#[hio::test]
async fn ul1_24_shared_shard_two_nodes_two_cores_bounded_and_missing_report_rejected() {
  let obj = MemObjStore::new();
  let clock = Rc::new(Cell::new(1_000));
  let (dir, mgr) = common::make_mgr(
    "floor-cov",
    NodeId(1),
    5_000,
    obj.clone(),
    Rc::clone(&clock),
  )
  .await;
  let cluster = MemConsensusCluster::new(&[NodeId(1), NodeId(2), NodeId(3)]);
  let mut client = ShardLeaseClient::new(
    Rc::clone(&mgr),
    AutoPumpDriver {
      cluster: cluster.clone(),
      inner: cluster.driver(NodeId(1)).unwrap(),
    },
  );
  let shard = ShardId(61);
  let grant = client.acquire(shard).await.unwrap();
  assert_eq!(mgr.read_floor(shard, grant.epoch).unwrap(), HlcTs::ZERO);
  assert_eq!(mgr.authorized_gc_floor(shard, grant.epoch).unwrap(), None);

  let m_n1_c0 = member(1, 0, 10);
  let m_n1_c1 = member(1, 1, 10);
  let m_n2_c0 = member(2, 0, 20);
  let m_n2_c1 = member(2, 1, 20);

  // Advancement without an independent roster is rejected and leaves GC unauthorized.
  assert!(matches!(
    mgr
      .advance_read_floor(
        shard,
        grant.epoch,
        1,
        &[report(m_n1_c0, grant.epoch, 1, None, 500, clock.get())],
      )
      .await,
    Err(ShardErr::ReadProtection { .. })
  ));
  assert_eq!(mgr.authorized_gc_floor(shard, grant.epoch).unwrap(), None);

  mgr
    .set_coverage_roster(
      shard,
      grant.epoch,
      roster(1, &[m_n1_c0, m_n1_c1, m_n2_c0, m_n2_c1]),
    )
    .await
    .unwrap();
  assert_eq!(
    mgr.active_coverage_roster(shard, grant.epoch).unwrap(),
    Some((1, vec![m_n1_c0, m_n1_c1, m_n2_c0, m_n2_c1]))
  );

  // Missing a single member report (keyspace 20 on node 2 core 1) must reject advancement.
  let now = clock.get();
  assert!(matches!(
    mgr
      .advance_read_floor(
        shard,
        grant.epoch,
        1,
        &[
          report(m_n1_c0, grant.epoch, 1, None, 500, now),
          report(m_n1_c1, grant.epoch, 1, None, 500, now),
          report(m_n2_c0, grant.epoch, 1, Some(100), 500, now),
        ],
      )
      .await,
    Err(ShardErr::ReadProtection { .. })
  ));
  assert_eq!(mgr.read_floor(shard, grant.epoch).unwrap(), HlcTs::ZERO);
  assert_eq!(mgr.authorized_gc_floor(shard, grant.epoch).unwrap(), None);

  // Unknown member, stale epoch, wrong coverage version, or expired report must be rejected.
  let unknown = member(9, 0, 99);
  assert!(matches!(
    mgr
      .advance_read_floor(
        shard,
        grant.epoch,
        1,
        &[
          report(m_n1_c0, grant.epoch, 1, None, 500, now),
          report(m_n1_c1, grant.epoch, 1, None, 500, now),
          report(m_n2_c0, grant.epoch, 1, Some(100), 500, now),
          report(unknown, grant.epoch, 1, None, 500, now),
        ],
      )
      .await,
    Err(ShardErr::ReadProtection { .. })
  ));
  assert!(matches!(
    mgr
      .advance_read_floor(
        shard,
        grant.epoch,
        1,
        &[
          report(m_n1_c0, grant.epoch, 1, None, 500, now),
          report(m_n1_c1, grant.epoch, 1, None, 500, now),
          report(m_n2_c0, grant.epoch, 1, Some(100), 500, now),
          report(m_n2_c1, grant.epoch, 1, None, 500, now - 500),
        ],
      )
      .await,
    Err(ShardErr::ReadProtection { .. })
  ));
  assert!(matches!(
    mgr
      .advance_read_floor(
        shard,
        grant.epoch,
        1,
        &[
          report(m_n1_c0, grant.epoch, 1, None, 500, now),
          report(m_n1_c1, grant.epoch, 1, None, 500, now),
          report(m_n2_c0, grant.epoch, 1, Some(100), 500, now),
          report(m_n2_c1, Epoch(grant.epoch.0 + 1), 1, None, 500, now),
        ],
      )
      .await,
    Err(ShardErr::Fenced { .. })
  ));

  // Complete reports with 100 and 500 must clamp at 100 and authorize only <= 100.
  let proof = mgr
    .advance_read_floor(
      shard,
      grant.epoch,
      1,
      &[
        report(m_n1_c0, grant.epoch, 1, None, 500, now),
        report(m_n1_c1, grant.epoch, 1, None, 500, now),
        report(m_n2_c0, grant.epoch, 1, Some(500), 500, now),
        report(m_n2_c1, grant.epoch, 1, Some(100), 500, now),
      ],
    )
    .await
    .unwrap();
  assert_eq!(
    proof,
    GcFloorProof {
      shard,
      epoch: grant.epoch,
      coverage_ver: 1,
      floor: HlcTs::new(100, 0),
    }
  );
  assert_eq!(
    mgr.authorized_gc_floor(shard, grant.epoch).unwrap(),
    Some(proof)
  );
  assert!(matches!(
    mgr.admit_read(shard, grant.epoch, HlcTs::new(80, 0), now),
    Err(ShardErr::SnapshotTooOld { .. })
  ));
  let at_floor = mgr
    .admit_read(shard, grant.epoch, HlcTs::new(100, 0), now)
    .unwrap();
  mgr.validate_read(&at_floor, now).unwrap();
  drop(at_floor);

  // When report TTL expires (member disconnected), GC authorization stops while floor stays 100.
  clock.set(now + 500);
  assert_eq!(mgr.authorized_gc_floor(shard, grant.epoch).unwrap(), None);
  assert_eq!(
    mgr.read_floor(shard, grant.epoch).unwrap(),
    HlcTs::new(100, 0)
  );
  assert!(matches!(
    mgr.admit_read(shard, grant.epoch, HlcTs::new(80, 0), clock.get()),
    Err(ShardErr::SnapshotTooOld { .. })
  ));

  // Changing coverage roster drops GC authorization and rejects stale coverage_ver = 1 reports.
  let now2 = clock.get();
  assert_eq!(
    mgr
      .advance_read_floor(
        shard,
        grant.epoch,
        1,
        &[
          report(m_n1_c0, grant.epoch, 1, None, 500, now2),
          report(m_n1_c1, grant.epoch, 1, None, 500, now2),
          report(m_n2_c0, grant.epoch, 1, None, 500, now2),
          report(m_n2_c1, grant.epoch, 1, None, 500, now2),
        ],
      )
      .await
      .unwrap()
      .floor,
    HlcTs::new(500, 0)
  );
  mgr
    .set_coverage_roster(
      shard,
      grant.epoch,
      roster(2, &[m_n1_c0, m_n1_c1, m_n2_c0, m_n2_c1, member(2, 1, 30)]),
    )
    .await
    .unwrap();
  assert_eq!(mgr.authorized_gc_floor(shard, grant.epoch).unwrap(), None);
  assert!(matches!(
    mgr
      .advance_read_floor(
        shard,
        grant.epoch,
        1,
        &[
          report(m_n1_c0, grant.epoch, 1, None, 600, now2),
          report(m_n1_c1, grant.epoch, 1, None, 600, now2),
          report(m_n2_c0, grant.epoch, 1, None, 600, now2),
          report(m_n2_c1, grant.epoch, 1, None, 600, now2),
        ],
      )
      .await,
    Err(ShardErr::ReadProtection { .. })
  ));

  client.revoke(grant).await.unwrap();
  let _ = fs::remove_dir_all(&dir);
}

#[hio::test]
async fn ul1_24_concurrent_registration_and_advancement_two_outcomes_only() {
  let store = MemObjStore::new();
  let obj = FaultObjStore::new(store.clone());
  let clock = Rc::new(Cell::new(1_000));
  let (dir, mgr) = common::make_mgr(
    "floor-conc",
    NodeId(1),
    5_000,
    obj.clone(),
    Rc::clone(&clock),
  )
  .await;
  let cluster = MemConsensusCluster::new(&[NodeId(1), NodeId(2), NodeId(3)]);
  let mut client = ShardLeaseClient::new(
    Rc::clone(&mgr),
    AutoPumpDriver {
      cluster: cluster.clone(),
      inner: cluster.driver(NodeId(1)).unwrap(),
    },
  );
  let shard = ShardId(62);
  let grant = client.acquire(shard).await.unwrap();
  let m1 = member(1, 0, 1);
  let m2 = member(2, 0, 2);
  mgr
    .set_coverage_roster(shard, grant.epoch, roster(1, &[m1, m2]))
    .await
    .unwrap();

  // Unregistered member cannot register a reader.
  assert!(matches!(
    mgr
      .register_reader(&reg_req(shard, grant.epoch, 99, member(3, 0, 3), 100))
      .await,
    Err(ShardErr::ReadProtection { .. })
  ));

  // Case A: concurrent registration at 100 and advancement to 500 admit only two outcomes.
  let mgr_reg = Rc::clone(&mgr);
  let mgr_adv = Rc::clone(&mgr);
  let now = clock.get();
  let t_reg = spawn_local(async move {
    mgr_reg
      .register_reader(&reg_req(shard, grant.epoch, 1, m1, 100))
      .await
  });
  let t_adv = spawn_local(async move {
    mgr_adv
      .advance_read_floor(
        shard,
        grant.epoch,
        1,
        &pair_reports(m1, m2, grant.epoch, 1, 500, now),
      )
      .await
  });
  let (lease1, pin_ms, adv_ms) = match (t_reg.await.unwrap(), t_adv.await.unwrap()) {
    (Ok(lease), Ok(proof)) => {
      assert!(proof.floor <= HlcTs::new(100, 0));
      (lease, 100_u64, 500_u64)
    }
    (
      Err(ShardErr::SnapshotTooOld {
        shard: s,
        read_ts,
        floor,
      }),
      Ok(proof),
    ) => {
      assert_eq!(
        (s, read_ts, floor, proof.floor),
        (
          shard,
          HlcTs::new(100, 0),
          HlcTs::new(500, 0),
          HlcTs::new(500, 0)
        )
      );
      let lease = mgr
        .register_reader(&reg_req(shard, grant.epoch, 1, m1, 500))
        .await
        .unwrap();
      let clamped = mgr
        .advance_read_floor(
          shard,
          grant.epoch,
          1,
          &pair_reports(m1, m2, grant.epoch, 1, 700, now),
        )
        .await
        .unwrap();
      assert!(clamped.floor <= HlcTs::new(500, 0));
      (lease, 500_u64, 700_u64)
    }
    other => panic!("unexpected concurrent registration/advancement outcome: {other:?}"),
  };

  // Forged lease.member (even another valid roster member) must be rejected everywhere.
  let mut bad_member = lease1;
  bad_member.member = m2;
  assert!(matches!(
    mgr.validate_reader(&bad_member, clock.get()),
    Err(ShardErr::ReadProtection { .. })
  ));
  assert!(matches!(
    mgr.admit_registered_read(&bad_member, clock.get()),
    Err(ShardErr::ReadProtection { .. })
  ));
  assert!(matches!(
    mgr.renew_reader(&bad_member, 400).await,
    Err(ShardErr::ReadProtection { .. })
  ));
  assert!(matches!(
    mgr.release_reader(&bad_member).await,
    Err(ShardErr::ReadProtection { .. })
  ));

  // While an in-flight ReadGuard from lease1 is active past reader expiry, floor stays <= pin_ms.
  let in_flight_guard = mgr.admit_registered_read(&lease1, clock.get()).unwrap();
  clock.set(lease1.expire_ms);
  let now_exp = clock.get();
  let proof_while_inflight = mgr
    .advance_read_floor(
      shard,
      grant.epoch,
      1,
      &pair_reports(m1, m2, grant.epoch, 1, adv_ms, now_exp),
    )
    .await
    .unwrap();
  assert!(proof_while_inflight.floor <= HlcTs::new(pin_ms, 0));

  // Expired reader guard is rejected and cannot renew, re-admit, or reuse old identity.
  assert_eq!(
    mgr.validate_read(&in_flight_guard, now_exp),
    Err(ShardErr::LeaseExpired(shard))
  );
  drop(in_flight_guard);
  assert_eq!(
    mgr.admit_registered_read(&lease1, now_exp).unwrap_err(),
    ShardErr::LeaseExpired(shard)
  );
  assert_eq!(
    mgr.renew_reader(&lease1, 400).await.unwrap_err(),
    ShardErr::LeaseExpired(shard)
  );
  assert!(matches!(
    mgr
      .register_reader(&reg_req(shard, grant.epoch, 1, m1, pin_ms))
      .await,
    Err(ShardErr::ReadProtection { .. })
  ));

  // Case B: advancement holds lock mid-put while a stale reader at pin_ms races concurrently.
  obj.arm_put_hang();
  let mgr_adv2 = Rc::clone(&mgr);
  let report_li = pair_reports(m1, m2, grant.epoch, 1, adv_ms, now_exp);
  let mut adv2 = Box::pin(mgr_adv2.advance_read_floor(shard, grant.epoch, 1, &report_li));
  poll_fn(|cx| {
    assert!(adv2.as_mut().poll(cx).is_pending());
    Poll::Ready(())
  })
  .await;

  let mgr_reg2 = Rc::clone(&mgr);
  let reg2 = spawn_local(async move {
    mgr_reg2
      .register_reader(&reg_req(shard, grant.epoch, 2, m2, pin_ms))
      .await
  });
  yield_now().await;

  // Cancelling the hung floor advancement marks the floor uncertain and blocks stale registration.
  drop(adv2);
  obj.clear_faults();
  assert!(matches!(
    reg2.await.unwrap(),
    Err(ShardErr::ReadProtection { .. })
  ));
  assert_eq!(mgr.authorized_gc_floor(shard, grant.epoch).unwrap(), None);
  assert!(matches!(
    mgr.admit_read(shard, grant.epoch, HlcTs::new(pin_ms, 0), now_exp),
    Err(ShardErr::SnapshotTooOld { .. })
  ));

  // Re-acquire in a fresh epoch, then test SilentDropPut (actual dropped write) and clean race.
  client.revoke(grant).await.unwrap();
  clock.set(now_exp + 100);
  obj.guard_fault.set(Some(GuardFault::SilentDropPut));
  assert!(matches!(client.acquire(shard).await, Err(DriverErr::Io(_))));
  assert!(mgr.lease(shard).is_none());

  let grant2 = client.acquire(shard).await.unwrap();
  mgr
    .set_coverage_roster(shard, grant2.epoch, roster(2, &[m1, m2]))
    .await
    .unwrap();
  let now2 = clock.get();
  obj.guard_fault.set(Some(GuardFault::SilentDropPut));
  assert!(matches!(
    mgr
      .advance_read_floor(
        shard,
        grant2.epoch,
        2,
        &pair_reports(m1, m2, grant2.epoch, 2, 500, now2),
      )
      .await,
    Err(ShardErr::ReadProtection { .. })
  ));
  assert_eq!(mgr.authorized_gc_floor(shard, grant2.epoch).unwrap(), None);

  client.revoke(grant2).await.unwrap();
  clock.set(now2 + 100);
  let grant3 = client.acquire(shard).await.unwrap();
  mgr
    .set_coverage_roster(shard, grant3.epoch, roster(3, &[m1, m2]))
    .await
    .unwrap();
  let now3 = clock.get();
  let adv3 = mgr
    .advance_read_floor(
      shard,
      grant3.epoch,
      3,
      &pair_reports(m1, m2, grant3.epoch, 3, 500, now3),
    )
    .await
    .unwrap();
  assert_eq!(adv3.floor, HlcTs::new(500, 0));
  assert!(matches!(
    mgr
      .register_reader(&reg_req(shard, grant3.epoch, 3, m1, 100))
      .await,
    Err(ShardErr::SnapshotTooOld { .. })
  ));
  let ok_reader = mgr
    .register_reader(&reg_req(shard, grant3.epoch, 4, m1, 600))
    .await
    .unwrap();
  mgr.release_reader(&ok_reader).await.unwrap();

  // Post-commit expiry failure must clear any stale proof_expire_ms so GC stays unauthorized.
  assert_eq!(
    mgr.authorized_gc_floor(shard, grant3.epoch).unwrap(),
    Some(adv3)
  );
  *obj.guard_put_clock_bump.borrow_mut() = Some((Rc::clone(&clock), 50));
  let short_report = |m| MemberSafeReport {
    member: m,
    owner_epoch: grant3.epoch,
    coverage_ver: 3,
    oldest_active_ts: None,
    safe_upper_ts: HlcTs::new(600, 0),
    observed_at_ms: now3,
    ttl_ms: 50,
  };
  assert!(matches!(
    mgr
      .advance_read_floor(
        shard,
        grant3.epoch,
        3,
        &[short_report(m1), short_report(m2)]
      )
      .await,
    Err(ShardErr::ReadProtection { .. })
  ));
  assert_eq!(mgr.authorized_gc_floor(shard, grant3.epoch).unwrap(), None);

  client.revoke(grant3).await.unwrap();
  let _ = fs::remove_dir_all(&dir);
}

#[hio::test]
async fn ul1_24_restart_and_migration_preserve_monotonic_floor_and_fence_stale_owner() {
  let obj = MemObjStore::new();
  let shard = ShardId(63);
  let key = ObjKey::parse("shard/63/read.guard").unwrap();
  let mut h = common::ClusterLeaseHarness::start(3).await;
  let clock = Rc::clone(&h.clock_ms);

  let mut c1 = h
    .make_client(
      "floor-mig1",
      0,
      obj.clone(),
      1_000,
      Duration::from_millis(1_500),
    )
    .await;
  let mgr1 = Rc::clone(c1.shard_mgr());
  let g1 = c1.acquire(shard).await.unwrap();
  // Peer Node 2 is running during Epoch 1 and observes the active lease before expiry.
  let mut c2 = h
    .make_client(
      "floor-mig2",
      1,
      obj.clone(),
      1_000,
      Duration::from_millis(1_500),
    )
    .await;
  let mgr2 = Rc::clone(c2.shard_mgr());
  let view1 = c2.authoritative_sync_view(shard).await.unwrap().unwrap();
  assert_eq!(view1.serviceable.unwrap().owner, NodeId(1));
  let m1 = member(1, 0, 1);
  let m2 = member(2, 0, 2);
  mgr1
    .set_coverage_roster(shard, g1.epoch, roster(1, &[m1, m2]))
    .await
    .unwrap();
  let r1 = mgr1
    .register_reader(&ReaderRegReq {
      shard,
      epoch: g1.epoch,
      reader_id: 10,
      member: m1,
      read_ts: HlcTs::new(120, 0),
      ttl_ms: 500,
    })
    .await
    .unwrap();
  let fixed = mgr1
    .admit_read(shard, g1.epoch, HlcTs::new(150, 0), clock.get())
    .unwrap();
  mgr1.reserve_read(&fixed).await.unwrap();
  drop(fixed);

  let p1 = mgr1
    .advance_read_floor(
      shard,
      g1.epoch,
      1,
      &pair_reports(m1, m2, g1.epoch, 1, 500, clock.get()),
    )
    .await
    .unwrap();
  assert_eq!(p1.floor, HlcTs::new(120, 0));
  let raw_ep1 = obj.get(&key).await.unwrap();
  assert_eq!(&raw_ep1.data[..4], b"ARG3");
  assert_eq!(raw_ep1.data.len(), 84);

  // Migrate to Node 2 at Epoch 2 after Node 1 lease expires.
  clock.set(g1.expire_ms.0 + 50);
  let g2 = c2.acquire(shard).await.unwrap();
  assert!(g2.epoch > g1.epoch);

  // Inherited floor and reserved ceiling stay intact, while GC stays unauthorized until Epoch 2 proves coverage.
  assert_eq!(
    mgr2.read_floor(shard, g2.epoch).unwrap(),
    HlcTs::new(120, 0)
  );
  assert!(mgr2.served_through(shard, g2.epoch).unwrap() >= HlcTs::new(158, 0));
  assert_eq!(mgr2.authorized_gc_floor(shard, g2.epoch).unwrap(), None);
  assert!(matches!(
    mgr2.admit_read(shard, g2.epoch, HlcTs::new(100, 0), clock.get()),
    Err(ShardErr::SnapshotTooOld { .. })
  ));
  let ok_at_120 = mgr2
    .admit_read(shard, g2.epoch, HlcTs::new(120, 0), clock.get())
    .unwrap();
  mgr2.validate_read(&ok_at_120, clock.get()).unwrap();
  drop(ok_at_120);

  // Old identity from Epoch 1 cannot renew, validate, or read on Epoch 2 or stale mgr1.
  assert!(matches!(
    mgr2.validate_reader(&r1, clock.get()),
    Err(ShardErr::Fenced { .. })
  ));
  assert!(matches!(
    mgr2.renew_reader(&r1, 500).await,
    Err(ShardErr::Fenced { .. })
  ));
  assert!(matches!(
    mgr2.admit_registered_read(&r1, clock.get()),
    Err(ShardErr::Fenced { .. })
  ));
  assert!(matches!(
    mgr1.validate_reader(&r1, clock.get()),
    Err(ShardErr::LeaseExpired(_))
  ));

  // Regression of coverage_ver or mutating member_li at the same coverage_ver is rejected.
  assert!(matches!(
    mgr2
      .set_coverage_roster(shard, g2.epoch, roster(1, &[m1, member(2, 1, 9)]))
      .await,
    Err(ShardErr::ReadProtection { .. })
  ));

  mgr2
    .set_coverage_roster(shard, g2.epoch, roster(2, &[m1, m2]))
    .await
    .unwrap();
  let p2 = mgr2
    .advance_read_floor(
      shard,
      g2.epoch,
      2,
      &pair_reports(m1, m2, g2.epoch, 2, 300, clock.get()),
    )
    .await
    .unwrap();
  assert_eq!(p2.floor, HlcTs::new(300, 0));
  assert_eq!(mgr2.authorized_gc_floor(shard, g2.epoch).unwrap(), Some(p2));

  // Restart Node 1 (fresh WitnessNode and ShardMgr) and re-acquire Epoch 3: floor stays >= 300 and corrupt ARG3 is rejected.
  c2.revoke(g2).await.unwrap();
  clock.set(g2.expire_ms.0 + 50);
  drop(c1);
  drop(mgr1);
  h.restart_node(0).await;
  let mut c3 = h
    .make_client(
      "floor-mig3",
      0,
      obj.clone(),
      1_000,
      Duration::from_millis(1_500),
    )
    .await;
  let mgr3 = Rc::clone(c3.shard_mgr());
  let g3 = c3.acquire(shard).await.unwrap();
  assert_eq!(
    mgr3.read_floor(shard, g3.epoch).unwrap(),
    HlcTs::new(300, 0)
  );
  assert_eq!(mgr3.authorized_gc_floor(shard, g3.epoch).unwrap(), None);
  assert!(matches!(
    mgr3.admit_read(shard, g3.epoch, HlcTs::new(200, 0), clock.get()),
    Err(ShardErr::SnapshotTooOld { .. })
  ));

  c3.revoke(g3).await.unwrap();
  clock.set(g3.expire_ms.0 + 50);
  let mut stored = obj.get(&key).await.unwrap();
  let valid = stored.data.clone();
  let mutator_li: [fn(&mut Vec<u8>); 6] = [
    |b| b.truncate(40),
    |b| b[12..20].fill(0),
    |b| b[20..32].fill(0),
    |b| b[40..76].fill(0),
    |b| b[76..84].fill(0),
    |b| b[76..84].copy_from_slice(&u64::MAX.to_be_bytes()),
  ];
  for mutate in mutator_li {
    let mut bad = valid.clone();
    mutate(&mut bad);
    let cur_ep = c3.authoritative_view(shard).unwrap().unwrap().fenced_epoch;
    stored.meta = obj
      .put(
        &key,
        &bad,
        PutCond::if_version(stored.meta.version).with_fence("shard:63", cur_ep),
      )
      .await
      .unwrap();
    assert!(matches!(c3.acquire(shard).await, Err(DriverErr::Io(_))));
    assert!(mgr3.lease(shard).is_none());
  }

  drop(c2);
  drop(c3);
  drop(mgr2);
  drop(mgr3);
  h.shutdown().await;
}
