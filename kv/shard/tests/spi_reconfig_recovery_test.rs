pub mod common;

use core::cell::Cell;
use std::{
  fs,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_cluster_consensus::{
  DurableLog, WitnessDriver,
  lease_sm::{LeaseCmd, encode_cmd},
};
use anydb_kv_shard::ShardLeaseClient;
use anydb_mock_cluster::CrashableMemLog;
use anydb_mock_obj::MemObjStore;
use anydb_spi_cluster::{DriverErr, LeaseSpi};
use anydb_spi_type::{Epoch, NodeId, ShardId};
use common::{ClusterLeaseHarness, FaultObjStore, make_mgr, start_standalone_witness, wait_until};
use hio::{spawn_local, time::sleep};
use memento_hash::NodeId as RingNodeId;
use quepaxa_io::{ConsensusCfg, PersistRecord, Proposal, Slot, Snapshot, ValueKey};

#[hio::test]
async fn if91_online_reconfig_corrupt_payload_and_corrupt_business_snapshot() {
  // 1. Online path: valid lease + valid reconfig -> lease state stays consistent;
  //    then inject corrupt lease payload -> subsequent Barrier & compact_log fail with Internal corrupt err.
  let obj = FaultObjStore::new(MemObjStore::new());
  let mut h = ClusterLeaseHarness::start(3).await;
  let mut c1 = h
    .make_client(
      "if91-on-n1",
      0,
      obj.clone(),
      1_000,
      Duration::from_millis(500),
    )
    .await;
  let shard = ShardId(81);
  let grant1 = c1.acquire(shard).await.unwrap();

  let n4 =
    start_standalone_witness(RingNodeId(4), &h.ring_members, CrashableMemLog::new(), true).await;
  n4.try_set_peer_addr(RingNodeId(1), h.nodes[0].local_addr())
    .unwrap();
  n4.try_set_peer_addr(RingNodeId(2), h.nodes[1].local_addr())
    .unwrap();
  n4.try_set_peer_addr(RingNodeId(3), h.nodes[2].local_addr())
    .unwrap();
  for n in &h.nodes {
    n.add_candidate(RingNodeId(4), n4.local_addr()).unwrap();
  }
  let target_slot = h.nodes[0].committed_slot().unwrap();
  wait_until(
    Duration::from_secs(5),
    Duration::from_millis(15),
    || n4.committed_slot() >= Some(target_slot),
    "learner n4 did not catch up before reconfig",
  )
  .await;

  h.nodes[0]
    .begin_reconfig(
      vec![RingNodeId(1), RingNodeId(2), RingNodeId(4)],
      vec![(RingNodeId(4), n4.local_addr())],
    )
    .await
    .unwrap();
  wait_until(
    Duration::from_secs(20),
    Duration::from_millis(15),
    || {
      h.nodes[0].member_li() == [RingNodeId(1), RingNodeId(2), RingNodeId(4)]
        && n4.member_li() == [RingNodeId(1), RingNodeId(2), RingNodeId(4)]
    },
    "reconfig [1,2,4] did not settle",
  )
  .await;

  // Lease state remains consistent across valid ConfigCmd slots, and compaction advances past them.
  let view_after_reconf = c1.authoritative_sync_view(shard).await.unwrap().unwrap();
  assert_eq!(view_after_reconf.serviceable, Some(grant1));
  assert_eq!(c1.verify(grant1).await.unwrap(), grant1);
  c1.compact_log().await.unwrap();
  let valid_snap = h.nodes[0].last_snapshot().unwrap();

  // Inject corrupt lease payload online; subsequent barriers & snapshot publish must all fail.
  let (_, bad_slot) = h.nodes[0]
    .propose(b"BAD_LEASE_PAYLOAD".to_vec())
    .await
    .unwrap();
  wait_until(
    Duration::from_secs(5),
    Duration::from_millis(10),
    || h.nodes[0].committed_slot() >= Some(bad_slot),
    "corrupt payload slot did not commit",
  )
  .await;

  for _ in 0..2 {
    let err = c1.authoritative_sync_view(shard).await.unwrap_err();
    assert!(
      matches!(&err, DriverErr::Internal(msg) if msg.contains("corrupt lease cmd")),
      "unexpected sync view error for corrupt payload: {err:?}"
    );
  }
  let compact_err = c1.compact_log().await.unwrap_err();
  assert!(
    matches!(&compact_err, DriverErr::Internal(msg) if msg.contains("corrupt lease cmd")),
    "unexpected compact error for corrupt payload: {compact_err:?}"
  );
  assert_eq!(h.nodes[0].last_snapshot(), Some(valid_snap));

  n4.shutdown().await;
  h.shutdown().await;

  // 2. Online path: CRC-valid snapshot with corrupt business payload must stop & reject.
  let mut h2 = ClusterLeaseHarness::start(3).await;
  let mut c1_b = h2
    .make_client(
      "if91-snap-n1",
      0,
      obj.clone(),
      1_000,
      Duration::from_millis(500),
    )
    .await;
  let c3_b = h2
    .make_client("if91-snap-n3", 2, obj, 1_000, Duration::from_millis(500))
    .await;
  h2.set_isolated(NodeId(3), true);
  let _ = c1_b.acquire(ShardId(82)).await.unwrap();
  let snap_slot = h2.nodes[0].committed_slot().unwrap();
  wait_until(
    Duration::from_secs(2),
    Duration::from_millis(5),
    || h2.nodes[1].committed_slot() >= Some(snap_slot),
    "follower n2 did not commit acquire slot",
  )
  .await;
  let bad_biz_snap = b"CRC_VALID_BAD_LEASE_SNAP".to_vec();
  h2.nodes[0]
    .compact_through(snap_slot, bad_biz_snap.clone())
    .await
    .unwrap();
  h2.nodes[1]
    .compact_through(snap_slot, bad_biz_snap)
    .await
    .unwrap();
  h2.set_isolated(NodeId(3), false);

  wait_until(
    Duration::from_secs(5),
    Duration::from_millis(15),
    || h2.nodes[2].last_snapshot().is_some(),
    "isolated n3 did not receive snapshot after heal",
  )
  .await;
  let sync_err = c3_b.authoritative_sync_view(ShardId(82)).await.unwrap_err();
  assert!(
    matches!(&sync_err, DriverErr::Internal(msg) if msg.contains("corrupt lease snapshot")),
    "unexpected sync_view error for corrupt snapshot: {sync_err:?}"
  );
  let view_err = c3_b.authoritative_view(ShardId(82)).unwrap_err();
  assert!(
    matches!(&view_err, DriverErr::Internal(msg) if msg.contains("corrupt lease snapshot")),
    "unexpected view error for corrupt snapshot: {view_err:?}"
  );
  let snap_compact_err = c3_b.compact_log().await.unwrap_err();
  assert!(
    matches!(&snap_compact_err, DriverErr::Internal(msg) if msg.contains("corrupt lease snapshot")),
    "unexpected compact error for corrupt snapshot: {snap_compact_err:?}"
  );

  drop(c1_b);
  drop(c3_b);
  h2.shutdown().await;
}

#[hio::test]
async fn if91_restart_reconfig_corrupt_payload_and_corrupt_business_snapshot() {
  let obj = FaultObjStore::new(MemObjStore::new());
  let clock_ms = Rc::new(Cell::new(1_000));
  let mut dirs = Vec::new();
  let members = [RingNodeId(1), RingNodeId(2), RingNodeId(3)];
  let logs = [
    CrashableMemLog::new(),
    CrashableMemLog::new(),
    CrashableMemLog::new(),
  ];

  // 1. Acquire lease, run valid reconfig [1,2,3] -> [1,2,4], then restart node 1 via from_witness.
  let n1 = start_standalone_witness(RingNodeId(1), &members, logs[0].clone(), false).await;
  let n2 = start_standalone_witness(RingNodeId(2), &members, logs[1].clone(), false).await;
  let n3 = start_standalone_witness(RingNodeId(3), &members, logs[2].clone(), false).await;
  let log4 = CrashableMemLog::new();
  let n4 = start_standalone_witness(RingNodeId(4), &members, log4.clone(), true).await;

  let addrs = [n1.local_addr(), n2.local_addr(), n3.local_addr()];
  n1.try_set_peer_addr(RingNodeId(2), addrs[1]).unwrap();
  n1.try_set_peer_addr(RingNodeId(3), addrs[2]).unwrap();
  n2.try_set_peer_addr(RingNodeId(1), addrs[0]).unwrap();
  n2.try_set_peer_addr(RingNodeId(3), addrs[2]).unwrap();
  n3.try_set_peer_addr(RingNodeId(1), addrs[0]).unwrap();
  n3.try_set_peer_addr(RingNodeId(2), addrs[1]).unwrap();
  n4.try_set_peer_addr(RingNodeId(1), addrs[0]).unwrap();
  n4.try_set_peer_addr(RingNodeId(2), addrs[1]).unwrap();
  n4.try_set_peer_addr(RingNodeId(3), addrs[2]).unwrap();

  let (dir1, mgr1) = make_mgr(
    "if91-rst-1",
    NodeId(1),
    1_000,
    obj.clone(),
    Rc::clone(&clock_ms),
  )
  .await;
  dirs.push(dir1);
  let mut c1 =
    ShardLeaseClient::from_witness(mgr1, n1).with_quorum_timeout(Duration::from_millis(1_500));
  let shard = ShardId(91);
  let grant1 = c1.acquire(shard).await.unwrap();

  // Retrieve n1 address from n2/n4 and trigger reconfig on n2.
  n2.add_candidate(RingNodeId(4), n4.local_addr()).unwrap();
  n3.add_candidate(RingNodeId(4), n4.local_addr()).unwrap();
  wait_until(
    Duration::from_secs(5),
    Duration::from_millis(15),
    || n4.committed_slot() >= Some(Slot(1)),
    "learner n4 did not reach slot 1",
  )
  .await;
  n2.begin_reconfig(
    vec![RingNodeId(1), RingNodeId(2), RingNodeId(4)],
    vec![(RingNodeId(4), n4.local_addr())],
  )
  .await
  .unwrap();
  wait_until(
    Duration::from_secs(20),
    Duration::from_millis(15),
    || {
      n2.member_li() == [RingNodeId(1), RingNodeId(2), RingNodeId(4)]
        && n4.member_li() == [RingNodeId(1), RingNodeId(2), RingNodeId(4)]
    },
    "reconfig [1,2,4] did not settle on n2/n4",
  )
  .await;
  // Wait for node 1 (inside c1) to also sync config slots before restarting node 1.
  let sync_dl = Instant::now() + Duration::from_secs(5);
  let view_before_rst = loop {
    match c1.authoritative_sync_view(shard).await {
      Ok(Some(v)) => break v,
      Ok(None) => panic!("expected serviceable view before restart"),
      Err(DriverErr::NoQuorum) if Instant::now() < sync_dl => {
        sleep(Duration::from_millis(25)).await;
      }
      Err(err) => panic!("authoritative_sync_view before restart failed: {err:?}"),
    }
  };
  assert_eq!(view_before_rst.serviceable, Some(grant1));
  drop(c1);

  // Restart node 1 from its durable log and wrap with ShardLeaseClient::from_witness.
  let n1_rst = start_standalone_witness(RingNodeId(1), &members, logs[0].reboot(), false).await;
  n1_rst
    .try_set_peer_addr(RingNodeId(2), n2.local_addr())
    .unwrap();
  n1_rst
    .try_set_peer_addr(RingNodeId(4), n4.local_addr())
    .unwrap();
  n2.try_set_peer_addr(RingNodeId(1), n1_rst.local_addr())
    .unwrap();
  n4.try_set_peer_addr(RingNodeId(1), n1_rst.local_addr())
    .unwrap();
  let (dir1_rst, mgr1_rst) = make_mgr(
    "if91-rst-1b",
    NodeId(1),
    1_000,
    obj.clone(),
    Rc::clone(&clock_ms),
  )
  .await;
  dirs.push(dir1_rst);
  let c1_rst = ShardLeaseClient::from_witness(mgr1_rst, n1_rst)
    .with_quorum_timeout(Duration::from_millis(1_500));
  let rst_svc = c1_rst
    .authoritative_view(shard)
    .unwrap()
    .unwrap()
    .serviceable
    .unwrap();
  assert_eq!(rst_svc.owner, grant1.owner);
  assert_eq!(rst_svc.epoch, grant1.epoch);
  let rst_sync = c1_rst
    .authoritative_sync_view(shard)
    .await
    .unwrap()
    .unwrap()
    .serviceable
    .unwrap();
  assert_eq!(rst_sync.owner, grant1.owner);
  assert_eq!(rst_sync.epoch, grant1.epoch);
  drop(c1_rst);

  // 2. Restart path with corrupt lease payload followed by a valid Barrier in the log.
  let mut bad_log = logs[0].reboot();
  let recs = bad_log.load().await.unwrap();
  let next_s = recs
    .iter()
    .filter_map(|r| match r {
      PersistRecord::CommitFrontier { next_commit_slot } => Some(*next_commit_slot),
      _ => None,
    })
    .max()
    .unwrap_or(0);
  bad_log
    .append_batch(&[
      PersistRecord::Decided {
        slot: Slot(next_s),
        proposal: Proposal {
          priority: 1,
          key: ValueKey {
            origin: RingNodeId(1),
            incarnation: 0,
            seq: 901,
          },
          payload: b"CORRUPT_RESTART_PAYLOAD".to_vec(),
        },
      },
      PersistRecord::Decided {
        slot: Slot(next_s + 1),
        proposal: Proposal {
          priority: 1,
          key: ValueKey {
            origin: RingNodeId(1),
            incarnation: 0,
            seq: 902,
          },
          payload: encode_cmd(LeaseCmd::Barrier),
        },
      },
      PersistRecord::CommitFrontier {
        next_commit_slot: next_s + 2,
      },
    ])
    .await
    .unwrap();
  let n1_bad = start_standalone_witness(RingNodeId(1), &members, bad_log.reboot(), false).await;
  n1_bad
    .try_set_peer_addr(RingNodeId(2), n2.local_addr())
    .unwrap();
  n1_bad
    .try_set_peer_addr(RingNodeId(4), n4.local_addr())
    .unwrap();
  n2.try_set_peer_addr(RingNodeId(1), n1_bad.local_addr())
    .unwrap();
  n4.try_set_peer_addr(RingNodeId(1), n1_bad.local_addr())
    .unwrap();
  let (dir1_bad, mgr1_bad) = make_mgr(
    "if91-rst-bad",
    NodeId(1),
    1_000,
    obj.clone(),
    Rc::clone(&clock_ms),
  )
  .await;
  dirs.push(dir1_bad);
  let c1_bad = ShardLeaseClient::from_witness(mgr1_bad, n1_bad)
    .with_quorum_timeout(Duration::from_millis(500));
  let bad_view_err = c1_bad.authoritative_view(shard).unwrap_err();
  assert!(
    matches!(&bad_view_err, DriverErr::Internal(msg) if msg.contains("corrupt lease cmd")),
    "unexpected restart view error for corrupt payload: {bad_view_err:?}"
  );
  let bad_sync_err = c1_bad.authoritative_sync_view(shard).await.unwrap_err();
  assert!(
    matches!(&bad_sync_err, DriverErr::Internal(msg) if msg.contains("corrupt lease cmd")),
    "unexpected restart sync error for corrupt payload: {bad_sync_err:?}"
  );
  let bad_compact_err = c1_bad.compact_log().await.unwrap_err();
  assert!(
    matches!(&bad_compact_err, DriverErr::Internal(msg) if msg.contains("corrupt lease cmd")),
    "unexpected restart compact error for corrupt payload: {bad_compact_err:?}"
  );
  drop(c1_bad);

  // 3. Restart path with CRC-valid snapshot that fails business decode_snapshot.
  let mut snap_log = CrashableMemLog::new();
  let bad_snap = Snapshot::new(Slot(2), b"CRC_VALID_BAD_RESTART_SNAP".to_vec());
  let mut ckpt_recs = WitnessDriver::open(
    ConsensusCfg {
      self_id: RingNodeId(1),
      member_li: members.to_vec(),
      retransmit_tick: 2,
      heartbeat_tick: 2,
      max_payload_byte: 4096,
    },
    CrashableMemLog::new(),
    0,
  )
  .await
  .unwrap()
  .replica()
  .export_checkpoint(Some(bad_snap));
  for rec in &mut ckpt_recs {
    if let PersistRecord::Meta {
      next_commit_slot,
      snap_through,
      ..
    } = rec
    {
      *next_commit_slot = 3;
      *snap_through = Some(Slot(2));
    }
  }
  snap_log.replace_checkpoint(&ckpt_recs).await.unwrap();
  snap_log
    .append_batch(&[
      PersistRecord::Decided {
        slot: Slot(3),
        proposal: Proposal {
          priority: 1,
          key: ValueKey {
            origin: RingNodeId(1),
            incarnation: 0,
            seq: 903,
          },
          payload: encode_cmd(LeaseCmd::Barrier),
        },
      },
      PersistRecord::CommitFrontier {
        next_commit_slot: 4,
      },
    ])
    .await
    .unwrap();
  let n1_bad_snap =
    start_standalone_witness(RingNodeId(1), &members, snap_log.reboot(), false).await;
  let (dir1_snap, mgr1_snap) =
    make_mgr("if91-rst-snap", NodeId(1), 1_000, obj, Rc::clone(&clock_ms)).await;
  dirs.push(dir1_snap);
  let c1_bad_snap = ShardLeaseClient::from_witness(mgr1_snap, n1_bad_snap)
    .with_quorum_timeout(Duration::from_millis(500));
  let snap_view_err = c1_bad_snap.authoritative_view(shard).unwrap_err();
  assert!(
    matches!(&snap_view_err, DriverErr::Internal(msg) if msg.contains("corrupt lease snapshot")),
    "unexpected restart view error for corrupt snapshot: {snap_view_err:?}"
  );
  let snap_sync_err = c1_bad_snap
    .authoritative_sync_view(shard)
    .await
    .unwrap_err();
  assert!(
    matches!(&snap_sync_err, DriverErr::Internal(msg) if msg.contains("corrupt lease snapshot")),
    "unexpected restart sync error for corrupt snapshot: {snap_sync_err:?}"
  );
  let snap_compact_err = c1_bad_snap.compact_log().await.unwrap_err();
  assert!(
    matches!(&snap_compact_err, DriverErr::Internal(msg) if msg.contains("corrupt lease snapshot")),
    "unexpected restart compact error for corrupt snapshot: {snap_compact_err:?}"
  );
  drop(c1_bad_snap);

  n2.shutdown().await;
  n3.shutdown().await;
  n4.shutdown().await;
  for d in dirs {
    let _ = fs::remove_dir_all(&d);
  }
}

#[hio::test]
async fn if90_concurrent_sync_reads_view_compact_and_cancel_zero_false_timeouts() {
  let obj = FaultObjStore::new(MemObjStore::new());
  let mut h = ClusterLeaseHarness::start(3).await;
  let mut c1_mut = h
    .make_client("if90-conc-n1", 0, obj, 2_000, Duration::from_millis(800))
    .await;
  let shard = ShardId(190);
  let grant1 = c1_mut.acquire(shard).await.unwrap();
  let c1 = Rc::new(c1_mut);

  for round in 0..3_usize {
    let a = Rc::clone(&c1);
    let b = Rc::clone(&c1);
    let k = Rc::clone(&c1);
    let comp = Rc::clone(&c1);

    let f_a = spawn_local(async move { a.authoritative_sync_view(shard).await });
    let f_b = spawn_local(async move { b.authoritative_sync_view(shard).await });
    let f_cancel = spawn_local(async move { k.authoritative_sync_view(shard).await });
    let f_comp = spawn_local(async move { comp.compact_log().await });

    if round % 2 == 1 {
      sleep(Duration::from_millis(1)).await;
    }
    f_cancel.cancel();

    let v_mid = c1.authoritative_view(shard).unwrap().unwrap();
    assert_eq!(v_mid.serviceable, Some(grant1));

    let res_a = f_a.await.unwrap().unwrap().unwrap();
    let res_b = f_b.await.unwrap().unwrap().unwrap();
    f_comp.await.unwrap().unwrap();
    let _ = f_cancel.await;

    assert_eq!(res_a.serviceable, Some(grant1));
    assert_eq!(res_b.serviceable, Some(grant1));
    let v_after = c1.authoritative_view(shard).unwrap().unwrap();
    assert_eq!(v_after.serviceable, Some(grant1));
  }

  drop(c1);
  h.shutdown().await;
}

#[hio::test]
async fn if90_isolated_renew_timeout_reconnect_converges_late_commit_evicted_and_failover() {
  let obj = FaultObjStore::new(MemObjStore::new());
  let mut h = ClusterLeaseHarness::start(3).await;
  let mut c1 = h
    .make_client(
      "if90-rec-n1",
      0,
      obj.clone(),
      1_000,
      Duration::from_millis(200),
    )
    .await;
  let mut c2 = h
    .make_client("if90-rec-n2", 1, obj, 1_000, Duration::from_millis(500))
    .await;

  // 1. Late-commit scenario (no takeover):
  //    a) Reconnect + retry renew(old_grant) reconciles and converges both client and quorum.
  let shard_a = ShardId(191);
  let grant_a1 = c1.acquire(shard_a).await.unwrap();
  h.set_isolated(NodeId(1), true);
  h.clock_ms.set(1_100);
  assert_eq!(c1.renew(grant_a1).await, Err(DriverErr::NoQuorum));

  h.set_isolated(NodeId(1), false);
  let grant_a2 = c1.renew(grant_a1).await.unwrap();
  assert!(grant_a2.expire_ms > grant_a1.expire_ms);
  assert_eq!(
    c1.shard_mgr().lease(shard_a).unwrap().expire_ms,
    grant_a2.expire_ms.0
  );
  let obs_a2 = c2
    .authoritative_sync_view(shard_a)
    .await
    .unwrap()
    .unwrap()
    .serviceable
    .unwrap();
  assert_eq!(obs_a2.owner, grant_a2.owner);
  assert_eq!(obs_a2.epoch, grant_a2.epoch);

  //    b) Reconnect + authoritative_sync_view (before renew retry) already syncs ShardMgr to late commit.
  let shard_a_sync = ShardId(192);
  let grant_s1 = c1.acquire(shard_a_sync).await.unwrap();
  let slot_before_iso = h.nodes[0].committed_slot().unwrap();
  h.set_isolated(NodeId(1), true);
  h.clock_ms.set(1_250);
  assert_eq!(c1.renew(grant_s1).await, Err(DriverErr::NoQuorum));

  h.set_isolated(NodeId(1), false);
  wait_until(
    Duration::from_secs(2),
    Duration::from_millis(15),
    || h.nodes[0].committed_slot() > Some(slot_before_iso),
    "late commit did not replicate",
  )
  .await;
  let late_view = c2
    .authoritative_sync_view(shard_a_sync)
    .await
    .unwrap()
    .unwrap();
  assert!(late_view.serviceable.unwrap().expire_ms > grant_s1.expire_ms);
  let c1_view = c1
    .authoritative_sync_view(shard_a_sync)
    .await
    .unwrap()
    .unwrap();
  assert_eq!(
    c1_view.serviceable.unwrap().owner,
    late_view.serviceable.unwrap().owner
  );
  assert_eq!(
    c1_view.serviceable.unwrap().epoch,
    late_view.serviceable.unwrap().epoch
  );
  assert!(c1_view.serviceable.unwrap().expire_ms > grant_s1.expire_ms);
  assert_eq!(
    c1.shard_mgr().lease(shard_a_sync).unwrap().expire_ms,
    c1_view.serviceable.unwrap().expire_ms.0
  );

  // 2. Evicted / preempted scenario (no takeover):
  let shard_b = ShardId(193);
  let grant_b1 = c1.acquire(shard_b).await.unwrap();
  h.set_isolated(NodeId(1), true);
  h.clock_ms.set(1_300);
  assert_eq!(c1.renew(grant_b1).await, Err(DriverErr::NoQuorum));

  // Majority commits barriers on the contended slots so Node 1's isolated Renew is preempted.
  for _ in 0..3 {
    let v = c2.authoritative_sync_view(shard_b).await.unwrap().unwrap();
    assert_eq!(v.serviceable.unwrap().owner, grant_b1.owner);
    assert_eq!(v.serviceable.unwrap().epoch, grant_b1.epoch);
  }
  h.set_isolated(NodeId(1), false);
  let synced_b = c1.authoritative_sync_view(shard_b).await.unwrap().unwrap();
  assert_eq!(synced_b.serviceable, Some(grant_b1));
  assert_eq!(
    c1.shard_mgr().lease(shard_b).unwrap().expire_ms,
    grant_b1.expire_ms.0
  );

  h.clock_ms.set(1_350);
  let grant_b2 = c1.renew(grant_b1).await.unwrap();
  assert!(grant_b2.expire_ms > grant_b1.expire_ms);
  assert_eq!(
    c1.shard_mgr().lease(shard_b).unwrap().expire_ms,
    grant_b2.expire_ms.0
  );
  let c2_b2 = c2
    .authoritative_sync_view(shard_b)
    .await
    .unwrap()
    .unwrap()
    .serviceable
    .unwrap();
  assert_eq!(c2_b2.owner, grant_b2.owner);
  assert_eq!(c2_b2.epoch, grant_b2.epoch);

  // 3. Failover scenario: old owner renew after leader/owner switch fails cleanly with NotLeader/InvalidInput.
  h.set_isolated(NodeId(1), true);
  h.clock_ms.set(1_400);
  assert_eq!(c1.renew(grant_b2).await, Err(DriverErr::NoQuorum));

  h.clock_ms.set(grant_b2.expire_ms.0 + 50);
  let grant_b_n2 = c2.acquire(shard_b).await.unwrap();
  assert_eq!(grant_b_n2.owner, NodeId(2));
  assert!(grant_b_n2.epoch > grant_b2.epoch);

  h.set_isolated(NodeId(1), false);
  assert_eq!(
    c1.renew(grant_b2).await,
    Err(DriverErr::StaleEpoch {
      expected: Epoch(2),
      actual: Epoch(1),
    })
  );
  assert_eq!(c1.renew(grant_b1).await, Err(DriverErr::LeaseExpired));
  assert!(c1.shard_mgr().lease(shard_b).is_none());

  drop(c1);
  drop(c2);
  h.shutdown().await;
}
