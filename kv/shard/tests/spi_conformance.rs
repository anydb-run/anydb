pub mod common;

use core::{cell::Cell, pin::pin};
use std::{rc::Rc, time::Duration};

use anydb_cluster_consensus::WitnessNode;
use anydb_kv_shard::ShardErr;
use anydb_mock_cluster::{
  CrashableMemLog,
  conformance::{LeaseTestCtrl, verify_lease_spi},
};
use anydb_mock_obj::MemObjStore;
use anydb_spi_cluster::{DriverErr, LeaseGrant, LeaseSpi};
use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId};
use common::{ClusterLeaseHarness, FaultObjStore};
use hio::{PlatDriver, time::sleep};
use memento_hash::NodeId as RingNodeId;

struct RealLeaseCtrl {
  members: Vec<RingNodeId>,
  nodes: Vec<Rc<WitnessNode<PlatDriver, CrashableMemLog>>>,
  clock_ms: Rc<Cell<u64>>,
  ttl_ms: u64,
}

impl LeaseTestCtrl for RealLeaseCtrl {
  fn set_isolated(&mut self, node: NodeId, isolated: bool) {
    common::set_isolated(&self.nodes, &self.members, RingNodeId(node.0), isolated);
  }

  fn now_ms(&self) -> u64 {
    self.clock_ms.get()
  }

  fn advance_ms(&mut self, delta_ms: u64) {
    self
      .clock_ms
      .set(self.clock_ms.get().saturating_add(delta_ms));
  }

  fn advance_past_ttl(&mut self) {
    self.clock_ms.set(
      self
        .clock_ms
        .get()
        .saturating_add(self.ttl_ms)
        .saturating_add(100),
    );
  }
}

#[hio::test]
async fn if08_real_consensus_passes_shared_conformance_with_minority_no_quorum() {
  let obj = FaultObjStore::new(MemObjStore::new());
  let mut h = ClusterLeaseHarness::start(3).await;
  let mut client_a = h
    .make_client("conf-a", 0, obj.clone(), 500, Duration::from_millis(250))
    .await;
  let mut client_b = h
    .make_client("conf-b", 1, obj, 500, Duration::from_millis(250))
    .await;
  let mut ctrl = RealLeaseCtrl {
    members: h.ring_members.clone(),
    nodes: h.nodes.clone(),
    clock_ms: Rc::clone(&h.clock_ms),
    ttl_ms: 500,
  };

  verify_lease_spi(
    &mut client_a,
    &mut client_b,
    &mut ctrl,
    ShardId(11),
    NodeId(1),
    NodeId(2),
  )
  .await
  .unwrap();

  h.shutdown().await;
}

#[hio::test]
async fn if08_case1_isolated_old_owner_renew_returns_no_quorum_and_deadline_unchanged() {
  let obj = FaultObjStore::new(MemObjStore::new());
  let mut h = ClusterLeaseHarness::start(3).await;
  let mut c1 = h
    .make_client("iso-n1", 0, obj.clone(), 1_000, Duration::from_millis(200))
    .await;
  let c2 = h
    .make_client("iso-n2", 1, obj, 1_000, Duration::from_millis(400))
    .await;

  let shard = ShardId(21);
  let grant1 = c1.acquire(shard).await.unwrap();
  let orig_deadline = grant1.expire_ms;

  // Verify majority observer sees active lease at epoch 1.
  let view_before = c2.authoritative_sync_view(shard).await.unwrap().unwrap();
  let obs_before = view_before.serviceable.unwrap();
  assert_eq!(obs_before.owner, grant1.owner);
  assert_eq!(obs_before.epoch, grant1.epoch);

  // Isolate node 1; renew before expiry must return NoQuorum and leave majority deadline intact.
  h.set_isolated(NodeId(1), true);
  h.clock_ms.set(1_200);
  let renew_res = c1.renew(grant1).await;
  assert_eq!(renew_res, Err(DriverErr::NoQuorum));

  let view_after = c2.authoritative_sync_view(shard).await.unwrap().unwrap();
  assert_eq!(view_after.serviceable, Some(obs_before));

  // Advance past full TTL and confirm majority can take over at higher epoch; healed node 1 is fenced.
  h.clock_ms.set(orig_deadline.0 + 30);
  let mut c2_mut = c2;
  let grant2 = c2_mut.acquire(shard).await.unwrap();
  assert_eq!(grant2.epoch, Epoch(2));

  h.set_isolated(NodeId(1), false);
  assert_eq!(
    c1.renew(grant1).await,
    Err(DriverErr::StaleEpoch {
      expected: Epoch(2),
      actual: Epoch(1),
    })
  );

  h.shutdown().await;
}

#[hio::test]
async fn if08_case2_recovery_hang_and_failure_publish_zero_serviceable_grants() {
  let obj = FaultObjStore::new(MemObjStore::new());
  let mut h = ClusterLeaseHarness::start(3).await;
  let mut c1 = h
    .make_client("rec-n1", 0, obj.clone(), 1_000, Duration::from_millis(500))
    .await;
  let mut c2 = h
    .make_client("rec-n2", 1, obj.clone(), 1_000, Duration::from_millis(500))
    .await;
  let shard = ShardId(31);

  // 1. Fail recovery once: fenced_epoch advances to 1, but serviceable grant count stays 0.
  obj.arm_fence_fail_once();
  let fail_res = c1.acquire(shard).await;
  assert!(
    matches!(&fail_res, Err(DriverErr::Io(msg)) if msg.contains("injected recovery fence failure")),
    "unexpected recovery fail error: {fail_res:?}"
  );
  assert_eq!(c1.published_serviceable_cnt(), 0);
  let view1 = c2.authoritative_sync_view(shard).await.unwrap().unwrap();
  assert_eq!(view1.fenced_epoch, Epoch(1));
  assert_eq!(view1.serviceable, None);

  // 2. Hang recovery once and cancel it: fenced_epoch advances to 2, serviceable stays None.
  obj.arm_fence_hang();
  {
    let mut fut = pin!(c1.acquire(shard));
    let _ = hio::select(fut.as_mut(), sleep(Duration::from_millis(60))).await;
  }
  obj.clear_faults();
  assert_eq!(c1.published_serviceable_cnt(), 0);
  let view2 = c2.authoritative_sync_view(shard).await.unwrap().unwrap();
  assert_eq!(view2.fenced_epoch, Epoch(2));
  assert_eq!(view2.serviceable, None);

  // 3. Recovery succeeds on node 2 -> only new epoch 3 is serviceable; older epochs rejected.
  let grant3 = c2.acquire(shard).await.unwrap();
  assert_eq!(grant3.epoch, Epoch(3));
  assert_eq!(c2.published_serviceable_cnt(), 1);
  assert_eq!(c2.verify(grant3).await.unwrap(), grant3);

  let stale_grant = LeaseGrant {
    shard,
    owner: NodeId(1),
    epoch: Epoch(1),
    expire_ms: DeadlineMs(2_000),
  };
  assert_eq!(
    c1.verify(stale_grant).await,
    Err(DriverErr::StaleEpoch {
      expected: Epoch(3),
      actual: Epoch(1),
    })
  );

  h.shutdown().await;
}

#[hio::test]
async fn if08_case3_drain_fail_or_cancel_rejects_renew_without_extending_deadline() {
  let obj = FaultObjStore::new(MemObjStore::new());
  let mut h = ClusterLeaseHarness::start(3).await;
  let mut c1 = h
    .make_client("drn-n1", 0, obj.clone(), 1_000, Duration::from_millis(500))
    .await;
  let c2 = h
    .make_client("drn-n2", 1, obj.clone(), 1_000, Duration::from_millis(500))
    .await;
  let shard = ShardId(41);

  let grant1 = c1.acquire(shard).await.unwrap();
  let orig_deadline = grant1.expire_ms;
  let view_a_before = c2.authoritative_sync_view(shard).await.unwrap().unwrap();
  let eng = c1.shard_mgr().engine(shard, 1_050).unwrap();
  eng.put(b"k".to_vec(), b"v".to_vec()).await.unwrap();

  // Subcase A: drain_shard fails during flush_wal/flush.
  obj.arm_put_fail_once();
  let drain_err = c1.shard_mgr().drain_shard(shard).await.unwrap_err();
  assert!(matches!(drain_err, ShardErr::Lsm(_)));

  // Renew before original deadline must be rejected with Fenced AND deadline untouched.
  h.clock_ms.set(1_200);
  assert_eq!(c1.renew(grant1).await, Err(DriverErr::Fenced));
  let view_a = c2.authoritative_sync_view(shard).await.unwrap().unwrap();
  assert_eq!(view_a.serviceable, view_a_before.serviceable);

  // Subcase B: fresh takeover at epoch 2, then cancel drain_shard mid-flush.
  h.clock_ms.set(orig_deadline.0 + 30);
  let mut c2_mut = c2;
  let grant2 = c2_mut.acquire(shard).await.unwrap();
  let deadline2 = grant2.expire_ms;
  let view_b_before = c1.authoritative_sync_view(shard).await.unwrap().unwrap();
  let eng2 = c2_mut.shard_mgr().engine(shard, deadline2.0 - 500).unwrap();
  eng2.put(b"k2".to_vec(), b"v2".to_vec()).await.unwrap();

  obj.arm_put_hang();
  {
    let mut drain_fut = pin!(c2_mut.shard_mgr().drain_shard(shard));
    let _ = hio::select(drain_fut.as_mut(), sleep(Duration::from_millis(40))).await;
  }
  obj.clear_faults();

  assert_eq!(c2_mut.renew(grant2).await, Err(DriverErr::Fenced));
  let view_b = c1.authoritative_sync_view(shard).await.unwrap().unwrap();
  assert_eq!(view_b.serviceable, view_b_before.serviceable);

  h.shutdown().await;
}

#[hio::test]
async fn if08_target_offline_suspended_failed_zero_serviceable_and_recovery_reads_old_data() {
  let obj = FaultObjStore::new(MemObjStore::new());
  let mut h = ClusterLeaseHarness::start(3).await;
  let mut c1 = h
    .make_client("take-n1", 0, obj.clone(), 500, Duration::from_millis(200))
    .await;
  let mut c2 = h
    .make_client("take-n2", 1, obj.clone(), 500, Duration::from_millis(200))
    .await;
  let c3 = h
    .make_client("take-n3", 2, obj.clone(), 500, Duration::from_millis(200))
    .await;
  let shard = ShardId(55);

  // Node 1 acquires shard, writes durable data, then its lease expires.
  let grant1 = c1.acquire(shard).await.unwrap();
  let _ = c2.authoritative_sync_view(shard).await.unwrap();
  let eng1 = c1.shard_mgr().engine(shard, h.clock_ms.get()).unwrap();
  eng1
    .put(b"old-k".to_vec(), b"old-v".to_vec())
    .await
    .unwrap();
  eng1.flush_wal().await.unwrap();
  h.clock_ms.set(grant1.expire_ms.0 + 20);

  // 1. Target Node 2 offline/isolated -> 0 serviceable takeover grants.
  h.set_isolated(NodeId(2), true);
  assert_eq!(c2.acquire(shard).await, Err(DriverErr::NoQuorum));
  assert_eq!(c2.published_serviceable_cnt(), 0);
  let v_c3 = c3
    .authoritative_sync_view(shard)
    .await
    .unwrap()
    .unwrap()
    .serviceable
    .unwrap();
  assert_eq!(v_c3.owner, grant1.owner);
  assert_eq!(v_c3.epoch, grant1.epoch);
  h.set_isolated(NodeId(2), false);

  // 2. Target Node 2 online, recovery suspended -> BeginHandoff fences, 0 serviceable grants.
  obj.arm_fence_hang();
  {
    let mut fut = pin!(c2.acquire(shard));
    let _ = hio::select(fut.as_mut(), sleep(Duration::from_millis(60))).await;
  }
  obj.clear_faults();
  assert_eq!(c2.published_serviceable_cnt(), 0);
  let suspended_view = c3.authoritative_sync_view(shard).await.unwrap().unwrap();
  assert_eq!(suspended_view.fenced_epoch, Epoch(2));
  assert_eq!(suspended_view.serviceable, None);

  // 3. Target Node 2 recovery failed -> 0 serviceable grants.
  obj.arm_fence_fail_once();
  let fail_res = c2.acquire(shard).await;
  assert!(
    matches!(&fail_res, Err(DriverErr::Io(msg)) if msg.contains("injected recovery fence failure")),
    "unexpected takeover recovery fail error: {fail_res:?}"
  );
  assert_eq!(c2.published_serviceable_cnt(), 0);
  let failed_view = c3.authoritative_sync_view(shard).await.unwrap().unwrap();
  assert_eq!(failed_view.fenced_epoch, Epoch(3));
  assert_eq!(failed_view.serviceable, None);

  // 4. Target Node 2 recovers -> published once, old data readable, majority view matches.
  let grant2 = c2.acquire(shard).await.unwrap();
  assert_eq!(grant2.owner, NodeId(2));
  assert_eq!(grant2.epoch, Epoch(4));
  assert_eq!(c2.published_serviceable_cnt(), 1);
  let eng2 = c2.shard_mgr().engine(shard, h.clock_ms.get()).unwrap();
  assert_eq!(eng2.get(b"old-k").await.unwrap(), Some(b"old-v".to_vec()));
  let v_c3_after = c3
    .authoritative_sync_view(shard)
    .await
    .unwrap()
    .unwrap()
    .serviceable
    .unwrap();
  assert_eq!(v_c3_after.owner, grant2.owner);
  assert_eq!(v_c3_after.epoch, grant2.epoch);

  h.shutdown().await;
}

#[hio::test]
async fn if08_same_node_restart_and_grant_replay_rejection() {
  let obj = FaultObjStore::new(MemObjStore::new());
  let mut h = ClusterLeaseHarness::start(3).await;
  let mut c1 = h
    .make_client("rst-n1", 0, obj.clone(), 1_000, Duration::from_millis(500))
    .await;
  let shard = ShardId(51);

  let g1 = c1.acquire(shard).await.unwrap();
  assert_eq!(g1.owner, NodeId(1));
  assert_eq!(g1.epoch, Epoch(1));

  // Replay of superseded grant after renew is rejected.
  let g1_r = c1.renew(g1).await.unwrap();
  assert!(matches!(
    c1.renew(g1).await,
    Err(DriverErr::InvalidInput(_))
  ));
  assert!(g1_r.expire_ms > g1.expire_ms);

  // Write durable data under epoch 1.
  let eng1 = c1.shard_mgr().engine(shard, h.clock_ms.get()).unwrap();
  eng1.put(b"persist".to_vec(), b"ok".to_vec()).await.unwrap();
  eng1.flush_wal().await.unwrap();

  // Same-node restart (Node 1 restarts its WitnessNode & ShardMgr before TTL expiry).
  drop(c1);
  h.restart_node(0).await;
  let mut c1_restarted = h
    .make_client("rst-n1-new", 0, obj, 1_000, Duration::from_millis(1_500))
    .await;
  let pre_ttl_res = c1_restarted.acquire(shard).await;
  assert!(
    matches!(&pre_ttl_res, Err(DriverErr::LeaseActive)),
    "expected pre-TTL same-owner acquire rejection, got: {pre_ttl_res:?}"
  );

  // The local grant deadline is shorter than the authority TTL.
  h.clock_ms.set(h.clock_ms.get() + 999);
  assert_eq!(
    c1_restarted.acquire(shard).await,
    Err(DriverErr::LeaseActive)
  );
  h.clock_ms.set(h.clock_ms.get() + 1);
  let g1_restarted = c1_restarted.acquire(shard).await.unwrap();
  assert_eq!(g1_restarted.owner, NodeId(1));
  assert_eq!(g1_restarted.epoch, Epoch(2));
  assert_eq!(
    c1_restarted.acquire(shard).await,
    Err(DriverErr::LeaseActive)
  );
  let eng_restarted = c1_restarted
    .shard_mgr()
    .engine(shard, h.clock_ms.get())
    .unwrap();
  assert_eq!(
    eng_restarted.get(b"persist").await.unwrap(),
    Some(b"ok".to_vec())
  );

  // Old grant g1 is fenced at StaleEpoch(2, 1).
  assert_eq!(
    c1_restarted.verify(g1).await,
    Err(DriverErr::StaleEpoch {
      expected: Epoch(2),
      actual: Epoch(1),
    })
  );

  h.shutdown().await;
}
