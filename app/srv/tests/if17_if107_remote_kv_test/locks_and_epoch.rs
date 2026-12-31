use core::cell::Cell;
use std::{rc::Rc, time::Duration};

use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{OverrideReason, OwnerOverride, TopoView, single_endpoint_set};
use anydb_kv_rpc::KvRpcClient;
use anydb_spi_cluster::NodeRoleMask;
use anydb_spi_kv::{
  KvErr, KvStore, KvTxn, LockMode, LockWaitPolicy, ShardFence, WriteCond, WriteItem, WriteOp,
};
use anydb_spi_type::{DeadlineMs, Epoch, NetClass, NodeId, PlaneMask, ShardId};
use anydb_srv::server::kv_adapter::{NodeKvBackend, NodeLocalKv, RemoteKvStore};
use hio::{spawn_local, time::sleep};
use hio_exec::try_now_ms;
use hio_rpc::RpcClient;

use super::support::{RemoteCluster, SHARD_CNT, all_fences, loopback};

#[hio::test]
async fn if107_pessimistic_locks_wait_cancel_drop_disconnect_and_handoff() {
  let cluster = RemoteCluster::start("pess").await;
  let b1 = cluster
    .new_remote_backend(NodeId(1), Duration::from_secs(3))
    .await;
  let b2 = cluster
    .new_remote_backend(NodeId(4), Duration::from_secs(3))
    .await;
  let k1 = b"pess:k1".to_vec();
  let k2 = b"pess:k2".to_vec();
  let f1 = [b1.shard_fence(&k1).unwrap()];

  let mut tx1 = b1.begin(None).await.unwrap();
  tx1
    .lock_keys(
      &[&k1, &k2],
      LockMode::Exclusive,
      LockWaitPolicy::NoWait,
      None,
    )
    .await
    .unwrap();

  let mut tx2 = b2.begin(None).await.unwrap();
  assert_eq!(
    tx2
      .lock_keys(&[&k1], LockMode::Exclusive, LockWaitPolicy::NoWait, None)
      .await,
    Err(KvErr::KeyLocked)
  );

  let tx2_res_tx = Rc::new(Cell::new(None));
  let slot = Rc::clone(&tx2_res_tx);
  let b2_clone_k1 = k1.clone();
  let waiter_task = spawn_local(async move {
    let mut tx_w = b2.begin(None).await.unwrap();
    let res = tx_w
      .lock_keys(
        &[&b2_clone_k1],
        LockMode::Exclusive,
        LockWaitPolicy::Block,
        None,
      )
      .await;
    slot.set(Some(res));
    tx_w.rollback().await.unwrap();
  });
  sleep(Duration::from_millis(20)).await;
  tx1.unlock_keys(&[&k1]).await.unwrap();
  waiter_task.await.unwrap();
  assert_eq!(tx2_res_tx.take(), Some(Ok(())));

  let mut tx_probe = b1.begin(None).await.unwrap();
  assert_eq!(
    tx_probe
      .lock_keys(&[&k2], LockMode::Exclusive, LockWaitPolicy::NoWait, None)
      .await,
    Err(KvErr::KeyLocked)
  );
  drop(tx1);
  sleep(Duration::from_millis(25)).await;
  tx_probe
    .lock_keys(&[&k2], LockMode::Exclusive, LockWaitPolicy::NoWait, None)
    .await
    .unwrap();

  let mut tx_timeout = b1.begin(None).await.unwrap();
  let dl = DeadlineMs::new(try_now_ms().unwrap() + 25);
  assert_eq!(
    tx_timeout
      .lock_keys(&[&k2], LockMode::Exclusive, LockWaitPolicy::Block, Some(dl))
      .await,
    Err(KvErr::LockTimeout)
  );
  tx_timeout.rollback().await.unwrap();
  tx_probe.rollback().await.unwrap();
  sleep(Duration::from_millis(20)).await;
  for n in &cluster.nodes {
    assert_eq!(n.store.active_lock_cnt(), 0);
    assert_eq!(n.store.active_waiter_cnt(), 0);
  }

  let mut tx_hold = b1.begin(None).await.unwrap();
  tx_hold
    .lock_keys(&[&k1], LockMode::Exclusive, LockWaitPolicy::NoWait, None)
    .await
    .unwrap();
  let target_shard = f1[0].shard;
  let old_idx = cluster
    .nodes
    .iter()
    .position(|n| n.id == f1[0].owner)
    .unwrap();
  let new_idx = (old_idx + 1) % 2;
  let old_grant = cluster
    .grants
    .borrow()
    .iter()
    .copied()
    .find(|g| g.shard == target_shard)
    .expect("target shard grant");
  cluster.nodes[old_idx]
    .mgr
    .drain_shard(target_shard)
    .await
    .unwrap();
  cluster.nodes[old_idx].store.purge_stale_locks();
  cluster.nodes[old_idx].revoke_shard(old_grant).await;
  let new_grant = cluster.nodes[new_idx].acquire_shard(target_shard).await;
  let delta = {
    let mut t = cluster.topo.borrow_mut();
    let v = t.ver();
    let ov = OwnerOverride {
      owner: new_grant.owner,
      epoch: new_grant.epoch,
      expire_ms: None,
      reason: OverrideReason::Failover,
    };
    t.set_shard_override_at_ver(target_shard, ov, v).unwrap()
  };

  drop(tx_hold);
  let b3 = cluster
    .new_remote_backend(NodeId(5), Duration::from_secs(3))
    .await;
  let new_f = [b3.shard_fence(&k1).unwrap()];
  assert_eq!(new_f[0].epoch, new_grant.epoch);
  assert_eq!(new_f[0].owner, new_grant.owner);
  let _ = delta;
  b3.write_batch(
    &new_f,
    &[WriteItem {
      key: k1.clone(),
      op: WriteOp::Put(b"after-handoff".to_vec()),
      cond: WriteCond::None,
    }],
    None,
  )
  .await
  .unwrap();
  assert_eq!(
    b3.get(&k1, None, None).await.unwrap(),
    Some(b"after-handoff".to_vec())
  );
}

#[hio::test]
async fn if17_missing_epoch_zero_speculative_write_and_no_resign() {
  let mut bare_topo = TopoView::default();
  bare_topo
    .join_member(
      NodeId(2),
      1,
      single_endpoint_set(loopback(), NetClass::Private, PlaneMask::ALL).unwrap(),
      NodeRoleMask::DATA,
      DeadlineMs(1),
    )
    .unwrap();
  bare_topo
    .activate_member(NodeId(2), 1, NodeRoleMask::DATA, DeadlineMs(2))
    .unwrap();
  let router = ClusterRouter::new(NodeId(1), SHARD_CNT, bare_topo).unwrap();
  let client = Rc::new(KvRpcClient::new(
    router,
    NodeLocalKv::default(),
    Duration::from_secs(2),
    2,
  ));
  let backend = NodeKvBackend::remote(RemoteKvStore::new(Rc::clone(&client)).unwrap());
  assert!(matches!(
    backend.shard_fence(b"if17:k"),
    Err(KvErr::StaleEpoch { .. })
  ));

  let guessed = [ShardFence::new(
    backend
      .shard_fence(b"if17:k")
      .err()
      .map_or(ShardId(0), |_| ShardId(0)),
    NodeId(2),
    Epoch(1),
  )];
  let guessed_real = [ShardFence::new(ShardId(0), NodeId(2), Epoch(1))];
  let item = [WriteItem {
    key: b"if17:k".to_vec(),
    op: WriteOp::Put(b"v".to_vec()),
    cond: WriteCond::None,
  }];
  assert!(matches!(
    backend.write_batch(&guessed, &item, None).await,
    Err(KvErr::StaleEpoch { .. })
  ));
  assert!(matches!(
    backend.delete_range(&guessed_real, b"a", b"z", None).await,
    Err(KvErr::StaleEpoch { .. })
  ));
  let tx = backend.begin(None).await.unwrap();
  assert!(matches!(
    tx.commit(&guessed_real, None).await,
    Err(KvErr::StaleEpoch { .. })
  ));
  assert_eq!(
    client.remote_rpc_cnt(),
    0,
    "missing epoch must emit 0 speculative RPCs"
  );

  let cluster = RemoteCluster::start("if17_ep").await;
  let b1 = cluster
    .new_remote_backend(NodeId(1), Duration::from_secs(3))
    .await;
  let f_all = all_fences(&b1);
  let k_s0 = (0..256_u32)
    .map(|i| format!("k0:{i}").into_bytes())
    .find(|k| b1.shard_fence(k).unwrap().shard == ShardId(0))
    .unwrap();
  let k_s1 = (0..256_u32)
    .map(|i| format!("k1:{i}").into_bytes())
    .find(|k| b1.shard_fence(k).unwrap().shard == ShardId(1))
    .unwrap();
  let f0 = [b1.shard_fence(&k_s0).unwrap()];
  let f01 = [f0[0], b1.shard_fence(&k_s1).unwrap()];
  b1.write_batch(
    &f0,
    &[WriteItem {
      key: k_s0.clone(),
      op: WriteOp::Put(b"ep1".to_vec()),
      cond: WriteCond::None,
    }],
    None,
  )
  .await
  .unwrap();
  b1.write_batch(
    &f01,
    &[
      WriteItem {
        key: k_s0.clone(),
        op: WriteOp::Put(b"dual1".to_vec()),
        cond: WriteCond::None,
      },
      WriteItem {
        key: k_s1.clone(),
        op: WriteOp::Put(b"dual2".to_vec()),
        cond: WriteCond::None,
      },
    ],
    None,
  )
  .await
  .unwrap();

  let old_idx = cluster
    .nodes
    .iter()
    .position(|n| n.id == f0[0].owner)
    .unwrap();
  let new_idx = (old_idx + 1) % 2;
  let old_grant = cluster
    .grants
    .borrow()
    .iter()
    .copied()
    .find(|g| g.shard == ShardId(0))
    .unwrap();
  cluster.nodes[old_idx]
    .mgr
    .drain_shard(ShardId(0))
    .await
    .unwrap();
  cluster.nodes[old_idx].revoke_shard(old_grant).await;
  let new_grant = cluster.nodes[new_idx].acquire_shard(ShardId(0)).await;
  let v = cluster.topo.borrow().ver();
  cluster
    .topo
    .borrow_mut()
    .set_shard_override_at_ver(
      ShardId(0),
      OwnerOverride {
        owner: new_grant.owner,
        epoch: new_grant.epoch,
        expire_ms: None,
        reason: OverrideReason::Failover,
      },
      v,
    )
    .unwrap();
  sleep(Duration::from_millis(2)).await;
  let b2 = cluster
    .new_remote_backend(NodeId(4), Duration::from_secs(3))
    .await;
  let new_f0 = [b2.shard_fence(&k_s0).unwrap()];
  assert_eq!(new_f0[0].epoch, Epoch(2));
  let stale_err = b2
    .write_batch(
      &f0,
      &[WriteItem {
        key: k_s0.clone(),
        op: WriteOp::Put(b"stale".to_vec()),
        cond: WriteCond::None,
      }],
      None,
    )
    .await
    .expect_err("write with pre-failover fence must fail");
  assert_eq!(
    stale_err,
    KvErr::NotOwner {
      expected: new_f0[0].owner,
      actual: f0[0].owner,
    }
  );
  b2.write_batch(
    &new_f0,
    &[WriteItem {
      key: k_s0.clone(),
      op: WriteOp::Put(b"ep2".to_vec()),
      cond: WriteCond::None,
    }],
    None,
  )
  .await
  .unwrap();
  assert_eq!(
    b2.get(&k_s0, None, None).await.unwrap(),
    Some(b"ep2".to_vec())
  );
  let _ = f_all;
}

#[hio::test]
async fn if152_remote_unlock_retains_unconfirmed_and_drains_bg() {
  let cluster = RemoteCluster::start("if152").await;
  let router = ClusterRouter::new(NodeId(1), SHARD_CNT, cluster.topo.borrow().clone()).unwrap();
  let client = Rc::new(KvRpcClient::new(
    router,
    NodeLocalKv::default(),
    Duration::from_secs(2),
    1,
  ));
  for n in &cluster.nodes {
    let conn = cluster.cli_ep.connect(n.addr).await.unwrap();
    client.add_peer(n.id, RpcClient::new(conn));
  }
  let backend = NodeKvBackend::remote(RemoteKvStore::new(Rc::clone(&client)).unwrap());

  let k1 = (0..256_u32)
    .map(|i| format!("l1:{i}").into_bytes())
    .find(|k| backend.shard_fence(k).unwrap().shard == ShardId(0))
    .unwrap();
  let k2 = (0..256_u32)
    .map(|i| format!("l2:{i}").into_bytes())
    .find(|k| backend.shard_fence(k).unwrap().shard == ShardId(1))
    .unwrap();
  let f1 = backend.shard_fence(&k1).unwrap();
  let f2 = backend.shard_fence(&k2).unwrap();

  let mut tx1 = backend.begin(None).await.unwrap();
  tx1
    .lock_keys(
      &[&k1, &k2],
      LockMode::Exclusive,
      LockWaitPolicy::NoWait,
      None,
    )
    .await
    .unwrap();
  assert_eq!(tx1.held_lock_cnt(), 2);
  let _ = client.remove_peer(f1.owner).unwrap();
  let _ = client.remove_peer(f2.owner).unwrap();
  let peer_err = tx1
    .unlock_keys(&[&k1, &k2])
    .await
    .expect_err("unlock after peer removal must fail");
  assert!(
    matches!(peer_err, KvErr::Unavailable(ref msg) if msg.contains("missing peer")),
    "expected missing-peer unavailable error, got {peer_err:?}"
  );
  assert_eq!(tx1.held_lock_cnt(), 2);
  for n in &cluster.nodes {
    let conn = cluster.cli_ep.connect(n.addr).await.unwrap();
    client.add_peer(n.id, RpcClient::new(conn));
  }
  tx1.unlock_keys(&[&k1, &k2]).await.unwrap();
  assert_eq!(tx1.held_lock_cnt(), 0);
  tx1.rollback().await.unwrap();

  let mut tx_hand = backend.begin(None).await.unwrap();
  tx_hand
    .lock_keys(
      &[&k1, &k2],
      LockMode::Exclusive,
      LockWaitPolicy::NoWait,
      None,
    )
    .await
    .unwrap();
  let old_idx = cluster.nodes.iter().position(|n| n.id == f1.owner).unwrap();
  let new_idx = (old_idx + 1) % 2;
  let old_grant = cluster
    .grants
    .borrow()
    .iter()
    .copied()
    .find(|g| g.shard == ShardId(0))
    .unwrap();
  cluster.nodes[old_idx]
    .mgr
    .drain_shard(ShardId(0))
    .await
    .unwrap();
  cluster.nodes[old_idx].store.purge_stale_locks();
  cluster.nodes[old_idx].revoke_shard(old_grant).await;
  let new_grant = cluster.nodes[new_idx].acquire_shard(ShardId(0)).await;
  let v = cluster.topo.borrow().ver();
  let delta = cluster
    .topo
    .borrow_mut()
    .set_shard_override_at_ver(
      ShardId(0),
      OwnerOverride {
        owner: new_grant.owner,
        epoch: new_grant.epoch,
        expire_ms: None,
        reason: OverrideReason::Failover,
      },
      v,
    )
    .unwrap();
  let handoff_err = tx_hand
    .unlock_keys(&[&k1])
    .await
    .expect_err("unlock before topology refresh after shard handoff must fail");
  assert_eq!(
    handoff_err,
    KvErr::StaleEpoch {
      expected: Epoch::new(0),
      actual: f1.epoch,
    }
  );
  assert_eq!(tx_hand.held_lock_cnt(), 2);
  assert!(client.apply_delta(&delta).unwrap());
  tx_hand.unlock_keys(&[&k1, &k2]).await.unwrap();
  assert_eq!(tx_hand.held_lock_cnt(), 0);
  tx_hand.rollback().await.unwrap();

  let k3 = (0..256_u32)
    .map(|i| format!("l3:{i}").into_bytes())
    .find(|k| backend.shard_fence(k).unwrap().shard == ShardId(2))
    .unwrap();
  let mut tx_drop = backend.begin(None).await.unwrap();
  tx_drop
    .lock_keys(
      &[&k1, &k3],
      LockMode::Exclusive,
      LockWaitPolicy::NoWait,
      None,
    )
    .await
    .unwrap();
  let _ = client.remove_peer(new_grant.owner).unwrap();
  drop(tx_drop);
  sleep(Duration::from_millis(25)).await;
  assert_eq!(backend.pending_unlock_cnt(), 1);
  let addr_new = cluster
    .nodes
    .iter()
    .find(|n| n.id == new_grant.owner)
    .unwrap()
    .addr;
  let conn_new = cluster.cli_ep.connect(addr_new).await.unwrap();
  client.add_peer(new_grant.owner, RpcClient::new(conn_new));
  for _ in 0..50 {
    if backend.pending_unlock_cnt() == 0 {
      break;
    }
    sleep(Duration::from_millis(10)).await;
  }
  assert_eq!(backend.pending_unlock_cnt(), 0);

  let b_peer = cluster
    .new_remote_backend(NodeId(4), Duration::from_secs(2))
    .await;
  let mut tx_probe = b_peer.begin(None).await.unwrap();
  tx_probe
    .lock_keys(
      &[&k1, &k2, &k3],
      LockMode::Exclusive,
      LockWaitPolicy::NoWait,
      None,
    )
    .await
    .unwrap();
  tx_probe.rollback().await.unwrap();
  for n in &cluster.nodes {
    assert_eq!(n.store.active_lock_cnt(), 0);
    assert_eq!(n.store.active_waiter_cnt(), 0);
  }
}

#[hio::test]
async fn if198_backend_epoch_ignores_unrelated_topo_ver() {
  let cluster = RemoteCluster::start("if198").await;
  let router = ClusterRouter::new(NodeId(1), SHARD_CNT, cluster.topo.borrow().clone()).unwrap();
  let client = Rc::new(KvRpcClient::new(
    router,
    NodeLocalKv::default(),
    Duration::from_secs(2),
    1,
  ));
  let backend = NodeKvBackend::remote(RemoteKvStore::new(Rc::clone(&client)).unwrap());
  assert_eq!(backend.epoch(), Epoch(1));
  let ver_before = client.topo_ver();

  let mut next_topo = cluster.topo.borrow().clone();
  let d1 = next_topo
    .join_member(
      NodeId(9),
      1,
      single_endpoint_set(
        "127.0.0.1:9999".parse().unwrap(),
        NetClass::Private,
        PlaneMask::ALL,
      )
      .unwrap(),
      NodeRoleMask::DATA,
      DeadlineMs(100),
    )
    .unwrap();
  let d2 = next_topo
    .activate_member(NodeId(9), 1, NodeRoleMask::DATA, DeadlineMs(101))
    .unwrap();
  assert!(client.apply_delta(&d1).unwrap());
  assert!(client.apply_delta(&d2).unwrap());
  assert!(client.topo_ver() > ver_before);
  assert_eq!(
    backend.epoch(),
    Epoch(1),
    "unrelated topo_ver must not alter KvStore::epoch()"
  );

  let v = next_topo.ver();
  let d3 = next_topo
    .set_shard_override_at_ver(
      ShardId(0),
      OwnerOverride {
        owner: NodeId(3),
        epoch: Epoch(2),
        expire_ms: None,
        reason: OverrideReason::Failover,
      },
      v,
    )
    .unwrap();
  assert!(client.apply_delta(&d3).unwrap());
  assert_eq!(
    backend.epoch(),
    Epoch(2),
    "authoritative shard lease epoch advance must update KvStore::epoch()"
  );
}

#[cfg(feature = "role-cron")]
mod cron_lease;
