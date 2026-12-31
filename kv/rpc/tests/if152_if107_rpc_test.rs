use core::cell::Cell;
use std::{collections::BTreeMap, fs, rc::Rc, time::Duration};

use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{OverrideReason, OwnerOverride, TopoView, single_endpoint_set};
use anydb_kv_rpc::{
  ClusterTxnCoord, KV_WIRE_VERSION, KvLocalStore, KvRpcClient, KvRpcErr, KvRpcServer, KvTxnLockReq,
  KvTxnUnlockPessReq, LOCK_MODE_EXCLUSIVE, LOCK_WAIT_NO_WAIT, ShardKvStore, TxnCommitCtx,
};
use anydb_kv_shard::ShardLeaseClient;
use anydb_mock_cluster::MemConsensusCluster;
use anydb_mock_obj::MemObjStore;
use anydb_spi_cluster::{LeaseSpi, NodeRoleMask};
use anydb_spi_kv::{KeyRange, ShardFence, WriteCond, WriteItem, WriteOp};
use anydb_spi_type::{DeadlineMs, Epoch, NetClass, NodeId, PlaneMask, ShardId};
use hio::{JoinHandle, PlatDriver, current_net_core, spawn_local};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_rpc::RpcClient;
use hlc_clock::HlcClock;

#[path = "support/cluster.rs"]
mod cluster_support;
#[path = "support/crash.rs"]
mod crash_support;
#[path = "support/dir.rs"]
mod dir_support;
#[path = "support/net.rs"]
mod net_support;
#[path = "support/roster.rs"]
mod roster_support;
#[path = "support/shard.rs"]
mod shard_support;

use cluster_support::{AutoPumpDriver, SharedWallClock};
use crash_support::{CrashGate, CrashPlan, CrashStore, commit_until_crash};
use dir_support::next_test_dir;
use net_support::loopback;
use roster_support::install_test_roster;
use shard_support::make_shard_mgr;

#[hio::test]
async fn if152_server_txn_unlock_pess_rejects_not_held_and_stale_epoch() {
  let dir = next_test_dir("if152-srv");
  let obj = MemObjStore::new();
  let wall_ms = Rc::new(Cell::new(10_000_u64));
  let hlc = Rc::new(HlcClock::new(SharedWallClock(Rc::clone(&wall_ms)), 500).unwrap());
  let cluster = MemConsensusCluster::new(&[NodeId(1), NodeId(2)]);
  let mgr1 = make_shard_mgr(&dir, 1, obj.clone(), Rc::clone(&wall_ms)).await;
  let mgr2 = make_shard_mgr(&dir, 2, obj, Rc::clone(&wall_ms)).await;
  let mut lc1 = ShardLeaseClient::new(
    Rc::clone(&mgr1),
    AutoPumpDriver {
      cluster: cluster.clone(),
      inner: cluster.driver(NodeId(1)).unwrap(),
    },
  );
  let mut lc2 = ShardLeaseClient::new(
    Rc::clone(&mgr2),
    AutoPumpDriver {
      cluster: cluster.clone(),
      inner: cluster.driver(NodeId(2)).unwrap(),
    },
  );
  let g1 = lc1.acquire(ShardId(0)).await.unwrap();
  install_test_roster(&mgr1, ShardId(0), g1.epoch, &[1]).await;
  let store1 = ShardKvStore::with_clock(Rc::clone(&mgr1), Rc::clone(&hlc), Rc::clone(&wall_ms));
  let store2 = ShardKvStore::with_clock(Rc::clone(&mgr2), Rc::clone(&hlc), Rc::clone(&wall_ms));

  store1
    .txn_lock(
      ShardId(0),
      Some(g1.epoch),
      KvTxnLockReq {
        wire_ver: KV_WIRE_VERSION,
        shard_id: 0,
        epoch: Some(g1.epoch.0),
        txn_id: 55,
        key_li: vec![b"k".to_vec()],
        primary_key: b"k".to_vec(),
        mode: LOCK_MODE_EXCLUSIVE,
        wait: LOCK_WAIT_NO_WAIT,
        lease_ttl_ms: 5_000,
      },
      None,
    )
    .await
    .unwrap();

  assert_eq!(
    store2
      .txn_unlock_pess(
        ShardId(0),
        Some(g1.epoch),
        KvTxnUnlockPessReq {
          wire_ver: KV_WIRE_VERSION,
          shard_id: 0,
          epoch: Some(g1.epoch.0),
          txn_id: 55,
          key_li: vec![b"k".to_vec()],
        },
      )
      .await,
    Err(KvRpcErr::NotHeld(ShardId(0)))
  );

  assert!(matches!(
    store1
      .txn_unlock_pess(
        ShardId(0),
        Some(Epoch(0)),
        KvTxnUnlockPessReq {
          wire_ver: KV_WIRE_VERSION,
          shard_id: 0,
          epoch: Some(0),
          txn_id: 55,
          key_li: vec![b"k".to_vec()],
        },
      )
      .await,
    Err(KvRpcErr::StaleEpoch { shard: ShardId(0), expected, .. }) if expected == g1.epoch
  ));
  assert_eq!(store1.active_lock_cnt(), 1);

  store1
    .txn_unlock_pess(
      ShardId(0),
      Some(g1.epoch),
      KvTxnUnlockPessReq {
        wire_ver: KV_WIRE_VERSION,
        shard_id: 0,
        epoch: Some(g1.epoch.0),
        txn_id: 55,
        key_li: vec![b"k".to_vec()],
      },
    )
    .await
    .unwrap();
  assert_eq!(store1.active_lock_cnt(), 0);

  lc1.revoke(g1).await.unwrap();
  let g2 = lc2.acquire(ShardId(0)).await.unwrap();
  assert!(g2.epoch > g1.epoch);
  install_test_roster(&mgr2, ShardId(0), g2.epoch, &[1]).await;
  assert_eq!(
    store1
      .txn_unlock_pess(
        ShardId(0),
        Some(g1.epoch),
        KvTxnUnlockPessReq {
          wire_ver: KV_WIRE_VERSION,
          shard_id: 0,
          epoch: Some(g1.epoch.0),
          txn_id: 55,
          key_li: vec![b"k".to_vec()],
        },
      )
      .await,
    Err(KvRpcErr::NotHeld(ShardId(0)))
  );
  assert!(matches!(
    store2
      .txn_unlock_pess(
        ShardId(0),
        Some(g1.epoch),
        KvTxnUnlockPessReq {
          wire_ver: KV_WIRE_VERSION,
          shard_id: 0,
          epoch: Some(g1.epoch.0),
          txn_id: 55,
          key_li: vec![b"k".to_vec()],
        },
      )
      .await,
    Err(KvRpcErr::StaleEpoch { shard: ShardId(0), expected, .. }) if expected == g2.epoch
  ));

  let _ = fs::remove_dir_all(&dir);
}

#[hio::test]
async fn if107_nested_prefix_scan_targets_and_active_intent_backoff() {
  let dir = next_test_dir("if107-prefix");
  let obj = MemObjStore::new();
  let wall_ms = Rc::new(Cell::new(10_000_u64));
  let hlc = Rc::new(HlcClock::new(SharedWallClock(Rc::clone(&wall_ms)), 500).unwrap());

  let mut topo = TopoView::default();
  for id in [NodeId(1), NodeId(2)] {
    topo
      .join_member(
        id,
        1,
        single_endpoint_set(loopback(), NetClass::Private, PlaneMask::ALL).unwrap(),
        NodeRoleMask::DATA,
        DeadlineMs(id.0),
      )
      .unwrap();
    topo
      .activate_member(id, 1, NodeRoleMask::DATA, DeadlineMs(id.0 + 10))
      .unwrap();
  }
  let cluster = MemConsensusCluster::new(&[NodeId(1), NodeId(2)]);
  let crash_gate = CrashGate::new();
  let mut grant_epochs: BTreeMap<ShardId, Epoch> = BTreeMap::new();
  let mut stores = Vec::new();
  let mut addrs = Vec::new();
  let mut tasks: Vec<JoinHandle<()>> = Vec::new();
  for idx in 0..2_usize {
    let id = NodeId((idx + 1) as u64);
    let mgr = make_shard_mgr(&dir, id.0, obj.clone(), Rc::clone(&wall_ms)).await;
    let mut lc = ShardLeaseClient::new(
      Rc::clone(&mgr),
      AutoPumpDriver {
        cluster: cluster.clone(),
        inner: cluster.driver(id).unwrap(),
      },
    );
    for sid in 0..4_u64 {
      if (sid % 2) as usize == idx {
        let g = lc.acquire(ShardId(sid)).await.unwrap();
        install_test_roster(&mgr, ShardId(sid), g.epoch, &[1]).await;
        grant_epochs.insert(ShardId(sid), g.epoch);
        if sid >= 2 {
          let v = topo.ver();
          topo
            .set_shard_override_at_ver(
              ShardId(sid),
              OwnerOverride {
                owner: g.owner,
                epoch: g.epoch,
                expire_ms: None,
                reason: OverrideReason::Failover,
              },
              v,
            )
            .unwrap();
        }
      }
    }
    let raw_store = ShardKvStore::with_clock(Rc::clone(&mgr), Rc::clone(&hlc), Rc::clone(&wall_ms));
    let store = CrashStore::new(raw_store, crash_gate.clone());
    let ep = PlainEndpoint::bind(
      current_net_core(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, id.0 as u8)).with_mode(PlainMode::Crc32c),
    )
    .unwrap();
    let addr = ep.local_addr().unwrap();
    let srv = KvRpcServer::new(ep, store.clone());
    tasks.push(spawn_local(async move {
      let _ = srv.serve().await;
    }));
    stores.push(store);
    addrs.push(addr);
  }

  let ep0 = grant_epochs[&ShardId(0)];
  let ep1 = grant_epochs[&ShardId(1)];
  let v = topo.ver();
  topo
    .set_prefix_override_at_ver(
      b"p".to_vec(),
      ShardId(0),
      OwnerOverride {
        owner: NodeId(1),
        epoch: ep0,
        expire_ms: None,
        reason: OverrideReason::HotSplit,
      },
      v,
    )
    .unwrap();
  let v = topo.ver();
  topo
    .set_prefix_override_at_ver(
      b"pm".to_vec(),
      ShardId(1),
      OwnerOverride {
        owner: NodeId(2),
        epoch: ep1,
        expire_ms: Some(DeadlineMs(20_000)),
        reason: OverrideReason::HotSplit,
      },
      v,
    )
    .unwrap();

  let cli_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 9)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let client: Rc<KvRpcClient<PlatDriver, _>> = Rc::new(KvRpcClient::new(
    ClusterRouter::new(NodeId(1), 4, topo.clone()).unwrap(),
    stores[0].clone(),
    Duration::from_secs(2),
    2,
  ));
  client.add_peer(
    NodeId(2),
    RpcClient::new(cli_ep.connect(addrs[1]).await.unwrap()),
  );
  let coord = ClusterTxnCoord::new(Rc::clone(&client), Rc::clone(&hlc), Rc::clone(&wall_ms));

  let tgts_right = client.scan_targets(b"pa", b"pm", 10_000).unwrap();
  assert_eq!(tgts_right.len(), 1);
  assert_eq!(tgts_right[0].shard, ShardId(0));

  let tgts_split = client.scan_targets(b"pa", b"pz", 10_000).unwrap();
  assert!(tgts_split.iter().any(|t| t.shard == ShardId(0)));
  assert!(tgts_split.iter().any(|t| t.shard == ShardId(1)));

  let tgts_exp = client.scan_targets(b"pa", b"pz", 20_000).unwrap();
  assert_eq!(tgts_exp.len(), 1);
  assert_eq!(tgts_exp[0].shard, ShardId(0));

  let f0 = ShardFence::new(ShardId(0), NodeId(1), ep0);
  let f1 = ShardFence::new(ShardId(1), NodeId(2), ep1);
  coord
    .commit_items(TxnCommitCtx {
      txn_id: coord.alloc_txn_id(),
      start_ts: hlc.now().unwrap(),
      lock_ts_map: BTreeMap::new(),
      fence_li: vec![f0, f1],
      item_li: vec![
        WriteItem {
          key: b"pa1".to_vec(),
          op: WriteOp::Put(b"va".to_vec()),
          cond: WriteCond::None,
        },
        WriteItem {
          key: b"pm1".to_vec(),
          op: WriteOp::Put(b"vm".to_vec()),
          cond: WriteCond::None,
        },
        WriteItem {
          key: b"pz1".to_vec(),
          op: WriteOp::Put(b"vz".to_vec()),
          cond: WriteCond::None,
        },
      ],
      txn_source: 0,
      deadline: None,
    })
    .await
    .unwrap();

  let r_ts = hlc.now().unwrap();
  for reverse in [false, true] {
    for limit in [1_usize, 2_usize] {
      let mut out = Vec::new();
      let mut cursor = b"pa".to_vec();
      let mut end = b"pz".to_vec();
      loop {
        let range = if reverse {
          KeyRange::reverse(cursor.as_slice(), end.as_slice(), limit)
        } else {
          KeyRange::forward(cursor.as_slice(), end.as_slice(), limit)
        };
        let (page, has_more) = coord.scan_page(&range, r_ts, None).await.unwrap();
        let last = page.last().map(|p| p.key.clone());
        out.extend(page);
        if !has_more {
          break;
        }
        let k = last.unwrap();
        if reverse {
          end = k;
        } else {
          cursor = k;
          cursor.push(0);
        }
      }
      let keys: Vec<Vec<u8>> = out.into_iter().map(|p| p.key).collect();
      if reverse {
        assert_eq!(keys, vec![b"pm1".to_vec(), b"pa1".to_vec()]);
      } else {
        assert_eq!(keys, vec![b"pa1".to_vec(), b"pm1".to_vec()]);
      }
    }
  }

  // Active uncommitted 2PC intent within TTL returns KeyLocked after bounded backoff.
  let err_locked = commit_until_crash(
    &coord,
    TxnCommitCtx {
      txn_id: coord.alloc_txn_id(),
      start_ts: hlc.now().unwrap(),
      lock_ts_map: BTreeMap::new(),
      fence_li: vec![f0, f1],
      item_li: vec![
        WriteItem {
          key: b"pa1".to_vec(),
          op: WriteOp::Put(b"va2".to_vec()),
          cond: WriteCond::None,
        },
        WriteItem {
          key: b"pm1".to_vec(),
          op: WriteOp::Put(b"vm2".to_vec()),
          cond: WriteCond::None,
        },
      ],
      txn_source: 0,
      deadline: None,
    },
    &crash_gate,
    CrashPlan {
      allow_commits: 0,
      post_commit_park: false,
    },
  )
  .await;
  assert!(matches!(err_locked, KvRpcErr::Internal(_)));
  let scan_res = coord
    .scan_page(
      &KeyRange::forward(b"pa", b"pz", 10),
      hlc.now().unwrap(),
      None,
    )
    .await;
  assert_eq!(scan_res.unwrap_err(), KvRpcErr::KeyLocked);

  for t in tasks {
    t.abort();
  }
  let _ = fs::remove_dir_all(&dir);
}

#[hio::test]
async fn t03_remote_txn_scan_bounded_pagination_and_early_stop() {
  let dir = next_test_dir("t03-remote");
  let obj = MemObjStore::new();
  let wall_ms = Rc::new(Cell::new(20_000_u64));
  let hlc = Rc::new(HlcClock::new(SharedWallClock(Rc::clone(&wall_ms)), 500).unwrap());

  let mut topo = TopoView::default();
  for id in [NodeId(1), NodeId(2)] {
    topo
      .join_member(
        id,
        1,
        single_endpoint_set(loopback(), NetClass::Private, PlaneMask::ALL).unwrap(),
        NodeRoleMask::DATA,
        DeadlineMs(id.0),
      )
      .unwrap();
    topo
      .activate_member(id, 1, NodeRoleMask::DATA, DeadlineMs(id.0 + 10))
      .unwrap();
  }
  let cluster = MemConsensusCluster::new(&[NodeId(1), NodeId(2)]);
  let mut grant_li = Vec::new();
  let mut stores = Vec::new();
  let mut addrs = Vec::new();
  let mut tasks: Vec<JoinHandle<()>> = Vec::new();
  for idx in 0..2_usize {
    let id = NodeId((idx + 1) as u64);
    let mgr = make_shard_mgr(&dir, id.0, obj.clone(), Rc::clone(&wall_ms)).await;
    let mut lc = ShardLeaseClient::new(
      Rc::clone(&mgr),
      AutoPumpDriver {
        cluster: cluster.clone(),
        inner: cluster.driver(id).unwrap(),
      },
    );
    for sid in 0..4_u64 {
      if (sid % 2) as usize == idx {
        let g = lc.acquire(ShardId(sid)).await.unwrap();
        install_test_roster(&mgr, ShardId(sid), g.epoch, &[1]).await;
        let v = topo.ver();
        topo
          .set_shard_override_at_ver(
            ShardId(sid),
            OwnerOverride {
              owner: g.owner,
              epoch: g.epoch,
              expire_ms: None,
              reason: OverrideReason::Failover,
            },
            v,
          )
          .unwrap();
        grant_li.push(ShardFence::new(ShardId(sid), g.owner, g.epoch));
      }
    }
    let store = ShardKvStore::with_clock(Rc::clone(&mgr), Rc::clone(&hlc), Rc::clone(&wall_ms));
    let ep = PlainEndpoint::bind(
      current_net_core(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, id.0 as u8)).with_mode(PlainMode::Crc32c),
    )
    .unwrap();
    let addr = ep.local_addr().unwrap();
    let srv = KvRpcServer::new(ep, store.clone());
    tasks.push(spawn_local(async move {
      let _ = srv.serve().await;
    }));
    stores.push(store);
    addrs.push(addr);
  }

  let cli_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 9)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let client: Rc<KvRpcClient<PlatDriver, _>> = Rc::new(KvRpcClient::new(
    ClusterRouter::new(NodeId(1), 4, topo).unwrap(),
    stores[0].clone(),
    Duration::from_secs(2),
    2,
  ));
  client.add_peer(
    NodeId(2),
    RpcClient::new(cli_ep.connect(addrs[1]).await.unwrap()),
  );
  let coord = ClusterTxnCoord::new(Rc::clone(&client), Rc::clone(&hlc), Rc::clone(&wall_ms));

  let mut oracle = BTreeMap::new();
  let mut items1 = Vec::new();
  for i in 0..200_u32 {
    let k = format!("r03:{i:04}").into_bytes();
    let v = format!("v1-{i:04}").into_bytes();
    oracle.insert(k.clone(), v.clone());
    items1.push(WriteItem {
      key: k,
      op: WriteOp::Put(v),
      cond: WriteCond::None,
    });
  }
  coord
    .commit_items(TxnCommitCtx {
      txn_id: coord.alloc_txn_id(),
      start_ts: hlc.now().unwrap(),
      lock_ts_map: BTreeMap::new(),
      fence_li: grant_li.clone(),
      item_li: items1,
      txn_source: 0,
      deadline: None,
    })
    .await
    .unwrap();

  let mut items2 = Vec::new();
  for i in (0..200_u32).step_by(3) {
    let k = format!("r03:{i:04}").into_bytes();
    if i % 6 == 0 {
      oracle.remove(&k);
      items2.push(WriteItem {
        key: k,
        op: WriteOp::Delete,
        cond: WriteCond::None,
      });
    } else {
      let v = format!("v2-{i:04}").into_bytes();
      oracle.insert(k.clone(), v.clone());
      items2.push(WriteItem {
        key: k,
        op: WriteOp::Put(v),
        cond: WriteCond::None,
      });
    }
  }
  coord
    .commit_items(TxnCommitCtx {
      txn_id: coord.alloc_txn_id(),
      start_ts: hlc.now().unwrap(),
      lock_ts_map: BTreeMap::new(),
      fence_li: grant_li,
      item_li: items2,
      txn_source: 0,
      deadline: None,
    })
    .await
    .unwrap();

  type KvEntry = (Vec<u8>, Vec<u8>);
  let r_ts = hlc.now().unwrap();
  for reverse in [false, true] {
    for limit in [0_usize, 1, 10] {
      let range = if reverse {
        KeyRange::reverse(b"r03:", b"r03:~", limit)
      } else {
        KeyRange::forward(b"r03:", b"r03:~", limit)
      };
      let (page, has_more) = coord.scan_page(&range, r_ts, None).await.unwrap();
      let want: Vec<KvEntry> = if reverse {
        oracle
          .iter()
          .rev()
          .take(limit)
          .map(|(k, v)| (k.clone(), v.clone()))
          .collect()
      } else {
        oracle
          .iter()
          .take(limit)
          .map(|(k, v)| (k.clone(), v.clone()))
          .collect()
      };
      let got: Vec<KvEntry> = page.into_iter().map(|p| (p.key, p.val)).collect();
      assert_eq!(
        got, want,
        "remote scan mismatch reverse={reverse} limit={limit}"
      );
      assert_eq!(has_more, limit > 0 && oracle.len() > limit);
    }
  }

  for t in tasks {
    t.abort();
  }
  let _ = fs::remove_dir_all(&dir);
}
