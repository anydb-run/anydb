//! Integration tests for KV wire versioning, versioned scans, pessimistic locks, and empty range deletes.

use std::{cell::Cell, collections::BTreeMap, fs, rc::Rc, time::Duration};

use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{OverrideReason, OwnerOverride, TopoView, single_endpoint_set};
use anydb_kv_rpc::{
  ClusterTxnCoord, ERR_INTERNAL, KV_WIRE_VERSION, KvRpcClient, KvRpcErr, KvRpcServer,
  KvTxnDeleteRangeReq, KvTxnLockReq, KvTxnUnlockPessReq, LOCK_MODE_EXCLUSIVE, LOCK_WAIT_NO_WAIT,
  M_TXN_DELETE_RANGE, SVC_KV, TxnCommitCtx, map_rpc_to_kv_err,
};
use anydb_mock_obj::MemObjStore;
use anydb_spi_cluster::NodeRoleMask;
use anydb_spi_kv::{KeyRange, KeyVersion, KvErr, ShardFence, WriteCond, WriteItem, WriteOp};
use anydb_spi_type::{DeadlineMs, Epoch, NetClass, NodeId, PlaneMask, ShardId};
use hio::{PlatDriver, current_net_core, spawn_local};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_rpc::{RpcClient, RpcErr};
use hlc_clock::HlcClock;

#[path = "support/dir.rs"]
mod dir_support;
#[path = "support/lsm.rs"]
mod lsm_support;
#[path = "support/net.rs"]
mod net_support;
mod support;

use dir_support::next_test_dir;
use lsm_support::TestLsmStore;
use net_support::loopback;
use support::MockWallClock;

#[hio::test]
async fn if107_wire_version_scan_versioned_locks_and_empty_range_delete() {
  let dir = next_test_dir("if107-rpc");
  let obj = MemObjStore::new();
  let now_cell = Rc::new(Cell::new(10_000_u64));
  let hlc = Rc::new(HlcClock::new(MockWallClock::new(10_000), 500).unwrap());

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
  for sid in 0..8_u64 {
    let owner = NodeId((sid % 2) + 1);
    let v = topo.ver();
    topo
      .set_shard_override_at_ver(
        ShardId(sid),
        OwnerOverride {
          owner,
          epoch: Epoch(1),
          expire_ms: None,
          reason: OverrideReason::Failover,
        },
        v,
      )
      .unwrap();
  }

  let store1 = TestLsmStore::new(&dir, "n1", obj.clone(), Rc::clone(&hlc));
  let store2 = TestLsmStore::new(&dir, "n2", obj.clone(), Rc::clone(&hlc));
  for sid in 0..8_u64 {
    if sid % 2 == 0 {
      store1.attach_shard(sid, Epoch(1)).await;
    } else {
      store2.attach_shard(sid, Epoch(1)).await;
    }
  }

  let ep2 = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 2)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let addr2 = ep2.local_addr().unwrap();
  let srv2 = KvRpcServer::new(ep2, store2.clone());
  let _t2 = spawn_local(async move {
    let _ = srv2.serve().await;
  });

  let cli_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 1)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let raw_c2 = RpcClient::new(cli_ep.connect(addr2).await.unwrap());

  // Wire version mismatch must fail cleanly without mutating server.
  let bad_req = KvTxnDeleteRangeReq {
    wire_ver: KV_WIRE_VERSION + 1,
    shard_id: 1,
    epoch: Some(1),
    start: b"a".to_vec(),
    end: b"z".to_vec(),
    check_only: true,
  };
  let bad_res: Result<anydb_kv_rpc::KvTxnDeleteRangeResp, _> = raw_c2
    .unary(SVC_KV, M_TXN_DELETE_RANGE, &bad_req, None)
    .await;
  assert!(matches!(
    bad_res,
    Err(RpcErr::Status {
      code: ERR_INTERNAL,
      ref msg
    }) if msg.contains("unsupported kv wire version")
  ));

  let client: Rc<KvRpcClient<PlatDriver, _>> = Rc::new(KvRpcClient::new(
    ClusterRouter::new(NodeId(1), 8, topo.clone()).unwrap(),
    store1.clone(),
    Duration::from_secs(2),
    2,
  ));
  client.add_peer(NodeId(2), raw_c2);
  let coord = ClusterTxnCoord::new(Rc::clone(&client), Rc::clone(&hlc), Rc::clone(&now_cell));

  // Seed multi-shard logical rows, tombstone one, overwrite one, verify get_versioned_at and txn scan.
  let mut all_fences = Vec::new();
  for sid in 0..8_u64 {
    all_fences.push(ShardFence::new(
      ShardId(sid),
      NodeId((sid % 2) + 1),
      Epoch(1),
    ));
  }
  let c1 = coord
    .commit_items(TxnCommitCtx {
      txn_id: coord.alloc_txn_id(),
      start_ts: hlc.now().unwrap(),
      lock_ts_map: BTreeMap::new(),
      fence_li: all_fences.clone(),
      item_li: vec![
        WriteItem {
          key: b"k:1".to_vec(),
          op: WriteOp::Put(b"v1".to_vec()),
          cond: WriteCond::None,
        },
        WriteItem {
          key: b"k:2".to_vec(),
          op: WriteOp::Put(b"v2".to_vec()),
          cond: WriteCond::None,
        },
        WriteItem {
          key: b"k:3".to_vec(),
          op: WriteOp::Put(b"v3".to_vec()),
          cond: WriteCond::None,
        },
      ],
      txn_source: 0,
      deadline: None,
    })
    .await
    .unwrap();
  let snap1 = hlc.now().unwrap();
  coord
    .commit_items(TxnCommitCtx {
      txn_id: coord.alloc_txn_id(),
      start_ts: snap1,
      lock_ts_map: BTreeMap::new(),
      fence_li: all_fences.clone(),
      item_li: vec![
        WriteItem {
          key: b"k:2".to_vec(),
          op: WriteOp::Delete,
          cond: WriteCond::None,
        },
        WriteItem {
          key: b"k:3".to_vec(),
          op: WriteOp::Put(b"v3-new".to_vec()),
          cond: WriteCond::None,
        },
      ],
      txn_source: 0,
      deadline: None,
    })
    .await
    .unwrap();

  let vv = coord
    .get_versioned_at(b"k:1", hlc.now().unwrap(), None)
    .await
    .unwrap()
    .unwrap();
  assert_eq!(vv.val, b"v1");
  assert_eq!(vv.version, KeyVersion::from_hlc(c1.commit_ts));
  assert!(
    coord
      .get_versioned_at(b"k:2", hlc.now().unwrap(), None)
      .await
      .unwrap()
      .is_none()
  );

  // Historical snapshot scan at snap1 still sees k:2 and v3; latest sees k:1 and v3-new.
  let (hist, hist_more) = coord
    .scan_page(&KeyRange::forward(b"k:", b"k:~", 10), snap1, None)
    .await
    .unwrap();
  assert!(!hist_more);
  assert_eq!(hist.len(), 3);
  assert_eq!(hist[1].val, b"v2");
  assert_eq!(hist[2].val, b"v3");

  let (page1, more1) = coord
    .scan_page(
      &KeyRange::reverse(b"k:", b"k:~", 1),
      hlc.now().unwrap(),
      None,
    )
    .await
    .unwrap();
  assert!(more1);
  assert_eq!(page1.len(), 1);
  assert_eq!(page1[0].key, b"k:3");
  assert_eq!(page1[0].val, b"v3-new");

  // Pessimistic lock NoWait vs Block + unlock wake on ShardId(1) owned by NodeId(2).
  let k_remote = b"pess-remote-k".to_vec();
  let t_rem = client.route_key(&k_remote, now_cell.get()).unwrap();
  let budget = client.call_budget(None).unwrap();
  let lock_req = |txn_id: u64| KvTxnLockReq {
    wire_ver: KV_WIRE_VERSION,
    shard_id: t_rem.shard.0,
    epoch: t_rem.shard_epoch.map(|e| e.0),
    txn_id,
    key_li: vec![k_remote.clone()],
    primary_key: k_remote.clone(),
    mode: LOCK_MODE_EXCLUSIVE,
    wait: LOCK_WAIT_NO_WAIT,
    lease_ttl_ms: 5_000,
  };
  let lock_resp = client
    .txn_lock_with_budget(&k_remote, lock_req(111), now_cell.get(), budget)
    .await
    .unwrap();
  assert!(lock_resp.lock_ms > 0);
  assert_eq!(
    map_rpc_to_kv_err(
      client
        .txn_lock_with_budget(&k_remote, lock_req(222), now_cell.get(), budget)
        .await
        .unwrap_err(),
      Epoch::new(1),
    ),
    KvErr::KeyLocked
  );
  let unlock_req = |txn_id: u64| KvTxnUnlockPessReq {
    wire_ver: KV_WIRE_VERSION,
    shard_id: t_rem.shard.0,
    epoch: t_rem.shard_epoch.map(|e| e.0),
    txn_id,
    key_li: vec![k_remote.clone()],
  };
  client
    .txn_unlock_pess_with_budget(&k_remote, unlock_req(111), now_cell.get(), budget)
    .await
    .unwrap();
  client
    .txn_lock_with_budget(&k_remote, lock_req(222), now_cell.get(), budget)
    .await
    .unwrap();
  client
    .txn_unlock_pess_with_budget(&k_remote, unlock_req(222), now_cell.get(), budget)
    .await
    .unwrap();
  assert_eq!(store1.locks.borrow().len(), 0);
  assert_eq!(store2.locks.borrow().len(), 0);

  // Empty-range delete_range still checks shard epoch fence!
  let err_stale = client
    .txn_delete_range_fenced(
      NodeId(2),
      ShardId(1),
      Epoch(0),
      KvTxnDeleteRangeReq {
        wire_ver: KV_WIRE_VERSION,
        shard_id: 1,
        epoch: Some(0),
        start: b"empty-a".to_vec(),
        end: b"empty-z".to_vec(),
        check_only: true,
      },
      budget,
    )
    .await
    .unwrap_err();
  assert_eq!(
    err_stale,
    KvRpcErr::StaleEpoch {
      shard: ShardId(1),
      expected: Epoch(1),
      hint_owner: None,
    }
  );

  let _ = fs::remove_dir_all(&dir);
}
