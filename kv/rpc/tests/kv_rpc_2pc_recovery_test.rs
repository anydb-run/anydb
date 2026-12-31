//! Integration tests for fenced 2PC snapshot isolation and primary-commit failover recovery.

use std::{cell::Cell, collections::BTreeMap, fs, rc::Rc, time::Duration};

use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{OverrideReason, OwnerOverride, TopoView, single_endpoint_set};
use anydb_kv_rpc::{
  ClusterTxnCoord, KvLocalStore, KvRpcClient, KvRpcErr, KvRpcHandler, KvRpcServer, KvTxnCommitReq,
  M_TXN_COMMIT, M_TXN_STATUS, SVC_KV, TxnCommitCtx, map_rpc_to_kv_err,
};
use anydb_kv_txn::scan_intents_in_range;
use anydb_mock_obj::MemObjStore;
use anydb_spi_cluster::NodeRoleMask;
use anydb_spi_kv::{KeyVersion, KvErr, ShardFence, WriteCond, WriteItem, WriteOp};
use anydb_spi_type::{DeadlineMs, Epoch, NetClass, NodeId, PlaneMask, ShardId};
use hio::{PlatDriver, current_net_core, spawn_local};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode, PlainStream};
use hio_rpc::{
  CallCtx, ERR_DEADLINE_EXCEEDED, RpcClient, RpcFrame, RpcHandler, RpcResult, RpcServer,
  decode_msg, send_err,
};
use hlc_clock::{HlcClock, HlcTs};

#[path = "support/crash.rs"]
mod crash_support;
#[path = "support/dir.rs"]
mod dir_support;
#[path = "support/lsm.rs"]
mod lsm_support;
#[path = "support/net.rs"]
mod net_support;
mod support;

use crash_support::{CrashGate, CrashPlan, CrashStore, commit_until_crash};
use dir_support::next_test_dir;
use lsm_support::TestLsmStore;
use net_support::loopback;
use support::MockWallClock;

#[derive(Clone)]
struct PrimaryCommitFaultHandler {
  inner: KvRpcHandler<CrashStore<TestLsmStore>>,
  store: CrashStore<TestLsmStore>,
  // 0 = normal, 1 = drop before commit, 2 = commit durably then return ambiguous err
  fault_mode: Rc<Cell<u8>>,
}

impl RpcHandler<PlatDriver> for PrimaryCommitFaultHandler {
  async fn handle(
    &self,
    ctx: CallCtx,
    first: RpcFrame,
    mut stream: PlainStream<PlatDriver>,
  ) -> RpcResult<()> {
    if first.service_id == SVC_KV && first.method_id == M_TXN_STATUS && self.fault_mode.get() == 4 {
      self.fault_mode.set(5);
      return send_err(
        &mut stream,
        SVC_KV,
        M_TXN_STATUS,
        ERR_DEADLINE_EXCEEDED,
        "status unavailable",
      )
      .await;
    }
    if first.service_id == SVC_KV && first.method_id == M_TXN_COMMIT {
      let mode = self.fault_mode.replace(0);
      if mode == 1 {
        return send_err(
          &mut stream,
          SVC_KV,
          M_TXN_COMMIT,
          ERR_DEADLINE_EXCEEDED,
          "injected pre-commit drop",
        )
        .await;
      }
      if mode == 2 || mode == 3 {
        if mode == 3 {
          self.fault_mode.set(4);
        }
        let req: KvTxnCommitReq = decode_msg(&first.payload)?;
        self
          .store
          .txn_commit(ShardId(req.shard_id), req.epoch.map(Epoch), req)
          .await
          .unwrap();
        return send_err(
          &mut stream,
          SVC_KV,
          M_TXN_COMMIT,
          ERR_DEADLINE_EXCEEDED,
          "injected post-commit ack drop",
        )
        .await;
      }
    }
    self.inner.handle(ctx, first, stream).await
  }
}

async fn drain_shard(store: &TestLsmStore, shard_id: u64) {
  let removed = store.shards.borrow_mut().remove(&shard_id);
  if let Some((_, eng)) = removed {
    let _ = eng.flush_wal().await;
    let _ = eng.flush().await;
  }
}

async fn total_intents(store: &TestLsmStore) -> usize {
  let engines: Vec<_> = store
    .shards
    .borrow()
    .values()
    .map(|(_, eng)| eng.clone())
    .collect();
  let mut cnt = 0_usize;
  for eng in engines {
    cnt += scan_intents_in_range(&eng, b"", b"").await.unwrap().len();
  }
  cnt
}

#[hio::test]
async fn if17_fenced_commit_snapshot_isolation_and_cond_merge() {
  assert_eq!(
    WriteCond::None.merge(WriteCond::IfAbsent).unwrap(),
    WriteCond::IfAbsent
  );
  assert_eq!(
    WriteCond::IfAbsent.merge(WriteCond::None).unwrap(),
    WriteCond::IfAbsent
  );
  assert_eq!(
    WriteCond::IfPresent.merge(WriteCond::IfPresent).unwrap(),
    WriteCond::IfPresent
  );
  assert_eq!(
    WriteCond::IfAbsent.merge(WriteCond::IfPresent).unwrap_err(),
    KvErr::Conflict
  );
  assert_eq!(
    WriteCond::IfVersion(KeyVersion::new(HlcTs::new(10, 0)))
      .merge(WriteCond::IfVersion(KeyVersion::new(HlcTs::new(11, 0))))
      .unwrap_err(),
    KvErr::Conflict
  );

  let dir = next_test_dir("if17-fenced");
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
  let client: Rc<KvRpcClient<PlatDriver, _>> = Rc::new(KvRpcClient::new(
    ClusterRouter::new(NodeId(1), 8, topo.clone()).unwrap(),
    store1.clone(),
    Duration::from_secs(2),
    2,
  ));
  client.add_peer(
    NodeId(2),
    RpcClient::new(cli_ep.connect(addr2).await.unwrap()),
  );
  let coord = ClusterTxnCoord::new(Rc::clone(&client), Rc::clone(&hlc), Rc::clone(&now_cell));

  // Find a key on NodeId(1) and a key on NodeId(2).
  let mut k1 = Vec::new();
  let mut k2 = Vec::new();
  for i in 0..200_u32 {
    let k = format!("fenced-key-{i}").into_bytes();
    let rt = client.route_key(&k, now_cell.get()).unwrap();
    if rt.owner == NodeId(1) && k1.is_empty() {
      k1 = k;
    } else if rt.owner == NodeId(2) && k2.is_empty() {
      k2 = k;
    }
    if !k1.is_empty() && !k2.is_empty() {
      break;
    }
  }
  assert!(!k1.is_empty() && !k2.is_empty());
  let t1 = client.route_key(&k1, now_cell.get()).unwrap();
  let t2 = client.route_key(&k2, now_cell.get()).unwrap();
  let f1 = ShardFence::new(t1.shard, t1.owner, t1.shard_epoch.unwrap());
  let f2 = ShardFence::new(t2.shard, t2.owner, t2.shard_epoch.unwrap());

  // 1. Empty, missing, wrong-owner, stale-epoch, and future-epoch fences all reject with zero visible writes.
  let item_pair = vec![
    WriteItem {
      key: k1.clone(),
      op: WriteOp::Put(b"v1".to_vec()),
      cond: WriteCond::None,
    },
    WriteItem {
      key: k2.clone(),
      op: WriteOp::Put(b"v2".to_vec()),
      cond: WriteCond::None,
    },
  ];
  let mk_ctx = |fences: Vec<ShardFence>, start_ts| TxnCommitCtx {
    txn_id: coord.alloc_txn_id(),
    start_ts,
    lock_ts_map: BTreeMap::new(),
    fence_li: fences,
    item_li: item_pair.clone(),
    txn_source: 0,
    deadline: None,
  };

  assert_eq!(
    map_rpc_to_kv_err(
      coord
        .commit_items(mk_ctx(vec![], hlc.now().unwrap()))
        .await
        .unwrap_err(),
      Epoch::new(0)
    ),
    KvErr::StaleEpoch {
      expected: Epoch::new(0),
      actual: Epoch::new(0),
    }
  );
  assert!(matches!(
    coord
      .commit_items(mk_ctx(vec![f1], hlc.now().unwrap()))
      .await
      .unwrap_err(),
    KvRpcErr::StaleEpoch { .. }
  ));
  assert_eq!(
    coord
      .commit_items(mk_ctx(
        vec![f1, ShardFence::new(f2.shard, NodeId(1), Epoch(1))],
        hlc.now().unwrap()
      ))
      .await
      .unwrap_err(),
    KvRpcErr::NotOwner {
      expected: NodeId(2),
      actual: NodeId(1),
    }
  );
  assert_eq!(
    map_rpc_to_kv_err(
      coord
        .commit_items(mk_ctx(
          vec![f1, ShardFence::new(f2.shard, f2.owner, Epoch(0))],
          hlc.now().unwrap()
        ))
        .await
        .unwrap_err(),
      Epoch::new(0),
    ),
    KvErr::StaleEpoch {
      expected: Epoch::new(1),
      actual: Epoch::new(0),
    }
  );
  assert_eq!(
    map_rpc_to_kv_err(
      coord
        .commit_items(mk_ctx(
          vec![f1, ShardFence::new(f2.shard, f2.owner, Epoch(2))],
          hlc.now().unwrap()
        ))
        .await
        .unwrap_err(),
      Epoch::new(2),
    ),
    KvErr::StaleEpoch {
      expected: Epoch::new(1),
      actual: Epoch::new(2),
    }
  );
  assert_eq!(client.get(&k1, now_cell.get()).await.unwrap(), None);
  assert_eq!(client.get(&k2, now_cell.get()).await.unwrap(), None);

  // 2. Snapshot isolation A(start=10) -> B(commit=20) -> A(commit with start_ts=10) -> Conflict!
  let start_a = hlc.now().unwrap();
  let start_b = hlc.now().unwrap();
  coord
    .commit_items(TxnCommitCtx {
      txn_id: coord.alloc_txn_id(),
      start_ts: start_b,
      lock_ts_map: BTreeMap::new(),
      fence_li: vec![f2],
      item_li: vec![WriteItem {
        key: k2.clone(),
        op: WriteOp::Put(b"b20".to_vec()),
        cond: WriteCond::None,
      }],
      txn_source: 0,
      deadline: None,
    })
    .await
    .unwrap();
  assert_eq!(
    coord
      .commit_items(TxnCommitCtx {
        txn_id: coord.alloc_txn_id(),
        start_ts: start_a,
        lock_ts_map: BTreeMap::new(),
        fence_li: vec![f1, f2],
        item_li: vec![
          WriteItem {
            key: k1.clone(),
            op: WriteOp::Put(b"a30".to_vec()),
            cond: WriteCond::None,
          },
          WriteItem {
            key: k2.clone(),
            op: WriteOp::Put(b"a30".to_vec()),
            cond: WriteCond::None,
          },
        ],
        txn_source: 0,
        deadline: None,
      })
      .await
      .unwrap_err(),
    KvRpcErr::Conflict
  );
  assert_eq!(client.get(&k1, now_cell.get()).await.unwrap(), None);
  assert_eq!(
    client.get(&k2, now_cell.get()).await.unwrap(),
    Some(b"b20".to_vec())
  );

  let _ = fs::remove_dir_all(&dir);
}

#[hio::test]
async fn if17_100_round_ambiguous_primary_commit_reply_and_failover() {
  let dir = next_test_dir("if17-100r");
  let obj = MemObjStore::new();
  let now_cell = Rc::new(Cell::new(10_000_u64));
  let hlc = Rc::new(HlcClock::new(MockWallClock::new(10_000), 500).unwrap());

  let mut topo = TopoView::default();
  for id in [NodeId(1), NodeId(2), NodeId(3)] {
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
    let owner = NodeId((sid % 3) + 1);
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

  let raw1 = TestLsmStore::new(&dir, "n1", obj.clone(), Rc::clone(&hlc));
  let raw2 = TestLsmStore::new(&dir, "n2", obj.clone(), Rc::clone(&hlc));
  let raw3 = TestLsmStore::new(&dir, "n3", obj.clone(), Rc::clone(&hlc));
  for sid in 0..8_u64 {
    match sid % 3 {
      0 => raw1.attach_shard(sid, Epoch(1)).await,
      1 => raw2.attach_shard(sid, Epoch(1)).await,
      _ => raw3.attach_shard(sid, Epoch(1)).await,
    }
  }
  let crash_gate = CrashGate::new();
  let store1 = CrashStore::new(raw1.clone(), crash_gate.clone());
  let store2 = CrashStore::new(raw2.clone(), crash_gate.clone());
  let store3 = CrashStore::new(raw3.clone(), crash_gate.clone());

  let ep2 = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 2)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let addr2 = ep2.local_addr().unwrap();
  let fault2 = Rc::new(Cell::new(0_u8));
  let h2 = PrimaryCommitFaultHandler {
    inner: KvRpcHandler::new(store2.clone()),
    store: store2,
    fault_mode: Rc::clone(&fault2),
  };
  let srv2 = RpcServer::new(ep2);
  let _t2 = spawn_local(async move {
    let _ = srv2.serve(h2).await;
  });

  let ep3 = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 3)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let addr3 = ep3.local_addr().unwrap();
  let srv3 = KvRpcServer::new(ep3, store3);
  let _t3 = spawn_local(async move {
    let _ = srv3.serve().await;
  });

  let cli_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 1)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let c2 = RpcClient::new(cli_ep.connect(addr2).await.unwrap());
  let c3 = RpcClient::new(cli_ep.connect(addr3).await.unwrap());

  let client: Rc<KvRpcClient<PlatDriver, _>> = Rc::new(KvRpcClient::new(
    ClusterRouter::new(NodeId(1), 8, topo.clone()).unwrap(),
    store1,
    Duration::from_secs(2),
    2,
  ));
  client.add_peer(NodeId(2), c2);
  client.add_peer(NodeId(3), c3);
  let coord = ClusterTxnCoord::new(Rc::clone(&client), Rc::clone(&hlc), Rc::clone(&now_cell));

  // Choose primary key on NodeId(2) and secondary key on NodeId(3) such that k_p < k_s.
  let mut k_n2 = Vec::new();
  let mut k_n3 = Vec::new();
  for i in 0..400_u32 {
    let k = format!("p-{i:04}").into_bytes();
    let rt = client.route_key(&k, now_cell.get()).unwrap();
    if rt.owner == NodeId(2) && k_n2.is_empty() {
      k_n2 = k;
    } else if rt.owner == NodeId(3) && k_n3.is_empty() && !k_n2.is_empty() && k > k_n2 {
      k_n3 = k;
    }
    if !k_n2.is_empty() && !k_n3.is_empty() {
      break;
    }
  }
  assert!(!k_n2.is_empty() && !k_n3.is_empty() && k_n2 < k_n3);
  let t2 = client.route_key(&k_n2, now_cell.get()).unwrap();
  let t3 = client.route_key(&k_n3, now_cell.get()).unwrap();
  let f2 = ShardFence::new(t2.shard, t2.owner, t2.shard_epoch.unwrap());
  let f3 = ShardFence::new(t3.shard, t3.owner, t3.shard_epoch.unwrap());

  // 100 rounds alternating:
  // - even rounds: primary commits durably then ack drops -> coordinator resolves M_TXN_STATUS=Committed and rolls forward secondary!
  // - odd rounds: primary commit fails before WAL -> coordinator resolves M_TXN_STATUS=Pending and aborts secondary cleanly!
  let mut expected_val: Option<Vec<u8>> = None;
  for r in 0..100_u32 {
    if r % 2 == 0 {
      fault2.set(2);
      let tag = format!("committed-{r}").into_bytes();
      let res = coord
        .commit_items(TxnCommitCtx {
          txn_id: coord.alloc_txn_id(),
          start_ts: hlc.now().unwrap(),
          lock_ts_map: BTreeMap::new(),
          fence_li: vec![f2, f3],
          item_li: vec![
            WriteItem {
              key: k_n2.clone(),
              op: WriteOp::Put(tag.clone()),
              cond: WriteCond::None,
            },
            WriteItem {
              key: k_n3.clone(),
              op: WriteOp::Put(tag.clone()),
              cond: WriteCond::None,
            },
          ],
          txn_source: 0,
          deadline: None,
        })
        .await
        .unwrap();
      assert!(res.commit_ts > HlcTs::ZERO);
      expected_val = Some(tag);
    } else {
      fault2.set(1);
      let err = coord
        .commit_items(TxnCommitCtx {
          txn_id: coord.alloc_txn_id(),
          start_ts: hlc.now().unwrap(),
          lock_ts_map: BTreeMap::new(),
          fence_li: vec![f2, f3],
          item_li: vec![
            WriteItem {
              key: k_n2.clone(),
              op: WriteOp::Put(format!("aborted-{r}").into_bytes()),
              cond: WriteCond::None,
            },
            WriteItem {
              key: k_n3.clone(),
              op: WriteOp::Put(format!("aborted-{r}").into_bytes()),
              cond: WriteCond::None,
            },
          ],
          txn_source: 0,
          deadline: None,
        })
        .await
        .unwrap_err();
      assert!(
        !matches!(err, KvRpcErr::Conflict),
        "round {r} unexpected err: {err:?}"
      );
    }
    assert_eq!(
      coord.get_at(&k_n2, hlc.now().unwrap()).await.unwrap(),
      expected_val
    );
    assert_eq!(
      coord.get_at(&k_n3, hlc.now().unwrap()).await.unwrap(),
      expected_val
    );
    assert_eq!(total_intents(&raw2).await, 0);
    assert_eq!(total_intents(&raw3).await, 0);
  }

  fault2.set(3);
  let err = coord
    .commit_items(TxnCommitCtx {
      txn_id: coord.alloc_txn_id(),
      start_ts: hlc.now().unwrap(),
      lock_ts_map: BTreeMap::new(),
      fence_li: vec![f2],
      item_li: vec![WriteItem {
        key: k_n2.clone(),
        op: WriteOp::Put(b"confirmed-at-primary".to_vec()),
        cond: WriteCond::None,
      }],
      txn_source: 0,
      deadline: None,
    })
    .await
    .unwrap_err();
  assert_eq!(fault2.replace(0), 5);
  assert_eq!(
    coord
      .get_at(&k_n2, hlc.now().unwrap())
      .await
      .unwrap()
      .as_deref(),
    Some(b"confirmed-at-primary".as_slice())
  );
  let mapped = map_rpc_to_kv_err(err, Epoch(1));
  assert_eq!(mapped, KvErr::Undetermined);

  // Also test AfterPrimaryCommit recovery across shard failover (n2 -> n3).
  let fault_err = commit_until_crash(
    &coord,
    TxnCommitCtx {
      txn_id: coord.alloc_txn_id(),
      start_ts: hlc.now().unwrap(),
      lock_ts_map: BTreeMap::new(),
      fence_li: vec![f2, f3],
      item_li: vec![
        WriteItem {
          key: k_n2.clone(),
          op: WriteOp::Put(b"primary-committed".to_vec()),
          cond: WriteCond::None,
        },
        WriteItem {
          key: k_n3.clone(),
          op: WriteOp::Put(b"primary-committed".to_vec()),
          cond: WriteCond::None,
        },
      ],
      txn_source: 0,
      deadline: None,
    },
    &crash_gate,
    CrashPlan {
      allow_commits: 1,
      post_commit_park: true,
    },
  )
  .await;
  assert!(matches!(fault_err, KvRpcErr::Internal(_)));

  // Fail over primary shard t2.shard from NodeId(2) -> NodeId(3) at Epoch(2).
  let new_epoch = Epoch(2);
  drain_shard(&raw2, t2.shard.0).await;
  raw3.attach_shard(t2.shard.0, new_epoch).await;
  let mut new_topo = topo;
  let v = new_topo.ver();
  let delta = new_topo
    .set_shard_override_at_ver(
      t2.shard,
      OwnerOverride {
        owner: NodeId(3),
        epoch: new_epoch,
        expire_ms: None,
        reason: OverrideReason::Failover,
      },
      v,
    )
    .unwrap();
  client.apply_delta(&delta).unwrap();

  // New coordinator resolves intents across failover shard & converges both keys.
  let coord2 = ClusterTxnCoord::new(Rc::clone(&client), Rc::clone(&hlc), Rc::clone(&now_cell));
  let commit_ts = hlc.now().unwrap();
  assert_eq!(
    coord2.get_at(&k_n2, commit_ts).await.unwrap(),
    Some(b"primary-committed".to_vec())
  );
  assert_eq!(
    coord2.get_at(&k_n3, hlc.now().unwrap()).await.unwrap(),
    Some(b"primary-committed".to_vec())
  );

  let _ = fs::remove_dir_all(&dir);
}
