//! Integration test verifying IF101 delayed primary prepare anchoring and Phase-3 conflict handling.

use core::{
  cell::Cell,
  fmt::Arguments,
  future::poll_fn,
  task::{Poll, Waker},
};
use std::{collections::BTreeMap, fs, rc::Rc, time::Duration};

use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{OverrideReason, OwnerOverride, TopoView, single_endpoint_set};
use anydb_kv_rpc::{
  ClusterTxnCoord, KvLocalStore, KvPollCdcReq, KvPollCdcResp, KvRpcClient, KvRpcErr, KvRpcHandler,
  KvRpcServer, KvScanItem, KvScanReq, KvTxnAbortReq, KvTxnCommitReq, KvTxnCommitResp,
  KvTxnDeleteRangeReq, KvTxnDeleteRangeResp, KvTxnGetReq, KvTxnGetResp, KvTxnLockReq,
  KvTxnLockResp, KvTxnPrepareReq, KvTxnPrepareResp, KvTxnScanReq, KvTxnScanResp, KvTxnStatusReq,
  KvTxnStatusResp, KvTxnUnlockPessReq, KvTxnUnlockReq, M_TXN_PREPARE, SVC_KV, ShardKvStore,
  TxnCommitCtx,
};
use anydb_kv_shard::ShardLeaseClient;
use anydb_kv_txn::{TxnStatus, participant_status, scan_intents_in_range};
use anydb_mock_cluster::MemConsensusCluster;
use anydb_mock_obj::MemObjStore;
use anydb_spi_cluster::{LeaseSpi, NodeRoleMask};
use anydb_spi_kv::{ShardFence, WriteCond, WriteItem, WriteOp};
use anydb_spi_type::{DeadlineMs, Epoch, NetClass, NodeId, PlaneMask, ShardId};
use hio::{JoinHandle, PlatDriver, current_net_core, spawn_local};
use hio_exec::{Either, select};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode, PlainStream};
use hio_rpc::{CallCtx, RpcClient, RpcFrame, RpcHandler, RpcResult, RpcServer};
use hlc_clock::HlcClock;

#[path = "support/cluster.rs"]
mod cluster_support;
#[path = "support/dir.rs"]
mod dir_support;
#[path = "support/net.rs"]
mod net_support;
#[path = "support/roster.rs"]
mod roster_support;
#[path = "support/shard.rs"]
mod shard_support;

use cluster_support::{AutoPumpDriver, SharedWallClock};
use dir_support::next_test_dir;
use net_support::loopback;
use roster_support::install_test_roster;
use shard_support::make_shard_mgr;

#[derive(Default)]
struct Signal {
  ready: Cell<bool>,
  waiter: Cell<Option<Waker>>,
}

impl Signal {
  fn fire(&self) {
    self.ready.set(true);
    if let Some(waker) = self.waiter.take() {
      waker.wake();
    }
  }

  async fn wait(&self) {
    poll_fn(|cx| {
      if self.ready.replace(false) {
        Poll::Ready(())
      } else {
        self.waiter.set(Some(cx.waker().clone()));
        Poll::Pending
      }
    })
    .await;
  }
}

#[derive(Default)]
struct PrepareBarrier {
  pause_next: Cell<bool>,
  paused: Signal,
  secondary_done: Signal,
  release: Signal,
}

#[derive(Clone)]
struct PrepareBarrierHandler {
  inner: KvRpcHandler<ShardKvStore<MemObjStore, PlatDriver, SharedWallClock>>,
  barrier: Rc<PrepareBarrier>,
  primary: bool,
}

impl RpcHandler<PlatDriver> for PrepareBarrierHandler {
  async fn handle(
    &self,
    ctx: CallCtx,
    first: RpcFrame,
    stream: PlainStream<PlatDriver>,
  ) -> RpcResult<()> {
    let prepare = first.service_id == SVC_KV && first.method_id == M_TXN_PREPARE;
    if prepare && self.primary && self.barrier.pause_next.replace(false) {
      self.barrier.paused.fire();
      self.barrier.release.wait().await;
    }
    let result = self.inner.handle(ctx, first, stream).await;
    if prepare && !self.primary {
      self.barrier.secondary_done.fire();
    }
    result
  }
}

#[hio::test]
async fn if101_100_round_delayed_primary_prepare_unknown_status_anchors_primary_and_exposes_conflict()
 {
  let dir = next_test_dir("if101-100r");
  let obj = MemObjStore::new();
  let wall_ms = Rc::new(Cell::new(10_000_u64));
  let hlc = Rc::new(HlcClock::new(SharedWallClock(Rc::clone(&wall_ms)), 500).unwrap());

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

  let cluster = MemConsensusCluster::new(&[NodeId(1), NodeId(2), NodeId(3)]);
  let mut mgrs = Vec::new();
  let mut stores = Vec::new();
  let mut addrs = Vec::new();
  let mut tasks: Vec<JoinHandle<()>> = Vec::new();
  let barrier = Rc::new(PrepareBarrier::default());

  for idx in 0..3_usize {
    let id = NodeId((idx + 1) as u64);
    let mgr = make_shard_mgr(&dir, id.0, obj.clone(), Rc::clone(&wall_ms)).await;
    let mut lease_cli = ShardLeaseClient::new(
      Rc::clone(&mgr),
      AutoPumpDriver {
        cluster: cluster.clone(),
        inner: cluster.driver(id).unwrap(),
      },
    );
    for sid in 0..8_u64 {
      if (sid % 3) as usize == idx {
        let grant = lease_cli.acquire(ShardId(sid)).await.unwrap();
        install_test_roster(&mgr, ShardId(sid), grant.epoch, &[1]).await;
      }
    }
    let store = ShardKvStore::with_clock(Rc::clone(&mgr), Rc::clone(&hlc), Rc::clone(&wall_ms));
    let ep = PlainEndpoint::bind(
      current_net_core(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, id.0 as u8))
        .with_mode(PlainMode::Crc32c)
        .with_max_streams_bidi(100_000),
    )
    .unwrap();
    let addr = ep.local_addr().unwrap();
    if idx != 0 {
      let handler = PrepareBarrierHandler {
        inner: KvRpcHandler::new(store.clone()),
        barrier: Rc::clone(&barrier),
        primary: id == NodeId(2),
      };
      let srv = RpcServer::new(ep);
      tasks.push(spawn_local(async move {
        let _ = srv.serve(handler).await;
      }));
    } else {
      let srv = KvRpcServer::new(ep, store.clone());
      tasks.push(spawn_local(async move {
        let _ = srv.serve().await;
      }));
    }
    mgrs.push(mgr);
    stores.push(store);
    addrs.push(addr);
  }

  let cli_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 99))
      .with_mode(PlainMode::Crc32c)
      .with_max_streams_bidi(100_000),
  )
  .unwrap();
  let client: Rc<KvRpcClient<PlatDriver, _>> = Rc::new(KvRpcClient::new(
    ClusterRouter::new(NodeId(1), 8, topo.clone()).unwrap(),
    stores[0].clone(),
    Duration::from_secs(2),
    2,
  ));
  client.add_peer(
    NodeId(2),
    RpcClient::new(cli_ep.connect(addrs[1]).await.unwrap()),
  );
  client.add_peer(
    NodeId(3),
    RpcClient::new(cli_ep.connect(addrs[2]).await.unwrap()),
  );

  let mut k_p = Vec::new();
  let mut k_s = Vec::new();
  for i in 0..400_u32 {
    let k = format!("if101-key-{i:04}").into_bytes();
    let rt = client.route_key(&k, wall_ms.get()).unwrap();
    if rt.owner == NodeId(2) && k_p.is_empty() {
      k_p = k;
    } else if rt.owner == NodeId(3) && k_s.is_empty() && !k_p.is_empty() && k > k_p {
      k_s = k;
    }
    if !k_p.is_empty() && !k_s.is_empty() {
      break;
    }
  }
  assert!(!k_p.is_empty() && !k_s.is_empty() && k_p < k_s);
  let tp = client.route_key(&k_p, wall_ms.get()).unwrap();
  let ts = client.route_key(&k_s, wall_ms.get()).unwrap();
  let fp = ShardFence::new(tp.shard, tp.owner, tp.shard_epoch.unwrap());
  let fs_fence = ShardFence::new(ts.shard, ts.owner, ts.shard_epoch.unwrap());

  let coord = Rc::new(
    ClusterTxnCoord::new(Rc::clone(&client), Rc::clone(&hlc), Rc::clone(&wall_ms))
      .with_lock_ttl_ms(100),
  );
  let reader = ClusterTxnCoord::new(Rc::clone(&client), Rc::clone(&hlc), Rc::clone(&wall_ms));

  for round in 0..100_u32 {
    barrier.pause_next.set(true);
    let txn_id = coord.alloc_txn_id();
    let start_ts = hlc.now().unwrap();
    let val = format!("v-{round:03}").into_bytes();
    let c_ref = Rc::clone(&coord);
    let kp_c = k_p.clone();
    let ks_c = k_s.clone();
    let mut commit_task = spawn_local(async move {
      c_ref
        .commit_items(TxnCommitCtx {
          txn_id,
          start_ts,
          lock_ts_map: BTreeMap::new(),
          fence_li: vec![fp, fs_fence],
          item_li: vec![
            WriteItem {
              key: kp_c,
              op: WriteOp::Put(val.clone()),
              cond: WriteCond::None,
            },
            WriteItem {
              key: ks_c,
              op: WriteOp::Put(val),
              cond: WriteCond::None,
            },
          ],
          txn_source: 0,
          deadline: None,
        })
        .await
    });

    // The prepares race on different connections. A missing value alone does not
    // prove that the reader saw an expired secondary intent.
    let ready = async {
      barrier.paused.wait().await;
      barrier.secondary_done.wait().await;
    };
    assert!(
      matches!(select(ready, &mut commit_task).await, Either::Left(())),
      "round {round} commit finished before both prepare events"
    );
    let primary = mgrs[1].engine_live(tp.shard).unwrap();
    let secondary = mgrs[2].engine_live(ts.shard).unwrap();
    assert_eq!(
      participant_status(&primary, txn_id, start_ts)
        .await
        .unwrap(),
      TxnStatus::Unknown,
      "round {round} primary should still be paused"
    );
    assert!(
      matches!(
        participant_status(&secondary, txn_id, start_ts).await.unwrap(),
        TxnStatus::Pending { expire_ms, primary_key }
          if primary_key == k_p && expire_ms > wall_ms.get()
      ),
      "round {round} secondary intent missing before clock advance"
    );

    wall_ms.set(wall_ms.get() + 200);
    let got_s = reader.get_at(&k_s, hlc.now().unwrap()).await.unwrap();
    assert_eq!(got_s, None, "round {round} secondary torn");

    assert_eq!(
      participant_status(&primary, txn_id, start_ts)
        .await
        .unwrap(),
      TxnStatus::Aborted,
      "round {round} reader must anchor the abort before primary prepare resumes"
    );
    barrier.release.fire();
    let commit_res = commit_task.await.unwrap();
    assert!(
      matches!(commit_res, Err(KvRpcErr::Conflict)),
      "round {round} primary must NOT commit after secondary was aborted, got {commit_res:?}"
    );
    assert_eq!(reader.get_at(&k_p, hlc.now().unwrap()).await.unwrap(), None);
    assert_eq!(reader.get_at(&k_s, hlc.now().unwrap()).await.unwrap(), None);

    for m in &mgrs {
      for sid in 0..8_u64 {
        if let Ok(eng) = m.engine(ShardId(sid), wall_ms.get()) {
          assert_eq!(
            scan_intents_in_range(&eng, b"", b"").await.unwrap().len(),
            0
          );
        }
      }
    }
  }

  // Phase 3 unexpected secondary Conflict after primary commit must NOT fail the committed txn;
  // it should log a warning and return Ok(CommitRes) while keeping the primary value readable.
  #[derive(Clone)]
  struct ConflictSecKv {
    inner: ShardKvStore<MemObjStore, PlatDriver, SharedWallClock>,
    sec_shard: ShardId,
  }
  impl KvLocalStore for ConflictSecKv {
    async fn get(
      &self,
      s: ShardId,
      e: Option<Epoch>,
      k: &[u8],
    ) -> Result<Option<Vec<u8>>, KvRpcErr> {
      self.inner.get(s, e, k).await
    }
    async fn put(
      &self,
      s: ShardId,
      e: Option<Epoch>,
      k: Vec<u8>,
      v: Vec<u8>,
    ) -> Result<(), KvRpcErr> {
      self.inner.put(s, e, k, v).await
    }
    async fn delete(&self, s: ShardId, e: Option<Epoch>, k: Vec<u8>) -> Result<(), KvRpcErr> {
      self.inner.delete(s, e, k).await
    }
    async fn scan(
      &self,
      s: ShardId,
      e: Option<Epoch>,
      r: &KvScanReq,
    ) -> Result<Vec<KvScanItem>, KvRpcErr> {
      self.inner.scan(s, e, r).await
    }
    async fn txn_prepare(
      &self,
      s: ShardId,
      e: Option<Epoch>,
      r: KvTxnPrepareReq,
    ) -> Result<KvTxnPrepareResp, KvRpcErr> {
      self.inner.txn_prepare(s, e, r).await
    }
    async fn txn_commit(
      &self,
      s: ShardId,
      e: Option<Epoch>,
      r: KvTxnCommitReq,
    ) -> Result<KvTxnCommitResp, KvRpcErr> {
      if s == self.sec_shard {
        return Err(KvRpcErr::Conflict);
      }
      self.inner.txn_commit(s, e, r).await
    }
    async fn txn_abort(
      &self,
      s: ShardId,
      e: Option<Epoch>,
      r: KvTxnAbortReq,
    ) -> Result<(), KvRpcErr> {
      self.inner.txn_abort(s, e, r).await
    }
    async fn txn_status(
      &self,
      s: ShardId,
      e: Option<Epoch>,
      r: KvTxnStatusReq,
    ) -> Result<KvTxnStatusResp, KvRpcErr> {
      self.inner.txn_status(s, e, r).await
    }
    async fn txn_unlock(
      &self,
      s: ShardId,
      e: Option<Epoch>,
      r: KvTxnUnlockReq,
    ) -> Result<(), KvRpcErr> {
      self.inner.txn_unlock(s, e, r).await
    }
    async fn txn_get(
      &self,
      s: ShardId,
      e: Option<Epoch>,
      r: KvTxnGetReq,
    ) -> Result<KvTxnGetResp, KvRpcErr> {
      self.inner.txn_get(s, e, r).await
    }
    async fn txn_single_commit(
      &self,
      s: ShardId,
      e: Option<Epoch>,
      r: KvTxnPrepareReq,
      ts: hlc_clock::HlcTs,
    ) -> Result<KvTxnCommitResp, KvRpcErr> {
      self.inner.txn_single_commit(s, e, r, ts).await
    }
    async fn txn_scan(
      &self,
      s: ShardId,
      e: Option<Epoch>,
      r: KvTxnScanReq,
    ) -> Result<KvTxnScanResp, KvRpcErr> {
      self.inner.txn_scan(s, e, r).await
    }
    async fn txn_lock(
      &self,
      s: ShardId,
      e: Option<Epoch>,
      r: KvTxnLockReq,
      d: Option<DeadlineMs>,
    ) -> Result<KvTxnLockResp, KvRpcErr> {
      self.inner.txn_lock(s, e, r, d).await
    }
    async fn txn_unlock_pess(
      &self,
      s: ShardId,
      e: Option<Epoch>,
      r: KvTxnUnlockPessReq,
    ) -> Result<(), KvRpcErr> {
      self.inner.txn_unlock_pess(s, e, r).await
    }
    async fn txn_delete_range(
      &self,
      s: ShardId,
      e: Option<Epoch>,
      r: KvTxnDeleteRangeReq,
    ) -> Result<KvTxnDeleteRangeResp, KvRpcErr> {
      self.inner.txn_delete_range(s, e, r).await
    }
    async fn poll_cdc(
      &self,
      s: ShardId,
      e: Option<Epoch>,
      r: KvPollCdcReq,
    ) -> Result<KvPollCdcResp, KvRpcErr> {
      self.inner.poll_cdc(s, e, r).await
    }
  }
  let mut k_local_sec = Vec::new();
  for i in 0..400_u32 {
    let k = format!("p3-sec-{i:04}").into_bytes();
    let rt = client.route_key(&k, wall_ms.get()).unwrap();
    if rt.owner == NodeId(1) && k > k_p {
      k_local_sec = k;
      break;
    }
  }
  assert!(!k_local_sec.is_empty());
  let t_lsec = client.route_key(&k_local_sec, wall_ms.get()).unwrap();
  let f_lsec = ShardFence::new(t_lsec.shard, t_lsec.owner, t_lsec.shard_epoch.unwrap());
  thread_local! {
    static P3_WARN_CNT: Cell<u32> = const { Cell::new(0) };
  }
  P3_WARN_CNT.with(|c| c.set(0));
  fn record_p3_warn(args: Arguments<'_>) {
    if args
      .to_string()
      .contains("phase-3 secondary commit returned Conflict")
    {
      P3_WARN_CNT.with(|c| c.set(c.get() + 1));
    }
  }
  let c_sec_client: Rc<KvRpcClient<PlatDriver, _>> = Rc::new(
    KvRpcClient::new(
      ClusterRouter::new(NodeId(1), 8, topo.clone()).unwrap(),
      ConflictSecKv {
        inner: stores[0].clone(),
        sec_shard: t_lsec.shard,
      },
      Duration::from_secs(2),
      2,
    )
    .with_warn_hook(record_p3_warn),
  );
  c_sec_client.add_peer(
    NodeId(2),
    RpcClient::new(cli_ep.connect(addrs[1]).await.unwrap()),
  );
  let c_sec_coord = ClusterTxnCoord::new(
    Rc::clone(&c_sec_client),
    Rc::clone(&hlc),
    Rc::clone(&wall_ms),
  );
  let p3_res = c_sec_coord
    .commit_items(TxnCommitCtx {
      txn_id: c_sec_coord.alloc_txn_id(),
      start_ts: hlc.now().unwrap(),
      lock_ts_map: BTreeMap::new(),
      fence_li: vec![fp, f_lsec],
      item_li: vec![
        WriteItem {
          key: k_p.clone(),
          op: WriteOp::Put(b"p3".to_vec()),
          cond: WriteCond::None,
        },
        WriteItem {
          key: k_local_sec,
          op: WriteOp::Put(b"p3".to_vec()),
          cond: WriteCond::None,
        },
      ],
      txn_source: 0,
      deadline: None,
    })
    .await
    .expect("primary committed in phase 2, phase 3 secondary conflict must still return Ok");
  assert_eq!(
    reader.get_at(&k_p, p3_res.commit_ts).await.unwrap(),
    Some(b"p3".to_vec()),
    "committed primary key must remain readable at commit_ts"
  );
  assert!(
    P3_WARN_CNT.with(|c| c.get()) >= 1,
    "phase 3 secondary conflict should trigger diagnostic warning"
  );

  for t in tasks {
    t.abort();
  }
  let _ = fs::remove_dir_all(&dir);
}
