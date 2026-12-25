use core::{
  cell::{Cell, RefCell},
  fmt::Arguments,
  future::Future,
  pin::Pin,
  task::{Context, Poll, Waker},
};
use std::{
  collections::BTreeMap,
  env, fs,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  path::{Path, PathBuf},
  process,
  rc::Rc,
  time::{Duration, SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{OverrideReason, OwnerOverride, TopoView, single_endpoint_set};
use anydb_kv_rpc::{
  ClusterTxnCoord, CoordFault, KvLocalStore, KvPollCdcReq, KvPollCdcResp, KvRpcClient, KvRpcErr,
  KvRpcHandler, KvRpcServer, KvScanItem, KvScanReq, KvTxnAbortReq, KvTxnCommitReq, KvTxnCommitResp,
  KvTxnDeleteRangeReq, KvTxnDeleteRangeResp, KvTxnGetReq, KvTxnGetResp, KvTxnLockReq,
  KvTxnLockResp, KvTxnPrepareReq, KvTxnPrepareResp, KvTxnScanReq, KvTxnScanResp, KvTxnStatusReq,
  KvTxnStatusResp, KvTxnUnlockPessReq, KvTxnUnlockReq, M_TXN_PREPARE, SVC_KV, ShardKvStore,
  TxnCommitCtx,
};
use anydb_kv_shard::{HotCfg, ShardLeaseClient, ShardMgr};
use anydb_kv_txn::scan_intents_in_range;
use anydb_mock_cluster::{MemConsensusCluster, MemConsensusDriver};
use anydb_mock_obj::MemObjStore;
use anydb_spi_cluster::{
  ConsensusDriver, ConsensusEvent, DriverResult, LeaseSpi, NodeRoleMask, ProposalTicket, Slot,
};
use anydb_spi_kv::{ShardFence, WriteCond, WriteItem, WriteOp};
use anydb_spi_type::{DeadlineMs, Epoch, NetClass, NodeId, PlaneMask, ShardId};
use hio::{JoinHandle, PlatDriver, current_net_core, spawn_local};
use hio_cache::RegionCfg;
use hio_exec::yield_now;
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode, PlainStream};
use hio_rpc::{CallCtx, RpcClient, RpcFrame, RpcHandler, RpcResult, RpcServer};
use hlc_clock::{HlcClock, WallClock};

#[derive(Clone)]
struct SharedWallClock(Rc<Cell<u64>>);

impl WallClock for SharedWallClock {
  fn now_ms(&self) -> u64 {
    self.0.get()
  }
}

thread_local! {
  static TMP_SEQ: Cell<u64> = const { Cell::new(0) };
}

fn next_dir(tag: &str) -> PathBuf {
  let seq = TMP_SEQ.with(|c| {
    let n = c.get() + 1;
    c.set(n);
    n
  });
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!(
    "anydb-if101-150-{tag}-{}-{nonce}-{seq}",
    process::id()
  ));
  let _ = fs::remove_dir_all(&dir);
  let _ = fs::create_dir_all(&dir);
  dir
}

fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

struct AutoPumpDriver {
  cluster: MemConsensusCluster,
  inner: MemConsensusDriver,
}

impl ConsensusDriver for AutoPumpDriver {
  async fn propose(&mut self, payload: &[u8]) -> DriverResult<ProposalTicket> {
    let ticket = self.inner.propose(payload).await?;
    self.cluster.pump();
    Ok(ticket)
  }

  fn drain_events(&mut self) -> Vec<ConsensusEvent> {
    self.cluster.pump();
    self.inner.drain_events()
  }

  fn committed_slot(&self) -> Option<Slot> {
    self.inner.committed_slot()
  }

  async fn compact_through(&mut self, through: Slot, state_byte: &[u8]) -> DriverResult<()> {
    self.inner.compact_through(through, state_byte).await
  }

  fn fence(&mut self) {
    self.inner.fence();
  }

  fn is_fenced(&self) -> bool {
    self.inner.is_fenced()
  }
}

async fn make_shard_mgr(
  dir: &Path,
  node_id: u64,
  obj: MemObjStore,
  clock_ms: Rc<Cell<u64>>,
) -> Rc<ShardMgr<MemObjStore, PlatDriver>> {
  let driver = hio::try_current_driver().expect("active hio driver");
  let cache_dir = dir.join(format!("cache-n{node_id}"));
  let disk = open_region_cache(driver, RegionCfg::new(&cache_dir, 2, 16 * 1024))
    .await
    .unwrap();
  let cache = HybridCache::new(512 * 1024, disk, obj.clone());
  Rc::new(
    ShardMgr::new(NodeId(node_id), 1_000_000, obj, cache, HotCfg::default())
      .unwrap()
      .with_clock_ms(clock_ms),
  )
}

#[derive(Default)]
struct PrepareBarrierState {
  pause_next: bool,
  paused: bool,
  entered_waker: Option<Waker>,
  release_waker: Option<Waker>,
}

#[derive(Clone)]
struct PrepareBarrierHandler {
  inner: KvRpcHandler<ShardKvStore<MemObjStore, PlatDriver, SharedWallClock>>,
  st: Rc<RefCell<PrepareBarrierState>>,
}

impl RpcHandler<PlatDriver> for PrepareBarrierHandler {
  async fn handle(
    &self,
    ctx: CallCtx,
    first: RpcFrame,
    stream: PlainStream<PlatDriver>,
  ) -> RpcResult<()> {
    if first.service_id == SVC_KV && first.method_id == M_TXN_PREPARE {
      let should_pause = {
        let mut s = self.st.borrow_mut();
        if s.pause_next {
          s.pause_next = false;
          s.paused = true;
          true
        } else {
          false
        }
      };
      if should_pause {
        if let Some(w) = self.st.borrow_mut().entered_waker.take() {
          w.wake();
        }
        struct WaitRel(Rc<RefCell<PrepareBarrierState>>);
        impl Future for WaitRel {
          type Output = ();
          fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
            let mut s = self.0.borrow_mut();
            if !s.paused {
              Poll::Ready(())
            } else {
              s.release_waker = Some(cx.waker().clone());
              Poll::Pending
            }
          }
        }
        WaitRel(Rc::clone(&self.st)).await;
      }
    }
    self.inner.handle(ctx, first, stream).await
  }
}

#[hio::test]
async fn if101_100_round_delayed_primary_prepare_unknown_status_anchors_primary_and_exposes_conflict()
 {
  let dir = next_dir("if101-100r");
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
  let barrier = Rc::new(RefCell::new(PrepareBarrierState::default()));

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
        lease_cli.acquire(ShardId(sid)).await.unwrap();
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
    if idx == 1 {
      let handler = PrepareBarrierHandler {
        inner: KvRpcHandler::new(store.clone()),
        st: Rc::clone(&barrier),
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
    {
      let mut b = barrier.borrow_mut();
      b.pause_next = true;
      b.paused = false;
      b.entered_waker = None;
      b.release_waker = None;
    }
    let val = format!("v-{round:03}").into_bytes();
    let c_ref = Rc::clone(&coord);
    let h_ref = Rc::clone(&hlc);
    let kp_c = k_p.clone();
    let ks_c = k_s.clone();
    let commit_task = spawn_local(async move {
      c_ref
        .commit_items(TxnCommitCtx {
          txn_id: c_ref.alloc_txn_id(),
          start_ts: h_ref.now().unwrap(),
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

    struct WaitPaused(Rc<RefCell<PrepareBarrierState>>);
    impl Future for WaitPaused {
      type Output = ();
      fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut s = self.0.borrow_mut();
        if s.paused {
          Poll::Ready(())
        } else {
          s.entered_waker = Some(cx.waker().clone());
          Poll::Pending
        }
      }
    }
    WaitPaused(Rc::clone(&barrier)).await;
    for _ in 0..6 {
      yield_now().await;
    }

    wall_ms.set(wall_ms.get() + 200);
    let got_s = reader.get_at(&k_s, hlc.now().unwrap()).await.unwrap();
    assert_eq!(got_s, None, "round {round} secondary torn");

    let wk = {
      let mut s = barrier.borrow_mut();
      s.paused = false;
      s.release_waker.take()
    };
    if let Some(w) = wk {
      w.wake();
    }
    let commit_res = commit_task.await.unwrap();
    assert!(
      commit_res.is_err(),
      "round {round} primary must NOT commit after secondary was aborted"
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

#[hio::test]
async fn if150_24h_monotonic_skew_isolated_from_hlc_intent_ttl_and_failover() {
  let dir = next_dir("if150-skew");
  let obj = MemObjStore::new();
  let hlc_wall = Rc::new(Cell::new(100_000_u64));
  let hlc = Rc::new(HlcClock::new(SharedWallClock(Rc::clone(&hlc_wall)), 500).unwrap());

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
  let mut lease_clis = Vec::new();
  let mut grants = vec![None; 8];
  let mut stores = Vec::new();
  let mut addrs = Vec::new();
  let mut tasks = Vec::new();
  for idx in 0..3_usize {
    let id = NodeId((idx + 1) as u64);
    let mgr = make_shard_mgr(&dir, id.0, obj.clone(), Rc::clone(&hlc_wall)).await;
    let mut lc = ShardLeaseClient::new(
      Rc::clone(&mgr),
      AutoPumpDriver {
        cluster: cluster.clone(),
        inner: cluster.driver(id).unwrap(),
      },
    );
    for sid in 0..8_u64 {
      if (sid % 3) as usize == idx {
        grants[sid as usize] = Some(lc.acquire(ShardId(sid)).await.unwrap());
      }
    }
    lease_clis.push(lc);
    let store = ShardKvStore::with_clock(Rc::clone(&mgr), Rc::clone(&hlc), Rc::clone(&hlc_wall));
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
    PlainCfg::new(DcidRoute::new(0, 99)).with_mode(PlainMode::Crc32c),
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
    let k = format!("if150-{i:04}").into_bytes();
    let rt = client.route_key(&k, hlc_wall.get()).unwrap();
    if rt.owner == NodeId(2) && k_p.is_empty() {
      k_p = k;
    } else if rt.owner == NodeId(3) && k_s.is_empty() && !k_p.is_empty() && k > k_p {
      k_s = k;
    }
    if !k_p.is_empty() && !k_s.is_empty() {
      break;
    }
  }
  let ts = client.route_key(&k_s, hlc_wall.get()).unwrap();

  let day_ms: u64 = 24 * 60 * 60 * 1000;
  for (coord_mono, reader_mono) in [(day_ms, 0_u64), (0_u64, day_ms)] {
    hlc_wall.set(hlc_wall.get() + 10_000);
    let coord_now = Rc::new(Cell::new(coord_mono));
    let reader_now = Rc::new(Cell::new(reader_mono));
    let coord =
      ClusterTxnCoord::new(Rc::clone(&client), Rc::clone(&hlc), coord_now).with_lock_ttl_ms(5_000);
    let reader = ClusterTxnCoord::new(Rc::clone(&client), Rc::clone(&hlc), reader_now);

    let tp_cur = client.route_key(&k_p, hlc_wall.get()).unwrap();
    let fp = ShardFence::new(tp_cur.shard, tp_cur.owner, tp_cur.shard_epoch.unwrap());
    let fs_fence = ShardFence::new(ts.shard, ts.owner, ts.shard_epoch.unwrap());

    let err = coord
      .commit_items_with_fault(
        TxnCommitCtx {
          txn_id: coord.alloc_txn_id(),
          start_ts: hlc.now().unwrap(),
          lock_ts_map: BTreeMap::new(),
          fence_li: vec![fp, fs_fence],
          item_li: vec![
            WriteItem {
              key: k_p.clone(),
              op: WriteOp::Put(b"never".to_vec()),
              cond: WriteCond::None,
            },
            WriteItem {
              key: k_s.clone(),
              op: WriteOp::Put(b"never".to_vec()),
              cond: WriteCond::None,
            },
          ],
          txn_source: 0,
          deadline: None,
        },
        Some(CoordFault::KillAfterPrewrite),
      )
      .await
      .unwrap_err();
    assert!(matches!(err, KvRpcErr::Internal(_)));

    hlc_wall.set(hlc_wall.get() + 4_999);
    assert_eq!(
      reader
        .get_versioned_at(&k_s, hlc.now().unwrap(), None)
        .await,
      Err(KvRpcErr::KeyLocked)
    );

    let p_sid = tp_cur.shard.0 as usize;
    let old_idx = (tp_cur.owner.0 - 1) as usize;
    let new_idx = (old_idx + 1) % 3;
    let prev_g = grants[p_sid].take().unwrap();
    lease_clis[old_idx].revoke(prev_g).await.unwrap();
    let new_g = lease_clis[new_idx]
      .acquire(ShardId(p_sid as u64))
      .await
      .unwrap();
    grants[p_sid] = Some(new_g);
    let v = topo.ver();
    let delta = topo
      .set_shard_override_at_ver(
        ShardId(p_sid as u64),
        OwnerOverride {
          owner: new_g.owner,
          epoch: new_g.epoch,
          expire_ms: None,
          reason: OverrideReason::Failover,
        },
        v,
      )
      .unwrap();
    client.apply_delta(&delta).unwrap();

    hlc_wall.set(hlc_wall.get() + 10);
    assert_eq!(reader.get_at(&k_s, hlc.now().unwrap()).await.unwrap(), None);
    assert_eq!(reader.get_at(&k_p, hlc.now().unwrap()).await.unwrap(), None);
  }

  for t in tasks {
    t.abort();
  }
  let _ = fs::remove_dir_all(&dir);
}
