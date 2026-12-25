use std::{
  cell::{Cell, RefCell},
  collections::BTreeMap,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  rc::Rc,
  time::Duration,
};

use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{OverrideReason, OwnerOverride, TopoView, single_endpoint_set};
use anydb_kv_rpc::{
  IDEM_DONE_OK, KvLocalStore, KvPollCdcReq, KvPollCdcResp, KvPutReq, KvRpcClient, KvRpcErr,
  KvRpcHandler, KvRpcServer, KvScanItem, KvScanReq, KvTxnAbortReq, KvTxnCommitReq, KvTxnCommitResp,
  KvTxnDeleteRangeReq, KvTxnDeleteRangeResp, KvTxnGetReq, KvTxnGetResp, KvTxnLockReq,
  KvTxnLockResp, KvTxnPrepareReq, KvTxnPrepareResp, KvTxnScanReq, KvTxnScanResp, KvTxnStatusReq,
  KvTxnStatusResp, KvTxnUnlockPessReq, KvTxnUnlockReq, M_PUT, SVC_KV,
};
use anydb_spi_cluster::NodeRoleMask;
use anydb_spi_type::{DeadlineMs, Epoch, NetClass, NodeId, PlaneMask, ShardId};
use hio::{PlatDriver, current_net_core, spawn_local, time::sleep};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode, PlainStream};
use hio_rpc::{
  CallCtx, ERR_DEADLINE_EXCEEDED, MsgKind, RpcClient, RpcFrame, RpcHandler, RpcResult, RpcServer,
  encode_msg, read_frame, write_frame,
};
use hlc_clock::HlcTs;

fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

type MemMap = Rc<RefCell<BTreeMap<Vec<u8>, Vec<u8>>>>;

#[derive(Clone)]
struct CountingKv {
  data: MemMap,
  put_cnt: Rc<Cell<u64>>,
}

impl CountingKv {
  fn new() -> Self {
    Self {
      data: Rc::new(RefCell::new(BTreeMap::new())),
      put_cnt: Rc::new(Cell::new(0)),
    }
  }
}

impl KvLocalStore for CountingKv {
  async fn get(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    key: &[u8],
  ) -> Result<Option<Vec<u8>>, KvRpcErr> {
    Ok(self.data.borrow().get(key).cloned())
  }

  async fn put(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    key: Vec<u8>,
    val: Vec<u8>,
  ) -> Result<(), KvRpcErr> {
    self.put_cnt.set(self.put_cnt.get() + 1);
    self.data.borrow_mut().insert(key, val);
    Ok(())
  }

  async fn delete(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    key: Vec<u8>,
  ) -> Result<(), KvRpcErr> {
    self.data.borrow_mut().remove(&key);
    Ok(())
  }

  async fn scan(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    _req: &KvScanReq,
  ) -> Result<Vec<KvScanItem>, KvRpcErr> {
    Ok(Vec::new())
  }
  async fn txn_prepare(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _r: KvTxnPrepareReq,
  ) -> Result<KvTxnPrepareResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }
  async fn txn_commit(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _r: KvTxnCommitReq,
  ) -> Result<KvTxnCommitResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }
  async fn txn_abort(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _r: KvTxnAbortReq,
  ) -> Result<(), KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }
  async fn txn_status(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _r: KvTxnStatusReq,
  ) -> Result<KvTxnStatusResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }
  async fn txn_unlock(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _r: KvTxnUnlockReq,
  ) -> Result<(), KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }
  async fn txn_get(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _r: KvTxnGetReq,
  ) -> Result<KvTxnGetResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }
  async fn txn_single_commit(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _r: KvTxnPrepareReq,
    _ts: HlcTs,
  ) -> Result<KvTxnCommitResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }
  async fn txn_scan(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _r: KvTxnScanReq,
  ) -> Result<KvTxnScanResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }
  async fn txn_lock(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _r: KvTxnLockReq,
    _d: Option<DeadlineMs>,
  ) -> Result<KvTxnLockResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }
  async fn txn_unlock_pess(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _r: KvTxnUnlockPessReq,
  ) -> Result<(), KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }
  async fn txn_delete_range(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _r: KvTxnDeleteRangeReq,
  ) -> Result<KvTxnDeleteRangeResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }
  async fn poll_cdc(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _r: KvPollCdcReq,
  ) -> Result<KvPollCdcResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }
}

#[hio::test]
async fn kv_rpc_idempotency_pre_dispatch_expiry_and_cleanup() {
  let store = CountingKv::new();
  let put_cnt = Rc::clone(&store.put_cnt);

  let ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 0)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let addr = ep.local_addr().unwrap();
  let srv = Rc::new(KvRpcServer::new(ep, store.clone()));
  let srv_run = Rc::clone(&srv);
  let _srv_task = spawn_local(async move {
    let _ = srv_run.serve().await;
  });

  let cli_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 1)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let conn = cli_ep.connect(addr).await.unwrap();

  let n1 = NodeId(1);
  let n2 = NodeId(2);
  let mut view = TopoView::default();
  view
    .join_member(
      n2,
      1,
      single_endpoint_set(loopback(), NetClass::Private, PlaneMask::ALL).unwrap(),
      NodeRoleMask::DATA,
      DeadlineMs(1),
    )
    .unwrap();
  view
    .activate_member(n2, 1, NodeRoleMask::DATA, DeadlineMs(2))
    .unwrap();
  let router = ClusterRouter::new(n1, 16, view).unwrap();
  let client: KvRpcClient<PlatDriver, CountingKv> =
    KvRpcClient::new(router, CountingKv::new(), Duration::from_secs(2), 2);
  client.add_peer(n2, RpcClient::new(conn.clone()));

  // Duplicate mutating put with same idempotency key executes store.put exactly once.
  let idem_key = 0xfeed_face_0001;
  client
    .put_with_idem(b"k1".to_vec(), b"v1".to_vec(), 100, idem_key)
    .await
    .unwrap();
  client
    .put_with_idem(b"k1".to_vec(), b"v2".to_vec(), 100, idem_key)
    .await
    .unwrap();
  assert_eq!(put_cnt.get(), 1);
  assert_eq!(client.get(b"k1", 100).await.unwrap(), Some(b"v1".to_vec()));
  let status = client.query_idem(b"k1", 100, idem_key).await.unwrap();
  assert_eq!(status.state, IDEM_DONE_OK);

  // Pre-dispatch expired request (timeout_ms = Some(0)) executes zero side effects.
  let mut expired_stream = conn.open_bidi().unwrap();
  let req = KvPutReq {
    shard_id: 0,
    epoch: Some(1),
    key: b"expired".to_vec(),
    val: b"nope".to_vec(),
  };
  write_frame(
    &mut expired_stream,
    &RpcFrame::new(MsgKind::UnaryReq, SVC_KV, M_PUT, encode_msg(&req).unwrap())
      .with_timeout_ms(Some(0)),
    true,
  )
  .await
  .unwrap();
  let resp = read_frame(&mut expired_stream).await.unwrap().unwrap();
  assert_eq!(resp.kind, MsgKind::RespErr);
  assert_eq!(resp.err_code, ERR_DEADLINE_EXCEEDED);
  assert_eq!(put_cnt.get(), 1);
  assert!(srv.metrics().rejected_expired >= 1);

  // Closing connection zeroes task, stream, and byte counters.
  drop(expired_stream);
  drop(client);
  conn.close().await;
  sleep(Duration::from_millis(80)).await;
  let m = srv.metrics();
  assert_eq!(m.inflight_streams, 0);
  assert_eq!(m.queued_streams, 0);
  assert_eq!(m.inflight_bytes, 0);
  assert_eq!(m.active_conn_tasks, 0);
}

#[derive(Clone)]
struct SpyKv {
  inner: CountingKv,
  redirect_once: Rc<Cell<bool>>,
  hint: NodeId,
  delay_ms: u64,
}

impl KvLocalStore for SpyKv {
  async fn get(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    key: &[u8],
  ) -> Result<Option<Vec<u8>>, KvRpcErr> {
    if self.delay_ms > 0 {
      sleep(Duration::from_millis(self.delay_ms)).await;
    }
    if self.redirect_once.replace(false) {
      return Err(KvRpcErr::StaleEpoch {
        shard,
        expected: Epoch(2),
        hint_owner: Some(self.hint),
      });
    }
    self.inner.get(shard, epoch, key).await
  }

  async fn put(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    key: Vec<u8>,
    val: Vec<u8>,
  ) -> Result<(), KvRpcErr> {
    self.inner.put(shard, epoch, key, val).await
  }

  async fn delete(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    key: Vec<u8>,
  ) -> Result<(), KvRpcErr> {
    self.inner.delete(shard, epoch, key).await
  }

  async fn scan(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: &KvScanReq,
  ) -> Result<Vec<KvScanItem>, KvRpcErr> {
    self.inner.scan(shard, epoch, req).await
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
    ts: HlcTs,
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

type SeenMeta = Rc<RefCell<Vec<(Option<u64>, Option<u64>)>>>;

#[derive(Clone)]
struct BudgetSpyHandler {
  inner: KvRpcHandler<SpyKv>,
  seen: SeenMeta,
}

impl RpcHandler<PlatDriver> for BudgetSpyHandler {
  async fn handle(
    &self,
    ctx: CallCtx,
    first: RpcFrame,
    stream: PlainStream<PlatDriver>,
  ) -> RpcResult<()> {
    self
      .seen
      .borrow_mut()
      .push((first.timeout_ms, first.idem_key));
    self.inner.handle(ctx, first, stream).await
  }
}

#[hio::test]
async fn e02_retry_budget_never_resets_across_stale_epoch_hops() {
  let n1 = NodeId(1);
  let n2 = NodeId(2);
  let n3 = NodeId(3);

  let mut topo = TopoView::default();
  for id in [n2, n3] {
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
  let tmp_router = ClusterRouter::new(n1, 16, topo.clone()).unwrap();
  let key = b"retry-budget-key".to_vec();
  let shard = tmp_router.route(&key, DeadlineMs(100)).unwrap().shard;
  let v = topo.ver();
  topo
    .set_shard_override_at_ver(
      shard,
      OwnerOverride {
        owner: n2,
        epoch: Epoch(1),
        expire_ms: None,
        reason: OverrideReason::Failover,
      },
      v,
    )
    .unwrap();

  let ep2 = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 2)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let addr2 = ep2.local_addr().unwrap();
  let seen2 = Rc::new(RefCell::new(Vec::new()));
  let kv2 = SpyKv {
    inner: CountingKv::new(),
    redirect_once: Rc::new(Cell::new(true)),
    hint: n3,
    delay_ms: 25,
  };
  let srv2 = RpcServer::new(ep2);
  let h2 = BudgetSpyHandler {
    inner: KvRpcHandler::new(kv2),
    seen: Rc::clone(&seen2),
  };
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
  let seen3 = Rc::new(RefCell::new(Vec::new()));
  let kv3 = SpyKv {
    inner: CountingKv::new(),
    redirect_once: Rc::new(Cell::new(false)),
    hint: n3,
    delay_ms: 0,
  };
  kv3
    .inner
    .data
    .borrow_mut()
    .insert(key.clone(), b"from-n3".to_vec());
  let srv3 = RpcServer::new(ep3);
  let h3 = BudgetSpyHandler {
    inner: KvRpcHandler::new(kv3),
    seen: Rc::clone(&seen3),
  };
  let _t3 = spawn_local(async move {
    let _ = srv3.serve(h3).await;
  });

  let cli_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 1)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let c2 = RpcClient::new(cli_ep.connect(addr2).await.unwrap());
  let c3 = RpcClient::new(cli_ep.connect(addr3).await.unwrap());

  let client_a: KvRpcClient<PlatDriver, CountingKv> = KvRpcClient::new(
    ClusterRouter::new(n1, 16, topo.clone()).unwrap(),
    CountingKv::new(),
    Duration::from_millis(90),
    2,
  );
  client_a.add_peer(n2, c2.clone());
  client_a.add_peer(n3, c3.clone());

  assert_eq!(
    client_a.get(&key, 100).await.unwrap(),
    Some(b"from-n3".to_vec())
  );

  let (t1, t2) = {
    let b2 = seen2.borrow();
    let b3 = seen3.borrow();
    assert_eq!(b2.len(), 1);
    assert_eq!(b3.len(), 1);
    (
      b2[0].0.expect("attempt 1 timeout_ms"),
      b3[0].0.expect("attempt 2 timeout_ms"),
    )
  };
  assert!(t1 <= 90, "initial budget {t1} exceeded configured 90ms");
  assert!(
    t2 <= t1.saturating_sub(15),
    "retry timeout {t2}ms did not shrink from initial {t1}ms after 25ms hop"
  );

  // Separate client instances with the same local NodeId must generate distinct idem keys.
  let client_b: KvRpcClient<PlatDriver, CountingKv> = KvRpcClient::new(
    ClusterRouter::new(n1, 16, topo).unwrap(),
    CountingKv::new(),
    Duration::from_millis(90),
    2,
  );
  client_b.add_peer(n3, c3);
  seen3.borrow_mut().clear();
  let mut k_on_n3 = b"idem-k".to_vec();
  for i in 0..128 {
    let cand = format!("idem-k-{i}").into_bytes();
    if client_b.route_key(&cand, 100).unwrap().owner == n3 {
      k_on_n3 = cand;
      break;
    }
  }
  client_a
    .put(k_on_n3.clone(), b"v_a".to_vec(), 100)
    .await
    .unwrap();
  client_b.put(k_on_n3, b"v_b".to_vec(), 100).await.unwrap();
  let idems: Vec<u64> = seen3.borrow().iter().filter_map(|(_, k)| *k).collect();
  assert_eq!(idems.len(), 2);
  assert_ne!(idems[0], 0);
  assert_ne!(idems[0], idems[1]);
}
