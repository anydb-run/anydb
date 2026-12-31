//! Regression tests for `GV3_45`: structured client transport kinds with zero English
//! substring probing, `RpcErr::Draining`, and missing-peer refresh/retry behavior.

use core::{
  cell::{Cell, RefCell},
  time::Duration,
};
use std::{
  net::{IpAddr, Ipv4Addr, SocketAddr},
  rc::Rc,
};

use anydb_cluster_route::{ClusterRouter, RouteRetryErr};
use anydb_cluster_topo::{OverrideReason, OwnerOverride, TopoView, single_endpoint_set};
use anydb_kv_rpc::{
  KvLocalStore, KvPollCdcReq, KvPollCdcResp, KvRpcClient, KvRpcErr, KvRpcServer, KvScanItem,
  KvScanReq, KvTxnAbortReq, KvTxnCommitReq, KvTxnCommitResp, KvTxnDeleteRangeReq,
  KvTxnDeleteRangeResp, KvTxnGetReq, KvTxnGetResp, KvTxnLockReq, KvTxnLockResp, KvTxnPrepareReq,
  KvTxnPrepareResp, KvTxnScanReq, KvTxnScanResp, KvTxnStatusReq, KvTxnStatusResp,
  KvTxnUnlockPessReq, KvTxnUnlockReq,
};
use anydb_spi_cluster::NodeRoleMask;
use anydb_spi_type::{DeadlineMs, Epoch, NetClass, NodeId, PlaneMask, ShardId};
use hio::{PlatDriver, current_net_core, spawn_local};
use hio_quic_plain::{
  DcidRoute, PathTelemetry, PlainCfg, PlainConn, PlainEndpoint, PlainMode, PlainStream,
};
use hio_rpc::{PathMeta, PlaneMask as RpcPlaneMask, RpcClient, RpcConn, RpcErr, RpcResult};
use hlc_clock::HlcTs;

fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

#[derive(Clone)]
struct TinyKv {
  val: Rc<RefCell<Option<Vec<u8>>>>,
  fail: Rc<RefCell<Option<KvRpcErr>>>,
  calls: Rc<Cell<u32>>,
}

impl TinyKv {
  fn new() -> Self {
    Self {
      val: Rc::new(RefCell::new(None)),
      fail: Rc::new(RefCell::new(None)),
      calls: Rc::new(Cell::new(0)),
    }
  }

  fn with_fail(err: KvRpcErr) -> Self {
    let kv = Self::new();
    *kv.fail.borrow_mut() = Some(err);
    kv
  }

  fn take_fail(&self) -> Option<KvRpcErr> {
    self.fail.borrow().clone()
  }
}

impl KvLocalStore for TinyKv {
  async fn get(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    _key: &[u8],
  ) -> Result<Option<Vec<u8>>, KvRpcErr> {
    self.calls.set(self.calls.get() + 1);
    if let Some(err) = self.take_fail() {
      return Err(err);
    }
    Ok(self.val.borrow().clone())
  }

  async fn put(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    _key: Vec<u8>,
    val: Vec<u8>,
  ) -> Result<(), KvRpcErr> {
    self.calls.set(self.calls.get() + 1);
    if let Some(err) = self.take_fail() {
      return Err(err);
    }
    *self.val.borrow_mut() = Some(val);
    Ok(())
  }

  async fn delete(&self, s: ShardId, _e: Option<Epoch>, _k: Vec<u8>) -> Result<(), KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }

  async fn scan(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _req: &KvScanReq,
  ) -> Result<Vec<KvScanItem>, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }

  async fn txn_prepare(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _req: KvTxnPrepareReq,
  ) -> Result<KvTxnPrepareResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }

  async fn txn_commit(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _req: KvTxnCommitReq,
  ) -> Result<KvTxnCommitResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }

  async fn txn_abort(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _req: KvTxnAbortReq,
  ) -> Result<(), KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }

  async fn txn_status(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _req: KvTxnStatusReq,
  ) -> Result<KvTxnStatusResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }

  async fn txn_unlock(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _req: KvTxnUnlockReq,
  ) -> Result<(), KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }

  async fn txn_get(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _req: KvTxnGetReq,
  ) -> Result<KvTxnGetResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }

  async fn txn_single_commit(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _req: KvTxnPrepareReq,
    _ts: HlcTs,
  ) -> Result<KvTxnCommitResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }

  async fn txn_scan(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _req: KvTxnScanReq,
  ) -> Result<KvTxnScanResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }

  async fn txn_lock(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _req: KvTxnLockReq,
    _d: Option<DeadlineMs>,
  ) -> Result<KvTxnLockResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }

  async fn txn_unlock_pess(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _req: KvTxnUnlockPessReq,
  ) -> Result<(), KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }

  async fn txn_delete_range(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _req: KvTxnDeleteRangeReq,
  ) -> Result<KvTxnDeleteRangeResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }

  async fn poll_cdc(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _req: KvPollCdcReq,
  ) -> Result<KvPollCdcResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }
}

#[derive(Clone)]
struct DrainingConn {
  addr: SocketAddr,
  inner: PlainConn<PlatDriver>,
  failing: Rc<Cell<bool>>,
  open_cnt: Rc<Cell<u32>>,
}

impl RpcConn for DrainingConn {
  type Stream = PlainStream<PlatDriver>;

  fn open_bidi(&self) -> RpcResult<Self::Stream> {
    self.open_cnt.set(self.open_cnt.get() + 1);
    if self.failing.get() {
      return Err(RpcErr::Draining);
    }
    RpcConn::open_bidi(&self.inner)
  }

  fn is_peer_draining(&self) -> bool {
    false
  }

  fn is_closed(&self) -> bool {
    RpcConn::is_closed(&self.inner)
  }

  fn peer_addr(&self) -> SocketAddr {
    self.addr
  }

  fn telemetry(&self) -> PathTelemetry {
    RpcConn::telemetry(&self.inner)
  }
}

fn remote_topo(srv_addr: SocketAddr, key: &[u8]) -> TopoView {
  let mut topo = TopoView::default();
  for id in [NodeId(1), NodeId(2)] {
    let addr = if id == NodeId(2) {
      srv_addr
    } else {
      loopback()
    };
    topo
      .join_member(
        id,
        1,
        single_endpoint_set(addr, NetClass::Private, PlaneMask::ALL).unwrap(),
        NodeRoleMask::DATA,
        DeadlineMs(id.0),
      )
      .unwrap();
    topo
      .activate_member(id, 1, NodeRoleMask::DATA, DeadlineMs(id.0 + 10))
      .unwrap();
  }
  let probe = ClusterRouter::new(NodeId(1), 4, topo.clone()).unwrap();
  let shard = probe.shard_for_key(key).unwrap();
  let ver = topo.ver();
  topo
    .set_shard_override_at_ver(
      shard,
      OwnerOverride {
        owner: NodeId(2),
        epoch: Epoch(1),
        expire_ms: None,
        reason: OverrideReason::Failover,
      },
      ver,
    )
    .unwrap();
  topo
}

fn bind_server() -> (PlainEndpoint<PlatDriver>, SocketAddr) {
  let ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 45)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let addr = ep.local_addr().unwrap();
  (ep, addr)
}

#[test]
fn client_transport_classification_uses_no_english_substring_probe() {
  let sources = [
    include_str!("../src/client.rs"),
    include_str!("../src/client/peers.rs"),
    include_str!("../src/client/err.rs"),
  ];
  for src in sources {
    assert!(!src.contains("msg.contains("));
    assert!(!src.contains("is_transient_transport_msg"));
    assert!(!src.contains("contains(\"missing peer\")"));
    assert!(!src.contains("contains(\"connection closed\")"));
  }
}

#[hio::test]
async fn draining_rpc_error_triggers_topo_refresh_and_retry() {
  let (srv_ep, srv_addr) = bind_server();
  let srv_store = TinyKv::new();
  let srv = KvRpcServer::new(srv_ep, srv_store);
  let _srv_h = spawn_local(async move {
    let _ = srv.serve().await;
  });
  let key = b"gv3-45-draining".to_vec();
  let topo = remote_topo(srv_addr, &key);
  let cli_ep = Rc::new(
    PlainEndpoint::bind(
      current_net_core(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, 145)).with_mode(PlainMode::Crc32c),
    )
    .unwrap(),
  );
  let plain = cli_ep.connect(srv_addr).await.unwrap();
  let failing = Rc::new(Cell::new(true));
  let open_cnt = Rc::new(Cell::new(0_u32));
  let conn = DrainingConn {
    addr: srv_addr,
    inner: plain,
    failing: Rc::clone(&failing),
    open_cnt: Rc::clone(&open_cnt),
  };
  let client: Rc<KvRpcClient<PlatDriver, TinyKv, DrainingConn>> = Rc::new(
    KvRpcClient::new(
      ClusterRouter::new(NodeId(1), 4, topo.clone()).unwrap(),
      TinyKv::new(),
      Duration::from_secs(2),
      2,
    )
    .with_topo_refresh_queue(),
  );
  let meta = PathMeta::new(srv_addr).with_planes(RpcPlaneMask::DATA);
  let _ = client.add_peer_paths(NodeId(2), [(meta, conn.clone())]);
  assert!(client.has_live_peer(NodeId(2)));

  let refresh_cnt = Rc::new(Cell::new(0_u32));
  let c_ref = Rc::clone(&client);
  let conn_ref = conn.clone();
  let snap = topo.snapshot();
  let refresh_ref = Rc::clone(&refresh_cnt);
  let _refresh_h = spawn_local(async move {
    while let Some((req_id, _)) = c_ref.next_topo_refresh().await {
      refresh_ref.set(refresh_ref.get() + 1);
      failing.set(false);
      let _ = c_ref.add_peer_paths(NodeId(2), [(meta, conn_ref.clone())]);
      c_ref.finish_topo_refresh_snapshot(req_id, Some(snap.clone()));
    }
  });

  client
    .put(key.clone(), b"after-draining".to_vec(), 1_000)
    .await
    .expect("Draining must trigger topology refresh and retry");
  assert_eq!(refresh_cnt.get(), 1);
  assert!(open_cnt.get() >= 2);
  assert_eq!(
    client.get(&key, 1_001).await.unwrap(),
    Some(b"after-draining".to_vec())
  );
  client.close_topo_refresh();
}

#[hio::test]
async fn missing_peer_triggers_topo_refresh_and_retry() {
  let (srv_ep, srv_addr) = bind_server();
  let srv = KvRpcServer::new(srv_ep, TinyKv::new());
  let _srv_h = spawn_local(async move {
    let _ = srv.serve().await;
  });
  let key = b"gv3-45-missing-peer".to_vec();
  let topo = remote_topo(srv_addr, &key);
  let cli_ep = Rc::new(
    PlainEndpoint::bind(
      current_net_core(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, 146)).with_mode(PlainMode::Crc32c),
    )
    .unwrap(),
  );
  let client: Rc<KvRpcClient<PlatDriver, TinyKv>> = Rc::new(
    KvRpcClient::new(
      ClusterRouter::new(NodeId(1), 4, topo.clone()).unwrap(),
      TinyKv::new(),
      Duration::from_secs(2),
      2,
    )
    .with_topo_refresh_queue(),
  );
  assert!(!client.has_peer(NodeId(2)));

  let refresh_cnt = Rc::new(Cell::new(0_u32));
  let c_ref = Rc::clone(&client);
  let ep_ref = Rc::clone(&cli_ep);
  let snap = topo.snapshot();
  let refresh_ref = Rc::clone(&refresh_cnt);
  let _refresh_h = spawn_local(async move {
    while let Some((req_id, _)) = c_ref.next_topo_refresh().await {
      refresh_ref.set(refresh_ref.get() + 1);
      if let Ok(conn) = ep_ref.connect(srv_addr).await {
        c_ref.add_peer(NodeId(2), RpcClient::new(conn));
      }
      c_ref.finish_topo_refresh_snapshot(req_id, Some(snap.clone()));
    }
  });

  client
    .put(key.clone(), b"after-connect".to_vec(), 1_000)
    .await
    .expect("missing peer must trigger topology refresh and retry");
  assert_eq!(refresh_cnt.get(), 1);
  assert!(client.has_live_peer(NodeId(2)));
  assert_eq!(
    client.get(&key, 1_001).await.unwrap(),
    Some(b"after-connect".to_vec())
  );
  client.close_topo_refresh();
}

#[hio::test]
async fn deceptive_english_text_does_not_trigger_transport_refresh() {
  let (srv_ep, srv_addr) = bind_server();
  let srv_store = TinyKv::with_fail(KvRpcErr::Internal(Box::from(
    "missing peer connection closed",
  )));
  let srv = KvRpcServer::new(srv_ep, srv_store.clone());
  let _srv_h = spawn_local(async move {
    let _ = srv.serve().await;
  });
  let key = b"gv3-45-deceptive".to_vec();
  let topo = remote_topo(srv_addr, &key);
  let cli_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 147)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let client = KvRpcClient::new(
    ClusterRouter::new(NodeId(1), 4, topo).unwrap(),
    TinyKv::new(),
    Duration::from_secs(2),
    2,
  )
  .with_topo_refresh_queue();
  client.add_peer(
    NodeId(2),
    RpcClient::new(cli_ep.connect(srv_addr).await.unwrap()),
  );

  let err = client
    .get(&key, 1_000)
    .await
    .expect_err("application error must fail immediately");
  assert!(
    matches!(
      err,
      RouteRetryErr::App(KvRpcErr::Internal(ref msg)) if msg.contains("missing peer")
    ),
    "unexpected error: {err:?}"
  );
  assert_eq!(srv_store.calls.get(), 1);
  assert_eq!(client.pending_topo_refresh_cnt(), (0, 0));
  client.close_topo_refresh();
}
