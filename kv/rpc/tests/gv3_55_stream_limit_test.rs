//! Regression tests for `GV3_55`: QUIC `StreamLimit` maps to a structured stream-limit
//! error, stream-limit never refreshes topology or trips healthy path circuits, and
//! retries stay bounded while `Overloaded` keeps its circuit-breaker semantics.

use core::{
  cell::{Cell, RefCell},
  future,
  time::Duration,
};
use std::{
  net::{IpAddr, Ipv4Addr, SocketAddr},
  rc::Rc,
};

use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{OverrideReason, OwnerOverride, TopoView, single_endpoint_set};
use anydb_kv_rpc::{
  KV_WIRE_VERSION, KvCoverageMember, KvLocalStore, KvPollCdcReq, KvPollCdcResp, KvReaderRegReq,
  KvRpcClient, KvRpcErr, KvRpcServer, KvScanItem, KvScanReq, KvTxnAbortReq, KvTxnCommitReq,
  KvTxnCommitResp, KvTxnDeleteRangeReq, KvTxnDeleteRangeResp, KvTxnGetReq, KvTxnGetResp,
  KvTxnLockReq, KvTxnLockResp, KvTxnPrepareReq, KvTxnPrepareResp, KvTxnScanReq, KvTxnScanResp,
  KvTxnStatusReq, KvTxnStatusResp, KvTxnUnlockPessReq, KvTxnUnlockReq,
};
use anydb_spi_cluster::NodeRoleMask;
use anydb_spi_type::{DeadlineMs, Epoch, NetClass, NodeId, PlaneMask, ShardId};
use hio::{PlatDriver, current_net_core, spawn_local};
use hio_quic_plain::{
  DcidRoute, PathTelemetry, PlainCfg, PlainConn, PlainEndpoint, PlainMode, PlainStream,
};
use hio_rpc::{PathMeta, PathState, PlaneMask as RpcPlaneMask, RpcConn, RpcErr, RpcResult};
use hlc_clock::HlcTs;

fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

#[derive(Clone)]
struct TinyKv {
  val: Rc<RefCell<Option<Vec<u8>>>>,
}

impl TinyKv {
  fn new() -> Self {
    Self {
      val: Rc::new(RefCell::new(None)),
    }
  }
}

impl KvLocalStore for TinyKv {
  async fn get(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    _key: &[u8],
  ) -> Result<Option<Vec<u8>>, KvRpcErr> {
    Ok(self.val.borrow().clone())
  }

  async fn put(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    _key: Vec<u8>,
    val: Vec<u8>,
  ) -> Result<(), KvRpcErr> {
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
struct OverloadConn {
  addr: SocketAddr,
  inner: PlainConn<PlatDriver>,
  overloaded: Rc<Cell<bool>>,
  stream_limit: bool,
  open_cnt: Rc<Cell<u32>>,
}

impl RpcConn for OverloadConn {
  type Stream = PlainStream<PlatDriver>;

  fn open_bidi(&self) -> RpcResult<Self::Stream> {
    self.open_cnt.set(self.open_cnt.get() + 1);
    if self.overloaded.get() {
      return Err(if self.stream_limit {
        RpcErr::StreamLimit
      } else {
        RpcErr::Overloaded
      });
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

fn bind_server(seed: u8) -> Option<(PlainEndpoint<PlatDriver>, SocketAddr)> {
  let ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, seed)).with_mode(PlainMode::Crc32c),
  )
  .ok()?;
  let addr = ep.local_addr().ok()?;
  Some((ep, addr))
}

fn remote_topo(srv_addr: SocketAddr, key: &[u8]) -> TopoView {
  let mut topo = TopoView::default();
  for id in [NodeId(1), NodeId(2)] {
    let addr = if id == NodeId(2) {
      srv_addr
    } else {
      loopback()
    };
    let Ok(endpoints) = single_endpoint_set(addr, NetClass::Private, PlaneMask::ALL) else {
      return topo;
    };
    let _ = topo.join_member(id, 1, endpoints, NodeRoleMask::DATA, DeadlineMs(id.0));
    let _ = topo.activate_member(id, 1, NodeRoleMask::DATA, DeadlineMs(id.0 + 10));
  }
  let Ok(probe) = ClusterRouter::new(NodeId(1), 4, topo.clone()) else {
    return topo;
  };
  let Ok(shard) = probe.shard_for_key(key) else {
    return topo;
  };
  let ver = topo.ver();
  let _ = topo.set_shard_override_at_ver(
    shard,
    OwnerOverride {
      owner: NodeId(2),
      epoch: Epoch(1),
      expire_ms: None,
      reason: OverrideReason::Failover,
    },
    ver,
  );
  topo
}

fn bind_client(seed: u8) -> Option<PlainEndpoint<PlatDriver>> {
  PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, seed)).with_mode(PlainMode::Crc32c),
  )
  .ok()
}

#[hio::test]
async fn quic_stream_limit_maps_to_stream_limit() {
  let Ok(srv_ep) = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 151))
      .with_mode(PlainMode::Crc32c)
      .with_max_streams_bidi(1),
  ) else {
    return;
  };
  let Ok(srv_addr) = srv_ep.local_addr() else {
    return;
  };
  let _srv = spawn_local(async move {
    if let Ok(conn) = srv_ep.accept().await {
      let _keep = conn;
      future::pending::<()>().await;
    }
  });
  let Some(cli_ep) = bind_client(152) else {
    return;
  };
  let Ok(conn) = cli_ep.connect(srv_addr).await else {
    return;
  };
  let first = RpcConn::open_bidi(&conn);
  assert!(first.is_ok(), "first stream must open under limit one");
  let _held = first.ok();
  let err = RpcConn::open_bidi(&conn).err();
  assert_eq!(err, Some(RpcErr::StreamLimit));
  assert!(!matches!(err, Some(RpcErr::Transport(_))));
}

#[hio::test]
async fn single_path_overload_skips_refresh_and_bounds_attempts() {
  let store = TinyKv::new();
  let Some((srv_ep, srv_addr)) = bind_server(153) else {
    return;
  };
  let srv = KvRpcServer::new(srv_ep, store.clone());
  let _srv_h = spawn_local(async move {
    let _ = srv.serve().await;
  });
  let key = b"gv3-55-overload".to_vec();
  let topo = remote_topo(srv_addr, &key);
  let Ok(router) = ClusterRouter::new(NodeId(1), 4, topo.clone()) else {
    return;
  };
  let Some(cli_ep) = bind_client(154) else {
    return;
  };
  let Ok(plain) = cli_ep.connect(srv_addr).await else {
    return;
  };
  let overloaded = Rc::new(Cell::new(true));
  let open_cnt = Rc::new(Cell::new(0_u32));
  let conn = OverloadConn {
    addr: srv_addr,
    inner: plain,
    overloaded: Rc::clone(&overloaded),
    stream_limit: true,
    open_cnt: Rc::clone(&open_cnt),
  };
  let client: Rc<KvRpcClient<PlatDriver, TinyKv, OverloadConn>> = Rc::new(
    KvRpcClient::new(router, TinyKv::new(), Duration::from_secs(2), 8).with_topo_refresh_queue(),
  );
  let meta = PathMeta::new(srv_addr).with_planes(RpcPlaneMask::DATA);
  let _ = client.add_peer_paths(NodeId(2), [(meta, conn)]);
  assert!(client.has_live_peer(NodeId(2)));

  let refresh_cnt = Rc::new(Cell::new(0_u32));
  let c_ref = Rc::clone(&client);
  let snap = topo.snapshot();
  let refresh_ref = Rc::clone(&refresh_cnt);
  let _refresh_h = spawn_local(async move {
    while let Some((req_id, _)) = c_ref.next_topo_refresh().await {
      refresh_ref.set(refresh_ref.get() + 1);
      c_ref.finish_topo_refresh_snapshot(req_id, Some(snap.clone()));
    }
  });

  let res = client.put(key.clone(), b"blocked".to_vec(), 1_000).await;
  assert!(
    res.is_err(),
    "overloaded peer must fail instead of storming"
  );
  let msg = res.err().map_or_else(String::new, |err| err.to_string());
  assert!(msg.contains("rpc overloaded"), "unexpected error: {msg}");
  assert_eq!(refresh_cnt.get(), 0);
  assert_eq!(client.pending_topo_refresh_cnt(), (0, 0));
  assert!(client.has_peer(NodeId(2)));
  assert!(client.has_live_peer(NodeId(2)));
  let calls = open_cnt.get();
  assert!((1..=2).contains(&calls), "bounded overload calls: {calls}");
  client.close_topo_refresh();
}

#[hio::test]
async fn reader_register_overload_is_bounded_without_refresh() {
  let store = TinyKv::new();
  let Some((srv_ep, srv_addr)) = bind_server(155) else {
    return;
  };
  let srv = KvRpcServer::new(srv_ep, store);
  let _srv_h = spawn_local(async move {
    let _ = srv.serve().await;
  });
  let key = b"gv3-55-reader".to_vec();
  let topo = remote_topo(srv_addr, &key);
  let Ok(router) = ClusterRouter::new(NodeId(1), 4, topo.clone()) else {
    return;
  };
  let Some(cli_ep) = bind_client(156) else {
    return;
  };
  let Ok(plain) = cli_ep.connect(srv_addr).await else {
    return;
  };
  let overloaded = Rc::new(Cell::new(true));
  let open_cnt = Rc::new(Cell::new(0_u32));
  let conn = OverloadConn {
    addr: srv_addr,
    inner: plain,
    overloaded: Rc::clone(&overloaded),
    stream_limit: true,
    open_cnt: Rc::clone(&open_cnt),
  };
  let client: Rc<KvRpcClient<PlatDriver, TinyKv, OverloadConn>> = Rc::new(
    KvRpcClient::new(router, TinyKv::new(), Duration::from_secs(2), 8).with_topo_refresh_queue(),
  );
  let meta = PathMeta::new(srv_addr).with_planes(RpcPlaneMask::DATA);
  let _ = client.add_peer_paths(NodeId(2), [(meta, conn)]);

  let refresh_cnt = Rc::new(Cell::new(0_u32));
  let c_ref = Rc::clone(&client);
  let snap = topo.snapshot();
  let refresh_ref = Rc::clone(&refresh_cnt);
  let _refresh_h = spawn_local(async move {
    while let Some((req_id, _)) = c_ref.next_topo_refresh().await {
      refresh_ref.set(refresh_ref.get() + 1);
      c_ref.finish_topo_refresh_snapshot(req_id, Some(snap.clone()));
    }
  });

  let Ok(target) = client.route_key(&key, 1_500) else {
    return;
  };
  let Ok(budget) = client.call_budget(None) else {
    return;
  };
  let req = KvReaderRegReq {
    wire_ver: KV_WIRE_VERSION,
    shard_id: target.shard.0,
    epoch: target.shard_epoch.map(|e| e.0),
    reader_id: 7,
    member: KvCoverageMember {
      node_id: 1,
      core_id: 0,
      keyspace_id: 0,
    },
    read_ms: 1_000,
    read_log: 0,
    ttl_ms: 5_000,
  };
  let res = client
    .reader_register_shard_with_budget(target, req, budget, 1_500)
    .await;
  assert!(res.is_err(), "reader register overload must fail bounded");
  let msg = res.err().map_or_else(String::new, |err| err.to_string());
  assert!(msg.contains("rpc overloaded"), "unexpected error: {msg}");
  assert_eq!(refresh_cnt.get(), 0);
  assert!(client.has_live_peer(NodeId(2)));
  let calls = open_cnt.get();
  assert!((1..=2).contains(&calls), "bounded reader calls: {calls}");
  client.close_topo_refresh();
}

#[hio::test]
async fn multipath_overload_switches_to_idle_healthy_path() {
  let store = TinyKv::new();
  let Some((srv1_ep, addr1)) = bind_server(157) else {
    return;
  };
  let srv1 = KvRpcServer::new(srv1_ep, store.clone());
  let _srv1_h = spawn_local(async move {
    let _ = srv1.serve().await;
  });
  let Some((srv2_ep, addr2)) = bind_server(158) else {
    return;
  };
  let srv2 = KvRpcServer::new(srv2_ep, store.clone());
  let _srv2_h = spawn_local(async move {
    let _ = srv2.serve().await;
  });
  let key = b"gv3-55-multipath".to_vec();
  let topo = remote_topo(addr1, &key);
  let Ok(router) = ClusterRouter::new(NodeId(1), 4, topo.clone()) else {
    return;
  };
  let Some(cli_ep1) = bind_client(159) else {
    return;
  };
  let Some(cli_ep2) = bind_client(160) else {
    return;
  };
  let Ok(plain1) = cli_ep1.connect(addr1).await else {
    return;
  };
  let Ok(plain2) = cli_ep2.connect(addr2).await else {
    return;
  };
  let open1 = Rc::new(Cell::new(0_u32));
  let open2 = Rc::new(Cell::new(0_u32));
  let conn1 = OverloadConn {
    addr: addr1,
    inner: plain1,
    overloaded: Rc::new(Cell::new(true)),
    stream_limit: true,
    open_cnt: Rc::clone(&open1),
  };
  let conn2 = OverloadConn {
    addr: addr2,
    inner: plain2,
    overloaded: Rc::new(Cell::new(false)),
    stream_limit: true,
    open_cnt: Rc::clone(&open2),
  };
  let client: Rc<KvRpcClient<PlatDriver, TinyKv, OverloadConn>> = Rc::new(KvRpcClient::new(
    router,
    TinyKv::new(),
    Duration::from_secs(2),
    8,
  ));
  let meta1 = PathMeta::new(addr1).with_planes(RpcPlaneMask::DATA);
  let meta2 = PathMeta::new(addr2).with_planes(RpcPlaneMask::DATA);
  let _ = client.add_peer_paths(NodeId(2), [(meta1, conn1), (meta2, conn2)]);
  assert!(client.has_live_peer(NodeId(2)));

  let res = client.put(key.clone(), b"switched".to_vec(), 2_000).await;
  assert!(res.is_ok(), "must switch to idle healthy path: {res:?}");
  assert_eq!(store.val.borrow().as_deref(), Some(b"switched".as_slice()));
  assert_eq!(open1.get(), 1);
  assert_eq!(open2.get(), 1);
  let views = client.peer_slot_views(NodeId(2));
  assert_eq!(views.len(), 2);
  let overloaded_view = views.iter().find(|view| view.meta.addr == addr1);
  assert!(
    overloaded_view.is_some_and(|view| view.state != PathState::CircuitOpen),
    "overloaded healthy path must not trip its circuit"
  );
  assert!(client.has_live_peer(NodeId(2)));
}

#[hio::test]
async fn multipath_overloaded_still_trips_path_circuit() {
  let store = TinyKv::new();
  let Some((srv1_ep, addr1)) = bind_server(161) else {
    return;
  };
  let srv1 = KvRpcServer::new(srv1_ep, store.clone());
  let _srv1_h = spawn_local(async move {
    let _ = srv1.serve().await;
  });
  let Some((srv2_ep, addr2)) = bind_server(162) else {
    return;
  };
  let srv2 = KvRpcServer::new(srv2_ep, store.clone());
  let _srv2_h = spawn_local(async move {
    let _ = srv2.serve().await;
  });
  let key = b"gv3-55-overloaded-circuit".to_vec();
  let topo = remote_topo(addr1, &key);
  let Ok(router) = ClusterRouter::new(NodeId(1), 4, topo.clone()) else {
    return;
  };
  let Some(cli_ep1) = bind_client(163) else {
    return;
  };
  let Some(cli_ep2) = bind_client(164) else {
    return;
  };
  let Ok(plain1) = cli_ep1.connect(addr1).await else {
    return;
  };
  let Ok(plain2) = cli_ep2.connect(addr2).await else {
    return;
  };
  let open1 = Rc::new(Cell::new(0_u32));
  let open2 = Rc::new(Cell::new(0_u32));
  let conn1 = OverloadConn {
    addr: addr1,
    inner: plain1,
    overloaded: Rc::new(Cell::new(true)),
    stream_limit: false,
    open_cnt: Rc::clone(&open1),
  };
  let conn2 = OverloadConn {
    addr: addr2,
    inner: plain2,
    overloaded: Rc::new(Cell::new(false)),
    stream_limit: false,
    open_cnt: Rc::clone(&open2),
  };
  let client: Rc<KvRpcClient<PlatDriver, TinyKv, OverloadConn>> = Rc::new(KvRpcClient::new(
    router,
    TinyKv::new(),
    Duration::from_secs(2),
    8,
  ));
  let meta1 = PathMeta::new(addr1).with_planes(RpcPlaneMask::DATA);
  let meta2 = PathMeta::new(addr2).with_planes(RpcPlaneMask::DATA);
  let _ = client.add_peer_paths(NodeId(2), [(meta1, conn1), (meta2, conn2)]);

  let res = client.put(key.clone(), b"failover".to_vec(), 2_000).await;
  assert!(res.is_ok(), "healthy path must still serve: {res:?}");
  assert_eq!(store.val.borrow().as_deref(), Some(b"failover".as_slice()));
  assert_eq!(open1.get(), 1);
  assert_eq!(open2.get(), 1);
  let views = client.peer_slot_views(NodeId(2));
  let overloaded_view = views.iter().find(|view| view.meta.addr == addr1);
  assert!(
    overloaded_view.is_some_and(|view| view.state == PathState::CircuitOpen),
    "Overloaded must still count as a path failure and trip its circuit"
  );
  assert!(client.has_live_peer(NodeId(2)));
}
