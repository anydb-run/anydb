//! Regression tests ensuring fenced 2PC writes recover after short multipath
//! probes and transiently `CircuitOpen` open pools recover on idempotent RPCs.

use core::{cell::Cell, error::Error, time::Duration};
use std::{
  net::{IpAddr, Ipv4Addr, SocketAddr},
  rc::Rc,
};

use anydb_cluster_route::ClusterRouter;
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
use hio::{PlatDriver, current_net_core, spawn_local, time::sleep};
use hio_quic_plain::{
  DcidRoute, PathTelemetry, PlainCfg, PlainConn, PlainEndpoint, PlainMode, PlainStream,
};
use hio_rpc::{
  CallBudget, PathMeta, PathState, PlaneMask as RpcPlaneMask, RpcConn, RpcErr, RpcResult,
};
use hlc_clock::HlcTs;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

fn v4_loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

#[derive(Clone, Default)]
struct Delayed2pcStore {
  prep_delay: Rc<Cell<Duration>>,
  commit_delay: Rc<Cell<Duration>>,
  prep_calls: Rc<Cell<u32>>,
  commit_calls: Rc<Cell<u32>>,
}

impl KvLocalStore for Delayed2pcStore {
  async fn get(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    _key: &[u8],
  ) -> Result<Option<Vec<u8>>, KvRpcErr> {
    Ok(Some(b"ok".to_vec()))
  }

  async fn put(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    _key: Vec<u8>,
    _val: Vec<u8>,
  ) -> Result<(), KvRpcErr> {
    Ok(())
  }

  async fn delete(&self, s: ShardId, _e: Option<Epoch>, _k: Vec<u8>) -> Result<(), KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }

  async fn scan(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _r: &KvScanReq,
  ) -> Result<Vec<KvScanItem>, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }

  async fn txn_prepare(
    &self,
    _s: ShardId,
    _e: Option<Epoch>,
    _r: KvTxnPrepareReq,
  ) -> Result<KvTxnPrepareResp, KvRpcErr> {
    self.prep_calls.set(self.prep_calls.get() + 1);
    let delay = self.prep_delay.get();
    if !delay.is_zero() {
      sleep(delay).await;
    }
    Ok(KvTxnPrepareResp {
      observed_ms: 100,
      observed_log: 1,
    })
  }

  async fn txn_commit(
    &self,
    _s: ShardId,
    _e: Option<Epoch>,
    r: KvTxnCommitReq,
  ) -> Result<KvTxnCommitResp, KvRpcErr> {
    self.commit_calls.set(self.commit_calls.get() + 1);
    let delay = self.commit_delay.get();
    if !delay.is_zero() {
      sleep(delay).await;
    }
    Ok(KvTxnCommitResp {
      commit_ms: r.commit_ms,
      commit_log: r.commit_log,
    })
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

#[derive(Clone)]
struct FailOnceConn {
  addr: SocketAddr,
  inner: PlainConn<PlatDriver>,
  fail_next: Rc<Cell<bool>>,
  open_cnt: Rc<Cell<u32>>,
}

impl RpcConn for FailOnceConn {
  type Stream = PlainStream<PlatDriver>;

  fn open_bidi(&self) -> RpcResult<Self::Stream> {
    self.open_cnt.set(self.open_cnt.get() + 1);
    if self.fail_next.replace(false) {
      return Err(RpcErr::Timeout);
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

fn setup_router(srv_addr: SocketAddr) -> TestResult<(ClusterRouter, ShardId)> {
  let mut topo = TopoView::default();
  for id in [NodeId(1), NodeId(2)] {
    let addr = if id == NodeId(2) {
      srv_addr
    } else {
      v4_loopback()
    };
    topo.join_member(
      id,
      1,
      single_endpoint_set(addr, NetClass::Private, PlaneMask::ALL)?,
      NodeRoleMask::DATA,
      DeadlineMs(id.0),
    )?;
    topo.activate_member(id, 1, NodeRoleMask::DATA, DeadlineMs(id.0 + 10))?;
  }
  let probe = ClusterRouter::new(NodeId(1), 1, topo.clone())?;
  let shard = probe.shard_for_key(b"k")?;
  let ver = topo.ver();
  topo.set_shard_override_at_ver(
    shard,
    OwnerOverride {
      owner: NodeId(2),
      epoch: Epoch(1),
      expire_ms: None,
      reason: OverrideReason::Failover,
    },
    ver,
  )?;
  Ok((ClusterRouter::new(NodeId(1), 1, topo)?, shard))
}

fn bind_ep(seed: u8) -> TestResult<(PlainEndpoint<PlatDriver>, SocketAddr)> {
  let ep = PlainEndpoint::bind(
    current_net_core(),
    v4_loopback(),
    PlainCfg::new(DcidRoute::new(0, seed)).with_mode(PlainMode::Crc32c),
  )?;
  let addr = ep.local_addr()?;
  Ok((ep, addr))
}

#[hio::test]
async fn fenced_prepare_and_commit_recover_after_short_probe_under_latency() -> TestResult {
  let store = Delayed2pcStore::default();
  let (ep_a, addr_a) = bind_ep(61)?;
  let (ep_b, addr_b) = bind_ep(62)?;
  let s_a = store.clone();
  let s_b = store.clone();
  let _srv_a = spawn_local(async move {
    let _ = KvRpcServer::new(ep_a, s_a).serve().await;
  });
  let _srv_b = spawn_local(async move {
    let _ = KvRpcServer::new(ep_b, s_b).serve().await;
  });

  let (router, shard) = setup_router(addr_a)?;
  let client: KvRpcClient<PlatDriver, Delayed2pcStore> = KvRpcClient::new(
    router,
    Delayed2pcStore::default(),
    Duration::from_secs(2),
    2,
  );
  let (cli_ep, _) = bind_ep(63)?;
  let conn_a = cli_ep.connect(addr_a).await?;
  let conn_b = cli_ep.connect(addr_b).await?;
  let meta_a = PathMeta::new(addr_a)
    .with_planes(RpcPlaneMask::DATA)
    .with_nic_group(0)
    .with_weight(200);
  let meta_b = PathMeta::new(addr_b)
    .with_planes(RpcPlaneMask::DATA)
    .with_nic_group(0)
    .with_weight(100);
  let _ = client.add_peer_paths(NodeId(2), [(meta_a, conn_a), (meta_b, conn_b)]);

  // Warm RTT telemetry so `min_rtt_us <= 25_000` triggers the fast-failover probe gate.
  let _ = client.get(b"k", 1_000).await?;

  // 90ms exceeds the 55ms per-path split inside a 110ms 2-path probe budget.
  store.prep_delay.set(Duration::from_millis(90));
  store.commit_delay.set(Duration::from_millis(90));

  let budget = CallBudget::from_timeout(Duration::from_secs(2));
  let _ = client
    .txn_prepare_fenced(
      NodeId(2),
      shard,
      Epoch(1),
      KvTxnPrepareReq {
        shard_id: shard.0,
        epoch: Some(1),
        txn_id: 7,
        start_ms: 10,
        start_log: 0,
        primary_key: b"k".to_vec(),
        is_primary: true,
        lock_ttl_ms: 1_000,
        item_li: Vec::new(),
      },
      budget,
    )
    .await?;
  let _ = client
    .txn_commit_fenced(
      NodeId(2),
      shard,
      Epoch(1),
      KvTxnCommitReq {
        shard_id: shard.0,
        epoch: Some(1),
        txn_id: 7,
        start_ms: 10,
        start_log: 0,
        commit_ms: 120,
        commit_log: 1,
      },
      budget,
    )
    .await?;

  assert!(store.prep_calls.get() >= 1);
  assert!(store.commit_calls.get() >= 1);
  assert!(
    client.has_live_peer(NodeId(2)),
    "peer pool must remain live after fenced 2PC probe recovery under 90ms server latency"
  );
  Ok(())
}

#[hio::test]
async fn transient_all_circuit_open_recovers_on_fenced_2pc_rpc() -> TestResult {
  let store = Delayed2pcStore::default();
  let (ep_a, addr_a) = bind_ep(71)?;
  let (ep_b, addr_b) = bind_ep(72)?;
  let s_a = store.clone();
  let s_b = store.clone();
  let _srv_a = spawn_local(async move {
    let _ = KvRpcServer::new(ep_a, s_a).serve().await;
  });
  let _srv_b = spawn_local(async move {
    let _ = KvRpcServer::new(ep_b, s_b).serve().await;
  });

  let (router, shard) = setup_router(addr_a)?;
  let client: KvRpcClient<PlatDriver, Delayed2pcStore, FailOnceConn> = KvRpcClient::new(
    router,
    Delayed2pcStore::default(),
    Duration::from_secs(2),
    2,
  );
  let (cli_ep, _) = bind_ep(73)?;
  let fail_a = Rc::new(Cell::new(true));
  let fail_b = Rc::new(Cell::new(true));
  let open_a = Rc::new(Cell::new(0_u32));
  let open_b = Rc::new(Cell::new(0_u32));
  let conn_a = FailOnceConn {
    addr: addr_a,
    inner: cli_ep.connect(addr_a).await?,
    fail_next: Rc::clone(&fail_a),
    open_cnt: Rc::clone(&open_a),
  };
  let conn_b = FailOnceConn {
    addr: addr_b,
    inner: cli_ep.connect(addr_b).await?,
    fail_next: Rc::clone(&fail_b),
    open_cnt: Rc::clone(&open_b),
  };
  let meta_a = PathMeta::new(addr_a)
    .with_planes(RpcPlaneMask::DATA)
    .with_nic_group(0)
    .with_weight(200);
  let meta_b = PathMeta::new(addr_b)
    .with_planes(RpcPlaneMask::DATA)
    .with_nic_group(0)
    .with_weight(100);
  let _ = client.add_peer_paths(NodeId(2), [(meta_a, conn_a), (meta_b, conn_b)]);

  // First fenced call trips both paths into `CircuitOpen` while keeping the peer pool open.
  let first = client
    .txn_prepare_fenced(
      NodeId(2),
      shard,
      Epoch(1),
      KvTxnPrepareReq {
        shard_id: shard.0,
        epoch: Some(1),
        txn_id: 8,
        start_ms: 10,
        start_log: 0,
        primary_key: b"k".to_vec(),
        is_primary: true,
        lock_ttl_ms: 1_000,
        item_li: Vec::new(),
      },
      CallBudget::from_timeout(Duration::from_millis(120)),
    )
    .await;
  assert_eq!(first, Err(KvRpcErr::Timeout));
  let views = client.peer_slot_views(NodeId(2));
  assert!(
    views.iter().all(|v| v.state == PathState::CircuitOpen),
    "both paths should be transiently CircuitOpen: {views:?}"
  );

  // Subsequent fenced 2PC write sees `RpcErr::Closed` from `MultiPathRpcClient` on an open pool,
  // waits for half-open recovery, and succeeds instead of surfacing `RpcErr::Closed`.
  let _ = client
    .txn_prepare_fenced(
      NodeId(2),
      shard,
      Epoch(1),
      KvTxnPrepareReq {
        shard_id: shard.0,
        epoch: Some(1),
        txn_id: 9,
        start_ms: 10,
        start_log: 0,
        primary_key: b"k".to_vec(),
        is_primary: true,
        lock_ttl_ms: 1_000,
        item_li: Vec::new(),
      },
      CallBudget::from_timeout(Duration::from_secs(2)),
    )
    .await?;

  assert_eq!(store.prep_calls.get(), 1);
  assert!(client.has_live_peer(NodeId(2)));
  Ok(())
}
