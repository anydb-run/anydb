//! Regression tests for `GV4_11`: retry loop behavior is driven by structured
//! `TransportKind` values instead of string classification.

use core::{cell::Cell, time::Duration};
use std::{
  net::{IpAddr, Ipv4Addr, SocketAddr},
  rc::Rc,
  time::Instant,
};

use anydb_cluster_route::{ClusterRouter, RouteErr, RouteRetryErr, TransportKind};
use anydb_cluster_topo::{OverrideReason, OwnerOverride, TopoView, single_endpoint_set};
use anydb_kv_rpc::{
  ERR_INTERNAL, KvLocalStore, KvPollCdcReq, KvPollCdcResp, KvRpcClient, KvRpcErr, KvScanItem,
  KvScanReq, KvTxnAbortReq, KvTxnCommitReq, KvTxnCommitResp, KvTxnDeleteRangeReq,
  KvTxnDeleteRangeResp, KvTxnGetReq, KvTxnGetResp, KvTxnLockReq, KvTxnLockResp, KvTxnPrepareReq,
  KvTxnPrepareResp, KvTxnScanReq, KvTxnScanResp, KvTxnStatusReq, KvTxnStatusResp,
  KvTxnUnlockPessReq, KvTxnUnlockReq,
};
use anydb_spi_cluster::NodeRoleMask;
use anydb_spi_type::{DeadlineMs, Epoch, NetClass, NodeId, PlaneMask, ShardId};
use hio::PlatDriver;
use hio_quic_plain::{PathTelemetry, PlainStream};
use hio_rpc::{PathMeta, PlaneMask as RpcPlaneMask, RpcConn, RpcErr, RpcResult};
use hlc_clock::HlcTs;

struct UnusedStore;

impl KvLocalStore for UnusedStore {
  async fn get(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _k: &[u8],
  ) -> Result<Option<Vec<u8>>, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }

  async fn put(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _k: Vec<u8>,
    _v: Vec<u8>,
  ) -> Result<(), KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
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

#[derive(Clone)]
struct FailingConn {
  addr: SocketAddr,
  err: RpcErr,
  closed: bool,
  draining: bool,
  tripped: Rc<Cell<bool>>,
}

impl FailingConn {
  fn fresh(&self) -> Self {
    Self {
      addr: self.addr,
      err: self.err.clone(),
      closed: self.closed,
      draining: self.draining,
      tripped: Rc::new(Cell::new(false)),
    }
  }
}

impl RpcConn for FailingConn {
  type Stream = PlainStream<PlatDriver>;

  fn open_bidi(&self) -> RpcResult<Self::Stream> {
    if matches!(self.err, RpcErr::Closed | RpcErr::Draining) {
      self.tripped.set(true);
    }
    Err(self.err.clone())
  }

  fn is_peer_draining(&self) -> bool {
    self.draining || (self.tripped.get() && matches!(self.err, RpcErr::Draining))
  }

  fn is_closed(&self) -> bool {
    self.closed || (self.tripped.get() && matches!(self.err, RpcErr::Closed))
  }

  fn peer_addr(&self) -> SocketAddr {
    self.addr
  }

  fn telemetry(&self) -> PathTelemetry {
    PathTelemetry::default()
  }
}

#[derive(Clone, Copy)]
enum RefreshPolicy {
  None,
  ReadmitAlways,
  ReadmitEven,
}

enum Setup {
  NoPeer,
  ClosedPeer,
  Failing(RpcErr),
}

type TestClient = Rc<KvRpcClient<PlatDriver, UnusedStore, FailingConn>>;

fn remote_router() -> (ClusterRouter, Vec<u8>) {
  let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 9);
  let mut topo = TopoView::default();
  for id in [NodeId(1), NodeId(2)] {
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
  let key = b"gv4-11-retry-kind".to_vec();
  let probe = ClusterRouter::new(NodeId(1), 4, topo.clone()).unwrap();
  let shard = probe.shard_for_key(&key).unwrap();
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
  (ClusterRouter::new(NodeId(1), 4, topo).unwrap(), key)
}

fn new_client() -> (TestClient, Vec<u8>) {
  let (router, key) = remote_router();
  let client = Rc::new(
    KvRpcClient::<PlatDriver, UnusedStore, FailingConn>::new(
      router,
      UnusedStore,
      Duration::from_millis(500),
      2,
    )
    .with_topo_refresh_queue(),
  );
  (client, key)
}

fn start_refresher(
  client: &TestClient,
  conn: Option<FailingConn>,
  policy: RefreshPolicy,
) -> (Rc<Cell<u32>>, hio::JoinHandle<()>) {
  let refresh_cnt = Rc::new(Cell::new(0_u32));
  let c_ref = Rc::clone(client);
  let refresh_ref = Rc::clone(&refresh_cnt);
  let handle = hio::spawn_local(async move {
    while let Some((req_id, _)) = c_ref.next_topo_refresh().await {
      refresh_ref.set(refresh_ref.get() + 1);
      if let Some(conn) = &conn {
        let readd = match policy {
          RefreshPolicy::None => false,
          RefreshPolicy::ReadmitAlways => true,
          RefreshPolicy::ReadmitEven => refresh_ref.get() % 2 == 0,
        };
        if readd {
          let meta = PathMeta::new(conn.addr).with_planes(RpcPlaneMask::DATA);
          let _ = c_ref.add_peer_paths(NodeId(2), [(meta, conn.fresh())]);
        }
      }
      c_ref.finish_topo_refresh_snapshot(req_id, None);
    }
  });
  (refresh_cnt, handle)
}

#[hio::test]
async fn transport_kind_drives_retry_refresh_and_backoff() {
  let cases = [
    (
      "timeout",
      Setup::Failing(RpcErr::Timeout),
      RefreshPolicy::None,
      TransportKind::Timeout,
      1_u64,
      0_u32,
      0_u64,
    ),
    (
      "peer missing",
      Setup::NoPeer,
      RefreshPolicy::None,
      TransportKind::PeerMissing,
      3,
      4,
      30,
    ),
    (
      "peer closed",
      Setup::ClosedPeer,
      RefreshPolicy::ReadmitAlways,
      TransportKind::PeerClosed,
      3,
      4,
      30,
    ),
    (
      "connection closed",
      Setup::Failing(RpcErr::Closed),
      RefreshPolicy::ReadmitEven,
      TransportKind::ConnectionClosed,
      3,
      4,
      30,
    ),
    (
      "draining",
      Setup::Failing(RpcErr::Draining),
      RefreshPolicy::ReadmitEven,
      TransportKind::Draining,
      3,
      4,
      30,
    ),
    (
      "overloaded",
      Setup::Failing(RpcErr::Overloaded),
      RefreshPolicy::None,
      TransportKind::Overloaded,
      2,
      0,
      10,
    ),
    (
      "other",
      Setup::Failing(RpcErr::Transport("synthetic".into())),
      RefreshPolicy::None,
      TransportKind::Other,
      3,
      // Single-path Transport errors do not trip the breaker, so the post-backoff second refresh is skipped.
      2,
      30,
    ),
  ];
  for (name, setup, policy, want_kind, want_attempts, want_refresh, min_backoff_ms) in cases {
    let (client, key) = new_client();
    let conn = match setup {
      Setup::NoPeer => None,
      Setup::ClosedPeer => Some(FailingConn {
        addr: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 9),
        err: RpcErr::Closed,
        closed: true,
        draining: false,
        tripped: Rc::new(Cell::new(false)),
      }),
      Setup::Failing(err) => Some(FailingConn {
        addr: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 9),
        err,
        closed: false,
        draining: false,
        tripped: Rc::new(Cell::new(false)),
      }),
    };
    if let Some(conn) = &conn {
      let meta = PathMeta::new(conn.addr).with_planes(RpcPlaneMask::DATA);
      let _ = client.add_peer_paths(NodeId(2), [(meta, conn.clone())]);
    }
    let (refresh_cnt, _refresh_h) = start_refresher(&client, conn, policy);
    let started = Instant::now();
    let res = client.get(&key, 100).await;
    let elapsed = started.elapsed();
    assert_eq!(
      client.remote_rpc_cnt(),
      want_attempts,
      "attempts for {name}: {res:?}"
    );
    assert_eq!(
      refresh_cnt.get(),
      want_refresh,
      "topology refreshes for {name}: {res:?}"
    );
    if min_backoff_ms > 0 {
      assert!(
        elapsed >= Duration::from_millis(min_backoff_ms),
        "{name} must back off before retrying: {elapsed:?}"
      );
    }
    assert!(
      matches!(
        res,
        Err(RouteRetryErr::Route(RouteErr::Transport { kind, .. })) if kind == want_kind
      ),
      "unexpected result for {name}: {res:?}"
    );
    client.close_topo_refresh();
  }
}

#[hio::test]
async fn application_error_does_not_refresh_topology() {
  let (client, key) = new_client();
  let conn = FailingConn {
    addr: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 9),
    err: RpcErr::Status {
      code: ERR_INTERNAL,
      msg: "application failure".into(),
    },
    closed: false,
    draining: false,
    tripped: Rc::new(Cell::new(false)),
  };
  let meta = PathMeta::new(conn.addr).with_planes(RpcPlaneMask::DATA);
  let _ = client.add_peer_paths(NodeId(2), [(meta, conn.clone())]);
  let (refresh_cnt, _refresh_h) = start_refresher(&client, Some(conn), RefreshPolicy::None);
  let res = client.get(&key, 100).await;
  assert_eq!(client.remote_rpc_cnt(), 1);
  assert_eq!(refresh_cnt.get(), 0);
  assert!(
    matches![
      res,
      Err(RouteRetryErr::App(KvRpcErr::Internal(ref msg))) if msg.contains("application failure")
    ],
    "unexpected result: {res:?}"
  );
  client.close_topo_refresh();
}
