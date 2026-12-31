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
  ERR_UNAVAILABLE, KvLocalStore, KvPollCdcReq, KvPollCdcResp, KvRpcClient, KvRpcErr, KvRpcServer,
  KvScanItem, KvScanReq, KvTxnAbortReq, KvTxnCommitReq, KvTxnCommitResp, KvTxnDeleteRangeReq,
  KvTxnDeleteRangeResp, KvTxnGetReq, KvTxnGetResp, KvTxnLockReq, KvTxnLockResp, KvTxnPrepareReq,
  KvTxnPrepareResp, KvTxnScanReq, KvTxnScanResp, KvTxnStatusReq, KvTxnStatusResp,
  KvTxnUnlockPessReq, KvTxnUnlockReq, decode_err, encode_err, map_kv_to_rpc_err, map_rpc_to_kv_err,
};
use anydb_spi_cluster::NodeRoleMask;
use anydb_spi_kv::KvErr;
use anydb_spi_type::{DeadlineMs, Epoch, NetClass, NodeId, PlaneMask, ShardId};
use hio::{current_net_core, spawn_local, time::sleep};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_rpc::{PathMeta, PlaneMask as RpcPlaneMask, RpcClient};
use hlc_clock::HlcTs;

fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

#[derive(Clone)]
struct MockUnavailableStore {
  fail_once: Rc<Cell<bool>>,
  calls: Rc<Cell<u32>>,
  vals: Rc<RefCell<Vec<Vec<u8>>>>,
}

impl MockUnavailableStore {
  fn new(fail_once: bool) -> Self {
    Self {
      fail_once: Rc::new(Cell::new(fail_once)),
      calls: Rc::new(Cell::new(0)),
      vals: Rc::new(RefCell::new(Vec::new())),
    }
  }
}

impl KvLocalStore for MockUnavailableStore {
  async fn get(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    _key: &[u8],
  ) -> Result<Option<Vec<u8>>, KvRpcErr> {
    self.calls.set(self.calls.get() + 1);
    if self.fail_once.replace(false) {
      return Err(KvRpcErr::Unavailable(Box::from("quorum unavailable")));
    }
    Ok(self.vals.borrow().last().cloned())
  }

  async fn put(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    _key: Vec<u8>,
    val: Vec<u8>,
  ) -> Result<(), KvRpcErr> {
    self.calls.set(self.calls.get() + 1);
    if self.fail_once.replace(false) {
      return Err(KvRpcErr::Unavailable(Box::from(
        "shard acquire unavailable",
      )));
    }
    self.vals.borrow_mut().push(val);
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

#[test]
fn unknown_commit_survives_the_wire_without_becoming_retryable() {
  let (code, msg) = encode_err(&map_kv_to_rpc_err(KvErr::Undetermined));
  assert_eq!(code, anydb_kv_rpc::ERR_UNDETERMINED);
  let err = map_rpc_to_kv_err(decode_err(code, &msg), Epoch(0));
  assert_eq!(err, KvErr::Undetermined);
  assert_eq!(err.sqlstate(), "08007");
  assert!(!err.is_retryable());
}

#[test]
fn unavailable_err_wire_roundtrip_and_spi_mapping() {
  let err = KvRpcErr::Unavailable(Box::from("quorum unavailable"));
  let (code, msg) = encode_err(&err);
  assert_eq!(code, ERR_UNAVAILABLE);
  assert_eq!(decode_err(code, &msg), err);
  assert_eq!(
    map_rpc_to_kv_err(err.clone(), Epoch(0)),
    KvErr::Unavailable(Box::from("quorum unavailable"))
  );
  assert_eq!(
    map_kv_to_rpc_err(KvErr::Unavailable(Box::from("quorum unavailable"))),
    err
  );
}

#[hio::test]
async fn r4_idle_closed_peer_evicted_and_reconnected_via_topo_refresh() {
  let srv_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 2))
      .with_mode(PlainMode::Crc32c)
      .with_idle_timeout(Duration::from_millis(80)),
  )
  .unwrap();
  let srv_addr = srv_ep.local_addr().unwrap();
  let store2 = MockUnavailableStore::new(false);
  let srv = KvRpcServer::new(srv_ep, store2.clone());
  let _srv_h = spawn_local(async move {
    let _ = srv.serve().await;
  });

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
  let key = b"r4-idle-key".to_vec();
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

  let cli_ep = Rc::new(
    PlainEndpoint::bind(
      current_net_core(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, 99))
        .with_mode(PlainMode::Crc32c)
        .with_idle_timeout(Duration::from_millis(80)),
    )
    .unwrap(),
  );
  let client: Rc<KvRpcClient<_, _>> = Rc::new(
    KvRpcClient::new(
      ClusterRouter::new(NodeId(1), 4, topo.clone()).unwrap(),
      MockUnavailableStore::new(false),
      Duration::from_secs(2),
      2,
    )
    .with_topo_refresh_queue(),
  );
  let dead_rpc = RpcClient::new(cli_ep.connect(srv_addr).await.unwrap());
  client.add_peer(NodeId(2), dead_rpc.clone());
  assert!(client.has_live_peer(NodeId(2)));

  // Wait for QUIC idle timeout so `dead_rpc.is_closed()` flips to true while still in `peer_map`.
  sleep(Duration::from_millis(200)).await;
  assert!(dead_rpc.is_closed());
  assert!(!client.has_live_peer(NodeId(2)));
  let meta = PathMeta::new(srv_addr).with_planes(RpcPlaneMask::DATA);
  assert_eq!(client.missing_peer_paths(NodeId(2), &[meta]), vec![meta]);

  // Background refresh task reconnects Node 2 upon refresh signal (same TopoVer).
  let c_ref = Rc::clone(&client);
  let ep_ref = Rc::clone(&cli_ep);
  let snap_ref = topo.snapshot();
  let _ref_h = spawn_local(async move {
    while let Some((req_id, _)) = c_ref.next_topo_refresh().await {
      if let Ok(conn) = ep_ref.connect(srv_addr).await {
        c_ref.add_peer(NodeId(2), RpcClient::new(conn));
      }
      c_ref.finish_topo_refresh_snapshot(req_id, Some(snap_ref.clone()));
    }
  });

  // `put_with_idem` detects `is_closed()` pre-dispatch, evicts `dead_rpc`, refreshes, and succeeds.
  client
    .put(key.clone(), b"after-idle".to_vec(), 1_000)
    .await
    .expect("put must recover from idle-closed RpcClient");
  assert_eq!(
    client.get(&key, 1_000).await.unwrap(),
    Some(b"after-idle".to_vec())
  );
  assert!(client.has_live_peer(NodeId(2)));
  client.close_topo_refresh();
}

#[hio::test]
async fn r4_unavailable_not_cached_by_idem_table_and_evicts_failed_instance_only() {
  let srv_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 3)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let srv_addr = srv_ep.local_addr().unwrap();
  let store2 = MockUnavailableStore::new(true);
  let srv = KvRpcServer::new(srv_ep, store2.clone());
  let _srv_h = spawn_local(async move {
    let _ = srv.serve().await;
  });

  let mut topo = TopoView::default();
  for id in [NodeId(1), NodeId(2)] {
    topo
      .join_member(
        id,
        1,
        single_endpoint_set(srv_addr, NetClass::Private, PlaneMask::ALL).unwrap(),
        NodeRoleMask::DATA,
        DeadlineMs(id.0),
      )
      .unwrap();
    topo
      .activate_member(id, 1, NodeRoleMask::DATA, DeadlineMs(id.0 + 10))
      .unwrap();
  }
  let probe = ClusterRouter::new(NodeId(1), 4, topo.clone()).unwrap();
  let key = b"r4-unavail-key".to_vec();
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

  let cli_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 98)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let client = KvRpcClient::new(
    ClusterRouter::new(NodeId(1), 4, topo).unwrap(),
    MockUnavailableStore::new(false),
    Duration::from_secs(2),
    2,
  );
  client.add_peer(
    NodeId(2),
    RpcClient::new(cli_ep.connect(srv_addr).await.unwrap()),
  );

  // First put with `idem_key = 77` receives `Unavailable`; second with SAME `idem_key = 77` must NOT hit cached err.
  let first = client
    .put_with_idem(key.clone(), b"v1".to_vec(), 10, 77)
    .await;
  assert!(matches!(
    first,
    Err(RouteRetryErr::App(KvRpcErr::Unavailable(ref msg))) if msg.contains("unavailable")
  ));
  client
    .put_with_idem(key.clone(), b"v1".to_vec(), 10, 77)
    .await
    .expect("transient Unavailable must not be cached in IdemTable");
  assert_eq!(store2.calls.get(), 2);
}
