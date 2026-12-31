//! Multi-path `KvRpcClient` tests covering `PlaneMask::DATA` filtering, failover,
//! hot slot reconciliation, and cross-NIC read hedging (`G11`).

#[path = "g11_multipath_kv_client/extra.rs"]
mod extra;

use core::{
  cell::{Cell, RefCell},
  time::Duration,
};
use std::{
  collections::BTreeMap,
  net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
  rc::Rc,
  time::Instant,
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
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_rpc::{PathMeta, PlaneMask as RpcPlaneMask};
use hlc_clock::HlcTs;

fn v4_loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

fn v6_loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), 0)
}

#[derive(Clone, Default)]
struct SharedKvStore {
  data: Rc<RefCell<BTreeMap<Vec<u8>, Vec<u8>>>>,
  get_delay: Rc<Cell<Duration>>,
  get_calls: Rc<Cell<u32>>,
  put_calls: Rc<Cell<u32>>,
}

impl SharedKvStore {
  fn with_get_delay(data: Rc<RefCell<BTreeMap<Vec<u8>, Vec<u8>>>>, delay: Duration) -> Self {
    Self {
      data,
      get_delay: Rc::new(Cell::new(delay)),
      get_calls: Rc::new(Cell::new(0)),
      put_calls: Rc::new(Cell::new(0)),
    }
  }
}

impl KvLocalStore for SharedKvStore {
  async fn get(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    key: &[u8],
  ) -> Result<Option<Vec<u8>>, KvRpcErr> {
    self.get_calls.set(self.get_calls.get() + 1);
    let delay = self.get_delay.get();
    if !delay.is_zero() {
      sleep(delay).await;
    }
    Ok(self.data.borrow().get(key).cloned())
  }

  async fn put(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    key: Vec<u8>,
    val: Vec<u8>,
  ) -> Result<(), KvRpcErr> {
    self.put_calls.set(self.put_calls.get() + 1);
    self.data.borrow_mut().insert(key, val);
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

fn setup_remote_router(srv_addr: SocketAddr, key: &[u8]) -> ClusterRouter {
  let mut topo = TopoView::default();
  for id in [NodeId(1), NodeId(2)] {
    let addr = if id == NodeId(2) {
      srv_addr
    } else {
      v4_loopback()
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
  ClusterRouter::new(NodeId(1), 4, topo).unwrap()
}

#[hio::test]
async fn g11_data_plane_filter_failover_and_hot_slot_sync() {
  let shared = Rc::new(RefCell::new(BTreeMap::new()));
  let ep_a = PlainEndpoint::bind(
    current_net_core(),
    v4_loopback(),
    PlainCfg::new(DcidRoute::new(0, 11)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let addr_a = ep_a.local_addr().unwrap();
  let ep_b = PlainEndpoint::bind(
    current_net_core(),
    v6_loopback(),
    PlainCfg::new(DcidRoute::new(0, 12)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let addr_b = ep_b.local_addr().unwrap();

  let store_a = SharedKvStore::with_get_delay(Rc::clone(&shared), Duration::ZERO);
  let store_b = SharedKvStore::with_get_delay(Rc::clone(&shared), Duration::ZERO);
  let srv_a_h = spawn_local(async move {
    let _ = KvRpcServer::new(ep_a, store_a).serve().await;
  });
  let _srv_b_h = spawn_local(async move {
    let _ = KvRpcServer::new(ep_b, store_b).serve().await;
  });

  let key = b"g11-failover-key".to_vec();
  let client: KvRpcClient<PlatDriver, _> = KvRpcClient::new(
    setup_remote_router(addr_a, &key),
    SharedKvStore::default(),
    Duration::from_secs(2),
    2,
  );

  let cli_v4 = PlainEndpoint::bind(
    current_net_core(),
    v4_loopback(),
    PlainCfg::new(DcidRoute::new(0, 21)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let cli_v6 = PlainEndpoint::bind(
    current_net_core(),
    v6_loopback(),
    PlainCfg::new(DcidRoute::new(0, 22)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();

  let conn_a = cli_v4.connect(addr_a).await.unwrap();
  let conn_b = cli_v6.connect(addr_b).await.unwrap();

  // BULK-only path is rejected by DATA-plane filtering.
  let bulk_only = PathMeta::new(addr_a).with_planes(RpcPlaneMask::BULK);
  let _ = client.add_peer_paths(NodeId(2), [(bulk_only, conn_a.clone())]);
  assert!(!client.has_peer(NodeId(2)));

  let meta_a = PathMeta::new(addr_a)
    .with_planes(RpcPlaneMask::DATA)
    .with_nic_group(0)
    .with_weight(100);
  let meta_b = PathMeta::new(addr_b)
    .with_planes(RpcPlaneMask::DATA)
    .with_nic_group(1)
    .with_weight(100);
  let _ = client.add_peer_paths(NodeId(2), [(meta_a, conn_a.clone())]);
  assert_eq!(
    client.missing_peer_paths(NodeId(2), &[meta_a, meta_b]),
    vec![meta_b]
  );

  // Hot-add path B via sync_peer_paths while preserving path A.
  let count = client.sync_peer_paths(NodeId(2), &[meta_a, meta_b], &[(addr_b, conn_b)]);
  assert_eq!(count, 2);
  assert!(
    client
      .missing_peer_paths(NodeId(2), &[meta_a, meta_b])
      .is_empty()
  );

  client
    .put(key.clone(), b"v1".to_vec(), 1_000)
    .await
    .unwrap();
  assert_eq!(client.get(&key, 1_000).await.unwrap(), Some(b"v1".to_vec()));

  // Close path A's underlying connection; client seamlessly fails over to path B.
  conn_a.close().await;
  drop(srv_a_h);
  assert!(client.has_live_peer(NodeId(2)));
  assert_eq!(client.get(&key, 1_001).await.unwrap(), Some(b"v1".to_vec()));
  client
    .put(key.clone(), b"v2".to_vec(), 1_002)
    .await
    .unwrap();
  assert_eq!(client.get(&key, 1_003).await.unwrap(), Some(b"v2".to_vec()));

  // Prune retired path A via sync_peer_paths.
  assert_eq!(client.sync_peer_paths(NodeId(2), &[meta_b], &[]), 1);
  assert_eq!(client.peer_slot_views(NodeId(2)).len(), 1);
}

#[hio::test]
async fn g11_cross_nic_read_hedging_avoids_slow_primary_tail() {
  let shared = Rc::new(RefCell::new(BTreeMap::new()));
  let ep_slow = PlainEndpoint::bind(
    current_net_core(),
    v4_loopback(),
    PlainCfg::new(DcidRoute::new(0, 31)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let addr_slow = ep_slow.local_addr().unwrap();
  let ep_fast = PlainEndpoint::bind(
    current_net_core(),
    v4_loopback(),
    PlainCfg::new(DcidRoute::new(0, 32)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let addr_fast = ep_fast.local_addr().unwrap();

  let store_slow = SharedKvStore::with_get_delay(Rc::clone(&shared), Duration::from_millis(160));
  let store_fast = SharedKvStore::with_get_delay(Rc::clone(&shared), Duration::ZERO);
  let fast_calls = Rc::clone(&store_fast.get_calls);
  let _srv_slow_h = spawn_local(async move {
    let _ = KvRpcServer::new(ep_slow, store_slow).serve().await;
  });
  let _srv_fast_h = spawn_local(async move {
    let _ = KvRpcServer::new(ep_fast, store_fast).serve().await;
  });

  let key = b"g11-hedge-key".to_vec();
  let client: KvRpcClient<PlatDriver, _> = KvRpcClient::new(
    setup_remote_router(addr_slow, &key),
    SharedKvStore::default(),
    Duration::from_secs(2),
    1,
  );
  let cli_ep = PlainEndpoint::bind(
    current_net_core(),
    v4_loopback(),
    PlainCfg::new(DcidRoute::new(0, 33)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let conn_slow = cli_ep.connect(addr_slow).await.unwrap();
  let conn_fast = cli_ep.connect(addr_fast).await.unwrap();

  let meta_slow = PathMeta::new(addr_slow)
    .with_planes(RpcPlaneMask::DATA)
    .with_nic_group(0);
  let meta_fast = PathMeta::new(addr_fast)
    .with_planes(RpcPlaneMask::DATA)
    .with_nic_group(1);
  let _ = client.add_peer_paths(NodeId(2), [(meta_slow, conn_slow), (meta_fast, conn_fast)]);
  client
    .put(key.clone(), b"hedged".to_vec(), 2_000)
    .await
    .unwrap();

  let started = Instant::now();
  let got = client.get(&key, 2_001).await.unwrap();
  assert_eq!(got, Some(b"hedged".to_vec()));
  assert!(
    started.elapsed() < Duration::from_millis(120),
    "cross-NIC read hedging must complete before 160ms slow path"
  );
  assert!(fast_calls.get() >= 1);
}
