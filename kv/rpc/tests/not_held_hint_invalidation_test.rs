use core::{
  cell::{Cell, RefCell},
  error::Error,
  time::Duration,
};
use std::{
  collections::BTreeSet,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  rc::Rc,
};

use anydb_cluster_route::{ClusterRouter, RouteSource, RouteTarget};
use anydb_cluster_topo::{OverrideReason, OwnerOverride, TopoView, single_endpoint_set};
use anydb_kv_rpc::{
  KV_WIRE_VERSION, KvCoverageMember, KvLocalStore, KvPollCdcReq, KvPollCdcResp, KvReaderLease,
  KvReaderReleaseReq, KvReaderRenewReq, KvRpcClient, KvRpcErr, KvRpcServer, KvScanItem, KvScanReq,
  KvTxnAbortReq, KvTxnBatchGetLeasedReq, KvTxnBatchGetLeasedResp, KvTxnCommitReq, KvTxnCommitResp,
  KvTxnDeleteRangeReq, KvTxnDeleteRangeResp, KvTxnGetLeasedReq, KvTxnGetReq, KvTxnGetResp,
  KvTxnLockReq, KvTxnLockResp, KvTxnPrepareReq, KvTxnPrepareResp, KvTxnScanLeasedReq, KvTxnScanReq,
  KvTxnScanResp, KvTxnStatusReq, KvTxnStatusResp, KvTxnUnlockPessReq, KvTxnUnlockReq, TXN_GET_OK,
  TXN_SCAN_OK,
};
use anydb_spi_cluster::NodeRoleMask;
use anydb_spi_type::{DeadlineMs, Epoch, NetClass, NodeId, PlaneMask, ShardId};
use hio::{PlatDriver, current_net_core, spawn_local};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_rpc::RpcClient;
use hlc_clock::HlcTs;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;
type CallLog = Rc<RefCell<Vec<(NodeId, ShardId, Option<Epoch>)>>>;
type Node1Fixture = (TopoView, TopoView, Vec<u8>, ShardId);
type StaleClient = KvRpcClient<PlatDriver, RedirectMockKv>;

fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

fn empty_txn_get_resp() -> KvTxnGetResp {
  KvTxnGetResp {
    state: TXN_GET_OK,
    found: false,
    val: Vec::new(),
    ver_ms: 0,
    ver_log: 0,
    lock_txn_id: 0,
    lock_start_ms: 0,
    lock_start_log: 0,
    lock_primary: Vec::new(),
    lock_expire_ms: 0,
  }
}

fn empty_txn_scan_resp() -> KvTxnScanResp {
  KvTxnScanResp {
    state: TXN_SCAN_OK,
    item_li: Vec::new(),
    has_more: false,
    lock_key: Vec::new(),
    lock_txn_id: 0,
    lock_start_ms: 0,
    lock_start_log: 0,
    lock_primary: Vec::new(),
    lock_expire_ms: 0,
  }
}

#[derive(Clone)]
struct RedirectMockKv {
  held_shards: Rc<RefCell<BTreeSet<ShardId>>>,
  calls: CallLog,
  owner: NodeId,
  stored: Rc<RefCell<Option<Vec<u8>>>>,
}

impl RedirectMockKv {
  fn new(owner: NodeId, held: &[ShardId], initial: Option<&[u8]>) -> Self {
    Self {
      held_shards: Rc::new(RefCell::new(held.iter().copied().collect())),
      calls: Rc::new(RefCell::new(Vec::new())),
      owner,
      stored: Rc::new(RefCell::new(initial.map(|v| v.to_vec()))),
    }
  }
}

impl KvLocalStore for RedirectMockKv {
  async fn get(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    _key: &[u8],
  ) -> Result<Option<Vec<u8>>, KvRpcErr> {
    self.calls.borrow_mut().push((self.owner, shard, epoch));
    if !self.held_shards.borrow().contains(&shard) {
      return Err(KvRpcErr::NotHeld(shard));
    }
    Ok(self.stored.borrow().clone())
  }

  async fn put(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    _k: Vec<u8>,
    v: Vec<u8>,
  ) -> Result<(), KvRpcErr> {
    self.calls.borrow_mut().push((self.owner, shard, epoch));
    if !self.held_shards.borrow().contains(&shard) {
      return Err(KvRpcErr::NotHeld(shard));
    }
    *self.stored.borrow_mut() = Some(v);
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
    shard: ShardId,
    epoch: Option<Epoch>,
    _r: KvTxnPrepareReq,
  ) -> Result<KvTxnPrepareResp, KvRpcErr> {
    self.calls.borrow_mut().push((self.owner, shard, epoch));
    if !self.held_shards.borrow().contains(&shard) {
      return Err(KvRpcErr::NotHeld(shard));
    }
    Ok(KvTxnPrepareResp {
      observed_ms: 1,
      observed_log: 0,
    })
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
    shard: ShardId,
    epoch: Option<Epoch>,
    _r: KvTxnGetReq,
  ) -> Result<KvTxnGetResp, KvRpcErr> {
    self.calls.borrow_mut().push((self.owner, shard, epoch));
    if !self.held_shards.borrow().contains(&shard) {
      return Err(KvRpcErr::NotHeld(shard));
    }
    Ok(empty_txn_get_resp())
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
    shard: ShardId,
    epoch: Option<Epoch>,
    _r: KvTxnScanReq,
  ) -> Result<KvTxnScanResp, KvRpcErr> {
    self.calls.borrow_mut().push((self.owner, shard, epoch));
    if !self.held_shards.borrow().contains(&shard) {
      return Err(KvRpcErr::NotHeld(shard));
    }
    Ok(empty_txn_scan_resp())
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

  async fn reader_renew(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    r: KvReaderRenewReq,
  ) -> Result<KvReaderLease, KvRpcErr> {
    self.calls.borrow_mut().push((self.owner, shard, epoch));
    if !self.held_shards.borrow().contains(&shard) {
      return Err(KvRpcErr::NotHeld(shard));
    }
    Ok(r.lease)
  }

  async fn reader_release(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    _r: KvReaderReleaseReq,
  ) -> Result<(), KvRpcErr> {
    self.calls.borrow_mut().push((self.owner, shard, epoch));
    if !self.held_shards.borrow().contains(&shard) {
      return Err(KvRpcErr::NotHeld(shard));
    }
    Ok(())
  }

  async fn txn_get_leased(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    _r: KvTxnGetLeasedReq,
  ) -> Result<KvTxnGetResp, KvRpcErr> {
    self.calls.borrow_mut().push((self.owner, shard, epoch));
    if !self.held_shards.borrow().contains(&shard) {
      return Err(KvRpcErr::NotHeld(shard));
    }
    Ok(empty_txn_get_resp())
  }

  async fn txn_scan_leased(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    _r: KvTxnScanLeasedReq,
  ) -> Result<KvTxnScanResp, KvRpcErr> {
    self.calls.borrow_mut().push((self.owner, shard, epoch));
    if !self.held_shards.borrow().contains(&shard) {
      return Err(KvRpcErr::NotHeld(shard));
    }
    Ok(empty_txn_scan_resp())
  }

  async fn txn_batch_get_leased(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    _r: KvTxnBatchGetLeasedReq,
  ) -> Result<KvTxnBatchGetLeasedResp, KvRpcErr> {
    self.calls.borrow_mut().push((self.owner, shard, epoch));
    if !self.held_shards.borrow().contains(&shard) {
      return Err(KvRpcErr::NotHeld(shard));
    }
    Ok(KvTxnBatchGetLeasedResp {
      item_li: Vec::new(),
      lock_li: Vec::new(),
    })
  }
}

fn build_two_node_topo() -> TestResult<TopoView> {
  let mut topo = TopoView::default();
  for id in [NodeId(1), NodeId(2)] {
    topo.join_member(
      id,
      1,
      single_endpoint_set(loopback(), NetClass::Private, PlaneMask::ALL)?,
      NodeRoleMask::DATA,
      DeadlineMs(id.0),
    )?;
    topo.activate_member(id, 1, NodeRoleMask::DATA, DeadlineMs(id.0 + 10))?;
  }
  Ok(topo)
}

#[test]
fn drain_redirect_preserves_epoch_watermark_and_avoids_default_hash_fallback() -> TestResult {
  let mut origin = build_two_node_topo()?;
  let mut replica = origin.clone();
  let router_probe = ClusterRouter::new(NodeId(1), 16, origin.clone())?;
  let shard = (0..16_u64)
    .map(ShardId::new)
    .find(|&s| {
      router_probe
        .route_shard(s, DeadlineMs(1))
        .is_ok_and(|t| t.owner == NodeId(1))
    })
    .ok_or("expected a shard hashing to node 1")?;

  let d1 = origin.set_shard_override_at_ver(
    shard,
    OwnerOverride {
      owner: NodeId(1),
      epoch: Epoch(3),
      expire_ms: None,
      reason: OverrideReason::Failover,
    },
    origin.ver(),
  )?;
  replica.apply_ordered(d1)?;

  let d_redirect =
    origin.redirect_shard_override_at_ver(shard, NodeId(1), NodeId(2), Epoch(3), origin.ver())?;
  replica.apply_ordered(d_redirect)?;

  let r_after = ClusterRouter::new(NodeId(1), 16, replica.clone())?;
  let target = r_after.route_shard(shard, DeadlineMs(20))?;
  assert_eq!(target.owner, NodeId(2));
  assert_eq!(target.shard_epoch, Some(Epoch(3)));
  assert_eq!(target.source, RouteSource::ShardOverride);
  assert_eq!(replica.shard_max_epoch(shard), Some(Epoch(3)));

  // Subsequent lease handoff at epoch + 1 must advance cleanly over DrainRedirect.
  let d2 = origin.set_shard_override_at_ver(
    shard,
    OwnerOverride {
      owner: NodeId(2),
      epoch: Epoch(4),
      expire_ms: None,
      reason: OverrideReason::Failover,
    },
    origin.ver(),
  )?;
  replica.apply_ordered(d2)?;
  let r_final = ClusterRouter::new(NodeId(1), 16, replica)?;
  let target2 = r_final.route_shard(shard, DeadlineMs(25))?;
  assert_eq!(target2.owner, NodeId(2));
  assert_eq!(target2.shard_epoch, Some(Epoch(4)));
  Ok(())
}

#[hio::test]
async fn not_held_invalidates_cached_shard_hint_and_follows_redirect() -> TestResult {
  let (topo, moved_topo, key, shard) = find_node1_key_and_shard()?;

  let ep2 = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 2)).with_mode(PlainMode::Crc32c),
  )?;
  let addr2 = ep2.local_addr()?;
  let mock2 = RedirectMockKv::new(NodeId(2), &[shard], Some(b"moved-v1"));
  let srv2 = KvRpcServer::new(ep2, mock2.clone());
  let t2 = spawn_local(async move {
    let _ = srv2.serve().await;
  });

  // Stale router still points to Node 1 and also holds a high-epoch local ShardHint to Node 1.
  let (client, mock1) = make_stale_local_client(&topo, shard, true)?;
  let client = Rc::new(client);
  let cli_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 1)).with_mode(PlainMode::Crc32c),
  )?;
  client.add_peer(NodeId(2), RpcClient::new(cli_ep.connect(addr2).await?));

  let refreshes = Rc::new(Cell::new(0_u32));
  let refreshes_sub = Rc::clone(&refreshes);
  let c_sub = Rc::clone(&client);
  let snap_moved = moved_topo.snapshot();
  let sub = spawn_local(async move {
    while let Some((req_id, _)) = c_sub.next_topo_refresh().await {
      refreshes_sub.set(refreshes_sub.get() + 1);
      c_sub.finish_topo_refresh_snapshot(req_id, Some(snap_moved.clone()));
    }
  });

  let val = client.get(&key, 100).await?;
  assert_eq!(val, Some(b"moved-v1".to_vec()));
  assert!(refreshes.get() >= 1);
  assert_eq!(client.route_shard(shard, 100)?.owner, NodeId(2));

  client.put(key.clone(), b"moved-v2".to_vec(), 100).await?;
  assert_eq!(client.get(&key, 100).await?, Some(b"moved-v2".to_vec()));

  // Re-install a stale ShardHint to Node 1 and verify explicit-shard scan also invalidates it.
  let stale_target = client.route_shard(shard, 100)?;
  let scan_res = client
    .txn_scan_shard_with_budget(
      RouteTarget {
        owner: NodeId(1),
        is_local: true,
        source: RouteSource::ShardHint,
        ..stale_target
      },
      KvTxnScanReq {
        wire_ver: KV_WIRE_VERSION,
        shard_id: shard.0,
        epoch: Some(99),
        start: key,
        end: Vec::new(),
        reverse: false,
        key_only: false,
        limit: 4,
        read_ms: 100,
        read_log: 0,
      },
      client.call_budget(None)?,
      100,
    )
    .await?;
  assert_eq!(scan_res.state, TXN_SCAN_OK);
  assert!(!mock1.calls.borrow().is_empty());
  assert!(
    mock2
      .calls
      .borrow()
      .iter()
      .any(|&(owner, s, _)| owner == NodeId(2) && s == shard)
  );

  client.close_topo_refresh();
  let _ = sub.await;
  t2.abort();
  Ok(())
}

fn find_node1_key_and_shard() -> TestResult<Node1Fixture> {
  let mut topo = build_two_node_topo()?;
  let probe = ClusterRouter::new(NodeId(1), 16, topo.clone())?;
  let mut key_and_shard = None;
  for i in 0..512_u32 {
    let k = format!("not-held-hint-{i}").into_bytes();
    let t = probe.route(&k, DeadlineMs(1))?;
    if t.owner == NodeId(1) {
      key_and_shard = Some((k, t.shard));
      break;
    }
  }
  let (key, shard) = key_and_shard.ok_or("expected key hashing to node 1")?;

  topo.set_shard_override_at_ver(
    shard,
    OwnerOverride {
      owner: NodeId(1),
      epoch: Epoch(5),
      expire_ms: None,
      reason: OverrideReason::Failover,
    },
    topo.ver(),
  )?;

  let mut moved_topo = topo.clone();
  moved_topo.redirect_shard_override_at_ver(
    shard,
    NodeId(1),
    NodeId(2),
    Epoch(5),
    moved_topo.ver(),
  )?;

  Ok((topo, moved_topo, key, shard))
}

fn sample_lease(shard: ShardId, epoch: Epoch) -> KvReaderLease {
  KvReaderLease {
    shard_id: shard.0,
    epoch: epoch.0,
    coverage_ver: 1,
    reader_id: 7,
    token: 11,
    member: KvCoverageMember {
      node_id: 1,
      core_id: 0,
      keyspace_id: 1,
    },
    read_ms: 100,
    read_log: 0,
    expire_ms: 1_000,
  }
}

fn sample_prepare_req(shard: ShardId, primary_key: Vec<u8>, txn_id: u64) -> KvTxnPrepareReq {
  KvTxnPrepareReq {
    shard_id: shard.0,
    epoch: Some(5),
    txn_id,
    start_ms: 100,
    start_log: 0,
    primary_key,
    is_primary: true,
    lock_ttl_ms: 500,
    item_li: Vec::new(),
  }
}

fn make_stale_local_client(
  topo: &TopoView,
  shard: ShardId,
  with_refresh: bool,
) -> TestResult<(StaleClient, RedirectMockKv)> {
  let mut stale_router = ClusterRouter::new(NodeId(1), 16, topo.clone())?;
  stale_router.apply_stale_hint(shard, NodeId(1), Epoch(99), None)?;
  let hinted = stale_router.route_shard(shard, DeadlineMs(10))?;
  assert_eq!(hinted.owner, NodeId(1));
  assert_eq!(hinted.source, RouteSource::ShardHint);
  let mock = RedirectMockKv::new(NodeId(1), &[], None);
  let client = KvRpcClient::new(stale_router, mock.clone(), Duration::from_secs(2), 4);
  let client = if with_refresh {
    client.with_topo_refresh_queue()
  } else {
    client
  };
  Ok((client, mock))
}

fn assert_local_not_held_invalidated(
  client: &StaleClient,
  mock: &RedirectMockKv,
  shard: ShardId,
  expected_epoch: Option<Epoch>,
  expected_pending: (usize, usize),
) -> TestResult {
  assert_eq!(client.local_hit_cnt(), 1);
  assert_eq!(client.remote_rpc_cnt(), 0);
  assert_eq!(
    mock.calls.borrow().as_slice(),
    &[(NodeId(1), shard, expected_epoch)]
  );
  assert_eq!(client.pending_topo_refresh_cnt(), expected_pending);
  assert_eq!(
    client.route_shard(shard, 100)?.source,
    RouteSource::ShardOverride
  );
  Ok(())
}

#[hio::test]
async fn not_held_on_put_independently_invalidates_hint_and_retries() -> TestResult {
  let (topo, moved_topo, key, shard) = find_node1_key_and_shard()?;

  let ep2 = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 2)).with_mode(PlainMode::Crc32c),
  )?;
  let addr2 = ep2.local_addr()?;
  let mock2 = RedirectMockKv::new(NodeId(2), &[shard], None);
  let srv2 = KvRpcServer::new(ep2, mock2.clone());
  let t2 = spawn_local(async move {
    let _ = srv2.serve().await;
  });

  let (client, mock1) = make_stale_local_client(&topo, shard, true)?;
  let client = Rc::new(client);
  let cli_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 1)).with_mode(PlainMode::Crc32c),
  )?;
  client.add_peer(NodeId(2), RpcClient::new(cli_ep.connect(addr2).await?));

  let refreshes = Rc::new(Cell::new(0_u32));
  let refreshes_sub = Rc::clone(&refreshes);
  let c_sub = Rc::clone(&client);
  let snap_moved = moved_topo.snapshot();
  let sub = spawn_local(async move {
    while let Some((req_id, _)) = c_sub.next_topo_refresh().await {
      refreshes_sub.set(refreshes_sub.get() + 1);
      c_sub.finish_topo_refresh_snapshot(req_id, Some(snap_moved.clone()));
    }
  });

  // Trigger NotHeld directly on put without a preceding get refreshing the router.
  client.put(key.clone(), b"moved-put".to_vec(), 100).await?;
  assert!(refreshes.get() >= 1);
  assert!(
    mock1
      .calls
      .borrow()
      .iter()
      .any(|&(owner, s, ep)| owner == NodeId(1) && s == shard && ep == Some(Epoch(99)))
  );
  let updated = client.route_shard(shard, 100)?;
  assert_eq!(updated.owner, NodeId(2));
  assert_eq!(updated.source, RouteSource::ShardOverride);
  assert!(
    mock2
      .calls
      .borrow()
      .iter()
      .any(|&(owner, s, ep)| owner == NodeId(2) && s == shard && ep == Some(Epoch(5)))
  );
  assert_eq!(
    mock2.stored.borrow().as_deref(),
    Some(b"moved-put".as_slice())
  );

  client.close_topo_refresh();
  let _ = sub.await;
  t2.abort();
  Ok(())
}

#[hio::test]
async fn local_leased_and_fenced_not_held_clears_hint_and_nudges_refresh() -> TestResult {
  let (topo, _moved_topo, key, shard) = find_node1_key_and_shard()?;
  let lease = sample_lease(shard, Epoch(99));

  macro_rules! check_leased_not_held {
    ($method:ident, $req:expr) => {{
      let (client, mock) = make_stale_local_client(&topo, shard, true)?;
      let target = client.route_shard(shard, 100)?;
      let budget = client.call_budget(None)?;
      let res = client.$method(target, $req, budget).await;
      assert!(matches!(res, Err(KvRpcErr::NotHeld(s)) if s == shard));
      assert_local_not_held_invalidated(&client, &mock, shard, Some(Epoch(99)), (1, 1))?;
      assert!(matches!(client.next_topo_refresh().await, Some((_, s)) if s == shard));
      client.close_topo_refresh();
    }};
  }

  check_leased_not_held!(
    txn_get_leased_with_budget,
    KvTxnGetLeasedReq {
      wire_ver: KV_WIRE_VERSION,
      lease,
      key: key.clone(),
    }
  );

  check_leased_not_held!(
    txn_scan_leased_with_budget,
    KvTxnScanLeasedReq {
      wire_ver: KV_WIRE_VERSION,
      lease,
      start: key.clone(),
      end: Vec::new(),
      reverse: false,
      key_only: false,
      limit: 4,
    }
  );

  check_leased_not_held!(
    txn_batch_get_leased_with_budget,
    KvTxnBatchGetLeasedReq {
      wire_ver: KV_WIRE_VERSION,
      lease,
      key_li: vec![key.clone()],
    }
  );

  check_leased_not_held!(
    reader_renew_with_budget,
    KvReaderRenewReq {
      wire_ver: KV_WIRE_VERSION,
      lease,
      ttl_ms: 500,
    }
  );

  check_leased_not_held!(
    reader_release_with_budget,
    KvReaderReleaseReq {
      wire_ver: KV_WIRE_VERSION,
      lease,
    }
  );

  // Fenced local call (exec_fenced_unary) clears hint and nudges refresh on NotHeld.
  let (client, mock) = make_stale_local_client(&topo, shard, true)?;
  let res = client
    .txn_prepare_fenced(
      NodeId(1),
      shard,
      Epoch(5),
      sample_prepare_req(shard, key, 42),
      client.call_budget(None)?,
    )
    .await;
  assert!(matches!(res, Err(KvRpcErr::NotHeld(s)) if s == shard));
  assert_local_not_held_invalidated(&client, &mock, shard, Some(Epoch(5)), (1, 1))?;
  assert!(matches!(client.next_topo_refresh().await, Some((_, s)) if s == shard));
  client.close_topo_refresh();
  Ok(())
}

#[hio::test]
async fn not_held_without_topo_refresh_queue_returns_immediately() -> TestResult {
  let (topo, _moved_topo, key, shard) = find_node1_key_and_shard()?;
  let lease = sample_lease(shard, Epoch(99));

  // Routed call without topo_refresh queue returns NotHeld immediately after one local hit.
  let (client, mock) = make_stale_local_client(&topo, shard, false)?;
  let res = client.txn_get(&key, 100, 0, 100).await;
  assert!(matches!(res, Err(KvRpcErr::NotHeld(s)) if s == shard));
  assert_local_not_held_invalidated(&client, &mock, shard, Some(Epoch(99)), (0, 0))?;

  // Local leased call without topo_refresh queue also returns NotHeld immediately and clears hint.
  let (client, mock) = make_stale_local_client(&topo, shard, false)?;
  let target = RouteTarget {
    owner: NodeId(1),
    is_local: true,
    source: RouteSource::ShardHint,
    ..client.route_shard(shard, 100)?
  };
  let res = client
    .txn_get_leased_with_budget(
      target,
      KvTxnGetLeasedReq {
        wire_ver: KV_WIRE_VERSION,
        lease,
        key: key.clone(),
      },
      client.call_budget(None)?,
    )
    .await;
  assert!(matches!(res, Err(KvRpcErr::NotHeld(s)) if s == shard));
  assert_local_not_held_invalidated(&client, &mock, shard, Some(Epoch(99)), (0, 0))?;

  // Fenced local call without topo_refresh queue returns NotHeld immediately and clears hint.
  let (client, mock) = make_stale_local_client(&topo, shard, false)?;
  let res = client
    .txn_prepare_fenced(
      NodeId(1),
      shard,
      Epoch(5),
      sample_prepare_req(shard, key, 43),
      client.call_budget(None)?,
    )
    .await;
  assert!(matches!(res, Err(KvRpcErr::NotHeld(s)) if s == shard));
  assert_local_not_held_invalidated(&client, &mock, shard, Some(Epoch(5)), (0, 0))?;
  Ok(())
}
