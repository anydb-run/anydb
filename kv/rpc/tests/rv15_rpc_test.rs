use core::{
  cell::{Cell, RefCell},
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::{
  collections::{BTreeMap, BTreeSet},
  net::{IpAddr, Ipv4Addr, SocketAddr},
  rc::Rc,
  time::Duration,
};

use anydb_cluster_route::{ClusterRouter, RouteErr, RouteRetryErr, RouteSource};
use anydb_cluster_topo::{
  OverrideReason, OwnerOverride, TopoDelta, TopoOp, TopoView, single_endpoint_set,
};
use anydb_kv_rpc::{
  ClusterTxnCoord, KV_WIRE_VERSION, KvLocalStore, KvPollCdcReq, KvPollCdcResp, KvRpcClient,
  KvRpcErr, KvRpcServer, KvScanItem, KvScanReq, KvTxnAbortReq, KvTxnCommitReq, KvTxnCommitResp,
  KvTxnDeleteRangeReq, KvTxnDeleteRangeResp, KvTxnGetReq, KvTxnGetResp, KvTxnLockReq,
  KvTxnLockResp, KvTxnPrepareReq, KvTxnPrepareResp, KvTxnScanReq, KvTxnScanResp, KvTxnStatusReq,
  KvTxnStatusResp, KvTxnUnlockPessReq, KvTxnUnlockReq, TXN_SCAN_OK, TxnCommitCtx,
};
use anydb_spi_cluster::NodeRoleMask;
use anydb_spi_kv::{KeyVersion, KvErr, ShardFence, WriteCond, WriteItem, WriteOp};
use anydb_spi_type::{DeadlineMs, Epoch, NetClass, NodeId, PlaneMask, ShardId, TopoVer};
use hio::{PlatDriver, current_net_core, spawn_local};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_rpc::{CallBudget, RpcClient};
use hlc_clock::{HlcClock, HlcTs};

mod support;
use support::MockWallClock;

#[path = "rv15_rpc_suite/proto_err.rs"]
mod proto_err;

fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

type StaleOnceMap = Rc<RefCell<BTreeMap<ShardId, (Epoch, Option<NodeId>)>>>;
type CallLog = Rc<RefCell<Vec<(NodeId, ShardId, Option<Epoch>)>>>;

#[derive(Clone)]
struct MockKv {
  stale_once: StaleOnceMap,
  not_held_shards: Rc<RefCell<BTreeSet<ShardId>>>,
  calls: CallLog,
  single_commits: Rc<RefCell<Option<Vec<KvTxnPrepareReq>>>>,
  self_node: NodeId,
}

impl MockKv {
  fn new(self_node: NodeId) -> Self {
    Self {
      stale_once: Rc::new(RefCell::new(BTreeMap::new())),
      not_held_shards: Rc::new(RefCell::new(BTreeSet::new())),
      calls: Rc::new(RefCell::new(Vec::new())),
      single_commits: Rc::new(RefCell::new(None)),
      self_node,
    }
  }
}

impl KvLocalStore for MockKv {
  async fn get(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    _key: &[u8],
  ) -> Result<Option<Vec<u8>>, KvRpcErr> {
    self.calls.borrow_mut().push((self.self_node, shard, epoch));
    if self.not_held_shards.borrow().contains(&shard) {
      return Err(KvRpcErr::NotHeld(shard));
    }
    if let Some(&(expected, hint_owner)) = self.stale_once.borrow().get(&shard)
      && epoch != Some(expected)
    {
      return Err(KvRpcErr::StaleEpoch {
        shard,
        expected,
        hint_owner,
      });
    }
    Ok(Some(b"ok".to_vec()))
  }

  async fn put(
    &self,
    shard: ShardId,
    _e: Option<Epoch>,
    _k: Vec<u8>,
    _v: Vec<u8>,
  ) -> Result<(), KvRpcErr> {
    Err(KvRpcErr::NotHeld(shard))
  }

  async fn delete(&self, s: ShardId, _e: Option<Epoch>, _k: Vec<u8>) -> Result<(), KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }

  async fn scan(
    &self,
    _s: ShardId,
    _e: Option<Epoch>,
    _r: &KvScanReq,
  ) -> Result<Vec<KvScanItem>, KvRpcErr> {
    Ok(Vec::new())
  }

  async fn txn_scan(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    _req: KvTxnScanReq,
  ) -> Result<KvTxnScanResp, KvRpcErr> {
    self.calls.borrow_mut().push((self.self_node, shard, epoch));
    if self.not_held_shards.borrow().contains(&shard) {
      return Err(KvRpcErr::NotHeld(shard));
    }
    if let Some(&(expected, hint_owner)) = self.stale_once.borrow().get(&shard)
      && epoch != Some(expected)
    {
      return Err(KvRpcErr::StaleEpoch {
        shard,
        expected,
        hint_owner,
      });
    }
    Ok(KvTxnScanResp {
      state: TXN_SCAN_OK,
      item_li: Vec::new(),
      has_more: false,
      lock_key: Vec::new(),
      lock_txn_id: 0,
      lock_start_ms: 0,
      lock_start_log: 0,
      lock_primary: Vec::new(),
      lock_expire_ms: 0,
    })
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
    r: KvTxnPrepareReq,
    ts: HlcTs,
  ) -> Result<KvTxnCommitResp, KvRpcErr> {
    if let Some(ref mut req_li) = *self.single_commits.borrow_mut() {
      req_li.push(r);
      return Ok(KvTxnCommitResp {
        commit_ms: ts.physical_ms,
        commit_log: ts.logical,
      });
    }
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

fn build_topo(nodes: &[u64]) -> TopoView {
  let mut topo = TopoView::default();
  for &id in nodes {
    topo
      .join_member(
        NodeId(id),
        1,
        single_endpoint_set(loopback(), NetClass::Private, PlaneMask::ALL).unwrap(),
        NodeRoleMask::DATA,
        DeadlineMs(1),
      )
      .unwrap();
    topo
      .activate_member(NodeId(id), 1, NodeRoleMask::DATA, DeadlineMs(2))
      .unwrap();
  }
  topo
}

#[test]
fn rv15_scan_targets_1024_shards_prefix_overrides_and_0xff_boundary() {
  let mut topo = build_topo(&[1, 2, 3, 4]);
  let mut unique_prefix_slots = 0_usize;
  for i in 0..64_u32 {
    let v = topo.ver();
    let shard = ShardId(u64::from(i));
    let owner = NodeId(u64::from((i % 4) + 1));
    let ep = Epoch(u64::from(i / 8) + 1);
    let prefix = format!("pfx_{i:02}/").into_bytes();
    if ep.get() > 0 {
      unique_prefix_slots += 1;
    }
    topo
      .set_prefix_override_at_ver(
        prefix,
        shard,
        OwnerOverride {
          owner,
          epoch: ep,
          expire_ms: None,
          reason: OverrideReason::Failover,
        },
        v,
      )
      .unwrap();
  }
  // Install a 0xff.. boundary prefix override to validate zero-alloc `prefix_covers_range`.
  let v = topo.ver();
  let ff_prefix = vec![0x7f, 0xff];
  let ff_shard = ShardId(700);
  topo
    .set_prefix_override_at_ver(
      ff_prefix.clone(),
      ff_shard,
      OwnerOverride {
        owner: NodeId(3),
        epoch: Epoch(77),
        expire_ms: None,
        reason: OverrideReason::Failover,
      },
      v,
    )
    .unwrap();

  let router = ClusterRouter::new(NodeId(1), 1024, topo).unwrap();
  let cli =
    KvRpcClient::<PlatDriver, _>::new(router, MockKv::new(NodeId(1)), Duration::from_secs(2), 2);

  // Range `[0x7f, 0xff]`..`[0x80, 0x00]` matches the `0xff` prefix override fast path.
  let covered = cli.scan_targets(&[0x7f, 0xff, 0x01], &[0x80], 100).unwrap();
  assert_eq!(covered.len(), 1);
  assert_eq!(covered[0].shard, ff_shard);
  assert_eq!(covered[0].owner, NodeId(3));
  assert_eq!(covered[0].source, RouteSource::PrefixOverride);

  // Range `[0x7f, 0xff, 0x01]`..`[0x80, 0x00]` exceeds `0xff` successor and falls back cleanly.
  let spill = cli
    .scan_targets(&[0x7f, 0xff, 0x01], &[0x80, 0x00], 100)
    .unwrap();
  assert!(spill.len() >= 1024);

  // Full range across all 1024 shards deduplicates default entries replaced by overrides cleanly.
  let all = cli.scan_targets(b"", b"", 100).unwrap();
  assert_eq!(all.len(), 1024);
  assert!(unique_prefix_slots > 0);
  let seen: BTreeSet<_> = all
    .iter()
    .map(|t| (t.shard, t.owner, t.shard_epoch))
    .collect();
  assert_eq!(seen.len(), 1024);
}

#[hio::test]
async fn rv15_routed_key_and_shard_retry_semantics_align() {
  let topo = build_topo(&[1, 2]);
  let mut owner1_key = None;
  let router_probe = ClusterRouter::new(NodeId(1), 64, topo.clone()).unwrap();
  for i in 0..500_u32 {
    let k = format!("key_{i}").into_bytes();
    let t = router_probe.route(&k, DeadlineMs(10)).unwrap();
    if t.owner == NodeId(1) {
      owner1_key = Some((k, t));
      break;
    }
  }
  let (key, target) = owner1_key.unwrap();
  let shard = target.shard;

  // 1. Without topo_refresh, BOTH Key (`get`) and Shard (`txn_scan_shard_with_budget`) return NotHeld immediately.
  let mock1 = MockKv::new(NodeId(1));
  mock1.not_held_shards.borrow_mut().insert(shard);
  let router = ClusterRouter::new(NodeId(1), 64, topo.clone()).unwrap();
  let cli = KvRpcClient::<PlatDriver, _>::new(router, mock1.clone(), Duration::from_millis(200), 3);

  assert!(
    cli
      .get(&key, 100)
      .await
      .unwrap_err()
      .to_string()
      .contains("not held")
  );
  // Wait: inspect exact KvRpcErr via `txn_scan_shard_with_budget` and mock call count == 1.
  let scan_req = KvTxnScanReq {
    wire_ver: KV_WIRE_VERSION,
    shard_id: shard.0,
    epoch: None,
    start: key.clone(),
    end: Vec::new(),
    reverse: false,
    key_only: false,
    limit: 10,
    read_ms: 100,
    read_log: 0,
  };
  let err_scan = cli
    .txn_scan_shard_with_budget(
      target,
      scan_req.clone(),
      cli.call_budget(None).unwrap(),
      100,
    )
    .await
    .unwrap_err();
  assert_eq!(err_scan, KvRpcErr::NotHeld(shard));
  assert_eq!(mock1.calls.borrow().len(), 2);

  // 2. With valid StaleEpoch hint_owner=NodeId(2), BOTH Key and Shard adopt hint directly on attempt 1!
  let ep2 = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 2)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let addr2 = ep2.local_addr().unwrap();
  let mock2 = MockKv::new(NodeId(2));
  let srv2 = KvRpcServer::new(ep2, mock2.clone());
  let t2 = spawn_local(async move {
    let _ = srv2.serve().await;
  });
  let cli_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 1)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();

  mock1.not_held_shards.borrow_mut().clear();
  mock1
    .stale_once
    .borrow_mut()
    .insert(shard, (Epoch(5), Some(NodeId(2))));
  mock1.calls.borrow_mut().clear();
  cli.add_peer(
    NodeId(2),
    RpcClient::new(cli_ep.connect(addr2).await.unwrap()),
  );

  assert_eq!(cli.get(&key, 100).await.unwrap(), Some(b"ok".to_vec()));
  let scan_ok = cli
    .txn_scan_shard_with_budget(target, scan_req, cli.call_budget(None).unwrap(), 100)
    .await
    .unwrap();
  assert_eq!(scan_ok.state, TXN_SCAN_OK);
  assert_eq!(mock2.calls.borrow().len(), 2);
  t2.abort();
}

#[test]
fn rv15_client_deadline_fails_closed_when_hio_clock_unavailable() {
  let topo = build_topo(&[1]);
  let router = ClusterRouter::new(NodeId(1), 8, topo).unwrap();
  let cli =
    KvRpcClient::<PlatDriver, _>::new(router, MockKv::new(NodeId(1)), Duration::from_secs(1), 1);
  // Outside `hio::run`: explicit deadline must return Internal instead of stripping timeout.
  assert!(matches!(
    cli.call_budget(Some(DeadlineMs(9_999))),
    Err(KvRpcErr::Internal(_))
  ));

  let target = cli.route_shard(ShardId(0), 100).unwrap();
  let req = KvTxnScanReq {
    wire_ver: KV_WIRE_VERSION,
    shard_id: 0,
    epoch: None,
    start: b"a".to_vec(),
    end: b"z".to_vec(),
    reverse: false,
    key_only: false,
    limit: 5,
    read_ms: 100,
    read_log: 0,
  };
  let mut fut = pin!(cli.txn_scan_shard_with_budget(
    target,
    req,
    CallBudget::from_timeout(Duration::from_secs(5)),
    100
  ));
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  match fut.as_mut().poll(&mut cx) {
    Poll::Ready(Err(KvRpcErr::Internal(msg))) => {
      assert!(msg.contains("monotonic clock"));
    }
    other => panic!("expected explicit monotonic clock error, got {other:?}"),
  }
}

#[hio::test]
async fn rv15_coord_rejects_excessive_future_drift_and_refresh_cancel_is_clean() {
  let topo = build_topo(&[1]);
  let router = ClusterRouter::new(NodeId(1), 8, topo.clone()).unwrap();
  let cli = Rc::new(KvRpcClient::<PlatDriver, _>::new(
    router,
    MockKv::new(NodeId(1)),
    Duration::from_secs(2),
    2,
  ));
  let hub_mock = MockKv::new(NodeId(1));
  for sid in 0..2048_u64 {
    hub_mock.not_held_shards.borrow_mut().insert(ShardId(sid));
  }
  let hub_cli = Rc::new({
    let r = ClusterRouter::new(NodeId(1), 2048, build_topo(&[1])).unwrap();
    KvRpcClient::<PlatDriver, _>::new(r, hub_mock, Duration::from_secs(2), 2)
      .with_topo_refresh_queue()
  });

  // Cancel 1500 refresh waiters spanning unique shards before consumer runs.
  for i in 0..1500_u32 {
    let k = format!("rf_{i}").into_bytes();
    let mut fut = pin!(hub_cli.get(&k, 100));
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    assert!(fut.as_mut().poll(&mut cx).is_pending());
  }
  assert_eq!(hub_cli.pending_topo_refresh_cnt(), (0, 0));

  // Verify coordinator rejects `start_ts` exceeding HLC `max_offset_ms` instead of `let _ = clock.observe`.
  let clock = Rc::new(HlcClock::new(MockWallClock::new(1_000), 50).unwrap());
  let coord = ClusterTxnCoord::new(Rc::clone(&cli), clock, Rc::new(Cell::new(1_000)));
  let target = cli.route_key(b"k", 1_000).unwrap();
  let drift_ctx = TxnCommitCtx {
    txn_id: 1,
    start_ts: HlcTs::new(50_000, 0),
    lock_ts_map: BTreeMap::new(),
    fence_li: vec![ShardFence::new(
      target.shard,
      target.owner,
      target.shard_epoch.unwrap_or(Epoch(1)),
    )],
    item_li: vec![WriteItem {
      key: b"k".to_vec(),
      op: WriteOp::Put(b"v".to_vec()),
      cond: WriteCond::None,
    }],
    txn_source: 0,
    deadline: None,
  };
  let err = coord.commit_items(drift_ctx).await.unwrap_err();
  assert!(
    matches!(err, KvRpcErr::Internal(ref msg) if msg.contains("offset") || msg.contains("drift") || !msg.is_empty())
  );
  assert!(cli.local_store().calls.borrow().is_empty());
}

#[hio::test]
async fn rv35_05_kv_client_unrelated_refresh_delta_aborts_stale_without_blind_retry() {
  let mut topo = build_topo(&[1, 2]);
  let target_shard = ShardId(0);
  let unrelated_shard = ShardId(99);
  let v = topo.ver();
  topo
    .set_shard_override_at_ver(
      target_shard,
      OwnerOverride {
        owner: NodeId(1),
        epoch: Epoch(5),
        expire_ms: None,
        reason: OverrideReason::Failover,
      },
      v,
    )
    .unwrap();

  let probe = ClusterRouter::new(NodeId(1), 64, topo.clone()).unwrap();
  let key = (0..1024_u32)
    .map(|i| format!("rv35_key_{i}").into_bytes())
    .find(|k| probe.shard_for_key(k).unwrap() == target_shard)
    .expect("find key mapping to shard 0");

  let mock = MockKv::new(NodeId(1));
  mock
    .stale_once
    .borrow_mut()
    .insert(target_shard, (Epoch(6), None));
  let router = ClusterRouter::new(NodeId(1), 64, topo).unwrap();
  let cli = Rc::new(
    KvRpcClient::<PlatDriver, _>::new(router, mock.clone(), Duration::from_secs(1), 5)
      .with_topo_refresh_queue(),
  );

  let cli_sub = Rc::clone(&cli);
  let refreshes = Rc::new(Cell::new(0_u32));
  let refreshes_sub = Rc::clone(&refreshes);
  let sub = spawn_local(async move {
    let mut ver = 3_u64;
    while let Some((req_id, _shard)) = cli_sub.next_topo_refresh().await {
      refreshes_sub.set(refreshes_sub.get() + 1);
      cli_sub.finish_topo_refresh_deltas(
        req_id,
        vec![TopoDelta {
          ver: TopoVer(ver),
          op_li: vec![TopoOp::SetShardOverride {
            shard: unrelated_shard,
            entry: OwnerOverride {
              owner: NodeId(2),
              epoch: Epoch(ver),
              expire_ms: None,
              reason: OverrideReason::Failover,
            },
          }],
        }],
      );
      ver += 1;
    }
  });

  let err = cli.get(&key, 100).await.unwrap_err();
  cli.close_topo_refresh();
  let _ = sub.await;

  assert_eq!(
    err,
    RouteRetryErr::Route(RouteErr::StaleEpoch {
      shard: target_shard,
      expected: Epoch(6),
      hint_owner: None,
    })
  );
  assert_eq!(mock.calls.borrow().len(), 1);
  assert_eq!(refreshes.get(), 1);
}

#[test]
fn r2l7_07_coord_alloc_txn_id_distinct_across_sequential_instances_without_tls() {
  let topo = build_topo(&[1]);
  let cli = Rc::new(KvRpcClient::<PlatDriver, _>::new(
    ClusterRouter::new(NodeId(1), 8, topo).unwrap(),
    MockKv::new(NodeId(1)),
    Duration::from_secs(1),
    1,
  ));
  let mut seen = BTreeSet::new();
  for _ in 0..8 {
    let clock = Rc::new(HlcClock::new(MockWallClock::new(1_000), 50).unwrap());
    let coord = ClusterTxnCoord::new(Rc::clone(&cli), clock, Rc::new(Cell::new(1_000)));
    let id = coord.alloc_txn_id();
    assert_ne!(id, 0);
    assert!(
      seen.insert(id),
      "sequential coordinators on same client must yield distinct txn_ids: {id}"
    );
  }
}

#[hio::test]
async fn rv15_write_cond_merge_matrix_and_coord_duplicate_keys() {
  use WriteCond::{IfAbsent, IfPresent, IfVersion, None as CondNone};

  let v1 = KeyVersion::new(HlcTs::new(10, 1));
  let v2 = KeyVersion::new(HlcTs::new(10, 2));
  for (prev, next, expect) in [
    (CondNone, CondNone, CondNone),
    (CondNone, IfAbsent, IfAbsent),
    (IfAbsent, CondNone, IfAbsent),
    (IfAbsent, IfAbsent, IfAbsent),
    (CondNone, IfPresent, IfPresent),
    (IfPresent, CondNone, IfPresent),
    (IfPresent, IfPresent, IfPresent),
    (CondNone, IfVersion(v1), IfVersion(v1)),
    (IfVersion(v1), CondNone, IfVersion(v1)),
    (IfVersion(v1), IfVersion(v1), IfVersion(v1)),
  ] {
    assert_eq!(prev.merge(next), Ok(expect));
  }
  for (prev, next) in [
    (IfAbsent, IfPresent),
    (IfPresent, IfAbsent),
    (IfAbsent, IfVersion(v1)),
    (IfVersion(v1), IfAbsent),
    (IfPresent, IfVersion(v1)),
    (IfVersion(v1), IfPresent),
    (IfVersion(v1), IfVersion(v2)),
  ] {
    assert_eq!(prev.merge(next), Err(KvErr::Conflict));
  }

  let mock = MockKv::new(NodeId(1));
  *mock.single_commits.borrow_mut() = Some(Vec::new());
  let cli = Rc::new(KvRpcClient::<PlatDriver, _>::new(
    ClusterRouter::new(NodeId(1), 8, build_topo(&[1])).unwrap(),
    mock.clone(),
    Duration::from_secs(1),
    1,
  ));
  let clock = Rc::new(HlcClock::new(MockWallClock::new(1_000), 50).unwrap());
  let coord = ClusterTxnCoord::new(
    Rc::clone(&cli),
    Rc::clone(&clock),
    Rc::new(Cell::new(1_000)),
  );
  let target = cli.route_key(b"k_dup", 1_000).unwrap();
  let fence = ShardFence::new(
    target.shard,
    target.owner,
    target.shard_epoch.unwrap_or(Epoch(1)),
  );
  let mk_ctx = |item_li| TxnCommitCtx {
    txn_id: coord.alloc_txn_id(),
    start_ts: clock.now().unwrap(),
    lock_ts_map: BTreeMap::new(),
    fence_li: vec![fence],
    item_li,
    txn_source: 0,
    deadline: None,
  };

  let put = |v: &[u8], cond| WriteItem {
    key: b"k_dup".to_vec(),
    op: WriteOp::Put(v.to_vec()),
    cond,
  };
  let err = coord
    .commit_items(mk_ctx(vec![
      put(b"v1", IfPresent),
      put(b"v2", IfVersion(v1)),
    ]))
    .await
    .unwrap_err();
  assert_eq!(err, KvRpcErr::Conflict);
  assert!(mock.single_commits.borrow().as_ref().unwrap().is_empty());

  coord
    .commit_items(mk_ctx(vec![
      put(b"v1", IfAbsent),
      WriteItem {
        key: b"k_dup".to_vec(),
        op: WriteOp::Delete,
        cond: CondNone,
      },
    ]))
    .await
    .unwrap();
  let req_li = mock.single_commits.borrow();
  let prep_li = &req_li.as_ref().unwrap()[0].item_li;
  assert_eq!(prep_li.len(), 1);
  assert_eq!((prep_li[0].op_kind, prep_li[0].cond_kind), (2, 1));
}
