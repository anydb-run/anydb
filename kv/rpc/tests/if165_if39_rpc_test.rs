use core::{
  cell::{Cell, RefCell},
  future::Future,
  pin::pin,
  task::{Context, Waker},
};
use std::{
  collections::BTreeMap,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  rc::Rc,
  time::Duration,
};

use anydb_cluster_route::{
  ClusterRouter, RetrySelector, RetryState, RouteErr, RouteResult, RouteRetryErr, RouteTarget,
  StaleInfo, StaleStep, TransportKind,
};
use anydb_cluster_topo::{OverrideReason, OwnerOverride, TopoView, single_endpoint_set};
use anydb_kv_rpc::{
  ClusterTxnCoord, KV_WIRE_VERSION, KvLocalStore, KvPollCdcReq, KvPollCdcResp, KvRpcClient,
  KvRpcErr, KvRpcServer, KvScanItem, KvScanReq, KvTxnAbortReq, KvTxnCommitReq, KvTxnCommitResp,
  KvTxnDeleteRangeReq, KvTxnDeleteRangeResp, KvTxnGetReq, KvTxnGetResp, KvTxnLockReq,
  KvTxnLockResp, KvTxnPrepareReq, KvTxnPrepareResp, KvTxnScanReq, KvTxnScanResp, KvTxnStatusReq,
  KvTxnStatusResp, KvTxnUnlockPessReq, KvTxnUnlockReq, TXN_SCAN_OK,
};
use anydb_spi_cluster::NodeRoleMask;
use anydb_spi_kv::KeyRange;
use anydb_spi_type::{DeadlineMs, Epoch, NetClass, NodeId, PlaneMask, ShardId};
use hio::{PlatDriver, PlatPlatform, current_net_core, spawn_local, time::sleep};
use hio_exec::{Executor, try_now_ms, yield_now};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_rpc::RpcClient;
use hio_trait::{Clock, DriverCfg, IoDriver, IoResult, Platform};
use hlc_clock::{HlcClock, HlcTs, SysWallClock};

async fn retry_with_state<T, F, Fut>(
  router: &ClusterRouter,
  key: &[u8],
  now_ms: DeadlineMs,
  max_retry: u32,
  mut exec: F,
) -> RouteResult<T>
where
  F: FnMut(RouteTarget) -> Fut,
  Fut: Future<Output = RouteResult<T>>,
{
  let mut state = RetryState::new();
  let mut sel = RetrySelector::Key(key);
  loop {
    let target = state.resolve(router, &mut sel, now_ms)?;
    match exec(target).await {
      Ok(val) => return Ok(val),
      Err(RouteErr::StaleEpoch {
        shard,
        expected,
        hint_owner,
      }) => {
        let stale = StaleInfo {
          target,
          shard,
          expected,
          hint_owner,
        };
        if state.prepare_stale(router, &mut sel, stale, now_ms, max_retry)?
          == StaleStep::NeedRefresh
        {
          state.finish_stale(router, &mut sel, stale, now_ms, false)?;
        }
      }
      Err(err) => return Err(err),
    }
  }
}

fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

type HintMap = Rc<RefCell<BTreeMap<ShardId, (Epoch, Option<NodeId>)>>>;
type RoutedCallLog = Rc<RefCell<Vec<(NodeId, Option<Epoch>)>>>;

#[derive(Clone)]
struct StaleRetryMockKv {
  hint_map: HintMap,
  routed_calls: RoutedCallLog,
  scan_delay: Option<Duration>,
}

impl StaleRetryMockKv {
  fn new() -> Self {
    Self {
      hint_map: Rc::new(RefCell::new(BTreeMap::new())),
      routed_calls: Rc::new(RefCell::new(Vec::new())),
      scan_delay: None,
    }
  }
}

impl KvLocalStore for StaleRetryMockKv {
  async fn get(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    _key: &[u8],
  ) -> Result<Option<Vec<u8>>, KvRpcErr> {
    self.routed_calls.borrow_mut().push((NodeId(1), epoch));
    if let Some(&(expected, hint_owner)) = self.hint_map.borrow().get(&shard) {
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
    epoch: Option<Epoch>,
    _k: Vec<u8>,
    _v: Vec<u8>,
  ) -> Result<(), KvRpcErr> {
    if let Some(&(expected, hint_owner)) = self.hint_map.borrow().get(&shard)
      && epoch != Some(expected)
    {
      return Err(KvRpcErr::StaleEpoch {
        shard,
        expected,
        hint_owner,
      });
    }
    Ok(())
  }

  async fn delete(&self, _s: ShardId, _e: Option<Epoch>, _k: Vec<u8>) -> Result<(), KvRpcErr> {
    Ok(())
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
    req: KvTxnScanReq,
  ) -> Result<KvTxnScanResp, KvRpcErr> {
    self.routed_calls.borrow_mut().push((NodeId(1), epoch));
    if let Some(&(expected, hint_owner)) = self.hint_map.borrow().get(&shard)
      && epoch != Some(expected)
    {
      return Err(KvRpcErr::StaleEpoch {
        shard,
        expected,
        hint_owner,
      });
    }
    let mut item_li = Vec::new();
    if let Some(delay) = self.scan_delay {
      sleep(delay).await;
      for key in [b"a", b"b"] {
        if key.as_slice() >= req.start.as_slice()
          && (req.end.is_empty() || key.as_slice() < req.end.as_slice())
        {
          item_li.push(KvScanItem {
            key: key.to_vec(),
            val: b"v".to_vec(),
          });
        }
      }
    }
    let has_more = item_li.len() > req.limit as usize;
    item_li.truncate(req.limit as usize);
    Ok(KvTxnScanResp {
      state: TXN_SCAN_OK,
      item_li,
      has_more,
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
    _r: KvTxnPrepareReq,
    _ts: HlcTs,
  ) -> Result<KvTxnCommitResp, KvRpcErr> {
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
async fn if165_post_gc_stale_hints_rejected_across_sync_async_get_and_scan_retry() {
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
  topo.begin_drain(NodeId(3), 1, DeadlineMs(20)).unwrap();

  let probe_router = ClusterRouter::new(NodeId(1), 8, topo.clone()).unwrap();
  let key = b"if165:k".to_vec();
  let shard = probe_router.shard_for_key(&key).unwrap();
  let v = topo.ver();
  topo
    .set_shard_override_at_ver(
      shard,
      OwnerOverride {
        owner: NodeId(1),
        epoch: Epoch(9),
        expire_ms: None,
        reason: OverrideReason::Failover,
      },
      v,
    )
    .unwrap();
  let clear_v = topo.ver();
  topo.clear_shard_override(shard, clear_v).unwrap();
  let cur_v = topo.ver();
  assert_eq!(topo.compact_tombstones(cur_v), 1);
  assert_eq!(topo.shard_max_epoch(shard), Some(Epoch(9)));

  for stale_ep in [Epoch(8), Epoch(9)] {
    let r_sync = ClusterRouter::new(NodeId(1), 8, topo.clone()).unwrap();
    let mut seen_owners = Vec::new();
    let err = retry_with_state(&r_sync, &key, DeadlineMs(100), 2, |target| {
      seen_owners.push((target.owner, target.shard_epoch));
      let len = seen_owners.len();
      async move {
        if len == 1 {
          Err(RouteErr::StaleEpoch {
            shard,
            expected: stale_ep,
            hint_owner: Some(NodeId(2)),
          })
        } else {
          Ok(())
        }
      }
    })
    .await
    .unwrap_err();
    assert!(matches!(err, RouteErr::StaleEpoch { .. }));
    assert_eq!(seen_owners.len(), 1);

    let r_async = ClusterRouter::new(NodeId(1), 8, topo.clone()).unwrap();
    let mut seen_async = Vec::new();
    let err_a = retry_with_state(&r_async, &key, DeadlineMs(100), 2, |target| {
      seen_async.push((target.owner, target.shard_epoch));
      async move {
        Err::<(), RouteErr>(RouteErr::StaleEpoch {
          shard,
          expected: stale_ep,
          hint_owner: Some(NodeId(2)),
        })
      }
    })
    .await
    .unwrap_err();
    assert!(matches!(err_a, RouteErr::StaleEpoch { .. }));
    assert_eq!(seen_async.len(), 1);
  }

  let r_ok = ClusterRouter::new(NodeId(1), 8, topo.clone()).unwrap();
  let mut seen_ok = Vec::new();
  retry_with_state(&r_ok, &key, DeadlineMs(100), 2, |target| {
    seen_ok.push((target.owner, target.shard_epoch));
    async move {
      if target.shard_epoch != Some(Epoch(10)) {
        Err(RouteErr::StaleEpoch {
          shard,
          expected: Epoch(10),
          hint_owner: Some(NodeId(2)),
        })
      } else {
        Ok(())
      }
    }
  })
  .await
  .unwrap();
  assert_eq!(seen_ok.last().copied(), Some((NodeId(2), Some(Epoch(10)))));

  let mock_kv = StaleRetryMockKv::new();
  let client: KvRpcClient<PlatDriver, _> = KvRpcClient::new(
    ClusterRouter::new(NodeId(1), 8, topo.clone()).unwrap(),
    mock_kv.clone(),
    Duration::from_secs(2),
    2,
  );
  for (ep, hint) in [
    (Epoch(8), Some(NodeId(2))),
    (Epoch(9), Some(NodeId(2))),
    (Epoch(10), Some(NodeId(3))),
  ] {
    mock_kv.hint_map.borrow_mut().insert(shard, (ep, hint));
    mock_kv.routed_calls.borrow_mut().clear();
    let get_err = client.get(&key, 100).await.unwrap_err();
    assert_eq!(
      get_err,
      RouteRetryErr::Route(RouteErr::StaleEpoch {
        shard,
        expected: ep,
        hint_owner: hint,
      })
    );
    assert_eq!(mock_kv.routed_calls.borrow().len(), 1);

    mock_kv.routed_calls.borrow_mut().clear();
    let target = client.route_shard(shard, 100).unwrap();
    let err_scan = client
      .txn_scan_shard_with_budget(
        target,
        KvTxnScanReq {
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
        },
        client.call_budget(None).unwrap(),
        100,
      )
      .await
      .unwrap_err();
    assert!(matches!(err_scan, KvRpcErr::StaleEpoch { .. }));
    assert_eq!(mock_kv.routed_calls.borrow().len(), 1);
  }

  let ep2 = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 2)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let addr2 = ep2.local_addr().unwrap();
  let srv2 = KvRpcServer::new(ep2, StaleRetryMockKv::new());
  let t2 = spawn_local(async move {
    let _ = srv2.serve().await;
  });
  let cli_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 1)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  client.add_peer(
    NodeId(2),
    RpcClient::new(cli_ep.connect(addr2).await.unwrap()),
  );
  mock_kv
    .hint_map
    .borrow_mut()
    .insert(shard, (Epoch(10), Some(NodeId(2))));
  let target = client.route_shard(shard, 100).unwrap();
  let resp = client
    .txn_scan_shard_with_budget(
      target,
      KvTxnScanReq {
        wire_ver: KV_WIRE_VERSION,
        shard_id: shard.0,
        epoch: None,
        start: key,
        end: Vec::new(),
        reverse: false,
        key_only: false,
        limit: 10,
        read_ms: 100,
        read_log: 0,
      },
      client.call_budget(None).unwrap(),
      100,
    )
    .await
    .unwrap();
  assert_eq!(resp.state, TXN_SCAN_OK);
  t2.abort();
}

struct SimClockPlatDriver {
  plat: Rc<PlatDriver>,
  now_ns: Cell<u64>,
}

impl SimClockPlatDriver {
  fn new(plat: Rc<PlatDriver>, start_ms: u64) -> Self {
    Self {
      plat,
      now_ns: Cell::new(start_ms.saturating_mul(1_000_000)),
    }
  }
}

impl Clock for SimClockPlatDriver {
  fn now_ns(&self) -> u64 {
    self.now_ns.get()
  }
}

impl IoDriver for SimClockPlatDriver {
  type Wake = <PlatDriver as IoDriver>::Wake;

  fn local_wake(&self) -> Self::Wake {
    self.plat.local_wake()
  }

  fn flush_submit(&self) -> IoResult<usize> {
    self.plat.flush_submit()
  }

  fn submit_wait(&self, timeout: Option<Duration>) -> IoResult<usize> {
    if let Some(dur) = timeout {
      let step_ns = u64::try_from(dur.as_nanos()).unwrap_or(u64::MAX).max(1);
      self.now_ns.set(self.now_ns.get().saturating_add(step_ns));
      self.plat.submit_wait(Some(Duration::ZERO))
    } else {
      self.plat.submit_wait(timeout)
    }
  }

  fn reclaim_idle(&self) {
    self.plat.reclaim_idle();
  }
}

#[test]
fn if39_controllable_clock_refresh_timeout_single_flight_coalesce_and_1000_cancel() {
  let (plat, _wake) = <PlatPlatform as Platform>::new_driver(&DriverCfg::new()).unwrap();
  let sim = Rc::new(SimClockPlatDriver::new(Rc::clone(&plat), 1_000));
  let exec = Executor::with_driver_clock(Rc::clone(&sim));
  exec.block_on(Box::pin(async move {
    let mut topo = TopoView::default();
    topo
      .join_member(
        NodeId(1),
        1,
        single_endpoint_set(loopback(), NetClass::Private, PlaneMask::ALL).unwrap(),
        NodeRoleMask::DATA,
        DeadlineMs(1),
      )
      .unwrap();
    topo
      .activate_member(NodeId(1), 1, NodeRoleMask::DATA, DeadlineMs(2))
      .unwrap();

    let kv = StaleRetryMockKv::new();
    let client: Rc<KvRpcClient<PlatDriver, _>> = Rc::new(
      KvRpcClient::new(
        ClusterRouter::new(NodeId(1), 4, topo.clone()).unwrap(),
        kv.clone(),
        Duration::from_millis(50),
        2,
      )
      .with_topo_refresh_queue(),
    );
    let key = b"if39:k".to_vec();
    let shard = client.route_key(&key, 100).unwrap().shard;
    kv.hint_map.borrow_mut().insert(shard, (Epoch(2), None));

    let t_get = spawn_local({
      let c = Rc::clone(&client);
      let k = key.clone();
      async move { c.get(&k, 100).await }
    });
    let t_put = spawn_local({
      let c = Rc::clone(&client);
      let k = key.clone();
      async move { c.put(k, b"v".to_vec(), 100).await }
    });
    let t_scan = spawn_local({
      let c = Rc::clone(&client);
      let k = key.clone();
      async move {
        let tgt = c.route_shard(shard, 100).unwrap();
        c.txn_scan_shard_with_budget(
          tgt,
          KvTxnScanReq {
            wire_ver: KV_WIRE_VERSION,
            shard_id: shard.0,
            epoch: None,
            start: k,
            end: Vec::new(),
            reverse: false,
            key_only: false,
            limit: 4,
            read_ms: 100,
            read_log: 0,
          },
          c.call_budget(None).unwrap(),
          100,
        )
        .await
      }
    });
    yield_now().await;
    assert_eq!(client.pending_topo_refresh_cnt(), (1, 1));
    assert!(try_now_ms().unwrap() < 1_050);

    sleep(Duration::from_millis(50)).await;
    assert_eq!(
      t_get.await.unwrap().unwrap_err().to_string(),
      RouteErr::Transport {
        kind: TransportKind::Timeout,
        detail: Box::from("timeout"),
      }
      .to_string()
    );
    assert_eq!(
      t_put.await.unwrap().unwrap_err().to_string(),
      RouteErr::Transport {
        kind: TransportKind::Timeout,
        detail: Box::from("timeout"),
      }
      .to_string()
    );
    assert_eq!(t_scan.await.unwrap().unwrap_err(), KvRpcErr::Timeout);
    assert_eq!(client.pending_topo_refresh_cnt(), (0, 0));

    for _ in 0..1_000_usize {
      let mut fut = pin!(client.get(&key, 100));
      let waker = Waker::noop();
      let mut cx = Context::from_waker(waker);
      assert!(fut.as_mut().poll(&mut cx).is_pending());
    }
    assert_eq!(client.pending_topo_refresh_cnt(), (0, 0));

    topo
      .join_member(
        NodeId(2),
        1,
        single_endpoint_set(loopback(), NetClass::Private, PlaneMask::ALL).unwrap(),
        NodeRoleMask::DATA,
        DeadlineMs(3),
      )
      .unwrap();
    topo
      .activate_member(NodeId(2), 1, NodeRoleMask::DATA, DeadlineMs(4))
      .unwrap();
    let mut new_topo = topo.clone();
    let v = new_topo.ver();
    new_topo
      .set_shard_override_at_ver(
        shard,
        OwnerOverride {
          owner: NodeId(1),
          epoch: Epoch(2),
          expire_ms: None,
          reason: OverrideReason::Failover,
        },
        v,
      )
      .unwrap();

    let w1_done = Rc::new(Cell::new(false));
    let mut fut1 = Box::pin(client.get(&key, 100));
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    assert!(fut1.as_mut().poll(&mut cx).is_pending());
    let fut2 = spawn_local({
      let c = Rc::clone(&client);
      let k = key.clone();
      let flag = Rc::clone(&w1_done);
      async move {
        let res = c.get(&k, 100).await;
        flag.set(true);
        res
      }
    });
    yield_now().await;
    assert_eq!(client.pending_topo_refresh_cnt(), (1, 1));
    drop(fut1);
    assert_eq!(client.pending_topo_refresh_cnt(), (1, 1));

    let (req_id, req_shard) = client.next_topo_refresh().await.unwrap();
    assert_eq!(req_shard, shard);
    kv.hint_map.borrow_mut().clear();
    client.finish_topo_refresh_snapshot(req_id, Some(new_topo.snapshot()));
    assert_eq!(fut2.await.unwrap().unwrap(), Some(b"ok".to_vec()));
    assert!(w1_done.get());
    assert_eq!(client.pending_topo_refresh_cnt(), (0, 0));
  }));
}

#[test]
fn ul1_25_cursor_rejects_missing_identity_and_late_page_on_executor_clock() {
  let (plat, _wake) = <PlatPlatform as Platform>::new_driver(&DriverCfg::new()).unwrap();
  let sim = Rc::new(SimClockPlatDriver::new(plat, 1_000));
  let exec = Executor::with_driver_clock(sim);
  exec.block_on(Box::pin(async move {
    let id = NodeId(1);
    let mut topo = TopoView::default();
    topo
      .join_member(
        id,
        1,
        single_endpoint_set(loopback(), NetClass::Private, PlaneMask::ALL).unwrap(),
        NodeRoleMask::DATA,
        DeadlineMs(1),
      )
      .unwrap();
    topo
      .activate_member(id, 1, NodeRoleMask::DATA, DeadlineMs(2))
      .unwrap();
    let mut kv = StaleRetryMockKv::new();
    kv.scan_delay = Some(Duration::from_millis(600));
    let client = Rc::new(KvRpcClient::<PlatDriver, _>::new(
      ClusterRouter::new(id, 1, topo.clone()).unwrap(),
      kv.clone(),
      Duration::from_secs(3),
      2,
    ));
    let coord = ClusterTxnCoord::new(
      Rc::clone(&client),
      Rc::new(HlcClock::new(SysWallClock, 500).unwrap()),
      Rc::new(Cell::new(1_000)),
    );
    let range = KeyRange::forward(b"a", b"z", 1);
    // Historical timestamps fail closed because the unleased cursor carries no reader lease.
    assert!(matches!(
      coord.scan_cursor(range.clone(), HlcTs::new(10, 7), None),
      Err(KvRpcErr::SnapshotTooOld)
    ));
    let ts = HlcTs::new(u64::MAX, u32::MAX);
    // A successful response on an unversioned default route is not a cursor identity.
    let mut missing = coord.scan_cursor(range.clone(), ts, None).unwrap();
    assert_eq!(
      missing.next_page().await.unwrap_err(),
      KvRpcErr::SnapshotTooOld
    );
    assert_eq!(&*kv.routed_calls.borrow(), &[(id, None)]);

    let delta = topo
      .set_shard_override_at_ver(
        ShardId(0),
        OwnerOverride {
          owner: id,
          epoch: Epoch(1),
          expire_ms: None,
          reason: OverrideReason::Failover,
        },
        topo.ver(),
      )
      .unwrap();
    assert!(client.apply_delta(&delta).unwrap());
    let deadline = DeadlineMs(try_now_ms().unwrap() + 1_000);
    let mut cursor = coord.scan_cursor(range, ts, Some(deadline)).unwrap();
    let (first, more) = cursor.next_page().await.unwrap();
    assert_eq!(first[0].key, b"a");
    assert!(more && try_now_ms().unwrap() < deadline.get());
    assert_eq!(cursor.next_page().await.unwrap_err(), KvRpcErr::Timeout);
    assert!(try_now_ms().unwrap() >= deadline.get());
    assert_eq!(
      cursor.next_page().await.unwrap_err(),
      KvRpcErr::SnapshotTooOld
    );
    assert_eq!(
      &*kv.routed_calls.borrow(),
      &[(id, None), (id, Some(Epoch(1))), (id, Some(Epoch(1)))]
    );
  }));
}
