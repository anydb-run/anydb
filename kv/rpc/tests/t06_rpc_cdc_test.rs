use core::cell::Cell;
use std::{
  env, fs,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  path::{Path, PathBuf},
  process,
  rc::Rc,
  time::{Duration, SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{OverrideReason, OwnerOverride, TopoView, single_endpoint_set};
use anydb_kv_rpc::{
  ClusterTxnCoord, ERR_CDC_CURSOR_EXPIRED, KV_WIRE_VERSION, KvLocalStore, KvPollCdcReq,
  KvRpcClient, KvRpcErr, KvRpcServer, ShardKvStore, TxnCommitCtx, decode_err, encode_err,
  map_rpc_to_kv_err,
};
use anydb_kv_shard::{HotCfg, ShardLeaseClient, ShardMgr};
use anydb_mock_cluster::{MemConsensusCluster, MemConsensusDriver};
use anydb_mock_obj::MemObjStore;
use anydb_spi_cluster::{
  ConsensusDriver, ConsensusEvent, DriverResult, LeaseSpi, NodeRoleMask, ProposalTicket, Slot,
};
use anydb_spi_kv::{ShardFence, WriteCond, WriteItem, WriteOp};
use anydb_spi_type::{DeadlineMs, Epoch, NetClass, NodeId, PlaneMask, ShardId};
use hio::{PlatDriver, current_net_core, spawn_local};
use hio_cache::RegionCfg;
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_rpc::{CallBudget, RpcClient};
use hlc_clock::{HlcClock, HlcTs, SysWallClock};

thread_local! {
  static RPC_T06_SEQ: Cell<u64> = const { Cell::new(0) };
}

fn next_dir(tag: &str) -> PathBuf {
  let seq = RPC_T06_SEQ.with(|c| {
    let n = c.get() + 1;
    c.set(n);
    n
  });
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!(
    "anydb-rpc-t06-{tag}-{}-{nonce}-{seq}",
    process::id()
  ));
  let _ = fs::remove_dir_all(&dir);
  let _ = fs::create_dir_all(&dir);
  dir
}

fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

#[test]
fn t06_cdc_cursor_expired_wire_codec_and_mapping() {
  let err = KvRpcErr::CdcCursorExpired {
    shard: ShardId(7),
    cursor_ms: 123_456,
    cursor_log: 9,
    cursor_seq: 42,
  };
  let (code, msg) = encode_err(&err);
  assert_eq!(code, ERR_CDC_CURSOR_EXPIRED);
  assert_eq!(decode_err(code, &msg), err);
  let kv_err = map_rpc_to_kv_err(err, Epoch(3));
  assert!(kv_err.to_string().contains("cdc cursor expired"));
}

struct PumpingDriver(MemConsensusDriver, MemConsensusCluster);

impl ConsensusDriver for PumpingDriver {
  async fn propose(&mut self, payload: &[u8]) -> DriverResult<ProposalTicket> {
    let ticket = self.0.propose(payload).await?;
    self.1.pump();
    Ok(ticket)
  }

  fn drain_events(&mut self) -> Vec<ConsensusEvent> {
    self.1.pump();
    self.0.drain_events()
  }

  fn committed_slot(&self) -> Option<Slot> {
    self.0.committed_slot()
  }

  async fn compact_through(&mut self, through: Slot, state_byte: &[u8]) -> DriverResult<()> {
    self.0.compact_through(through, state_byte).await
  }

  fn fence(&mut self) {
    self.0.fence();
  }

  fn is_fenced(&self) -> bool {
    self.0.is_fenced()
  }
}

#[hio::test]
async fn t06_remote_shard_poll_cdc_resolved_ts_stale_retry_and_expired() {
  let dir = next_dir("remote");
  let obj = MemObjStore::new();
  let cluster = MemConsensusCluster::new(&[NodeId(2), NodeId(3)]);
  let now_cell = Rc::new(Cell::new(10_000_u64));
  let clock = Rc::new(HlcClock::new(SysWallClock, 500).unwrap());
  let driver = hio::try_current_driver().expect("active hio driver");

  let disk1 = open_region_cache(driver.clone(), RegionCfg::new(dir.join("c1"), 2, 16 * 1024))
    .await
    .unwrap();
  let disk2 = open_region_cache(driver, RegionCfg::new(dir.join("c2"), 2, 16 * 1024))
    .await
    .unwrap();
  let mgr1 = Rc::new(
    ShardMgr::new(
      NodeId(2),
      60_000,
      obj.clone(),
      HybridCache::new(512 * 1024, disk1, obj.clone()),
      HotCfg::default(),
    )
    .unwrap()
    .with_clock_ms(Rc::clone(&now_cell)),
  );
  let mgr2 = Rc::new(
    ShardMgr::new(
      NodeId(3),
      60_000,
      obj.clone(),
      HybridCache::new(512 * 1024, disk2, obj.clone()),
      HotCfg::default(),
    )
    .unwrap()
    .with_clock_ms(Rc::clone(&now_cell)),
  );

  let mut lc1 = ShardLeaseClient::new(
    Rc::clone(&mgr1),
    PumpingDriver(
      cluster.driver(NodeId(2)).expect("driver 2"),
      cluster.clone(),
    ),
  );
  let mut lc2 = ShardLeaseClient::new(
    Rc::clone(&mgr2),
    PumpingDriver(
      cluster.driver(NodeId(3)).expect("driver 3"),
      cluster.clone(),
    ),
  );

  let g0 = lc1.acquire(ShardId(0)).await.unwrap();
  let g1 = lc2.acquire(ShardId(1)).await.unwrap();

  let store1 = ShardKvStore::with_clock(Rc::clone(&mgr1), Rc::clone(&clock), Rc::clone(&now_cell));
  let store2 = ShardKvStore::with_clock(Rc::clone(&mgr2), Rc::clone(&clock), Rc::clone(&now_cell));

  let ep1 = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 1)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let ep2 = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 2)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let (addr1, addr2) = (ep1.local_addr().unwrap(), ep2.local_addr().unwrap());
  let _t1 = spawn_local(async move {
    let _ = KvRpcServer::new(ep1, store1).serve().await;
  });
  let _t2 = spawn_local(async move {
    let _ = KvRpcServer::new(ep2, store2).serve().await;
  });

  let mut topo = TopoView::default();
  let ep_set = single_endpoint_set(loopback(), NetClass::Private, PlaneMask::ALL).unwrap();
  for id in [NodeId(2), NodeId(3)] {
    topo
      .join_member(id, 1, ep_set.clone(), NodeRoleMask::DATA, DeadlineMs(id.0))
      .unwrap();
    topo
      .activate_member(id, 1, NodeRoleMask::DATA, DeadlineMs(id.0 + 10))
      .unwrap();
  }
  let v = topo.ver();
  topo
    .set_shard_override_at_ver(
      ShardId(0),
      OwnerOverride {
        owner: g0.owner,
        epoch: g0.epoch,
        expire_ms: None,
        reason: OverrideReason::Failover,
      },
      v,
    )
    .unwrap();
  let v = topo.ver();
  topo
    .set_shard_override_at_ver(
      ShardId(1),
      OwnerOverride {
        owner: g1.owner,
        epoch: g1.epoch,
        expire_ms: None,
        reason: OverrideReason::Failover,
      },
      v,
    )
    .unwrap();

  let router = ClusterRouter::new(NodeId(1), 2, topo.clone()).unwrap();
  let empty_cli_store = make_empty_cli_store(&dir).await;
  let client = Rc::new(
    KvRpcClient::new(router, empty_cli_store, Duration::from_secs(3), 2).with_topo_refresh_queue(),
  );
  let cli_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 9)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  client.add_peer(
    NodeId(2),
    RpcClient::new(cli_ep.connect(addr1).await.unwrap()),
  );
  client.add_peer(
    NodeId(3),
    RpcClient::new(cli_ep.connect(addr2).await.unwrap()),
  );

  let coord = ClusterTxnCoord::new(Rc::clone(&client), Rc::clone(&clock), Rc::clone(&now_cell));
  let mut k0 = Vec::new();
  let mut k1 = Vec::new();
  for i in 0..128_u32 {
    let cand = format!("rpc-cdc:{i}").into_bytes();
    let rt = client.route_key(&cand, now_cell.get()).unwrap();
    if rt.shard == ShardId(0) && k0.is_empty() {
      k0 = cand;
    } else if rt.shard == ShardId(1) && k1.is_empty() {
      k1 = cand;
    }
  }
  assert!(!k0.is_empty() && !k1.is_empty());
  let f0 = ShardFence::new(ShardId(0), g0.owner, g0.epoch);
  let _f1 = ShardFence::new(ShardId(1), g1.owner, g1.epoch);

  // Commit 3 items on shard 0 across 3 commits.
  let mut ts_li = Vec::new();
  for seq_i in 1..=3_u8 {
    let st = clock.now().unwrap();
    let res = coord
      .commit_items(TxnCommitCtx {
        txn_id: u64::from(seq_i),
        start_ts: st,
        lock_ts_map: Default::default(),
        fence_li: vec![f0],
        item_li: vec![WriteItem {
          key: k0.clone(),
          op: WriteOp::Put(vec![seq_i]),
          cond: WriteCond::None,
        }],
        txn_source: 5,
        deadline: None,
      })
      .await
      .unwrap();
    ts_li.push(res.commit_ts);
  }

  let budget = CallBudget::from_timeout(Duration::from_secs(3));
  let t0 = client.route_shard(ShardId(0), now_cell.get()).unwrap();
  let resp = client
    .poll_cdc_shard_with_budget(
      t0,
      KvPollCdcReq {
        wire_ver: KV_WIRE_VERSION,
        shard_id: 0,
        epoch: t0.shard_epoch.map(|e| e.0),
        after_ms: 0,
        after_log: 0,
        after_seq: 0,
        limit: 10,
        include_same_ts: false,
      },
      budget,
      now_cell.get(),
    )
    .await
    .unwrap();
  assert_eq!(resp.event_li.len(), 3);
  assert_eq!(resp.event_li[0].txn_source, 5);
  assert_eq!(
    HlcTs::new(resp.resolved_ms, resp.resolved_log),
    HlcTs::new(u64::MAX, u32::MAX)
  );

  // Truncate wal/1 on shard 0 -> remote poll at ZERO returns CdcCursorExpired!
  assert_eq!(
    mgr1
      .engine(ShardId(0), now_cell.get())
      .unwrap()
      .truncate_wal_before(2)
      .await
      .unwrap(),
    1
  );
  let exp_err = client
    .poll_cdc_shard_with_budget(
      t0,
      KvPollCdcReq {
        wire_ver: KV_WIRE_VERSION,
        shard_id: 0,
        epoch: t0.shard_epoch.map(|e| e.0),
        after_ms: 0,
        after_log: 0,
        after_seq: 0,
        limit: 10,
        include_same_ts: false,
      },
      budget,
      now_cell.get(),
    )
    .await
    .unwrap_err();
  assert_eq!(
    exp_err,
    KvRpcErr::CdcCursorExpired {
      shard: ShardId(0),
      cursor_ms: 0,
      cursor_log: 0,
      cursor_seq: 0,
    }
  );

  // Move shard 0 from Node 2 -> Node 3: NotHeld triggers topo refresh and retries cleanly on Node 3!
  lc1.revoke(g0).await.unwrap();
  let g0_new = lc2.acquire(ShardId(0)).await.unwrap();
  assert!(g0_new.epoch > g0.epoch);
  let mut moved_topo = topo;
  let v_mv = moved_topo.ver();
  moved_topo
    .set_shard_override_at_ver(
      ShardId(0),
      OwnerOverride {
        owner: g0_new.owner,
        epoch: g0_new.epoch,
        expire_ms: None,
        reason: OverrideReason::Failover,
      },
      v_mv,
    )
    .unwrap();
  let refresh_cli = Rc::clone(&client);
  let _refresh_task = spawn_local(async move {
    while let Some((req_id, _sh)) = refresh_cli.next_topo_refresh().await {
      refresh_cli.finish_topo_refresh_snapshot(req_id, Some(moved_topo.snapshot()));
    }
  });
  let resp_after_move = client
    .poll_cdc_shard_with_budget(
      t0,
      KvPollCdcReq {
        wire_ver: KV_WIRE_VERSION,
        shard_id: 0,
        epoch: t0.shard_epoch.map(|e| e.0),
        after_ms: ts_li[1].physical_ms,
        after_log: ts_li[1].logical,
        after_seq: 1,
        limit: 10,
        include_same_ts: false,
      },
      budget,
      now_cell.get(),
    )
    .await
    .unwrap();
  assert_eq!(resp_after_move.event_li.len(), 1);
  assert_eq!(resp_after_move.event_li[0].val, vec![3]);

  // Polling a shard not held on local node returns NotHeld.
  let unheld = ShardKvStore::try_new(Rc::clone(&mgr1))
    .unwrap()
    .poll_cdc(
      ShardId(99),
      None,
      KvPollCdcReq {
        wire_ver: KV_WIRE_VERSION,
        shard_id: 99,
        epoch: None,
        after_ms: 0,
        after_log: 0,
        after_seq: 0,
        limit: 1,
        include_same_ts: false,
      },
    )
    .await;
  assert_eq!(unheld, Err(KvRpcErr::NotHeld(ShardId(99))));

  let _ = fs::remove_dir_all(&dir);
}

async fn make_empty_cli_store(dir: &Path) -> ShardKvStore<MemObjStore, PlatDriver, SysWallClock> {
  let obj = MemObjStore::new();
  let driver = hio::try_current_driver().expect("active hio driver");
  let disk = open_region_cache(driver, RegionCfg::new(dir.join("cli-empty"), 2, 16 * 1024))
    .await
    .unwrap();
  let cache = HybridCache::new(64 * 1024, disk, obj.clone());
  let cli_mgr = Rc::new(ShardMgr::new(NodeId(1), 60_000, obj, cache, HotCfg::default()).unwrap());
  ShardKvStore::try_new(cli_mgr).unwrap()
}
