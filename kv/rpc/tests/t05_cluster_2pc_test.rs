use core::cell::Cell;
use std::{
  collections::BTreeMap,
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
  ClusterTxnCoord, CoordFault, KvRpcClient, KvRpcServer, ShardKvStore, TxnCommitCtx,
};
use anydb_kv_shard::{HotCfg, ShardLeaseClient, ShardMgr};
use anydb_kv_txn::scan_intents_in_range;
use anydb_mock_cluster::{MemConsensusCluster, MemConsensusDriver};
use anydb_mock_obj::MemObjStore;
use anydb_spi_cluster::{
  ConsensusDriver, ConsensusEvent, DriverResult, LeaseGrant, LeaseSpi, NodeRoleMask,
  ProposalTicket, Slot,
};
use anydb_spi_kv::{ShardFence, WriteCond, WriteItem, WriteOp};
use anydb_spi_type::{DeadlineMs, Epoch, NetClass, NodeId, PlaneMask, ShardId};
use hio::{JoinHandle, PlatDriver, current_net_core, spawn_local};
use hio_cache::RegionCfg;
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_rpc::RpcClient;
use hlc_clock::{HlcClock, WallClock};

const SHARD_CNT: u32 = 8;
const STAGE_ROUNDS: usize = 100;

thread_local! {
  static TMP_SEQ: Cell<u64> = const { Cell::new(0) };
}

fn next_dir(tag: &str) -> PathBuf {
  let seq = TMP_SEQ.with(|c| {
    let n = c.get() + 1;
    c.set(n);
    n
  });
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-t05-{tag}-{}-{nonce}-{seq}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  let _ = fs::create_dir_all(&dir);
  dir
}

fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

struct AutoPumpDriver {
  cluster: MemConsensusCluster,
  inner: MemConsensusDriver,
}

impl ConsensusDriver for AutoPumpDriver {
  async fn propose(&mut self, payload: &[u8]) -> DriverResult<ProposalTicket> {
    let ticket = self.inner.propose(payload).await?;
    self.cluster.pump();
    Ok(ticket)
  }

  fn drain_events(&mut self) -> Vec<ConsensusEvent> {
    self.cluster.pump();
    self.inner.drain_events()
  }

  fn committed_slot(&self) -> Option<Slot> {
    self.inner.committed_slot()
  }

  async fn compact_through(&mut self, through: Slot, state_byte: &[u8]) -> DriverResult<()> {
    self.inner.compact_through(through, state_byte).await
  }

  fn fence(&mut self) {
    self.inner.fence();
  }

  fn is_fenced(&self) -> bool {
    self.inner.is_fenced()
  }
}

async fn make_mgr(
  dir: &Path,
  node_id: u64,
  obj: MemObjStore,
  clock_ms: Rc<Cell<u64>>,
) -> Rc<ShardMgr<MemObjStore, PlatDriver>> {
  let driver = hio::try_current_driver().expect("active hio driver");
  let cache_dir = dir.join(format!("cache-n{node_id}"));
  let disk = open_region_cache(driver, RegionCfg::new(&cache_dir, 2, 16 * 1024))
    .await
    .unwrap();
  let cache = HybridCache::new(512 * 1024, disk, obj.clone());
  Rc::new(
    ShardMgr::new(
      NodeId::new(node_id),
      1_000_000,
      obj,
      cache,
      HotCfg::default(),
    )
    .unwrap()
    .with_clock_ms(clock_ms),
  )
}

#[derive(Clone)]
struct SharedWallClock(Rc<Cell<u64>>);

impl WallClock for SharedWallClock {
  fn now_ms(&self) -> u64 {
    self.0.get()
  }
}

struct NodeStack {
  id: NodeId,
  mgr: Rc<ShardMgr<MemObjStore, PlatDriver>>,
  store: ShardKvStore<MemObjStore, PlatDriver, SharedWallClock>,
  addr: SocketAddr,
  srv_task: JoinHandle<()>,
}

async fn total_durable_intents(
  nodes: &[NodeStack],
  now_ms: u64,
) -> usize {
  let mut total = 0_usize;
  for n in nodes {
    for sid in 0..u64::from(SHARD_CNT) {
      if let Ok(eng) = n.mgr.engine(ShardId::new(sid), now_ms) {
        total = total.saturating_add(scan_intents_in_range(&eng, b"", b"").await.unwrap().len());
      }
    }
  }
  total
}

#[hio::test]
async fn t05_3node_coordinator_crash_failover_100_rounds_per_stage_zero_partial_zero_leaks() {
  let dir = next_dir("cluster");
  let obj = MemObjStore::new();
  let now_cell = Rc::new(Cell::new(10_000_u64));
  let hlc = Rc::new(HlcClock::new(SharedWallClock(Rc::clone(&now_cell)), 500).unwrap());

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

  let base_router = ClusterRouter::new(NodeId(1), SHARD_CNT, topo.clone()).unwrap();
  // Assign each shard explicitly to node (sid % 3) + 1 at epoch 1 so ownership is deterministic.
  let mut shard_epoch_li = vec![1_u64; SHARD_CNT as usize];
  let mut shard_owner_li = vec![NodeId(1); SHARD_CNT as usize];
  for (sid, owner_slot) in shard_owner_li.iter_mut().enumerate() {
    let owner = NodeId(((sid % 3) + 1) as u64);
    *owner_slot = owner;
    let v = topo.ver();
    topo
      .set_shard_override_at_ver(
        ShardId(sid as u64),
        OwnerOverride {
          owner,
          epoch: Epoch(1),
          expire_ms: None,
          reason: OverrideReason::Failover,
        },
        v,
      )
      .unwrap();
  }

  let cluster = MemConsensusCluster::new(&[NodeId(1), NodeId(2), NodeId(3)]);
  let mut lease_clients = Vec::with_capacity(3);
  let mut nodes = Vec::with_capacity(3);
  for n_idx in 0..3_usize {
    let id = NodeId((n_idx + 1) as u64);
    let mgr = make_mgr(&dir, id.0, obj.clone(), Rc::clone(&now_cell)).await;
    let lease_cli = ShardLeaseClient::new(
      Rc::clone(&mgr),
      AutoPumpDriver {
        cluster: cluster.clone(),
        inner: cluster.driver(id).unwrap(),
      },
    )
    .with_quorum_timeout(Duration::from_millis(80));
    lease_clients.push(lease_cli);
    let store = ShardKvStore::with_clock(
      Rc::clone(&mgr),
      Rc::clone(&hlc),
      Rc::clone(&now_cell),
    );
    let ep = PlainEndpoint::bind(
      current_net_core(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, id.0 as u8))
        .with_mode(PlainMode::Crc32c)
        .with_max_streams_bidi(100_000),
    )
    .unwrap();
    let addr = ep.local_addr().unwrap();
    let srv = KvRpcServer::new(ep, store.clone());
    let srv_task = spawn_local(async move {
      let _ = srv.serve().await;
    });
    nodes.push(NodeStack {
      id,
      mgr,
      store,
      addr,
      srv_task,
    });
  }
  let mut shard_grant_li: Vec<Option<LeaseGrant>> = vec![None; SHARD_CNT as usize];
  for (sid, &owner) in shard_owner_li.iter().enumerate() {
    let owner_idx = (owner.0 - 1) as usize;
    let grant = lease_clients[owner_idx]
      .acquire(ShardId::new(sid as u64))
      .await
      .unwrap();
    assert_eq!(grant.epoch, Epoch(1));
    shard_grant_li[sid] = Some(grant);
  }
  let _ = &mut shard_epoch_li;

  // Pick 1 key per node (node 1, node 2, node 3) for cross-node 3-shard transactions.
  let mut keys_by_node: [Vec<u8>; 3] = [Vec::new(), Vec::new(), Vec::new()];
  let probe_router = ClusterRouter::new(NodeId(1), SHARD_CNT, topo.clone()).unwrap();
  for i in 0..500_u32 {
    let k = format!("cross-key-{i:04}").into_bytes();
    let t = probe_router.route(&k, DeadlineMs(now_cell.get())).unwrap();
    let idx = (t.owner.0 - 1) as usize;
    if keys_by_node[idx].is_empty() {
      keys_by_node[idx] = k;
    }
    if keys_by_node.iter().all(|v| !v.is_empty()) {
      break;
    }
  }
  assert!(keys_by_node.iter().all(|v| !v.is_empty()));
  let k_local = keys_by_node[0].clone();
  keys_by_node.sort();
  let [k_primary, k_sec1, k_sec2] = keys_by_node;

  // Helper to build a coordinator client on node `coord_node_idx` connected to the other 2 nodes.
  let cli_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 99))
      .with_mode(PlainMode::Crc32c)
      .with_max_streams_bidi(100_000),
  )
  .unwrap();

  let client1 = Rc::new(KvRpcClient::new(
    ClusterRouter::new(NodeId(1), SHARD_CNT, topo.clone()).unwrap(),
    nodes[0].store.clone(),
    Duration::from_secs(2),
    3,
  ));
  for peer in &nodes[1..] {
    let conn = cli_ep.connect(peer.addr).await.unwrap();
    client1.add_peer(peer.id, RpcClient::new(conn));
  }

  // 1. Single-bucket local fast path: 0 remote RPCs!
  let coord_local = ClusterTxnCoord::new(Rc::clone(&client1), Rc::clone(&hlc), Rc::clone(&now_cell));
  let remote_before = client1.remote_rpc_cnt();
  let local_target = client1.route_key(&k_local, now_cell.get()).unwrap();
  coord_local
    .commit_items(TxnCommitCtx {
      txn_id: coord_local.alloc_txn_id(),
      start_ts: hlc.now().unwrap(),
      lock_ts_map: BTreeMap::new(),
      fence_li: vec![ShardFence {
        shard: local_target.shard,
        owner: local_target.owner,
        epoch: local_target.shard_epoch.unwrap_or(Epoch(1)),
      }],
      item_li: vec![WriteItem {
        key: k_local.clone(),
        op: WriteOp::Put(b"local-fast".to_vec()),
        cond: WriteCond::None,
      }],
      txn_source: 0,
      deadline: None,
    })
    .await
    .unwrap();
  let _ = base_router;
  assert_eq!(client1.remote_rpc_cnt(), remote_before);
  assert_eq!(coord_local.single_bucket_fast_cnt(), 1);
  assert_eq!(
    coord_local
      .get_at(&k_local, hlc.now().unwrap())
      .await
      .unwrap(),
    Some(b"local-fast".to_vec())
  );
  assert_eq!(client1.remote_rpc_cnt(), remote_before);

  // Build replacement coordinator client on node 2 (used after killing node 1's coordinator).
  let client2 = Rc::new(KvRpcClient::new(
    ClusterRouter::new(NodeId(2), SHARD_CNT, topo.clone()).unwrap(),
    nodes[1].store.clone(),
    Duration::from_secs(2),
    3,
  ));
  for peer in [&nodes[0], &nodes[2]] {
    let conn = cli_ep.connect(peer.addr).await.unwrap();
    client2.add_peer(peer.id, RpcClient::new(conn));
  }

  // 2. Test all 3 coordinator crash stages x 100 rounds each, with primary shard failover!
  let mut next_txn_id = 10_u64;
  let stages = [
    ("prewrite", CoordFault::KillAfterPrewrite, true),
    ("primary-commit", CoordFault::KillAfterPrimaryCommit, false),
    ("mid-secondary", CoordFault::KillMidSecondary(1), false),
  ];

  for (stage_name, fault, expect_abort) in stages {
    for round in 0..STAGE_ROUNDS {
      let val_tag = format!("{stage_name}:{round:03}").into_bytes();
      let prev_p = coord_local
        .get_at(&k_primary, hlc.now().unwrap())
        .await
        .unwrap();
      let prev_s1 = coord_local
        .get_at(&k_sec1, hlc.now().unwrap())
        .await
        .unwrap();
      let prev_s2 = coord_local
        .get_at(&k_sec2, hlc.now().unwrap())
        .await
        .unwrap();

      let coord_doomed = ClusterTxnCoord::new(
        Rc::clone(&client1),
        Rc::clone(&hlc),
        Rc::clone(&now_cell),
      )
      .with_lock_ttl_ms(100)
      .with_next_txn_id(next_txn_id);
      next_txn_id += 1;

      let fence_li = [&k_primary, &k_sec1, &k_sec2]
        .into_iter()
        .map(|k| {
          let t = client1.route_key(k, now_cell.get()).unwrap();
          ShardFence {
            shard: t.shard,
            owner: t.owner,
            epoch: t.shard_epoch.unwrap_or(Epoch(1)),
          }
        })
        .collect();

      let err = coord_doomed
        .commit_items_with_fault(
          TxnCommitCtx {
            txn_id: next_txn_id,
            start_ts: hlc.now().unwrap(),
            lock_ts_map: BTreeMap::new(),
            fence_li,
            item_li: vec![
              WriteItem {
                key: k_primary.clone(),
                op: WriteOp::Put(val_tag.clone()),
                cond: WriteCond::None,
              },
              WriteItem {
                key: k_sec1.clone(),
                op: WriteOp::Put(val_tag.clone()),
                cond: WriteCond::None,
              },
              WriteItem {
                key: k_sec2.clone(),
                op: WriteOp::Put(val_tag.clone()),
                cond: WriteCond::None,
              },
            ],
            txn_source: 0,
            deadline: None,
          },
          Some(fault),
        )
        .await
        .unwrap_err();
      assert!(matches!(err, anydb_kv_rpc::KvRpcErr::Internal(_)));

      // Fail over the primary key's shard to a different owner node!
      let p_route = client1.route_key(&k_primary, now_cell.get()).unwrap();
      let p_sid = p_route.shard.0 as usize;
      let old_owner_idx = (p_route.owner.0 - 1) as usize;
      let new_owner_idx = (old_owner_idx + 1) % 3;
      let new_owner = nodes[new_owner_idx].id;

      let prev_grant = shard_grant_li[p_sid].take().expect("active shard grant");
      lease_clients[old_owner_idx]
        .revoke(prev_grant)
        .await
        .unwrap();
      let new_grant = lease_clients[new_owner_idx]
        .acquire(ShardId::new(p_sid as u64))
        .await
        .unwrap();
      let new_epoch = new_grant.epoch;
      shard_grant_li[p_sid] = Some(new_grant);
      let v = topo.ver();
      let delta = topo
        .set_shard_override_at_ver(
          ShardId(p_sid as u64),
          OwnerOverride {
            owner: new_owner,
            epoch: new_epoch,
            expire_ms: None,
            reason: OverrideReason::Failover,
          },
          v,
        )
        .unwrap();
      client1.apply_delta(&delta).unwrap();
      client2.apply_delta(&delta).unwrap();

      // Advance past lock TTL so Stage 1 (prewrite-only) locks expire and roll back cleanly.
      now_cell.set(now_cell.get() + 200);

      // Replacement coordinator on Node 2 resolves reads across all 3 keys.
      let coord_rec = ClusterTxnCoord::new(
        Rc::clone(&client2),
        Rc::clone(&hlc),
        Rc::clone(&now_cell),
      );
      let read_ts = hlc.now().unwrap();
      let got_p = coord_rec.get_at(&k_primary, read_ts).await.unwrap();
      let got_s1 = coord_rec.get_at(&k_sec1, read_ts).await.unwrap();
      let got_s2 = coord_rec.get_at(&k_sec2, read_ts).await.unwrap();

      if expect_abort {
        // Prewrite-only crash -> 0 partial commits (all 3 keys retain previous values).
        assert_eq!(got_p, prev_p);
        assert_eq!(got_s1, prev_s1);
        assert_eq!(got_s2, prev_s2);
      } else {
        // Primary-commit / mid-secondary crash -> ALL 3 keys atomically converge to val_tag.
        assert_eq!(got_p.as_deref(), Some(val_tag.as_slice()));
        assert_eq!(got_s1.as_deref(), Some(val_tag.as_slice()));
        assert_eq!(got_s2.as_deref(), Some(val_tag.as_slice()));
      }

      // Zero leaked intents across all 3 nodes!
      assert_eq!(total_durable_intents(&nodes, now_cell.get()).await, 0);
    }
  }

  for n in nodes {
    n.srv_task.abort();
  }
  let _ = fs::remove_dir_all(&dir);
}
