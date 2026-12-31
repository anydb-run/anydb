//! Integration test verifying IF150 monotonic skew isolation from HLC intent TTL and failover.

use core::cell::Cell;
use std::{collections::BTreeMap, fs, rc::Rc, time::Duration};

use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{OverrideReason, OwnerOverride, TopoView, single_endpoint_set};
use anydb_kv_rpc::{
  ClusterTxnCoord, KvRpcClient, KvRpcErr, KvRpcServer, ShardKvStore, TxnCommitCtx,
};
use anydb_kv_shard::ShardLeaseClient;
use anydb_mock_cluster::MemConsensusCluster;
use anydb_mock_obj::MemObjStore;
use anydb_spi_cluster::{LeaseSpi, NodeRoleMask};
use anydb_spi_kv::{ShardFence, WriteCond, WriteItem, WriteOp};
use anydb_spi_type::{DeadlineMs, Epoch, NetClass, NodeId, PlaneMask, ShardId};
use hio::{PlatDriver, current_net_core, spawn_local};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_rpc::RpcClient;
use hlc_clock::HlcClock;

#[path = "support/cluster.rs"]
mod cluster_support;
#[path = "support/crash.rs"]
mod crash_support;
#[path = "support/dir.rs"]
mod dir_support;
#[path = "support/net.rs"]
mod net_support;
#[path = "support/roster.rs"]
mod roster_support;
#[path = "support/shard.rs"]
mod shard_support;

use cluster_support::{AutoPumpDriver, SharedWallClock};
use crash_support::{CrashGate, CrashPlan, CrashStore, commit_until_crash};
use dir_support::next_test_dir;
use net_support::loopback;
use roster_support::install_test_roster;
use shard_support::make_shard_mgr;

#[hio::test]
async fn if150_24h_monotonic_skew_isolated_from_hlc_intent_ttl_and_failover() {
  let dir = next_test_dir("if150-skew");
  let obj = MemObjStore::new();
  let hlc_wall = Rc::new(Cell::new(100_000_u64));
  let hlc = Rc::new(HlcClock::new(SharedWallClock(Rc::clone(&hlc_wall)), 500).unwrap());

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
  for sid in 0..8_u64 {
    let owner = NodeId((sid % 3) + 1);
    let v = topo.ver();
    topo
      .set_shard_override_at_ver(
        ShardId(sid),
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
  let crash_gate = CrashGate::new();
  let mut lease_clis = Vec::new();
  let mut mgrs = Vec::new();
  let mut grants = vec![None; 8];
  let mut stores = Vec::new();
  let mut addrs = Vec::new();
  let mut tasks = Vec::new();
  for idx in 0..3_usize {
    let id = NodeId((idx + 1) as u64);
    let mgr = make_shard_mgr(&dir, id.0, obj.clone(), Rc::clone(&hlc_wall)).await;
    let mut lc = ShardLeaseClient::new(
      Rc::clone(&mgr),
      AutoPumpDriver {
        cluster: cluster.clone(),
        inner: cluster.driver(id).unwrap(),
      },
    );
    for sid in 0..8_u64 {
      if (sid % 3) as usize == idx {
        let grant = lc.acquire(ShardId(sid)).await.unwrap();
        install_test_roster(&mgr, ShardId(sid), grant.epoch, &[1]).await;
        grants[sid as usize] = Some(grant);
      }
    }
    lease_clis.push(lc);
    mgrs.push(Rc::clone(&mgr));
    let raw_store =
      ShardKvStore::with_clock(Rc::clone(&mgr), Rc::clone(&hlc), Rc::clone(&hlc_wall));
    let store = CrashStore::new(raw_store, crash_gate.clone());
    let ep = PlainEndpoint::bind(
      current_net_core(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, id.0 as u8)).with_mode(PlainMode::Crc32c),
    )
    .unwrap();
    let addr = ep.local_addr().unwrap();
    let srv = KvRpcServer::new(ep, store.clone());
    tasks.push(spawn_local(async move {
      let _ = srv.serve().await;
    }));
    stores.push(store);
    addrs.push(addr);
  }

  let cli_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 99)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let client: Rc<KvRpcClient<PlatDriver, _>> = Rc::new(KvRpcClient::new(
    ClusterRouter::new(NodeId(1), 8, topo.clone()).unwrap(),
    stores[0].clone(),
    Duration::from_secs(2),
    2,
  ));
  client.add_peer(
    NodeId(2),
    RpcClient::new(cli_ep.connect(addrs[1]).await.unwrap()),
  );
  client.add_peer(
    NodeId(3),
    RpcClient::new(cli_ep.connect(addrs[2]).await.unwrap()),
  );

  let mut k_p = Vec::new();
  let mut k_s = Vec::new();
  for i in 0..400_u32 {
    let k = format!("if150-{i:04}").into_bytes();
    let rt = client.route_key(&k, hlc_wall.get()).unwrap();
    if rt.owner == NodeId(2) && k_p.is_empty() {
      k_p = k;
    } else if rt.owner == NodeId(3) && k_s.is_empty() && !k_p.is_empty() && k > k_p {
      k_s = k;
    }
    if !k_p.is_empty() && !k_s.is_empty() {
      break;
    }
  }
  let ts = client.route_key(&k_s, hlc_wall.get()).unwrap();

  let day_ms: u64 = 24 * 60 * 60 * 1000;
  for (coord_mono, reader_mono) in [(day_ms, 0_u64), (0_u64, day_ms)] {
    hlc_wall.set(hlc_wall.get() + 10_000);
    let coord_now = Rc::new(Cell::new(coord_mono));
    let reader_now = Rc::new(Cell::new(reader_mono));
    let coord =
      ClusterTxnCoord::new(Rc::clone(&client), Rc::clone(&hlc), coord_now).with_lock_ttl_ms(5_000);
    let reader = ClusterTxnCoord::new(Rc::clone(&client), Rc::clone(&hlc), reader_now);

    let tp_cur = client.route_key(&k_p, hlc_wall.get()).unwrap();
    let fp = ShardFence::new(tp_cur.shard, tp_cur.owner, tp_cur.shard_epoch.unwrap());
    let fs_fence = ShardFence::new(ts.shard, ts.owner, ts.shard_epoch.unwrap());

    let err = commit_until_crash(
      &coord,
      TxnCommitCtx {
        txn_id: coord.alloc_txn_id(),
        start_ts: hlc.now().unwrap(),
        lock_ts_map: BTreeMap::new(),
        fence_li: vec![fp, fs_fence],
        item_li: vec![
          WriteItem {
            key: k_p.clone(),
            op: WriteOp::Put(b"never".to_vec()),
            cond: WriteCond::None,
          },
          WriteItem {
            key: k_s.clone(),
            op: WriteOp::Put(b"never".to_vec()),
            cond: WriteCond::None,
          },
        ],
        txn_source: 0,
        deadline: None,
      },
      &crash_gate,
      CrashPlan {
        allow_commits: 0,
        post_commit_park: false,
      },
    )
    .await;
    assert!(matches!(err, KvRpcErr::Internal(_)));

    hlc_wall.set(hlc_wall.get() + 4_999);
    assert_eq!(
      reader
        .get_versioned_at(&k_s, hlc.now().unwrap(), None)
        .await,
      Err(KvRpcErr::KeyLocked)
    );

    let p_sid = tp_cur.shard.0 as usize;
    let old_idx = (tp_cur.owner.0 - 1) as usize;
    let new_idx = (old_idx + 1) % 3;
    let prev_g = grants[p_sid].take().unwrap();
    lease_clis[old_idx].revoke(prev_g).await.unwrap();
    let new_g = lease_clis[new_idx]
      .acquire(ShardId(p_sid as u64))
      .await
      .unwrap();
    install_test_roster(&mgrs[new_idx], ShardId(p_sid as u64), new_g.epoch, &[1]).await;
    grants[p_sid] = Some(new_g);
    let v = topo.ver();
    let delta = topo
      .set_shard_override_at_ver(
        ShardId(p_sid as u64),
        OwnerOverride {
          owner: new_g.owner,
          epoch: new_g.epoch,
          expire_ms: None,
          reason: OverrideReason::Failover,
        },
        v,
      )
      .unwrap();
    client.apply_delta(&delta).unwrap();

    hlc_wall.set(hlc_wall.get() + 10);
    assert_eq!(reader.get_at(&k_s, hlc.now().unwrap()).await.unwrap(), None);
    assert_eq!(reader.get_at(&k_p, hlc.now().unwrap()).await.unwrap(), None);
  }

  for t in tasks {
    t.abort();
  }
  let _ = fs::remove_dir_all(&dir);
}
