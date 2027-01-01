//! ST1_11 deferred 2PC confirmation and absorbed-safe-point cleanup over QUIC RPC.

use std::rc::Rc;

use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::TopoView;
use anydb_kv_rpc::{
  CONFIRM_ALREADY_CLEANED, CONFIRM_PENDING_OTHERS, KV_WIRE_VERSION, KvRpcClient, KvRpcErr,
  KvTxnAbortReq, KvTxnCleanupResp, KvTxnConfirmShardsReq, KvTxnConfirmShardsResp,
  KvTxnRegisterShardsReq,
};
use anydb_kv_txn::{encode_txn_key, encode_txn_track_key};
use anydb_spi_cluster::{LeaseGrant, LeaseSpi};
use anydb_spi_type::{Epoch, NodeId, ShardId};
use hio::debug_cold_pin;
use hio_rpc::RpcClient;
use hlc_clock::{HlcClock, HlcTs};

#[path = "support/cluster.rs"]
mod cluster;
#[path = "support/dir.rs"]
mod dir;
#[path = "support/net.rs"]
mod net;
#[path = "support/roster.rs"]
mod roster;
#[path = "support/shard.rs"]
mod shard;

#[path = "st1_11_rpc_cleanup/helper.rs"]
mod helper;

use cluster::SharedWallClock;
use helper::{
  BUDGET, Client, Coord, Endpoint, Env, NOW_MS, Node, PrepareKeyArgs, bind_ep, cleanup_req,
  clock_at, commit_key, find_key, member_topo, prepare_key, put_ctx, set_owner, two_node_cluster,
};
use roster::install_test_roster;

#[cfg_attr(debug_assertions, inline(never))]
async fn prepare_cold(client: &Client, args: PrepareKeyArgs<'_>) {
  debug_cold_pin(|| prepare_key(client, args)).await;
}

#[cfg_attr(debug_assertions, inline(never))]
async fn commit_cold(client: &Client, key: &[u8], txn_id: u64, start_ts: HlcTs, commit_ts: HlcTs) {
  debug_cold_pin(|| commit_key(client, key, txn_id, start_ts, commit_ts))
    .await
    .unwrap();
}

#[cfg_attr(debug_assertions, inline(never))]
async fn cleanup_shard(
  client: &Client,
  coord: &Coord,
  shard: ShardId,
  safe_ts: HlcTs,
) -> KvTxnCleanupResp {
  let budget = client.call_budget(None).unwrap();
  debug_cold_pin(|| coord.cleanup_txns_on_shard(shard, safe_ts, None, 0, budget))
    .await
    .unwrap()
}

#[cfg_attr(debug_assertions, inline(never))]
async fn coord_get(coord: &Coord, key: &[u8], ts: HlcTs) -> Result<Option<Vec<u8>>, KvRpcErr> {
  debug_cold_pin(|| coord.get_at(key, ts)).await
}

#[cfg_attr(debug_assertions, inline(never))]
async fn client_get(client: &Client, key: &[u8]) -> Option<Vec<u8>> {
  debug_cold_pin(|| client.get(key, NOW_MS)).await.unwrap()
}

#[cfg_attr(debug_assertions, inline(never))]
async fn register_shards(
  client: &Client,
  epoch: Epoch,
  txn_id: u64,
  start_ts: HlcTs,
  shard_li: Vec<u64>,
) {
  let budget = client.call_budget(None).unwrap();
  let req = KvTxnRegisterShardsReq {
    wire_ver: KV_WIRE_VERSION,
    shard_id: 0,
    epoch: Some(epoch.0),
    txn_id,
    start_ms: start_ts.physical_ms,
    start_log: start_ts.logical,
    shard_li,
  };
  debug_cold_pin(|| client.txn_register_shards_fenced(NodeId(1), ShardId(0), epoch, req, budget))
    .await
    .unwrap();
}

#[cfg_attr(debug_assertions, inline(never))]
async fn confirm_shards(
  client: &Client,
  key: &[u8],
  req: KvTxnConfirmShardsReq,
  now_ms: u64,
) -> KvTxnConfirmShardsResp {
  let budget = client.call_budget(None).unwrap();
  debug_cold_pin(|| client.txn_confirm_shards_with_budget(key, req, now_ms, budget))
    .await
    .unwrap()
}

#[cfg_attr(debug_assertions, inline(never))]
async fn flush_wal_cold(node: &Node, shard: ShardId) {
  debug_cold_pin(|| async move {
    node
      .mgr
      .engine_live(shard)
      .unwrap()
      .flush_wal()
      .await
      .unwrap();
  })
  .await;
}

#[cfg_attr(debug_assertions, inline(never))]
async fn assert_engine_key(node: &Node, shard: ShardId, key: &[u8], present: bool) {
  let got = debug_cold_pin(|| async move {
    node
      .mgr
      .engine_live(shard)
      .unwrap()
      .get(key)
      .await
      .unwrap()
      .is_some()
  })
  .await;
  assert_eq!(got, present);
}

#[cfg_attr(debug_assertions, inline(never))]
async fn acquire_and_roster(node: &mut Node, shard: ShardId, members: &[u64]) -> LeaseGrant {
  let g = debug_cold_pin(|| node.lease.acquire(shard)).await.unwrap();
  debug_cold_pin(|| install_test_roster(&node.mgr, shard, g.epoch, members)).await;
  g
}

#[cfg_attr(debug_assertions, inline(never))]
async fn deferred_commit_and_cleanup(
  n1: &Node,
  n2: &Node,
  client: &Client,
  coord: &Coord,
  keys: [&[u8]; 2],
) -> (u64, HlcTs, HlcTs) {
  let [k0, k1] = keys;
  let hlc = clock_at(10_100);
  let ctx = put_ctx(client, coord, &hlc, &[(k0, b"v0"), (k1, b"v1")]);
  let txn_id = ctx.txn_id;
  let start_ts = ctx.start_ts;
  let res = debug_cold_pin(|| coord.commit_items(ctx)).await.unwrap();
  assert_eq!(coord.cross_shard_2pc_cnt(), 1);
  assert_eq!(coord.pending_confirm_cnt(), 1);

  let txn_key = encode_txn_key(start_ts, txn_id);
  let track_key = encode_txn_track_key(start_ts, txn_id);
  assert_engine_key(n1, ShardId(0), &txn_key, true).await;
  assert_engine_key(n1, ShardId(0), &track_key, true).await;

  // Cleanup before confirmation must retain the primary record and tracking metadata.
  let target0 = client.route_shard(ShardId(0), NOW_MS).unwrap();
  let budget = client.call_budget(None).unwrap();
  let pre = debug_cold_pin(|| {
    client.txn_cleanup_shard_with_budget(target0, cleanup_req(res.commit_ts), budget, NOW_MS)
  })
  .await
  .unwrap();
  assert_eq!(pre.cleaned_cnt, 0);
  assert!(pre.retained_cnt >= 1);
  assert_eq!(coord.pending_confirm_cnt(), 1);
  assert_engine_key(n1, ShardId(0), &txn_key, true).await;
  assert_engine_key(n1, ShardId(0), &track_key, true).await;

  flush_wal_cold(n1, ShardId(0)).await;
  flush_wal_cold(n2, ShardId(1)).await;

  // Coordinator cleanup flushes the deferred confirmation, then reclaims terminal records.
  let cleaned_p = cleanup_shard(client, coord, ShardId(0), res.commit_ts).await;
  assert_eq!(coord.pending_confirm_cnt(), 0);
  assert_eq!(cleaned_p.cleaned_cnt, 1);
  assert_eq!(cleaned_p.retained_cnt, 0);
  assert_eq!(
    HlcTs::new(cleaned_p.safe_ms, cleaned_p.safe_log),
    res.commit_ts
  );

  let cleaned_s = cleanup_shard(client, coord, ShardId(1), res.commit_ts).await;
  assert_eq!(cleaned_s.cleaned_cnt, 1);
  assert_eq!(cleaned_s.retained_cnt, 0);

  assert_engine_key(n1, ShardId(0), &txn_key, false).await;
  assert_engine_key(n1, ShardId(0), &track_key, false).await;
  assert_engine_key(n2, ShardId(1), &txn_key, false).await;
  assert_engine_key(n2, ShardId(1), &track_key, false).await;

  // Old snapshot reads still see the committed values, and latest reads agree.
  assert_eq!(
    coord_get(coord, k0, res.commit_ts)
      .await
      .unwrap()
      .as_deref(),
    Some(&b"v0"[..])
  );
  assert_eq!(
    coord_get(coord, k1, res.commit_ts)
      .await
      .unwrap()
      .as_deref(),
    Some(&b"v1"[..])
  );
  assert_eq!(client_get(client, k0).await.as_deref(), Some(&b"v0"[..]));
  assert_eq!(client_get(client, k1).await.as_deref(), Some(&b"v1"[..]));
  (txn_id, start_ts, res.commit_ts)
}

#[cfg_attr(debug_assertions, inline(never))]
async fn deferred_late_rejects(client: &Client, k0: &[u8], txn_id: u64, start_ts: HlcTs) {
  let abort_req = KvTxnAbortReq {
    shard_id: 0,
    epoch: None,
    txn_id,
    start_ms: start_ts.physical_ms,
    start_log: start_ts.logical,
    primary_key: k0.to_vec(),
  };
  let budget = client.call_budget(None).unwrap();
  let late_abort =
    debug_cold_pin(|| client.txn_abort_with_budget(k0, abort_req, NOW_MS, budget)).await;
  assert_eq!(late_abort, Err(KvRpcErr::Conflict));

  let late_confirm = confirm_shards(
    client,
    k0,
    KvTxnConfirmShardsReq {
      wire_ver: KV_WIRE_VERSION,
      shard_id: 0,
      epoch: None,
      txn_id,
      start_ms: start_ts.physical_ms,
      start_log: start_ts.logical,
      confirmed_shard_li: vec![1],
    },
    NOW_MS,
  )
  .await;
  assert_eq!(late_confirm.status, CONFIRM_ALREADY_CLEANED);
  assert_eq!(late_confirm.remaining_cnt, 0);
}

#[cfg_attr(debug_assertions, inline(never))]
async fn deferred_floor_raise_and_orphan(
  n1: &Node,
  n2: &Node,
  client: &Client,
  coord: &Coord,
  keys: [&[u8]; 2],
  meta: (u64, HlcTs, HlcTs),
) {
  let [k0, k1] = keys;
  let (txn_id, start_ts, commit_ts) = meta;
  let start2 = HlcTs::new(commit_ts.physical_ms, commit_ts.logical + 1);
  let commit2 = HlcTs::new(commit_ts.physical_ms, commit_ts.logical + 2);
  let k0b = find_key(client, ShardId(0), "e0:");
  let txn2 = coord.alloc_txn_id();
  prepare_cold(
    client,
    PrepareKeyArgs {
      key: &k0b,
      primary: &k0b,
      is_primary: true,
      val: b"v0b",
      txn_id: txn2,
      start_ts: start2,
      lock_ttl_ms: 5_000,
    },
  )
  .await;
  commit_cold(client, &k0b, txn2, start2, commit2).await;
  flush_wal_cold(n1, ShardId(0)).await;
  let raised = cleanup_shard(client, coord, ShardId(0), commit2).await;
  assert_eq!(raised.cleaned_cnt, 1);
  assert_eq!(HlcTs::new(raised.safe_ms, raised.safe_log), commit2);

  // A stale secondary intent above the secondary floor but below the primary floor stays blocked.
  let stale_key = find_key(client, ShardId(1), "t1:");
  let txn3 = coord.alloc_txn_id();
  prepare_cold(
    client,
    PrepareKeyArgs {
      key: &stale_key,
      primary: k0,
      is_primary: false,
      val: b"orphan",
      txn_id: txn3,
      start_ts: start2,
      lock_ttl_ms: 0,
    },
  )
  .await;
  assert_eq!(
    coord_get(coord, &stale_key, commit2).await.unwrap_err(),
    KvRpcErr::Conflict
  );

  // The committed transaction remains unchanged and readable after the rejected resolution.
  let txn_key = encode_txn_key(start_ts, txn_id);
  assert_engine_key(n1, ShardId(0), &txn_key, false).await;
  assert_engine_key(n2, ShardId(1), &txn_key, false).await;
  assert_eq!(
    coord_get(coord, k0, commit2).await.unwrap().as_deref(),
    Some(&b"v0"[..])
  );
  assert_eq!(
    coord_get(coord, k1, commit2).await.unwrap().as_deref(),
    Some(&b"v1"[..])
  );
}

#[hio::test]
async fn st1_11_rpc_deferred_confirm_and_cleanup_preserves_committed_txn() {
  debug_cold_pin(|| async move {
    let (_env, n1, n2, _topo, _g, client, _ep) =
      debug_cold_pin(|| two_node_cluster("st1-11-cleanup")).await;
    let hlc = clock_at(10_100);
    let coord = n1.coord(&client, &hlc);
    let k0 = find_key(&client, ShardId(0), "c0:");
    let k1 = find_key(&client, ShardId(1), "c1:");
    assert!(k0 < k1);

    let meta =
      debug_cold_pin(|| deferred_commit_and_cleanup(&n1, &n2, &client, &coord, [&k0, &k1])).await;
    debug_cold_pin(|| deferred_late_rejects(&client, &k0, meta.0, meta.1)).await;
    debug_cold_pin(|| deferred_floor_raise_and_orphan(&n1, &n2, &client, &coord, [&k0, &k1], meta))
      .await;
  })
  .await
}

#[cfg_attr(debug_assertions, inline(never))]
async fn reader_prepare_and_commit_primary(
  client: &Client,
  coord: &Coord,
  epoch: Epoch,
  hlc: &Rc<HlcClock<SharedWallClock>>,
  keys: [&[u8]; 2],
) -> (u64, HlcTs, HlcTs) {
  let [k0, k1] = keys;
  let txn_id = coord.alloc_txn_id();
  let start_ts = hlc.now().unwrap();
  // Prepare both shards and register shard 1 in primary tracking, then commit primary only
  // to simulate lost phase-3 secondary commit.
  prepare_cold(
    client,
    PrepareKeyArgs {
      key: k0,
      primary: k0,
      is_primary: true,
      val: b"pri-v0",
      txn_id,
      start_ts,
      lock_ttl_ms: 5_000,
    },
  )
  .await;
  register_shards(client, epoch, txn_id, start_ts, vec![0, 1]).await;
  prepare_cold(
    client,
    PrepareKeyArgs {
      key: k1,
      primary: k0,
      is_primary: false,
      val: b"sec-v1",
      txn_id,
      start_ts,
      lock_ttl_ms: 5_000,
    },
  )
  .await;
  let commit_ts = hlc.now().unwrap();
  commit_cold(client, k0, txn_id, start_ts, commit_ts).await;
  (txn_id, start_ts, commit_ts)
}

#[cfg_attr(debug_assertions, inline(never))]
async fn reader_resolve_and_cleanup(
  n1: &Node,
  n2: &Node,
  client: &Client,
  coord: &Coord,
  keys: [&[u8]; 2],
  meta: (u64, HlcTs, HlcTs),
) {
  let [k0, k1] = keys;
  let (txn_id, start_ts, commit_ts) = meta;
  flush_wal_cold(n1, ShardId(0)).await;
  flush_wal_cold(n2, ShardId(1)).await;

  let txn_key = encode_txn_key(start_ts, txn_id);
  let track_key = encode_txn_track_key(start_ts, txn_id);
  let before = cleanup_shard(client, coord, ShardId(0), commit_ts).await;
  assert_eq!(before.cleaned_cnt, 0);
  assert!(before.retained_cnt >= 1);
  assert_engine_key(n1, ShardId(0), &txn_key, true).await;
  assert_engine_key(n1, ShardId(0), &track_key, true).await;

  // Reading the secondary key unlocks its intent and queues primary shard confirmation.
  assert_eq!(
    coord_get(coord, k1, commit_ts).await.unwrap().as_deref(),
    Some(&b"sec-v1"[..])
  );
  assert_eq!(coord.pending_confirm_cnt(), 1);

  flush_wal_cold(n1, ShardId(0)).await;
  flush_wal_cold(n2, ShardId(1)).await;

  let cleaned0 = cleanup_shard(client, coord, ShardId(0), commit_ts).await;
  assert_eq!(coord.pending_confirm_cnt(), 0);
  assert_eq!(cleaned0.cleaned_cnt, 1);
  let cleaned1 = cleanup_shard(client, coord, ShardId(1), commit_ts).await;
  assert_eq!(cleaned1.cleaned_cnt, 1);

  assert_engine_key(n1, ShardId(0), &txn_key, false).await;
  assert_engine_key(n1, ShardId(0), &track_key, false).await;
  assert_engine_key(n2, ShardId(1), &txn_key, false).await;
  assert_eq!(
    coord_get(coord, k0, commit_ts).await.unwrap().as_deref(),
    Some(&b"pri-v0"[..])
  );
  assert_eq!(
    coord_get(coord, k1, commit_ts).await.unwrap().as_deref(),
    Some(&b"sec-v1"[..])
  );
}

#[hio::test]
async fn st1_11_rpc_reader_intent_resolution_confirms_secondary_and_enables_cleanup() {
  debug_cold_pin(|| async move {
    let (_env, n1, n2, _topo, g, client, _ep) =
      debug_cold_pin(|| two_node_cluster("st1-11-read-confirm")).await;
    let hlc = clock_at(10_100);
    let coord = n1.coord(&client, &hlc);
    let k0 = find_key(&client, ShardId(0), "r0:");
    let k1 = find_key(&client, ShardId(1), "r1:");

    let meta =
      debug_cold_pin(|| reader_prepare_and_commit_primary(&client, &coord, g.0, &hlc, [&k0, &k1]))
        .await;
    debug_cold_pin(|| reader_resolve_and_cleanup(&n1, &n2, &client, &coord, [&k0, &k1], meta))
      .await;
  })
  .await
}

struct FailoverCluster(Env, Node, Node, TopoView, LeaseGrant, Client, Endpoint);

#[cfg_attr(debug_assertions, inline(never))]
async fn failover_setup() -> FailoverCluster {
  let env = Env::new("st1-11-3shard-failover");
  let mut n1 = debug_cold_pin(|| env.spawn(NodeId(1), NOW_MS)).await;
  let mut n2 = debug_cold_pin(|| env.spawn(NodeId(2), NOW_MS)).await;
  let g0 = acquire_and_roster(&mut n1, ShardId(0), &[1, 3]).await;
  let g1 = acquire_and_roster(&mut n2, ShardId(1), &[1, 3]).await;
  let g2 = acquire_and_roster(&mut n2, ShardId(2), &[1, 3]).await;
  let mut topo = member_topo();
  set_owner(&mut topo, ShardId(0), NodeId(1), g0.epoch);
  set_owner(&mut topo, ShardId(1), NodeId(2), g1.epoch);
  set_owner(&mut topo, ShardId(2), NodeId(2), g2.epoch);
  let router = ClusterRouter::new(NodeId(1), 3, topo.clone()).unwrap();
  let client = Rc::new(KvRpcClient::new(router, n1.store.clone(), BUDGET, 3));
  let ep = bind_ep(98);
  let conn = debug_cold_pin(|| ep.connect(n2.addr)).await.unwrap();
  client.add_peer(NodeId(2), RpcClient::new(conn));
  FailoverCluster(env, n1, n2, topo, g0, client, ep)
}

#[cfg_attr(debug_assertions, inline(never))]
async fn failover_partial_commit(
  fc: &FailoverCluster,
  coord: &Coord,
  hlc: &Rc<HlcClock<SharedWallClock>>,
  keys: [&[u8]; 3],
) -> (u64, HlcTs, HlcTs) {
  let FailoverCluster(_, n1, n2, _, g0, client, _) = fc;
  let [k0, k1, k2] = keys;
  let txn_id = coord.alloc_txn_id();
  let start_ts = hlc.now().unwrap();
  prepare_cold(
    client,
    PrepareKeyArgs {
      key: k0,
      primary: k0,
      is_primary: true,
      val: b"v3-0",
      txn_id,
      start_ts,
      lock_ttl_ms: 5_000,
    },
  )
  .await;
  register_shards(client, g0.epoch, txn_id, start_ts, vec![0, 1, 2]).await;
  for (key, val) in [(k1, &b"v3-1"[..]), (k2, &b"v3-2"[..])] {
    prepare_cold(
      client,
      PrepareKeyArgs {
        key,
        primary: k0,
        is_primary: false,
        val,
        txn_id,
        start_ts,
        lock_ttl_ms: 5_000,
      },
    )
    .await;
  }
  let commit_ts = hlc.now().unwrap();
  commit_cold(client, k0, txn_id, start_ts, commit_ts).await;
  commit_cold(client, k1, txn_id, start_ts, commit_ts).await;
  let partial = confirm_shards(
    client,
    k0,
    KvTxnConfirmShardsReq {
      wire_ver: KV_WIRE_VERSION,
      shard_id: 0,
      epoch: None,
      txn_id,
      start_ms: start_ts.physical_ms,
      start_log: start_ts.logical,
      confirmed_shard_li: vec![1],
    },
    NOW_MS,
  )
  .await;
  assert_eq!(partial.status, CONFIRM_PENDING_OTHERS);
  assert_eq!(partial.remaining_cnt, 1);

  flush_wal_cold(n1, ShardId(0)).await;
  flush_wal_cold(n2, ShardId(1)).await;
  flush_wal_cold(n2, ShardId(2)).await;

  let pre = cleanup_shard(client, coord, ShardId(0), commit_ts).await;
  assert_eq!(pre.cleaned_cnt, 0);
  assert!(pre.retained_cnt >= 1);
  (txn_id, start_ts, commit_ts)
}

#[cfg_attr(debug_assertions, inline(never))]
async fn failover_takeover_and_verify(
  fc: FailoverCluster,
  hlc: &Rc<HlcClock<SharedWallClock>>,
  keys: [&[u8]; 3],
  meta: (u64, HlcTs, HlcTs),
) {
  let FailoverCluster(env, mut n1, n2, mut topo, g0, _client, _ep) = fc;
  let [k0, k1, k2] = keys;
  let (txn_id, start_ts, commit_ts) = meta;

  // Drain and revoke shard 0 from n1, then take over on n3 over the same object store.
  debug_cold_pin(|| n1.mgr.drain_shard(ShardId(0)))
    .await
    .unwrap();
  debug_cold_pin(|| n1.lease.revoke(g0)).await.unwrap();
  drop(n1);

  let mut n3 = debug_cold_pin(|| env.spawn(NodeId(3), NOW_MS + 100)).await;
  let g0_next = acquire_and_roster(&mut n3, ShardId(0), &[1, 3]).await;
  set_owner(&mut topo, ShardId(0), NodeId(3), g0_next.epoch);
  let router3 = ClusterRouter::new(NodeId(3), 3, topo).unwrap();
  let client3 = Rc::new(KvRpcClient::new(router3, n3.store.clone(), BUDGET, 3));
  let ep3 = bind_ep(97);
  let conn3 = debug_cold_pin(|| ep3.connect(n2.addr)).await.unwrap();
  client3.add_peer(NodeId(2), RpcClient::new(conn3));
  let coord3 = n3.coord(&client3, hlc);

  let txn_key = encode_txn_key(start_ts, txn_id);
  let track_key = encode_txn_track_key(start_ts, txn_id);
  assert_engine_key(&n3, ShardId(0), &txn_key, true).await;
  assert_engine_key(&n3, ShardId(0), &track_key, true).await;

  // Resolving k2 via read unlocks shard 2 and confirms shard 2 back to the new shard 0 owner.
  assert_eq!(
    coord_get(&coord3, k2, commit_ts).await.unwrap().as_deref(),
    Some(&b"v3-2"[..])
  );
  assert_eq!(coord3.pending_confirm_cnt(), 1);
  flush_wal_cold(&n2, ShardId(2)).await;

  let cleaned0 = cleanup_shard(&client3, &coord3, ShardId(0), commit_ts).await;
  assert_eq!(cleaned0.cleaned_cnt, 1);
  assert_eq!(coord3.pending_confirm_cnt(), 0);
  assert_engine_key(&n3, ShardId(0), &txn_key, false).await;
  assert_engine_key(&n3, ShardId(0), &track_key, false).await;

  let late_dup = confirm_shards(
    &client3,
    k0,
    KvTxnConfirmShardsReq {
      wire_ver: KV_WIRE_VERSION,
      shard_id: 0,
      epoch: None,
      txn_id,
      start_ms: start_ts.physical_ms,
      start_log: start_ts.logical,
      confirmed_shard_li: vec![1, 2],
    },
    NOW_MS + 100,
  )
  .await;
  assert_eq!(late_dup.status, CONFIRM_ALREADY_CLEANED);
  for (key, expected) in [(k0, &b"v3-0"[..]), (k1, &b"v3-1"[..]), (k2, &b"v3-2"[..])] {
    assert_eq!(
      coord_get(&coord3, key, commit_ts).await.unwrap().as_deref(),
      Some(expected)
    );
  }
}

#[hio::test]
async fn st1_11_rpc_partial_confirm_blocks_cleanup_across_failover_until_all_shards_confirm() {
  debug_cold_pin(|| async move {
    let fc = debug_cold_pin(failover_setup).await;
    let hlc = clock_at(10_200);
    let coord = fc.1.coord(&fc.5, &hlc);
    let k0 = find_key(&fc.5, ShardId(0), "p0:");
    let k1 = find_key(&fc.5, ShardId(1), "p1:");
    let k2 = find_key(&fc.5, ShardId(2), "p2:");

    let meta = debug_cold_pin(|| failover_partial_commit(&fc, &coord, &hlc, [&k0, &k1, &k2])).await;
    debug_cold_pin(|| failover_takeover_and_verify(fc, &hlc, [&k0, &k1, &k2], meta)).await;
  })
  .await
}
