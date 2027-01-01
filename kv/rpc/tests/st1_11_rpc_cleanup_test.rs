//! ST1_11 deferred 2PC confirmation and absorbed-safe-point cleanup over QUIC RPC.

use std::rc::Rc;

use anydb_cluster_route::ClusterRouter;
use anydb_kv_rpc::{
  CONFIRM_ALREADY_CLEANED, CONFIRM_PENDING_OTHERS, KV_WIRE_VERSION, KvRpcClient, KvRpcErr,
  KvTxnAbortReq, KvTxnConfirmShardsReq, KvTxnRegisterShardsReq,
};
use anydb_kv_txn::{encode_txn_key, encode_txn_track_key};
use anydb_spi_cluster::LeaseSpi;
use anydb_spi_type::{NodeId, ShardId};
use hio::debug_cold_pin;
use hio_rpc::RpcClient;
use hlc_clock::HlcTs;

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

use helper::{
  BUDGET, Env, NOW_MS, PrepareKeyArgs, bind_ep, cleanup_req, clock_at, commit_key, find_key,
  member_topo, prepare_key, put_ctx, set_owner, two_node_cluster,
};
use roster::install_test_roster;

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

    let ctx = put_ctx(&client, &coord, &hlc, &[(&k0, b"v0"), (&k1, b"v1")]);
    let txn_id = ctx.txn_id;
    let start_ts = ctx.start_ts;
    let res = coord.commit_items(ctx).await.unwrap();
    assert_eq!(coord.cross_shard_2pc_cnt(), 1);
    assert_eq!(coord.pending_confirm_cnt(), 1);

    let engine0 = n1.mgr.engine_live(ShardId(0)).unwrap();
    let engine1 = n2.mgr.engine_live(ShardId(1)).unwrap();
    let txn_key = encode_txn_key(start_ts, txn_id);
    let track_key = encode_txn_track_key(start_ts, txn_id);
    assert!(engine0.get(&txn_key).await.unwrap().is_some());
    assert!(engine0.get(&track_key).await.unwrap().is_some());

    // Cleanup before confirmation must retain the primary record and tracking metadata.
    let target0 = client.route_shard(ShardId(0), NOW_MS).unwrap();
    let pre = client
      .txn_cleanup_shard_with_budget(
        target0,
        cleanup_req(res.commit_ts),
        client.call_budget(None).unwrap(),
        NOW_MS,
      )
      .await
      .unwrap();
    assert_eq!(pre.cleaned_cnt, 0);
    assert!(pre.retained_cnt >= 1);
    assert_eq!(coord.pending_confirm_cnt(), 1);
    assert!(engine0.get(&txn_key).await.unwrap().is_some());
    assert!(engine0.get(&track_key).await.unwrap().is_some());

    engine0.flush_wal().await.unwrap();
    engine1.flush_wal().await.unwrap();

    // Coordinator cleanup flushes the deferred confirmation, then reclaims terminal records.
    let cleaned_p = coord
      .cleanup_txns_on_shard(
        ShardId(0),
        res.commit_ts,
        None,
        0,
        client.call_budget(None).unwrap(),
      )
      .await
      .unwrap();
    assert_eq!(coord.pending_confirm_cnt(), 0);
    assert_eq!(cleaned_p.cleaned_cnt, 1);
    assert_eq!(cleaned_p.retained_cnt, 0);
    assert_eq!(
      HlcTs::new(cleaned_p.safe_ms, cleaned_p.safe_log),
      res.commit_ts
    );

    let cleaned_s = coord
      .cleanup_txns_on_shard(
        ShardId(1),
        res.commit_ts,
        None,
        0,
        client.call_budget(None).unwrap(),
      )
      .await
      .unwrap();
    assert_eq!(cleaned_s.cleaned_cnt, 1);
    assert_eq!(cleaned_s.retained_cnt, 0);

    assert!(engine0.get(&txn_key).await.unwrap().is_none());
    assert!(engine0.get(&track_key).await.unwrap().is_none());
    assert!(engine1.get(&txn_key).await.unwrap().is_none());
    assert!(engine1.get(&track_key).await.unwrap().is_none());

    // Old snapshot reads still see the committed values, and latest reads agree.
    assert_eq!(
      coord.get_at(&k0, res.commit_ts).await.unwrap().as_deref(),
      Some(&b"v0"[..])
    );
    assert_eq!(
      coord.get_at(&k1, res.commit_ts).await.unwrap().as_deref(),
      Some(&b"v1"[..])
    );
    assert_eq!(
      client.get(&k0, NOW_MS).await.unwrap().as_deref(),
      Some(&b"v0"[..])
    );
    assert_eq!(
      client.get(&k1, NOW_MS).await.unwrap().as_deref(),
      Some(&b"v1"[..])
    );

    // Late abort and confirmation against the primary cleanup floor are rejected safely.
    let late_abort = client
      .txn_abort_with_budget(
        &k0,
        KvTxnAbortReq {
          shard_id: 0,
          epoch: None,
          txn_id,
          start_ms: start_ts.physical_ms,
          start_log: start_ts.logical,
          primary_key: k0.clone(),
        },
        NOW_MS,
        client.call_budget(None).unwrap(),
      )
      .await;
    assert_eq!(late_abort, Err(KvRpcErr::Conflict));

    let late_confirm = client
      .txn_confirm_shards_with_budget(
        &k0,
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
        client.call_budget(None).unwrap(),
      )
      .await
      .unwrap();
    assert_eq!(late_confirm.status, CONFIRM_ALREADY_CLEANED);
    assert_eq!(late_confirm.remaining_cnt, 0);

    // Raise the primary cleanup floor above the secondary floor with a fresh tracked txn.
    let start2 = HlcTs::new(res.commit_ts.physical_ms, res.commit_ts.logical + 1);
    let commit2 = HlcTs::new(res.commit_ts.physical_ms, res.commit_ts.logical + 2);
    let k0b = find_key(&client, ShardId(0), "e0:");
    let txn2 = coord.alloc_txn_id();
    prepare_key(
      &client,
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
    commit_key(&client, &k0b, txn2, start2, commit2)
      .await
      .unwrap();
    engine0.flush_wal().await.unwrap();
    let raised = coord
      .cleanup_txns_on_shard(
        ShardId(0),
        commit2,
        None,
        0,
        client.call_budget(None).unwrap(),
      )
      .await
      .unwrap();
    assert_eq!(raised.cleaned_cnt, 1);
    assert_eq!(HlcTs::new(raised.safe_ms, raised.safe_log), commit2);

    // A stale secondary intent above the secondary floor but below the primary floor stays blocked.
    let stale_key = find_key(&client, ShardId(1), "t1:");
    let txn3 = coord.alloc_txn_id();
    prepare_key(
      &client,
      PrepareKeyArgs {
        key: &stale_key,
        primary: &k0,
        is_primary: false,
        val: b"orphan",
        txn_id: txn3,
        start_ts: start2,
        lock_ttl_ms: 0,
      },
    )
    .await;
    let stale_err = coord.get_at(&stale_key, commit2).await.unwrap_err();
    assert_eq!(stale_err, KvRpcErr::Conflict);

    // The committed transaction remains unchanged and readable after the rejected resolution.
    assert!(engine0.get(&txn_key).await.unwrap().is_none());
    assert!(engine1.get(&txn_key).await.unwrap().is_none());
    assert_eq!(
      coord.get_at(&k0, commit2).await.unwrap().as_deref(),
      Some(&b"v0"[..])
    );
    assert_eq!(
      coord.get_at(&k1, commit2).await.unwrap().as_deref(),
      Some(&b"v1"[..])
    );
  })
  .await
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

    let txn_id = coord.alloc_txn_id();
    let start_ts = hlc.now().unwrap();
    // Prepare both shards and register shard 1 in primary tracking, then commit primary only
    // to simulate lost phase-3 secondary commit.
    prepare_key(
      &client,
      PrepareKeyArgs {
        key: &k0,
        primary: &k0,
        is_primary: true,
        val: b"pri-v0",
        txn_id,
        start_ts,
        lock_ttl_ms: 5_000,
      },
    )
    .await;
    client
      .txn_register_shards_fenced(
        NodeId(1),
        ShardId(0),
        g.0,
        KvTxnRegisterShardsReq {
          wire_ver: KV_WIRE_VERSION,
          shard_id: 0,
          epoch: Some(g.0.0),
          txn_id,
          start_ms: start_ts.physical_ms,
          start_log: start_ts.logical,
          shard_li: vec![0, 1],
        },
        client.call_budget(None).unwrap(),
      )
      .await
      .unwrap();
    prepare_key(
      &client,
      PrepareKeyArgs {
        key: &k1,
        primary: &k0,
        is_primary: false,
        val: b"sec-v1",
        txn_id,
        start_ts,
        lock_ttl_ms: 5_000,
      },
    )
    .await;
    let commit_ts = hlc.now().unwrap();
    commit_key(&client, &k0, txn_id, start_ts, commit_ts)
      .await
      .unwrap();

    let engine0 = n1.mgr.engine_live(ShardId(0)).unwrap();
    let engine1 = n2.mgr.engine_live(ShardId(1)).unwrap();
    engine0.flush_wal().await.unwrap();
    engine1.flush_wal().await.unwrap();

    let txn_key = encode_txn_key(start_ts, txn_id);
    let track_key = encode_txn_track_key(start_ts, txn_id);
    let before = coord
      .cleanup_txns_on_shard(
        ShardId(0),
        commit_ts,
        None,
        0,
        client.call_budget(None).unwrap(),
      )
      .await
      .unwrap();
    assert_eq!(before.cleaned_cnt, 0);
    assert!(before.retained_cnt >= 1);
    assert!(engine0.get(&txn_key).await.unwrap().is_some());
    assert!(engine0.get(&track_key).await.unwrap().is_some());

    // Reading the secondary key unlocks its intent and queues primary shard confirmation.
    assert_eq!(
      coord.get_at(&k1, commit_ts).await.unwrap().as_deref(),
      Some(&b"sec-v1"[..])
    );
    assert_eq!(coord.pending_confirm_cnt(), 1);

    engine0.flush_wal().await.unwrap();
    engine1.flush_wal().await.unwrap();

    let cleaned0 = coord
      .cleanup_txns_on_shard(
        ShardId(0),
        commit_ts,
        None,
        0,
        client.call_budget(None).unwrap(),
      )
      .await
      .unwrap();
    assert_eq!(coord.pending_confirm_cnt(), 0);
    assert_eq!(cleaned0.cleaned_cnt, 1);
    let cleaned1 = coord
      .cleanup_txns_on_shard(
        ShardId(1),
        commit_ts,
        None,
        0,
        client.call_budget(None).unwrap(),
      )
      .await
      .unwrap();
    assert_eq!(cleaned1.cleaned_cnt, 1);

    assert!(engine0.get(&txn_key).await.unwrap().is_none());
    assert!(engine0.get(&track_key).await.unwrap().is_none());
    assert!(engine1.get(&txn_key).await.unwrap().is_none());
    assert_eq!(
      coord.get_at(&k0, commit_ts).await.unwrap().as_deref(),
      Some(&b"pri-v0"[..])
    );
    assert_eq!(
      coord.get_at(&k1, commit_ts).await.unwrap().as_deref(),
      Some(&b"sec-v1"[..])
    );
  })
  .await
}

#[hio::test]
async fn st1_11_rpc_partial_confirm_blocks_cleanup_across_failover_until_all_shards_confirm() {
  debug_cold_pin(|| async move {
    let env = Env::new("st1-11-3shard-failover");
    let mut n1 = debug_cold_pin(|| env.spawn(NodeId(1), NOW_MS)).await;
    let mut n2 = debug_cold_pin(|| env.spawn(NodeId(2), NOW_MS)).await;
    let g0 = n1.lease.acquire(ShardId(0)).await.unwrap();
    install_test_roster(&n1.mgr, ShardId(0), g0.epoch, &[1, 3]).await;
    let g1 = n2.lease.acquire(ShardId(1)).await.unwrap();
    install_test_roster(&n2.mgr, ShardId(1), g1.epoch, &[1, 3]).await;
    let g2 = n2.lease.acquire(ShardId(2)).await.unwrap();
    install_test_roster(&n2.mgr, ShardId(2), g2.epoch, &[1, 3]).await;
    let mut topo = member_topo();
    set_owner(&mut topo, ShardId(0), NodeId(1), g0.epoch);
    set_owner(&mut topo, ShardId(1), NodeId(2), g1.epoch);
    set_owner(&mut topo, ShardId(2), NodeId(2), g2.epoch);
    let router = ClusterRouter::new(NodeId(1), 3, topo.clone()).unwrap();
    let client = Rc::new(KvRpcClient::new(router, n1.store.clone(), BUDGET, 3));
    let ep = bind_ep(98);
    let conn = ep.connect(n2.addr).await.unwrap();
    client.add_peer(NodeId(2), RpcClient::new(conn));

    let hlc = clock_at(10_200);
    let coord = n1.coord(&client, &hlc);
    let k0 = find_key(&client, ShardId(0), "p0:");
    let k1 = find_key(&client, ShardId(1), "p1:");
    let k2 = find_key(&client, ShardId(2), "p2:");

    let txn_id = coord.alloc_txn_id();
    let start_ts = hlc.now().unwrap();
    prepare_key(
      &client,
      PrepareKeyArgs {
        key: &k0,
        primary: &k0,
        is_primary: true,
        val: b"v3-0",
        txn_id,
        start_ts,
        lock_ttl_ms: 5_000,
      },
    )
    .await;
    client
      .txn_register_shards_fenced(
        NodeId(1),
        ShardId(0),
        g0.epoch,
        KvTxnRegisterShardsReq {
          wire_ver: KV_WIRE_VERSION,
          shard_id: 0,
          epoch: Some(g0.epoch.0),
          txn_id,
          start_ms: start_ts.physical_ms,
          start_log: start_ts.logical,
          shard_li: vec![0, 1, 2],
        },
        client.call_budget(None).unwrap(),
      )
      .await
      .unwrap();
    for (key, val) in [(&k1, &b"v3-1"[..]), (&k2, &b"v3-2"[..])] {
      prepare_key(
        &client,
        PrepareKeyArgs {
          key,
          primary: &k0,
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
    commit_key(&client, &k0, txn_id, start_ts, commit_ts)
      .await
      .unwrap();
    commit_key(&client, &k1, txn_id, start_ts, commit_ts)
      .await
      .unwrap();
    let partial = client
      .txn_confirm_shards_with_budget(
        &k0,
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
        client.call_budget(None).unwrap(),
      )
      .await
      .unwrap();
    assert_eq!(partial.status, CONFIRM_PENDING_OTHERS);
    assert_eq!(partial.remaining_cnt, 1);

    n1.mgr
      .engine_live(ShardId(0))
      .unwrap()
      .flush_wal()
      .await
      .unwrap();
    n2.mgr
      .engine_live(ShardId(1))
      .unwrap()
      .flush_wal()
      .await
      .unwrap();
    n2.mgr
      .engine_live(ShardId(2))
      .unwrap()
      .flush_wal()
      .await
      .unwrap();

    let pre = coord
      .cleanup_txns_on_shard(
        ShardId(0),
        commit_ts,
        None,
        0,
        client.call_budget(None).unwrap(),
      )
      .await
      .unwrap();
    assert_eq!(pre.cleaned_cnt, 0);
    assert!(pre.retained_cnt >= 1);

    // Drain and revoke shard 0 from n1, then take over on n3 over the same object store.
    n1.mgr.drain_shard(ShardId(0)).await.unwrap();
    n1.lease.revoke(g0).await.unwrap();
    drop(n1);

    let mut n3 = debug_cold_pin(|| env.spawn(NodeId(3), NOW_MS + 100)).await;
    let g0_next = n3.lease.acquire(ShardId(0)).await.unwrap();
    install_test_roster(&n3.mgr, ShardId(0), g0_next.epoch, &[1, 3]).await;
    set_owner(&mut topo, ShardId(0), NodeId(3), g0_next.epoch);
    let router3 = ClusterRouter::new(NodeId(3), 3, topo).unwrap();
    let client3 = Rc::new(KvRpcClient::new(router3, n3.store.clone(), BUDGET, 3));
    let ep3 = bind_ep(97);
    let conn3 = ep3.connect(n2.addr).await.unwrap();
    client3.add_peer(NodeId(2), RpcClient::new(conn3));
    let coord3 = n3.coord(&client3, &hlc);

    let engine0_new = n3.mgr.engine_live(ShardId(0)).unwrap();
    let txn_key = encode_txn_key(start_ts, txn_id);
    let track_key = encode_txn_track_key(start_ts, txn_id);
    assert!(engine0_new.get(&txn_key).await.unwrap().is_some());
    assert!(engine0_new.get(&track_key).await.unwrap().is_some());

    // Resolving k2 via read unlocks shard 2 and confirms shard 2 back to the new shard 0 owner.
    assert_eq!(
      coord3.get_at(&k2, commit_ts).await.unwrap().as_deref(),
      Some(&b"v3-2"[..])
    );
    assert_eq!(coord3.pending_confirm_cnt(), 1);
    n2.mgr
      .engine_live(ShardId(2))
      .unwrap()
      .flush_wal()
      .await
      .unwrap();

    let cleaned0 = coord3
      .cleanup_txns_on_shard(
        ShardId(0),
        commit_ts,
        None,
        0,
        client3.call_budget(None).unwrap(),
      )
      .await
      .unwrap();
    assert_eq!(cleaned0.cleaned_cnt, 1);
    assert_eq!(coord3.pending_confirm_cnt(), 0);
    assert!(engine0_new.get(&txn_key).await.unwrap().is_none());
    assert!(engine0_new.get(&track_key).await.unwrap().is_none());

    let late_dup = client3
      .txn_confirm_shards_with_budget(
        &k0,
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
        client3.call_budget(None).unwrap(),
      )
      .await
      .unwrap();
    assert_eq!(late_dup.status, CONFIRM_ALREADY_CLEANED);
    assert_eq!(
      coord3.get_at(&k0, commit_ts).await.unwrap().as_deref(),
      Some(&b"v3-0"[..])
    );
    assert_eq!(
      coord3.get_at(&k1, commit_ts).await.unwrap().as_deref(),
      Some(&b"v3-1"[..])
    );
    assert_eq!(
      coord3.get_at(&k2, commit_ts).await.unwrap().as_deref(),
      Some(&b"v3-2"[..])
    );
  })
  .await
}
