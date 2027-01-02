use core::{cell::Cell, pin::pin, time::Duration};
use std::{
  fs,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  rc::Rc,
};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{OverrideReason, OwnerOverride, TopoView, single_endpoint_set};
use anydb_kv_rpc::{
  KvLocalStore, KvRpcClient, KvRpcServer, KvTxnCommitReq, KvTxnPrepareItem, KvTxnPrepareReq,
  ShardKvStore,
};
use anydb_kv_shard::{HotCfg, ShardLeaseClient, ShardMgr};
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_spi_cluster::{LeaseSpi, NodeRoleMask};
use anydb_spi_kv::{
  CdcCursor, CdcOp, CdcSource, KvErr, KvStore, KvTxn, ShardFence, WriteCond, WriteItem, WriteOp,
};
use anydb_spi_type::{DeadlineMs, NetClass, NodeId, PlaneMask, ShardId};
use anydb_srv::{
  config::DaemonCfg,
  role::{CompiledRoleMask, NodeRole, validate_node_roles},
  server::{
    kv_adapter::{NodeKvBackend, NodeLocalKv, RemoteKvStore},
    node::boot_node_obj,
    node_kv::{KvNodeMesh, NodeKvBootOpts, boot_node_kv_with_mesh},
    node_witness::{WitnessBootOpts, boot_node_witness_with_relay_and_cluster_identity},
  },
};
use hio::{
  Runtime, current_net_core, rt::run_each_unpinned_with, select, spawn_local, try_current_driver,
};
use hio_cache::RegionCfg;
use hio_chan::mpmc;
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_rpc::RpcClient;
use hlc_clock::{HlcClock, SysWallClock};

use crate::common::{LocalConsensusDriver, base_cfg, drain_cdc_paged, free_peer_block, unique_dir};

#[test]
fn if121_cdc_log_evicted_watermark_4097_items() {
  let dir = unique_dir("if121_cdc");
  let mut cfg = base_cfg(&dir);
  cfg.engine.shared.worker_core_cnt = 2;
  cfg.engine.shared.node_id = Some(1);
  cfg.node.enabled_role_li = vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Consensus];
  cfg.node.cluster_id = Some(1);
  cfg.node.peer_listen = Some(free_peer_block());
  cfg.node.shard_count = Some(2);
  cfg.node.init_shard_li = Some(vec![0, 1]);
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[]).expect("roles");
  fn find_key<K: KvStore>(kv: &K, sid: u64) -> Vec<u8> {
    (0..1024_u32)
      .map(|i| format!("cdc-probe-{sid}-{i}").into_bytes())
      .find(|k| kv.shard_fence(k).is_ok_and(|f| f.shard.0 == sid))
      .expect("probe")
  }
  let run_2core = |c_cfg: DaemonCfg, p2: bool| {
    let (mesh, (d_tx, d_rx), (a_tx, a_rx)) = (
      KvNodeMesh::new(2, 2),
      mpmc::one_async::<()>(),
      mpmc::one_async::<()>(),
    );
    if let Some(dir) = c_cfg.engine.shared.data_dir.as_deref() {
      let _ = mesh.plan_cache_budget_for_dir(dir);
    }
    let res = run_each_unpinned_with(
      2,
      |_, _, b| b,
      move |ctx| {
        let (c, m) = (c_cfg.clone(), mesh.clone());
        let (tx, rx) = (
          if ctx.core_idx == 0 {
            Some((d_tx.clone(), a_rx.clone()))
          } else {
            None
          },
          if ctx.core_idx == 1 {
            Some((d_rx.clone(), a_tx.clone()))
          } else {
            None
          },
        );
        async move {
          let stop = Shutdown::new();
          let (obj_opt, mut hs) = boot_node_obj(&c, roles, ctx.core_idx, &stop)
            .await
            .map_err(|e| e.to_string())?;
          if let Some(wh) = boot_node_witness_with_relay_and_cluster_identity(
            &c,
            roles,
            WitnessBootOpts {
              node_id: 1,
              core_idx: ctx.core_idx,
              relay: Some(m.witness().clone()),
              cluster_identity: None,
            },
            &stop,
          )
          .await
          .map_err(|e| e.to_string())?
          {
            hs.push(wh);
          }
          let (kv_opt, khs) = boot_node_kv_with_mesh(
            &c,
            roles,
            NodeKvBootOpts {
              node_id: 1,
              core_idx: ctx.core_idx,
              obj: obj_opt,
              mesh: Some(m),
            },
            &stop,
          )
          .await
          .map_err(|e| e.to_string())?;
          hs.extend(khs);
          let kv = kv_opt.expect("kv");
          if let Some((sig_tx, done_rx)) = tx {
            let f01 = [
              kv.shard_fence(&find_key(&kv, 0)).expect("f0"),
              kv.shard_fence(&find_key(&kv, 1)).expect("f1"),
            ];
            if !p2 {
              let mut items: Vec<WriteItem> = vec![WriteItem {
                key: b"cdc-del-target:0".to_vec(),
                op: WriteOp::Put(vec![9]),
                cond: WriteCond::None,
              }];
              items.extend((1..4095_u32).map(|i| WriteItem {
                key: format!("cdc:{i:05}").into_bytes(),
                op: WriteOp::Put(vec![1]),
                cond: WriteCond::None,
              }));
              for chunk in items.chunks(512) {
                kv.write_batch(&f01, chunk, None).await.expect("4095 chunk");
              }
              assert_eq!(drain_cdc_paged(&kv, CdcCursor::ZERO, 7).await.len(), 4095);
              kv.write_batch(
                &f01,
                &[WriteItem {
                  key: b"cdc:00001".to_vec(),
                  op: WriteOp::Put(vec![2]),
                  cond: WriteCond::None,
                }],
                None,
              )
              .await
              .expect("4096");
              assert_eq!(drain_cdc_paged(&kv, CdcCursor::ZERO, 7).await.len(), 4096);
            } else {
              let mut rtx = kv.begin(None).await.expect("begin rollback");
              rtx
                .put(b"cdc:rollback-leak".to_vec(), b"bad".to_vec())
                .expect("put");
              rtx.rollback().await.expect("rollback");
              assert_eq!(
                kv.delete_range(&f01, b"cdc-del-target:0", b"cdc-del-target:1", None)
                  .await
                  .expect("del 4097"),
                1
              );
            }
            let _ = sig_tx.try_send(());
            let _ = done_rx.recv().await;
          } else if let Some((wait_rx, ack_tx)) = rx {
            let _ = wait_rx.recv().await;
            if p2 {
              let ev_li = drain_cdc_paged(&kv, CdcCursor::ZERO, 7).await;
              assert_eq!(ev_li.len(), 4097, "0 missing and 0 duplicate across 4097");
              assert!(
                ev_li
                  .iter()
                  .any(|e| e.op == CdcOp::Delete && e.key == b"cdc-del-target:0")
              );
              assert!(
                ev_li
                  .iter()
                  .any(|e| e.key == b"cdc:00001" && e.val.as_deref() == Some(b"\x02".as_slice()))
              );
              assert!(!ev_li.iter().any(|e| e.key == b"cdc:rollback-leak"));
            }
            let _ = ack_tx.try_send(());
          }
          stop.trigger();
          for h in hs {
            let _ = h.await;
          }
          Ok::<(), String>(())
        }
      },
    )
    .expect("run_2core");
    for r in res {
      r.expect("core ok");
    }
  };
  run_2core(cfg.clone(), false);
  cfg.node.peer_listen = Some(free_peer_block());
  run_2core(cfg, true);

  // RemoteKvStore retention truncation gap (non-advancing cursor) + out-of-order resolved_ts gate.
  Runtime::new().expect("rt p3").block_on(Box::pin(async {
    let (stop, obj, clock) = (
      Shutdown::new(),
      MemObjStore::new(),
      Rc::new(HlcClock::new(SysWallClock, 500).expect("clk")),
    );
    let disk = open_region_cache(
      try_current_driver().expect("drv"),
      RegionCfg::new(dir.join("p3"), 2, 4 * hio_buf::io_align() as u64),
    )
    .await
    .expect("disk");
    let mgr = Rc::new(
      ShardMgr::new(
        NodeId(1),
        60_000,
        obj,
        HybridCache::new(64 * 1024, disk),
        HotCfg::default(),
      )
      .expect("mgr"),
    );
    let mut lc = ShardLeaseClient::new(
      Rc::clone(&mgr),
      LocalConsensusDriver(NodeId(1), Vec::new(), 0, 1),
    );
    let g0 = lc.acquire(ShardId(0)).await.expect("g0");
    let shard_store = ShardKvStore::with_clock(
      Rc::clone(&mgr),
      Rc::clone(&clock),
      Rc::new(Cell::new(mgr.try_current_now_ms().expect("now_ms"))),
    );
    let ep = PlainEndpoint::bind(
      current_net_core(),
      SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
      PlainCfg::new(DcidRoute::new(0, 1)).with_mode(PlainMode::Crc32c),
    )
    .expect("ep");
    let addr = ep.local_addr().expect("addr");
    let srv_task = spawn_local({
      let (st, s) = (shard_store.clone(), stop.clone());
      async move {
        let srv = KvRpcServer::new(ep, st);
        let mut f = pin!(srv.serve());
        let _ = select(s.wait(), &mut f).await;
      }
    });
    let mut topo = TopoView::default();
    let ep_set = single_endpoint_set(addr, NetClass::Private, PlaneMask::ALL).expect("epset");
    topo
      .join_member(NodeId(1), 1, ep_set, NodeRoleMask::DATA, DeadlineMs(1))
      .expect("join");
    topo
      .activate_member(NodeId(1), 1, NodeRoleMask::DATA, DeadlineMs(2))
      .expect("act");
    let v = topo.ver();
    topo
      .set_shard_override_at_ver(
        ShardId(0),
        OwnerOverride {
          owner: NodeId(1),
          epoch: g0.epoch,
          expire_ms: None,
          reason: OverrideReason::Failover,
        },
        v,
      )
      .expect("ov");
    let cli_ep = PlainEndpoint::bind(
      current_net_core(),
      SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
      PlainCfg::new(DcidRoute::new(0, 2)).with_mode(PlainMode::Crc32c),
    )
    .expect("cep");
    let cli = Rc::new(KvRpcClient::new(
      ClusterRouter::new(NodeId(9), 1, topo).expect("router"),
      NodeLocalKv::default(),
      Duration::from_secs(3),
      1,
    ));
    cli.add_peer(
      NodeId(1),
      RpcClient::new(cli_ep.connect(addr).await.expect("conn")),
    );
    let (remote, f0) = (
      NodeKvBackend::remote(RemoteKvStore::new(cli).expect("remote")),
      [ShardFence::new(ShardId(0), g0.owner, g0.epoch)],
    );
    let ts_head = remote
      .write_batch(
        &f0,
        &[WriteItem {
          key: b"ooo:head".to_vec(),
          op: WriteOp::Put(b"h".to_vec()),
          cond: WriteCond::None,
        }],
        None,
      )
      .await
      .expect("head");
    let head_cur = CdcCursor::new(ts_head, 1);

    let (early_ms, early_log) = (ts_head.physical_ms, ts_head.logical.saturating_add(1));
    shard_store
      .txn_prepare(
        ShardId(0),
        Some(g0.epoch),
        KvTxnPrepareReq {
          shard_id: 0,
          epoch: Some(g0.epoch.0),
          txn_id: 901,
          start_ms: early_ms,
          start_log: early_log,
          primary_key: b"ooo:early".to_vec(),
          is_primary: true,
          lock_ttl_ms: 30_000,
          item_li: vec![KvTxnPrepareItem {
            key: b"ooo:early".to_vec(),
            op_kind: 1,
            val: b"e".to_vec(),
            cond_kind: 0,
            cond_ms: 0,
            cond_log: 0,
            txn_source: 42,
            conflict_ms: early_ms,
            conflict_log: early_log,
          }],
        },
      )
      .await
      .expect("prep early");
    let ts_late = remote
      .write_batch(
        &f0,
        &[WriteItem {
          key: b"ooo:late".to_vec(),
          op: WriteOp::Put(b"l".to_vec()),
          cond: WriteCond::None,
        }],
        None,
      )
      .await
      .expect("late commit");
    assert!(
      remote
        .poll_cdc(head_cur, 7, None)
        .await
        .expect("gated")
        .event_li
        .is_empty()
    );
    let early_resp = shard_store
      .txn_commit(
        ShardId(0),
        Some(g0.epoch),
        KvTxnCommitReq {
          shard_id: 0,
          epoch: Some(g0.epoch.0),
          txn_id: 901,
          start_ms: early_ms,
          start_log: early_log,
          commit_ms: ts_late.physical_ms,
          commit_log: ts_late.logical.saturating_add(1),
        },
      )
      .await
      .expect("commit early");
    let ooo_ev = drain_cdc_paged(&remote, head_cur, 7).await;
    assert_eq!(ooo_ev.len(), 2);
    assert_eq!(
      (ooo_ev[0].key.as_slice(), ooo_ev[0].commit_ts),
      (b"ooo:late".as_slice(), ts_late)
    );
    assert_eq!(
      (
        ooo_ev[1].key.as_slice(),
        ooo_ev[1].txn_source,
        ooo_ev[1].commit_ts.physical_ms
      ),
      (b"ooo:early".as_slice(), 42, early_resp.commit_ms)
    );

    let mut cur = CdcCursor::ZERO;
    assert!(
      mgr
        .engine_live(ShardId(0))
        .expect("eng")
        .truncate_wal_before(2)
        .await
        .expect("trunc")
        >= 1
    );
    let poll_err = remote.poll_cdc(cur, 7, None).await;
    assert!(
      matches!(&poll_err, Err(KvErr::CdcCursorExpired { .. })) && cur == CdcCursor::ZERO,
      "expected expired CDC cursor error without advancing ZERO: {poll_err:?}"
    );
    cur = head_cur;
    let cont = drain_cdc_paged(&remote, cur, 7).await;
    assert_eq!(
      (cont.len(), cont[0].key.as_slice(), cont[1].key.as_slice()),
      (2, b"ooo:late".as_slice(), b"ooo:early".as_slice())
    );
    stop.trigger();
    let _ = srv_task.await;
  }));
  let _ = fs::remove_dir_all(&dir);
}
