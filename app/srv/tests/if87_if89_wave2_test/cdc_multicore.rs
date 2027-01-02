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
  KvLocalStore, KvRpcClient, KvRpcServer, KvTxnAbortReq, KvTxnPrepareItem, KvTxnPrepareReq,
  ShardKvStore,
};
use anydb_kv_shard::{HotCfg, ShardLeaseClient, ShardMgr};
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_spi_cluster::{LeaseSpi, NodeRoleMask};
use anydb_spi_kv::{
  CdcCursor, CdcEvent, CdcSource, KvErr, KvStore, KvTxn, ShardFence, WriteCond, WriteItem, WriteOp,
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
use hlc_clock::{HlcClock, HlcTs, SysWallClock};

use crate::common::{LocalConsensusDriver, base_cfg, drain_cdc_paged, free_peer_block, unique_dir};

#[test]
fn if121_multicore_multishard_same_ts_4097_and_repeated_expired_cursor() {
  let dir = unique_dir("if121_mc4");
  let mut cfg = base_cfg(&dir);
  cfg.engine.shared.worker_core_cnt = 2;
  cfg.engine.shared.node_id = Some(1);
  cfg.node.enabled_role_li = vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Consensus];
  cfg.node.cluster_id = Some(1);
  cfg.node.peer_listen = Some(free_peer_block());
  cfg.node.shard_count = Some(4);
  cfg.node.init_shard_li = Some(vec![0, 1, 2, 3]);
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[]).expect("roles");

  fn find_key<K: KvStore>(kv: &K, sid: u64) -> Vec<u8> {
    (0..4096_u32)
      .map(|i| format!("mc4-probe-{sid}-{i}").into_bytes())
      .find(|k| kv.shard_fence(k).is_ok_and(|f| f.shard.0 == sid))
      .expect("probe")
  }

  let run_phase =
    |c_cfg: DaemonCfg, phase2: bool, resume_cur: Option<CdcCursor>| -> (CdcCursor, Vec<CdcEvent>) {
      let (mesh, (d_tx, d_rx), (a_tx, a_rx)) = (
        KvNodeMesh::new(2, 4),
        mpmc::one_async::<()>(),
        mpmc::one_async::<()>(),
      );
      if let Some(dir) = c_cfg.engine.shared.data_dir.as_deref() {
        let _ = mesh.plan_cache_budget_for_dir(dir);
      }
      let cur_in = resume_cur.unwrap_or(CdcCursor::ZERO);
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
            let mut out_pair = (cur_in, Vec::new());
            if let Some((sig_tx, done_rx)) = tx {
              let f_all = [
                kv.shard_fence(&find_key(&kv, 0)).expect("f0"),
                kv.shard_fence(&find_key(&kv, 1)).expect("f1"),
                kv.shard_fence(&find_key(&kv, 2)).expect("f2"),
                kv.shard_fence(&find_key(&kv, 3)).expect("f3"),
              ];
              if !phase2 {
                // Single 2PC commit of 4096 items across all 4 shards (same commit_ts) + txn_source=7.
                let mut tx = kv.begin(None).await.expect("begin 4096");
                tx.set_txn_source(7);
                for i in 0..4096_u32 {
                  tx.put(format!("mc4:{i:05}").into_bytes(), vec![7])
                    .expect("put 4096");
                }
                tx.commit(&f_all, None).await.expect("commit 4096");
                let mut rb = kv.begin(None).await.expect("begin rb");
                rb.put(b"mc4:rb-leak".to_vec(), b"bad".to_vec())
                  .expect("put rb");
                rb.rollback().await.expect("rollback");
              } else {
                // 4097th item after restart.
                kv.write_batch(
                  &f_all,
                  &[WriteItem {
                    key: b"mc4:04096".to_vec(),
                    op: WriteOp::Put(vec![8]),
                    cond: WriteCond::None,
                  }],
                  None,
                )
                .await
                .expect("write 4097");
              }
              let _ = sig_tx.try_send(());
              let _ = done_rx.recv().await;
            } else if let Some((wait_rx, ack_tx)) = rx {
              let _ = wait_rx.recv().await;
              if !phase2 {
                // Poll half of the 4096 same-timestamp events across odd page boundary 127 before restart.
                let mut cur = CdcCursor::ZERO;
                let mut partial = Vec::new();
                for _ in 0..16 {
                  let page = kv
                    .poll_cdc(cur, 127, None)
                    .await
                    .expect("partial same-ts poll");
                  assert!(page.event_li.len() <= 127);
                  cur = page.next_cursor;
                  partial.extend(page.event_li);
                  if !page.has_more {
                    break;
                  }
                }
                assert_eq!(partial.len(), 16 * 127);
                out_pair = (cur, partial);
              } else {
                let rest = drain_cdc_paged(&kv, cur_in, 127).await;
                out_pair = (cur_in, rest);
              }
              let _ = ack_tx.try_send(());
            }
            stop.trigger();
            for h in hs {
              let _ = h.await;
            }
            Ok::<_, String>(out_pair)
          }
        },
      )
      .expect("run_phase");
      let mut results: Vec<(CdcCursor, Vec<CdcEvent>)> =
        res.into_iter().map(|r| r.expect("core ok")).collect();
      results.swap_remove(1)
    };

  let (mid_cur, mut all_ev) = run_phase(cfg.clone(), false, None);
  cfg.node.peer_listen = Some(free_peer_block());
  let (_, rest_ev) = run_phase(cfg, true, Some(mid_cur));
  all_ev.extend(rest_ev);
  assert_eq!(
    all_ev.len(),
    4097,
    "expected 4097 events across same-ts pagination + restart"
  );
  for pair in all_ev.windows(2) {
    assert!(pair[0].cursor() < pair[1].cursor(), "non-monotonic cursor");
  }
  assert!(!all_ev.iter().any(|e| e.key == b"mc4:rb-leak"));
  assert_eq!(all_ev.iter().filter(|e| e.txn_source == 7).count(), 4096);
  assert_eq!(all_ev.last().unwrap().key, b"mc4:04096");

  // Multi-shard RemoteKvStore: pending 2PC intent blocks Shard 1 later commit, and repeated expired cursor polls all error without advancing.
  Runtime::new()
    .expect("rt mc4 remote")
    .block_on(Box::pin(async {
      let (stop, obj, clock) = (
        Shutdown::new(),
        MemObjStore::new(),
        Rc::new(HlcClock::new(SysWallClock, 500).expect("clk")),
      );
      let disk = open_region_cache(
        try_current_driver().expect("drv"),
        RegionCfg::new(dir.join("p3mc"), 2, 4 * hio_buf::io_align() as u64),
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
      let g1 = lc.acquire(ShardId(1)).await.expect("g1");
      let shard_store = ShardKvStore::with_clock(
        Rc::clone(&mgr),
        Rc::clone(&clock),
        Rc::new(Cell::new(mgr.try_current_now_ms().expect("now_ms"))),
      );
      let ep = PlainEndpoint::bind(
        current_net_core(),
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
        PlainCfg::new(DcidRoute::new(0, 3)).with_mode(PlainMode::Crc32c),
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
      topo
        .join_member(
          NodeId(1),
          1,
          single_endpoint_set(addr, NetClass::Private, PlaneMask::ALL).expect("ep"),
          NodeRoleMask::DATA,
          DeadlineMs(1),
        )
        .expect("join");
      topo
        .activate_member(NodeId(1), 1, NodeRoleMask::DATA, DeadlineMs(2))
        .expect("act");
      for (sid, g) in [(ShardId(0), g0), (ShardId(1), g1)] {
        let v = topo.ver();
        topo
          .set_shard_override_at_ver(
            sid,
            OwnerOverride {
              owner: NodeId(1),
              epoch: g.epoch,
              expire_ms: None,
              reason: OverrideReason::Failover,
            },
            v,
          )
          .expect("ov");
      }
      let cli_ep = PlainEndpoint::bind(
        current_net_core(),
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
        PlainCfg::new(DcidRoute::new(0, 4)).with_mode(PlainMode::Crc32c),
      )
      .expect("cep");
      let cli = Rc::new(KvRpcClient::new(
        ClusterRouter::new(NodeId(9), 2, topo).expect("router"),
        NodeLocalKv::default(),
        Duration::from_secs(3),
        1,
      ));
      cli.add_peer(
        NodeId(1),
        RpcClient::new(cli_ep.connect(addr).await.expect("conn")),
      );
      let remote = NodeKvBackend::remote(RemoteKvStore::new(cli).expect("remote"));
      let k0 = (0..256_u32)
        .map(|i| format!("r0:{i}").into_bytes())
        .find(|k| remote.shard_fence(k).unwrap().shard.0 == 0)
        .unwrap();
      let k1 = (0..256_u32)
        .map(|i| format!("r1:{i}").into_bytes())
        .find(|k| remote.shard_fence(k).unwrap().shard.0 == 1)
        .unwrap();
      let f0 = [ShardFence::new(ShardId(0), g0.owner, g0.epoch)];
      let f1 = [ShardFence::new(ShardId(1), g1.owner, g1.epoch)];

      let ts_head = remote
        .write_batch(
          &f0,
          &[WriteItem {
            key: k0.clone(),
            op: WriteOp::Put(b"h0".to_vec()),
            cond: WriteCond::None,
          }],
          None,
        )
        .await
        .expect("head");
      let head_cur = CdcCursor::new(ts_head, 1);

      let (int_ms, int_log) = (ts_head.physical_ms, ts_head.logical.saturating_add(1));
      shard_store
        .txn_prepare(
          ShardId(0),
          Some(g0.epoch),
          KvTxnPrepareReq {
            shard_id: 0,
            epoch: Some(g0.epoch.0),
            txn_id: 999,
            start_ms: int_ms,
            start_log: int_log,
            primary_key: k0.clone(),
            is_primary: true,
            lock_ttl_ms: 30_000,
            item_li: vec![KvTxnPrepareItem {
              key: k0.clone(),
              op_kind: 1,
              val: b"secret-pending".to_vec(),
              cond_kind: 0,
              cond_ms: 0,
              cond_log: 0,
              txn_source: 0,
              conflict_ms: int_ms,
              conflict_log: int_log,
            }],
          },
        )
        .await
        .expect("prep intent");
      let ts_s1 = remote
        .write_batch(
          &f1,
          &[WriteItem {
            key: k1.clone(),
            op: WriteOp::Put(b"v1".to_vec()),
            cond: WriteCond::None,
          }],
          None,
        )
        .await
        .expect("s1 commit");
      assert!(ts_s1 > HlcTs::new(int_ms, int_log));

      let blocked = remote.poll_cdc(head_cur, 10, None).await.expect("blocked");
      assert!(blocked.event_li.is_empty() && blocked.next_cursor == head_cur);

      shard_store
        .txn_abort(
          ShardId(0),
          Some(g0.epoch),
          KvTxnAbortReq {
            shard_id: 0,
            epoch: Some(g0.epoch.0),
            txn_id: 999,
            start_ms: int_ms,
            start_log: int_log,
            primary_key: k0,
          },
        )
        .await
        .expect("abort intent");
      let unblocked = drain_cdc_paged(&remote, head_cur, 10).await;
      assert_eq!(unblocked.len(), 1);
      assert_eq!(unblocked[0].key, k1);

      // Truncate shard 0 past ts_head (wal/1=prepare, wal/2=commit ts_head) and repeat poll_cdc 3 times:
      // all 3 must error without advancing for both ZERO and head_cur.
      assert!(
        mgr
          .engine_live(ShardId(0))
          .expect("eng0")
          .truncate_wal_before(3)
          .await
          .expect("trunc0")
          >= 2
      );
      let mut cur = CdcCursor::ZERO;
      for _ in 0..3 {
        let err = remote.poll_cdc(cur, 10, None).await;
        assert!(
          matches!(&err, Err(KvErr::CdcCursorExpired { .. })),
          "expected expired CDC cursor error at ZERO, got {err:?}"
        );
        assert_eq!(cur, CdcCursor::ZERO);
      }
      cur = head_cur;
      for _ in 0..3 {
        let err = remote.poll_cdc(cur, 10, None).await;
        assert!(
          matches!(&err, Err(KvErr::CdcCursorExpired { .. })),
          "expected expired CDC cursor error at head_cur, got {err:?}"
        );
        assert_eq!(cur, head_cur);
      }
      stop.trigger();
      let _ = srv_task.await;
    }));

  let _ = fs::remove_dir_all(&dir);
}
