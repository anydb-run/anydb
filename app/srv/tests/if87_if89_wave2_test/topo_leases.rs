use core::{
  cell::{Cell, RefCell},
  pin::pin,
  time::Duration,
};
use std::{
  fs,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  rc::Rc,
};

use anydb_cluster_route::{ClusterRouter, RouteErr, RouteRetryErr};
use anydb_cluster_topo::{
  OverrideReason, OwnerOverride, TopoDelta, TopoOp, TopoView, single_endpoint_set,
};
use anydb_kv_rpc::{
  KvLocalStore, KvPollCdcReq, KvPollCdcResp, KvRpcClient, KvRpcErr, KvRpcHandler, KvScanItem,
  KvScanReq, KvTxnAbortReq, KvTxnCommitReq, KvTxnCommitResp, KvTxnDeleteRangeReq,
  KvTxnDeleteRangeResp, KvTxnGetReq, KvTxnGetResp, KvTxnLockReq, KvTxnLockResp, KvTxnPrepareReq,
  KvTxnPrepareResp, KvTxnScanReq, KvTxnScanResp, KvTxnStatusReq, KvTxnStatusResp,
  KvTxnUnlockPessReq, KvTxnUnlockReq,
};
use anydb_net::Shutdown;
use anydb_spi_cluster::{MemberState, NodeRoleMask};
use anydb_spi_kv::{KvErr, KvStore, ShardFence, WriteCond, WriteItem, WriteOp};
use anydb_spi_type::{DeadlineMs, Epoch, Locality, NetClass, NodeId, PlaneMask, ShardId, TopoVer};
use anydb_srv::{
  role::{CompiledRoleMask, NodeRole, validate_node_roles},
  server::{
    kv_adapter::NodeLocalKv,
    node::boot_node_obj,
    node_kv::{KvNodeMesh, NodeKvBootOpts, boot_node_kv, boot_node_kv_with_mesh},
    node_topo::{TrackedPeers, sync_peer_pool},
    node_witness::{WitnessBootOpts, boot_node_witness_with_relay_and_cluster_identity},
  },
};
use hio::{Runtime, current_net_core, rt::run_each_unpinned_with, select, spawn_local};
use hio_chan::mpmc;
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint};
use hio_rpc::RpcServer;

use crate::common::{base_cfg, free_peer_block, unique_dir};

#[test]
fn if87_multicore_witness_leases_cross_core_rpc_and_restart_fence() {
  let dir = unique_dir("if87_mc");
  let peer_base = free_peer_block();
  let mut cfg = base_cfg(&dir);
  cfg.engine.shared.worker_core_cnt = 2;
  cfg.engine.shared.node_id = Some(1);
  cfg.node.enabled_role_li = vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Consensus];
  cfg.node.cluster_id = Some(1);
  cfg.node.peer_listen = Some(peer_base);
  cfg.node.shard_count = Some(2);
  cfg.node.init_shard_li = Some(vec![0, 1]);
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[]).expect("roles");
  let mesh = KvNodeMesh::new(2, 2);
  if let Some(dir) = cfg.engine.shared.data_dir.as_deref() {
    let _ = mesh.plan_cache_budget_for_dir(dir);
  }

  // Boot 2 cores concurrently under hio unpinned runtime and verify cross-core KV RPC + witness leases.
  let cfg_boot = cfg.clone();
  let mesh_boot = mesh.clone();
  let (done_tx, done_rx) = mpmc::one_async::<()>();
  let handles_res = run_each_unpinned_with(
    2,
    |_, _, b| b,
    move |ctx| {
      let (c, m) = (cfg_boot.clone(), mesh_boot.clone());
      let (d_tx, d_rx) = (
        if ctx.core_idx == 0 {
          Some(done_tx.clone())
        } else {
          None
        },
        if ctx.core_idx == 1 {
          Some(done_rx.clone())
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
        let kv = kv_opt.expect("kv backend");
        if ctx.core_idx == 0 {
          let k0 = (0..1024_u32)
            .map(|i| format!("k0-probe-{i}").into_bytes())
            .find(|k| kv.shard_fence(k).map(|f| f.shard.0 == 0).unwrap_or(false))
            .or_else(|| {
              if let Some(tx) = d_tx.as_ref() {
                let _ = tx.try_send(());
              }
              None
            })
            .expect("key on shard 0");
          let k1 = (0..1024_u32)
            .map(|i| format!("k1-probe-{i}").into_bytes())
            .find(|k| kv.shard_fence(k).map(|f| f.shard.0 == 1).unwrap_or(false))
            .or_else(|| {
              if let Some(tx) = d_tx.as_ref() {
                let _ = tx.try_send(());
              }
              None
            })
            .expect("key on shard 1");
          let (f0, f1) = (
            [kv.shard_fence(&k0).expect("f0")],
            [kv.shard_fence(&k1).expect("f1")],
          );
          kv.write_batch(
            &f0,
            &[WriteItem {
              key: k0.clone(),
              op: WriteOp::Put(b"v0".to_vec()),
              cond: WriteCond::None,
            }],
            None,
          )
          .await
          .expect("write core 0 shard");
          kv.write_batch(
            &f1,
            &[WriteItem {
              key: k1.clone(),
              op: WriteOp::Put(b"v1".to_vec()),
              cond: WriteCond::None,
            }],
            None,
          )
          .await
          .expect("write core 1 shard via mailbox");
          assert_eq!(
            kv.get(&k1, None, None).await.expect("get core 1"),
            Some(b"v1".to_vec())
          );
          assert!(f1[0].epoch.get() >= 1 && f1[0].owner == NodeId(1));
          if let Some(tx) = d_tx {
            let _ = tx.try_send(());
          }
        } else if let Some(rx) = d_rx {
          let _ = rx.recv().await;
        }
        stop.trigger();
        for h in hs {
          let _ = h.await;
        }
        Ok::<(), String>(())
      }
    },
  )
  .expect("run 2 cores");
  for r in handles_res {
    r.expect("core outcome");
  }

  // Restart single-core against same witness dir: real witness grants must persist & fence stale Epoch(1).
  cfg.engine.shared.worker_core_cnt = 1;
  cfg.node.shard_count = Some(2);
  cfg.node.init_shard_li = Some(vec![0, 1]);
  Runtime::new()
    .expect("rt restart")
    .block_on(Box::pin(async {
      let (stop, mesh2) = (Shutdown::new(), KvNodeMesh::new(1, 2));
      if let Some(dir) = cfg.engine.shared.data_dir.as_deref() {
        let _ = mesh2.plan_cache_budget_for_dir(dir);
      }
      let (obj_opt, mut hs) = boot_node_obj(&cfg, roles, 0, &stop)
        .await
        .expect("reopen obj");
      if let Some(wh) = boot_node_witness_with_relay_and_cluster_identity(
        &cfg,
        roles,
        WitnessBootOpts {
          node_id: 1,
          core_idx: 0,
          relay: Some(mesh2.witness().clone()),
          cluster_identity: None,
        },
        &stop,
      )
      .await
      .expect("reopen witness")
      {
        hs.push(wh);
      }
      let (kv_opt, khs) = boot_node_kv_with_mesh(
        &cfg,
        roles,
        NodeKvBootOpts {
          node_id: 1,
          core_idx: 0,
          obj: obj_opt,
          mesh: Some(mesh2),
        },
        &stop,
      )
      .await
      .expect("reopen kv");
      hs.extend(khs);
      let kv = kv_opt.expect("reopened kv");
      let f = kv.shard_fence(b"k0-probe-0").expect("fence");
      assert!(
        f.epoch.get() >= 2,
        "restart must advance real witness epoch, got {}",
        f.epoch.get()
      );
      let stale = ShardFence {
        shard: f.shard,
        epoch: Epoch::new(1),
        owner: f.owner,
      };
      let stale_err = kv
        .write_batch(
          &[stale],
          &[WriteItem {
            key: b"k0-probe-0".to_vec(),
            op: WriteOp::Put(b"stale".to_vec()),
            cond: WriteCond::None,
          }],
          None,
        )
        .await
        .expect_err("stale epoch write must be fenced");
      assert!(
        matches!(stale_err, KvErr::StaleEpoch { .. } | KvErr::Unavailable(..)),
        "{stale_err:?}"
      );
      stop.trigger();
      for h in hs {
        let _ = h.await;
      }
    }));
  let _ = fs::remove_dir_all(&dir);
}

#[test]
fn if89_seed_failover_discovery_connects_remote_consumer() {
  let (dir, live_peer, dead_peer) = (
    unique_dir("if89_seed"),
    free_peer_block(),
    free_peer_block(),
  );
  let mut srv_cfg = base_cfg(&dir);
  srv_cfg.engine.shared.node_id = Some(1);
  srv_cfg.node.enabled_role_li = vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Consensus];
  srv_cfg.node.cluster_id = Some(1);
  srv_cfg.node.peer_listen = Some(live_peer);
  srv_cfg.node.shard_count = Some(1);
  srv_cfg.node.init_shard_li = Some(vec![0]);
  let srv_roles =
    validate_node_roles(&srv_cfg, CompiledRoleMask::current(), &[]).expect("srv roles");

  let mut cli_cfg = base_cfg(&dir);
  cli_cfg.engine.shared.node_id = Some(9);
  cli_cfg.engine.shared.data_dir = None;
  cli_cfg.node.enabled_role_li = vec![NodeRole::Compact];
  cli_cfg.node.kv_peer_li = vec![dead_peer, live_peer];
  cli_cfg.node.obj_peer_li = vec![SocketAddr::new(live_peer.ip(), live_peer.port() + 1)];
  let cli_roles =
    validate_node_roles(&cli_cfg, CompiledRoleMask::current(), &[]).expect("cli roles");

  Runtime::new().expect("rt").block_on(Box::pin(async {
    let (stop, mesh) = (Shutdown::new(), KvNodeMesh::new(1, 1));
    if let Some(dir) = srv_cfg.engine.shared.data_dir.as_deref() {
      let _ = mesh.plan_cache_budget_for_dir(dir);
    }
    let (obj_opt, mut hs) = boot_node_obj(&srv_cfg, srv_roles, 0, &stop)
      .await
      .expect("obj");
    if let Some(wh) = boot_node_witness_with_relay_and_cluster_identity(
      &srv_cfg,
      srv_roles,
      WitnessBootOpts {
        node_id: 1,
        core_idx: 0,
        relay: Some(mesh.witness().clone()),
        cluster_identity: None,
      },
      &stop,
    )
    .await
    .expect("witness")
    {
      hs.push(wh);
    }
    let (_, khs) = boot_node_kv_with_mesh(
      &srv_cfg,
      srv_roles,
      NodeKvBootOpts {
        node_id: 1,
        core_idx: 0,
        obj: obj_opt,
        mesh: Some(mesh),
      },
      &stop,
    )
    .await
    .expect("kv");
    hs.extend(khs);
    let (cli_kv_opt, cli_hs) = boot_node_kv(&cli_cfg, cli_roles, 9, 0, None, &stop)
      .await
      .expect("seed failover must discover live seed 2");
    hs.extend(cli_hs);
    let cli_kv = cli_kv_opt.expect("remote kv");
    let f = [cli_kv.shard_fence(b"k:if89").expect("discovered fence")];
    assert_eq!(f[0].owner, NodeId(1));
    cli_kv
      .write_batch(
        &f,
        &[WriteItem {
          key: b"k:if89".to_vec(),
          op: WriteOp::Put(b"ok".to_vec()),
          cond: WriteCond::None,
        }],
        None,
      )
      .await
      .expect("remote write over seed failover");
    assert_eq!(
      cli_kv.get(b"k:if89", None, None).await.expect("readback"),
      Some(b"ok".to_vec())
    );
    stop.trigger();
    for h in hs {
      let _ = h.await;
    }
  }));
  let _ = fs::remove_dir_all(&dir);
}

#[derive(Clone)]
struct HitKv(Rc<Cell<u64>>, Vec<u8>);
impl KvLocalStore for HitKv {
  async fn get(
    &self,
    _s: ShardId,
    _e: Option<Epoch>,
    _k: &[u8],
  ) -> Result<Option<Vec<u8>>, KvRpcErr> {
    self.0.set(self.0.get() + 1);
    Ok(Some(self.1.clone()))
  }
  async fn put(
    &self,
    _s: ShardId,
    _e: Option<Epoch>,
    _k: Vec<u8>,
    _v: Vec<u8>,
  ) -> Result<(), KvRpcErr> {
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
    _ts: hlc_clock::HlcTs,
  ) -> Result<KvTxnCommitResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }
  async fn txn_scan(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _r: KvTxnScanReq,
  ) -> Result<KvTxnScanResp, KvRpcErr> {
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

fn mk_snap(
  ver: u64,
  m_li: &[(u64, u64, SocketAddr)],
  ep_1: u64,
) -> anydb_cluster_topo::TopoSnapshot {
  let mut v = TopoView::default();
  let mut op_li: Vec<TopoOp> = m_li
    .iter()
    .map(|&(id, inc, addr)| TopoOp::UpsertMember {
      id: NodeId(id),
      incarnation: inc,
      locality: Locality::default(),
      endpoint_li: single_endpoint_set(addr, NetClass::Private, PlaneMask::ALL).expect("ep"),
      state: MemberState::Active,
      roles: NodeRoleMask::DATA,
      ready_roles: NodeRoleMask::DATA,
      last_seen_ms: DeadlineMs(1),
    })
    .collect();
  op_li.push(TopoOp::SetShardOverride {
    shard: ShardId(0),
    entry: OwnerOverride {
      owner: NodeId(1),
      epoch: Epoch(ep_1),
      expire_ms: None,
      reason: OverrideReason::Failover,
    },
  });
  v.apply_ordered(TopoDelta {
    ver: TopoVer(1),
    op_li,
  })
  .expect("apply");
  let mut s = v.snapshot();
  s.ver = TopoVer(ver);
  s
}

#[test]
fn if89_stale_conn_evicted_on_incarnation_change_and_rejected_snapshot() {
  Runtime::new().expect("rt").block_on(Box::pin(async {
    let stop = Shutdown::new();
    let (h_old, h_new, h_two) = (
      Rc::new(Cell::new(0)),
      Rc::new(Cell::new(0)),
      Rc::new(Cell::new(0)),
    );
    let bind_srv = |cid: u8, tag: &[u8], hits: &Rc<Cell<u64>>, s: &Shutdown| {
      let ep = PlainEndpoint::bind(
        current_net_core(),
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
        PlainCfg::new(DcidRoute::new(0, cid)),
      )
      .expect("bind");
      let addr = ep.local_addr().expect("addr");
      let srv = RpcServer::new(ep);
      let h = KvRpcHandler::new(HitKv(Rc::clone(hits), tag.to_vec()));
      let st = s.clone();
      let task = spawn_local(async move {
        let mut f = pin!(srv.serve(h));
        let _ = select(st.wait(), &mut f).await;
      });
      (addr, task)
    };
    let (a_old, t1) = bind_srv(1, b"old", &h_old, &stop);
    let (a_new, t2) = bind_srv(2, b"new", &h_new, &stop);
    let (a_two, t3) = bind_srv(3, b"two", &h_two, &stop);
    let dead_a = free_peer_block();
    let s1 = mk_snap(1, &[(1, 1, a_old), (2, 1, a_two)], 1);
    let s2 = mk_snap(2, &[(1, 2, dead_a), (2, 1, a_two)], 2);
    let s3 = mk_snap(3, &[(1, 2, a_new), (2, 1, a_two)], 3);
    let mut router = ClusterRouter::new(NodeId(99), 1, TopoView::default()).expect("router");
    assert!(router.install_snapshot(&s1).expect("s1"));
    let cli = Rc::new(KvRpcClient::new(
      router,
      NodeLocalKv::default(),
      Duration::from_secs(1),
      1,
    ));
    let cli_ep = Rc::new(
      PlainEndpoint::bind(
        current_net_core(),
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
        PlainCfg::new(DcidRoute::new(0, 4)),
      )
      .expect("cli ep"),
    );
    let tr = Rc::new(RefCell::new(TrackedPeers::default()));
    sync_peer_pool(&cli, &cli_ep, NodeId(99), &tr, &s1).await;
    assert_eq!(
      cli.get(b"k", 0).await.expect("get old"),
      Some(b"old".to_vec())
    );
    assert_eq!(h_old.get(), 1);
    // 1. New incarnation dial failure evicts old connection immediately (0 new dispatches to old).
    assert!(cli.install_snapshot(&s2).expect("s2"));
    sync_peer_pool(&cli, &cli_ep, NodeId(99), &tr, &s2).await;
    assert!(!cli.has_peer(NodeId(1)) && cli.has_peer(NodeId(2)));
    let get_err = cli.get(b"k", 0).await;
    assert!(
      matches!(
        get_err,
        Err(RouteRetryErr::Route(RouteErr::Transport { .. }))
          | Err(RouteRetryErr::Route(RouteErr::NotRoutable(_)))
      ) && h_old.get() == 1,
      "evicted peer must fail get without dispatching to old conn: {get_err:?}"
    );
    // 2. Interleave delayed stale reconcile with active v3 switch: stale dial must not replace v3.
    let (c_a, e_a, tr_a, s1_a) = (
      Rc::clone(&cli),
      Rc::clone(&cli_ep),
      Rc::clone(&tr),
      s1.clone(),
    );
    let stale_task = spawn_local(async move {
      sync_peer_pool(&c_a, &e_a, NodeId(99), &tr_a, &s1_a).await;
    });
    assert!(cli.install_snapshot(&s3).expect("s3"));
    sync_peer_pool(&cli, &cli_ep, NodeId(99), &tr, &s3).await;
    let _ = stale_task.await;
    assert_eq!(
      cli.get(b"k", 0).await.expect("get new"),
      Some(b"new".to_vec())
    );
    assert!(h_old.get() == 1 && h_new.get() == 1);
    // 3. Rejected stale snapshot (Ok(false)) does not remove current member 2.
    let s_stale = mk_snap(1, &[(1, 1, a_old)], 1);
    assert!(!cli.install_snapshot(&s_stale).expect("rejected"));
    sync_peer_pool(&cli, &cli_ep, NodeId(99), &tr, &s_stale).await;
    assert!(cli.has_peer(NodeId(2)) && cli.has_peer(NodeId(1)));
    stop.trigger();
    let _ = (t1.await, t2.await, t3.await);
  }));
}
