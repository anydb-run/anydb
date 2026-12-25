#![cfg(all(feature = "role-obj", feature = "role-kv", feature = "role-consensus"))]

use core::{cell::Cell, time::Duration};
use std::{
  env, fs,
  net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener, UdpSocket},
  path::{Path, PathBuf},
  process,
  time::{Instant, SystemTime, UNIX_EPOCH},
};

use anydb_kv_shard::lease_rpc::{
  LeaseRpcResp, LeaseViewReq, M_LEASE_VIEW, SVC_LEASE, WireLeaseView,
};
use anydb_net::Shutdown;
use anydb_spi_kv::{KvErr, KvStore, WriteCond, WriteItem, WriteOp};
use anydb_spi_type::{EngineId, NodeId};
use anydb_srv::{
  config::{self, DaemonCfg, FileCfg},
  role::{CompiledRoleMask, NodeRole, validate_node_roles},
  server::{
    node::boot_node_obj,
    node_kv::{KvNodeMesh, NodeKvBootOpts, boot_node_kv_with_mesh},
    node_topo::NodeShardCtrlCmd,
    node_witness::boot_node_witness_with_relay,
  },
};
use clap_args::clap::Command;
use hio::{current_net_core, rt::run_each_unpinned_with, spawn_local, time::sleep};
use hio_chan::mpmc;
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint};
use hio_rpc::{CallOpts, RpcClient};

thread_local! {
  static RV39_TEST_SEQ: Cell<u64> = const { Cell::new(0) };
}

fn unique_dir(tag: &str) -> PathBuf {
  let seq = RV39_TEST_SEQ.with(|c| {
    let n = c.get() + 1;
    c.set(n);
    n
  });
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-rv39-{tag}-{}-{nonce}-{seq}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir).expect("create temp dir");
  dir
}

fn free_tcp_addr() -> SocketAddr {
  let l = TcpListener::bind("127.0.0.1:0").expect("bind tcp");
  l.local_addr().expect("tcp addr")
}

fn free_peer_block() -> SocketAddr {
  for _ in 0..48 {
    if let Ok(u0) = UdpSocket::bind("127.0.0.1:0") {
      let base = u0.local_addr().expect("u0").port();
      if base < 65000
        && let Ok(u1) = UdpSocket::bind(("127.0.0.1", base + 1))
        && let Ok(u2) = UdpSocket::bind(("127.0.0.1", base + 2))
      {
        drop((u0, u1, u2));
        return SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), base);
      }
    }
  }
  panic!("failed to allocate 3 consecutive UDP ports")
}

fn peer_offset(base: SocketAddr, off: u16) -> SocketAddr {
  SocketAddr::new(base.ip(), base.port() + off)
}

fn base_cfg(dir: &Path) -> DaemonCfg {
  let matches = config::configure_cmd(Command::new("anydbd"))
    .try_get_matches_from(["anydbd"])
    .expect("default matches");
  let mut cfg = config::build_cfg(&matches, FileCfg::default()).expect("default daemon cfg");
  cfg.conf_dir = dir.to_path_buf();
  cfg.engine.data_dir = Some(dir.to_path_buf());
  cfg.engine.worker_core_cnt = 1;
  cfg.admin_listen = free_tcp_addr();
  cfg.node.dns_enabled = Some(false);
  cfg.node.mail_enabled = Some(false);
  if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = false;
  }
  cfg
}

async fn view_lease(rpc: &RpcClient<hio::PlatDriver>, shard: u64) -> Option<WireLeaseView> {
  match rpc
    .unary_with_opts(
      SVC_LEASE,
      M_LEASE_VIEW,
      &LeaseViewReq { shard, sync: true },
      CallOpts::default().with_timeout(Duration::from_secs(3)),
    )
    .await
    .expect("view rpc")
  {
    LeaseRpcResp::View(v) => v,
    other => panic!("unexpected lease view resp: {other:?}"),
  }
}

#[test]
fn rv39_01_acquire_registers_active_grant_renews_and_drains_cleanly() {
  let dir = unique_dir("rv39_01");
  let peer_base = free_peer_block();
  let mut cfg = base_cfg(&dir);
  cfg.engine.node_id = Some(1);
  cfg.node.enabled_role_li = vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Consensus];
  cfg.node.peer_listen = Some(peer_base);
  cfg.node.shard_count = Some(8);
  cfg.node.init_shard_li = Some(Vec::new());
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[]).expect("roles");
  let witness_addr = peer_offset(peer_base, 2);

  hio::Runtime::new().expect("rt").block_on(async {
    let mesh = KvNodeMesh::new(1, 8);
    let stop = Shutdown::new();
    let (obj_opt, mut hs) = boot_node_obj(&cfg, roles, 0, &stop).await.expect("obj");
    if let Some(wh) =
      boot_node_witness_with_relay(&cfg, roles, 1, 0, Some(mesh.witness().clone()), &stop)
        .await
        .expect("witness")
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
        mesh: Some(mesh.clone()),
      },
      &stop,
    )
    .await
    .expect("kv");
    hs.extend(khs);
    let _kv = kv_opt.expect("kv");

    let ctrl = mesh.shard_ctrl_tx();
    let mut epochs = Vec::new();
    for sid in 0..4_u64 {
      let (tx, rx) = mpmc::one_async();
      ctrl
        .send(NodeShardCtrlCmd::Acquire {
          shard_id: sid,
          reply: tx,
        })
        .await
        .expect("send acq");
      epochs.push(rx.recv().await.expect("recv acq").expect("acq ok"));
    }

    // Verify all acquired grants entered active_grant_li and renew cleanly past 1 TTL/3 cycle.
    sleep(Duration::from_millis(5_400)).await;
    let ep = PlainEndpoint::bind(
      current_net_core(),
      SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
      PlainCfg::new(DcidRoute::new(0, 20)),
    )
    .expect("ep");
    let rpc = RpcClient::new(ep.connect(witness_addr).await.expect("conn witness"));
    for sid in 0..4_u64 {
      let v = view_lease(&rpc, sid).await.expect("view");
      assert_eq!(v.epoch, epochs[sid as usize]);
      assert!(
        v.seq >= 2,
        "shard {sid} must renew past seq 2, got {}",
        v.seq
      );
    }

    // Drain shard 0 must find the registered grant in active_grant_li and revoke it cleanly.
    let (dtx, drx) = mpmc::one_async();
    ctrl
      .send(NodeShardCtrlCmd::Drain {
        shard_id: 0,
        expected_owner: Some(1),
        expected_epoch: Some(epochs[0]),
        reply: dtx,
      })
      .await
      .expect("send drain");
    let drained_ep = drx.recv().await.expect("recv drain").expect("drain ok");
    assert_eq!(drained_ep, epochs[0]);

    let (atx2, arx2) = mpmc::one_async();
    ctrl
      .send(NodeShardCtrlCmd::Acquire {
        shard_id: 0,
        reply: atx2,
      })
      .await
      .expect("send acq2");
    let ep2 = arx2.recv().await.expect("recv acq2").expect("acq2 ok");
    assert!(ep2 > epochs[0]);

    stop.trigger();
    for h in hs {
      let _ = h.await;
    }
  });
  let _ = fs::remove_dir_all(&dir);
}

#[test]
fn rv39_02_ctrl_router_nonblocking_and_4096_takeover_bounded() {
  let dir = unique_dir("rv39_02");
  let peer_base = free_peer_block();
  let mut cfg = base_cfg(&dir);
  cfg.engine.node_id = Some(1);
  cfg.engine.worker_core_cnt = 2;
  cfg.node.enabled_role_li = vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Consensus];
  cfg.node.peer_listen = Some(peer_base);
  cfg.node.shard_count = Some(8);
  cfg.node.init_shard_li = Some(vec![0, 1]);
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[]).expect("roles");

  let mesh = KvNodeMesh::new(2, 8);
  let (done_tx, done_rx) = mpmc::one_async::<()>();
  run_each_unpinned_with(
    2,
    |_, _, b| b,
    move |ctx| {
      let cfg = cfg.clone();
      let mesh = mesh.clone();
      let d_tx = (ctx.core_idx == 0).then(|| done_tx.clone());
      let d_rx = (ctx.core_idx == 1).then(|| done_rx.clone());
      async move {
        let stop = Shutdown::new();
        let (obj_opt, mut hs) = boot_node_obj(&cfg, roles, ctx.core_idx, &stop)
          .await
          .expect("obj");
        if let Some(wh) = boot_node_witness_with_relay(
          &cfg,
          roles,
          1,
          ctx.core_idx,
          Some(mesh.witness().clone()),
          &stop,
        )
        .await
        .expect("witness")
        {
          hs.push(wh);
        }
        let (kv_opt, khs) = boot_node_kv_with_mesh(
          &cfg,
          roles,
          NodeKvBootOpts {
            node_id: 1,
            core_idx: ctx.core_idx,
            obj: obj_opt,
            mesh: Some(mesh.clone()),
          },
          &stop,
        )
        .await
        .expect("kv");
        hs.extend(khs);
        let _kv = kv_opt.expect("kv");

        if ctx.core_idx == 0 {
          let ctrl = mesh.shard_ctrl_tx();
          // Flood core-0 control channel (> capacity 16) while verifying core-1 completes without HOL blocking.
          let mut c0_futs = Vec::new();
          for _ in 0..24 {
            let tx = ctrl.clone();
            c0_futs.push(spawn_local(async move {
              let (rtx, rrx) = mpmc::one_async();
              tx.send(NodeShardCtrlCmd::Acquire {
                shard_id: 0,
                reply: rtx,
              })
              .await
              .expect("send s0");
              rrx.recv().await
            }));
          }

          let t0 = Instant::now();
          let (dtx1, drx1) = mpmc::one_async();
          ctrl
            .send(NodeShardCtrlCmd::Drain {
              shard_id: 1,
              expected_owner: Some(1),
              expected_epoch: None,
              reply: dtx1,
            })
            .await
            .expect("send s1 drain");
          let d1_ep = drx1
            .recv()
            .await
            .expect("recv s1 drain")
            .expect("drain s1 ok");
          assert!(d1_ep >= 1);
          let (atx1, arx1) = mpmc::one_async();
          ctrl
            .send(NodeShardCtrlCmd::Acquire {
              shard_id: 1,
              reply: atx1,
            })
            .await
            .expect("send s1 acq");
          let a1_ep = arx1.recv().await.expect("recv s1 acq").expect("acq s1 ok");
          assert!(a1_ep > d1_ep);
          assert!(
            t0.elapsed() < Duration::from_secs(2),
            "core 1 ctrl stalled behind core 0 flood: {:?}",
            t0.elapsed()
          );

          for f in c0_futs {
            let _ = f.await;
          }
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

  // Trigger orphan takeover across 4096 shards when peer node goes down, ensuring bounded O(1) workers.
  let (d1, d2) = (unique_dir("rv39_4k_1"), unique_dir("rv39_4k_2"));
  let (p1, p2) = (free_peer_block(), free_peer_block());
  let w1 = peer_offset(p1, 2);
  let mut c1 = base_cfg(&d1);
  c1.engine.node_id = Some(1);
  c1.node.enabled_role_li = vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Consensus];
  c1.node.peer_listen = Some(p1);
  c1.node.consensus_peer_li = vec![(1, w1)];
  c1.node.shard_count = Some(4096);
  c1.node.init_shard_li = Some(Vec::new());
  let r1 = validate_node_roles(&c1, CompiledRoleMask::current(), &[]).expect("r1");

  let mut c2 = base_cfg(&d2);
  c2.engine.node_id = Some(2);
  c2.node.enabled_role_li = vec![NodeRole::Obj, NodeRole::Kv];
  c2.node.peer_listen = Some(p2);
  c2.node.consensus_peer_li = vec![(1, w1)];
  c2.node.shard_count = Some(4096);
  c2.node.init_shard_li = Some(Vec::new());
  let r2 = validate_node_roles(&c2, CompiledRoleMask::current(), &[]).expect("r2");

  hio::Runtime::new().expect("rt4k").block_on(async {
    let m1 = KvNodeMesh::new(1, 4096);
    let s1 = Shutdown::new();
    let (o1, mut h1) = boot_node_obj(&c1, r1, 0, &s1).await.expect("o1");
    if let Some(wh) = boot_node_witness_with_relay(&c1, r1, 1, 0, Some(m1.witness().clone()), &s1)
      .await
      .expect("w1")
    {
      h1.push(wh);
    }
    let (_kv1, kh1) = boot_node_kv_with_mesh(
      &c1,
      r1,
      NodeKvBootOpts {
        node_id: 1,
        core_idx: 0,
        obj: o1,
        mesh: Some(m1.clone()),
      },
      &s1,
    )
    .await
    .expect("kv1");
    h1.extend(kh1);

    let m2 = KvNodeMesh::new(1, 4096);
    let s2 = Shutdown::new();
    let (o2, mut h2) = boot_node_obj(&c2, r2, 0, &s2).await.expect("o2");
    let (_kv2, kh2) = boot_node_kv_with_mesh(
      &c2,
      r2,
      NodeKvBootOpts {
        node_id: 2,
        core_idx: 0,
        obj: o2,
        mesh: Some(m2.clone()),
      },
      &s2,
    )
    .await
    .expect("kv2");
    h2.extend(kh2);

    // Stop node 2 cleanly and mark it down on witness topo so node 1 triggers 4096-shard scan.
    s2.trigger();
    for h in h2 {
      let _ = h.await;
    }
    let _ = m1.topo().mark_down_member(NodeId::new(2), 1).await;
    sleep(Duration::from_millis(120)).await;

    let t_stop = Instant::now();
    s1.trigger();
    for h in h1 {
      let _ = h.await;
    }
    assert!(
      t_stop.elapsed() < Duration::from_secs(3),
      "4096-shard bounded takeover workers did not drain promptly: {:?}",
      t_stop.elapsed()
    );
  });

  let _ = fs::remove_dir_all(&dir);
  let _ = fs::remove_dir_all(&d1);
  let _ = fs::remove_dir_all(&d2);
}

#[test]
fn rv39_03_dual_core_dispatch_not_held_does_not_wipe_sibling_owner() {
  let dir = unique_dir("rv39_03");
  let peer_base = free_peer_block();
  let mut cfg = base_cfg(&dir);
  cfg.engine.node_id = Some(1);
  cfg.engine.worker_core_cnt = 2;
  cfg.node.enabled_role_li = vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Consensus];
  cfg.node.peer_listen = Some(peer_base);
  cfg.node.shard_count = Some(4);
  cfg.node.init_shard_li = Some(vec![0, 1]);
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[]).expect("roles");

  let mesh = KvNodeMesh::new(2, 4);
  let (done_tx, done_rx) = mpmc::one_async::<()>();
  run_each_unpinned_with(
    2,
    |_, _, b| b,
    move |ctx| {
      let cfg = cfg.clone();
      let mesh = mesh.clone();
      let d_tx = (ctx.core_idx == 0).then(|| done_tx.clone());
      let d_rx = (ctx.core_idx == 1).then(|| done_rx.clone());
      async move {
        let stop = Shutdown::new();
        let (obj_opt, mut hs) = boot_node_obj(&cfg, roles, ctx.core_idx, &stop)
          .await
          .expect("obj");
        if let Some(wh) = boot_node_witness_with_relay(
          &cfg,
          roles,
          1,
          ctx.core_idx,
          Some(mesh.witness().clone()),
          &stop,
        )
        .await
        .expect("witness")
        {
          hs.push(wh);
        }
        let (kv_opt, khs) = boot_node_kv_with_mesh(
          &cfg,
          roles,
          NodeKvBootOpts {
            node_id: 1,
            core_idx: ctx.core_idx,
            obj: obj_opt,
            mesh: Some(mesh.clone()),
          },
          &stop,
        )
        .await
        .expect("kv");
        hs.extend(khs);
        let kv = kv_opt.expect("kv");

        if ctx.core_idx == 0 {
          let s0_key = (0..256_u32)
            .map(|i| format!("rv39-s0-{i}").into_bytes())
            .find(|k| kv.shard_fence(k).is_ok_and(|f| f.shard.0 == 0))
            .expect("s0 key");
          let s1_key = (0..256_u32)
            .map(|i| format!("rv39-s1-{i}").into_bytes())
            .find(|k| kv.shard_fence(k).is_ok_and(|f| f.shard.0 == 1))
            .expect("s1 key");

          // Local fast path on core 0 (shard 0) + cross-core forward on core 0 -> core 1 (shard 1).
          let f0 = [kv.shard_fence(&s0_key).expect("f0")];
          kv.write_batch(
            &f0,
            &[WriteItem {
              key: s0_key.clone(),
              op: WriteOp::Put(b"local_ok".to_vec()),
              cond: WriteCond::None,
            }],
            None,
          )
          .await
          .expect("put s0");
          assert_eq!(
            kv.get(&s0_key, None, None).await.expect("get s0"),
            Some(b"local_ok".to_vec())
          );

          let f1 = [kv.shard_fence(&s1_key).expect("f1")];
          kv.write_batch(
            &f1,
            &[WriteItem {
              key: s1_key.clone(),
              op: WriteOp::Put(b"remote_ok".to_vec()),
              cond: WriteCond::None,
            }],
            None,
          )
          .await
          .expect("put s1");
          assert_eq!(mesh.lookup_shard_owner(1).await, Some(1));

          // Drain shard 1 on core 1 -> stale forward gets NotHeld (clears only core 0 cache) without wiping new owner on re-acquire.
          let (dtx, drx) = mpmc::one_async();
          mesh
            .shard_ctrl_tx()
            .send(NodeShardCtrlCmd::Drain {
              shard_id: 1,
              expected_owner: Some(1),
              expected_epoch: None,
              reply: dtx,
            })
            .await
            .expect("send drain1");
          let _ = drx.recv().await.expect("recv drain1").expect("drain1 ok");
          assert!(matches!(
            kv.get(&s1_key, None, None).await,
            Err(KvErr::StaleEpoch { .. })
          ));

          let (atx, arx) = mpmc::one_async();
          mesh
            .shard_ctrl_tx()
            .send(NodeShardCtrlCmd::Acquire {
              shard_id: 1,
              reply: atx,
            })
            .await
            .expect("send acq1");
          let _ = arx.recv().await.expect("recv acq1").expect("acq1 ok");
          assert_eq!(mesh.lookup_shard_owner(1).await, Some(1));
          assert_eq!(
            kv.get(&s1_key, None, None)
              .await
              .expect("get s1 after re-acquire"),
            Some(b"remote_ok".to_vec())
          );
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

  let _ = fs::remove_dir_all(&dir);
}
