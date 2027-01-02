//! Regression tests for RV39_03 (dispatch zero-clone fast path & stale cache) and RV39_02 (bounded takeover & nonblocking ctrl router).
#![cfg(all(feature = "role-obj", feature = "role-kv", feature = "role-consensus"))]
#![recursion_limit = "256"]

use core::{cell::Cell, error::Error, time::Duration};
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
    node_witness::{WitnessBootOpts, boot_node_witness_with_relay_and_cluster_identity},
  },
};
use clap_args::clap::Command;
use hio::{Runtime, current_net_core, rt::run_each_unpinned_with, spawn_local, time::sleep};
use hio_chan::mpmc;
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint};
use hio_rpc::{CallOpts, RpcClient};

type TestResult = Result<(), Box<dyn Error>>;

thread_local! {
  static RV39_02_03_SEQ: Cell<u64> = const { Cell::new(0) };
}

fn unique_dir(tag: &str) -> PathBuf {
  let seq = RV39_02_03_SEQ.with(|c| {
    let n = c.get() + 1;
    c.set(n);
    n
  });
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  env::temp_dir().join(format!(
    "anydb-rv39-02-03-{tag}-{}-{nonce}-{seq}",
    process::id()
  ))
}

struct CleanDir(PathBuf);

impl Drop for CleanDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

fn free_tcp_addr() -> Result<SocketAddr, Box<dyn Error>> {
  let l = TcpListener::bind("127.0.0.1:0")?;
  Ok(l.local_addr()?)
}

fn free_peer_block() -> Result<SocketAddr, Box<dyn Error>> {
  for _ in 0..64 {
    if let Ok(u0) = UdpSocket::bind("127.0.0.1:0") {
      let base = u0.local_addr()?.port();
      if base < 65000
        && UdpSocket::bind(("127.0.0.1", base + 1)).is_ok()
        && UdpSocket::bind(("127.0.0.1", base + 2)).is_ok()
      {
        return Ok(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), base));
      }
    }
  }
  Err("failed to allocate 3 consecutive UDP ports".into())
}

fn peer_offset(base: SocketAddr, off: u16) -> SocketAddr {
  SocketAddr::new(base.ip(), base.port() + off)
}

fn base_cfg(dir: &Path) -> Result<DaemonCfg, Box<dyn Error>> {
  let matches = config::configure_cmd(Command::new("anydbd")).try_get_matches_from(["anydbd"])?;
  let mut cfg = config::build_cfg(&matches, FileCfg::default())?;
  cfg.conf_dir = dir.to_path_buf();
  cfg.engine.shared.data_dir = Some(dir.to_path_buf());
  cfg.engine.shared.worker_core_cnt = 1;
  cfg.admin_listen = free_tcp_addr()?;
  cfg.node.dns_enabled = Some(false);
  cfg.node.mail_enabled = Some(false);
  if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = false;
  }
  Ok(cfg)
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
fn rv39_03_local_fast_path_bypasses_mesh_and_stale_forward_preserves_sibling_owner() -> TestResult {
  let dir = CleanDir(unique_dir("rv39-03"));
  let peer_base = free_peer_block()?;
  let mut cfg = base_cfg(&dir.0)?;
  cfg.engine.shared.node_id = Some(1);
  cfg.engine.shared.worker_core_cnt = 2;
  cfg.node.enabled_role_li = vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Consensus];
  cfg.node.cluster_id = Some(1);
  cfg.node.peer_listen = Some(peer_base);
  cfg.node.shard_count = Some(4);
  cfg.node.init_shard_li = Some(vec![0, 1]);
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[])?;

  let mesh = KvNodeMesh::new(2, 4);
  if let Some(dir) = cfg.engine.shared.data_dir.as_deref() {
    let _ = mesh.plan_cache_budget_for_dir(dir);
  }
  let (done_tx, done_rx) = mpmc::one_async::<()>();
  let outcomes = run_each_unpinned_with(
    2,
    |_, _, b| b,
    move |ctx| {
      let cfg = cfg.clone();
      let mesh = mesh.clone();
      let d_tx = (ctx.core_idx == 0).then(|| done_tx.clone());
      let d_rx = (ctx.core_idx == 1).then(|| done_rx.clone());
      async move {
        let res: TestResult = async move {
          let stop = Shutdown::new();
          let (obj_opt, mut hs) = boot_node_obj(&cfg, roles, ctx.core_idx, &stop).await?;
          if let Some(wh) = boot_node_witness_with_relay_and_cluster_identity(
            &cfg,
            roles,
            WitnessBootOpts {
              node_id: 1,
              core_idx: ctx.core_idx,
              relay: Some(mesh.witness().clone()),
              cluster_identity: None,
            },
            &stop,
          )
          .await?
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
          .await?;
          hs.extend(khs);
          let kv = kv_opt.ok_or("missing kv backend")?;

          if ctx.core_idx == 0 {
            let s0_key = (0..256_u32)
              .map(|i| format!("rv39-03-s0-{i}").into_bytes())
              .find(|k| kv.shard_fence(k).is_ok_and(|f| f.shard.0 == 0))
              .ok_or("missing shard 0 key")?;
            let s1_key = (0..256_u32)
              .map(|i| format!("rv39-03-s1-{i}").into_bytes())
              .find(|k| kv.shard_fence(k).is_ok_and(|f| f.shard.0 == 1))
              .ok_or("missing shard 1 key")?;

            // Local fast path executes without cross-core mesh lookup.
            let lookups_before = mesh.mesh_lookup_cnt().await;
            let f0 = [kv.shard_fence(&s0_key)?];
            kv.write_batch(
              &f0,
              &[WriteItem {
                key: s0_key.clone(),
                op: WriteOp::Put(b"fast-v1".to_vec()),
                cond: WriteCond::None,
              }],
              None,
            )
            .await?;
            assert_eq!(
              kv.get(&s0_key, None, None).await?,
              Some(b"fast-v1".to_vec())
            );
            assert_eq!(mesh.mesh_lookup_cnt().await, lookups_before);

            // Populate sibling core 1 cache entry, then drain + re-acquire shard 1 on core 1.
            let f1 = [kv.shard_fence(&s1_key)?];
            kv.write_batch(
              &f1,
              &[WriteItem {
                key: s1_key.clone(),
                op: WriteOp::Put(b"remote-v1".to_vec()),
                cond: WriteCond::None,
              }],
              None,
            )
            .await?;
            assert_eq!(mesh.lookup_shard_owner(1).await, Some(1));

            let (dtx, drx) = mpmc::one_async();
            mesh
              .shard_ctrl_tx()
              .send(NodeShardCtrlCmd::Drain {
                shard_id: 1,
                expected_owner: 1,
                expected_epoch: f1[0].epoch.0,
                reply: dtx,
              })
              .await?;
            let _ = drx.recv().await??;

            // Stale forward hits NotHeld and clears only core 0's local remote_core_cache.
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
              .await?;
            let _ = arx.recv().await??;
            assert_eq!(mesh.lookup_shard_owner(1).await, Some(1));
            assert_eq!(
              kv.get(&s1_key, None, None).await?,
              Some(b"remote-v1".to_vec())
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
          Ok(())
        }
        .await;
        res.map_err(|err| err.to_string())
      }
    },
  )
  .map_err(|err| format!("dual-core runtime error: {err:?}"))?;
  for res in outcomes {
    res?;
  }

  Ok(())
}

#[test]
fn rv39_02_ctrl_router_avoids_hol_blocking_and_takeover_stays_bounded() -> TestResult {
  let dir = CleanDir(unique_dir("rv39-02-ctrl"));
  let peer_base = free_peer_block()?;
  let mut cfg = base_cfg(&dir.0)?;
  cfg.engine.shared.node_id = Some(1);
  cfg.engine.shared.worker_core_cnt = 2;
  cfg.node.enabled_role_li = vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Consensus];
  cfg.node.cluster_id = Some(1);
  cfg.node.peer_listen = Some(peer_base);
  cfg.node.shard_count = Some(8);
  cfg.node.init_shard_li = Some(vec![0, 1]);
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[])?;
  let witness_addr = peer_offset(peer_base, 2);

  let mesh = KvNodeMesh::new(2, 8);
  if let Some(dir) = cfg.engine.shared.data_dir.as_deref() {
    let _ = mesh.plan_cache_budget_for_dir(dir);
  }
  let (done_tx, done_rx) = mpmc::one_async::<()>();
  let outcomes = run_each_unpinned_with(
    2,
    |_, _, b| b,
    move |ctx| {
      let cfg = cfg.clone();
      let mesh = mesh.clone();
      let d_tx = (ctx.core_idx == 0).then(|| done_tx.clone());
      let d_rx = (ctx.core_idx == 1).then(|| done_rx.clone());
      async move {
        let res: TestResult = async move {
          let stop = Shutdown::new();
          let (obj_opt, mut hs) = boot_node_obj(&cfg, roles, ctx.core_idx, &stop).await?;
          if let Some(wh) = boot_node_witness_with_relay_and_cluster_identity(
            &cfg,
            roles,
            WitnessBootOpts {
              node_id: 1,
              core_idx: ctx.core_idx,
              relay: Some(mesh.witness().clone()),
              cluster_identity: None,
            },
            &stop,
          )
          .await?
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
          .await?;
          hs.extend(khs);
          let _kv = kv_opt.ok_or("missing kv backend")?;

          if ctx.core_idx == 0 {
            let ctrl = mesh.shard_ctrl_tx();
            let ep = PlainEndpoint::bind(
              current_net_core(),
              SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
              PlainCfg::new(DcidRoute::new(0, 23)),
            )
            .expect("ep");
            let rpc = RpcClient::new(ep.connect(witness_addr).await.expect("conn witness"));
            let mut s1_ep = 0;
            for _ in 0..100 {
              s1_ep = view_lease(&rpc, 1).await.map_or(0, |v| v.epoch);
              if s1_ep > 0 {
                break;
              }
              sleep(Duration::from_millis(50)).await;
            }
            assert!(s1_ep > 0, "shard 1 must hold a witness lease");
            let mut flood = Vec::new();
            for _ in 0..24 {
              let tx = ctrl.clone();
              flood.push(spawn_local(async move {
                let (rtx, rrx) = mpmc::one_async();
                let _ = tx
                  .send(NodeShardCtrlCmd::Acquire {
                    shard_id: 0,
                    reply: rtx,
                  })
                  .await;
                let _ = rrx.recv().await;
              }));
            }

            let started = Instant::now();
            for (owner, epoch) in [(0, s1_ep), (1, 0), (2, s1_ep), (1, s1_ep + 1)] {
              let (btx, brx) = mpmc::one_async();
              ctrl
                .send(NodeShardCtrlCmd::Drain {
                  shard_id: 1,
                  expected_owner: owner,
                  expected_epoch: epoch,
                  reply: btx,
                })
                .await?;
              let bad = brx.recv().await?;
              assert!(bad.is_err(), "shard 1 drain ({owner}, {epoch}) must fail");
            }
            assert!(
              view_lease(&rpc, 1)
                .await
                .is_some_and(|v| v.owner == Some(1) && v.epoch == s1_ep),
              "rejected drains must not revoke shard 1"
            );
            let (dtx1, drx1) = mpmc::one_async();
            ctrl
              .send(NodeShardCtrlCmd::Drain {
                shard_id: 1,
                expected_owner: 1,
                expected_epoch: s1_ep,
                reply: dtx1,
              })
              .await?;
            let ep1 = drx1.recv().await??;
            assert_eq!(ep1, s1_ep);
            let (atx1, arx1) = mpmc::one_async();
            ctrl
              .send(NodeShardCtrlCmd::Acquire {
                shard_id: 1,
                reply: atx1,
              })
              .await?;
            let ep2 = arx1.recv().await??;
            assert!(ep2 > ep1);
            assert!(
              started.elapsed() < Duration::from_secs(2),
              "core 1 ctrl request blocked behind core 0 flood: {:?}",
              started.elapsed()
            );

            for f in flood {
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
          Ok(())
        }
        .await;
        res.map_err(|err| err.to_string())
      }
    },
  )
  .map_err(|err| format!("ctrl router runtime error: {err:?}"))?;
  for res in outcomes {
    res?;
  }

  // 4096-shard down takeover must stay bounded to O(1) workers and drain promptly.
  let d1 = CleanDir(unique_dir("rv39-4k-n1"));
  let d2 = CleanDir(unique_dir("rv39-4k-n2"));
  let p1 = free_peer_block()?;
  let p2 = free_peer_block()?;
  let w1 = peer_offset(p1, 2);

  let mut c1 = base_cfg(&d1.0)?;
  c1.engine.shared.node_id = Some(1);
  c1.node.enabled_role_li = vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Consensus];
  c1.node.cluster_id = Some(1);
  c1.node.peer_listen = Some(p1);
  c1.node.consensus_peer_li = vec![(1, w1)];
  c1.node.shard_count = Some(4096);
  c1.node.init_shard_li = Some(Vec::new());
  let r1 = validate_node_roles(&c1, CompiledRoleMask::current(), &[])?;

  let mut c2 = base_cfg(&d2.0)?;
  c2.engine.shared.node_id = Some(2);
  c2.node.enabled_role_li = vec![NodeRole::Obj, NodeRole::Kv];
  c2.node.peer_listen = Some(p2);
  c2.node.consensus_peer_li = vec![(1, w1)];
  c2.node.shard_count = Some(4096);
  c2.node.init_shard_li = Some(Vec::new());
  let r2 = validate_node_roles(&c2, CompiledRoleMask::current(), &[])?;

  Runtime::new()?.block_on(Box::pin(async {
    let m1 = KvNodeMesh::new(1, 4096);
    if let Some(dir) = c1.engine.shared.data_dir.as_deref() {
      let _ = m1.plan_cache_budget_for_dir(dir);
    }
    let s1 = Shutdown::new();
    let (o1, mut h1) = boot_node_obj(&c1, r1, 0, &s1).await?;
    if let Some(wh) = boot_node_witness_with_relay_and_cluster_identity(
      &c1,
      r1,
      WitnessBootOpts {
        node_id: 1,
        core_idx: 0,
        relay: Some(m1.witness().clone()),
        cluster_identity: None,
      },
      &s1,
    )
    .await?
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
    .await?;
    h1.extend(kh1);

    let m2 = KvNodeMesh::new(1, 4096);
    if let Some(dir) = c2.engine.shared.data_dir.as_deref() {
      let _ = m2.plan_cache_budget_for_dir(dir);
    }
    let s2 = Shutdown::new();
    let (o2, mut h2) = boot_node_obj(&c2, r2, 0, &s2).await?;
    let (_kv2, kh2) = boot_node_kv_with_mesh(
      &c2,
      r2,
      NodeKvBootOpts {
        node_id: 2,
        core_idx: 0,
        obj: o2,
        mesh: Some(m2),
      },
      &s2,
    )
    .await?;
    h2.extend(kh2);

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
      "4096-shard takeover workers took too long to drain: {:?}",
      t_stop.elapsed()
    );
    Ok::<(), Box<dyn Error>>(())
  }))
}
