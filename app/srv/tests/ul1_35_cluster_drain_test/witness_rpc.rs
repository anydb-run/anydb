//! Real QUIC/Raft Witness RPC integration tests for `UL1_35` cluster drain barriers.

use core::{cell::Cell, error::Error, mem::take, time::Duration};
use std::{
  env, fs,
  net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener, UdpSocket},
  path::{Path, PathBuf},
  process,
  rc::Rc,
  time::{Instant, SystemTime, UNIX_EPOCH},
};

use anydb_cluster_topo::{single_endpoint_set, to_wire_endpoint_li, to_wire_locality};
use anydb_net::Shutdown;
use anydb_runtime_meta::{AnyDbConfig, SharedEngineCfg};
use anydb_spi_cluster::NodeRoleMask;
use anydb_spi_type::{EngineId, Locality, NetClass, PlaneMask};
use anydb_srv::{
  config::{DaemonCfg, FileCfg, build_cfg, configure_cmd},
  role::{CompiledRoleMask, NodeRole, NodeRoleCfg, ResolvedRoles, validate_node_roles},
  server::{
    node_topo::{
      ClusterDrainBarrierReq, M_TOPO_ALLOC_INC, SVC_TOPO, WireAllocIncReq, WireAllocIncResp,
      begin_cluster_drain_to_seeds,
      drain_batch::{WireDrainBatchMemberId, WireDrainBatchPhase},
      wait_cluster_drain_barrier,
    },
    node_witness::{
      WitnessBootOpts, WitnessRelayMesh, boot_node_witness_with_relay_and_cluster_identity,
    },
  },
};
use clap_args::clap::Command;
use hio::{Runtime, current_net_core, spawn_local, time::sleep};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint};
use hio_rpc::{CallOpts, RpcClient};

type TestResult = Result<(), Box<dyn Error>>;

thread_local! {
  static UL1_35_SEQ: Cell<u64> = const { Cell::new(0) };
}

fn unique_dir(tag: &str) -> Result<PathBuf, Box<dyn Error>> {
  let seq = UL1_35_SEQ.with(|c| {
    let n = c.get() + 1;
    c.set(n);
    n
  });
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!(
    "anydb-ul1-35-{tag}-{}-{nonce}-{seq}",
    process::id()
  ));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir)?;
  Ok(dir)
}

fn free_tcp_addr() -> Result<SocketAddr, Box<dyn Error>> {
  let l = TcpListener::bind("127.0.0.1:0")?;
  Ok(l.local_addr()?)
}

fn free_peer_block() -> Result<SocketAddr, Box<dyn Error>> {
  for _ in 0..48 {
    if let Ok(u0) = UdpSocket::bind("127.0.0.1:0")
      && let Ok(addr) = u0.local_addr()
    {
      let base = addr.port();
      if base < 65000
        && let Ok(u1) = UdpSocket::bind(("127.0.0.1", base + 1))
        && let Ok(u2) = UdpSocket::bind(("127.0.0.1", base + 2))
      {
        drop((u0, u1, u2));
        return Ok(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), base));
      }
    }
  }
  Err("failed to allocate 3 consecutive UDP ports".into())
}

fn peer_offset(base: SocketAddr, off: u16) -> SocketAddr {
  SocketAddr::new(base.ip(), base.port() + off)
}

fn witness_cfg(
  dir: &Path,
  peer_base: SocketAddr,
) -> Result<(DaemonCfg, ResolvedRoles), Box<dyn Error>> {
  let matches = configure_cmd(Command::new("anydbd")).try_get_matches_from(["anydbd"])?;
  let mut cfg = build_cfg(&matches, FileCfg::default())?;
  cfg.conf_dir = dir.to_path_buf();
  cfg.admin_listen = free_tcp_addr()?;
  let prev_engine = take(&mut cfg.engine);
  cfg.engine = AnyDbConfig {
    shared: SharedEngineCfg {
      data_dir: Some(dir.to_path_buf()),
      node_id: Some(1),
      worker_core_cnt: 1,
      ..prev_engine.shared
    },
    default_org_timeout: prev_engine.default_org_timeout,
    autoid: prev_engine.autoid,
    tls_mode: prev_engine.tls_mode,
  };
  cfg.node = NodeRoleCfg {
    enabled_role_li: vec![NodeRole::Consensus],
    peer_listen: Some(peer_base),
    shard_count: Some(8),
    cluster_id: Some(1),
    dns_enabled: Some(false),
    mail_enabled: Some(false),
    ..cfg.node
  };
  if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = false;
  }
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[])?;
  Ok((cfg, roles))
}

fn now_epoch_ms() -> u64 {
  SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .ok()
    .and_then(|d| u64::try_from(d.as_millis()).ok())
    .map_or(1, |ms| ms.max(1))
}

#[test]
fn witness_svc_topo_cluster_drain_barrier_gates_release_and_propagates_failure() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let dir = unique_dir("rpc")?;
    let w_base = free_peer_block()?;
    let w_addr = peer_offset(w_base, 2);
    let seed_li = [w_addr];
    let (cfg, roles) = witness_cfg(&dir, w_base)?;
    let stop = Shutdown::new();
    let relay = WitnessRelayMesh::new(1);
    let handle = boot_node_witness_with_relay_and_cluster_identity(
      &cfg,
      roles,
      WitnessBootOpts {
        node_id: 1,
        core_idx: 0,
        relay: Some(relay),
        cluster_identity: None,
      },
      &stop,
    )
    .await?
    .ok_or("witness handle")?;

    // Wait briefly until single-node witness elects itself leader, then register members 1..=3.
    sleep(Duration::from_millis(300)).await;
    let reg_ep = PlainEndpoint::bind(
      current_net_core(),
      SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
      PlainCfg::new(DcidRoute::new(0, 0)),
    )?;
    let reg_conn = reg_ep.connect(w_addr).await?;
    let reg_cli = RpcClient::new(reg_conn.clone());
    for node_id in 1_u64..=3 {
      let port = 19_600 + u16::try_from(node_id)?;
      let ep_set = single_endpoint_set(
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port),
        NetClass::Private,
        PlaneMask::ALL,
      )?;
      let resp: WireAllocIncResp = reg_cli
        .unary_with_opts(
          SVC_TOPO,
          M_TOPO_ALLOC_INC,
          &WireAllocIncReq {
            id: node_id,
            locality: to_wire_locality(Locality::default()),
            endpoint_li: to_wire_endpoint_li(&ep_set),
            roles: NodeRoleMask::DATA.raw(),
            ready_roles: NodeRoleMask::EMPTY.raw(),
            active: false,
            now_ms: 1,
          },
          CallOpts::default().with_timeout(Duration::from_secs(5)),
        )
        .await?;
      if !resp.ok || resp.incarnation != 1 {
        return Err(format!("alloc_inc for node {node_id} failed: {}", resp.err).into());
      }
    }
    reg_conn.close().await;

    // 1. Single-node rolling shutdown (no active batch) does not block.
    let t0 = Instant::now();
    wait_cluster_drain_barrier(
      ClusterDrainBarrierReq {
        seed_addr_li: &seed_li,
        core_idx: 0,
        node_id: 1,
        incarnation: 1,
        flushed_ok: true,
        flush_err: "",
      },
      &stop,
    )
    .await?;
    assert!(t0.elapsed() < Duration::from_secs(2));

    // 2. Coordinated batch blocks early nodes and lingers briefly on consensus voter release.
    let deadline_ms = now_epoch_ms().saturating_add(10_000);
    let started = begin_cluster_drain_to_seeds(
      &seed_li,
      0,
      101,
      vec![
        WireDrainBatchMemberId {
          node_id: 1,
          incarnation: 1,
        },
        WireDrainBatchMemberId {
          node_id: 2,
          incarnation: 1,
        },
        WireDrainBatchMemberId {
          node_id: 3,
          incarnation: 1,
        },
      ],
      deadline_ms,
      &stop,
    )
    .await?;
    assert_eq!(started.phase, WireDrainBatchPhase::Pending);

    let n1_done = Rc::new(Cell::new(false));
    let n3_done = Rc::new(Cell::new(false));
    let (n1_flag, n3_flag) = (Rc::clone(&n1_done), Rc::clone(&n3_done));
    let (s1, s3) = (stop.clone(), stop.clone());
    let h1 = spawn_local(async move {
      let res = wait_cluster_drain_barrier(
        ClusterDrainBarrierReq {
          seed_addr_li: &seed_li,
          core_idx: 0,
          node_id: 1,
          incarnation: 1,
          flushed_ok: true,
          flush_err: "",
        },
        &s1,
      )
      .await;
      n1_flag.set(true);
      res
    });
    let h3 = spawn_local(async move {
      let res = wait_cluster_drain_barrier(
        ClusterDrainBarrierReq {
          seed_addr_li: &seed_li,
          core_idx: 0,
          node_id: 3,
          incarnation: 1,
          flushed_ok: true,
          flush_err: "",
        },
        &s3,
      )
      .await;
      n3_flag.set(true);
      res
    });

    sleep(Duration::from_millis(180)).await;
    assert!(
      !n1_done.get() && !n3_done.get(),
      "peers must stay blocked while node 2 has not persisted usage"
    );

    wait_cluster_drain_barrier(
      ClusterDrainBarrierReq {
        seed_addr_li: &seed_li,
        core_idx: 0,
        node_id: 2,
        incarnation: 1,
        flushed_ok: true,
        flush_err: "",
      },
      &stop,
    )
    .await?;

    h1.await
      .map_err(|err| format!("node 1 task join failed: {err}"))??;
    h3.await
      .map_err(|err| format!("node 3 task join failed: {err}"))??;

    // 3. Member flush failure immediately fails waiting peers and preserves root cause.
    let dl2 = now_epoch_ms().saturating_add(10_000);
    begin_cluster_drain_to_seeds(
      &seed_li,
      0,
      102,
      vec![
        WireDrainBatchMemberId {
          node_id: 1,
          incarnation: 1,
        },
        WireDrainBatchMemberId {
          node_id: 2,
          incarnation: 1,
        },
      ],
      dl2,
      &stop,
    )
    .await?;
    let s1_err = stop.clone();
    let err_waiter = spawn_local(async move {
      wait_cluster_drain_barrier(
        ClusterDrainBarrierReq {
          seed_addr_li: &seed_li,
          core_idx: 0,
          node_id: 1,
          incarnation: 1,
          flushed_ok: true,
          flush_err: "",
        },
        &s1_err,
      )
      .await
    });
    sleep(Duration::from_millis(80)).await;
    let Err(n2_err) = wait_cluster_drain_barrier(
      ClusterDrainBarrierReq {
        seed_addr_li: &seed_li,
        core_idx: 0,
        node_id: 2,
        incarnation: 1,
        flushed_ok: false,
        flush_err: "disk full during usage flush",
      },
      &stop,
    )
    .await
    else {
      return Err("node 2 failure must fail batch".into());
    };
    assert!(n2_err.to_string().contains("disk full during usage flush"));
    let Err(n1_err) = err_waiter
      .await
      .map_err(|err| format!("node 1 task join failed: {err}"))?
    else {
      return Err("node 1 must observe failure".into());
    };
    assert!(n1_err.to_string().contains("disk full during usage flush"));

    stop.trigger();
    let _ = handle.await;
    let _ = fs::remove_dir_all(&dir);
    Ok(())
  }))
}

#[test]
fn local_flush_failure_surfaces_on_stop_and_unreachable_probe() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let flush_err = "local collector flush failed";
    let unreachable = {
      let sock = UdpSocket::bind("127.0.0.1:0")?;
      sock.local_addr()?
    };
    let seed_li = [unreachable];

    // 1. Stop triggered while the initial probe is in flight surfaces the local flush failure.
    let stop = Shutdown::new();
    let stopper = stop.clone();
    spawn_local(async move {
      sleep(Duration::from_millis(50)).await;
      stopper.trigger();
    });
    let Err(stopped_err) = wait_cluster_drain_barrier(
      ClusterDrainBarrierReq {
        seed_addr_li: &seed_li,
        core_idx: 0,
        node_id: 7,
        incarnation: 1,
        flushed_ok: false,
        flush_err,
      },
      &stop,
    )
    .await
    else {
      return Err("stopped probe must not mask local flush failure".into());
    };
    assert!(
      stopped_err.to_string().contains(flush_err),
      "unexpected stopped probe error: {stopped_err}"
    );

    // 2. Probe timeout against an unreachable witness port surfaces the same failure.
    let stop_timeout = Shutdown::new();
    let Err(probe_err) = wait_cluster_drain_barrier(
      ClusterDrainBarrierReq {
        seed_addr_li: &seed_li,
        core_idx: 0,
        node_id: 7,
        incarnation: 1,
        flushed_ok: false,
        flush_err,
      },
      &stop_timeout,
    )
    .await
    else {
      return Err("probe timeout must not mask local flush failure".into());
    };
    assert!(
      probe_err.to_string().contains(flush_err),
      "unexpected probe timeout error: {probe_err}"
    );

    // 3. An unreachable witness must not falsely report a clean rolling stop.
    let stop_clean = Shutdown::new();
    let Err(probe_clean_err) = wait_cluster_drain_barrier(
      ClusterDrainBarrierReq {
        seed_addr_li: &seed_li,
        core_idx: 0,
        node_id: 7,
        incarnation: 1,
        flushed_ok: true,
        flush_err: "",
      },
      &stop_clean,
    )
    .await
    else {
      return Err("unreachable probe must preserve failure even after local flush".into());
    };
    assert!(
      probe_clean_err.to_string().contains("probe"),
      "unexpected clean probe error: {probe_clean_err}"
    );
    Ok(())
  }))
}

#[test]
fn probe_reaches_live_witness_behind_unreachable_seed() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let dir = unique_dir("rpc_multi")?;
    let w_base = free_peer_block()?;
    let w_addr = peer_offset(w_base, 2);
    let unreachable = {
      let sock = UdpSocket::bind("127.0.0.1:0")?;
      sock.local_addr()?
    };
    let (cfg, roles) = witness_cfg(&dir, w_base)?;
    let stop = Shutdown::new();
    let relay = WitnessRelayMesh::new(1);
    let handle = boot_node_witness_with_relay_and_cluster_identity(
      &cfg,
      roles,
      WitnessBootOpts {
        node_id: 1,
        core_idx: 0,
        relay: Some(relay),
        cluster_identity: None,
      },
      &stop,
    )
    .await?
    .ok_or("witness handle")?;
    sleep(Duration::from_millis(300)).await;

    // A stopping or unreachable leading seed must not hide a live witness in the same probe.
    let seed_li = [unreachable, w_addr];
    let t0 = Instant::now();
    wait_cluster_drain_barrier(
      ClusterDrainBarrierReq {
        seed_addr_li: &seed_li,
        core_idx: 0,
        node_id: 1,
        incarnation: 1,
        flushed_ok: true,
        flush_err: "",
      },
      &stop,
    )
    .await?;
    assert!(
      t0.elapsed() < Duration::from_secs(3),
      "live witness behind an unreachable seed must answer within one probe attempt"
    );

    stop.trigger();
    let _ = handle.await;
    let _ = fs::remove_dir_all(&dir);
    Ok(())
  }))
}
