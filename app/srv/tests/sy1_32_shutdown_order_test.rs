//! Regression tests for SY1_32: ordered node shutdown (`RPC/mailbox/lease drain -> cache.close()`)
//! and fail-fast `HybridCache::try_with_cfg`.
#![cfg(all(feature = "role-obj", feature = "role-kv", feature = "role-consensus"))]

use core::{cell::Cell, error::Error, time::Duration};
use std::{
  env, fs,
  net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener, UdpSocket},
  path::{Path, PathBuf},
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::{HybridAdmit, HybridCache, TinyLfuAdmission, open_region_cache};
use anydb_kv_shard::lease_rpc::{
  LeaseRpcResp, LeaseViewReq, M_LEASE_VIEW, SVC_LEASE, WireLeaseView,
};
use anydb_net::Shutdown;
use anydb_spi_kv::{KvStore, WriteCond, WriteItem, WriteOp};
use anydb_spi_type::EngineId;
use anydb_srv::{
  config::{self, DaemonCfg, FileCfg},
  role::{CompiledRoleMask, NodeRole, validate_node_roles},
  server::{
    node::boot_node_obj,
    node_kv::{KvNodeMesh, NodeKvBootOpts, boot_node_kv_with_mesh, clamp_budget_for_dir},
    node_witness::boot_node_witness_with_relay,
  },
};
use clap_args::clap::Command;
use hio::{current_driver, current_net_core, spawn_local};
use hio_cache::{HybridCfg, RecoverMode, RegionCfg};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint};
use hio_rpc::{CallOpts, RpcClient};

type TestResult = Result<(), Box<dyn Error>>;

thread_local! {
  static SY1_32_SEQ: Cell<u64> = const { Cell::new(0) };
}

fn unique_dir(tag: &str) -> PathBuf {
  let seq = SY1_32_SEQ.with(|c| {
    let n = c.get() + 1;
    c.set(n);
    n
  });
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  env::temp_dir().join(format!(
    "anydb-sy1-32-{tag}-{}-{nonce}-{seq}",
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
  cfg.engine.data_dir = Some(dir.to_path_buf());
  cfg.engine.worker_core_cnt = 1;
  cfg.admin_listen = free_tcp_addr()?;
  cfg.node.dns_enabled = Some(false);
  cfg.node.mail_enabled = Some(false);
  if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = false;
  }
  Ok(cfg)
}

async fn view_lease(
  rpc: &RpcClient<hio::PlatDriver>,
  shard: u64,
) -> Result<Option<WireLeaseView>, Box<dyn Error>> {
  match rpc
    .unary_with_opts(
      SVC_LEASE,
      M_LEASE_VIEW,
      &LeaseViewReq { shard, sync: true },
      CallOpts::default().with_timeout(Duration::from_secs(3)),
    )
    .await?
  {
    LeaseRpcResp::View(v) => Ok(v),
    other => Err(format!("unexpected lease view resp: {other:?}").into()),
  }
}

#[test]
fn sy1_32_shutdown_drains_inflight_reads_and_leases_before_closing_region_cache() -> TestResult {
  let dir = CleanDir(unique_dir("shutdown-order"));
  let peer_base = free_peer_block()?;
  let witness_addr = peer_offset(peer_base, 2);

  let mut w_cfg = base_cfg(&dir.0)?;
  w_cfg.engine.node_id = Some(1);
  w_cfg.node.enabled_role_li = vec![NodeRole::Consensus];
  w_cfg.node.peer_listen = Some(peer_base);
  w_cfg.node.shard_count = Some(4);
  let w_roles = validate_node_roles(&w_cfg, CompiledRoleMask::current(), &[])?;

  let kv_dir = dir.0.join("kv");
  fs::create_dir_all(&kv_dir)?;
  let mut kv_cfg = base_cfg(&kv_dir)?;
  kv_cfg.engine.node_id = Some(1);
  kv_cfg.node.enabled_role_li = vec![NodeRole::Obj, NodeRole::Kv];
  kv_cfg.node.peer_listen = Some(free_peer_block()?);
  kv_cfg.node.consensus_peer_li = vec![(1, witness_addr)];
  kv_cfg.node.shard_count = Some(4);
  let kv_roles = validate_node_roles(&kv_cfg, CompiledRoleMask::current(), &[])?;

  hio::Runtime::new()?.block_on(async {
    let w_stop = Shutdown::new();
    let mut w_hs = Vec::new();
    if let Some(wh) = boot_node_witness_with_relay(&w_cfg, w_roles, 1, 0, None, &w_stop).await? {
      w_hs.push(wh);
    }

    let mesh = KvNodeMesh::new(1, 4);
    let kv_stop = Shutdown::new();
    let (obj_opt, mut kv_hs) = boot_node_obj(&kv_cfg, kv_roles, 0, &kv_stop).await?;
    let (kv_opt, khs) = boot_node_kv_with_mesh(
      &kv_cfg,
      kv_roles,
      NodeKvBootOpts {
        node_id: 1,
        core_idx: 0,
        obj: obj_opt,
        mesh: Some(mesh.clone()),
      },
      &kv_stop,
    )
    .await?;
    kv_hs.extend(khs);
    let kv = kv_opt.ok_or("missing kv backend")?;

    let k = b"k/sy1_32/inflight_key".to_vec();
    let fence = [kv.shard_fence(&k)?];
    kv.write_batch(
      &fence,
      &[WriteItem {
        key: k.clone(),
        op: WriteOp::Put(vec![0xAB_u8; 4096]),
        cond: WriteCond::None,
      }],
      None,
    )
    .await?;
    assert_eq!(kv.get(&k, None, None).await?.map(|v| v.len()), Some(4096));

    // Trigger KV shutdown while a local read is in flight; cache stays open until drain finishes.
    let kv_read = kv.clone();
    let k_read = k.clone();
    let read_task = spawn_local(async move { kv_read.get(&k_read, None, None).await });
    kv_stop.trigger();

    assert_eq!(read_task.await??.map(|v| v.len()), Some(4096));

    for h in kv_hs {
      let _ = h.await;
    }

    // Verify all shard leases were revoked during shutdown drain before cache closed.
    let ep = PlainEndpoint::bind(
      current_net_core(),
      SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
      PlainCfg::new(DcidRoute::new(0, 30)),
    )?;
    let rpc = RpcClient::new(ep.connect(witness_addr).await?);
    for sid in 0..4_u64 {
      let view = view_lease(&rpc, sid).await?.ok_or("missing lease view")?;
      assert!(
        view.owner.is_none(),
        "shard {sid} lease must be revoked after KV shutdown, got {:?}",
        view.owner
      );
    }
    drop(rpc);
    drop(ep);

    // Reopen cache-core-0 with RecoverMode::Strict: zero corruptions and clean handle reopen.
    let plan = clamp_budget_for_dir(mesh.cache_budget()?, 1, &kv_dir)?;
    let mut region_cfg = RegionCfg::new(
      kv_dir.join("cache-core-0"),
      plan.region_cnt,
      plan.region_byte,
    );
    region_cfg.direct = true;
    region_cfg.fixed_buf_slots = 64;
    region_cfg.recover_mode = RecoverMode::Strict;
    let strict_region = open_region_cache(current_driver(), region_cfg).await?;
    assert_eq!(strict_region.corrupt_cnt(), 0);
    // RegionCache allocates regions lazily from region 0 until writes rotate past it.
    assert_eq!(strict_region.open_handle_cnt(), 1);
    strict_region.close().await?;

    w_stop.trigger();
    for h in w_hs {
      let _ = h.await;
    }
    Ok::<(), Box<dyn Error>>(())
  })
}

#[test]
fn sy1_32_hybrid_try_with_cfg_fails_fast_outside_executor_context() -> TestResult {
  let dir = CleanDir(unique_dir("fail-fast"));
  let mut cfg = base_cfg(&dir.0)?;
  cfg.engine.node_id = Some(1);
  cfg.node.enabled_role_li = vec![NodeRole::Obj];
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[])?;

  let rt = hio::Runtime::new()?;
  let (region, obj, stop, hs) = rt.block_on(async {
    let stop = Shutdown::new();
    let (obj_opt, hs) = boot_node_obj(&cfg, roles, 0, &stop).await?;
    let obj = obj_opt.ok_or("missing node obj store")?;
    let mut region_cfg = RegionCfg::new(dir.0.join("cache-core-0"), 2, 128 * 1024);
    region_cfg.direct = false;
    let region = open_region_cache(current_driver(), region_cfg).await?;
    Ok::<_, Box<dyn Error>>((region, obj, stop, hs))
  })?;

  let err = HybridCache::try_with_cfg(
    HybridCfg::new(4096),
    region,
    obj,
    HybridAdmit::from(TinyLfuAdmission::new(64)),
  )
  .err()
  .ok_or("try_with_cfg outside executor must fail fast")?;
  assert!(err.to_string().contains("executor"));

  rt.block_on(async {
    stop.trigger();
    for h in hs {
      let _ = h.await;
    }
  });
  Ok(())
}
