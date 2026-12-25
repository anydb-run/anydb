#![cfg(all(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-consensus",
  feature = "role-sql"
))]

use core::{
  cell::{Cell, RefCell},
  mem::take,
  pin::pin,
  time::Duration,
};
use std::{
  env, fs,
  io::{Read, Result as IoResult, Write},
  net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener, TcpStream, UdpSocket},
  path::{Path, PathBuf},
  process,
  rc::Rc,
  thread::{Builder as ThreadBuilder, sleep as std_sleep},
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{
  OverrideReason, OwnerOverride, TopoDelta, TopoOp, TopoView, single_endpoint_set,
};
use anydb_kv_rpc::{
  KvLocalStore, KvPollCdcReq, KvPollCdcResp, KvRpcClient, KvRpcErr, KvRpcHandler, KvRpcServer,
  KvScanItem, KvScanReq, KvTxnAbortReq, KvTxnCommitReq, KvTxnCommitResp, KvTxnDeleteRangeReq,
  KvTxnDeleteRangeResp, KvTxnGetReq, KvTxnGetResp, KvTxnLockReq, KvTxnLockResp, KvTxnPrepareItem,
  KvTxnPrepareReq, KvTxnPrepareResp, KvTxnScanReq, KvTxnScanResp, KvTxnStatusReq, KvTxnStatusResp,
  KvTxnUnlockPessReq, KvTxnUnlockReq, ShardKvStore,
};
use anydb_kv_shard::{HotCfg, ShardLeaseClient, ShardMgr};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_obj_server::PeerObjClient;
use anydb_spi_cluster::{
  CommittedEntry, ConsensusDriver, ConsensusEvent, DriverResult, LeaseSpi, MemberState,
  NodeRoleMask, ProposalTicket, Slot, ValueKey,
};
use anydb_spi_kv::{
  CdcCursor, CdcEvent, CdcOp, CdcSource, KvErr, KvStore, KvTxn, ShardFence, WriteCond, WriteItem,
  WriteOp,
};
use anydb_spi_obj::{ObjKey, ObjStore, PutCond};
use anydb_spi_type::{
  DeadlineMs, EngineId, Epoch, Locality, NetClass, NodeId, PlaneMask, ShardId, TopoVer,
};
use anydb_srv::{
  config::{self, DaemonCfg, FileCfg},
  role::{CompiledRoleMask, NodeRole, NvmeDeviceCfg, validate_node_roles},
  server::{
    kv_adapter::{NodeKvBackend, NodeLocalKv, RemoteKvStore},
    node::{boot_node_obj, core_io_ctx_cfg_for_core},
    node_kv::{KvNodeMesh, NodeKvBootOpts, boot_node_kv, boot_node_kv_with_mesh},
    node_topo::{TrackedPeers, sync_peer_pool},
    node_witness::{
      WitnessCtrlCmd, WitnessRelayMesh, boot_node_witness_with_relay, witness_ctrl_channel,
    },
    pg::{cancel_server_cnt, check_cancel_core_cnt},
    run_generic_topology_until_unpinned,
  },
};
use clap_args::clap::Command;
use hio::{
  PlatDriver, current_net_core, rt::run_each_unpinned_with, select, spawn_local, try_current_driver,
};
use hio_cache::RegionCfg;
use hio_chan::mpmc;
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_rpc::{RpcClient, RpcServer};
use hlc_clock::{HlcClock, SysWallClock};

thread_local! {
  static W2_SEQ: Cell<u64> = const { Cell::new(0) };
}

fn unique_dir(tag: &str) -> PathBuf {
  let seq = W2_SEQ.with(|c| {
    let n = c.get() + 1;
    c.set(n);
    n
  });
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-w2-{tag}-{}-{nonce}-{seq}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir).expect("create temp dir");
  dir
}

fn base_cfg(dir: &Path) -> DaemonCfg {
  let matches = config::configure_cmd(Command::new("anydbd"))
    .try_get_matches_from(["anydbd"])
    .expect("default matches");
  let mut cfg = config::build_cfg(&matches, FileCfg::default()).expect("default daemon cfg");
  cfg.conf_dir = dir.to_path_buf();
  cfg.engine.data_dir = Some(dir.to_path_buf());
  cfg.engine.worker_core_cnt = 1;
  cfg.engine.node_id = Some(1);
  cfg.node.dns_enabled = Some(false);
  cfg.node.mail_enabled = Some(false);
  if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = false;
  }
  cfg
}

fn free_tcp_addr() -> SocketAddr {
  let l = TcpListener::bind("127.0.0.1:0").expect("bind tcp");
  l.local_addr().expect("tcp addr")
}

fn free_peer_block() -> SocketAddr {
  // Reserve consecutive ports so peer +0 (KV), +1 (Obj), +2 (Consensus) stay free.
  for _ in 0..32 {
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

const TEST_ADMIN_TOKEN: &str = "anydb-rl10-07-test-admin-token";

fn admin_token() -> String {
  env::var("ANYDB_ADMIN_TOKEN")
    .ok()
    .filter(|v| !v.is_empty())
    .unwrap_or_else(|| String::from(TEST_ADMIN_TOKEN))
}

fn with_admin_token_env(test_name: &str, body: impl FnOnce()) {
  if env::var("ANYDB_ADMIN_TOKEN").is_ok_and(|v| !v.is_empty()) {
    let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(body));
    if let Ok(done_path) = env::var("ANYDB_RL10_07_DONE") {
      let _ = fs::write(&done_path, if res.is_ok() { "ok" } else { "panic" });
    }
    if let Err(payload) = res {
      std::panic::resume_unwind(payload);
    }
    return;
  }

  let exe = env::current_exe().expect("current_exe");
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let safe_tag: String = test_name
    .chars()
    .map(|c| if c.is_ascii_alphanumeric() { c } else { '_' })
    .collect();
  let done_file = env::temp_dir().join(format!(
    "anydb_rl10_07_{safe_tag}_{}_{nonce}.done",
    process::id()
  ));
  let _ = fs::remove_file(&done_file);
  let rt = hio::Runtime::new().expect("hio runtime");
  rt.block_on(async {
    use hio::proc::{ProcSpawnDriver, SpawnOpt, StdioMode};
    use hio_trait::PathView;

    let arg_li = [
      PathView::new(b"--exact"),
      PathView::new(test_name.as_bytes()),
    ];
    let env_li = [
      (
        PathView::new(b"ANYDB_ADMIN_TOKEN"),
        PathView::new(TEST_ADMIN_TOKEN.as_bytes()),
      ),
      (
        PathView::new(b"ANYDB_RL10_07_DONE"),
        PathView::from(done_file.as_path()),
      ),
    ];
    let opt = SpawnOpt::new()
      .with_arg_li(&arg_li)
      .with_env_li(&env_li)
      .with_stdin(StdioMode::Null)
      .with_stdout(StdioMode::Inherit)
      .with_stderr(StdioMode::Inherit);
    let _child = hio::current_driver()
      .proc_spawn(PathView::from(exe.as_path()), &opt, &[])
      .expect("spawn child test");
  });
  let mut outcome = None;
  for _ in 0..3600 {
    if let Ok(raw) = fs::read_to_string(&done_file) {
      outcome = Some(raw);
      break;
    }
    std_sleep(Duration::from_millis(50));
  }
  let _ = fs::remove_file(&done_file);
  assert_eq!(
    outcome.as_deref(),
    Some("ok"),
    "test {test_name} with ANYDB_ADMIN_TOKEN failed: outcome={outcome:?}"
  );
}

fn http_req(addr: SocketAddr, req: &str) -> IoResult<String> {
  let mut s = TcpStream::connect(addr)?;
  s.set_read_timeout(Some(Duration::from_secs(5)))?;
  s.write_all(req.as_bytes())?;
  let mut buf = String::new();
  s.read_to_string(&mut buf)?;
  Ok(buf)
}

#[test]
fn if126_pure_consumer_roles_zero_local_disk_and_fail_missing_remotes() {
  let dir = unique_dir("if126");
  let mut cfg = base_cfg(&dir);
  cfg.engine.data_dir = None;
  cfg.node.enabled_role_li = vec![NodeRole::Compact];
  assert!(
    validate_node_roles(&cfg, CompiledRoleMask::current(), &[]).is_err(),
    "compact without kv_peer_li/obj_peer_li must fail role validation"
  );

  let mut consumer_roles = validate_node_roles(
    &{
      let mut c = cfg.clone();
      c.node.kv_peer_li = vec![free_peer_block()];
      c.node.obj_peer_li = vec![free_peer_block()];
      c
    },
    CompiledRoleMask::current(),
    &[],
  )
  .expect("compact roles with endpoints");
  assert!(
    !consumer_roles.uses_local_disk(),
    "pure consumer must not mark local disk usage"
  );

  let runtime = hio::Runtime::new().expect("rt");
  runtime.block_on(async {
    let stop = Shutdown::new();
    assert!(
      boot_node_obj(&cfg, consumer_roles, 0, &stop).await.is_err(),
      "compact without obj_peer_li must refuse readiness"
    );
    assert!(
      !dir.join("obj-core-0").exists(),
      "consumer must create 0 local obj dirs"
    );
    assert!(
      boot_node_kv(&cfg, consumer_roles, 1, 0, None, &stop)
        .await
        .is_err(),
      "compact without kv_peer_li must refuse readiness"
    );
  });

  // Unreachable server on configured kv_peer_li / obj_peer_li must fail readiness cleanly with 0 local dirs.
  cfg.node.kv_peer_li = vec![free_peer_block()];
  cfg.node.obj_peer_li = vec![free_peer_block()];
  consumer_roles =
    validate_node_roles(&cfg, CompiledRoleMask::current(), &[]).expect("compact roles");
  runtime.block_on(async {
    let stop = Shutdown::new();
    assert!(
      boot_node_obj(&cfg, consumer_roles, 0, &stop).await.is_err(),
      "unreachable obj_peer_li must refuse readiness"
    );
    assert!(
      !dir.join("obj-core-0").exists(),
      "unreachable obj_peer_li must create 0 local dirs"
    );
    assert!(
      boot_node_kv(&cfg, consumer_roles, 1, 0, None, &stop)
        .await
        .is_err(),
      "unreachable kv_peer_li must refuse readiness"
    );
  });
  let _ = fs::remove_dir_all(&dir);
}

#[test]
fn if131_persisted_ec_pool_validates_params_and_multi_drive_dir_routing() {
  let (dir, peer_base) = (unique_dir("if131"), free_peer_block());
  let mut cfg = base_cfg(&dir);
  cfg.node.enabled_role_li = vec![NodeRole::Obj];
  cfg.node.peer_listen = Some(peer_base);
  cfg.node.nvme_li = vec![
    NvmeDeviceCfg {
      path: dir.clone(),
      io_budget_cost: 2048,
      ec_k: 1,
      ec_m: 1,
    },
    NvmeDeviceCfg {
      path: dir.clone(),
      io_budget_cost: 2048,
      ec_k: 1,
      ec_m: 1,
    },
  ];
  let (roles, key) = (
    validate_node_roles(&cfg, CompiledRoleMask::current(), &[]).expect("roles"),
    ObjKey::parse("if131/ec-check").expect("key"),
  );
  hio::Runtime::new().expect("rt").block_on(async {
    let stop = Shutdown::new();
    let (obj_opt, handles) = boot_node_obj(&cfg, roles, 0, &stop)
      .await
      .expect("boot ec pool");
    let obj = obj_opt.expect("PoolCluster obj");
    obj
      .put(&key, b"ec-payload", PutCond::overwrite())
      .await
      .expect("ec put");
    assert_eq!(obj.get(&key).await.expect("ec get").data, b"ec-payload");
    stop.trigger();
    for h in handles {
      let _ = h.await;
    }
  });
  let mut bad_cfg = cfg.clone();
  bad_cfg.node.nvme_li = vec![
    NvmeDeviceCfg {
      path: dir.clone(),
      io_budget_cost: 2048,
      ec_k: 2,
      ec_m: 0,
    },
    NvmeDeviceCfg {
      path: dir.clone(),
      io_budget_cost: 2048,
      ec_k: 2,
      ec_m: 0,
    },
  ];
  let bad_roles =
    validate_node_roles(&bad_cfg, CompiledRoleMask::current(), &[]).expect("bad roles");
  let rt2 = hio::Runtime::new().expect("rt2");
  rt2.block_on(async {
    let err = match boot_node_obj(&bad_cfg, bad_roles, 0, &Shutdown::new()).await {
      Ok(_) => panic!("mismatched ec"),
      Err(e) => e,
    };
    assert!(err.to_string().contains("pool"), "{err}");
  });
  rt2.block_on(async {
    let stop = Shutdown::new();
    let (obj_opt, handles) = boot_node_obj(&cfg, roles, 0, &stop)
      .await
      .expect("reopen matching ec pool");
    assert_eq!(
      obj_opt
        .expect("obj")
        .get(&key)
        .await
        .expect("ec reload")
        .data,
      b"ec-payload"
    );
    let ep = PlainEndpoint::bind(
      current_net_core(),
      SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
      PlainCfg::new(DcidRoute::new(0, 7)),
    )
    .expect("cli ep");
    let conn = ep
      .connect(SocketAddr::new(peer_base.ip(), peer_base.port() + 1))
      .await
      .expect("connect obj rpc");
    let (c0, c1): (PeerObjClient<PlatDriver>, PeerObjClient<PlatDriver>) = (
      PeerObjClient::remote_drive(RpcClient::new(conn.clone()), 0, Duration::from_secs(3)),
      PeerObjClient::remote_drive(RpcClient::new(conn.clone()), 1, Duration::from_secs(3)),
    );
    c0.put(
      &ObjKey::parse("drive/0").expect("dk0"),
      b"d0",
      PutCond::overwrite(),
    )
    .await
    .expect("put d0");
    c1.put(
      &ObjKey::parse("drive/1").expect("dk1"),
      b"d1",
      PutCond::overwrite(),
    )
    .await
    .expect("put d1");
    assert!(dir.join("obj-core-0").exists() && dir.join("obj-core-0-d1").exists());
    c0.put(
      &ObjKey::parse("sys/node/pool_layout").expect("lk"),
      br#"{"ec_k":1,"ec_m":1,"slots":["local#n1-d1","local#n1-d0"]}"#,
      PutCond::overwrite(),
    )
    .await
    .expect("tamper slot order");
    drop((c0, c1));
    conn.close().await;
    drop(ep);
    stop.trigger();
    for h in handles {
      let _ = h.await;
    }
    hio_exec::sleep(Duration::from_millis(150)).await;
  });
  rt2.block_on(async {
    let err = match boot_node_obj(&cfg, roles, 0, &Shutdown::new()).await {
      Ok(_) => panic!("tampered slot order"),
      Err(e) => e,
    };
    assert!(err.to_string().contains("mismatch"), "{err}");
  });
  let _ = fs::remove_dir_all(&dir);
}

#[test]
fn if134_cancel_server_cnt_counts_uds_once_and_caps_at_64() {
  assert_eq!(cancel_server_cnt(33, false, true, true), 0);
  assert_eq!(cancel_server_cnt(33, true, false, true), 34);
  assert!(check_cancel_core_cnt(34).is_ok());
  assert_eq!(cancel_server_cnt(31, true, true, true), 63);
  assert_eq!(cancel_server_cnt(64, true, false, false), 64);
  assert!(check_cancel_core_cnt(64).is_ok());
  let over = cancel_server_cnt(64, true, false, true);
  assert_eq!(over, 65);
  assert!(check_cancel_core_cnt(over).is_err());
  let tls_over = cancel_server_cnt(33, true, true, true);
  assert_eq!(tls_over, 67);
  assert!(check_cancel_core_cnt(tls_over).is_err());
}

#[test]
fn if135_per_core_io_ctx_cfg_across_four_layouts() {
  let dir = unique_dir("if135");
  // Layout 1: 4 cores, swapped 4096 / 1024 devices -> core 0 & 2 share 4096 (2048); core 1 & 3 share 1024 (512).
  let mut cfg1 = base_cfg(&dir);
  cfg1.node.enabled_role_li = vec![NodeRole::Obj];
  cfg1.node.nvme_li = vec![
    NvmeDeviceCfg {
      path: dir.join("d0"),
      io_budget_cost: 4096,
      ec_k: 1,
      ec_m: 0,
    },
    NvmeDeviceCfg {
      path: dir.join("d1"),
      io_budget_cost: 1024,
      ec_k: 1,
      ec_m: 0,
    },
  ];
  let r_obj = validate_node_roles(&cfg1, CompiledRoleMask::current(), &[]).expect("r_obj");
  assert_eq!(
    core_io_ctx_cfg_for_core(&cfg1, 0, 4, r_obj).sched_max_cost,
    2048
  );
  assert_eq!(
    core_io_ctx_cfg_for_core(&cfg1, 1, 4, r_obj).sched_max_cost,
    512
  );
  assert_eq!(
    core_io_ctx_cfg_for_core(&cfg1, 2, 4, r_obj).sched_max_cost,
    2048
  );
  assert_eq!(
    core_io_ctx_cfg_for_core(&cfg1, 3, 4, r_obj).sched_max_cost,
    512
  );

  // Layout 2: odd 3 cores sharing 2 dir drives -> core 0 & 2 share dev0 (2 cores => 2048), core 1 owns dev1 (1024).
  assert_eq!(
    core_io_ctx_cfg_for_core(&cfg1, 0, 3, r_obj).sched_max_cost,
    2048
  );
  assert_eq!(
    core_io_ctx_cfg_for_core(&cfg1, 1, 3, r_obj).sched_max_cost,
    1024
  );
  assert_eq!(
    core_io_ctx_cfg_for_core(&cfg1, 2, 3, r_obj).sched_max_cost,
    2048
  );

  // Layout 3: single-core multi-raw (2048 + 4096 = 6144, 64 fixed buf slots).
  let mut cfg3 = base_cfg(&dir);
  cfg3.node.enabled_role_li = vec![NodeRole::Obj];
  cfg3.node.nvme_li = vec![
    NvmeDeviceCfg {
      path: PathBuf::from("/dev/nvme0n1"),
      io_budget_cost: 2048,
      ec_k: 1,
      ec_m: 1,
    },
    NvmeDeviceCfg {
      path: PathBuf::from("/dev/nvme1n1"),
      io_budget_cost: 4096,
      ec_k: 1,
      ec_m: 1,
    },
  ];
  let io3 = core_io_ctx_cfg_for_core(&cfg3, 0, 2, r_obj);
  assert_eq!(io3.sched_max_cost, 6144);
  assert_eq!(io3.fixed_buf_slots, 64);

  // Layout 4: pure remote query / consumer role opens 0 fixed buffer slots.
  let mut cfg4 = base_cfg(&dir);
  cfg4.engine.data_dir = None;
  cfg4.node.enabled_role_li = vec![NodeRole::Compact];
  cfg4.node.kv_peer_li = vec![free_peer_block()];
  cfg4.node.obj_peer_li = vec![free_peer_block()];
  let r_remote = validate_node_roles(&cfg4, CompiledRoleMask::current(), &[]).expect("r_remote");
  assert_eq!(
    core_io_ctx_cfg_for_core(&cfg4, 0, 4, r_remote).fixed_buf_slots,
    0
  );
  let _ = fs::remove_dir_all(&dir);
}

struct LocalConsensusDriver(NodeId, Vec<ConsensusEvent>, u64, u64);
impl ConsensusDriver for LocalConsensusDriver {
  async fn propose(&mut self, payload: &[u8]) -> DriverResult<ProposalTicket> {
    let (slot, seq) = (Slot(self.2), self.3);
    self.2 += 1;
    self.3 += 1;
    let key = ValueKey {
      origin: self.0,
      seq,
    };
    self.1.push(ConsensusEvent::Commit(CommittedEntry {
      slot,
      key,
      payload: payload.to_vec(),
    }));
    Ok(ProposalTicket { key, slot })
  }
  fn drain_events(&mut self) -> Vec<ConsensusEvent> {
    take(&mut self.1)
  }
  fn committed_slot(&self) -> Option<Slot> {
    self.2.checked_sub(1).map(Slot)
  }
  async fn compact_through(&mut self, _through: Slot, _state_byte: &[u8]) -> DriverResult<()> {
    Ok(())
  }
  fn fence(&mut self) {}
  fn is_fenced(&self) -> bool {
    false
  }
}

async fn drain_cdc_paged<S: CdcSource>(kv: &S, mut cur: CdcCursor, limit: usize) -> Vec<CdcEvent> {
  let mut out = Vec::new();
  loop {
    let page = kv.poll_cdc(cur, limit, None).await.expect("poll_cdc");
    assert!(page.event_li.len() <= limit);
    for w in page.event_li.windows(2) {
      assert!(w[0].cursor() < w[1].cursor());
    }
    cur = page.next_cursor;
    out.extend(page.event_li);
    if !page.has_more {
      return out;
    }
  }
}

#[test]
fn if121_cdc_log_evicted_watermark_4097_items() {
  let dir = unique_dir("if121_cdc");
  let mut cfg = base_cfg(&dir);
  cfg.engine.worker_core_cnt = 2;
  cfg.engine.node_id = Some(1);
  cfg.node.enabled_role_li = vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Consensus];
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
          if let Some(wh) = boot_node_witness_with_relay(
            &c,
            roles,
            1,
            ctx.core_idx,
            Some(m.witness().clone()),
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
  hio::Runtime::new().expect("rt p3").block_on(async {
    let (stop, obj, clock) = (
      Shutdown::new(),
      MemObjStore::new(),
      Rc::new(HlcClock::new(SysWallClock, 500).expect("clk")),
    );
    let disk = open_region_cache(
      try_current_driver().expect("drv"),
      RegionCfg::new(dir.join("p3"), 2, 16 * 1024),
    )
    .await
    .expect("disk");
    let mgr = Rc::new(
      ShardMgr::new(
        NodeId(1),
        60_000,
        obj.clone(),
        HybridCache::new(64 * 1024, disk, obj),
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
    assert!(remote.poll_cdc(cur, 7, None).await.is_err() && cur == CdcCursor::ZERO);
    cur = head_cur;
    let cont = drain_cdc_paged(&remote, cur, 7).await;
    assert_eq!(
      (cont.len(), cont[0].key.as_slice(), cont[1].key.as_slice()),
      (2, b"ooo:late".as_slice(), b"ooo:early".as_slice())
    );
    stop.trigger();
    let _ = srv_task.await;
  });
  let _ = fs::remove_dir_all(&dir);
}

#[test]
fn if15_if116_role_mask_and_cron_epoch_isolation() {
  use anydb_cron_sched::{KvCronStore, ShardCronSched};
  use anydb_spi_cron::{CronErr, CronJobMeta, CronResult, CronTarget};
  use anydb_spi_worker::{ErrorRecord, ErrorSink, WorkerResult};

  let mask = CompiledRoleMask::current();
  assert_eq!(
    mask.worker,
    cfg!(all(feature = "role-worker", feature = "worker_workerd")),
    "worker role mask must match compiled worker implementation (worker_workerd)"
  );

  let runtime = hio::Runtime::new().expect("rt cron");
  runtime.block_on(async {
    struct FailTarget;
    impl CronTarget for FailTarget {
      async fn execute(&self, _job: &CronJobMeta, _fire_sec: i64) -> CronResult<()> {
        Err(CronErr::Target(Box::from("injected cron error")))
      }
    }
    struct Sink;
    impl ErrorSink for Sink {
      async fn record_error(&self, _rec: ErrorRecord) -> WorkerResult<()> {
        Ok(())
      }
    }
    let kv = MemKvStore::new();
    let sched = ShardCronSched::new(1, NodeId(1), KvCronStore::new(kv.clone()), FailTarget, Sink);
    sched.set_owner_epoch(2);
    let stats = sched.tick(1_700_000_000, 8).await.expect("cron tick");
    assert_eq!(stats.polled, 0);
  });
}

#[test]
fn if87_multicore_witness_leases_cross_core_rpc_and_restart_fence() {
  let dir = unique_dir("if87_mc");
  let peer_base = free_peer_block();
  let mut cfg = base_cfg(&dir);
  cfg.engine.worker_core_cnt = 2;
  cfg.engine.node_id = Some(1);
  cfg.node.enabled_role_li = vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Consensus];
  cfg.node.peer_listen = Some(peer_base);
  cfg.node.shard_count = Some(2);
  cfg.node.init_shard_li = Some(vec![0, 1]);
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[]).expect("roles");
  let mesh = KvNodeMesh::new(2, 2);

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
        if let Some(wh) =
          boot_node_witness_with_relay(&c, roles, 1, ctx.core_idx, Some(m.witness().clone()), &stop)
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
  cfg.engine.worker_core_cnt = 1;
  cfg.node.shard_count = Some(2);
  cfg.node.init_shard_li = Some(vec![0, 1]);
  hio::Runtime::new().expect("rt restart").block_on(async {
    let (stop, mesh2) = (Shutdown::new(), KvNodeMesh::new(1, 2));
    let (obj_opt, mut hs) = boot_node_obj(&cfg, roles, 0, &stop)
      .await
      .expect("reopen obj");
    if let Some(wh) =
      boot_node_witness_with_relay(&cfg, roles, 1, 0, Some(mesh2.witness().clone()), &stop)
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
  });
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
  srv_cfg.engine.node_id = Some(1);
  srv_cfg.node.enabled_role_li = vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Consensus];
  srv_cfg.node.peer_listen = Some(live_peer);
  srv_cfg.node.shard_count = Some(1);
  srv_cfg.node.init_shard_li = Some(vec![0]);
  let srv_roles =
    validate_node_roles(&srv_cfg, CompiledRoleMask::current(), &[]).expect("srv roles");

  let mut cli_cfg = base_cfg(&dir);
  cli_cfg.engine.node_id = Some(9);
  cli_cfg.engine.data_dir = None;
  cli_cfg.node.enabled_role_li = vec![NodeRole::Compact];
  cli_cfg.node.kv_peer_li = vec![dead_peer, live_peer];
  cli_cfg.node.obj_peer_li = vec![SocketAddr::new(live_peer.ip(), live_peer.port() + 1)];
  let cli_roles =
    validate_node_roles(&cli_cfg, CompiledRoleMask::current(), &[]).expect("cli roles");

  hio::Runtime::new().expect("rt").block_on(async {
    let (stop, mesh) = (Shutdown::new(), KvNodeMesh::new(1, 1));
    let (obj_opt, mut hs) = boot_node_obj(&srv_cfg, srv_roles, 0, &stop)
      .await
      .expect("obj");
    if let Some(wh) = boot_node_witness_with_relay(
      &srv_cfg,
      srv_roles,
      1,
      0,
      Some(mesh.witness().clone()),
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
  });
  let _ = fs::remove_dir_all(&dir);
}

fn parse_json_u64_field(body: &str, key: &str) -> Option<u64> {
  let start = body.find(&format!("\"{key}\":"))? + key.len() + 3;
  body[start..]
    .chars()
    .take_while(char::is_ascii_digit)
    .collect::<String>()
    .parse()
    .ok()
}

#[test]
fn if51_abc_to_abd_candidate_learner_and_try_set_peer_addr() {
  with_admin_token_env(
    "if51_abc_to_abd_candidate_learner_and_try_set_peer_addr",
    || {
      let (dir_a, dir_b, dir_c, dir_d, dir_e) = (
        unique_dir("if51_a"),
        unique_dir("if51_b"),
        unique_dir("if51_c"),
        unique_dir("if51_d"),
        unique_dir("if51_ctrl"),
      );
      let (p1, p2, p3, p4, pe) = (
        free_peer_block(),
        free_peer_block(),
        free_peer_block(),
        free_peer_block(),
        free_peer_block(),
      );
      let w_addr = |p: SocketAddr| SocketAddr::new(p.ip(), p.port() + 2);
      let (w1, w2, w3, w4) = (w_addr(p1), w_addr(p2), w_addr(p3), w_addr(p4));
      let peers_abc = vec![(1, w1), (2, w2), (3, w3)];

      let mk = |id: u32,
                dir: &Path,
                peer_base: SocketAddr,
                peers: Vec<(u32, SocketAddr)>,
                learner: bool,
                admin: Option<SocketAddr>,
                with_kv: bool| {
        let mut c = base_cfg(dir);
        c.engine.node_id = Some(id);
        c.admin_listen = admin.unwrap_or_else(free_tcp_addr);
        c.node.enabled_role_li = if with_kv {
          vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Consensus]
        } else {
          vec![NodeRole::Consensus]
        };
        if with_kv {
          c.node.shard_count = Some(1);
          c.node.init_shard_li = Some(vec![0]);
        }
        c.node.peer_listen = Some(peer_base);
        c.node.consensus_peer_li = peers;
        c.node.consensus_learner = learner;
        c
      };

      let (admin_a, admin_b, admin_c, admin_d) = (
        free_tcp_addr(),
        free_tcp_addr(),
        free_tcp_addr(),
        free_tcp_addr(),
      );
      let ca = mk(1, &dir_a, p1, peers_abc.clone(), false, Some(admin_a), true);
      let cb = mk(
        2,
        &dir_b,
        p2,
        peers_abc.clone(),
        false,
        Some(admin_b),
        false,
      );
      let cc = mk(
        3,
        &dir_c,
        p3,
        peers_abc.clone(),
        false,
        Some(admin_c),
        false,
      );
      let cd = mk(4, &dir_d, p4, peers_abc.clone(), true, Some(admin_d), false);
      let cd_restart = cd.clone();

      let ((sa_tx, sa_rx), (sb_tx, sb_rx), (sc_tx, sc_rx), (sd_tx, sd_rx)) = (
        mpmc::null_async(),
        mpmc::null_async(),
        mpmc::null_async(),
        mpmc::null_async(),
      );
      let ha = ThreadBuilder::new()
        .spawn(move || run_generic_topology_until_unpinned(ca, sa_rx))
        .unwrap();
      let hb = ThreadBuilder::new()
        .spawn(move || run_generic_topology_until_unpinned(cb, sb_rx))
        .unwrap();
      let hc = ThreadBuilder::new()
        .spawn(move || run_generic_topology_until_unpinned(cc, sc_rx))
        .unwrap();
      let hd = ThreadBuilder::new()
        .spawn(move || run_generic_topology_until_unpinned(cd, sd_rx))
        .unwrap();

      let tok = admin_token();
      let status_req = |a: SocketAddr| {
        format!(
          "GET /api/v1/witness/status HTTP/1.1\r\nHost: {a}\r\nAuthorization: Bearer {tok}\r\nConnection: close\r\n\r\n"
        )
      };
      let mut up = false;
      for _ in 0..200 {
        if [admin_a, admin_b, admin_c, admin_d]
          .into_iter()
          .all(|a| http_req(a, &status_req(a)).is_ok_and(|r| r.starts_with("HTTP/1.1 200")))
        {
          up = true;
          break;
        }
        std_sleep(Duration::from_millis(50));
      }
      assert!(
        up,
        "witness status HTTP did not become ready on all 4 nodes"
      );

      // (a) Before catch-up D has 0 effective votes (member_li=[1,2,3]), and A/B stay running without restart.
      let st_before = http_req(admin_a, &status_req(admin_a)).expect("status a before");
      assert!(
        st_before.contains("\"member_li\":[1,2,3]"),
        "D must have 0 votes before catchup: {st_before}"
      );
      let add_body = format!("{{\"node_id\":4,\"addr\":\"{w4}\"}}");
      let add_resp = http_req(admin_a, &format!("POST /api/v1/witness/add-candidate HTTP/1.1\r\nHost: {admin_a}\r\nAuthorization: Bearer {tok}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{add_body}", add_body.len())).expect("add candidate");
      assert!(add_resp.starts_with("HTTP/1.1 200"), "{add_resp}");
      assert!(
        http_req(admin_a, &status_req(admin_a))
          .expect("st")
          .contains("\"member_li\":[1,2,3]")
      );

      let reconf_body =
        format!("{{\"voters\":[1,2,4],\"candidates\":[{{\"node_id\":4,\"addr\":\"{w4}\"}}]}}");
      let reconf_resp = http_req(admin_a, &format!("POST /api/v1/witness/begin-reconfig HTTP/1.1\r\nHost: {admin_a}\r\nAuthorization: Bearer {tok}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{reconf_body}", reconf_body.len())).expect("begin reconfig");
      assert!(reconf_resp.starts_with("HTTP/1.1 200"), "{reconf_resp}");

      let mut status_after = String::new();
      for _ in 0..300 {
        if let Ok(s) = http_req(admin_a, &status_req(admin_a)) {
          status_after = s;
          if status_after.contains("\"member_li\":[1,2,4]") {
            break;
          }
        }
        std_sleep(Duration::from_millis(50));
      }
      assert!(
        status_after.contains("\"member_li\":[1,2,4]"),
        "{status_after}"
      );
      assert!(
        !ha.is_finished() && !hb.is_finished(),
        "A and B must never restart across handoff"
      );
      let slot_handoff = parse_json_u64_field(&status_after, "committed_slot").unwrap_or(0);

      // (b) Stop C completely; commits on [1,2,4] must continue without C.
      drop(sc_tx);
      hc.join().unwrap().unwrap();
      let mut slot_no_c = slot_handoff;
      for _ in 0..80 {
        if let Ok(s) = http_req(admin_a, &status_req(admin_a))
          && let Some(slot) = parse_json_u64_field(&s, "committed_slot")
          && slot > slot_handoff
        {
          slot_no_c = slot;
          break;
        }
        std_sleep(Duration::from_millis(100));
      }
      assert!(
        slot_no_c > slot_handoff,
        "commits must advance after stopping C ({slot_no_c} vs {slot_handoff})"
      );
      assert!(
        !ha.is_finished() && !hb.is_finished(),
        "A and B must still remain up without restart"
      );

      // (c) Restart D with static ABC seed config while C is down; D must recover ABD [1,2,4].
      drop(sd_tx);
      hd.join().unwrap().unwrap();
      let (sd2_tx, sd2_rx) = mpmc::null_async();
      let hd2 = ThreadBuilder::new()
        .spawn(move || run_generic_topology_until_unpinned(cd_restart, sd2_rx))
        .unwrap();
      let mut st_d_restarted = String::new();
      for _ in 0..300 {
        if let Ok(s) = http_req(admin_d, &status_req(admin_d))
          && s.starts_with("HTTP/1.1 200")
          && s.contains("\"member_li\":[1,2,4]")
        {
          st_d_restarted = s;
          break;
        }
        std_sleep(Duration::from_millis(50));
      }
      assert!(
        st_d_restarted.contains("\"member_li\":[1,2,4]"),
        "restarted D must recover ABD config: {st_d_restarted}"
      );

      // (d) witness_ctrl_channel + TrySetPeerAddr on unknown node returns an explicit error.
      let ce = mk(1, &dir_e, pe, vec![(1, w_addr(pe))], false, None, false);
      let re = validate_node_roles(&ce, CompiledRoleMask::current(), &[]).expect("roles ctrl");
      hio::Runtime::new().expect("rt ctrl").block_on(async {
        let (_tx, rx) = witness_ctrl_channel();
        drop(rx);
        let stop = Shutdown::new();
        let relay = WitnessRelayMesh::new(1);
        let h = boot_node_witness_with_relay(&ce, re, 1, 0, Some(relay.clone()), &stop)
          .await
          .expect("boot")
          .expect("h");
        let (reply_tx, reply_rx) = mpmc::one_async();
        relay
          .ctrl_tx()
          .send(WitnessCtrlCmd::TrySetPeerAddr {
            peer_id: 999,
            addr: w4,
            reply: reply_tx,
          })
          .await
          .expect("send");
        assert!(
          reply_rx.recv().await.expect("ctrl reply").is_err(),
          "TrySetPeerAddr on unknown peer 999 must fail explicitly"
        );
        stop.trigger();
        let _ = h.await;
      });

      drop((sa_tx, sb_tx, sd2_tx));
      ha.join().unwrap().unwrap();
      hb.join().unwrap().unwrap();
      hd2.join().unwrap().unwrap();
      for d in [dir_a, dir_b, dir_c, dir_d, dir_e] {
        let _ = fs::remove_dir_all(&d);
      }
    },
  );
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
  hio::Runtime::new().expect("rt").block_on(async {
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
        let mut f = core::pin::pin!(srv.serve(h));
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
    assert!(cli.get(b"k", 0).await.is_err() && h_old.get() == 1);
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
  });
}

#[test]
fn if121_multicore_multishard_same_ts_4097_and_repeated_expired_cursor() {
  let dir = unique_dir("if121_mc4");
  let mut cfg = base_cfg(&dir);
  cfg.engine.worker_core_cnt = 2;
  cfg.engine.node_id = Some(1);
  cfg.node.enabled_role_li = vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Consensus];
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
            if let Some(wh) = boot_node_witness_with_relay(
              &c,
              roles,
              1,
              ctx.core_idx,
              Some(m.witness().clone()),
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
  hio::Runtime::new().expect("rt mc4 remote").block_on(async {
    let (stop, obj, clock) = (
      Shutdown::new(),
      MemObjStore::new(),
      Rc::new(HlcClock::new(SysWallClock, 500).expect("clk")),
    );
    let disk = open_region_cache(
      try_current_driver().expect("drv"),
      RegionCfg::new(dir.join("p3mc"), 2, 16 * 1024),
    )
    .await
    .expect("disk");
    let mgr = Rc::new(
      ShardMgr::new(
        NodeId(1),
        60_000,
        obj.clone(),
        HybridCache::new(64 * 1024, disk, obj),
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
    assert!(ts_s1 > hlc_clock::HlcTs::new(int_ms, int_log));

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
      assert!(remote.poll_cdc(cur, 10, None).await.is_err());
      assert_eq!(cur, CdcCursor::ZERO);
    }
    cur = head_cur;
    for _ in 0..3 {
      assert!(remote.poll_cdc(cur, 10, None).await.is_err());
      assert_eq!(cur, head_cur);
    }
    stop.trigger();
    let _ = srv_task.await;
  });

  let _ = fs::remove_dir_all(&dir);
}
