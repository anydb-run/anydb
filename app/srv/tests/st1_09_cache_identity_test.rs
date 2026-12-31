//! Integration tests for `ST1_09`: canonical cluster + dataset identity binding across
//! `NodeObjStore::{Local, Pool, Remote}`, multi-core/multi-peer consistency, `PutCond::if_absent`
//! race convergence, reused cache directory isolation, and fail-closed zero `vol_uuid` checks.
#![cfg(all(feature = "role-obj", feature = "role-kv", feature = "role-consensus"))]

use core::{any::Any, cell::Cell, time::Duration};
use std::{
  env, fs,
  io::{Read, Write},
  net::{IpAddr, Ipv4Addr, Shutdown as StdShutdown, SocketAddr, TcpListener, TcpStream, UdpSocket},
  os::unix::net::UnixStream as StdUnixStream,
  path::{Path, PathBuf},
  process,
  rc::Rc,
  thread::{Builder as ThreadBuilder, JoinHandle, sleep as std_sleep},
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_admin_proto::{
  UDS_FRAME_LEN_PREFIX_BYTE, decode_uds_frame_len, decode_uds_payload, encode_uds_frame,
};
use anydb_cache_hybrid::open_region_cache;
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_obj_server::ObjRpcServer;
use anydb_spi_kv::{KvStore, WriteCond, WriteItem, WriteOp};
use anydb_spi_obj::{ObjKey, ObjStore, PutCond};
use anydb_spi_type::EngineId;
use anydb_srv::{
  config::{self, DaemonCfg, FileCfg},
  error::{Error as SrvError, Result as SrvResult},
  role::{CompiledRoleMask, NodeRole, NvmeDeviceCfg, validate_node_roles},
  server::{
    admin_uds::{AdminUdsChallenge, AdminUdsRequest, AdminUdsResponse},
    node::boot_node_obj,
    node_kv::{KvNodeMesh, NodeKvBootOpts, boot_node_kv_with_mesh, clamp_budget_for_dir},
    node_witness::boot_node_witness_with_relay,
    obj_adapter::NodeObjStore,
    run_generic_topology_until_unpinned,
  },
};
use clap_args::clap::Command;
use hio::{Runtime, current_driver, current_net_core, rt::run_each_unpinned_with, spawn_local};
use hio_cache::{DatasetIdentity, REGION_HDR_LEN, RecoverMode, RegionCfg};
use hio_chan::mpmc;
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_rpc::RpcClient;

use crate::support::bulk_peer;

#[path = "st1_09_cache_identity_test/support.rs"]
mod support;

thread_local! {
  static SEQ: Cell<u64> = const { Cell::new(0) };
}

fn unique_dir(tag: &str) -> PathBuf {
  let seq = SEQ.with(|c| {
    let n = c.get() + 1;
    c.set(n);
    n
  });
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!(
    "anydb-st1-09-{tag}-{}-{nonce}-{seq}",
    process::id()
  ));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir).expect("create temp dir");
  dir
}

struct CleanDir(PathBuf);

impl Drop for CleanDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

fn free_tcp_addr() -> SocketAddr {
  let l = TcpListener::bind("127.0.0.1:0").expect("bind tcp");
  l.local_addr().expect("tcp addr")
}

fn peer_offset(base: SocketAddr, off: u16) -> SocketAddr {
  SocketAddr::new(base.ip(), base.port() + off)
}

fn free_peer_block() -> SocketAddr {
  for _ in 0..64 {
    if let Ok(u0) = UdpSocket::bind("127.0.0.1:0") {
      let base = u0.local_addr().expect("u0").port();
      if base < 65_000
        && UdpSocket::bind(("127.0.0.1", base + 1)).is_ok()
        && UdpSocket::bind(("127.0.0.1", base + 2)).is_ok()
      {
        return SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), base);
      }
    }
  }
  panic!("failed to allocate 3 consecutive UDP ports");
}

fn free_peer_block_pair() -> (SocketAddr, SocketAddr) {
  for _ in 0..64 {
    let Ok(u0) = UdpSocket::bind("127.0.0.1:0") else {
      continue;
    };
    let base0 = u0.local_addr().expect("u0").port();
    if base0 >= 65_000
      || UdpSocket::bind(("127.0.0.1", base0 + 1)).is_err()
      || UdpSocket::bind(("127.0.0.1", base0 + 2)).is_err()
    {
      continue;
    }
    let pb1 = free_peer_block();
    if pb1.port().abs_diff(base0) >= 4 {
      return (SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), base0), pb1);
    }
  }
  panic!("failed to allocate two non-overlapping peer port blocks");
}

fn base_cfg(dir: &Path) -> DaemonCfg {
  let matches = config::configure_cmd(Command::new("anydbd"))
    .try_get_matches_from(["anydbd"])
    .expect("default matches");
  let mut cfg = config::build_cfg(&matches, FileCfg::default()).expect("default daemon cfg");
  cfg.conf_dir = dir.to_path_buf();
  cfg.engine.shared.data_dir = Some(dir.to_path_buf());
  cfg.engine.shared.worker_core_cnt = 1;
  cfg.admin_listen = free_tcp_addr();
  cfg.admin_uds = None;
  cfg.node_key = None;
  cfg.node.dns_enabled = Some(false);
  cfg.node.mail_enabled = Some(false);
  if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = false;
  }
  cfg
}

fn send_uds_init(sock: &Path, handles: &[&JoinHandle<SrvResult<()>>]) -> SrvResult<()> {
  let srv = |msg: String| SrvError::Server(msg);
  macro_rules! step {
    ($e:expr, $what:literal) => {
      $e.map_err(|err| srv(format!("{}: {err}", $what)))?
    };
  }
  let mut stream = None;
  for _ in 0..400 {
    if handles.iter().any(|h| h.is_finished()) {
      return Err(srv(format!("node exited before UDS {}", sock.display())));
    }
    if let Ok(conn) = StdUnixStream::connect(sock) {
      stream = Some(conn);
      break;
    }
    std_sleep(Duration::from_millis(25));
  }
  let mut conn = stream.ok_or_else(|| srv(format!("connect UDS {}", sock.display())))?;
  step!(
    conn.set_read_timeout(Some(Duration::from_secs(3))),
    "set timeout"
  );
  let mut hdr = [0_u8; UDS_FRAME_LEN_PREFIX_BYTE];
  step!(conn.read_exact(&mut hdr), "read challenge header");
  let ch_len = step!(decode_uds_frame_len(hdr), "decode challenge len");
  let mut ch_buf = vec![0_u8; ch_len];
  step!(conn.read_exact(&mut ch_buf), "read challenge body");
  let _challenge: AdminUdsChallenge = step!(decode_uds_payload(&ch_buf), "decode challenge");
  let req = AdminUdsRequest::Init {
    admin_user: String::from("admin"),
    password: String::from("TestPassw0rd!"),
    engine_mask: u64::MAX,
  };
  let frame = step!(encode_uds_frame(&req), "encode init req");
  step!(conn.write_all(&frame), "write init req");
  step!(conn.flush(), "flush init req");
  step!(conn.read_exact(&mut hdr), "read response header");
  let resp_len = step!(decode_uds_frame_len(hdr), "decode response len");
  let mut resp_buf = vec![0_u8; resp_len];
  step!(conn.read_exact(&mut resp_buf), "read response body");
  let resp: AdminUdsResponse = step!(decode_uds_payload(&resp_buf), "decode response");
  if !resp.ok {
    return Err(srv(format!("UDS Init failed: {resp:?}")));
  }
  Ok(())
}

fn describe_join(res: Result<SrvResult<()>, Box<dyn Any + Send>>) -> String {
  match res {
    Ok(Ok(())) => String::from("clean exit"),
    Ok(Err(err)) => format!("node error: {err}"),
    Err(_) => String::from("thread panicked"),
  }
}

fn is_healthz_ready(addr: SocketAddr) -> bool {
  let Ok(mut stream) = TcpStream::connect(addr) else {
    return false;
  };
  let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
  let req = format!("GET /healthz HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
  if stream.write_all(req.as_bytes()).is_err() {
    return false;
  }
  let _ = stream.shutdown(StdShutdown::Write);
  let mut resp = String::new();
  stream.read_to_string(&mut resp).is_ok() && resp.starts_with("HTTP/1.1 200")
}

fn wait_healthz_ready(admin_li: &[SocketAddr], handles: &[&JoinHandle<SrvResult<()>>]) {
  for _ in 0..400 {
    if let Some(done) = handles.iter().find(|h| h.is_finished()) {
      panic!("node thread finished before /healthz became ready: {done:?}");
    }
    if admin_li.iter().all(|&a| is_healthz_ready(a)) {
      return;
    }
    std_sleep(Duration::from_millis(25));
  }
  panic!("nodes did not become ready on /healthz: {admin_li:?}");
}

fn read_region_dataset_id(cache_dir: &Path) -> DatasetIdentity {
  let raw = fs::read(cache_dir.join("region_0000.acache")).expect("read region_0000");
  assert!(raw.len() >= REGION_HDR_LEN + 52, "sector 0 too short");
  assert_eq!(&raw[..4], b"ACRG");
  let tail = &raw[REGION_HDR_LEN..REGION_HDR_LEN + 52];
  assert_eq!(&tail[0..4], b"ACID", "missing ACID identity trailer");
  let mut cluster_id = [0_u8; 16];
  cluster_id.copy_from_slice(&tail[8..24]);
  let mut history_id = [0_u8; 16];
  history_id.copy_from_slice(&tail[24..40]);
  let generation = u64::from_le_bytes(tail[40..48].try_into().expect("gen slice"));
  DatasetIdentity::new(cluster_id, history_id, generation).expect("valid DatasetIdentity")
}

fn copy_dir_files(src: &Path, dst: &Path) {
  fs::create_dir_all(dst).expect("mkdir dst");
  for ent in fs::read_dir(src).expect("read_dir src") {
    let ent = ent.expect("dir entry");
    if ent.file_type().expect("ftype").is_file() {
      fs::copy(ent.path(), dst.join(ent.file_name())).expect("copy region file");
    }
  }
}

fn preplanned_mesh(cfg: &DaemonCfg, cores: usize, shards: u32) -> KvNodeMesh {
  let mesh = KvNodeMesh::new(cores, shards);
  if let Some(dir) = cfg.engine.shared.data_dir.as_deref() {
    let _ = mesh.plan_cache_budget_for_dir(dir);
  }
  mesh
}

async fn seed_shard_format(obj: &NodeObjStore, shard_count: u32) {
  let mut raw = [0_u8; 28];
  raw[0..4].copy_from_slice(b"ADSF");
  raw[4..6].copy_from_slice(&1_u16.to_le_bytes());
  raw[6..8].copy_from_slice(&1_u16.to_le_bytes());
  raw[8..12].copy_from_slice(&shard_count.to_le_bytes());
  assert!(crc32c_simd::seal_tagged_frame(&mut raw));
  let key = ObjKey::parse("sys/kv/shard_format").expect("shard format key");
  obj
    .put(&key, &raw, PutCond::if_absent())
    .await
    .expect("seed shard format");
}

#[test]
fn st1_09_local_multicore_race_warm_hit_and_reused_dir_isolation() {
  let root = CleanDir(unique_dir("local-mc"));
  let dir1 = root.0.join("node1");
  fs::create_dir_all(&dir1).expect("dir1");

  let mut cfg1 = base_cfg(&dir1);
  cfg1.engine.shared.node_id = Some(1);
  cfg1.engine.shared.worker_core_cnt = 2;
  cfg1.node.enabled_role_li = vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Consensus];
  cfg1.node.cluster_id = Some(1);
  cfg1.node.peer_listen = Some(free_peer_block());
  cfg1.node.shard_count = Some(2);
  cfg1.node.init_shard_li = Some(vec![0, 1]);
  let roles1 = validate_node_roles(&cfg1, CompiledRoleMask::current(), &[]).expect("roles1");

  // Phase 1: 2-core concurrent startup exercises Local vs Remote cluster_id + PutCond::if_absent race.
  let mesh1 = preplanned_mesh(&cfg1, 2, 2);
  let (b0_tx, b0_rx) = mpmc::one_async::<()>();
  let (b1_tx, b1_rx) = mpmc::one_async::<()>();
  let shared_key = b"k/st1_09/shared_key".to_vec();
  let key_p1 = shared_key.clone();
  let cfg1_p1 = cfg1.clone();
  let mesh1_p1 = mesh1.clone();
  let plan1 = run_each_unpinned_with(
    2,
    |_, _, b| b,
    move |ctx| {
      let c = cfg1_p1.clone();
      let m = mesh1_p1.clone();
      let k = key_p1.clone();
      let (sig_tx, wait_rx) = if ctx.core_idx == 0 {
        (b0_tx.clone(), b1_rx.clone())
      } else {
        (b1_tx.clone(), b0_rx.clone())
      };
      async move {
        let stop = Shutdown::new();
        let mut hs = Vec::new();
        let res = async {
          let (obj_opt, obj_hs) = boot_node_obj(&c, roles1, ctx.core_idx, &stop)
            .await
            .map_err(|e| e.to_string())?;
          hs.extend(obj_hs);
          let obj_keep = obj_opt.clone();
          if let Some(wh) = boot_node_witness_with_relay(
            &c,
            roles1,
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
            roles1,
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
          if ctx.core_idx == 0 {
            let fence = [kv.shard_fence(&k).map_err(|e| e.to_string())?];
            kv.write_batch(
              &fence,
              &[WriteItem {
                key: k.clone(),
                op: WriteOp::Put(vec![0x11_u8; 4096]),
                cond: WriteCond::None,
              }],
              None,
            )
            .await
            .map_err(|e| e.to_string())?;
            assert_eq!(
              kv.get(&k, None, None)
                .await
                .map_err(|e| e.to_string())?
                .as_deref(),
              Some(vec![0x11_u8; 4096].as_slice())
            );
          }
          Ok::<_, String>((kv, obj_keep))
        }
        .await;
        // Release the peer core first so both finish assertions before teardown.
        let _ = sig_tx.try_send(());
        let _ = wait_rx.recv().await;
        let out = match res {
          Ok((kv, obj)) => {
            drop((kv, obj));
            Ok(())
          }
          Err(err) => Err(err),
        };
        stop.trigger();
        for h in hs {
          let _ = h.await;
        }
        out
      }
    },
  );
  assert_eq!(plan1.expect("run_each_unpinned_with"), vec![Ok(()), Ok(())]);

  let id_core0 = read_region_dataset_id(&dir1.join("cache-core-0"));
  let id_core1 = read_region_dataset_id(&dir1.join("cache-core-1"));
  assert_eq!(
    id_core0, id_core1,
    "Local core 0 and Remote core 1 must converge to identical DatasetIdentity"
  );
  assert_eq!(id_core0.generation, 1);

  // Phase 2: Warm restart on same node/dir must keep identical DatasetIdentity and Strict reopen succeeds.
  let rt = Runtime::new().expect("rt");
  rt.block_on(Box::pin(async {
    let budget =
      clamp_budget_for_dir(mesh1.cache_budget().expect("budget"), 2, &dir1).expect("clamp");
    let mut rcfg = RegionCfg::new(
      dir1.join("cache-core-0"),
      budget.region_cnt,
      budget.region_byte,
    )
    .with_dataset_id(id_core0);
    rcfg.direct = true;
    rcfg.fixed_buf_slots = 64;
    rcfg.recover_mode = RecoverMode::Strict;
    let strict = open_region_cache(current_driver(), rcfg)
      .await
      .expect("strict warm reopen with matching DatasetIdentity");
    assert_eq!(strict.corrupt_cnt(), 0);
    strict.close().await.expect("close strict");
  }));

  // Phase 3: Fresh dataset (node 2) reusing node 1's cache-core-0 must reject stale blocks and bind a new identity.
  let dir2 = root.0.join("node2");
  fs::create_dir_all(&dir2).expect("dir2");
  copy_dir_files(&dir1.join("cache-core-0"), &dir2.join("cache-core-0"));

  let mut cfg2 = base_cfg(&dir2);
  cfg2.engine.shared.node_id = Some(1);
  cfg2.node.enabled_role_li = vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Consensus];
  cfg2.node.cluster_id = Some(1);
  cfg2.node.peer_listen = Some(free_peer_block());
  cfg2.node.shard_count = Some(2);
  cfg2.node.init_shard_li = Some(vec![0, 1]);
  let roles2 = validate_node_roles(&cfg2, CompiledRoleMask::current(), &[]).expect("roles2");

  rt.block_on(Box::pin(async {
    let stop = Shutdown::new();
    let mesh2 = preplanned_mesh(&cfg2, 1, 2);
    let (obj2, mut hs2) = boot_node_obj(&cfg2, roles2, 0, &stop).await.expect("obj2");
    // Fresh node 2 already has authoritative shard format before reusing node 1's cache dir.
    seed_shard_format(obj2.as_ref().expect("obj2 store"), 2).await;
    if let Some(wh) =
      boot_node_witness_with_relay(&cfg2, roles2, 1, 0, Some(mesh2.witness().clone()), &stop)
        .await
        .expect("w2")
    {
      hs2.push(wh);
    }
    let opts2 = NodeKvBootOpts {
      node_id: 1,
      core_idx: 0,
      obj: obj2,
      mesh: Some(mesh2),
    };
    let (kv2_opt, khs2) = boot_node_kv_with_mesh(&cfg2, roles2, opts2, &stop)
      .await
      .expect("kv2");
    hs2.extend(khs2);
    let kv2 = kv2_opt.expect("kv2");
    let fence = [kv2.shard_fence(&shared_key).expect("fence2")];
    let items = [WriteItem {
      key: shared_key.clone(),
      op: WriteOp::Put(vec![0x22_u8; 4096]),
      cond: WriteCond::None,
    }];
    kv2.write_batch(&fence, &items, None).await.expect("put2");
    assert_eq!(
      kv2
        .get(&shared_key, None, None)
        .await
        .expect("get2")
        .as_deref(),
      Some(vec![0x22_u8; 4096].as_slice())
    );
    drop(kv2);
    stop.trigger();
    for h in hs2 {
      let _ = h.await;
    }
  }));

  let id_node2 = read_region_dataset_id(&dir2.join("cache-core-0"));
  assert_ne!(id_node2.cluster_id, id_core0.cluster_id);
  assert_ne!(id_node2.history_id, id_core0.history_id);
}

#[test]
fn st1_09_ec_pool_multicore_and_multipeer_remote_share_canonical_identity() {
  let root = CleanDir(unique_dir("ec-pool"));

  // Part A: Single-host 2-drive EC pool (2 cores: Core 0 Pool vs Core 1 Remote).
  let single_dir = root.0.join("single_pool");
  fs::create_dir_all(single_dir.join("d0")).expect("single d0");
  fs::create_dir_all(single_dir.join("d1")).expect("single d1");
  let mut cfg_single = base_cfg(&single_dir);
  cfg_single.engine.shared.node_id = Some(1);
  cfg_single.engine.shared.worker_core_cnt = 2;
  cfg_single.node.enabled_role_li = vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Consensus];
  cfg_single.node.cluster_id = Some(1);
  cfg_single.node.peer_listen = Some(free_peer_block());
  cfg_single.node.shard_count = Some(2);
  cfg_single.node.init_shard_li = Some(vec![0, 1]);
  cfg_single.node.nvme_li = vec![
    NvmeDeviceCfg {
      path: single_dir.join("d0"),
      io_budget_cost: 2048,
      ec_k: 1,
      ec_m: 1,
    },
    NvmeDeviceCfg {
      path: single_dir.join("d1"),
      io_budget_cost: 2048,
      ec_k: 1,
      ec_m: 1,
    },
  ];
  let roles_single =
    validate_node_roles(&cfg_single, CompiledRoleMask::current(), &[]).expect("roles single");
  let mesh_single = preplanned_mesh(&cfg_single, 2, 2);
  let (b0_tx, b0_rx) = mpmc::one_async::<()>();
  let (b1_tx, b1_rx) = mpmc::one_async::<()>();
  let single_res = run_each_unpinned_with(
    2,
    |_, _, b| b,
    move |ctx| {
      let c = cfg_single.clone();
      let m = mesh_single.clone();
      let (sig_tx, wait_rx) = if ctx.core_idx == 0 {
        (b0_tx.clone(), b1_rx.clone())
      } else {
        (b1_tx.clone(), b0_rx.clone())
      };
      async move {
        let stop = Shutdown::new();
        let mut hs = Vec::new();
        let res = async {
          let (obj_opt, obj_hs) = boot_node_obj(&c, roles_single, ctx.core_idx, &stop)
            .await
            .map_err(|e| e.to_string())?;
          hs.extend(obj_hs);
          let obj_for_check = obj_opt.clone().expect("pool or remote obj");
          if let Some(wh) = boot_node_witness_with_relay(
            &c,
            roles_single,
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
            roles_single,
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
          assert!(kv_opt.is_some());
          if ctx.core_idx == 0 {
            // Confirm sys/kv/dataset_gen lives inside PoolCluster's logical object namespace.
            let dkey = ObjKey::parse("sys/kv/dataset_gen").map_err(|e| e.to_string())?;
            let stored = obj_for_check.get(&dkey).await.map_err(|e| e.to_string())?;
            assert_eq!(stored.data.len(), 36);
          }
          Ok::<_, String>((kv_opt, obj_for_check))
        }
        .await;
        // Release the peer core first so both finish assertions before teardown.
        let _ = sig_tx.try_send(());
        let _ = wait_rx.recv().await;
        let out = match res {
          Ok((kv, obj)) => {
            drop((kv, obj));
            Ok(())
          }
          Err(err) => Err(err),
        };
        stop.trigger();
        for h in hs {
          let _ = h.await;
        }
        out
      }
    },
  );
  assert_eq!(
    single_res.expect("single pool run_each_unpinned_with"),
    vec![Ok(()), Ok(())]
  );
  let id_single_c0 = read_region_dataset_id(&single_dir.join("cache-core-0"));
  let id_single_c1 = read_region_dataset_id(&single_dir.join("cache-core-1"));
  assert_eq!(
    id_single_c0, id_single_c1,
    "Pool core 0 and Remote core 1 must resolve identical DatasetIdentity"
  );

  // Part B: Multi-host 2-node EC pool (Pool on node 1 vs Remote on standalone role-kv nodes via Peer 0 & Peer 1).
  let p0_dir = root.0.join("obj0");
  let p1_dir = root.0.join("obj1");
  let kv_a_dir = root.0.join("kv_a");
  let kv_b_dir = root.0.join("kv_b");
  for d in [&p0_dir, &p1_dir, &kv_a_dir, &kv_b_dir] {
    fs::create_dir_all(d).expect("mkdir");
  }

  let (pb0, pb1) = free_peer_block_pair();
  let obj_peers = vec![peer_offset(pb0, 1), peer_offset(pb1, 1)];
  let witness_addr = peer_offset(pb0, 2);

  let make_pool_node = |dir: &Path, node_id: u32, peer_base: SocketAddr, primary: bool| {
    let mut cfg = base_cfg(dir);
    cfg.engine.shared.node_id = Some(node_id);
    cfg.node.peer_listen = Some(peer_base);
    cfg.node.obj_peer_li = obj_peers.clone();
    cfg.node.consensus_peer_li = vec![(1, witness_addr)];
    cfg.node.shard_count = Some(2);
    cfg.node.enabled_role_li = if primary {
      cfg.node.cluster_id = Some(1);
      cfg.node.init_shard_li = Some(vec![0, 1]);
      vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Consensus]
    } else {
      vec![NodeRole::Obj]
    };
    cfg.node.nvme_li = vec![
      NvmeDeviceCfg {
        path: dir.join("d0"),
        io_budget_cost: 2048,
        ec_k: 1,
        ec_m: 1,
      },
      NvmeDeviceCfg {
        path: dir.join("d1"),
        io_budget_cost: 2048,
        ec_k: 1,
        ec_m: 1,
      },
    ];
    fs::create_dir_all(&cfg.node.nvme_li[0].path).expect("d0");
    fs::create_dir_all(&cfg.node.nvme_li[1].path).expect("d1");
    cfg
  };

  let mut cfg_p0 = make_pool_node(&p0_dir, 1, pb0, true);
  let sock_p0 = PathBuf::from(format!(
    "/tmp/anydb-st109-{}-{}.sock",
    process::id(),
    cfg_p0.admin_listen.port()
  ));
  let _ = fs::remove_file(&sock_p0);
  cfg_p0.admin_uds = Some(sock_p0.clone());
  let cfg_p1 = make_pool_node(&p1_dir, 2, pb1, false);
  let admins = [cfg_p0.admin_listen, cfg_p1.admin_listen];
  let (tx0, rx0) = mpmc::null_async();
  let (tx1, rx1) = mpmc::null_async();
  let h0 = ThreadBuilder::new()
    .stack_size(8 * 1024 * 1024)
    .spawn(move || run_generic_topology_until_unpinned(cfg_p0, rx0))
    .expect("spawn p0");
  let h1 = ThreadBuilder::new()
    .stack_size(8 * 1024 * 1024)
    .spawn(move || run_generic_topology_until_unpinned(cfg_p1, rx1))
    .expect("spawn p1");
  if let Err(uds_err) = send_uds_init(&sock_p0, &[&h0, &h1]) {
    let _ = fs::remove_file(&sock_p0);
    drop((tx0, tx1));
    let p0_out = describe_join(h0.join());
    let p1_out = describe_join(h1.join());
    panic!("send_uds_init failed: {uds_err}; p0={p0_out}; p1={p1_out}");
  }
  let _ = fs::remove_file(&sock_p0);
  wait_healthz_ready(&admins, &[&h0, &h1]);

  let make_remote_kv = |dir: &Path, node_id: u32, obj_peer: SocketAddr| {
    let mut cfg = base_cfg(dir);
    cfg.engine.shared.node_id = Some(node_id);
    cfg.node.enabled_role_li = vec![NodeRole::Kv];
    cfg.node.obj_peer_li = vec![obj_peer];
    cfg.node.consensus_peer_li = vec![(1, witness_addr)];
    cfg.node.peer_listen = Some(free_peer_block());
    cfg.node.shard_count = Some(2);
    cfg
  };
  let cfg_kv_a = make_remote_kv(&kv_a_dir, 3, obj_peers[0]);
  let cfg_kv_b = make_remote_kv(&kv_b_dir, 4, obj_peers[1]);
  let roles_kv =
    validate_node_roles(&cfg_kv_a, CompiledRoleMask::current(), &[]).expect("roles kv");

  let rt = Runtime::new().expect("rt");
  rt.block_on(Box::pin(async {
    let stop = Shutdown::new();
    let (mut kv_li, mut all_hs) = (Vec::new(), Vec::new());
    for (node_id, kv_cfg) in [(3, &cfg_kv_a), (4, &cfg_kv_b)] {
      let (rem_opt, rem_hs) = boot_node_obj(kv_cfg, roles_kv, 0, &stop)
        .await
        .expect("rem obj");
      assert!(rem_hs.is_empty());
      let mesh = preplanned_mesh(kv_cfg, 1, 2);
      let opts = NodeKvBootOpts {
        node_id,
        core_idx: 0,
        obj: rem_opt,
        mesh: Some(mesh),
      };
      let (kv_opt, kv_hs) = boot_node_kv_with_mesh(kv_cfg, roles_kv, opts, &stop)
        .await
        .expect("boot remote kv");
      kv_li.push(kv_opt.expect("remote kv"));
      all_hs.extend(kv_hs);
    }
    drop(kv_li);
    stop.trigger();
    for h in all_hs {
      let _ = h.await;
    }
  }));

  drop((tx0, tx1));
  h0.join().expect("join p0").expect("p0 clean");
  h1.join().expect("join p1").expect("p1 clean");

  let id_pool = read_region_dataset_id(&p0_dir.join("cache-core-0"));
  let id_peer0 = read_region_dataset_id(&kv_a_dir.join("cache-core-0"));
  let id_peer1 = read_region_dataset_id(&kv_b_dir.join("cache-core-0"));
  assert_eq!(id_pool, id_peer0, "Pool and Peer0 Remote must match");
  assert_eq!(id_pool, id_peer1, "Pool and Peer1 Remote must match");
}

#[test]
fn st1_09_remote_zero_vol_uuid_fails_closed() {
  let root = CleanDir(unique_dir("zero-uuid"));
  let mut cfg = base_cfg(&root.0);
  cfg.engine.shared.node_id = Some(5);
  cfg.node.enabled_role_li = vec![NodeRole::Kv, NodeRole::Consensus];
  cfg.node.cluster_id = Some(1);
  cfg.node.shard_count = Some(1);
  cfg.node.peer_listen = Some(free_peer_block());

  let rt = Runtime::new().expect("rt");
  rt.block_on(Box::pin(async {
    let stop = Shutdown::new();
    let mesh = preplanned_mesh(&cfg, 1, 1);
    let ep = PlainEndpoint::bind(
      current_net_core(),
      SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
      PlainCfg::new(DcidRoute::new(0, 1)).with_mode(PlainMode::Crc32c),
    )
    .expect("bind srv");
    let srv_addr = ep.local_addr().expect("srv addr");
    cfg.node.obj_peer_li = vec![srv_addr];
    let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[]).expect("roles");
    let witness_h =
      boot_node_witness_with_relay(&cfg, roles, 5, 0, Some(mesh.witness().clone()), &stop)
        .await
        .expect("witness");
    let srv = ObjRpcServer::new(ep, MemObjStore::new());
    let srv_task = spawn_local(async move {
      let _ = srv.serve().await;
    });
    let cli_ep = PlainEndpoint::bind(
      current_net_core(),
      SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
      PlainCfg::new(DcidRoute::new(0, 2)).with_mode(PlainMode::Crc32c),
    )
    .expect("bind cli");
    let conn = cli_ep.connect(srv_addr).await.expect("connect");
    let client = bulk_peer(RpcClient::new(conn), 0, Duration::from_secs(2));
    assert_eq!(client.query_cluster_identity().await.expect("rpc"), None);

    let opts = NodeKvBootOpts {
      node_id: 5,
      core_idx: 0,
      obj: Some(NodeObjStore::Remote(Rc::new(client))),
      mesh: Some(mesh),
    };
    let err = boot_node_kv_with_mesh(&cfg, roles, opts, &stop)
      .await
      .err()
      .expect("zero vol_uuid remote store must fail closed");
    assert!(
      err.to_string().contains("cluster_identity") || err.to_string().contains("zero"),
      "unexpected error: {err}"
    );
    stop.trigger();
    srv_task.cancel();
    if let Some(wh) = witness_h {
      let _ = wh.await;
    }
  }));
}
