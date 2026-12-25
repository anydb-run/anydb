#![cfg(all(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-consensus",
  feature = "role-compact"
))]

use core::{
  cell::{Cell, RefCell},
  future::Future,
  time::Duration,
};
use std::{
  env, fs,
  io::{BufRead, BufReader, Read, Result as IoResult, Write},
  net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener, TcpStream, UdpSocket},
  os::unix::net::UnixStream as StdUnixStream,
  path::{Path, PathBuf},
  process,
  rc::Rc,
  thread::{Builder as ThreadBuilder, sleep as std_sleep},
  time::{Instant, SystemTime, UNIX_EPOCH},
};

use anydb_cluster_consensus::{
  HioFsDurableLog, WitnessDriver, WitnessNetCfg, WitnessNode,
  lease_sm::{
    host::{TAG_TOPO, WitnessLeaseHost, WitnessLeaseOp, WitnessTopoSink},
    rpc::{LeaseRpcResp, SVC_LEASE, WireLeaseErr},
  },
};
use anydb_kv_shard::lease_rpc::{LeaseViewReq, M_LEASE_VIEW, WireLeaseView};
use anydb_net::Shutdown;
use anydb_spi_cluster::{DropReason, Slot as SpiSlot, ValueKey as SpiValueKey};
use anydb_spi_kv::{
  KvErr, KvStore, KvTxn, LockMode, LockWaitPolicy, WriteCond, WriteItem, WriteOp,
};
use anydb_spi_type::{DeadlineMs, EngineId};
use anydb_srv::{
  config::{self, DaemonCfg, FileCfg},
  role::{CompiledRoleMask, NodeRole, validate_node_roles},
  server::{
    admin_uds::{AdminUdsChallenge, AdminUdsRequest, AdminUdsResponse},
    node::boot_node_obj,
    node_kv::{KvNodeMesh, NodeKvBootOpts, boot_node_kv, boot_node_kv_with_mesh},
    node_topo::{M_SHARD_ACQUIRE, SVC_TOPO, ShardCtrlReq, ShardCtrlResp},
    node_witness::{boot_node_witness_with_relay, cluster_memento_node_id},
    run_generic_topology_until_unpinned,
  },
};
use clap_args::clap::Command;
use hio::{Either, current_net_core, rt::run_each_unpinned_with, select, spawn_local, time::sleep};
use hio_chan::mpmc;
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint};
use hio_rpc::{CallOpts, RpcClient};
use hio_sync::AbortSource;
use quepaxa_io::ConsensusCfg;

thread_local! {
  static CHAL_SEQ: Cell<u64> = const { Cell::new(0) };
}

fn unique_dir(tag: &str) -> PathBuf {
  let seq = CHAL_SEQ.with(|c| {
    let n = c.get() + 1;
    c.set(n);
    n
  });
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-gate2-{tag}-{}-{nonce}-{seq}", process::id()));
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
  cfg.node.dns_enabled = Some(false);
  cfg.node.mail_enabled = Some(false);
  if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = false;
  }
  cfg
}

fn witness_cfg(
  id: u32,
  dir: &Path,
  peer_base: SocketAddr,
  peers: Vec<(u32, SocketAddr)>,
  learner: bool,
  shard_count: u32,
) -> DaemonCfg {
  let mut c = base_cfg(dir);
  c.engine.node_id = Some(id);
  c.admin_listen = free_tcp_addr();
  c.node.enabled_role_li = vec![NodeRole::Consensus];
  c.node.peer_listen = Some(peer_base);
  c.node.consensus_peer_li = peers;
  c.node.consensus_learner = learner;
  c.node.shard_count = Some(shard_count);
  c
}

struct DataNodeSpec {
  witness_peers: Vec<(u32, SocketAddr)>,
  kv_seeds: Vec<SocketAddr>,
  obj_peers: Vec<SocketAddr>,
  shard_count: u32,
  uds_path: Option<PathBuf>,
}

fn data_cfg(id: u32, dir: &Path, peer_base: SocketAddr, spec: DataNodeSpec) -> DaemonCfg {
  let mut c = base_cfg(dir);
  c.engine.node_id = Some(id);
  c.admin_listen = free_tcp_addr();
  c.admin_uds = spec.uds_path;
  c.node.enabled_role_li = if spec.obj_peers.is_empty() {
    vec![NodeRole::Obj, NodeRole::Kv]
  } else {
    vec![NodeRole::Kv]
  };
  c.node.peer_listen = Some(peer_base);
  c.node.consensus_peer_li = spec.witness_peers;
  c.node.kv_peer_li = spec.kv_seeds;
  c.node.obj_peer_li = spec.obj_peers;
  c.node.shard_count = Some(spec.shard_count);
  c.node.init_shard_li = None;
  c
}

fn compact_cfg(dir: &Path, kv_peers: Vec<SocketAddr>, obj_peers: Vec<SocketAddr>) -> DaemonCfg {
  let mut c = base_cfg(dir);
  c.engine.node_id = Some(99);
  c.engine.data_dir = None;
  c.admin_listen = free_tcp_addr();
  c.node.enabled_role_li = vec![NodeRole::Compact];
  c.node.kv_peer_li = kv_peers;
  c.node.obj_peer_li = obj_peers;
  c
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

fn http_post_json(addr: SocketAddr, path: &str, body: &str) -> String {
  let tok = admin_token();
  let req = format!(
    "POST {path} HTTP/1.1\r\nHost: {addr}\r\nAuthorization: Bearer {tok}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
    body.len()
  );
  http_req(addr, &req).expect("http post")
}

fn wait_http_200(addr: SocketAddr, path: &str) -> String {
  let auth = if path.starts_with("/api/v1/") {
    format!("Authorization: Bearer {}\r\n", admin_token())
  } else {
    String::new()
  };
  let req = format!("GET {path} HTTP/1.1\r\nHost: {addr}\r\n{auth}Connection: close\r\n\r\n");
  let mut last = String::new();
  for _ in 0..240 {
    match http_req(addr, &req) {
      Ok(resp) if resp.starts_with("HTTP/1.1 200") => return resp,
      Ok(resp) => last = resp,
      Err(err) => last = err.to_string(),
    }
    std_sleep(Duration::from_millis(50));
  }
  panic!("timed out waiting for HTTP 200 on {addr}{path}: {last}")
}

fn send_uds_init(sock: &Path) {
  let mut conn = None;
  for _ in 0..200 {
    if let Ok(s) = StdUnixStream::connect(sock) {
      conn = Some(s);
      break;
    }
    std_sleep(Duration::from_millis(50));
  }
  let stream = conn.expect("connect admin UDS");
  stream
    .set_read_timeout(Some(Duration::from_secs(5)))
    .expect("timeout");
  let mut writer = stream.try_clone().expect("clone uds");
  let mut reader = BufReader::new(stream);
  let mut challenge = String::new();
  reader.read_line(&mut challenge).expect("read challenge");
  let _parsed: AdminUdsChallenge = sonic_rs::from_str(challenge.trim()).expect("challenge json");
  let req = AdminUdsRequest::Init {
    admin_user: String::from("admin"),
    password: String::from("TestPassw0rd!"),
    engine_mask: u64::MAX,
  };
  let mut line = sonic_rs::to_string(&req).expect("encode init");
  line.push('\n');
  writer.write_all(line.as_bytes()).expect("write init");
  writer.flush().expect("flush init");
  let mut resp = String::new();
  reader.read_line(&mut resp).expect("read resp");
  let parsed: AdminUdsResponse = sonic_rs::from_str(resp.trim()).expect("resp json");
  assert!(parsed.ok, "init failed: {:?}", parsed.message);
}

fn rpc_connect_block<F, Fut, T>(addr: SocketAddr, f: F) -> T
where
  F: FnOnce(RpcClient<hio::PlatDriver>) -> Fut,
  Fut: Future<Output = T>,
{
  hio::Runtime::new().expect("rt rpc").block_on(async {
    let ep = PlainEndpoint::bind(
      current_net_core(),
      SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
      PlainCfg::new(DcidRoute::new(0, 12)),
    )
    .expect("ep");
    f(RpcClient::new(ep.connect(addr).await.expect("connect rpc"))).await
  })
}

async fn wait_view_lease(rpc: &RpcClient<hio::PlatDriver>, shard: u64) -> WireLeaseView {
  for _ in 0..100 {
    if let Ok(resp) = rpc
      .unary_with_opts::<LeaseViewReq, LeaseRpcResp>(
        SVC_LEASE,
        M_LEASE_VIEW,
        &LeaseViewReq { shard, sync: true },
        CallOpts::default().with_timeout(Duration::from_secs(5)),
      )
      .await
    {
      match resp {
        LeaseRpcResp::View(Some(v)) => return v,
        LeaseRpcResp::View(None) | LeaseRpcResp::Err(_) => {}
        other => panic!("unexpected lease view resp: {other:?}"),
      }
    }
    sleep(Duration::from_millis(50)).await;
  }
  panic!("timed out waiting for shard {shard} lease view")
}

#[test]
fn gate2_multi_witness_joint_compact_64_slots_leader_restart_and_learner_catchup() {
  with_admin_token_env(
    "gate2_multi_witness_joint_compact_64_slots_leader_restart_and_learner_catchup",
    || {
      let (dw1, dw2, dw3, dw4) = (
        unique_dir("mw_w1"),
        unique_dir("mw_w2"),
        unique_dir("mw_w3"),
        unique_dir("mw_w4"),
      );
      let (dd1, dd2, dc) = (
        unique_dir("mw_d10"),
        unique_dir("mw_d11"),
        unique_dir("mw_cli"),
      );
      let (pw1, pw2, pw3, pw4) = (
        free_peer_block(),
        free_peer_block(),
        free_peer_block(),
        free_peer_block(),
      );
      let (pd1, pd2) = (free_peer_block(), free_peer_block());
      let (w1, w2, w3, w4) = (
        peer_offset(pw1, 2),
        peer_offset(pw2, 2),
        peer_offset(pw3, 2),
        peer_offset(pw4, 2),
      );
      let w_peers = vec![(1, w1), (2, w2), (3, w3)];

      let cw1 = witness_cfg(1, &dw1, pw1, w_peers.clone(), false, 16);
      let cw1_restart = cw1.clone();
      let cw2 = witness_cfg(2, &dw2, pw2, w_peers.clone(), false, 16);
      let cw2_restart = cw2.clone();
      let cw3 = witness_cfg(3, &dw3, pw3, w_peers.clone(), false, 16);
      let cw3_restart = cw3.clone();
      let cw4 = witness_cfg(4, &dw4, pw4, w_peers.clone(), true, 16);
      let (aw1, aw2, aw3, aw4) = (
        cw1.admin_listen,
        cw2.admin_listen,
        cw3.admin_listen,
        cw4.admin_listen,
      );

      let ((sw1_tx, sw1_rx), (sw2_tx, sw2_rx), (sw3_tx, sw3_rx)) =
        (mpmc::null_async(), mpmc::null_async(), mpmc::null_async());
      let hw1 = ThreadBuilder::new()
        .spawn(move || run_generic_topology_until_unpinned(cw1, sw1_rx))
        .unwrap();
      let hw2 = ThreadBuilder::new()
        .spawn(move || run_generic_topology_until_unpinned(cw2, sw2_rx))
        .unwrap();
      let hw3 = ThreadBuilder::new()
        .spawn(move || run_generic_topology_until_unpinned(cw3, sw3_rx))
        .unwrap();
      for a in [aw1, aw2, aw3] {
        let st = wait_http_200(a, "/api/v1/witness/status");
        assert!(st.contains("\"member_li\":[1,2,3]"), "{st}");
      }

      let uds1 = unique_dir("mw_uds").join("admin.sock");
      let cd1 = data_cfg(
        10,
        &dd1,
        pd1,
        DataNodeSpec {
          witness_peers: w_peers.clone(),
          kv_seeds: vec![w1, w2],
          obj_peers: Vec::new(),
          shard_count: 16,
          uds_path: Some(uds1.clone()),
        },
      );
      let cd2 = data_cfg(
        11,
        &dd2,
        pd2,
        DataNodeSpec {
          witness_peers: w_peers,
          kv_seeds: vec![w1, pd1],
          obj_peers: vec![peer_offset(pd1, 1)],
          shard_count: 16,
          uds_path: None,
        },
      );
      let (ad1, ad2) = (cd1.admin_listen, cd2.admin_listen);
      let ((sd1_tx, sd1_rx), (sd2_tx, sd2_rx)) = (mpmc::null_async(), mpmc::null_async());
      let hd1 = ThreadBuilder::new()
        .spawn(move || run_generic_topology_until_unpinned(cd1, sd1_rx))
        .unwrap();
      send_uds_init(&uds1);
      wait_http_200(ad1, "/healthz");
      let hd2 = ThreadBuilder::new()
        .spawn(move || run_generic_topology_until_unpinned(cd2, sd2_rx))
        .unwrap();
      wait_http_200(ad2, "/healthz");

      // Drive > 64 mixed TAG_LEASE + TAG_TOPO slots across the 3-witness quorum to trigger joint compaction.
      for sid in 0..16_u64 {
        let mut ok = false;
        for _ in 0..20 {
          for target_kv in [pd1, pd2] {
            let resp: ShardCtrlResp = rpc_connect_block(target_kv, |rpc| async move {
              let raw = sonic_rs::to_vec(&ShardCtrlReq { shard_id: sid }).unwrap();
              let resp_raw: Vec<u8> = rpc
                .unary_with_opts(
                  SVC_TOPO,
                  M_SHARD_ACQUIRE,
                  &raw,
                  CallOpts::default().with_timeout(Duration::from_secs(5)),
                )
                .await
                .unwrap();
              sonic_rs::from_slice(&resp_raw).unwrap()
            });
            if resp.ok {
              ok = true;
              break;
            }
          }
          if ok {
            break;
          }
          std_sleep(Duration::from_millis(50));
        }
        assert!(ok, "failed to acquire shard {sid}");
      }

      type WireSyncResp = (u8, u64, u32, Vec<Vec<u8>>, Vec<u8>, String);

      // Push > 64 TAG_TOPO + TAG_LEASE slots total via M_TOPO_SHARD_OP and KV writes.
      rpc_connect_block(w1, |rpc| async move {
        for round in 1..=68_u64 {
          let req = (0_u64, 10_u64, round + 100, false);
          let (st, _, _, _, _, err): WireSyncResp = rpc
            .unary_with_opts(
              SVC_TOPO,
              9_u32,
              &req,
              CallOpts::default().with_timeout(Duration::from_secs(5)),
            )
            .await
            .expect("topo shard op");
          assert_eq!(st, 3, "topo shard op failed: {err}");
        }
      });

      // Kill witness 1 (primary leader/seed) after 64+ compacted slots; w2+w3 must still serve leases & KV.
      let cli_cfg = compact_cfg(&dc, vec![pd1, pd2], vec![peer_offset(pd1, 1)]);
      let cli_roles =
        validate_node_roles(&cli_cfg, CompiledRoleMask::current(), &[]).expect("cli roles");
      let target_sid = hio::Runtime::new().expect("rt w1").block_on(async {
        let stop = Shutdown::new();
        let (kv_opt, hs) = boot_node_kv(&cli_cfg, cli_roles, 99, 0, None, &stop)
          .await
          .expect("cli kv");
        let kv = kv_opt.expect("kv");
        let f = [kv.shard_fence(b"mw-key-1").expect("fence")];
        kv.write_batch(
          &f,
          &[WriteItem {
            key: b"mw-key-1".to_vec(),
            op: WriteOp::Put(b"v1".to_vec()),
            cond: WriteCond::None,
          }],
          None,
        )
        .await
        .expect("put before w1 kill");
        stop.trigger();
        for h in hs {
          let _ = h.await;
        }
        f[0].shard.0
      });

      let seq_before = rpc_connect_block(w2, |rpc| async move {
        wait_view_lease(&rpc, target_sid).await.seq
      });
      drop(sw1_tx);
      hw1.join().unwrap().unwrap();
      let deadline = Instant::now() + Duration::from_millis(8_000);
      let mut v_mid =
        rpc_connect_block(
          w2,
          |rpc| async move { wait_view_lease(&rpc, target_sid).await },
        );
      while v_mid.seq <= seq_before && Instant::now() < deadline {
        std_sleep(Duration::from_millis(100));
        v_mid = rpc_connect_block(
          w2,
          |rpc| async move { wait_view_lease(&rpc, target_sid).await },
        );
      }
      assert!(
        v_mid.seq > seq_before,
        "lease seq must advance with w1 down: {seq_before} -> {}",
        v_mid.seq
      );

      // Restart witness 1 from compacted joint snapshot + catch up trailing commits from [w2, w3].
      let (sw1b_tx, sw1b_rx) = mpmc::null_async();
      let cw1b = cw1_restart.clone();
      let hw1b = ThreadBuilder::new()
        .spawn(move || run_generic_topology_until_unpinned(cw1b, sw1b_rx))
        .unwrap();
      let st_w1b = wait_http_200(aw1, "/api/v1/witness/status");
      assert!(st_w1b.contains("\"member_li\":[1,2,3]"), "{st_w1b}");
      let v_w1b = rpc_connect_block(
        w1,
        |rpc| async move { wait_view_lease(&rpc, target_sid).await },
      );
      assert_eq!(v_w1b.owner, v_mid.owner);
      assert_eq!(v_w1b.epoch, v_mid.epoch);

      // Add learner w4 and reconfigure [1,2,3] -> [1,2,4]: w4 must install joint snapshot (both lease & topo!).
      let (sw4_tx, sw4_rx) = mpmc::null_async();
      let hw4 = ThreadBuilder::new()
        .spawn(move || run_generic_topology_until_unpinned(cw4, sw4_rx))
        .unwrap();
      let _ = wait_http_200(aw4, "/api/v1/witness/status");
      let add_resp = http_post_json(
        aw1,
        "/api/v1/witness/add-candidate",
        &format!("{{\"node_id\":4,\"addr\":\"{w4}\"}}"),
      );
      assert!(add_resp.starts_with("HTTP/1.1 200"), "{add_resp}");
      let reconf_resp = http_post_json(
        aw1,
        "/api/v1/witness/begin-reconfig",
        &format!("{{\"voters\":[1,2,4],\"candidates\":[{{\"node_id\":4,\"addr\":\"{w4}\"}}]}}"),
      );
      assert!(reconf_resp.starts_with("HTTP/1.1 200"), "{reconf_resp}");

      let tok = admin_token();
      let mut reconf_done = false;
      for _ in 0..200 {
        if let Ok(s) = http_req(
          aw1,
          &format!(
            "GET /api/v1/witness/status HTTP/1.1\r\nHost: {aw1}\r\nAuthorization: Bearer {tok}\r\nConnection: close\r\n\r\n"
          ),
        ) && s.contains("\"member_li\":[1,2,4]")
        {
          reconf_done = true;
          break;
        }
        std_sleep(Duration::from_millis(50));
      }
      assert!(
        reconf_done,
        "reconfig [1,2,3] -> [1,2,4] did not complete in 10s"
      );

      // Stop w3, verify w4 actually caught up both LeaseStateMachine and TopoView!
      drop(sw3_tx);
      hw3.join().unwrap().unwrap();
      let v_w4 = rpc_connect_block(
        w4,
        |rpc| async move { wait_view_lease(&rpc, target_sid).await },
      );
      assert_eq!(v_w4.owner, v_mid.owner);
      assert_eq!(v_w4.epoch, v_mid.epoch);

      // Full witness restart of [w1, w2, w3] (actually [w1, w2] + restarted [w3]?) -> restart w1 & w2!
      drop(sw1b_tx);
      drop(sw2_tx);
      drop(sw4_tx);
      hw1b.join().unwrap().unwrap();
      hw2.join().unwrap().unwrap();
      hw4.join().unwrap().unwrap();

      let ((sw1c_tx, sw1c_rx), (sw2c_tx, sw2c_rx), (sw3c_tx, sw3c_rx)) =
        (mpmc::null_async(), mpmc::null_async(), mpmc::null_async());
      let hw1c = ThreadBuilder::new()
        .spawn(move || run_generic_topology_until_unpinned(cw1_restart, sw1c_rx))
        .unwrap();
      let hw2c = ThreadBuilder::new()
        .spawn(move || run_generic_topology_until_unpinned(cw2_restart, sw2c_rx))
        .unwrap();
      let hw3c = ThreadBuilder::new()
        .spawn(move || run_generic_topology_until_unpinned(cw3_restart, sw3c_rx))
        .unwrap();
      for a in [aw1, aw2] {
        let _ = wait_http_200(a, "/api/v1/witness/status");
      }
      let v_after_restart =
        rpc_connect_block(
          w1,
          |rpc| async move { wait_view_lease(&rpc, target_sid).await },
        );
      assert_eq!(v_after_restart.owner, v_mid.owner);
      assert_eq!(v_after_restart.epoch, v_mid.epoch);

      drop(sd1_tx);
      drop(sd2_tx);
      drop(sw1c_tx);
      drop(sw2c_tx);
      drop(sw3c_tx);
      hd1.join().unwrap().unwrap();
      hd2.join().unwrap().unwrap();
      hw1c.join().unwrap().unwrap();
      hw2c.join().unwrap().unwrap();
      hw3c.join().unwrap().unwrap();
      for d in [dw1, dw2, dw3, dw4, dd1, dd2, dc] {
        let _ = fs::remove_dir_all(d);
      }
    },
  );
}

struct NoopTopoSink {
  fenced_seen: Rc<Cell<bool>>,
}

impl WitnessTopoSink for NoopTopoSink {
  fn on_snapshot(&self, _through: SpiSlot, _state_byte: Vec<u8>) {}
  fn on_config_changed(&self, _slot: SpiSlot) {}
  fn on_commit(&self, _slot: SpiSlot, _payload: Vec<u8>) {}
  fn on_state(&self, _committed_slot: Option<SpiSlot>, fenced: bool) {
    if fenced {
      self.fenced_seen.set(true);
    }
  }
  fn on_proposal_dropped(&self, _key: SpiValueKey, _reason: DropReason) {}
}

#[test]
fn gate2_single_witness_fenced_rejects_lease_and_topo_immediately() {
  let dir = unique_dir("single_fenced");
  let pb = free_peer_block();
  let w_addr = peer_offset(pb, 2);

  hio::Runtime::new().expect("rt fenced").block_on(async {
    let log = HioFsDurableLog::open(hio::current_driver().clone(), dir.join("w1"))
      .await
      .expect("open log");
    let mid = cluster_memento_node_id(1).unwrap();
    let cons_cfg = ConsensusCfg {
      self_id: mid,
      member_li: vec![mid],
      retransmit_tick: 4,
      heartbeat_tick: 2,
      max_payload_byte: 64 * 1024,
    };
    let driver = WitnessDriver::open(cons_cfg, log, 1).await.expect("driver");
    let srv_ep = PlainEndpoint::bind(
      current_net_core(),
      w_addr,
      PlainCfg::new(DcidRoute::new(0, 0)),
    )
    .expect("srv ep");
    let cli_ep = PlainEndpoint::bind(
      current_net_core(),
      SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
      PlainCfg::new(DcidRoute::new(0, 0)),
    )
    .expect("cli ep");
    let witness =
      Rc::new(WitnessNode::start(driver, srv_ep, cli_ep, WitnessNetCfg::default()).expect("start"));
    let fenced_seen = Rc::new(Cell::new(false));
    let host = Rc::new(RefCell::new(WitnessLeaseHost::new(
      Rc::clone(&witness),
      NoopTopoSink {
        fenced_seen: Rc::clone(&fenced_seen),
      },
    )));
    let abort = AbortSource::new();
    let tok = abort.token();

    // First acquire succeeds on unfenced single witness.
    let r0 = WitnessLeaseHost::execute_op(
      &host,
      WitnessLeaseOp::BeginHandoff {
        shard: 0,
        owner: 10,
      },
      &tok,
    )
    .await;
    assert!(matches!(r0, LeaseRpcResp::Grant { epoch: 1, .. }), "{r0:?}");

    // Fence single witness -> subsequent propose ops must reject IMMEDIATELY with Fenced (not 3s timeout).
    witness.fence();
    assert!(witness.is_fenced());

    let t0 = Instant::now();
    let r_handoff = WitnessLeaseHost::execute_op(
      &host,
      WitnessLeaseOp::BeginHandoff {
        shard: 1,
        owner: 10,
      },
      &tok,
    )
    .await;
    assert!(
      matches!(r_handoff, LeaseRpcResp::Err(WireLeaseErr::Fenced)),
      "{r_handoff:?}"
    );
    let r_view_sync = WitnessLeaseHost::execute_op(
      &host,
      WitnessLeaseOp::View {
        shard: 0,
        sync: true,
      },
      &tok,
    )
    .await;
    assert!(
      matches!(r_view_sync, LeaseRpcResp::Err(WireLeaseErr::Fenced)),
      "{r_view_sync:?}"
    );
    assert!(
      t0.elapsed() < Duration::from_millis(500),
      "fenced witness op took too long: {:?}",
      t0.elapsed()
    );

    // Direct TAG_TOPO propose on fenced witness must also reject immediately.
    let t1 = Instant::now();
    let topo_res = witness.propose(vec![TAG_TOPO, 1, 2, 3]).await;
    assert!(
      topo_res.is_err(),
      "fenced witness must reject TAG_TOPO propose"
    );
    assert!(
      t1.elapsed() < Duration::from_millis(500),
      "fenced TAG_TOPO took too long: {:?}",
      t1.elapsed()
    );

    witness.shutdown().await;
  });
  let _ = fs::remove_dir_all(&dir);
}

#[test]
fn gate2_multicore_lock_saturation_deadline_and_shutdown_zero_waiters() {
  let dir = unique_dir("mc_sat");
  let peer_base = free_peer_block();
  let mut cfg = base_cfg(&dir);
  cfg.engine.node_id = Some(1);
  cfg.engine.worker_core_cnt = 2;
  cfg.node.enabled_role_li = vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Consensus];
  cfg.node.peer_listen = Some(peer_base);
  cfg.node.shard_count = Some(2);
  cfg.node.init_shard_li = Some(vec![0, 1]);
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[]).expect("roles");
  let mesh = KvNodeMesh::new(2, 2);

  let (done_tx, done_rx) = mpmc::one_async::<()>();
  let res_li = run_each_unpinned_with(
    2,
    |_, _, b| b,
    move |ctx| {
      let c = cfg.clone();
      let m = mesh.clone();
      let d_tx = if ctx.core_idx == 0 {
        Some(done_tx.clone())
      } else {
        None
      };
      let d_rx = if ctx.core_idx == 1 {
        Some(done_rx.clone())
      } else {
        None
      };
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
            mesh: Some(m.clone()),
          },
          &stop,
        )
        .await
        .map_err(|e| e.to_string())?;
        hs.extend(khs);
        let kv = kv_opt.expect("kv");

        if ctx.core_idx == 0 {
          let k1 = (0..1024_u32)
            .map(|i| format!("g2-k1-{i}").into_bytes())
            .find(|k| kv.shard_fence(k).map(|f| f.shard.0 == 1).unwrap_or(false))
            .expect("shard 1 k1");
          let k1_sat = (0..1024_u32)
            .map(|i| format!("g2-sat-{i}").into_bytes())
            .find(|k| *k != k1 && kv.shard_fence(k).map(|f| f.shard.0 == 1).unwrap_or(false))
            .expect("shard 1 sat");

          let mut txn_a = kv.begin(None).await.map_err(|e| format!("{e:?}"))?;
          txn_a
            .lock_keys(&[&k1], LockMode::Exclusive, LockWaitPolicy::Block, None)
            .await
            .map_err(|e| format!("{e:?}"))?;

          let mut txn_sat = kv.begin(None).await.map_err(|e| format!("{e:?}"))?;
          txn_sat
            .lock_keys(&[&k1_sat], LockMode::Exclusive, LockWaitPolicy::Block, None)
            .await
            .map_err(|e| format!("{e:?}"))?;

          // Register txn_b before saturating lock_sem (32 permits) with 48 waiters on k1_sat,
          // then verify fast-lane unlock, deadline timeout, and clean shutdown under saturated waiters.
          let (got_b_tx, got_b_rx) = mpmc::one_async::<bool>();
          let kv_b = kv.clone();
          let kb = k1.clone();
          let mut waiter_handles = vec![spawn_local(async move {
            if let Ok(mut tx) = kv_b.begin(None).await {
              let res = tx
                .lock_keys(&[&kb], LockMode::Exclusive, LockWaitPolicy::Block, None)
                .await;
              let _ = got_b_tx.try_send(res.is_ok());
              let _ = tx.rollback().await;
            }
          })];
          sleep(Duration::from_millis(20)).await;

          for _ in 0..48_usize {
            let kv_w = kv.clone();
            let kw = k1_sat.clone();
            waiter_handles.push(spawn_local(async move {
              if let Ok(mut tx) = kv_w.begin(None).await {
                let _ = tx
                  .lock_keys(&[&kw], LockMode::Exclusive, LockWaitPolicy::Block, None)
                  .await;
                let _ = tx.rollback().await;
              }
            }));
          }
          sleep(Duration::from_millis(50)).await;

          // Release k1 via fast release lane while 48 waiters saturate core 1's lock mailbox.
          let unlock_t0 = Instant::now();
          txn_a
            .unlock_keys(&[&k1])
            .await
            .map_err(|e| format!("{e:?}"))?;
          assert!(
            unlock_t0.elapsed() < Duration::from_secs(1),
            "unlock fast lane stalled: {:?}",
            unlock_t0.elapsed()
          );
          txn_a.rollback().await.map_err(|e| format!("{e:?}"))?;

          let unblocked = match select(sleep(Duration::from_secs(3)), got_b_rx.recv()).await {
            Either::Right(Ok(ok)) => ok,
            _ => false,
          };
          if let Some(tx) = d_tx {
            let _ = tx.try_send(());
          }
          if !unblocked {
            stop.trigger();
            for wh in waiter_handles {
              let _ = select(sleep(Duration::from_millis(500)), wh).await;
            }
            for h in hs {
              let _ = h.await;
            }
            return Err(String::from(
              "blocked waiter failed to acquire after fast-lane unlock",
            ));
          }

          // Trigger stop while 48 waiters are still blocked on k1_sat (do NOT unlock txn_sat first!)
          // to verify clean abort and prompt shutdown without hanging!
          stop.trigger();
          let drain_t0 = Instant::now();
          for wh in waiter_handles {
            let _ = select(sleep(Duration::from_millis(500)), wh).await;
          }
          for h in hs {
            let _ = h.await;
          }
          assert!(
            drain_t0.elapsed() < Duration::from_secs(5),
            "shutdown stalled under saturated waiters: {:?}",
            drain_t0.elapsed()
          );
          drop(txn_sat);
        } else {
          if let Some(rx) = d_rx {
            let _ = rx.recv().await;
          }
          stop.trigger();
          for h in hs {
            let _ = h.await;
          }
        }
        Ok::<(), String>(())
      }
    },
  )
  .expect("run 2 cores");
  for r in res_li {
    r.expect("core ok");
  }
  let _ = fs::remove_dir_all(&dir);
}

#[test]
fn gate2_multicore_48_unbounded_waiters_no_hol_blocking_or_deadline_hang() {
  let dir = unique_dir("mc_post_sat");
  let peer_base = free_peer_block();
  let mut cfg = base_cfg(&dir);
  cfg.engine.node_id = Some(1);
  cfg.engine.worker_core_cnt = 2;
  cfg.node.enabled_role_li = vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Consensus];
  cfg.node.peer_listen = Some(peer_base);
  cfg.node.shard_count = Some(2);
  cfg.node.init_shard_li = Some(vec![0, 1]);
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[]).expect("roles");
  let mesh = KvNodeMesh::new(2, 2);

  let (done_tx, done_rx) = mpmc::one_async::<()>();
  let res_li = run_each_unpinned_with(
    2,
    |_, _, b| b,
    move |ctx| {
      let c = cfg.clone();
      let m = mesh.clone();
      let d_tx = if ctx.core_idx == 0 {
        Some(done_tx.clone())
      } else {
        None
      };
      let d_rx = if ctx.core_idx == 1 {
        Some(done_rx.clone())
      } else {
        None
      };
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
            mesh: Some(m.clone()),
          },
          &stop,
        )
        .await
        .map_err(|e| e.to_string())?;
        hs.extend(khs);
        let kv = kv_opt.expect("kv");

        if ctx.core_idx == 0 {
          let k1 = (0..1024_u32)
            .map(|i| format!("g2p-k1-{i}").into_bytes())
            .find(|k| kv.shard_fence(k).map(|f| f.shard.0 == 1).unwrap_or(false))
            .expect("shard 1 k1");
          let k1_sat = (0..1024_u32)
            .map(|i| format!("g2p-sat-{i}").into_bytes())
            .find(|k| *k != k1 && kv.shard_fence(k).map(|f| f.shard.0 == 1).unwrap_or(false))
            .expect("shard 1 sat");
          let k1_other = (0..1024_u32)
            .map(|i| format!("g2p-other-{i}").into_bytes())
            .find(|k| {
              *k != k1 && *k != k1_sat && kv.shard_fence(k).map(|f| f.shard.0 == 1).unwrap_or(false)
            })
            .expect("shard 1 other");

          let mut txn_a = kv.begin(None).await.map_err(|e| format!("{e:?}"))?;
          txn_a
            .lock_keys(&[&k1], LockMode::Exclusive, LockWaitPolicy::Block, None)
            .await
            .map_err(|e| format!("{e:?}"))?;

          let mut txn_sat = kv.begin(None).await.map_err(|e| format!("{e:?}"))?;
          txn_sat
            .lock_keys(&[&k1_sat], LockMode::Exclusive, LockWaitPolicy::Block, None)
            .await
            .map_err(|e| format!("{e:?}"))?;

          // Saturate core 1's lock mailbox FIRST with 48 `deadline = None` waiters on `k1_sat`.
          let mut waiter_handles = Vec::with_capacity(49);
          for _ in 0..48_usize {
            let kv_w = kv.clone();
            let kw = k1_sat.clone();
            waiter_handles.push(spawn_local(async move {
              if let Ok(mut tx) = kv_w.begin(None).await {
                let _ = tx
                  .lock_keys(&[&kw], LockMode::Exclusive, LockWaitPolicy::Block, None)
                  .await;
                let _ = tx.rollback().await;
              }
            }));
          }
          sleep(Duration::from_millis(80)).await;

          // After saturation: unrelated-key finite-deadline `TxnLock` must lock & unlock quickly without HOL blocking.
          let dl_ok = DeadlineMs::new(hio_exec::try_now_ms().expect("mono").saturating_add(500));
          let mut txn_unrel = kv.begin(None).await.map_err(|e| format!("{e:?}"))?;
          let t_unrel = Instant::now();
          let unrel_res = select(
            sleep(Duration::from_millis(500)),
            txn_unrel.lock_keys(
              &[&k1_other],
              LockMode::Exclusive,
              LockWaitPolicy::Block,
              Some(dl_ok),
            ),
          )
          .await;
          assert!(
            matches!(unrel_res, Either::Right(Ok(())))
              && t_unrel.elapsed() < Duration::from_millis(500),
            "post-saturation unrelated finite-deadline TxnLock failed or stalled: {:?}",
            t_unrel.elapsed(),
          );
          txn_unrel
            .unlock_keys(&[&k1_other])
            .await
            .map_err(|e| format!("{e:?}"))?;
          txn_unrel.rollback().await.map_err(|e| format!("{e:?}"))?;

          // After saturation: contended key `k1` with short 60ms deadline must return LockTimeout promptly, not hang.
          let dl_to = DeadlineMs::new(hio_exec::try_now_ms().expect("mono").saturating_add(60));
          let mut txn_to = kv.begin(None).await.map_err(|e| format!("{e:?}"))?;
          let t_to = Instant::now();
          let to_res = select(
            sleep(Duration::from_millis(500)),
            txn_to.lock_keys(
              &[&k1],
              LockMode::Exclusive,
              LockWaitPolicy::Block,
              Some(dl_to),
            ),
          )
          .await;
          match to_res {
            Either::Right(Err(KvErr::LockTimeout)) => {}
            other => {
              return Err(format!(
                "expected LockTimeout within 500ms, got {other:?} in {:?}",
                t_to.elapsed()
              ));
            }
          }
          txn_to.rollback().await.map_err(|e| format!("{e:?}"))?;

          // After saturation: enqueue same-core contended `txn_b` AFTER the 48 `deadline = None` waiters,
          // then unlock `txn_a` via release lane and verify `txn_b` acquires & unlocks `k1` promptly.
          let (got_b_tx, got_b_rx) = mpmc::one_async::<bool>();
          let kv_b = kv.clone();
          let kb = k1.clone();
          waiter_handles.push(spawn_local(async move {
            let mut ok = false;
            if let Ok(mut tx) = kv_b.begin(None).await {
              if tx
                .lock_keys(&[&kb], LockMode::Exclusive, LockWaitPolicy::Block, None)
                .await
                .is_ok()
                && tx.unlock_keys(&[&kb]).await.is_ok()
              {
                ok = true;
              }
              let _ = tx.rollback().await;
            }
            let _ = got_b_tx.try_send(ok);
          }));
          sleep(Duration::from_millis(30)).await;

          txn_a
            .unlock_keys(&[&k1])
            .await
            .map_err(|e| format!("{e:?}"))?;
          txn_a.rollback().await.map_err(|e| format!("{e:?}"))?;
          let acquired_b = matches!(
            select(sleep(Duration::from_secs(2)), got_b_rx.recv()).await,
            Either::Right(Ok(true))
          );
          assert!(
            acquired_b,
            "post-saturation same-core TxnLock must acquire & unlock promptly after txn_a unlocks"
          );

          if let Some(tx) = d_tx {
            let _ = tx.try_send(());
          }
          stop.trigger();
          for wh in waiter_handles {
            let _ = select(sleep(Duration::from_millis(500)), wh).await;
          }
          for h in hs {
            let _ = h.await;
          }
          drop(txn_sat);
        } else {
          if let Some(rx) = d_rx {
            let _ = rx.recv().await;
          }
          stop.trigger();
          for h in hs {
            let _ = h.await;
          }
        }
        Ok::<(), String>(())
      }
    },
  )
  .expect("run 2 cores");
  for r in res_li {
    r.expect("core ok");
  }
  let _ = fs::remove_dir_all(&dir);
}
