#![cfg(all(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-consensus",
  feature = "role-compact"
))]

use core::{cell::Cell, future::Future, time::Duration};
use std::{
  collections::{BTreeMap, BTreeSet},
  env, fs,
  io::{BufRead, BufReader, Read, Result as IoResult, Write},
  net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener, TcpStream, UdpSocket},
  os::unix::net::UnixStream as StdUnixStream,
  path::{Path, PathBuf},
  process,
  thread::{Builder as ThreadBuilder, sleep as std_sleep},
  time::{Instant, SystemTime, UNIX_EPOCH},
};

use anydb_kv_rpc::{KvGetReq, KvGetResp, M_GET, SVC_KV};
use anydb_kv_shard::lease_rpc::{
  LeaseRevokeReq, LeaseRpcResp, LeaseViewReq, M_LEASE_REVOKE, M_LEASE_VIEW, SVC_LEASE,
  WireLeaseView,
};
use anydb_net::Shutdown;
use anydb_spi_kv::{
  KvErr, KvStore, KvTxn, LockMode, LockWaitPolicy, WriteCond, WriteItem, WriteOp,
};
use anydb_spi_type::{EngineId, NodeId};
use anydb_srv::{
  config::{self, DaemonCfg, FileCfg},
  role::{CompiledRoleMask, NodeRole, validate_node_roles},
  server::{
    admin_uds::{AdminUdsChallenge, AdminUdsRequest, AdminUdsResponse},
    node::boot_node_obj,
    node_kv::{KvNodeMesh, NodeKvBootOpts, boot_node_kv, boot_node_kv_with_mesh},
    node_topo::{
      M_SHARD_ACQUIRE, M_SHARD_DRAIN, NodeShardCtrlCmd, SVC_TOPO, ShardCtrlReq, ShardCtrlResp,
      ShardDrainReq,
    },
    node_witness::boot_node_witness_with_relay,
    run_generic_topology_until_unpinned,
  },
};
use clap_args::clap::Command;
use hio::{current_net_core, rt::run_each_unpinned_with, select, spawn_local, time::sleep};
use hio_chan::mpmc;
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint};
use hio_rpc::{CallOpts, RpcClient};

thread_local! {
  static KV_TEST_SEQ: Cell<u64> = const { Cell::new(0) };
}

fn unique_dir(tag: &str) -> PathBuf {
  let seq = KV_TEST_SEQ.with(|c| {
    let n = c.get() + 1;
    c.set(n);
    n
  });
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-kv-{tag}-{}-{nonce}-{seq}", process::id()));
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

fn wait_healthz(addr: SocketAddr) {
  let _ = wait_http_200(addr, "/healthz");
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
    .set_read_timeout(Some(Duration::from_secs(12)))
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

fn shard_ctrl_rpc<Req: serde::Serialize>(
  target_kv: SocketAddr,
  method_id: u32,
  req: &Req,
) -> ShardCtrlResp {
  rpc_connect_block(target_kv, |rpc| async move {
    let raw = sonic_rs::to_vec(req).expect("encode ctrl req");
    let resp_raw: Vec<u8> = rpc
      .unary_with_opts(
        SVC_TOPO,
        method_id,
        &raw,
        CallOpts::default().with_timeout(Duration::from_secs(12)),
      )
      .await
      .expect("shard ctrl rpc");
    sonic_rs::from_slice(&resp_raw).expect("decode ctrl resp")
  })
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
fn if145_pure_witness_quorum_blocks_and_recovers_without_data_membership() {
  with_admin_token_env(
    "if145_pure_witness_quorum_blocks_and_recovers_without_data_membership",
    || {
      let (dw1, dw2, dw3) = (
        unique_dir("145_w1"),
        unique_dir("145_w2"),
        unique_dir("145_w3"),
      );
      let (dd1, dd2, dd3, dc) = (
        unique_dir("145_d10"),
        unique_dir("145_d11"),
        unique_dir("145_d12"),
        unique_dir("145_cli"),
      );
      let (pw1, pw2, pw3) = (free_peer_block(), free_peer_block(), free_peer_block());
      let (pd1, pd2, pd3) = (free_peer_block(), free_peer_block(), free_peer_block());
      let (w1, w2, w3) = (
        peer_offset(pw1, 2),
        peer_offset(pw2, 2),
        peer_offset(pw3, 2),
      );
      let w_peers = vec![(1, w1), (2, w2), (3, w3)];

      let cw1 = witness_cfg(1, &dw1, pw1, w_peers.clone(), false, 16);
      let cw2 = witness_cfg(2, &dw2, pw2, w_peers.clone(), false, 16);
      let cw3 = witness_cfg(3, &dw3, pw3, w_peers.clone(), false, 16);
      let cw3_restart = cw3.clone();
      let (aw1, aw2, aw3) = (cw1.admin_listen, cw2.admin_listen, cw3.admin_listen);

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
        assert!(
          st.contains("\"member_li\":[1,2,3]"),
          "unexpected initial witness members: {st}"
        );
      }

      // Boot 2 pure OBJ+KV nodes pointing at the 3 witness replicas (no local Consensus role).
      let uds1 = unique_dir("145_uds").join("admin.sock");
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
          witness_peers: w_peers.clone(),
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
      wait_healthz(ad1);
      let hd2 = ThreadBuilder::new()
        .spawn(move || run_generic_topology_until_unpinned(cd2, sd2_rx))
        .unwrap();
      wait_healthz(ad2);

      // Witness voter list must remain purely [1,2,3] even after DATA nodes join.
      let st_w1 = wait_http_200(aw1, "/api/v1/witness/status");
      assert!(
        st_w1.contains("\"member_li\":[1,2,3]"),
        "data nodes polluted witness member_li: {st_w1}"
      );

      // Replace DATA node 11 with DATA node 12; witness membership must remain [1,2,3].
      drop(sd2_tx);
      hd2.join().unwrap().unwrap();
      let cd3 = data_cfg(
        12,
        &dd3,
        pd3,
        DataNodeSpec {
          witness_peers: w_peers,
          kv_seeds: vec![w1, pd1],
          obj_peers: vec![peer_offset(pd1, 1)],
          shard_count: 16,
          uds_path: None,
        },
      );
      let ad3 = cd3.admin_listen;
      let (sd3_tx, sd3_rx) = mpmc::null_async();
      let hd3 = ThreadBuilder::new()
        .spawn(move || run_generic_topology_until_unpinned(cd3, sd3_rx))
        .unwrap();
      wait_healthz(ad3);
      let st_after_data_replace = wait_http_200(aw1, "/api/v1/witness/status");
      assert!(
        st_after_data_replace.contains("\"member_li\":[1,2,3]"),
        "data node replace changed witness member_li: {st_after_data_replace}"
      );

      // Verify KV R/W via Compact client, then P0-2 stop 1/3 witnesses (`w1`): leases must keep renewing >1 TTL & R/W stays live.
      let cli_cfg = compact_cfg(&dc, vec![pd1, pd3], vec![peer_offset(pd1, 1)]);
      let cli_roles =
        validate_node_roles(&cli_cfg, CompiledRoleMask::current(), &[]).expect("cli roles");
      let written_shard = hio::Runtime::new().expect("rt cli").block_on(async {
        let stop = Shutdown::new();
        let (kv_opt, hs) = boot_node_kv(&cli_cfg, cli_roles, 99, 0, None, &stop)
          .await
          .expect("cli kv");
        let kv = kv_opt.expect("kv");
        let _ = kv
          .get(b"if145-k0", None, None)
          .await
          .expect("lazy acquire via get under 3 witnesses");
        let mut fence = Err(KvErr::Unavailable(Box::from("pending")));
        for _ in 0..30 {
          fence = kv.shard_fence(b"if145-k0");
          if fence.is_ok() {
            break;
          }
          sleep(Duration::from_millis(50)).await;
        }
        let f = [fence.expect("fence")];
        kv.write_batch(
          &f,
          &[WriteItem {
            key: b"if145-k0".to_vec(),
            op: WriteOp::Put(b"ok".to_vec()),
            cond: WriteCond::None,
          }],
          None,
        )
        .await
        .expect("put under 3 witnesses");
        assert_eq!(
          kv.get(b"if145-k0", None, None).await.expect("get"),
          Some(b"ok".to_vec())
        );
        stop.trigger();
        for h in hs {
          let _ = h.await;
        }
        f[0].shard.0
      });

      // Stop witness 1 (primary connected peer): 2/3 witnesses remain; renewals & R/W must stay uninterrupted across >1 TTL.
      let seq_before_w1_stop = rpc_connect_block(w2, |rpc| async move {
        view_lease(&rpc, written_shard).await.expect("pre view").seq
      });
      drop(sw1_tx);
      hw1.join().unwrap().unwrap();
      let mut v_after = None;
      for _ in 0..75 {
        v_after = rpc_connect_block(
          w2,
          |rpc| async move { view_lease(&rpc, written_shard).await },
        );
        if v_after.as_ref().is_some_and(|v| v.seq > seq_before_w1_stop) {
          break;
        }
        std_sleep(Duration::from_millis(200));
      }
      let seq_after_w1_stop = v_after.as_ref().map_or(0, |v| v.seq);
      assert!(
        seq_after_w1_stop > seq_before_w1_stop,
        "P0-2: renew must failover across 2/3 witnesses: {seq_before_w1_stop} -> {v_after:?}"
      );
      hio::Runtime::new().expect("rt p02").block_on(async {
        let stop = Shutdown::new();
        let (kv_opt, hs) = boot_node_kv(&cli_cfg, cli_roles, 94, 0, None, &stop)
          .await
          .expect("cli p02");
        let kv = kv_opt.expect("kv");
        let f = [kv
          .shard_fence(b"if145-k0")
          .expect("fence under 2/3 witnesses")];
        kv.write_batch(
          &f,
          &[WriteItem {
            key: b"if145-k0".to_vec(),
            op: WriteOp::Put(b"ok-failover".to_vec()),
            cond: WriteCond::None,
          }],
          None,
        )
        .await
        .expect("P0-2 write under 2/3 witnesses");
        assert_eq!(
          kv.get(b"if145-k0", None, None).await.expect("get"),
          Some(b"ok-failover".to_vec())
        );
        stop.trigger();
        for h in hs {
          let _ = h.await;
        }
      });

      // Find an unacquired shard, then kill witness 3 (1/3 left): acquiring fresh shard must fail; recover w3 -> succeeds.
      let fresh_shard = rpc_connect_block(w2, |rpc| async move {
        let mut chosen = None;
        for sid in 0..16_u64 {
          if view_lease(&rpc, sid).await.is_none() {
            chosen = Some(sid);
            break;
          }
        }
        chosen.expect("at least one unacquired shard before quorum drop")
      });
      drop(sw3_tx);
      hw3.join().unwrap().unwrap();
      let acq_no_quorum = shard_ctrl_rpc(
        pd1,
        M_SHARD_ACQUIRE,
        &ShardCtrlReq {
          shard_id: fresh_shard,
        },
      );
      assert!(
        !acq_no_quorum.ok,
        "acquire with only 1/3 witness must fail without split-brain: {acq_no_quorum:?}"
      );

      let (sw3b_tx, sw3b_rx) = mpmc::null_async();
      let hw3b = ThreadBuilder::new()
        .spawn(move || run_generic_topology_until_unpinned(cw3_restart, sw3b_rx))
        .unwrap();
      wait_http_200(aw3, "/api/v1/witness/status");
      let mut acq_recovered = ShardCtrlResp {
        ok: false,
        epoch: 0,
        err: String::new(),
      };
      for _ in 0..40 {
        let resp = shard_ctrl_rpc(
          pd1,
          M_SHARD_ACQUIRE,
          &ShardCtrlReq {
            shard_id: fresh_shard,
          },
        );
        if resp.ok {
          acq_recovered = resp;
          break;
        }
        std_sleep(Duration::from_millis(100));
      }
      assert!(
        acq_recovered.ok,
        "acquire must recover once 2/3 witness quorum is back: {acq_recovered:?}"
      );

      drop(sd1_tx);
      drop(sd3_tx);
      drop(sw2_tx);
      drop(sw3b_tx);
      hd1.join().unwrap().unwrap();
      hd3.join().unwrap().unwrap();
      hw2.join().unwrap().unwrap();
      hw3b.join().unwrap().unwrap();
      for d in [dw1, dw2, dw3, dd1, dd2, dd3, dc] {
        let _ = fs::remove_dir_all(d);
      }
    },
  );
}

#[test]
fn if146_if147_consistent_sharding_and_witness_reconfig_zero_migration() {
  with_admin_token_env(
    "if146_if147_consistent_sharding_and_witness_reconfig_zero_migration",
    || {
      let (dw1, dw2, dw3, dw4) = (
        unique_dir("146_w1"),
        unique_dir("146_w2"),
        unique_dir("146_w3"),
        unique_dir("146_w4"),
      );
      let (dd1, dd2, dc) = (
        unique_dir("146_d10"),
        unique_dir("146_d11"),
        unique_dir("146_cli"),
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
      let cw2 = witness_cfg(2, &dw2, pw2, w_peers.clone(), false, 16);
      let cw3 = witness_cfg(3, &dw3, pw3, w_peers.clone(), false, 16);
      let cw4 = witness_cfg(4, &dw4, pw4, w_peers.clone(), true, 16);
      let (aw1, aw2, aw3, aw4) = (
        cw1.admin_listen,
        cw2.admin_listen,
        cw3.admin_listen,
        cw4.admin_listen,
      );

      let ((sw1_tx, sw1_rx), (sw2_tx, sw2_rx), (sw3_tx, sw3_rx), (sw4_tx, sw4_rx)) = (
        mpmc::null_async(),
        mpmc::null_async(),
        mpmc::null_async(),
        mpmc::null_async(),
      );
      let hw1 = ThreadBuilder::new()
        .spawn(move || run_generic_topology_until_unpinned(cw1, sw1_rx))
        .unwrap();
      let hw2 = ThreadBuilder::new()
        .spawn(move || run_generic_topology_until_unpinned(cw2, sw2_rx))
        .unwrap();
      let hw3 = ThreadBuilder::new()
        .spawn(move || run_generic_topology_until_unpinned(cw3, sw3_rx))
        .unwrap();
      let hw4 = ThreadBuilder::new()
        .spawn(move || run_generic_topology_until_unpinned(cw4, sw4_rx))
        .unwrap();
      for a in [aw1, aw2, aw3, aw4] {
        let _ = wait_http_200(a, "/api/v1/witness/status");
      }

      let uds1 = unique_dir("146_uds").join("admin.sock");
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
      let cd2_restart = cd2.clone();
      let (ad1, ad2) = (cd1.admin_listen, cd2.admin_listen);
      let ((sd1_tx, sd1_rx), (sd2_tx, sd2_rx)) = (mpmc::null_async(), mpmc::null_async());
      let hd1 = ThreadBuilder::new()
        .spawn(move || run_generic_topology_until_unpinned(cd1, sd1_rx))
        .unwrap();
      let hd2 = ThreadBuilder::new()
        .spawn(move || run_generic_topology_until_unpinned(cd2, sd2_rx))
        .unwrap();

      // Wait until both DATA nodes 10 and 11 have announced readiness to witness w1, then warm all 16 shards via routed gets.
      for _ in 0..100 {
        let chk_dir = unique_dir("146_chk");
        let chk_cfg = compact_cfg(&chk_dir, vec![w1], vec![peer_offset(pd1, 1)]);
        let chk_roles =
          validate_node_roles(&chk_cfg, CompiledRoleMask::current(), &[]).expect("chk roles");
        let ready = hio::Runtime::new().expect("rt 146 chk").block_on(async {
          let stop = Shutdown::new();
          if let Ok((Some(kv), hs)) = boot_node_kv(&chk_cfg, chk_roles, 96, 0, None, &stop).await {
            let mut seen_nodes = BTreeSet::new();
            for i in 0..64_u32 {
              let k = format!("if146-ready-probe-{i}").into_bytes();
              if kv.get(&k, None, None).await.is_ok()
                && let Ok(f) = kv.shard_fence(&k)
              {
                seen_nodes.insert(f.owner);
              }
              if seen_nodes.len() >= 2 {
                break;
              }
            }
            stop.trigger();
            for h in hs {
              let _ = h.await;
            }
            seen_nodes.len() >= 2
          } else {
            false
          }
        });
        let _ = fs::remove_dir_all(&chk_dir);
        if ready {
          break;
        }
        std_sleep(Duration::from_millis(50));
      }

      let cli_cfg = compact_cfg(
        &dc,
        vec![pd1, pd2],
        vec![peer_offset(pd1, 1), peer_offset(pd2, 1)],
      );
      let cli_roles =
        validate_node_roles(&cli_cfg, CompiledRoleMask::current(), &[]).expect("cli roles");
      let shard_owners = hio::Runtime::new().expect("rt 146").block_on(async {
        let stop = Shutdown::new();
        let (kv_opt, hs) = boot_node_kv(&cli_cfg, cli_roles, 99, 0, None, &stop)
          .await
          .expect("cli kv");
        let kv = kv_opt.expect("kv");

        // Pick 16 representative keys covering all virtual shards 0..16 with zero NotHeld.
        let mut keys_by_shard: BTreeMap<u64, Vec<u8>> = BTreeMap::new();
        for i in 0..512_u32 {
          let k = format!("if146-shard-probe-{i}").into_bytes();
          let _ = kv
            .get(&k, None, None)
            .await
            .expect("IF146: routed get must succeed with 0 NotHeld");
          for _ in 0..20 {
            if let Ok(f) = kv.shard_fence(&k) {
              keys_by_shard.entry(f.shard.0).or_insert(k);
              break;
            }
            sleep(Duration::from_millis(20)).await;
          }
          if keys_by_shard.len() == 16 {
            break;
          }
        }
        assert_eq!(
          keys_by_shard.len(),
          16,
          "must find keys for all 16 virtual shards"
        );
        stop.trigger();
        for h in hs {
          let _ = h.await;
        }
        keys_by_shard
      });

      send_uds_init(&uds1);
      wait_healthz(ad1);
      wait_healthz(ad2);
      let dc_rw = unique_dir("146_cli_rw");
      let rw_cfg = compact_cfg(
        &dc_rw,
        vec![pd1, pd2],
        vec![peer_offset(pd1, 1), peer_offset(pd2, 1)],
      );
      let rw_roles =
        validate_node_roles(&rw_cfg, CompiledRoleMask::current(), &[]).expect("rw roles");
      let shard_owners = hio::Runtime::new().expect("rt 146 rw").block_on(async {
    let keys_by_shard = shard_owners;
    let stop = Shutdown::new();
    let (kv_opt, hs) = boot_node_kv(&rw_cfg, rw_roles, 95, 0, None, &stop)
      .await
      .expect("rw kv");
    let kv = kv_opt.expect("kv");

    let mut owners_before: BTreeMap<u64, NodeId> = BTreeMap::new();
    for (&sid, k) in &keys_by_shard {
      let mut last_err = None;
      for _ in 0..30 {
        let fence = match kv.shard_fence(k) {
          Ok(f) => f,
          Err(err) => {
            last_err = Some(err);
            let _ = kv.get(k, None, None).await;
            sleep(Duration::from_millis(100)).await;
            continue;
          }
        };
        let f = [fence];
        let val = format!("val-{sid}").into_bytes();
        match kv
          .write_batch(
            &f,
            &[WriteItem {
              key: k.clone(),
              op: WriteOp::Put(val.clone()),
              cond: WriteCond::None,
            }],
            None,
          )
          .await
        {
          Ok(_) => {
            assert_eq!(kv.get(k, None, None).await.expect("get"), Some(val));
            owners_before.insert(sid, f[0].owner);
            last_err = None;
            break;
          }
          Err(err) => {
            last_err = Some(err);
            sleep(Duration::from_millis(100)).await;
          }
        }
      }
      assert!(last_err.is_none(), "shard {sid} write failed: {last_err:?}");
    }

    // Reconfigure witnesses from [1,2,3] -> [1,2,4]: DATA shard ownership must stay 100% identical.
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
    let mut reconf_status = String::new();
    for _ in 0..300 {
      let mut settled = true;
      for adm in [aw1, aw2, aw4] {
        let tok = admin_token();
        let Ok(s) = http_req(
          adm,
          &format!(
            "GET /api/v1/witness/status HTTP/1.1\r\nHost: {adm}\r\nAuthorization: Bearer {tok}\r\nConnection: close\r\n\r\n"
          ),
        ) else {
          settled = false;
          break;
        };
        if !s.contains("\"member_li\":[1,2,4]") {
          settled = false;
          break;
        }
        if adm == aw1 {
          reconf_status = s;
        }
      }
      if settled {
        break;
      }
      sleep(Duration::from_millis(50)).await;
    }
    assert!(
      reconf_status.contains("\"member_li\":[1,2,4]"),
      "witness reconfig must settle on [1,2,4] without DATA nodes: {reconf_status}"
    );

    for (&sid, k) in &keys_by_shard {
      let f = kv.shard_fence(k).expect("fence after witness reconfig");
      assert_eq!(
        owners_before.get(&sid),
        Some(&f.owner),
        "witness reconfig altered shard {sid} owner"
      );
      assert_eq!(
        kv.get(k, None, None).await.expect("get after reconfig"),
        Some(format!("val-{sid}").into_bytes())
      );
    }

    stop.trigger();
    for h in hs {
      let _ = h.await;
    }
    (owners_before, keys_by_shard)
  });

      // IF158 fenced drain + IF146 replay rejection & restarted old node must not reclaim drained shard.
      let (owners_before, keys_by_shard) = shard_owners;
      let (&drain_sid, _) = owners_before
        .iter()
        .find(|&(_, &o)| o == NodeId(11))
        .expect("node 11 owns shard");
      let k_drain = &keys_by_shard[&drain_sid];
      let stale_drain = shard_ctrl_rpc(
        pd2,
        M_SHARD_DRAIN,
        &ShardDrainReq {
          shard_id: drain_sid,
          expected_owner: Some(11),
          expected_epoch: Some(999_999),
        },
      );
      assert!(
        !stale_drain.ok,
        "drain with wrong expected_epoch must fail: {stale_drain:?}"
      );
      let wrong_owner = shard_ctrl_rpc(
        pd2,
        M_SHARD_DRAIN,
        &ShardDrainReq {
          shard_id: drain_sid,
          expected_owner: Some(10),
          expected_epoch: None,
        },
      );
      assert!(
        !wrong_owner.ok,
        "drain with wrong expected_owner must fail: {wrong_owner:?}"
      );
      let ok_drain = shard_ctrl_rpc(
        pd2,
        M_SHARD_DRAIN,
        &ShardDrainReq {
          shard_id: drain_sid,
          expected_owner: Some(11),
          expected_epoch: None,
        },
      );
      assert!(
        ok_drain.ok,
        "drain with matching owner must succeed: {ok_drain:?}"
      );
      let replay_req = KvGetReq {
        shard_id: drain_sid,
        epoch: Some(ok_drain.epoch),
        key: k_drain.clone(),
      };
      let replay_old = rpc_connect_block(pd2, |rpc| async move {
        rpc
          .unary_with_opts::<_, KvGetResp>(
            SVC_KV,
            M_GET,
            &replay_req,
            CallOpts::default().with_timeout(Duration::from_secs(3)),
          )
          .await
      });
      assert!(
        replay_old.is_err(),
        "replay to drained old node must be rejected: {replay_old:?}"
      );
      let ok_acq = shard_ctrl_rpc(
        pd1,
        M_SHARD_ACQUIRE,
        &ShardCtrlReq {
          shard_id: drain_sid,
        },
      );
      assert!(
        ok_acq.ok && ok_acq.epoch > ok_drain.epoch,
        "acquire on target node must advance epoch: {ok_acq:?}"
      );

      // Restart old node 11 and ensure it does not steal back `drain_sid`.
      drop(sd2_tx);
      hd2.join().unwrap().unwrap();
      let (sd2b_tx, sd2b_rx) = mpmc::null_async();
      let hd2b = ThreadBuilder::new()
        .spawn(move || run_generic_topology_until_unpinned(cd2_restart, sd2b_rx))
        .unwrap();
      wait_healthz(ad2);
      std_sleep(Duration::from_millis(300));

      let dc2 = unique_dir("146_cli2");
      let cli2_cfg = compact_cfg(&dc2, vec![pd1, pd2], vec![peer_offset(pd1, 1)]);
      let cli2_roles =
        validate_node_roles(&cli2_cfg, CompiledRoleMask::current(), &[]).expect("cli2");
      hio::Runtime::new().expect("rt verify").block_on(async {
        let stop = Shutdown::new();
        let (kv_opt, hs) = boot_node_kv(&cli2_cfg, cli2_roles, 98, 0, None, &stop)
          .await
          .expect("cli2 kv");
        let kv = kv_opt.expect("kv");
        let f = kv.shard_fence(k_drain).expect("new owner fence");
        assert_eq!(
          f.owner,
          NodeId(10),
          "drained shard {drain_sid} must stay on node 10"
        );
        assert_eq!(
          kv.get(k_drain, None, None).await.expect("read moved shard"),
          Some(format!("val-{drain_sid}").into_bytes())
        );
        stop.trigger();
        for h in hs {
          let _ = h.await;
        }
      });

      drop(sd1_tx);
      drop(sd2b_tx);
      drop(sw1_tx);
      drop(sw2_tx);
      drop(sw3_tx);
      drop(sw4_tx);
      hd1.join().unwrap().unwrap();
      hd2b.join().unwrap().unwrap();
      hw1.join().unwrap().unwrap();
      hw2.join().unwrap().unwrap();
      hw3.join().unwrap().unwrap();
      hw4.join().unwrap().unwrap();
      for d in [dw1, dw2, dw3, dw4, dd1, dd2, dc, dc_rw, dc2] {
        let _ = fs::remove_dir_all(d);
      }
    },
  );
}

#[test]
fn if157_bind_before_announce_and_port_release_on_boot_failure() {
  with_admin_token_env(
    "if157_bind_before_announce_and_port_release_on_boot_failure",
    || {
      let (dw1, dd_fail, dd_bad) = (
        unique_dir("157_w1"),
        unique_dir("157_fail"),
        unique_dir("157_bad"),
      );
      let pw1 = free_peer_block();
      let w1 = peer_offset(pw1, 2);
      let cw1 = witness_cfg(1, &dw1, pw1, vec![(1, w1)], false, 4);
      let aw1 = cw1.admin_listen;
      let (sw1_tx, sw1_rx) = mpmc::null_async();
      let hw1 = ThreadBuilder::new()
        .spawn(move || run_generic_topology_until_unpinned(cw1, sw1_rx))
        .unwrap();
      let _ = wait_http_200(aw1, "/api/v1/witness/status");

      // Case A: Hold KV RPC port (`peer + 0`) externally -> boot fails and witness never learns node 20 as active DATA.
      let p_conflict = free_peer_block();
      let _occupier = UdpSocket::bind(peer_offset(p_conflict, 0)).expect("occupy kv rpc port");
      let c_conflict = data_cfg(
        20,
        &dd_fail,
        p_conflict,
        DataNodeSpec {
          witness_peers: vec![(1, w1)],
          kv_seeds: vec![w1],
          obj_peers: Vec::new(),
          shard_count: 4,
          uds_path: None,
        },
      );
      let r_conflict =
        validate_node_roles(&c_conflict, CompiledRoleMask::current(), &[]).expect("roles");
      hio::Runtime::new().expect("rt 157a").block_on(async {
        let stop = Shutdown::new();
        let mesh = KvNodeMesh::new(1, 4);
        let obj_store = boot_node_obj(&c_conflict, r_conflict, 0, &stop)
          .await
          .expect("obj");
        let res = boot_node_kv_with_mesh(
          &c_conflict,
          r_conflict,
          NodeKvBootOpts {
            node_id: 20,
            core_idx: 0,
            obj: obj_store.0,
            mesh: Some(mesh),
          },
          &stop,
        )
        .await;
        assert!(res.is_err(), "port conflict must fail KV boot");
        stop.trigger();
        for h in obj_store.1 {
          let _ = h.await;
        }
      });
      let chk_dir = unique_dir("157_chk");
      let chk_cfg = compact_cfg(&chk_dir, vec![w1], vec![w1]);
      let chk_roles =
        validate_node_roles(&chk_cfg, CompiledRoleMask::current(), &[]).expect("chk roles");
      hio::Runtime::new().expect("rt 157chk").block_on(async {
        let stop = Shutdown::new();
        assert!(
          boot_node_kv(&chk_cfg, chk_roles, 97, 0, None, &stop)
            .await
            .is_err(),
          "failed node 20 must never appear active in witness DATA ring"
        );
        stop.trigger();
      });
      let _ = fs::remove_dir_all(&chk_dir);

      // Case B: Unreachable seed after KvRpcServer bound port -> boot fails and releases KV port cleanly.
      let p_release = free_peer_block();
      let dead_w = peer_offset(free_peer_block(), 2);
      let c_dead = data_cfg(
        21,
        &dd_bad,
        p_release,
        DataNodeSpec {
          witness_peers: vec![(9, dead_w)],
          kv_seeds: Vec::new(),
          obj_peers: Vec::new(),
          shard_count: 4,
          uds_path: None,
        },
      );
      let r_dead = validate_node_roles(&c_dead, CompiledRoleMask::current(), &[]).expect("roles");
      hio::Runtime::new().expect("rt 157b").block_on(async {
        let stop = Shutdown::new();
        let mesh = KvNodeMesh::new(1, 4);
        let obj_store = boot_node_obj(&c_dead, r_dead, 0, &stop).await.expect("obj");
        let res = boot_node_kv_with_mesh(
          &c_dead,
          r_dead,
          NodeKvBootOpts {
            node_id: 21,
            core_idx: 0,
            obj: obj_store.0,
            mesh: Some(mesh),
          },
          &stop,
        )
        .await;
        assert!(res.is_err(), "unreachable seed must fail KV boot");
        stop.trigger();
        for h in obj_store.1 {
          let _ = h.await;
        }
      });
      let rebind = UdpSocket::bind(peer_offset(p_release, 0));
      assert!(
        rebind.is_ok(),
        "bound KV RPC port must be released after failed boot: {:?}",
        rebind.err()
      );

      drop(sw1_tx);
      hw1.join().unwrap().unwrap();
      for d in [dw1, dd_fail, dd_bad] {
        let _ = fs::remove_dir_all(d);
      }
    },
  );
}

#[test]
fn if148_if88_multicore_lock_release_fast_lane_and_local_fast_path() {
  let dir = unique_dir("148_mc");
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
      let d_tx = if ctx.core_idx == 0 { Some(done_tx.clone()) } else { None };
      let d_rx = if ctx.core_idx == 1 { Some(done_rx.clone()) } else { None };
      async move {
        let stop = Shutdown::new();
        let (obj_opt, mut hs) = boot_node_obj(&c, roles, ctx.core_idx, &stop)
          .await
          .map_err(|e| e.to_string())?;
        if let Some(wh) = boot_node_witness_with_relay(&c, roles, 1, ctx.core_idx, Some(m.witness().clone()), &stop)
          .await
          .map_err(|e| e.to_string())?
        {
          hs.push(wh);
        }
        let (kv_opt, khs) = boot_node_kv_with_mesh(&c, roles, NodeKvBootOpts { node_id: 1, core_idx: ctx.core_idx, obj: obj_opt, mesh: Some(m.clone()) }, &stop)
          .await.map_err(|e| e.to_string())?;
        hs.extend(khs);
        let kv = kv_opt.expect("kv backend");

        if ctx.core_idx == 0 {
          let k0 = (0..1024_u32).map(|i| format!("mc-s0-{i}").into_bytes()).find(|k| kv.shard_fence(k).map(|f| f.shard.0 == 0).unwrap_or(false)).expect("shard 0 key");
          let k1 = (0..1024_u32).map(|i| format!("mc-s1-{i}").into_bytes()).find(|k| kv.shard_fence(k).map(|f| f.shard.0 == 1).unwrap_or(false)).expect("shard 1 key");
          let k1_sat = (0..1024_u32).map(|i| format!("mc-s1-sat-{i}").into_bytes()).find(|k| *k != k1 && kv.shard_fence(k).map(|f| f.shard.0 == 1).unwrap_or(false)).expect("shard 1 saturate key");
          let k1_other = (0..1024_u32).map(|i| format!("mc-s1-other-{i}").into_bytes()).find(|k| *k != k1 && *k != k1_sat && kv.shard_fence(k).map(|f| f.shard.0 == 1).unwrap_or(false)).expect("shard 1 general key");
          let (f0, f1) = ([kv.shard_fence(&k0).expect("f0")], [kv.shard_fence(&k1).expect("f1")]);

          // IF88: warm remote-core cache once, then assert 0 cross-core mesh lookups over 25 local & remote rounds.
          let _ = kv.get(&k0, None, None).await.map_err(|e| format!("{e:?}"))?;
          let _ = kv.get(&k1, None, None).await.map_err(|e| format!("{e:?}"))?;
          let lookup_before = m.mesh_lookup_cnt().await;
          for round in 0..25_u32 {
            let (v0, v1) = (format!("l-{round}").into_bytes(), format!("r-{round}").into_bytes());
            kv.write_batch(&f0, &[WriteItem { key: k0.clone(), op: WriteOp::Put(v0.clone()), cond: WriteCond::None }], None).await.map_err(|e| format!("{e:?}"))?;
            kv.write_batch(&f1, &[WriteItem { key: k1.clone(), op: WriteOp::Put(v1.clone()), cond: WriteCond::None }], None).await.map_err(|e| format!("{e:?}"))?;
            assert_eq!(kv.get(&k0, None, None).await.map_err(|e| format!("{e:?}"))?, Some(v0));
            assert_eq!(kv.get(&k1, None, None).await.map_err(|e| format!("{e:?}"))?, Some(v1));
          }
          assert_eq!(m.mesh_lookup_cnt().await, lookup_before, "IF88: local & warmed hits must incur 0 cross-core mesh lookups");

          // IF148: txn A locks `k1` and txn B blocks on `k1`; then 48 `deadline = None` waiters saturate `k1_sat`.
          // Unrelated finite-deadline `TxnLock`, general KV ops, and `txn_a.unlock_keys` fast lane must stay unblocked.
          let mut txn_a = kv.begin(None).await.map_err(|e| format!("{e:?}"))?;
          txn_a.lock_keys(&[&k1], LockMode::Exclusive, LockWaitPolicy::Block, None).await.map_err(|e| format!("txn_a lock failed: {e:?}"))?;
          let mut txn_sat = kv.begin(None).await.map_err(|e| format!("{e:?}"))?;
          txn_sat.lock_keys(&[&k1_sat], LockMode::Exclusive, LockWaitPolicy::Block, None).await.map_err(|e| format!("txn_sat lock failed: {e:?}"))?;

          let (got_b_tx, got_b_rx) = mpmc::one_async::<bool>();
          let (kv_b, key_b) = (kv.clone(), k1.clone());
          let mut waiter_handles = vec![spawn_local(async move {
            if let Ok(mut tx) = kv_b.begin(None).await {
              let res = tx.lock_keys(&[&key_b], LockMode::Exclusive, LockWaitPolicy::Block, None).await;
              let _ = got_b_tx.try_send(res.is_ok());
              let _ = tx.rollback().await;
            }
          })];
          sleep(Duration::from_millis(20)).await;
          for _ in 0..48_usize {
            let (kv_w, key_w) = (kv.clone(), k1_sat.clone());
            waiter_handles.push(spawn_local(async move {
              if let Ok(mut tx) = kv_w.begin(None).await {
                let _ = tx.lock_keys(&[&key_w], LockMode::Exclusive, LockWaitPolicy::Block, None).await;
                let _ = tx.rollback().await;
              }
            }));
          }
          sleep(Duration::from_millis(80)).await;

          // Unrelated key finite-deadline TxnLock must succeed within <= 500ms despite 48 blocked `deadline = None` waiters.
          let dl_ms = hio_exec::try_now_ms().expect("mono clock").saturating_add(500);
          let mut txn_unrel = kv.begin(None).await.map_err(|e| format!("{e:?}"))?;
          let t_lock = Instant::now();
          let lock_unrel = select(
            sleep(Duration::from_millis(500)),
            txn_unrel.lock_keys(&[&k1_other], LockMode::Exclusive, LockWaitPolicy::Block, Some(anydb_spi_type::DeadlineMs::new(dl_ms))),
          ).await;
          assert!(matches!(lock_unrel, hio::Either::Right(Ok(()))) && t_lock.elapsed() < Duration::from_millis(500), "IF148: unrelated finite-deadline TxnLock stalled under 48 waiters: {:?}", t_lock.elapsed());
          txn_unrel.unlock_keys(&[&k1_other]).await.map_err(|e| format!("unlock unrel failed: {e:?}"))?;
          txn_unrel.rollback().await.map_err(|e| format!("{e:?}"))?;

          // General lane on core 1 must still execute with saturated lock mailbox.
          kv.write_batch(&f1, &[WriteItem { key: k1_other.clone(), op: WriteOp::Put(b"unblocked".to_vec()), cond: WriteCond::None }], None)
            .await.map_err(|e| format!("general write during lock saturation failed: {e:?}"))?;
          assert_eq!(kv.get(&k1_other, None, None).await.map_err(|e| format!("{e:?}"))?, Some(b"unblocked".to_vec()));

          // Release lane on core 1 must deliver `txn_a.unlock_keys` and unblock `txn_b` promptly.
          txn_a.unlock_keys(&[&k1]).await.map_err(|e| format!("txn_a unlock failed: {e:?}"))?;
          txn_a.rollback().await.map_err(|e| format!("txn_a rollback failed: {e:?}"))?;
          let unblocked = matches!(select(sleep(Duration::from_secs(3)), got_b_rx.recv()).await, hio::Either::Right(Ok(true)));
          assert!(unblocked, "IF148: release fast lane must unblock queued lock waiter despite saturated lock concurrency");
          if let Some(tx) = d_tx { let _ = tx.try_send(()); }
          stop.trigger();
          for wh in waiter_handles { let _ = select(sleep(Duration::from_millis(500)), wh).await; }
          for h in hs { let _ = h.await; }
          drop(txn_sat);
        } else {
          if let Some(rx) = d_rx {
            let _ = rx.recv().await;
          }
          stop.trigger();
          for h in hs { let _ = h.await; }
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
fn if162_if163_lease_renew_starvation_recovery_and_eviction() {
  let dir = unique_dir("162_163");
  let peer_base = free_peer_block();
  let mut cfg = base_cfg(&dir);
  cfg.engine.node_id = Some(1);
  cfg.node.enabled_role_li = vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Consensus];
  cfg.node.peer_listen = Some(peer_base);
  cfg.node.shard_count = Some(2);
  cfg.node.init_shard_li = Some(vec![0, 1]);
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[]).expect("roles");
  let witness_addr = peer_offset(peer_base, 2);

  hio::Runtime::new().expect("rt 162").block_on(async {
    let stop = Shutdown::new();
    let mesh = KvNodeMesh::new(1, 2);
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
    let kv = kv_opt.expect("kv");
    let shard_ctrl = mesh.shard_ctrl_tx();

    // IF163: Flood dual-shard Acquire for >3 TTLs (15.6s) and assert both shards reach seq >= 2 without starvation.
    for round in 0..125_u64 {
      let (tx, rx) = mpmc::one_async();
      shard_ctrl
        .send(NodeShardCtrlCmd::Acquire {
          shard_id: round % 2,
          reply: tx,
        })
        .await
        .expect("send");
      assert!(rx.recv().await.expect("reply").is_ok());
      sleep(Duration::from_millis(125)).await;
    }

    let s0_key = (0..256_u32)
      .map(|i| format!("if162-s0-{i}").into_bytes())
      .find(|k| kv.shard_fence(k).is_ok_and(|f| f.shard.0 == 0))
      .expect("s0 key");
    let ep = PlainEndpoint::bind(
      current_net_core(),
      SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
      PlainCfg::new(DcidRoute::new(0, 12)),
    )
    .expect("ep");
    let rpc = RpcClient::new(ep.connect(witness_addr).await.expect("conn witness"));
    let v0 = view_lease(&rpc, 0).await.expect("active shard 0 view");
    let v1 = view_lease(&rpc, 1).await.expect("active shard 1 view");
    assert!(
      v0.seq >= 2 && v1.seq >= 2,
      "IF163 dual-shard renewal must advance both views (s0={}, s1={})",
      v0.seq,
      v1.seq
    );
    let (cur_epoch, cur_seq) = (v0.epoch, v0.seq);
    let rev_resp: LeaseRpcResp = rpc
      .unary_with_opts(
        SVC_LEASE,
        M_LEASE_REVOKE,
        &LeaseRevokeReq {
          shard: 0,
          owner: 1,
          epoch: cur_epoch,
          seq: cur_seq,
        },
        CallOpts::default().with_timeout(Duration::from_secs(3)),
      )
      .await
      .expect("revoke rpc");
    assert!(
      matches!(rev_resp, LeaseRpcResp::Unit),
      "external revoke failed: {rev_resp:?}"
    );

    // Wait one renew cycle so ShardMgr observes terminal revoke error, then Acquire must re-acquire at higher epoch.
    let (acq_tx, acq_rx) = mpmc::one_async();
    sleep(Duration::from_millis(5_400)).await;
    shard_ctrl
      .send(NodeShardCtrlCmd::Acquire {
        shard_id: 0,
        reply: acq_tx,
      })
      .await
      .expect("send acq");
    let new_epoch = acq_rx
      .recv()
      .await
      .expect("acq reply")
      .expect("IF162 re-acquire must succeed");
    assert!(
      new_epoch > cur_epoch,
      "re-acquired epoch {new_epoch} must exceed {cur_epoch}"
    );

    let view2: LeaseRpcResp = rpc
      .unary_with_opts(
        SVC_LEASE,
        M_LEASE_VIEW,
        &LeaseViewReq {
          shard: 0,
          sync: true,
        },
        CallOpts::default().with_timeout(Duration::from_secs(3)),
      )
      .await
      .expect("view2 rpc");
    assert!(
      matches!(view2, LeaseRpcResp::View(Some(v)) if v.epoch == new_epoch),
      "witness view must advance to {new_epoch}: {view2:?}"
    );
    let mut fence = kv.shard_fence(&s0_key);
    for _ in 0..40 {
      if let Ok(f) = fence
        && f.epoch.get() == new_epoch
      {
        fence = Ok(f);
        break;
      }
      sleep(Duration::from_millis(50)).await;
      fence = kv.shard_fence(&s0_key);
    }
    let f = [fence.expect("fence")];
    kv.write_batch(
      &f,
      &[WriteItem {
        key: s0_key.clone(),
        op: WriteOp::Put(b"recovered".to_vec()),
        cond: WriteCond::None,
      }],
      None,
    )
    .await
    .expect("write after IF162 recovery");
    assert_eq!(
      kv.get(&s0_key, None, None).await.expect("get"),
      Some(b"recovered".to_vec())
    );

    stop.trigger();
    for h in hs {
      let _ = h.await;
    }
  });
  let _ = fs::remove_dir_all(&dir);
}

#[test]
fn if145_rpc_witness_evicts_closed_idle_conn_without_refcell_panic() {
  with_admin_token_env(
    "if145_rpc_witness_evicts_closed_idle_conn_without_refcell_panic",
    || {
      let (dw1, dw2, dw3, dd1) = (
        unique_dir("145_rc_w1"),
        unique_dir("145_rc_w2"),
        unique_dir("145_rc_w3"),
        unique_dir("145_rc_d10"),
      );
      let (pw1, pw2, pw3, pd1) = (
        free_peer_block(),
        free_peer_block(),
        free_peer_block(),
        free_peer_block(),
      );
      let (w1, w2, w3) = (
        peer_offset(pw1, 2),
        peer_offset(pw2, 2),
        peer_offset(pw3, 2),
      );
      let w_peers = vec![(1, w1), (2, w2), (3, w3)];

      let cw1 = witness_cfg(1, &dw1, pw1, w_peers.clone(), false, 4);
      let cw2 = witness_cfg(2, &dw2, pw2, w_peers.clone(), false, 4);
      let cw3 = witness_cfg(3, &dw3, pw3, w_peers.clone(), false, 4);
      let (aw1, aw2, aw3) = (cw1.admin_listen, cw2.admin_listen, cw3.admin_listen);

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
        wait_http_200(a, "/api/v1/witness/status");
      }

      let uds1 = unique_dir("145_rc_uds").join("admin.sock");
      let cd1 = data_cfg(
        10,
        &dd1,
        pd1,
        DataNodeSpec {
          witness_peers: w_peers,
          kv_seeds: vec![w1, w2],
          obj_peers: Vec::new(),
          shard_count: 4,
          uds_path: Some(uds1.clone()),
        },
      );
      let ad1 = cd1.admin_listen;
      let (sd1_tx, sd1_rx) = mpmc::null_async();
      let hd1 = ThreadBuilder::new()
        .spawn(move || run_generic_topology_until_unpinned(cd1, sd1_rx))
        .unwrap();
      send_uds_init(&uds1);
      wait_healthz(ad1);

      // Acquire shard 0 so `RpcWitnessLeaseAuthority` caches a live `RpcClient` to witness 1.
      let acq0 = shard_ctrl_rpc(pd1, M_SHARD_ACQUIRE, &ShardCtrlReq { shard_id: 0 });
      assert!(acq0.ok, "initial shard 0 acquire failed: {acq0:?}");

      // Gracefully stop witness 1 so its cached QUIC `RpcClient` transitions to closed/draining while idle.
      drop(sw1_tx);
      hw1.join().unwrap().unwrap();
      std_sleep(Duration::from_millis(200));

      // Subsequent acquire calls `RpcWitnessLeaseAuthority::get_client(0)` on the closed/draining cached client;
      // it must evict `conn_li[0]` without panicking `RefCell already borrowed` and fail over cleanly to w2/w3.
      let acq1 = shard_ctrl_rpc(pd1, M_SHARD_ACQUIRE, &ShardCtrlReq { shard_id: 1 });
      assert!(
        acq1.ok,
        "shard 1 acquire after idle witness close must succeed without RefCell panic: {acq1:?}"
      );

      drop(sd1_tx);
      drop(sw2_tx);
      drop(sw3_tx);
      hd1.join().unwrap().unwrap();
      hw2.join().unwrap().unwrap();
      hw3.join().unwrap().unwrap();
      for d in [dw1, dw2, dw3, dd1] {
        let _ = fs::remove_dir_all(d);
      }
    },
  );
}

#[test]
fn if145_concurrent_acquire_coalesces_same_shard_and_runs_multi_shard_in_parallel() {
  let dir = unique_dir("145_coal");
  let peer_base = free_peer_block();
  let mut cfg = base_cfg(&dir);
  cfg.engine.node_id = Some(1);
  cfg.engine.worker_core_cnt = 2;
  cfg.node.enabled_role_li = vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Consensus];
  cfg.node.peer_listen = Some(peer_base);
  cfg.node.shard_count = Some(8);
  cfg.node.init_shard_li = Some(Vec::new());
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[]).expect("roles");
  let witness_addr = peer_offset(peer_base, 2);

  let mesh = KvNodeMesh::new(2, 8);
  let (done_tx, done_rx) = mpmc::one_async::<()>();
  let res_li = run_each_unpinned_with(
    2,
    |_, _, b| b,
    move |ctx| {
      let cfg = cfg.clone();
      let mesh = mesh.clone();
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
        let core_idx = ctx.core_idx;
        let stop = Shutdown::new();
        let (obj_opt, mut hs) = boot_node_obj(&cfg, roles, core_idx, &stop)
          .await
          .expect("obj");
        if let Some(wh) = boot_node_witness_with_relay(
          &cfg,
          roles,
          1,
          core_idx,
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
            core_idx,
            obj: obj_opt,
            mesh: Some(mesh.clone()),
          },
          &stop,
        )
        .await
        .expect("kv");
        hs.extend(khs);
        let _kv = kv_opt.expect("kv");

        if core_idx == 0 {
          let shard_ctrl = mesh.shard_ctrl_tx();
          let mut s0_handles = Vec::new();
          for _ in 0..6 {
            let tx = shard_ctrl.clone();
            s0_handles.push(spawn_local(async move {
              let (rtx, rrx) = mpmc::one_async();
              tx.send(NodeShardCtrlCmd::Acquire {
                shard_id: 0,
                reply: rtx,
              })
              .await
              .expect("send s0");
              rrx.recv().await.expect("recv s0").expect("s0 ok")
            }));
          }
          let mut multi_handles = Vec::new();
          for sid in [2_u64, 4, 6] {
            let tx = shard_ctrl.clone();
            multi_handles.push(spawn_local(async move {
              let (rtx, rrx) = mpmc::one_async();
              tx.send(NodeShardCtrlCmd::Acquire {
                shard_id: sid,
                reply: rtx,
              })
              .await
              .expect("send multi");
              (
                sid,
                rrx.recv().await.expect("recv multi").expect("multi ok"),
              )
            }));
          }

          let mut s0_epochs = Vec::new();
          for h in s0_handles {
            s0_epochs.push(h.await.expect("join s0"));
          }
          let ep0 = s0_epochs[0];
          assert!(ep0 >= 1, "shard 0 must acquire valid epoch");
          assert!(
            s0_epochs.iter().all(|&ep| ep == ep0),
            "coalesced callers must observe identical epoch: {s0_epochs:?}"
          );
          for h in multi_handles {
            let (sid, ep) = h.await.expect("join multi");
            assert!(ep >= 1, "concurrent even shard {sid} must acquire cleanly");
          }

          let ep = PlainEndpoint::bind(
            current_net_core(),
            SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
            PlainCfg::new(DcidRoute::new(0, 14)),
          )
          .expect("ep");
          let rpc = RpcClient::new(ep.connect(witness_addr).await.expect("conn witness"));
          let v0 = view_lease(&rpc, 0).await.expect("view s0");
          assert_eq!(
            v0.epoch, ep0,
            "single coalesced acquire must issue one epoch on witness"
          );
          assert_eq!(
            v0.seq, 1,
            "coalesced 6-caller Acquire must not re-run publish: seq={}",
            v0.seq
          );

          if let Some(tx) = d_tx {
            let _ = tx.try_send(());
          }
          stop.trigger();
          for h in hs {
            let _ = h.await;
          }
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
fn if145_renew_sorts_by_earliest_expiry_and_does_not_starve_tail_shards() {
  with_admin_token_env(
    "if145_renew_sorts_by_earliest_expiry_and_does_not_starve_tail_shards",
    || {
      let (dw1, dw2, dw3, dd1) = (
        unique_dir("145_tail_w1"),
        unique_dir("145_tail_w2"),
        unique_dir("145_tail_w3"),
        unique_dir("145_tail_d10"),
      );
      let (pw1, pw2, pw3, pd1) = (
        free_peer_block(),
        free_peer_block(),
        free_peer_block(),
        free_peer_block(),
      );
      let (w1, w2, w3) = (
        peer_offset(pw1, 2),
        peer_offset(pw2, 2),
        peer_offset(pw3, 2),
      );
      let w_peers = vec![(1, w1), (2, w2), (3, w3)];

      let cw1 = witness_cfg(1, &dw1, pw1, w_peers.clone(), false, 16);
      let cw2 = witness_cfg(2, &dw2, pw2, w_peers.clone(), false, 16);
      let cw3 = witness_cfg(3, &dw3, pw3, w_peers.clone(), false, 16);
      let (aw1, aw2, aw3) = (cw1.admin_listen, cw2.admin_listen, cw3.admin_listen);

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
        wait_http_200(a, "/api/v1/witness/status");
      }

      let uds1 = unique_dir("145_tail_uds").join("admin.sock");
      let cd1 = data_cfg(
        10,
        &dd1,
        pd1,
        DataNodeSpec {
          witness_peers: w_peers,
          kv_seeds: vec![w1, w2],
          obj_peers: Vec::new(),
          shard_count: 16,
          uds_path: Some(uds1.clone()),
        },
      );
      let ad1 = cd1.admin_listen;
      let (sd1_tx, sd1_rx) = mpmc::null_async();
      let hd1 = ThreadBuilder::new()
        .spawn(move || run_generic_topology_until_unpinned(cd1, sd1_rx))
        .unwrap();
      send_uds_init(&uds1);
      wait_healthz(ad1);

      for sid in 0..16_u64 {
        let acq = shard_ctrl_rpc(pd1, M_SHARD_ACQUIRE, &ShardCtrlReq { shard_id: sid });
        assert!(acq.ok, "initial shard {sid} acquire failed: {acq:?}");
      }

      // Stop primary witness 1 so remaining 2/3 quorum experiences failover while renewing all 16 shards across >1 TTL.
      drop(sw1_tx);
      hw1.join().unwrap().unwrap();
      hio::Runtime::new().expect("rt tail check").block_on(async {
        let ep = PlainEndpoint::bind(
          current_net_core(),
          SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
          PlainCfg::new(DcidRoute::new(0, 15)),
        )
        .expect("ep");
        let rpc = RpcClient::new(ep.connect(w2).await.expect("conn w2"));
        let mut all_renewed = false;
        for _ in 0..80 {
          let mut ok = true;
          for sid in [0_u64, 7, 15] {
            let Some(v) = view_lease(&rpc, sid).await else {
              ok = false;
              break;
            };
            if v.owner != Some(10) || v.seq < 2 {
              ok = false;
              break;
            }
          }
          if ok {
            all_renewed = true;
            break;
          }
          sleep(Duration::from_millis(250)).await;
        }
        assert!(
          all_renewed,
          "tail shards failed to renew across 2/3 witness failover within 20s"
        );
        for sid in [0_u64, 7, 15] {
          let v = view_lease(&rpc, sid)
            .await
            .expect("tail shard view must remain live");
          assert_eq!(
            v.owner,
            Some(10),
            "shard {sid} owner mismatch after witness failover"
          );
          assert!(
            v.seq >= 2,
            "tail shard {sid} starved without renewal: seq={}",
            v.seq
          );
        }
      });

      drop(sd1_tx);
      drop(sw2_tx);
      drop(sw3_tx);
      hd1.join().unwrap().unwrap();
      hw2.join().unwrap().unwrap();
      hw3.join().unwrap().unwrap();
      for d in [dw1, dw2, dw3, dd1] {
        let _ = fs::remove_dir_all(d);
      }
    },
  );
}
