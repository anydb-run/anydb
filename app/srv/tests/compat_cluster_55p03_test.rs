//! Regression test for `compat/cluster` stop-node-3 cold-query `55P03` lock timeout fix.

#![cfg(all(
  feature = "role-consensus",
  feature = "role-kv",
  feature = "role-obj",
  feature = "role-sql"
))]

use core::time::Duration;
use std::{
  env, fs,
  io::{Read, Result as IoResult, Write},
  net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener, TcpStream},
  os::unix::net::UnixStream as StdUnixStream,
  panic::{AssertUnwindSafe, catch_unwind, resume_unwind},
  path::Path,
  process,
  thread::{Builder as ThreadBuilder, sleep as std_sleep},
  time::{Instant, SystemTime, UNIX_EPOCH},
};

use anydb_admin_proto::{
  UDS_FRAME_LEN_PREFIX_BYTE, decode_uds_frame_len, decode_uds_payload, encode_uds_frame,
};
use anydb_cli::{
  cfg::SslMode,
  wire::{ClientCfg, PgClient},
};
use anydb_spi_cluster::MemberState;
use anydb_spi_type::{EngineId, NodeId};
use anydb_srv::{
  config::{self, DaemonCfg, FileCfg},
  role::NodeRole,
  server::{
    admin_uds::{AdminUdsChallenge, AdminUdsRequest, AdminUdsResponse},
    node_topo::fetch_snapshot_from_seeds,
    run_topology_until_unpinned,
  },
};
use clap_args::clap::Command;
use hio::{
  Runtime,
  proc::{ProcSpawnDriver, SpawnOpt, StdioMode},
  time::sleep,
};
use hio_chan::mpmc;
use hio_trait::PathView;

#[path = "support/port_window.rs"]
mod port_window;
#[path = "support/socket_dir.rs"]
mod socket_dir;
use port_window::{cursor_for, port_free};
use socket_dir::unique_dir;

const TEST_PG_PASSWORD: &str = "secret";
/// Consecutive ports one node binds as its peer, object and witness listeners.
const PEER_BLOCK_SPAN: u16 = 3;

/// Builds a loopback address of `port`.
fn loopback(port: u16) -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port)
}

/// Picks a free loopback address outside the kernel ephemeral window.
///
/// The host ephemeral window is read at run time, so a container that lowered
/// `ip_local_port_range` still yields an address no parallel
/// `TcpListener::bind("127.0.0.1:0")` of another test process can claim while
/// the node builds its topology. Candidates come from the upper private half,
/// which the admin UDS suite never allocates from.
fn free_tcp_addr() -> SocketAddr {
  let cursor = cursor_for(true);
  let (start, end) = cursor.window();
  let span = u32::from(end - start) + 1;
  for _ in 0..span {
    let port = cursor.next_port(1);
    if port_free(port) {
      return loopback(port);
    }
  }
  // A private window that yields nothing still boots through the OS allocator
  // instead of failing the whole cluster suite.
  TcpListener::bind("127.0.0.1:0")
    .and_then(|listener| listener.local_addr())
    .unwrap_or(loopback(start))
}

/// Picks the first address of `PEER_BLOCK_SPAN` consecutive loopback ports.
///
/// Reserving them with UDP sockets proved nothing, because a TCP bind of
/// another test process ignores the UDP namespace; the block therefore comes
/// from the private window, which the kernel never hands out ephemerally.
fn free_peer_block() -> SocketAddr {
  let cursor = cursor_for(true);
  let (start, end) = cursor.window();
  let span = u32::from(end - start) + 1;
  for _ in 0..span / u32::from(PEER_BLOCK_SPAN) {
    let base = cursor.next_port(PEER_BLOCK_SPAN);
    if base > end.saturating_sub(PEER_BLOCK_SPAN - 1) {
      continue;
    }
    if (0..PEER_BLOCK_SPAN).all(|off| port_free(base + off)) {
      return loopback(base);
    }
  }
  // A private window that yields no block falls back to an OS-picked block so
  // the suite still boots instead of failing before any node starts.
  for _ in 0..64 {
    let Ok(probe) = TcpListener::bind("127.0.0.1:0") else {
      break;
    };
    let Ok(addr) = probe.local_addr() else {
      break;
    };
    let base = addr.port();
    drop(probe);
    if base > 0 && base < 65_000 && (0..PEER_BLOCK_SPAN).all(|off| port_free(base + off)) {
      return loopback(base);
    }
  }
  loopback(start)
}

fn peer_off(base: SocketAddr, off: u16) -> SocketAddr {
  SocketAddr::new(base.ip(), base.port() + off)
}

fn http_req(addr: SocketAddr, req: &str) -> IoResult<String> {
  let mut stream = TcpStream::connect(addr)?;
  stream.set_read_timeout(Some(Duration::from_secs(5)))?;
  stream.write_all(req.as_bytes())?;
  let mut out = String::new();
  stream.read_to_string(&mut out)?;
  Ok(out)
}

/// Waits until `deadline` for `addr` to answer `/healthz` with `200`.
fn wait_healthz_200(addr: SocketAddr, deadline: Instant) -> bool {
  loop {
    if let Ok(resp) = http_req(
      addr,
      &format!("GET /healthz HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n"),
    ) && resp.starts_with("HTTP/1.1 200")
    {
      return true;
    }
    if Instant::now() >= deadline {
      return false;
    }
    std_sleep(Duration::from_millis(50));
  }
}

fn init_cluster_token(sock: &Path) -> String {
  let mut conn = None;
  for _ in 0..480 {
    if let Ok(stream) = StdUnixStream::connect(sock) {
      conn = Some(stream);
      break;
    }
    std_sleep(Duration::from_millis(50));
  }
  let mut s = conn.expect("connect admin UDS");
  s.set_read_timeout(Some(Duration::from_secs(12)))
    .expect("timeout");
  let mut hdr = [0_u8; UDS_FRAME_LEN_PREFIX_BYTE];
  s.read_exact(&mut hdr).expect("challenge hdr");
  let ch_len = decode_uds_frame_len(hdr).expect("challenge len");
  let mut ch_buf = vec![0_u8; ch_len];
  s.read_exact(&mut ch_buf).expect("challenge");
  let _challenge: AdminUdsChallenge = decode_uds_payload(&ch_buf).expect("decode challenge");
  let req = AdminUdsRequest::Init {
    admin_user: String::from("admin"),
    password: String::from(TEST_PG_PASSWORD),
    engine_mask: u64::MAX,
  };
  let frame = encode_uds_frame(&req).expect("encode init");
  s.write_all(&frame).expect("write init");
  s.flush().expect("flush init");
  s.read_exact(&mut hdr).expect("resp hdr");
  let resp_len = decode_uds_frame_len(hdr).expect("resp len");
  let mut resp_buf = vec![0_u8; resp_len];
  s.read_exact(&mut resp_buf).expect("resp");
  let parsed: AdminUdsResponse = decode_uds_payload(&resp_buf).expect("decode resp");
  assert!(parsed.ok, "init failed: {:?}", parsed.message);
  parsed.api_token.expect("init root api token")
}

fn wait_witness_members(admins: &[SocketAddr], tok: &str) -> bool {
  for _ in 0..240 {
    let all_ready = admins.iter().all(|&addr| {
      http_req(
        addr,
        &format!(
          "GET /api/v1/witness/status HTTP/1.1\r\nHost: {addr}\r\nAuthorization: Bearer {tok}\r\nConnection: close\r\n\r\n"
        ),
      )
      .is_ok_and(|s| s.contains("\"member_li\":[1,2,3]"))
    });
    if all_ready {
      return true;
    }
    std_sleep(Duration::from_millis(50));
  }
  false
}

fn wait_member_not_active(seed_w: SocketAddr, node_id: u32) -> bool {
  let rt = Runtime::new().expect("snapshot runtime");
  rt.block_on(Box::pin(async {
    let deadline = Instant::now() + Duration::from_secs(12);
    while Instant::now() < deadline {
      if let Ok((_, snap)) = fetch_snapshot_from_seeds(&[seed_w], 0).await
        && snap.member_li.iter().any(|m| {
          m.id == NodeId(u64::from(node_id))
            && matches!(m.state, MemberState::Draining | MemberState::Down)
        })
      {
        return true;
      }
      sleep(Duration::from_millis(25)).await;
    }
    false
  }))
}

#[derive(Clone, Copy)]
struct NodeAddr {
  peer: SocketAddr,
  pg: SocketAddr,
  admin: SocketAddr,
}

fn node_cfg(
  id: u32,
  dir: &Path,
  addr: NodeAddr,
  consensus_peers: Vec<(u32, SocketAddr)>,
  kv_seeds: Vec<SocketAddr>,
  obj_peers: Vec<SocketAddr>,
) -> DaemonCfg {
  let matches = config::configure_cmd(Command::new("anydbd"))
    .try_get_matches_from(["anydbd"])
    .expect("default matches");
  let mut cfg = config::build_cfg(&matches, FileCfg::default()).expect("default daemon cfg");
  cfg.conf_dir = dir.to_path_buf();
  cfg.engine.shared.node_id = Some(id);
  cfg.engine.shared.data_dir = Some(dir.to_path_buf());
  cfg.engine.shared.worker_core_cnt = 1;
  cfg.admin_listen = addr.admin;
  // Every node must use admin-UDS mode (`with_seed(false)`) so sibling nodes
  // wait for `init_cluster_token(&uds1)` instead of racing `bootstrap_root`.
  cfg.admin_uds = Some(dir.join("admin.sock"));
  cfg.node.cluster_id = Some(1);
  // Only the local host node enables `NodeRole::Obj` so all 3 KV nodes read/write the shared
  // `DiskObjStore` via `obj_peers` across Node 3 shutdown instead of isolated per-node disks.
  cfg.node.enabled_role_li = if obj_peers.is_empty() {
    vec![
      NodeRole::Consensus,
      NodeRole::Obj,
      NodeRole::Kv,
      NodeRole::Sql,
    ]
  } else {
    vec![NodeRole::Consensus, NodeRole::Kv, NodeRole::Sql]
  };
  cfg.node.peer_listen = Some(addr.peer);
  cfg.node.consensus_peer_li = consensus_peers;
  cfg.node.kv_peer_li = kv_seeds;
  cfg.node.obj_peer_li = obj_peers;
  cfg.node.shard_count = Some(4);
  cfg.node.init_shard_li = None;
  cfg.node.dns_enabled = Some(false);
  cfg.node.mail_enabled = Some(false);
  if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = true;
    pg.plain_listen = addr.pg;
  }
  cfg
}

fn pg_cfg(port: u16) -> ClientCfg {
  ClientCfg {
    host: String::from("127.0.0.1"),
    port,
    user: String::from("admin@root"),
    password: String::from(TEST_PG_PASSWORD),
    database: Some(String::from("postgres")),
    org: None,
    keyspace: None,
    application_name: String::from("compat-cluster-55p03"),
    ssl: SslMode::Disable,
  }
}

fn with_cluster_env(test_name: &str, body: impl FnOnce()) {
  if env::var("ANYDB_POSTGRESQL_PASSWORD").is_ok_and(|v| !v.is_empty()) {
    let res = catch_unwind(AssertUnwindSafe(body));
    if let Ok(done_path) = env::var("ANYDB_COMPAT_55P03_DONE") {
      let _ = fs::write(&done_path, if res.is_ok() { "ok" } else { "panic" });
    }
    if let Err(payload) = res {
      resume_unwind(payload);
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
    "anydb_compat_55p03_{safe_tag}_{}_{nonce}.done",
    process::id()
  ));
  let _ = fs::remove_file(&done_file);
  let rt = Runtime::new().expect("hio runtime");
  rt.block_on(Box::pin(async {
    let arg_li = [
      PathView::new(b"--exact"),
      PathView::new(test_name.as_bytes()),
    ];
    let env_li = [
      (
        PathView::new(b"ANYDB_POSTGRESQL_PASSWORD"),
        PathView::new(TEST_PG_PASSWORD.as_bytes()),
      ),
      (
        PathView::new(b"ANYDB_COMPAT_55P03_DONE"),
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
  }));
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
    "test {test_name} with cluster env failed: outcome={outcome:?}"
  );
}

#[test]
fn three_node_graceful_stop_node3_cold_select_no_55p03() {
  with_cluster_env(
    "three_node_graceful_stop_node3_cold_select_no_55p03",
    || {
      let (d1, d2, d3) = (
        unique_dir("55p03_n1"),
        unique_dir("55p03_n2"),
        unique_dir("55p03_n3"),
      );
      let (p1, p2, p3) = (free_peer_block(), free_peer_block(), free_peer_block());
      let (a1, a2, a3) = (free_tcp_addr(), free_tcp_addr(), free_tcp_addr());
      let (pg1, pg2, pg3) = (free_tcp_addr(), free_tcp_addr(), free_tcp_addr());
      let o1 = peer_off(p1, 1);
      let (w1, w2, w3) = (peer_off(p1, 2), peer_off(p2, 2), peer_off(p3, 2));
      let consensus_peers = vec![(1, w1), (2, w2), (3, w3)];
      let obj_peers = vec![o1];
      let kv_seeds = vec![p1, p2, p3];

      let cfg1 = node_cfg(
        1,
        &d1,
        NodeAddr {
          peer: p1,
          pg: pg1,
          admin: a1,
        },
        consensus_peers.clone(),
        kv_seeds.clone(),
        Vec::new(),
      );
      let uds1 = d1.join("admin.sock");
      let cfg2 = node_cfg(
        2,
        &d2,
        NodeAddr {
          peer: p2,
          pg: pg2,
          admin: a2,
        },
        consensus_peers.clone(),
        kv_seeds.clone(),
        obj_peers.clone(),
      );
      let cfg3 = node_cfg(
        3,
        &d3,
        NodeAddr {
          peer: p3,
          pg: pg3,
          admin: a3,
        },
        consensus_peers,
        kv_seeds,
        obj_peers,
      );

      let (stop1, rx1) = mpmc::null_async();
      let (stop2, rx2) = mpmc::null_async();
      let (stop3, rx3) = mpmc::null_async();

      let h1 = ThreadBuilder::new()
        .stack_size(8 * 1024 * 1024)
        .spawn(move || run_topology_until_unpinned(cfg1, rx1))
        .expect("spawn n1");
      let h2 = ThreadBuilder::new()
        .stack_size(8 * 1024 * 1024)
        .spawn(move || run_topology_until_unpinned(cfg2, rx2))
        .expect("spawn n2");
      let h3 = ThreadBuilder::new()
        .stack_size(8 * 1024 * 1024)
        .spawn(move || run_topology_until_unpinned(cfg3, rx3))
        .expect("spawn n3");
      let tok = init_cluster_token(&uds1);

      // One shared readiness budget keeps a slow bootstrap from turning into
      // a per-node timeout that outlives the runner's per-test limit.
      let ready_deadline = Instant::now() + Duration::from_secs(60);
      assert!(wait_healthz_200(a1, ready_deadline), "node 1 ready");
      assert!(wait_healthz_200(a2, ready_deadline), "node 2 ready");
      assert!(wait_healthz_200(a3, ready_deadline), "node 3 ready");
      assert!(
        wait_witness_members(&[a1, a2, a3], &tok),
        "witness quorum 1..=3 converged"
      );

      // Gracefully stop node 3 before running any cold SQL query on node 2.
      drop(stop3);
      h3.join().expect("join n3").expect("n3 clean shutdown");
      assert!(
        wait_member_not_active(w2, 3),
        "node 2 observed node 3 Draining/Down"
      );

      let t0 = Instant::now();
      let rt = Runtime::new().expect("pg client runtime");
      let (select_val, rows) = rt.block_on(Box::pin(async {
        let mut client = PgClient::connect(&pg_cfg(pg2.port()))
          .await
          .expect("connect node 2 PG");
        let first = client
          .query("SELECT 1")
          .await
          .expect("cold SELECT 1 on node 2 after node 3 stop must not fail with 55P03");
        let val = first.row_li[0][0]
          .as_deref()
          .map(|b| String::from_utf8_lossy(b).into_owned())
          .expect("SELECT 1 value");
        client
          .execute("CREATE TABLE compat_55p03_repro (id INT PRIMARY KEY, note TEXT)")
          .await
          .expect("create table across surviving quorum");
        client
          .execute("INSERT INTO compat_55p03_repro VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd')")
          .await
          .expect("insert 4 rows across shards");
        let got = client
          .query("SELECT id, note FROM compat_55p03_repro ORDER BY id")
          .await
          .expect("query inserted rows");
        client.close().await;
        (val, got)
      }));

      assert_eq!(select_val, "1");
      assert_eq!(rows.row_cnt(), 4);
      assert_eq!(rows.row_li[3][1].as_deref(), Some(b"d".as_slice()));
      assert!(
        t0.elapsed() < Duration::from_secs(10),
        "cold query took too long after node 3 stop: {:?}",
        t0.elapsed()
      );

      drop(stop2);
      drop(stop1);
      h2.join().expect("join n2").expect("n2 clean shutdown");
      h1.join().expect("join n1").expect("n1 clean shutdown");
      let _ = fs::remove_dir_all(&d1);
      let _ = fs::remove_dir_all(&d2);
      let _ = fs::remove_dir_all(&d3);
    },
  );
}
