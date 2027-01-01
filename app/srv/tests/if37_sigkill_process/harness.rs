//! Subprocess, socket, and admin helper harness shared by the `IF37` OS `SIGKILL` E2E test.

use core::time::Duration;
use std::{
  fs::{self, File},
  io::{Error as IoError, Read, Result as IoResult, Write},
  net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener, TcpStream, UdpSocket},
  os::unix::net::UnixStream as StdUnixStream,
  path::{Path, PathBuf},
  process::{Child, Command, ExitStatus, Stdio},
  thread::sleep as std_sleep,
};

use anydb_admin_proto::{
  UDS_FRAME_LEN_PREFIX_BYTE, decode_uds_frame_len, decode_uds_payload, encode_uds_frame,
};
use anydb_spi_kv::{KvResult, KvStore, ShardFence, WriteCond, WriteItem, WriteOp};
use anydb_srv::server::{
  admin_uds::{AdminUdsChallenge, AdminUdsRequest, AdminUdsResponse},
  kv_adapter::NodeKvBackend,
};
use hio::{PlatDriver, current_net_core, time::sleep};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint};
use hio_rpc::CallOpts;

pub(super) struct TempDirGuard(pub(super) PathBuf);
impl Drop for TempDirGuard {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

pub(super) struct ChildGuard(&'static str, Option<Child>, PathBuf);
impl ChildGuard {
  pub(super) fn spawn(label: &'static str, conf_dir: &Path, roles: &str) -> Self {
    let log_path = conf_dir.join("anydbd.log");
    // `log_init` writes daemon errors to stdout, so keep both stdout and stderr
    // in a per-child log file instead of discarding them to `Stdio::null()`.
    let stdout = File::options()
      .create(true)
      .append(true)
      .open(&log_path)
      .unwrap_or_else(|e| panic!("open {label} log failed: {e}"));
    let stderr = stdout
      .try_clone()
      .unwrap_or_else(|e| panic!("clone {label} log failed: {e}"));
    let child = Command::new(env!("CARGO_BIN_EXE_anydbd"))
      .args(["--conf-dir", &conf_dir.to_string_lossy(), "--roles", roles])
      .stdin(Stdio::null())
      .stdout(Stdio::from(stdout))
      .stderr(Stdio::from(stderr))
      .spawn()
      .unwrap_or_else(|e| panic!("spawn {label} failed: {e}"));
    Self(label, Some(child), log_path)
  }

  pub(super) fn kill_sigkill(&mut self) -> ExitStatus {
    let mut c = self.1.take().expect("already exited");
    c.kill().expect("SIGKILL");
    c.wait().expect("wait SIGKILL")
  }

  pub(super) fn assert_running(&mut self) {
    if let Some(c) = self.1.as_mut()
      && let Ok(Some(st)) = c.try_wait()
    {
      let log = fs::read_to_string(&self.2).unwrap_or_default();
      panic!("{} exited early: {st}\n{log}", self.0);
    }
  }
}

impl Drop for ChildGuard {
  fn drop(&mut self) {
    if let Some(mut c) = self.1.take() {
      let _ = c.kill();
      let _ = c.wait();
    }
  }
}

pub(super) fn free_tcp_addr() -> SocketAddr {
  TcpListener::bind("127.0.0.1:0")
    .expect("bind tcp")
    .local_addr()
    .expect("tcp")
}

pub(super) fn free_peer_block() -> SocketAddr {
  for _ in 0..32 {
    if let Ok(u0) = UdpSocket::bind("127.0.0.1:0") {
      let base = u0.local_addr().expect("u0").port();
      if base < 65_000
        && let Ok(u1) = UdpSocket::bind(("127.0.0.1", base + 1))
        && let Ok(u2) = UdpSocket::bind(("127.0.0.1", base + 2))
      {
        drop((u0, u1, u2));
        return SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), base);
      }
    }
  }
  panic!("reserve 3 UDP ports failed");
}

pub(super) fn peer_off(base: SocketAddr, off: u16) -> SocketAddr {
  SocketAddr::new(base.ip(), base.port() + off)
}

pub(super) fn bind_ep(route: u8) -> PlainEndpoint<PlatDriver> {
  let lo = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
  PlainEndpoint::bind(
    current_net_core(),
    lo,
    PlainCfg::new(DcidRoute::new(0, route)),
  )
  .expect("plain ep")
}

pub(super) fn opts_3s() -> CallOpts {
  CallOpts::default().with_timeout(Duration::from_secs(3))
}

pub(super) fn write_node_conf(
  root: &Path,
  node: (&str, u32, SocketAddr, SocketAddr),
  w_li: &[SocketAddr],
  obj_peer: Option<SocketAddr>,
  uds: Option<&Path>,
  with_cons: bool,
) -> PathBuf {
  let (tag, node_id, admin, peer_base) = node;
  let (conf_dir, data_dir) = (root.join(format!("c_{tag}")), root.join(format!("d_{tag}")));
  fs::create_dir_all(&conf_dir).expect("conf_dir");
  fs::create_dir_all(&data_dir).expect("data_dir");
  let mut nt = format!(
    "node_id: {node_id}\nworker_core_cnt: 1\ndata_dir: {}\nadmin_listen: {admin}\npeer_listen: {peer_base}\ntls:\n  mode: disabled\n",
    data_dir.display()
  );
  if let Some(u) = uds {
    nt.push_str(&format!("admin_uds: {}\n", u.display()));
  }
  if let Some(o9) = obj_peer {
    nt.push_str("kv_peer_li:\n");
    w_li.iter().for_each(|w| nt.push_str(&format!("  - {w}\n")));
    nt.push_str(&format!("obj_peer_li:\n  - {o9}\n"));
  }
  if with_cons {
    nt.push_str("consensus:\n  cluster_id: 1\n  shard_count: 8\n  consensus_peer_li:\n");
    for (i, w) in w_li.iter().enumerate() {
      nt.push_str(&format!("    - {}@{w}\n", i + 1));
    }
  }
  fs::write(conf_dir.join("node.nt"), nt).expect("write node.nt");
  conf_dir
}

pub(super) fn http_req(addr: SocketAddr, req: &str) -> IoResult<String> {
  let mut s = TcpStream::connect(addr)?;
  s.set_read_timeout(Some(Duration::from_secs(10)))?;
  s.write_all(req.as_bytes())?;
  let mut out = String::new();
  s.read_to_string(&mut out)?;
  Ok(out)
}

pub(super) fn wait_healthz_status(child: &mut ChildGuard, addr: SocketAddr, tries: usize) -> bool {
  let req = format!("GET /healthz HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
  for _ in 0..tries {
    child.assert_running();
    if http_req(addr, &req).is_ok_and(|r| r.starts_with("HTTP/1.1 200")) {
      return true;
    }
    std_sleep(Duration::from_millis(50));
  }
  false
}

pub(super) fn query_uds_witness_status(sock: &Path) -> IoResult<AdminUdsResponse> {
  let mut stream = StdUnixStream::connect(sock)?;
  stream.set_read_timeout(Some(Duration::from_secs(12)))?;
  let mut hdr = [0_u8; UDS_FRAME_LEN_PREFIX_BYTE];
  stream.read_exact(&mut hdr)?;
  let ch_len = decode_uds_frame_len(hdr).map_err(|err| IoError::other(err.to_string()))?;
  let mut ch_buf = vec![0_u8; ch_len];
  stream.read_exact(&mut ch_buf)?;
  let _challenge: AdminUdsChallenge =
    decode_uds_payload(&ch_buf).map_err(|err| IoError::other(err.to_string()))?;
  let req = AdminUdsRequest::WitnessStatus;
  let frame = encode_uds_frame(&req).map_err(|err| IoError::other(err.to_string()))?;
  stream.write_all(&frame)?;
  stream.flush()?;
  stream.read_exact(&mut hdr)?;
  let resp_len = decode_uds_frame_len(hdr).map_err(|err| IoError::other(err.to_string()))?;
  let mut resp_buf = vec![0_u8; resp_len];
  stream.read_exact(&mut resp_buf)?;
  decode_uds_payload(&resp_buf).map_err(|err| IoError::other(err.to_string()))
}

pub(super) fn send_uds_witness_status(sock: &Path, owner: &mut ChildGuard) -> AdminUdsResponse {
  for _ in 0..480 {
    owner.assert_running();
    if let Ok(resp) = query_uds_witness_status(sock) {
      return resp;
    }
    std_sleep(Duration::from_millis(50));
  }
  panic!("connect witness admin UDS");
}

pub(super) fn assert_witness_members_unchanged(w_uds: &[PathBuf]) {
  for sock in w_uds {
    let resp = query_uds_witness_status(sock).expect("witness status");
    assert!(
      resp.ok && resp.message.contains("\"member_li\":[1,2,3]"),
      "witness mutated on {}: {}",
      sock.display(),
      resp.message
    );
  }
}

pub(super) fn send_uds_init_single(sock: &Path, owner: &mut ChildGuard) -> String {
  let mut conn = None;
  for _ in 0..480 {
    owner.assert_running();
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
  let mut ch_buf = vec![0_u8; decode_uds_frame_len(hdr).expect("challenge len")];
  s.read_exact(&mut ch_buf).expect("challenge");
  let _c: AdminUdsChallenge = decode_uds_payload(&ch_buf).expect("decode challenge");
  let req = AdminUdsRequest::Init {
    admin_user: String::from("admin"),
    password: String::from("TestPassw0rd!"),
    engine_mask: u64::MAX,
  };
  s.write_all(&encode_uds_frame(&req).expect("encode init"))
    .expect("write init");
  s.flush().expect("flush init");
  s.read_exact(&mut hdr).expect("resp hdr");
  let mut resp_buf = vec![0_u8; decode_uds_frame_len(hdr).expect("resp len")];
  s.read_exact(&mut resp_buf).expect("resp");
  let parsed: AdminUdsResponse = decode_uds_payload(&resp_buf).expect("decode resp");
  assert!(parsed.ok, "init failed: {:?}", parsed.message);
  parsed.api_token.expect("init root api token")
}

pub(super) async fn wait_shard_fence_retry(kv: &NodeKvBackend, key: &[u8]) -> Option<ShardFence> {
  for _ in 0..40 {
    if let Ok(fence) = kv.shard_fence(key) {
      return Some(fence);
    }
    let _ = kv.get(key, None, None).await;
    sleep(Duration::from_millis(50)).await;
  }
  None
}

pub(super) async fn put_val(
  kv: &NodeKvBackend,
  fence: ShardFence,
  k: &[u8],
  v: &[u8],
  cond: WriteCond,
) -> KvResult<()> {
  let item = WriteItem {
    key: k.to_vec(),
    op: WriteOp::Put(v.to_vec()),
    cond,
  };
  kv.write_batch(&[fence], &[item], None).await.map(|_| ())
}
