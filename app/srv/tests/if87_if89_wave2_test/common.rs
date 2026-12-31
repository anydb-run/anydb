use core::{cell::Cell, mem::take, time::Duration};
use std::{
  env, fs,
  io::{Read, Result as IoResult, Write},
  net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener, TcpStream, UdpSocket},
  os::unix::net::UnixStream as StdUnixStream,
  path::{Path, PathBuf},
  process,
  rc::Rc,
  thread::sleep as std_sleep,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_admin_proto::{
  UDS_FRAME_LEN_PREFIX_BYTE, decode_uds_frame_len, decode_uds_payload, encode_uds_frame,
};
use anydb_obj_server::PeerObjClient;
use anydb_spi_cluster::{
  CommittedEntry, ConsensusDriver, ConsensusEvent, DriverResult, ProposalTicket, Slot, ValueKey,
};
use anydb_spi_kv::{CdcCursor, CdcEvent, CdcSource};
use anydb_spi_type::{EngineId, NodeId};
use anydb_srv::{
  config::{self, DaemonCfg, FileCfg},
  server::admin_uds::{AdminUdsChallenge, AdminUdsRequest, AdminUdsResponse},
};
use clap_args::clap::Command;
use hio::PlatDriver;
use hio_quic_plain::PlainConn;
use hio_rpc::{MultiPathRpcClient, PathMeta, PlaneMask, RpcClient};

thread_local! {
  static W2_SEQ: Cell<u64> = const { Cell::new(0) };
}

pub(super) fn unique_dir(tag: &str) -> PathBuf {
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

/// Builds a single-path `BULK` remote client targeting `drive_id` over `rpc`.
pub(super) fn bulk_peer<S>(
  rpc: RpcClient<PlatDriver>,
  drive_id: u16,
  timeout: Duration,
) -> PeerObjClient<PlatDriver, S> {
  let conn = rpc.as_conn_client().conn().clone();
  let addr = conn.peer_addr();
  let mp = Rc::new(MultiPathRpcClient::<PlainConn<PlatDriver>>::with_default());
  let meta = PathMeta::new(addr).with_planes(PlaneMask::BULK);
  mp.add_path(meta, conn.clone())
    .expect("single bulk path fits");
  PeerObjClient::remote_conn_drive_multipath(mp, vec![(addr, conn)], drive_id, timeout)
    .expect("bulk client exposes one path")
}

pub(super) fn base_cfg(dir: &Path) -> DaemonCfg {
  let matches = config::configure_cmd(Command::new("anydbd"))
    .try_get_matches_from(["anydbd"])
    .expect("default matches");
  let mut cfg = config::build_cfg(&matches, FileCfg::default()).expect("default daemon cfg");
  cfg.conf_dir = dir.to_path_buf();
  cfg.engine.shared.data_dir = Some(dir.to_path_buf());
  cfg.engine.shared.worker_core_cnt = 1;
  cfg.engine.shared.node_id = Some(1);
  cfg.node.dns_enabled = Some(false);
  cfg.node.mail_enabled = Some(false);
  if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = false;
  }
  cfg
}

pub(super) fn free_tcp_addr() -> SocketAddr {
  let l = TcpListener::bind("127.0.0.1:0").expect("bind tcp");
  l.local_addr().expect("tcp addr")
}

pub(super) fn free_peer_block() -> SocketAddr {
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

pub(super) fn send_uds_init(sock: &Path) -> String {
  let mut conn = None;
  for _ in 0..200 {
    if let Ok(s) = StdUnixStream::connect(sock) {
      conn = Some(s);
      break;
    }
    std_sleep(Duration::from_millis(50));
  }
  let mut stream = conn.expect("connect admin UDS");
  stream
    .set_read_timeout(Some(Duration::from_secs(5)))
    .expect("timeout");
  let mut hdr = [0u8; UDS_FRAME_LEN_PREFIX_BYTE];
  stream.read_exact(&mut hdr).expect("read challenge hdr");
  let ch_len = decode_uds_frame_len(hdr).expect("decode challenge len");
  let mut ch_buf = vec![0u8; ch_len];
  stream.read_exact(&mut ch_buf).expect("read challenge");
  let _parsed: AdminUdsChallenge = decode_uds_payload(&ch_buf).expect("decode challenge");
  let req = AdminUdsRequest::Init {
    admin_user: String::from("admin"),
    password: String::from("TestPassw0rd!"),
    engine_mask: u64::MAX,
  };
  let frame = encode_uds_frame(&req).expect("encode init");
  stream.write_all(&frame).expect("write init");
  stream.flush().expect("flush init");
  stream.read_exact(&mut hdr).expect("read resp hdr");
  let resp_len = decode_uds_frame_len(hdr).expect("decode resp len");
  let mut resp_buf = vec![0u8; resp_len];
  stream.read_exact(&mut resp_buf).expect("read resp");
  let parsed: AdminUdsResponse = decode_uds_payload(&resp_buf).expect("decode resp");
  assert!(parsed.ok, "init failed: {:?}", parsed.message);
  parsed.api_token.expect("init must return root api_token")
}

pub(super) fn send_witness_uds(sock: &Path, req: &AdminUdsRequest) -> AdminUdsResponse {
  let mut conn = None;
  for _ in 0..200 {
    if let Ok(s) = StdUnixStream::connect(sock) {
      conn = Some(s);
      break;
    }
    std_sleep(Duration::from_millis(50));
  }
  let mut stream = conn.expect("connect witness admin UDS");
  stream
    .set_read_timeout(Some(Duration::from_secs(15)))
    .expect("timeout");
  let mut hdr = [0u8; UDS_FRAME_LEN_PREFIX_BYTE];
  stream.read_exact(&mut hdr).expect("read challenge hdr");
  let ch_len = decode_uds_frame_len(hdr).expect("decode challenge len");
  let mut ch_buf = vec![0u8; ch_len];
  stream.read_exact(&mut ch_buf).expect("read challenge");
  let _parsed: AdminUdsChallenge = decode_uds_payload(&ch_buf).expect("decode challenge");
  let frame = encode_uds_frame(req).expect("encode witness req");
  stream.write_all(&frame).expect("write witness req");
  stream.flush().expect("flush witness req");
  stream.read_exact(&mut hdr).expect("read resp hdr");
  let resp_len = decode_uds_frame_len(hdr).expect("decode resp len");
  let mut resp_buf = vec![0u8; resp_len];
  stream.read_exact(&mut resp_buf).expect("read resp");
  decode_uds_payload(&resp_buf).expect("decode resp")
}

pub(super) fn http_req(addr: SocketAddr, req: &str) -> IoResult<String> {
  let mut s = TcpStream::connect(addr)?;
  s.set_read_timeout(Some(Duration::from_secs(5)))?;
  s.write_all(req.as_bytes())?;
  let mut buf = String::new();
  s.read_to_string(&mut buf)?;
  Ok(buf)
}

pub(super) struct LocalConsensusDriver(
  pub(super) NodeId,
  pub(super) Vec<ConsensusEvent>,
  pub(super) u64,
  pub(super) u64,
);

impl ConsensusDriver for LocalConsensusDriver {
  async fn propose(&mut self, payload: &[u8]) -> DriverResult<ProposalTicket> {
    let (slot, seq) = (Slot(self.2), self.3);
    self.2 += 1;
    self.3 += 1;
    let key = ValueKey {
      origin: self.0,
      incarnation: 1,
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

pub(super) async fn drain_cdc_paged<S: CdcSource>(
  kv: &S,
  mut cur: CdcCursor,
  limit: usize,
) -> Vec<CdcEvent> {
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
