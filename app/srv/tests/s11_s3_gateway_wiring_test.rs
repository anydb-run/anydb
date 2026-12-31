#![recursion_limit = "256"]
#![cfg(all(feature = "role-obj", feature = "role-kv", feature = "role-s3"))]

//! S11 production wiring test: `spawn_s3_gateway` installs server usage and
//! quota hooks so over-limit writes fail and usage flushes into static KV rows.

#[path = "support/socket_dir.rs"]
mod socket_dir;

use core::{str::from_utf8, time::Duration};
use std::{
  fs,
  io::{Error as IoError, Read, Write},
  net::{IpAddr, Ipv4Addr, Shutdown as StdShutdown, SocketAddr, TcpListener, TcpStream, UdpSocket},
  os::unix::net::UnixStream as StdUnixStream,
  path::{Path, PathBuf},
  thread::{Builder as ThreadBuilder, JoinHandle, sleep as thread_sleep},
};

use anydb_admin_proto::{
  UDS_FRAME_LEN_PREFIX_BYTE, decode_uds_frame_len, decode_uds_payload, encode_uds_frame,
};
use anydb_net::Shutdown;
#[cfg(feature = "role-sql")]
use anydb_rel_sys::UsageDeltaRow;
use anydb_s3_gateway::{
  CAP_S3_ALL, S3UsageBucketKey, S3UsageCounters, S3UsageFlushEntry, SigV4SignReq,
  encode_s3_usage_kv_rows, provision_s3_credential, sign_sigv4_headers,
};
use anydb_spi_kv::{KeyRange, KvPair, KvStore};
use anydb_spi_tenant::{AuthSession, CapMask, TriggerCtx};
use anydb_spi_type::{EngineId, EngineMask, PrincipalId, TenantId};
use anydb_srv::{
  config::{self, DaemonCfg, FileCfg},
  error::Result as SrvResult,
  role::{CompiledRoleMask, NodeRole, validate_node_roles},
  server::{
    admin_uds::{AdminUdsChallenge, AdminUdsRequest, AdminUdsResponse},
    node::{boot_node_obj, spawn_s3_gateway},
    node_kv::boot_node_kv,
    run_generic_topology_until_unpinned,
  },
};
use anydb_tenant::TenantPlane;
use clap_args::clap::Command;
use hio::{
  buf::LocalBuf, current_net_core, rt::run_each_unpinned_with, tcp::TcpStream as HioTcpStream,
  time::sleep as async_sleep,
};
use hio_chan::{CloseHandle, mpmc};
use hio_trait::{AsyncReadRent, AsyncWriteRent};

fn base_cfg() -> DaemonCfg {
  let matches = config::configure_cmd(Command::new("anydbd"))
    .try_get_matches_from(["anydbd"])
    .expect("default matches");
  config::build_cfg(&matches, FileCfg::default()).expect("default daemon cfg")
}

fn free_addr() -> SocketAddr {
  let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
  listener.local_addr().expect("local addr")
}

fn http_roundtrip(addr: SocketAddr, raw_req: &str) -> Result<String, IoError> {
  let mut stream = TcpStream::connect(addr)?;
  stream.set_read_timeout(Some(Duration::from_secs(3)))?;
  stream.write_all(raw_req.as_bytes())?;
  let _ = stream.shutdown(StdShutdown::Write);
  let mut out = String::new();
  let _ = stream.read_to_string(&mut out);
  Ok(out)
}

fn send_uds_init(sock: &Path) {
  let mut stream = None;
  for _ in 0..80 {
    if let Ok(conn) = StdUnixStream::connect(sock) {
      stream = Some(conn);
      break;
    }
    thread_sleep(Duration::from_millis(25));
  }
  let mut conn = stream.unwrap_or_else(|| panic!("failed to connect admin UDS {}", sock.display()));
  conn
    .set_read_timeout(Some(Duration::from_secs(3)))
    .expect("set uds timeout");
  let mut hdr = [0u8; UDS_FRAME_LEN_PREFIX_BYTE];
  conn.read_exact(&mut hdr).expect("read uds challenge hdr");
  let ch_len = decode_uds_frame_len(hdr).expect("decode uds challenge len");
  let mut ch_buf = vec![0u8; ch_len];
  conn.read_exact(&mut ch_buf).expect("read uds challenge");
  let _challenge: AdminUdsChallenge = decode_uds_payload(&ch_buf).expect("decode uds challenge");
  let req = AdminUdsRequest::Init {
    admin_user: String::from("admin"),
    password: String::from("TestPassw0rd!"),
    engine_mask: u64::MAX,
  };
  let frame = encode_uds_frame(&req).expect("encode init req");
  conn.write_all(&frame).expect("write init req");
  conn.flush().expect("flush init req");
  conn.read_exact(&mut hdr).expect("read init resp hdr");
  let resp_len = decode_uds_frame_len(hdr).expect("decode init resp len");
  let mut resp_buf = vec![0u8; resp_len];
  conn.read_exact(&mut resp_buf).expect("read init resp");
  let resp: AdminUdsResponse = decode_uds_payload(&resp_buf).expect("decode uds response");
  assert!(resp.ok, "admin uds init failed: {:?}", resp.message);
}

struct BackingStorage {
  kv_peer: SocketAddr,
  obj_peer: SocketAddr,
  dir: PathBuf,
  stop_tx: Option<CloseHandle<mpmc::Null>>,
  handle: Option<JoinHandle<SrvResult<()>>>,
}

impl BackingStorage {
  fn spawn(tag: &str) -> Self {
    let mut peer_base = None;
    for _ in 0..32 {
      if let Ok(u0) = UdpSocket::bind("127.0.0.1:0") {
        let base = u0.local_addr().expect("u0").port();
        if base < 65_000
          && UdpSocket::bind((IpAddr::V4(Ipv4Addr::LOCALHOST), base + 1)).is_ok()
          && UdpSocket::bind((IpAddr::V4(Ipv4Addr::LOCALHOST), base + 2)).is_ok()
        {
          peer_base = Some(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), base));
          break;
        }
      }
    }
    let kv_peer = peer_base.expect("3 consecutive v4 UDP ports");
    let obj_peer = SocketAddr::new(kv_peer.ip(), kv_peer.port() + 1);
    let dir = socket_dir::unique_dir(tag);
    let sock_path = dir.join("admin.sock");
    let _ = fs::remove_file(&sock_path);
    let admin_addr = free_addr();
    let mut cfg = base_cfg();
    cfg.conf_dir = dir.clone();
    cfg.admin_listen = admin_addr;
    cfg.admin_uds = Some(sock_path.clone());
    cfg.engine.shared.data_dir = Some(dir.clone());
    cfg.engine.shared.worker_core_cnt = 1;
    cfg.engine.shared.node_id = Some(1);
    cfg.node.enabled_role_li = vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Consensus];
    cfg.node.peer_listen = Some(kv_peer);
    cfg.node.consensus_peer_li = vec![(1, SocketAddr::new(kv_peer.ip(), kv_peer.port() + 2))];
    cfg.node.cluster_id = Some(1);
    cfg.node.shard_count = Some(1);
    cfg.node.init_shard_li = Some(vec![0]);
    cfg.node.s3_enabled = false;
    cfg.node.dns_enabled = Some(false);
    cfg.node.mail_enabled = Some(false);
    if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
      pg.enabled = false;
    }
    let (stop_tx, stop_rx) = mpmc::null_async();
    let handle = ThreadBuilder::new()
      .stack_size(8 * 1024 * 1024)
      .name(format!("anydb_bk_{tag}"))
      .spawn(move || run_generic_topology_until_unpinned(cfg, stop_rx))
      .expect("spawn backing storage");
    send_uds_init(&sock_path);
    let _ = fs::remove_file(&sock_path);
    let mut ready = false;
    for _ in 0..120 {
      if let Ok(resp) = http_roundtrip(
        admin_addr,
        &format!("GET /healthz HTTP/1.1\r\nHost: {admin_addr}\r\nConnection: close\r\n\r\n"),
      ) && resp.starts_with("HTTP/1.1 200")
      {
        ready = true;
        break;
      }
      thread_sleep(Duration::from_millis(25));
    }
    assert!(ready, "backing storage failed to become ready");
    Self {
      kv_peer,
      obj_peer,
      dir,
      stop_tx: Some(stop_tx),
      handle: Some(handle),
    }
  }
}

impl Drop for BackingStorage {
  fn drop(&mut self) {
    drop(self.stop_tx.take());
    if let Some(h) = self.handle.take() {
      let _ = h.join();
    }
    let _ = fs::remove_dir_all(&self.dir);
  }
}

struct Resp {
  status: u16,
  body: Vec<u8>,
}

struct GatewayClient {
  addr: SocketAddr,
  host: String,
  ak: String,
  sk: Vec<u8>,
}

impl GatewayClient {
  fn new(addr: SocketAddr, ak: String, sk: Vec<u8>) -> Self {
    Self {
      addr,
      host: addr.to_string(),
      ak,
      sk,
    }
  }

  async fn request(&self, method: &str, target: &str, body: &[u8]) -> Resp {
    let (path, raw_query) = target.split_once('?').unwrap_or((target, ""));
    let (auth, amz_date, payload_hash) = sign_sigv4_headers(&SigV4SignReq {
      method,
      host: &self.host,
      path,
      raw_query,
      access_key: &self.ak,
      secret: &self.sk,
      region: "us-east-1",
      body,
    })
    .expect("sign");
    let mut wire = format!(
      "{method} {target} HTTP/1.1\r\nHost: {}\r\nAuthorization: {auth}\r\nx-amz-date: {amz_date}\r\nx-amz-content-sha256: {payload_hash}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
      self.host,
      body.len(),
    )
    .into_bytes();
    wire.extend_from_slice(body);
    let mut stream = HioTcpStream::connect(current_net_core(), self.addr)
      .await
      .expect("tcp connect");
    let mut off = 0usize;
    while off < wire.len() {
      let end = (off + 64 * 1024).min(wire.len());
      let chunk = LocalBuf::from_vec(wire[off..end].to_vec());
      let (res, _) = stream.write(chunk).await;
      let written = res.expect("tcp write");
      assert!(written > 0);
      off += written;
    }
    let mut raw = Vec::new();
    let head_end;
    loop {
      let (res, buf) = stream.read(vec![0u8; 64 * 1024]).await;
      let n = res.expect("tcp read");
      assert!(n > 0, "incomplete response head");
      raw.extend_from_slice(&buf[..n]);
      if let Some(pos) = raw.windows(4).position(|win| win == b"\r\n\r\n") {
        head_end = pos;
        break;
      }
    }
    let head = from_utf8(&raw[..head_end]).expect("utf8 head");
    let mut lines = head.split("\r\n");
    let status = lines
      .next()
      .expect("status line")
      .split_whitespace()
      .nth(1)
      .expect("status code")
      .parse::<u16>()
      .expect("u16 status");
    let mut content_len = None;
    let mut chunked = false;
    for line in lines {
      if let Some((key, val)) = line.split_once(':') {
        if key.trim().eq_ignore_ascii_case("content-length") {
          content_len = val.trim().parse::<usize>().ok();
        } else if key.trim().eq_ignore_ascii_case("transfer-encoding")
          && val.to_ascii_lowercase().contains("chunked")
        {
          chunked = true;
        }
      }
    }
    let body_start = head_end + 4;
    let resp = if let Some(cl) = content_len {
      while raw.len() < body_start + cl {
        let (res, buf) = stream.read(vec![0u8; 64 * 1024]).await;
        let n = res.expect("read body");
        assert!(n > 0, "truncated response body");
        raw.extend_from_slice(&buf[..n]);
      }
      Resp {
        status,
        body: raw[body_start..body_start + cl].to_vec(),
      }
    } else {
      loop {
        let (res, buf) = stream.read(vec![0u8; 64 * 1024]).await;
        let n = res.expect("read body");
        if n == 0 {
          break;
        }
        raw.extend_from_slice(&buf[..n]);
      }
      let tail = &raw[body_start..];
      Resp {
        status,
        body: if chunked {
          decode_chunked(tail)
        } else {
          tail.to_vec()
        },
      }
    };
    let _ = stream.close().await;
    resp
  }
}

fn decode_chunked(mut buf: &[u8]) -> Vec<u8> {
  let mut out = Vec::new();
  loop {
    let Some(crlf) = buf.windows(2).position(|win| win == b"\r\n") else {
      return out;
    };
    let Ok(size_text) = from_utf8(&buf[..crlf]) else {
      return out;
    };
    let Ok(size) = usize::from_str_radix(size_text.trim(), 16) else {
      return out;
    };
    buf = &buf[crlf + 2..];
    if size == 0 || buf.len() < size + 2 {
      return out;
    }
    out.extend_from_slice(&buf[..size]);
    buf = &buf[size + 2..];
  }
}

fn quota_xml(max_bytes: u64, max_objs: u64) -> Vec<u8> {
  format!(
    "<QuotaConfiguration><MaxLogicalBytes>{max_bytes}</MaxLogicalBytes><MaxObjectCount>{max_objs}</MaxObjectCount></QuotaConfiguration>"
  )
  .into_bytes()
}

fn static_row_table_id(key: &[u8]) -> Option<u64> {
  if key.first() != Some(&b's') {
    return None;
  }
  let shard_len = usize::from(*key.get(1)?);
  let start = 2 + shard_len;
  let bytes: [u8; 8] = key.get(start..start + 8)?.try_into().ok()?;
  Some(u64::from_be_bytes(bytes))
}

fn usage_table_ids() -> (u64, u64) {
  let entry = S3UsageFlushEntry {
    key: S3UsageBucketKey {
      tenant_id: TenantId::new(1).expect("tenant id"),
      bucket_id: 1,
      incarnation: 1,
      hour_ts: 0,
    },
    counters: S3UsageCounters::default(),
  };
  let rows = encode_s3_usage_kv_rows(&entry, 1, 1).expect("encode probe usage rows");
  (
    static_row_table_id(&rows[0].key).expect("delta table id"),
    static_row_table_id(&rows[1].key).expect("meta table id"),
  )
}

#[cfg(feature = "role-sql")]
fn decode_delta_row(kv_key: &[u8], raw: &[u8]) -> UsageDeltaRow {
  use anydb_spi_rel::{RelRow, RowKeyAad, SpiRowCodec};
  use anydb_spi_type::{KeyspaceId, RowScratch};

  let mut scratch = RowScratch::new();
  let aad = RowKeyAad::new(KeyspaceId::default(), kv_key);
  let decoded = SpiRowCodec
    .decode_row_with_aad(&[], raw, &[], &mut scratch, aad)
    .expect("decode usage delta row");
  UsageDeltaRow::decode(&decoded).expect("UsageDeltaRow")
}

#[test]
fn spawn_s3_gateway_enforces_quota_and_flushes_usage() {
  let backing = BackingStorage::spawn("s3_wiring_bk");
  let client_dir = socket_dir::unique_dir("s3_wiring");
  let s3_addr = free_addr();
  let mut cfg = base_cfg();
  cfg.conf_dir = client_dir.clone();
  cfg.engine.shared.data_dir = None;
  cfg.engine.shared.worker_core_cnt = 1;
  cfg.engine.shared.node_id = Some(2);
  cfg.admin_listen = free_addr();
  cfg.node.enabled_role_li = vec![NodeRole::S3];
  cfg.node.kv_peer_li = vec![backing.kv_peer];
  cfg.node.obj_peer_li = vec![backing.obj_peer];
  cfg.node.consensus_peer_li = vec![(
    1,
    SocketAddr::new(backing.kv_peer.ip(), backing.kv_peer.port() + 2),
  )];
  cfg.node.s3_enabled = true;
  cfg.node.s3_listen = Some(s3_addr);
  cfg.node.dns_enabled = Some(false);
  cfg.node.mail_enabled = Some(false);
  if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = false;
  }
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[]).expect("roles");
  let outcomes = run_each_unpinned_with(
    1,
    |_idx, _cpu, builder| builder,
    move |ctx| {
      let cfg = cfg.clone();
      Box::pin(async move {
        let stop = Shutdown::new();
        let (obj_opt, obj_hs) = boot_node_obj(&cfg, roles, ctx.core_idx, &stop)
          .await
          .map_err(|err| format!("boot obj: {err:?}"))?;
        let (kv_opt, kv_hs) = boot_node_kv(&cfg, roles, 2, ctx.core_idx, obj_opt.clone(), &stop)
          .await
          .map_err(|err| format!("boot kv: {err:?}"))?;
        let kv = kv_opt
          .clone()
          .ok_or_else(|| String::from("remote kv backend missing"))?;
        let plane = TenantPlane::new(kv.clone()).map_err(|err| format!("tenant plane: {err:?}"))?;
        plane
          .bootstrap_root(EngineMask::ALL)
          .await
          .map_err(|err| format!("bootstrap root: {err:?}"))?;
        let meta = plane
          .create_tenant(TenantId::ROOT, TenantId::ROOT, "wired", Some("wired"))
          .await
          .map_err(|err| format!("create tenant: {err:?}"))?;
        let tid = TenantId::new(meta.tenant_id).ok_or_else(|| String::from("zero tenant id"))?;
        let admin = AuthSession {
          tenant_id: tid,
          principal_id: PrincipalId::new(1).expect("principal id"),
          engine_id: EngineId::S3,
          cap_mask: CapMask::ALL,
          trigger_ctx: TriggerCtx::new(0),
          is_system: false,
        };
        let principal = plane
          .create_principal(&admin, "wired-owner", CapMask::from_raw(CAP_S3_ALL))
          .await
          .map_err(|err| format!("create principal: {err:?}"))?;
        let secret = b"wired-secret-key";
        let (ak, _) = provision_s3_credential(&plane, &admin, principal.principal_id, secret)
          .await
          .map_err(|err| format!("s3 credential: {err:?}"))?;
        drop(plane);
        let s3_hs = spawn_s3_gateway(
          &cfg,
          roles,
          ctx.core_idx,
          kv_opt.as_ref(),
          obj_opt.clone(),
          &stop,
        )
        .map_err(|err| format!("spawn s3: {err:?}"))?;
        let listener_addr = cfg
          .node
          .s3_listen
          .ok_or_else(|| String::from("missing s3 listen address"))?;
        let client = GatewayClient::new(listener_addr, ak, secret.to_vec());
        let put_bucket = client.request("PUT", "/wired", b"").await;
        assert_eq!(
          put_bucket.status,
          200,
          "create bucket body: {}",
          String::from_utf8_lossy(&put_bucket.body)
        );
        let put_quota = client
          .request("PUT", "/wired?quota", &quota_xml(500, 5))
          .await;
        assert_eq!(
          put_quota.status,
          200,
          "put quota body: {}",
          String::from_utf8_lossy(&put_quota.body)
        );
        let put_a = client.request("PUT", "/wired/a.bin", &[0x11u8; 300]).await;
        assert_eq!(
          put_a.status,
          200,
          "put a.bin body: {}",
          String::from_utf8_lossy(&put_a.body)
        );
        let put_b = client.request("PUT", "/wired/b.bin", &[0x22u8; 250]).await;
        assert_eq!(put_b.status, 507);
        let usage = client.request("GET", "/wired?usage", b"").await;
        assert_eq!(
          usage.status,
          200,
          "usage body: {}",
          String::from_utf8_lossy(&usage.body)
        );
        let text = from_utf8(&usage.body).expect("utf8 usage");
        assert!(text.contains("<LogicalBytes>300</LogicalBytes>"), "{text}");
        assert!(text.contains("<ObjectCount>1</ObjectCount>"), "{text}");
        stop.trigger();
        for h in s3_hs {
          h.await
            .map_err(|err| format!("s3 join: {err:?}"))?
            .map_err(|err| format!("s3 task: {err:?}"))?;
        }
        let (delta_table, meta_table) = usage_table_ids();
        let mut usage_rows: Vec<KvPair> = Vec::new();
        for _ in 0..100 {
          let pairs = kv
            .scan(&KeyRange::forward(vec![b's'], vec![b't'], 64), None, None)
            .await
            .map_err(|err| format!("scan usage rows: {err:?}"))?;
          usage_rows = pairs
            .into_iter()
            .filter(|pair| {
              matches!(
                static_row_table_id(&pair.key),
                Some(id) if id == delta_table || id == meta_table
              )
            })
            .collect();
          if usage_rows.len() >= 2 {
            break;
          }
          async_sleep(Duration::from_millis(20)).await;
        }
        assert!(
          usage_rows.len() >= 2,
          "expected at least two static usage rows, found {}",
          usage_rows.len()
        );
        #[cfg(feature = "role-sql")]
        {
          let delta_rows: Vec<UsageDeltaRow> = usage_rows
            .iter()
            .filter(|pair| static_row_table_id(&pair.key) == Some(delta_table))
            .map(|pair| decode_delta_row(&pair.key, &pair.val))
            .collect();
          assert_eq!(delta_rows.len(), 1, "expected one usage delta row");
          let row = &delta_rows[0];
          assert_eq!(row.byte_cnt, 300);
          assert_eq!(row.obj_cnt, 1);
        }
        for h in kv_hs {
          h.await
            .map_err(|err| format!("kv join: {err:?}"))?
            .map_err(|err| format!("kv task: {err:?}"))?;
        }
        for h in obj_hs {
          h.await
            .map_err(|err| format!("obj join: {err:?}"))?
            .map_err(|err| format!("obj task: {err:?}"))?;
        }
        Ok::<(), String>(())
      })
    },
  )
  .expect("run single s3 core");
  for outcome in outcomes {
    outcome.expect("s3 wiring worker ok");
  }
  let _ = fs::remove_dir_all(&client_dir);
  drop(backing);
}
