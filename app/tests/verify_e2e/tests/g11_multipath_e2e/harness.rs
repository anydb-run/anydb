//! Shared harness for `G11` multi-path and dual-stack end-to-end cluster tests.

use core::fmt::Display;
use std::{
  env,
  ffi::OsStr,
  fs,
  io::{Read, Write},
  net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, TcpListener, TcpStream, UdpSocket},
  os::unix::fs::DirBuilderExt,
  path::{Path, PathBuf},
  process::{self, Child, Command, ExitStatus, Stdio},
  str::from_utf8,
  sync::{
    Arc, Mutex, MutexGuard, OnceLock, PoisonError,
    atomic::{AtomicU64, Ordering},
  },
  thread,
  time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use anydb_net::Shutdown;
use anydb_pg_proto::{
  BeMessage, ClientExchange, ErrorResponse, FeMessage, FeStartupPacket, ProtocolVersion,
  SCRAM_SHA_256, SaslInitialResponse, SaslResponse, StartupParamBuilder,
};
use anydb_runtime_meta::{AnyDbConfig, SharedEngineCfg};
use anydb_spi_type::{EngineId, NetClass, NodeEndpoint, NodeEndpointSet, PlaneMask};
use anydb_srv::{
  DaemonCfg,
  config::{ConfDirServicesCfg, EngineCfg, load_dir_cfg},
  role::{NodeRole, NodeRoleCfg},
  server::node_topo::{
    begin_cluster_drain_to_seeds, drain_batch::WireDrainBatchMemberId, fetch_snapshot_from_seeds,
  },
};
use hio::{
  Runtime, current_driver,
  proc::{ProcSignal, ProcSpawnDriver},
};

pub(super) const CHILD_ENV: &str = "ANYDB_G11_MULTIPATH_CHILD";
pub(super) const CONF_DIR_CHILD_ENV: &str = "ANYDB_G11_MULTIPATH_CONF_DIR";
const CHILD_TEST: &str = "g11_multipath_child";
pub(super) const PG_USER: &str = "anydb";
pub(super) const PG_PASSWORD: &str = "secret";
pub(super) const PG_DATABASE: &str = "anydb";
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const IO_TIMEOUT: Duration = Duration::from_secs(20);

pub(super) struct DirGuard(pub(super) PathBuf);

impl Drop for DirGuard {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

pub(super) fn err_str(err: impl Display) -> String {
  err.to_string()
}

pub(super) fn unique_dir(tag: &str) -> Result<PathBuf, String> {
  static SEQ: AtomicU64 = AtomicU64::new(0);
  let seq = SEQ.fetch_add(1, Ordering::Relaxed);
  let dir = env::temp_dir().join(format!("g11_mp_{tag}_{}_{seq}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir).map_err(err_str)?;
  Ok(dir)
}

pub(super) fn free_tcp_addr(ip: IpAddr) -> Result<SocketAddr, String> {
  let listener = TcpListener::bind(SocketAddr::new(ip, 0)).map_err(err_str)?;
  listener.local_addr().map_err(err_str)
}

pub(super) fn free_peer_block(ip: IpAddr) -> Result<SocketAddr, String> {
  for _ in 0..64 {
    let s0 = UdpSocket::bind(SocketAddr::new(ip, 0)).map_err(err_str)?;
    let port = s0.local_addr().map_err(err_str)?.port();
    if port <= u16::MAX - 2
      && UdpSocket::bind(SocketAddr::new(ip, port + 1)).is_ok()
      && UdpSocket::bind(SocketAddr::new(ip, port + 2)).is_ok()
    {
      return Ok(SocketAddr::new(ip, port));
    }
  }
  Err(format!("failed to allocate 3 contiguous UDP ports on {ip}"))
}

pub(super) const fn peer_off(base: SocketAddr, offset: u16) -> SocketAddr {
  SocketAddr::new(base.ip(), base.port().saturating_add(offset))
}

pub(super) fn ipv6_loopback_probe() -> Result<(), String> {
  let tcp = TcpListener::bind((Ipv6Addr::LOCALHOST, 0))
    .map_err(|err| format!("tcp [::1] bind failed: {err}"))?;
  let udp = UdpSocket::bind((Ipv6Addr::LOCALHOST, 0))
    .map_err(|err| format!("udp [::1] bind failed: {err}"))?;
  drop((tcp, udp));
  Ok(())
}

pub(super) fn default_endpoints(addrs: &[SocketAddr]) -> Result<Vec<NodeEndpoint>, String> {
  addrs
    .iter()
    .enumerate()
    .map(|(idx, &addr)| {
      let nic = u8::try_from(idx).unwrap_or(0);
      let w = 200_u16
        .saturating_sub(u16::try_from(idx * 50).unwrap_or(0))
        .max(1);
      NodeEndpoint::new(addr, NetClass::Private, PlaneMask::ALL, nic, w).map_err(err_str)
    })
    .collect()
}

fn send_fe(stream: &mut TcpStream, msg: &FeMessage<'_>) -> Result<(), String> {
  let mut out = Vec::new();
  msg.encode(&mut out).map_err(err_str)?;
  stream.write_all(&out).map_err(err_str)?;
  stream.flush().map_err(err_str)
}

fn read_pg_frame(stream: &mut TcpStream) -> Result<(u8, Vec<u8>), String> {
  let mut hdr = [0_u8; 5];
  stream.read_exact(&mut hdr).map_err(err_str)?;
  let len =
    usize::try_from(u32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]])).map_err(err_str)?;
  if len < 4 {
    return Err(format!("invalid pg frame length {len}"));
  }
  let mut body = vec![0_u8; len - 4];
  stream.read_exact(&mut body).map_err(err_str)?;
  Ok((hdr[0], body))
}

fn pg_error_text(err: &ErrorResponse<'_>) -> String {
  format!("{} {}", err.sqlstate, err.message)
}

pub(super) struct PgConn {
  stream: TcpStream,
  closed: bool,
}

impl PgConn {
  pub(super) fn connect(
    addr: SocketAddr,
    user: &str,
    password: &str,
    database: &str,
  ) -> Result<Self, String> {
    let mut stream = TcpStream::connect_timeout(&addr, CONNECT_TIMEOUT)
      .map_err(|err| format!("dial {addr}: {err}"))?;
    stream.set_read_timeout(Some(IO_TIMEOUT)).map_err(err_str)?;
    stream
      .set_write_timeout(Some(IO_TIMEOUT))
      .map_err(err_str)?;
    stream.set_nodelay(true).map_err(err_str)?;

    let mut builder = StartupParamBuilder::new();
    builder.insert("user", user).map_err(err_str)?;
    builder.insert("database", database).map_err(err_str)?;
    builder
      .insert("application_name", "g11_multipath_e2e")
      .map_err(err_str)?;
    let mut out = Vec::new();
    FeStartupPacket::StartupMessage {
      version: ProtocolVersion::new(3, 0),
      param: builder.as_param(),
    }
    .encode(&mut out)
    .map_err(err_str)?;
    stream.write_all(&out).map_err(err_str)?;

    let mut exchange: Option<ClientExchange> = None;
    let mut authenticated = false;
    loop {
      let (tag, body) = read_pg_frame(&mut stream)?;
      match BeMessage::parse_body(tag, &body).map_err(err_str)? {
        BeMessage::AuthenticationOk => authenticated = true,
        BeMessage::AuthenticationSasl { method_li } => {
          if !method_li.contains(&SCRAM_SHA_256) {
            return Err(String::from("server offered no SCRAM-SHA-256"));
          }
          let client = ClientExchange::new(user, password).map_err(err_str)?;
          let first = client.first();
          send_fe(
            &mut stream,
            &FeMessage::SaslInitialResponse(SaslInitialResponse {
              mechanism: SCRAM_SHA_256,
              data: Some(first.as_bytes()),
            }),
          )?;
          exchange = Some(client);
        }
        BeMessage::AuthenticationSaslContinue { data } => {
          let challenge = from_utf8(data).map_err(err_str)?;
          let client = exchange
            .as_mut()
            .ok_or_else(|| String::from("unexpected SASL continuation"))?;
          let final_msg = client.final_message(challenge).map_err(err_str)?;
          send_fe(
            &mut stream,
            &FeMessage::SaslResponse(SaslResponse {
              data: final_msg.as_bytes(),
            }),
          )?;
        }
        BeMessage::AuthenticationSaslFinal { data } => {
          let verifier = from_utf8(data).map_err(err_str)?;
          exchange
            .as_mut()
            .ok_or_else(|| String::from("unexpected SASL completion"))?
            .verify_server_final(verifier)
            .map_err(err_str)?;
        }
        BeMessage::ErrorResponse(err) => return Err(pg_error_text(&err)),
        BeMessage::ReadyForQuery { .. } => break,
        _ => {}
      }
    }
    if !authenticated {
      return Err(String::from("authentication did not complete"));
    }
    Ok(Self {
      stream,
      closed: false,
    })
  }

  pub(super) fn query(&mut self, sql: &str) -> Result<Vec<Vec<Option<String>>>, String> {
    send_fe(&mut self.stream, &FeMessage::Query { query: sql })?;
    let mut rows = Vec::new();
    let mut failure: Option<String> = None;
    loop {
      let (tag, body) = read_pg_frame(&mut self.stream)?;
      match BeMessage::parse_body(tag, &body).map_err(err_str)? {
        BeMessage::DataRow(field_li) => rows.push(
          field_li
            .iter()
            .map(|cell| cell.map(|raw| String::from_utf8_lossy(raw).into_owned()))
            .collect(),
        ),
        BeMessage::ErrorResponse(err) => failure = Some(pg_error_text(&err)),
        BeMessage::ReadyForQuery { .. } => break,
        _ => {}
      }
    }
    failure.map_or(Ok(rows), Err)
  }

  pub(super) fn scalar(&mut self, sql: &str) -> Result<Option<String>, String> {
    Ok(
      self
        .query(sql)?
        .into_iter()
        .next()
        .and_then(|row| row.into_iter().next())
        .flatten(),
    )
  }

  pub(super) fn close(mut self) -> Result<(), String> {
    if !self.closed {
      self.closed = true;
      send_fe(&mut self.stream, &FeMessage::Terminate)?;
    }
    Ok(())
  }
}

impl Drop for PgConn {
  fn drop(&mut self) {
    if !self.closed {
      self.closed = true;
      let _ = send_fe(&mut self.stream, &FeMessage::Terminate);
    }
  }
}

pub(super) fn http_get(addr: SocketAddr, path: &str) -> Result<String, String> {
  let mut sock = TcpStream::connect_timeout(&addr, Duration::from_millis(500)).map_err(err_str)?;
  let t = Some(Duration::from_secs(5));
  sock.set_read_timeout(t).map_err(err_str)?;
  sock.set_write_timeout(t).map_err(err_str)?;
  let req = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
  sock.write_all(req.as_bytes()).map_err(err_str)?;
  let mut out = String::new();
  sock.read_to_string(&mut out).map_err(err_str)?;
  Ok(out)
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum MpRoleMode {
  Storage,
  Gateway,
  Compact,
}

impl MpRoleMode {
  const fn as_str(self) -> &'static str {
    match self {
      Self::Storage => "storage",
      Self::Gateway => "gateway",
      Self::Compact => "compact",
    }
  }

  fn parse(raw: &str) -> Result<Self, String> {
    match raw {
      "storage" => Ok(Self::Storage),
      "gateway" => Ok(Self::Gateway),
      "compact" => Ok(Self::Compact),
      _ => Err(format!("unknown g11 role mode: {raw}")),
    }
  }
}

#[derive(Clone)]
pub(super) struct MpNodeSpec {
  pub(super) node_id: u32,
  pub(super) worker_core_cnt: usize,
  pub(super) role_mode: MpRoleMode,
  pub(super) data_dir: Option<PathBuf>,
  pub(super) conf_dir: PathBuf,
  pub(super) admin_listen: SocketAddr,
  pub(super) pg_listen: SocketAddr,
  pub(super) peer_listen_li: Vec<SocketAddr>,
  pub(super) endpoint_li: Vec<NodeEndpoint>,
  pub(super) kv_peer_li: Vec<SocketAddr>,
  pub(super) obj_peer_li: Vec<SocketAddr>,
  pub(super) consensus_peer_li: Vec<(u32, SocketAddr)>,
}

fn encode_endpoint(ep: &NodeEndpoint) -> String {
  format!(
    "{}@{}@{}@{}@{}",
    ep.addr,
    ep.net_class.raw(),
    ep.plane.raw(),
    ep.nic_group,
    ep.weight
  )
}

fn parse_endpoint(raw: &str) -> Result<NodeEndpoint, String> {
  let p: Vec<&str> = raw.split('@').collect();
  if p.len() != 5 {
    return Err(format!("invalid encoded endpoint: {raw}"));
  }
  NodeEndpoint::new(
    p[0].parse().map_err(err_str)?,
    NetClass::from_raw(p[1].parse().map_err(err_str)?).map_err(err_str)?,
    PlaneMask::try_from_raw(p[2].parse().map_err(err_str)?).map_err(err_str)?,
    p[3].parse().map_err(err_str)?,
    p[4].parse().map_err(err_str)?,
  )
  .map_err(err_str)
}

fn split_csv<T>(s: &str, f: impl Fn(&str) -> Result<T, String>) -> Result<Vec<T>, String> {
  if s.is_empty() {
    return Ok(Vec::new());
  }
  s.split(',').map(f).collect()
}

fn join_csv<T>(li: &[T], f: impl Fn(&T) -> String) -> String {
  li.iter().map(f).collect::<Vec<_>>().join(",")
}

impl MpNodeSpec {
  pub(super) fn encode(&self) -> String {
    let data = self
      .data_dir
      .as_ref()
      .map_or_else(String::new, |p| p.display().to_string());
    [
      self.node_id.to_string(),
      self.worker_core_cnt.to_string(),
      self.role_mode.as_str().to_owned(),
      data,
      self.conf_dir.display().to_string(),
      self.admin_listen.to_string(),
      self.pg_listen.to_string(),
      join_csv(&self.peer_listen_li, ToString::to_string),
      join_csv(&self.endpoint_li, encode_endpoint),
      join_csv(&self.kv_peer_li, ToString::to_string),
      join_csv(&self.obj_peer_li, ToString::to_string),
      join_csv(&self.consensus_peer_li, |(id, a)| format!("{id}@{a}")),
    ]
    .join("|")
  }

  pub(super) fn parse(raw: &str) -> Result<Self, String> {
    let f: Vec<&str> = raw.split('|').collect();
    if f.len() != 12 {
      return Err(format!("invalid g11 child spec field count: {}", f.len()));
    }
    let parse_addr = |s: &str| s.parse().map_err(err_str);
    Ok(Self {
      node_id: f[0].parse().map_err(err_str)?,
      worker_core_cnt: f[1].parse().map_err(err_str)?,
      role_mode: MpRoleMode::parse(f[2])?,
      data_dir: (!f[3].is_empty()).then(|| PathBuf::from(f[3])),
      conf_dir: PathBuf::from(f[4]),
      admin_listen: f[5].parse().map_err(err_str)?,
      pg_listen: f[6].parse().map_err(err_str)?,
      peer_listen_li: split_csv(f[7], parse_addr)?,
      endpoint_li: split_csv(f[8], parse_endpoint)?,
      kv_peer_li: split_csv(f[9], parse_addr)?,
      obj_peer_li: split_csv(f[10], parse_addr)?,
      consensus_peer_li: split_csv(f[11], |item| {
        let (id, addr) = item
          .split_once('@')
          .ok_or_else(|| format!("invalid consensus id@addr: {item}"))?;
        Ok((id.parse().map_err(err_str)?, addr.parse().map_err(err_str)?))
      })?,
    })
  }

  pub(super) fn daemon_cfg(&self) -> Result<DaemonCfg, String> {
    let is_storage = self.role_mode == MpRoleMode::Storage;
    let role_li = match self.role_mode {
      MpRoleMode::Storage if self.obj_peer_li.is_empty() => vec![
        NodeRole::Sql,
        NodeRole::Kv,
        NodeRole::Consensus,
        NodeRole::Obj,
      ],
      MpRoleMode::Storage => vec![NodeRole::Sql, NodeRole::Kv, NodeRole::Consensus],
      MpRoleMode::Gateway => vec![NodeRole::Sql],
      MpRoleMode::Compact => vec![NodeRole::Compact],
    };
    let advertise_endpoint_li = (!self.endpoint_li.is_empty())
      .then(|| NodeEndpointSet::new(self.endpoint_li.clone()).map_err(err_str))
      .transpose()?;
    let compact_poll_ms = if self.role_mode == MpRoleMode::Compact {
      80
    } else {
      NodeRoleCfg::default().compact_poll_ms
    };
    Ok(DaemonCfg {
      engine: AnyDbConfig {
        shared: SharedEngineCfg {
          data_dir: self.data_dir.clone(),
          node_id: Some(self.node_id),
          worker_core_cnt: self.worker_core_cnt.max(1),
          usage_flush_interval_ms: 60_000,
          ..SharedEngineCfg::default()
        },
        ..AnyDbConfig::default()
      },
      engine_li: vec![EngineCfg {
        kind: EngineId::PG,
        enabled: self.role_mode != MpRoleMode::Compact,
        plain_listen: self.pg_listen,
        tls_listen: None,
      }],
      admin_listen: self.admin_listen,
      uds_dir: None,
      admin_uds: None,
      node_key: None,
      conf_dir: self.conf_dir.clone(),
      shutdown_grace_ms: 1_500,
      node: NodeRoleCfg {
        enabled_role_li: role_li,
        peer_listen: self.peer_listen_li.first().copied(),
        kv_peer_li: self.kv_peer_li.clone(),
        obj_peer_li: self.obj_peer_li.clone(),
        consensus_peer_li: self.consensus_peer_li.clone(),
        cluster_id: Some(1),
        shard_count: is_storage.then_some(8),
        dns_enabled: Some(false),
        mail_enabled: Some(false),
        compact_poll_ms,
        ..NodeRoleCfg::default()
      },
      dir_services: ConfDirServicesCfg {
        peer_listen_li: self.peer_listen_li.clone(),
        advertise_endpoint_li,
        ..ConfDirServicesCfg::default()
      },
    })
  }
}

// Tracks spawned child processes by admin endpoint so readiness polling fails fast on early exit.
type ChildSlot = Arc<Mutex<Option<Child>>>;
static CHILD_REGISTRY: OnceLock<Mutex<Vec<(SocketAddr, String, ChildSlot)>>> = OnceLock::new();

fn lock_unpoisoned<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
  m.lock().unwrap_or_else(PoisonError::into_inner)
}

fn check_child_alive(admin: SocketAddr) -> Result<(), String> {
  let Some(reg) = CHILD_REGISTRY.get() else {
    return Ok(());
  };
  let guard = lock_unpoisoned(reg);
  for (entry_admin, hint, slot_arc) in guard.iter().rev() {
    if *entry_admin != admin {
      continue;
    }
    let mut slot = lock_unpoisoned(slot_arc);
    if let Some(child) = slot.as_mut()
      && let Some(status) = child.try_wait().map_err(err_str)?
    {
      return Err(format!(
        "child pid={} ({hint}) exited early before {admin} became ready: {status} (check child stderr/logs)",
        child.id()
      ));
    }
    break;
  }
  Ok(())
}

pub(super) struct ChildGuard(ChildSlot);

impl ChildGuard {
  fn spawn_child(
    env_key: &str,
    env_val: impl AsRef<OsStr>,
    admin: Option<SocketAddr>,
    hint: String,
  ) -> Result<Self, String> {
    let exe = env::current_exe().map_err(err_str)?;
    let child = Command::new(exe)
      .args(["--exact", CHILD_TEST])
      .env(env_key, env_val)
      .stdin(Stdio::null())
      .spawn()
      .map_err(|err| format!("spawn g11 child ({hint}): {err}"))?;
    let slot = Arc::new(Mutex::new(Some(child)));
    if let Some(admin) = admin {
      let reg = CHILD_REGISTRY.get_or_init(|| Mutex::new(Vec::new()));
      lock_unpoisoned(reg).push((admin, hint, Arc::clone(&slot)));
    }
    Ok(Self(slot))
  }

  pub(super) fn spawn(spec: &MpNodeSpec) -> Result<Self, String> {
    let hint = format!(
      "node_id={} conf_dir={}",
      spec.node_id,
      spec.conf_dir.display()
    );
    Self::spawn_child(CHILD_ENV, spec.encode(), Some(spec.admin_listen), hint)
  }

  #[cfg(feature = "quic-mtls")]
  pub(super) fn spawn_from_conf_dir(conf_dir: &Path) -> Result<Self, String> {
    let admin = load_dir_cfg(conf_dir)
      .ok()
      .and_then(|cfg| cfg.node.admin_listen)
      .and_then(|raw| raw.parse::<SocketAddr>().ok());
    Self::spawn_child(
      CONF_DIR_CHILD_ENV,
      conf_dir,
      admin,
      format!("conf_dir={}", conf_dir.display()),
    )
  }

  pub(super) fn is_running(&mut self) -> Result<bool, String> {
    let mut slot = lock_unpoisoned(&self.0);
    let Some(child) = slot.as_mut() else {
      return Ok(false);
    };
    child
      .try_wait()
      .map(|status| status.is_none())
      .map_err(err_str)
  }

  pub(super) fn send_stop(&self) -> Result<(), String> {
    let pid = lock_unpoisoned(&self.0)
      .as_ref()
      .map(Child::id)
      .ok_or_else(|| String::from("child already stopped"))?;
    Runtime::new().map_err(err_str)?.block_on(Box::pin(async {
      let _ = current_driver().proc_kill(pid, ProcSignal::Terminate);
    }));
    Ok(())
  }

  pub(super) fn wait(&mut self, budget: Duration) -> Result<ExitStatus, String> {
    if let Some(reg) = CHILD_REGISTRY.get() {
      lock_unpoisoned(reg).retain(|(_, _, slot)| !Arc::ptr_eq(slot, &self.0));
    }
    let Some(mut child) = lock_unpoisoned(&self.0).take() else {
      return Err(String::from("child already stopped"));
    };
    let deadline = Instant::now() + budget;
    loop {
      if let Some(status) = child.try_wait().map_err(err_str)? {
        return Ok(status);
      }
      if Instant::now() >= deadline {
        let _ = child.kill();
        return child.wait().map_err(err_str);
      }
      thread::sleep(Duration::from_millis(50));
    }
  }

  pub(super) fn stop_and_wait(&mut self, budget: Duration) -> Result<ExitStatus, String> {
    self.send_stop()?;
    self.wait(budget)
  }
}

fn is_transient_pg_connect_err(err: &str) -> bool {
  const PATS: &[&str] = &[
    "28000",
    "timed out",
    "TimedOut",
    "WouldBlock",
    "connection refused",
    "ConnectionReset",
    "BrokenPipe",
  ];
  PATS.iter().any(|pat| err.contains(pat))
}

pub(super) fn connect_pg_retry(addr: SocketAddr, budget: Duration) -> Result<PgConn, String> {
  let deadline = Instant::now() + budget;
  loop {
    match PgConn::connect(addr, PG_USER, PG_PASSWORD, PG_DATABASE) {
      Ok(conn) => return Ok(conn),
      Err(err) if is_transient_pg_connect_err(&err) && Instant::now() < deadline => {
        thread::sleep(Duration::from_millis(150));
      }
      Err(err) => return Err(err),
    }
  }
}

fn begin_coordinated_drain(witness_seeds: &[(u32, SocketAddr)]) -> Result<(), String> {
  static DRAIN_BATCH_SEQ: AtomicU64 = AtomicU64::new(1);
  let seed_addrs: Vec<SocketAddr> = witness_seeds.iter().map(|&(_, addr)| addr).collect();
  let batch_id =
    u64::from(process::id()).wrapping_shl(16) ^ DRAIN_BATCH_SEQ.fetch_add(1, Ordering::Relaxed);
  let now_ms = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
    .unwrap_or(0);
  let deadline_ms = now_ms.saturating_add(30_000);
  Runtime::new().map_err(err_str)?.block_on(Box::pin(async {
    let (_, snap) = fetch_snapshot_from_seeds(&seed_addrs, 0)
      .await
      .map_err(err_str)?;
    let member_li = witness_seeds
      .iter()
      .map(|&(node_id, _)| WireDrainBatchMemberId {
        node_id: u64::from(node_id),
        incarnation: snap
          .member_li
          .iter()
          .find(|m| m.id.0 == u64::from(node_id))
          .map_or(1, |m| m.incarnation),
      })
      .collect();
    let stop = Shutdown::new();
    begin_cluster_drain_to_seeds(&seed_addrs, 0, batch_id, member_li, deadline_ms, &stop)
      .await
      .map_err(err_str)?;
    Ok(())
  }))
}

pub(super) fn stop_all_and_wait(
  children: Vec<ChildGuard>,
  witness_seeds: &[(u32, SocketAddr)],
  budget: Duration,
) -> Result<(), String> {
  if !witness_seeds.is_empty() {
    begin_coordinated_drain(witness_seeds)?;
  }
  // Signal every storage node before waiting so a 2/2 witness quorum stays alive
  // while each node completes its graceful shutdown usage flush.
  for child in &children {
    child.send_stop()?;
  }
  let deadline = Instant::now() + budget;
  for mut child in children {
    let remaining = deadline.saturating_duration_since(Instant::now());
    let status = child.wait(remaining)?;
    if !status.success() {
      return Err(format!(
        "child exited with non-zero status on stop: {status}"
      ));
    }
  }
  Ok(())
}

impl Drop for ChildGuard {
  fn drop(&mut self) {
    if let Some(reg) = CHILD_REGISTRY.get() {
      lock_unpoisoned(reg).retain(|(_, _, slot)| !Arc::ptr_eq(slot, &self.0));
    }
    if let Some(mut child) = lock_unpoisoned(&self.0).take() {
      let _ = child.kill();
      let _ = child.wait();
    }
  }
}

fn wait_endpoint_ready(
  admin: SocketAddr,
  pg: Option<SocketAddr>,
  budget: Duration,
) -> Result<(), String> {
  let deadline = Instant::now() + budget;
  loop {
    check_child_alive(admin)?;
    let last = match http_get(admin, "/healthz") {
      Ok(body) if body.contains("200") => match pg {
        Some(pg_addr) => match PgConn::connect(pg_addr, PG_USER, PG_PASSWORD, PG_DATABASE) {
          Ok(conn) => {
            let _ = conn.close();
            return Ok(());
          }
          Err(err) => format!("pg connect: {err}"),
        },
        None => return Ok(()),
      },
      Ok(body) => format!("healthz not 200: {body:?}"),
      Err(err) => err,
    };
    check_child_alive(admin)?;
    if Instant::now() >= deadline {
      return Err(match pg {
        Some(pg_addr) => {
          format!("node admin={admin} pg={pg_addr} not ready within {budget:?}: {last}")
        }
        None => format!("node admin={admin} not ready within {budget:?}: {last}"),
      });
    }
    thread::sleep(Duration::from_millis(100));
  }
}

pub(super) fn wait_ready(
  admin: SocketAddr,
  pg: SocketAddr,
  budget: Duration,
) -> Result<(), String> {
  wait_endpoint_ready(admin, Some(pg), budget)
}

pub(super) fn wait_admin_ready(admin: SocketAddr, budget: Duration) -> Result<(), String> {
  wait_endpoint_ready(admin, None, budget)
}

pub(super) fn write_multipath_conf_dir(
  conf_dir: &Path,
  data_dir: &Path,
  p_a: SocketAddr,
  p_b: SocketAddr,
) -> Result<(), String> {
  fs::DirBuilder::new()
    .recursive(true)
    .mode(0o700)
    .create(conf_dir)
    .map_err(err_str)?;
  let admin = free_tcp_addr(IpAddr::V4(Ipv4Addr::LOCALHOST))?;
  let node_nt = format!(
    "node_id: 1\ndata_dir: {}\nadmin_listen: {admin}\npeer_listen: {p_a}\n\
     peer_listen_li:\n  - {p_a}\n  - {p_b}\nadvertise_endpoint_li:\n  - addr: {p_a}\n\
     \x20   net_class: private\n    planes:\n      - control\n      - data\n      - bulk\n\
     \x20   nic_group: 0\n    weight: 200\n  - addr: {p_b}\n    net_class: private\n\
     \x20   planes:\n      - control\n      - data\n      - bulk\n    nic_group: 1\n    weight: 100\n\
     consensus:\n  cluster_id: 1\n  witness_li:\n    - 1@{}\n",
    data_dir.display(),
    peer_off(p_a, 2),
  );
  fs::write(conf_dir.join("node.nt"), node_nt).map_err(err_str)?;
  fs::write(conf_dir.join("obj.nt"), "enabled: true\n").map_err(err_str)?;
  Ok(())
}
