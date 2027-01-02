//! Shared harness, gateway builder, and wire helpers for ML10 inbound 25,
//! SMTPS 465 implicit TLS, and PTR IPv4 fallback E2E verification.

use core::{
  fmt::Display,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  pin::pin,
  result::Result as CoreResult,
  time::Duration,
};
use std::{
  fs,
  io::{BufRead, BufReader, Write},
  net::TcpStream as StdTcpStream,
  path::{Path, PathBuf},
  rc::Rc,
  slice::from_ref,
  sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
    mpsc,
  },
  thread::{self, JoinHandle},
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_net::Shutdown;
use anydb_runtime_meta::{AnyDbConfig, SharedEngineCfg};
use anydb_spi_kv::KvStore;
use anydb_spi_obj::ObjStore;
use anydb_spi_type::{EngineId, EngineMask, TenantId, cname_slug};
use anydb_srv::{
  DaemonCfg,
  config::{ConfDirServicesCfg, EngineCfg},
  role::{CompiledRoleMask, NodeRole, NodeRoleCfg, validate_node_roles},
  server::{
    node_kv::{NodeKvBootOpts, boot_node_kv_with_mesh},
    node_obj::boot_node_obj,
  },
  service::{
    CreateAccountReq, DirectTarget, DkimSignMaterial, DnsPlane, HostIpRecord, MailPlane,
    MailPortOpt, MailSourcePicker, OUTBOX_PENDING, PreloadedServices, RecordReq, ServerRole,
    SmtpClient, SmtpClientCfg, SmtpOutboundSpi, dkim_material_for, encode_name_wire,
    helo_for_source, spawn_mail_listener_for_role,
  },
};
use anydb_tenant::TenantPlane;
use hio::{
  Either, Runtime,
  buf::{AsyncReadRent, WriteRentExt},
  cert::{
    SharedCfg,
    client::{client_config_builder, load_pem_root_store},
  },
  current_net_core, select, spawn_local,
  tcp::TcpStream as HioTcpStream,
  time::sleep,
  tls::TlsStream,
};

use super::{
  DirGuard, NodeChild, PG_DATABASE, PG_PASSWORD, PG_USER, child, free_peer_block, free_tcp_addr,
  reserve_tcp_udp_port, short_uds_dir, submit_wire, unique_dir, wait_health_200, wait_pg_scalar,
  wait_socket, wire,
};

const DKIM_MASTER_HEX: &str = "1111111111111111111111111111111111111111111111111111111111111111";

pub(super) fn err_str(err: impl Display) -> String {
  err.to_string()
}

pub(super) fn now_epoch_ms() -> u64 {
  SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(1_700_000_000_000, |dur| {
      u64::try_from(dur.as_millis()).unwrap_or(u64::MAX)
    })
}

fn peer_offset(base: SocketAddr, offset: u16) -> SocketAddr {
  SocketAddr::new(base.ip(), base.port().saturating_add(offset))
}

fn read_smtp_reply_blocking(reader: &mut BufReader<StdTcpStream>) -> Result<String, String> {
  let mut out = String::new();
  loop {
    let mut line = String::new();
    let n = reader.read_line(&mut line).map_err(err_str)?;
    if n == 0 {
      return Err(String::from("smtp connection closed mid reply"));
    }
    out.push_str(&line);
    if line.len() < 4 || line.as_bytes()[3] != b'-' {
      return Ok(out);
    }
  }
}

fn smtp_cmd_blocking(
  reader: &mut BufReader<StdTcpStream>,
  writer: &mut StdTcpStream,
  cmd: &str,
) -> Result<String, String> {
  writer.write_all(cmd.as_bytes()).map_err(err_str)?;
  writer.write_all(b"\r\n").map_err(err_str)?;
  writer.flush().map_err(err_str)?;
  read_smtp_reply_blocking(reader)
}

pub(super) fn smtp_deliver_raw(
  port: u16,
  helo: &str,
  sender: &str,
  rcpt: &str,
  raw_eml: &str,
) -> Result<String, String> {
  let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port);
  let mut writer = StdTcpStream::connect_timeout(&addr, Duration::from_secs(5)).map_err(err_str)?;
  writer
    .set_read_timeout(Some(Duration::from_secs(20)))
    .map_err(err_str)?;
  writer
    .set_write_timeout(Some(Duration::from_secs(20)))
    .map_err(err_str)?;
  let mut reader = BufReader::new(writer.try_clone().map_err(err_str)?);

  let greeting = read_smtp_reply_blocking(&mut reader)?;
  if !greeting.starts_with("220") {
    return Err(format!("unexpected greeting: {greeting}"));
  }
  let ehlo_reply = smtp_cmd_blocking(&mut reader, &mut writer, &format!("EHLO {helo}"))?;
  if !ehlo_reply.starts_with("250") {
    return Err(format!("EHLO rejected: {ehlo_reply}"));
  }
  let mail_reply = smtp_cmd_blocking(&mut reader, &mut writer, &format!("MAIL FROM:<{sender}>"))?;
  if !mail_reply.starts_with("250") {
    return Err(format!("MAIL FROM rejected: {mail_reply}"));
  }
  let rcpt_reply = smtp_cmd_blocking(&mut reader, &mut writer, &format!("RCPT TO:<{rcpt}>"))?;
  if !rcpt_reply.starts_with("250") {
    return Err(format!("RCPT TO rejected: {rcpt_reply}"));
  }
  let data_reply = smtp_cmd_blocking(&mut reader, &mut writer, "DATA")?;
  if !data_reply.starts_with("354") {
    return Err(format!("DATA rejected: {data_reply}"));
  }

  writer.write_all(raw_eml.as_bytes()).map_err(err_str)?;
  if !raw_eml.ends_with("\r\n") {
    writer.write_all(b"\r\n").map_err(err_str)?;
  }
  writer.write_all(b".\r\n").map_err(err_str)?;
  writer.flush().map_err(err_str)?;
  let final_reply = read_smtp_reply_blocking(&mut reader)?;
  let _ = smtp_cmd_blocking(&mut reader, &mut writer, "QUIT");
  Ok(final_reply)
}

pub(super) fn write_gateway_mail_conf(conf_dir: &Path, mail_port: u16) -> Result<(), String> {
  fs::create_dir_all(conf_dir.join("mail")).map_err(err_str)?;
  let cert_path = conf_dir.join("mail.crt");
  let key_path = conf_dir.join("mail.key");
  fs::write(&cert_path, child::FIXTURE_TLS_CERT_PEM).map_err(err_str)?;
  fs::write(&key_path, child::FIXTURE_TLS_KEY_PEM).map_err(err_str)?;
  fs::write(
    conf_dir.join("mail.nt"),
    format!(
      "hostname: mx-gw.ml10.example\nports:\n  - {mail_port}\ntls_cert_path: {}\n\
       tls_key_path: {}\nbucket_resource_id: 7\nmax_msg_byte: 1048576\n",
      cert_path.display(),
      key_path.display()
    ),
  )
  .map_err(err_str)?;
  fs::write(conf_dir.join("mail").join("ip.nt"), "prefer_v6: true\n").map_err(err_str)?;
  fs::write(conf_dir.join("dkim.nt"), format!("v1: {DKIM_MASTER_HEX}\n")).map_err(err_str)?;
  Ok(())
}

pub(super) fn gateway_daemon_cfg(node_id: u32, conf_dir: PathBuf, peer1: SocketAddr) -> DaemonCfg {
  DaemonCfg {
    engine: AnyDbConfig {
      shared: SharedEngineCfg {
        data_dir: None,
        node_id: Some(node_id),
        worker_core_cnt: 1,
        usage_flush_interval_ms: 60_000,
        ..SharedEngineCfg::default()
      },
      ..AnyDbConfig::default()
    },
    engine_li: vec![EngineCfg {
      kind: EngineId::PG,
      enabled: false,
      plain_listen: SocketAddr::from(([127, 0, 0, 1], 0)),
      tls_listen: None,
    }],
    admin_listen: SocketAddr::from(([127, 0, 0, 1], 0)),
    uds_dir: None,
    admin_uds: None,
    node_key: None,
    conf_dir,
    shutdown_grace_ms: 5_000,
    node: NodeRoleCfg {
      enabled_role_li: vec![NodeRole::Mail],
      peer_listen: None,
      dns_enabled: Some(false),
      mail_enabled: Some(true),
      kv_peer_li: vec![peer1],
      obj_peer_li: vec![peer_offset(peer1, 1)],
      consensus_peer_li: vec![(1, peer_offset(peer1, 2))],
      cluster_id: Some(1),
      ..NodeRoleCfg::default()
    },
    dir_services: ConfDirServicesCfg::default(),
  }
}

struct GatewayOutbound<B: KvStore + Clone, O: ObjStore> {
  plane: Rc<MailPlane<B, O>>,
  picker: MailSourcePicker<B, O>,
  fallback_host: String,
}

impl<B: KvStore + Clone + 'static, O: ObjStore + 'static> SmtpOutboundSpi
  for GatewayOutbound<B, O>
{
  type Picker = MailSourcePicker<B, O>;
  type Err = String;

  fn picker(&self) -> &Self::Picker {
    &self.picker
  }

  async fn helo_host(&self, src_ip: IpAddr, sender_domain: &str) -> CoreResult<String, Self::Err> {
    Ok(helo_for_source(src_ip, sender_domain, &self.fallback_host))
  }

  async fn dkim_key(&self, sender_domain: &str) -> CoreResult<Vec<DkimSignMaterial>, Self::Err> {
    dkim_material_for(&self.plane, sender_domain)
      .await
      .map_err(err_str)
  }
}

fn build_mx_rdata(pref: u16, exchange: &str) -> Result<Vec<u8>, String> {
  let name = encode_name_wire(exchange).map_err(err_str)?;
  let mut out = Vec::with_capacity(2 + name.len());
  out.extend_from_slice(&pref.to_be_bytes());
  out.extend_from_slice(&name);
  Ok(out)
}

pub(super) async fn ensure_default_pool<B: KvStore + Clone, O: ObjStore>(
  mail_plane: &MailPlane<B, O>,
  now_ms: u64,
) -> Result<u64, String> {
  if let Some(pool) = mail_plane
    .ip_pool_by_name(TenantId::ROOT, "default")
    .await
    .map_err(err_str)?
  {
    return Ok(pool.pool_id);
  }
  let pool = mail_plane
    .create_ip_pool(TenantId::ROOT, "default", true, true, now_ms)
    .await
    .map_err(err_str)?;
  Ok(pool.pool_id)
}

pub(super) struct OnboardDomainOpts<'a> {
  pub(super) tenant_name: Option<&'a str>,
  pub(super) domain_name: &'a str,
  pub(super) local_part: &'a str,
  pub(super) password: &'a str,
  pub(super) root_base: &'a str,
  pub(super) with_dkim_dns: bool,
}

pub(super) async fn onboard_domain_and_account<B: KvStore + Clone, O: ObjStore>(
  kv: B,
  mail_plane: &MailPlane<B, O>,
  opts: OnboardDomainOpts<'_>,
) -> Result<(TenantId, u64), String> {
  let OnboardDomainOpts {
    tenant_name,
    domain_name,
    local_part,
    password,
    root_base,
    with_dkim_dns,
  } = opts;
  let now_ms = now_epoch_ms();
  let tenant_plane = TenantPlane::new(kv.clone()).map_err(err_str)?;
  // reason: root bootstrap result unused; only side effects are needed before tenant creation
  let _ = Box::pin(tenant_plane.bootstrap_root(EngineMask::ALL))
    .await
    .map_err(err_str)?;
  let tid = if let Some(name) = tenant_name {
    let meta = Box::pin(tenant_plane.create_tenant(TenantId::ROOT, TenantId::ROOT, name, None))
      .await
      .map_err(err_str)?;
    TenantId::new(meta.tenant_id).ok_or_else(|| String::from("non-zero tenant_id"))?
  } else {
    TenantId::ROOT
  };
  let pool_id = Box::pin(ensure_default_pool(mail_plane, now_ms)).await?;

  let (domain, _) = Box::pin(mail_plane.create_domain(tid, domain_name, 1, pool_id, now_ms))
    .await
    .map_err(err_str)?;
  Box::pin(mail_plane.verify_domain(tid, domain.domain_id, now_ms))
    .await
    .map_err(err_str)?;

  if with_dkim_dns {
    let _dkim = mail_plane
      .dkim_rotate_immediate(tid, domain.domain_id, now_ms)
      .await
      .map_err(err_str)?;
    let dns_plane = DnsPlane::new(kv).map_err(err_str)?;
    if dns_plane
      .zone_by_name(TenantId::ROOT, root_base)
      .await
      .map_err(err_str)?
      .is_none()
    {
      let _ = dns_plane
        .create_zone(TenantId::ROOT, root_base, false, now_ms)
        .await
        .map_err(err_str)?;
    }
    let zone = dns_plane
      .create_zone(tid, &domain.domain_norm, false, now_ms)
      .await
      .map_err(err_str)?;
    let slug = cname_slug(domain.domain_id);
    let base_norm = root_base.trim().trim_end_matches('.');
    let dom_norm = &domain.domain_norm;
    let records = [
      (
        format!("_anydb-verify.{dom_norm}"),
        16_u16,
        wire::txt_rdata_wire(&format!(
          "anydb-v1={}",
          wire::encode_pg_hex(&domain.verify_token)
        ))?,
      ),
      (
        format!("s1._domainkey.{dom_norm}"),
        5_u16,
        encode_name_wire(&format!("s1.{slug}.dkim.{base_norm}")).map_err(err_str)?,
      ),
      (
        format!("_spf.{dom_norm}"),
        16_u16,
        wire::txt_rdata_wire(&format!("v=spf1 include:_spf.{base_norm} -all"))?,
      ),
      (
        format!("_dmarc.{dom_norm}"),
        16_u16,
        wire::txt_rdata_wire("v=DMARC1; p=none")?,
      ),
      (
        dom_norm.clone(),
        15_u16,
        build_mx_rdata(10, &format!("mx.{base_norm}"))?,
      ),
    ];
    for (owner, rtype, rdata) in records {
      let _ = dns_plane
        .put_record(&RecordReq {
          tenant_id: tid,
          zone_id: zone.zone_id,
          owner_name: &owner,
          rtype,
          ttl: 300,
          rdata_wire: &rdata,
          now_ms,
        })
        .await
        .map_err(err_str)?;
    }
  }

  let _acct = Box::pin(mail_plane.create_account(&CreateAccountReq {
    tenant_id: tid,
    domain_id: domain.domain_id,
    local_part,
    password: password.as_bytes(),
    principal_id: None,
    storage_quota_byte: 0,
    now_ms,
  }))
  .await
  .map_err(err_str)?;

  Ok((tid, domain.domain_id))
}

pub(super) struct ImplicitTlsSmtpClient {
  tls: TlsStream<HioTcpStream>,
  buf: Vec<u8>,
  pos: usize,
}

impl ImplicitTlsSmtpClient {
  pub(super) async fn connect(addr: SocketAddr, sni: &str) -> Result<Self, String> {
    let connector = submit_wire::build_verified_connector()?;
    let tcp = HioTcpStream::connect(current_net_core(), addr)
      .await
      .map_err(err_str)?;
    let tls = connector.connect(sni, tcp).await.map_err(err_str)?;
    Ok(Self {
      tls,
      buf: Vec::new(),
      pos: 0,
    })
  }

  async fn read_line(&mut self) -> Result<String, String> {
    loop {
      if let Some(rel) = self.buf[self.pos..].iter().position(|&b| b == b'\n') {
        let end = self.pos + rel + 1;
        let line = String::from_utf8_lossy(&self.buf[self.pos..end]).into_owned();
        self.pos = end;
        if self.pos == self.buf.len() {
          self.buf.clear();
          self.pos = 0;
        }
        return Ok(line);
      }
      if self.pos > 0 {
        self.buf.drain(..self.pos);
        self.pos = 0;
      }
      let (res, chunk) = self.tls.read(vec![0_u8; 4096]).await;
      let n = res.map_err(err_str)?;
      if n == 0 {
        return Err(String::from("implicit TLS SMTP connection closed early"));
      }
      self.buf.extend_from_slice(&chunk[..n]);
    }
  }

  pub(super) async fn read_reply(&mut self) -> Result<(u16, String), String> {
    let mut full = String::new();
    loop {
      let line = self.read_line().await?;
      let done = line.len() >= 4 && line.as_bytes()[3] != b'-';
      full.push_str(&line);
      if done {
        let code = full
          .get(..3)
          .and_then(|s| s.parse::<u16>().ok())
          .ok_or_else(|| format!("malformed SMTP reply `{full}`"))?;
        return Ok((code, full));
      }
    }
  }

  async fn write_raw(&mut self, bytes: &[u8]) -> Result<(), String> {
    let (res, _) = self.tls.write_all(bytes.to_vec()).await;
    res.map_err(err_str)
  }

  pub(super) async fn cmd(&mut self, raw: &[u8]) -> Result<(u16, String), String> {
    self.write_raw(raw).await?;
    self.read_reply().await
  }
}

pub(super) struct StorageNodeHarness {
  _dir: DirGuard,
  _uds_dir: DirGuard,
  pub(super) child: NodeChild,
  pub(super) pg_addr: SocketAddr,
  pub(super) peer_addr: SocketAddr,
  pub(super) dns_port: u16,
  pub(super) root_base: String,
}

pub(super) fn spawn_storage_node(
  tag: &str,
  mail_ports: Vec<u16>,
  write_mail_ip: bool,
) -> StorageNodeHarness {
  let base_dir = unique_dir(tag);
  let (uds_dir, uds_guard) = short_uds_dir();
  let conf_dir = base_dir.join("conf");
  let data_dir = base_dir.join("data");
  let admin_listen = free_tcp_addr();
  let admin_uds = uds_dir.join("a1.sock");
  let peer_addr = free_peer_block();
  let pg_addr = free_tcp_addr();
  let dns_port = reserve_tcp_udp_port();

  let seed = child::ConfSeed {
    node_id: 1,
    data_dir: data_dir.clone(),
    admin_listen,
    admin_uds: admin_uds.clone(),
    peer_listen: peer_addr,
    pg_plain_listen: Some(pg_addr),
    dns_port: Some(dns_port),
    mail_port_li: mail_ports,
  };
  child::write_conf_dir_with_mail_ip(&conf_dir, &seed, write_mail_ip).expect("write storage conf");

  let spec = child::NodeChildSpec {
    node_id: 1,
    data_dir,
    conf_dir,
    admin_listen,
    admin_uds: Some(admin_uds.clone()),
    peer_listen: peer_addr,
    pg_listen: Some(pg_addr),
    role_mode: child::ROLE_MODE_AUTO,
    adopt_fd3: false,
  };
  let child = NodeChild::spawn(&spec, None);
  wait_socket(&admin_uds, Duration::from_secs(60));
  let init_resp = wire::send_uds_init(&admin_uds, PG_USER, PG_PASSWORD, EngineMask::ALL.raw())
    .expect("admin uds init");
  assert!(init_resp.ok, "admin uds init failed: {init_resp:?}");

  let health = wait_health_200(admin_listen, Duration::from_secs(60));
  assert!(health.contains("ok"), "unexpected healthz: {health}");

  let root_base = wait_pg_scalar(
    pg_addr,
    PG_USER,
    PG_PASSWORD,
    PG_DATABASE,
    "SELECT base_domain_norm FROM anydb.mail_cname_base WHERE base_id = 1",
    Duration::from_secs(60),
  )
  .expect("root mail_cname_base");
  StorageNodeHarness {
    _dir: DirGuard(base_dir),
    _uds_dir: uds_guard,
    child,
    pg_addr,
    peer_addr,
    dns_port,
    root_base,
  }
}

pub(super) struct Submit465GatewayHandle {
  stop: Arc<AtomicBool>,
  join: JoinHandle<Result<(), String>>,
}

impl Submit465GatewayHandle {
  pub(super) fn stop_and_join(self) -> Result<(), String> {
    self.stop.store(true, Ordering::Release);
    match self.join.join() {
      Ok(res) => res,
      Err(_) => Err(String::from("submit 465 gateway thread panicked")),
    }
  }
}

pub(super) struct Submit465GatewayCfg {
  pub(super) conf_dir: PathBuf,
  pub(super) peer1: SocketAddr,
  pub(super) submit_addr: SocketAddr,
  pub(super) dns_addr: SocketAddr,
  pub(super) sink_addr: SocketAddr,
  pub(super) sink_rcpt: String,
  pub(super) root_base: String,
  pub(super) domain_name: String,
  pub(super) local_part: String,
  pub(super) password: String,
}

pub(super) fn spawn_submit_465_gateway(
  cfg: Submit465GatewayCfg,
) -> Result<(Submit465GatewayHandle, TenantId, u64), String> {
  let Submit465GatewayCfg {
    conf_dir,
    peer1,
    submit_addr,
    dns_addr,
    sink_addr,
    sink_rcpt,
    root_base,
    domain_name,
    local_part,
    password,
  } = cfg;
  let preloaded = PreloadedServices::load(&conf_dir, false, true).map_err(err_str)?;
  let mail_cfg = preloaded
    .mail
    .ok_or_else(|| String::from("submit 465 gateway requires mail.nt"))?;
  let keyring = preloaded
    .dkim_keyring
    .ok_or_else(|| String::from("submit 465 gateway requires dkim.nt"))?;
  let cfg = gateway_daemon_cfg(2, conf_dir, peer1);
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[]).map_err(err_str)?;
  let stop = Arc::new(AtomicBool::new(false));
  let stop_flag = Arc::clone(&stop);
  let (ready_tx, ready_rx) = mpsc::channel::<Result<(TenantId, u64), String>>();

  let join = thread::Builder::new()
    .name(String::from("ml10_submit465_gw"))
    .stack_size(16 * 1024 * 1024)
    .spawn(move || -> Result<(), String> {
      let gw_stop = Shutdown::new();
      Runtime::new().map_err(err_str)?.block_on(Box::pin(async {
        let (obj_opt, mut obj_listeners) = boot_node_obj(&cfg, roles, 0, &gw_stop)
          .await
          .map_err(err_str)?;
        let (kv_opt, mut kv_listeners) = boot_node_kv_with_mesh(
          &cfg,
          roles,
          NodeKvBootOpts {
            node_id: 2,
            core_idx: 0,
            obj: obj_opt.clone(),
            mesh: None,
          },
          &gw_stop,
        )
        .await
        .map_err(err_str)?;
        let obj = obj_opt.ok_or_else(|| String::from("missing gateway obj backend"))?;
        let kv = kv_opt.ok_or_else(|| String::from("missing gateway kv backend"))?;

        let mail_plane = Rc::new(
          MailPlane::new(kv.clone(), obj.clone())
            .map_err(err_str)?
            .with_dkim_keyring(keyring.clone()),
        );
        let host_rec = HostIpRecord {
          host_id: 2,
          tenant_id: TenantId::ROOT.get(),
          host_name: mail_cfg.hostname.clone(),
          role_mask: 1,
          ipv4_raw: HostIpRecord::encode_ipv4_li(&[[127, 0, 0, 1]]),
          v6_prefix: None,
          v6_ptr_delegated: false,
          weight: 100,
          warmup_started_ms: None,
          reported_ms: now_epoch_ms(),
        };
        mail_plane
          .report_host_ip(TenantId::ROOT, &host_rec)
          .await
          .map_err(err_str)?;

        let (tid, domain_id) = onboard_domain_and_account(
          kv.clone(),
          &mail_plane,
          OnboardDomainOpts {
            tenant_name: None,
            domain_name: &domain_name,
            local_part: &local_part,
            password: &password,
            root_base: &root_base,
            with_dkim_dns: true,
          },
        )
        .await?;

        let listener = spawn_mail_listener_for_role(
          kv,
          obj,
          &gw_stop,
          MailPortOpt {
            mail_cfg: &mail_cfg,
            addr: submit_addr,
            role: ServerRole::Submit465,
            gate: None,
            dkim_keyring: &keyring,
          },
        )
        .map_err(err_str)?;

        let ca_path =
          PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../cli/tests/data/tls_ca_cert.pem");
        let roots = load_pem_root_store(&ca_path).map_err(err_str)?;
        let tls_client_cfg = client_config_builder()
          .map_err(err_str)?
          .with_root_certificates(roots)
          .with_no_client_auth();
        let outbound = GatewayOutbound {
          plane: Rc::clone(&mail_plane),
          picker: MailSourcePicker::new(Rc::clone(&mail_plane)),
          fallback_host: mail_cfg.hostname.clone(),
        };
        let smtp_client = SmtpClient::new(
          current_net_core(),
          SmtpClientCfg::new(dns_addr),
          outbound,
          SharedCfg::new(tls_client_cfg),
        );

        let relay_plane = Rc::clone(&mail_plane);
        let relay_stop = gw_stop.clone();
        let relay_domain = domain_name.clone();
        let relay_task = spawn_local(async move {
          let gw_stop = relay_stop;
          let mut delivered = false;
          while !gw_stop.hit() {
            if stop_flag.load(Ordering::Acquire) {
              gw_stop.trigger();
              break;
            }
            if !delivered {
              let rows = relay_plane.list_outbox(tid).await.map_err(err_str)?;
              if let Some(entry) = rows.into_iter().find(|r| r.state == OUTBOX_PENDING) {
                let raw_eml = relay_plane
                  .read_outbox_raw(tid, entry.outbox_id)
                  .await
                  .map_err(err_str)?;
                let _ = smtp_client
                  .send_direct(
                    DirectTarget::new(sink_addr, "sink.ml10.example"),
                    &entry.envelope_from,
                    &relay_domain,
                    from_ref(&sink_rcpt),
                    &raw_eml,
                  )
                  .await
                  .map_err(err_str)?;
                delivered = true;
              }
            }
            let mut wait_stop = pin!(gw_stop.wait());
            let mut tick = pin!(sleep(Duration::from_millis(40)));
            if matches!(select(&mut wait_stop, &mut tick).await, Either::Left(())) {
              break;
            }
          }
          Ok::<(), String>(())
        });

        let _ = ready_tx.send(Ok((tid, domain_id)));
        gw_stop.wait().await;
        let _ = listener.await;
        let _ = relay_task.await;
        for handle in kv_listeners.drain(..) {
          let _ = handle.await;
        }
        for handle in obj_listeners.drain(..) {
          let _ = handle.await;
        }
        Ok::<(), String>(())
      }))
    })
    .map_err(err_str)?;

  let (tid, domain_id) = ready_rx
    .recv_timeout(Duration::from_secs(20))
    .map_err(err_str)??;
  Ok((Submit465GatewayHandle { stop, join }, tid, domain_id))
}
