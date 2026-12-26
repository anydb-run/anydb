//! Per-core SMTP listener assembly, tenant-plane mail bridge, and domain verification helpers.

use core::{
  cell::{Cell, RefCell},
  convert::Infallible,
  time::Duration,
};
use std::{
  net::{IpAddr, Ipv6Addr, SocketAddr},
  rc::Rc,
};

use anydb_mail_core::DkimKeyring;
use anydb_mail_server::{MailCertStore, MailServerConfig};
use anydb_net::{CoreHook, CoreServer, NetListener, NetTcpStream, NetUdsStream, Shutdown};
use anydb_spi_kv::{CdcSource, KvStore};
use anydb_spi_net::{
  DehydratedOverlay, HandshakeOutcome, IdleSessionSpi, NetErr, NetResult, ProtocolServerSpi,
  RawConn as SpiRawConn, RunOutcome, SpiResumedConn, SpiRunOutcome,
};
use anydb_spi_obj::ObjStore;
use hio::{Either, JoinHandle, select, spawn_local};
use hio_conn::{CoreCfg, ListenerCfg};
use hio_smtp::{ServerRole, SmtpServer, SmtpServerCfg};
use hio_sync::AbortToken;
use ihash::{HashMap, HashMapExt};
use sd_reload::{DrainGate, DrainGuard};

use super::mail_bridge::{TenantMailBridge, build_mail_bridge};
use crate::error::{Error, Result};

/// Active SMTP session cap per core, independent of [`CoreCfg::MAX_HANDSHAKE_CNT`].
pub const MAX_ACTIVE_MAIL_SESSIONS: usize = 4096;

struct MailIdleSession;

impl IdleSessionSpi for MailIdleSession {
  fn idle_timeout_ms(&self) -> u64 {
    0
  }
  fn dehydrate_overlay(&mut self) -> Option<DehydratedOverlay> {
    None
  }
  fn rehydrate_overlay(&mut self, _: &[u8]) -> NetResult<()> {
    Ok(())
  }
}

struct MailSmtpHook {
  max_active_sessions: usize,
  gate: Option<DrainGate>,
  guard_map: RefCell<HashMap<u64, DrainGuard>>,
  active_cnt: Cell<usize>,
}

impl<H: ProtocolServerSpi> CoreHook<H> for MailSmtpHook {
  fn conn_accept(&self, id: u64) -> anydb_net::Result<()> {
    if self.active_cnt.get() >= self.max_active_sessions {
      return Err(anydb_net::Error::State("mail active session limit reached"));
    }
    if let Some(drain_gate) = &self.gate {
      let guard = drain_gate
        .enter()
        .ok_or_else(|| anydb_net::Error::State("mail listener draining"))?;
      self.guard_map.borrow_mut().insert(id, guard);
    }
    self.active_cnt.set(self.active_cnt.get() + 1);
    Ok(())
  }

  fn conn_started(&self, _id: u64, _conn: &mut H::Conn) {}

  async fn conn_closed(&self, id: u64) {
    let _ = self.guard_map.borrow_mut().remove(&id);
    self.active_cnt.set(self.active_cnt.get().saturating_sub(1));
  }
}

struct MailSmtpProtocol<B: KvStore + CdcSource + Clone, O: ObjStore> {
  port: u16,
  role: ServerRole,
  smtp: SmtpServer,
  bridge: Rc<TenantMailBridge<B, O>>,
}

impl<B: KvStore + CdcSource + Clone + 'static, O: ObjStore + 'static> ProtocolServerSpi
  for MailSmtpProtocol<B, O>
{
  type TcpStream = NetTcpStream;
  type UdsStream = NetUdsStream;
  type Conn = (NetTcpStream, SocketAddr);
  type Session = MailIdleSession;
  type UserTls = Infallible;

  async fn handshake(
    &self,
    raw: SpiRawConn<Self::TcpStream, Self::UdsStream>,
    _: AbortToken,
  ) -> NetResult<HandshakeOutcome<Self::Conn>> {
    match raw {
      SpiRawConn::Tcp(stream, peer) => Ok(HandshakeOutcome::Conn((stream, peer))),
      SpiRawConn::Uds(_) => Err(NetErr::Protocol(Box::from(
        "SMTP listener does not accept UDS",
      ))),
    }
  }

  async fn run_active(
    &self,
    (stream, peer): Self::Conn,
    abort: AbortToken,
    _: Duration,
  ) -> SpiRunOutcome<Self> {
    let tcp = stream.into_inner();
    let srv: &TenantMailBridge<B, O> = &self.bridge;
    let res = if matches!(self.role, ServerRole::Inbound25) {
      select(
        abort.aborted(),
        self.smtp.serve_inbound_conn(tcp, peer, srv, srv),
      )
      .await
    } else {
      select(
        abort.aborted(),
        self.smtp.serve_submit_conn(tcp, peer, srv, srv),
      )
      .await
    };
    if let Either::Right(Err(err)) = res {
      log::debug!("anydbd: smtp port {} session ended: {err}", self.port);
    }
    RunOutcome::Closed
  }

  async fn resume(&self, _: SpiResumedConn<Self>, _: AbortToken) -> NetResult<Self::Conn> {
    Err(NetErr::Protocol(Box::from(
      "SMTP sessions do not resume from idle pool",
    )))
  }
}

fn mail_bind_addr(port: u16) -> SocketAddr {
  // Bind dual-stack unspecified IPv6 so both IPv4 and IPv6 clients reach the SMTP listener.
  SocketAddr::new(IpAddr::V6(Ipv6Addr::UNSPECIFIED), port)
}

fn mail_role_for_port(port: u16) -> ServerRole {
  match port {
    465 => ServerRole::Submit465,
    587 => ServerRole::Submit587,
    _ => ServerRole::Inbound25,
  }
}

fn resolve_mail_cert_store(
  mail_cfg: &MailServerConfig,
  role: ServerRole,
  port: u16,
) -> Result<Option<MailCertStore>> {
  let cert = mail_cfg
    .tls_cert_path
    .as_deref()
    .map(str::trim)
    .filter(|s| !s.is_empty());
  let key = mail_cfg
    .tls_key_path
    .as_deref()
    .map(str::trim)
    .filter(|s| !s.is_empty());
  match (cert, key) {
    (Some(c), Some(k)) => {
      let store = MailCertStore::new(Some(c.to_owned()), Some(k.to_owned()));
      store
        .load_sync(None)
        .map_err(|err| Error::Invalid(format!("smtp port {port} tls load failed: {err}")))?;
      Ok(Some(store))
    }
    (Some(_), None) | (None, Some(_)) => Err(Error::Invalid(format!(
      "smtp port {port} requires both tls_cert_path and tls_key_path"
    ))),
    (None, None) if matches!(role, ServerRole::Submit465 | ServerRole::Submit587) => {
      Err(Error::Invalid(format!(
        "smtp submission port {port} requires configured tls_cert_path and tls_key_path"
      )))
    }
    (None, None) => Ok(None),
  }
}

struct MailPortSpawn<'a, B: KvStore + CdcSource + Clone, O: ObjStore> {
  bridge: Rc<TenantMailBridge<B, O>>,
  mail_cfg: &'a MailServerConfig,
  addr: SocketAddr,
  role: ServerRole,
  has_tls: bool,
  stop: &'a Shutdown,
  gate: Option<DrainGate>,
}

fn spawn_mail_port_with_gate<B: KvStore + CdcSource + Clone + 'static, O: ObjStore + 'static>(
  req: MailPortSpawn<'_, B, O>,
) -> Result<JoinHandle<Result<()>>> {
  let MailPortSpawn {
    bridge,
    mail_cfg,
    addr,
    role,
    has_tls,
    stop,
    gate,
  } = req;
  let port = addr.port();
  let core = hio::current_net_core();
  let pool = core.shared_pool();
  let listener = NetListener::bind_tcp(core, addr, ListenerCfg::default())
    .map_err(|err| Error::Invalid(format!("smtp bind port {port} failed: {err}")))?;
  let base_cfg = SmtpServerCfg::new(role, mail_cfg.hostname.clone());
  let smtp_cfg = SmtpServerCfg {
    max_msg_byte: mail_cfg.max_msg_byte,
    enable_starttls: has_tls && !matches!(role, ServerRole::Submit465),
    ..base_cfg
  };
  let proto = MailSmtpProtocol {
    port,
    role,
    smtp: SmtpServer::plaintext(smtp_cfg, pool),
    bridge,
  };
  let hook = MailSmtpHook {
    max_active_sessions: MAX_ACTIVE_MAIL_SESSIONS,
    gate,
    guard_map: RefCell::new(HashMap::new()),
    active_cnt: Cell::new(0),
  };
  let core_srv = CoreServer::build(listener, proto, hook, CoreCfg::default(), stop.clone())
    .map_err(|err| Error::Invalid(format!("smtp port {port} server init failed: {err}")))?;
  Ok(spawn_local(async move {
    core_srv
      .run()
      .await
      .map_err(|err| Error::Invalid(format!("smtp port {port} serve failed: {err}")))
  }))
}

/// Options for spawning one per-core SMTP listener for a single role and address.
#[derive(Clone)]
pub struct MailPortOpt<'a> {
  /// Mail server configuration.
  pub mail_cfg: &'a MailServerConfig,
  /// Bound socket address.
  pub addr: SocketAddr,
  /// SMTP listener role.
  pub role: ServerRole,
  /// Optional reload drain gate guarding listener admission.
  pub gate: Option<DrainGate>,
  /// Shared versioned DKIM master keyring.
  pub dkim_keyring: &'a DkimKeyring,
}

/// Binds and spawns one per-core SMTP listener using `opt`.
pub fn spawn_mail_listener_for_role<
  B: KvStore + CdcSource + Clone + 'static,
  O: ObjStore + Clone + 'static,
>(
  backend: B,
  obj: O,
  stop: &Shutdown,
  opt: MailPortOpt<'_>,
) -> Result<JoinHandle<Result<()>>> {
  let has_tls = resolve_mail_cert_store(opt.mail_cfg, opt.role, opt.addr.port())?.is_some();
  let bridge = build_mail_bridge(backend, obj, opt.mail_cfg, opt.dkim_keyring.clone())?;
  spawn_mail_port_with_gate(MailPortSpawn {
    bridge,
    mail_cfg: opt.mail_cfg,
    addr: opt.addr,
    role: opt.role,
    has_tls,
    stop,
    gate: opt.gate,
  })
}

/// Spawns per-core SMTP listeners with `SO_REUSEPORT` on configured ports.
pub fn spawn_mail_listeners<
  B: KvStore + CdcSource + Clone + 'static,
  O: ObjStore + Clone + 'static,
>(
  backend: B,
  obj: O,
  stop: &Shutdown,
  mail_cfg: MailServerConfig,
  dkim_keyring: DkimKeyring,
) -> Result<Vec<JoinHandle<Result<()>>>> {
  spawn_mail_listeners_with_gate(backend, obj, stop, mail_cfg, None, dkim_keyring)
}

/// Spawns per-core SMTP listeners gated by an optional [`DrainGate`].
pub fn spawn_mail_listeners_with_gate<
  B: KvStore + CdcSource + Clone + 'static,
  O: ObjStore + Clone + 'static,
>(
  backend: B,
  obj: O,
  stop: &Shutdown,
  mail_cfg: MailServerConfig,
  gate: Option<DrainGate>,
  dkim_keyring: DkimKeyring,
) -> Result<Vec<JoinHandle<Result<()>>>> {
  if gate.as_ref().is_some_and(DrainGate::is_draining) {
    return Ok(Vec::new());
  }
  let mut port_li = mail_cfg.port_li.clone();
  port_li.sort_unstable();
  port_li.dedup();
  let submit_port = port_li.iter().copied().find(|&p| {
    p != 0
      && matches!(
        mail_role_for_port(p),
        ServerRole::Submit465 | ServerRole::Submit587
      )
  });
  let has_tls = if let Some(port) = submit_port {
    resolve_mail_cert_store(&mail_cfg, mail_role_for_port(port), port)?.is_some()
  } else if let Some(&port) = port_li.iter().find(|&&p| p != 0) {
    resolve_mail_cert_store(&mail_cfg, mail_role_for_port(port), port)?.is_some()
  } else {
    false
  };
  let bridge = build_mail_bridge(backend, obj, &mail_cfg, dkim_keyring)?;
  let mut handle_li = Vec::with_capacity(port_li.len());
  for port in port_li {
    if port == 0 {
      continue;
    }
    let role = mail_role_for_port(port);
    handle_li.push(spawn_mail_port_with_gate(MailPortSpawn {
      bridge: Rc::clone(&bridge),
      mail_cfg: &mail_cfg,
      addr: mail_bind_addr(port),
      role,
      has_tls,
      stop,
      gate: gate.clone(),
    })?);
  }
  Ok(handle_li)
}
