//! Per-core SMTP listener assembly, tenant-plane mail bridge, and domain verification helpers.

use core::{
  cell::{Cell, RefCell},
  fmt::Display,
  future::Future,
  result::Result as CoreResult,
  time::Duration,
};
use std::{
  net::{IpAddr, Ipv6Addr, SocketAddr},
  rc::Rc,
};

use anydb_mail_core::MailPlane;
use anydb_mail_server::{MailCertStore, MailServer, MailServerConfig};
use anydb_net::{CoreHook, CoreServer, NetListener, NetTcpStream, NetUdsStream, Shutdown};
use anydb_spi_kv::{CdcSource, KvErr, KvStore};
use anydb_spi_net::{
  DehydratedOverlay, HandshakeOutcome, IdleSessionSpi, NetErr, NetResult, ProtocolServerSpi,
  RawConn as SpiRawConn, RunOutcome, SpiResumedConn, SpiRunOutcome,
};
use anydb_spi_obj::ObjStore;
use anydb_spi_proto::{EventEmitSpi, EventStageReq, EventTxnSink, ProtoResult};
use anydb_spi_tenant::TriggerCtx;
use anydb_spi_type::{EngineId, TenantId};
use anydb_tenant::TenantPlane;
use hio::{Either, JoinHandle, select, spawn_local};
use hio_conn::{CoreCfg, ListenerCfg};
use hio_smtp::{
  DeliverReply, EnvelopeVerdict, InboundMeta, RouteDecision, ServerRole, SmtpAuthSpi,
  SmtpDeliverSpi, SmtpRouteSpi, SmtpServer, SmtpServerCfg, SubmitMeta,
};
use hio_sync::AbortToken;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};
use sd_reload::{DrainGate, DrainGuard};

use crate::error::{Error, Result};

/// Active SMTP session cap per core, independent of [`CoreCfg::MAX_HANDSHAKE_CNT`].
pub const MAX_ACTIVE_MAIL_SESSIONS: usize = 4096;

fn map_mail_kv_err(err: impl Display) -> anydb_mail_server::Error {
  anydb_mail_server::Error::Kv(KvErr::Internal(err.to_string().into()))
}

type BridgeMailServer<B, O> = MailServer<B, O, TenantPlaneEmitter<B>>;

/// Internal seam allowing inbound multi-recipient tenant preparation to be unit-tested without mocks in `src/`.
#[doc(hidden)]
pub trait InboundTenantPrep {
  /// Ensures metadata, trigger rules, and gate cache are warm for `tenant_id`.
  fn prepare_tenant_id(
    &self,
    tenant_id: TenantId,
  ) -> impl Future<Output = CoreResult<(), anydb_mail_server::Error>>;
}

impl<B: KvStore + CdcSource + Clone> InboundTenantPrep for TenantPlane<B> {
  async fn prepare_tenant_id(
    &self,
    tenant_id: TenantId,
  ) -> CoreResult<(), anydb_mail_server::Error> {
    self
      .prepare_tenant(tenant_id)
      .await
      .map_err(map_mail_kv_err)
  }
}

/// Prepares each distinct [`TenantId`] across inbound recipients at most once.
#[doc(hidden)]
pub async fn prepare_inbound_tenants<P: InboundTenantPrep>(
  prep: &P,
  tenant_ids: impl IntoIterator<Item = TenantId>,
) -> CoreResult<(), anydb_mail_server::Error> {
  let mut seen = HashSet::new();
  for tid in tenant_ids {
    if seen.insert(tid) {
      prep.prepare_tenant_id(tid).await?;
    }
  }
  Ok(())
}

struct TenantPlaneEmitter<B: KvStore + CdcSource + Clone>(Rc<TenantPlane<B>>);

impl<B: KvStore + CdcSource + Clone> EventEmitSpi for TenantPlaneEmitter<B> {
  fn has_rules(&self, tenant_id: TenantId, engine_id: EngineId, is_sys: bool) -> bool {
    self.0.has_rules(tenant_id, engine_id, is_sys)
  }

  fn stage_in_txn<S: EventTxnSink>(
    &self,
    sink: &mut S,
    ctx: &TriggerCtx,
    req: &EventStageReq<'_>,
  ) -> ProtoResult<usize> {
    self.0.stage_in_txn(sink, ctx, req)
  }
}

struct TenantMailBridge<B: KvStore + CdcSource + Clone, O: ObjStore> {
  mail: BridgeMailServer<B, O>,
  tenant: Rc<TenantPlane<B>>,
}

impl<B: KvStore + CdcSource + Clone, O: ObjStore> SmtpAuthSpi for TenantMailBridge<B, O> {
  type Principal = <BridgeMailServer<B, O> as SmtpAuthSpi>::Principal;
  type Err = anydb_mail_server::Error;

  async fn verify(
    &self,
    host: &str,
    user: &str,
    pass: &[u8],
  ) -> CoreResult<Option<Self::Principal>, Self::Err> {
    self.mail.verify(host, user, pass).await
  }
}

impl<B: KvStore + CdcSource + Clone, O: ObjStore> SmtpRouteSpi for TenantMailBridge<B, O> {
  type RouteCtx = <BridgeMailServer<B, O> as SmtpRouteSpi>::RouteCtx;
  type Err = anydb_mail_server::Error;

  async fn check_mail_from(
    &self,
    peer: SocketAddr,
    ehlo: &str,
    sender: &str,
  ) -> CoreResult<EnvelopeVerdict, Self::Err> {
    self.mail.check_mail_from(peer, ehlo, sender).await
  }

  async fn check_rcpt_to(
    &self,
    peer: SocketAddr,
    ehlo: &str,
    sender: &str,
    rcpt: &str,
  ) -> CoreResult<RouteDecision<Self::RouteCtx>, Self::Err> {
    self.mail.check_rcpt_to(peer, ehlo, sender, rcpt).await
  }
}

impl<B: KvStore + CdcSource + Clone, O: ObjStore> SmtpDeliverSpi for TenantMailBridge<B, O> {
  type Tx = <BridgeMailServer<B, O> as SmtpDeliverSpi>::Tx;
  type Err = anydb_mail_server::Error;
  type RouteCtx = <BridgeMailServer<B, O> as SmtpDeliverSpi>::RouteCtx;
  type Principal = <BridgeMailServer<B, O> as SmtpDeliverSpi>::Principal;

  async fn begin_inbound(
    &self,
    meta: &InboundMeta<Self::RouteCtx>,
  ) -> CoreResult<Self::Tx, Self::Err> {
    self.tenant.sync_gate_cdc().await.map_err(map_mail_kv_err)?;
    prepare_inbound_tenants(
      &*self.tenant,
      meta.rcpt_li.iter().map(|(_, ctx)| ctx.tenant_id),
    )
    .await?;
    self.mail.begin_inbound(meta).await
  }

  async fn begin_submit(
    &self,
    meta: &SubmitMeta<Self::Principal>,
  ) -> CoreResult<Self::Tx, Self::Err> {
    self.tenant.sync_gate_cdc().await.map_err(map_mail_kv_err)?;
    self
      .tenant
      .prepare_tenant_id(meta.principal.tenant_id)
      .await?;
    self.mail.begin_submit(meta).await
  }

  async fn write_chunk(&self, tx: &mut Self::Tx, chunk: &[u8]) -> CoreResult<(), Self::Err> {
    self.mail.write_chunk(tx, chunk).await
  }

  async fn commit(&self, tx: Self::Tx) -> CoreResult<DeliverReply, Self::Err> {
    self.mail.commit(tx).await
  }

  async fn abort(&self, tx: Self::Tx) {
    self.mail.abort(tx).await
  }
}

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
  type UserTls = ();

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
    let res = match self.role {
      ServerRole::Inbound25 => {
        select(
          abort.aborted(),
          self.smtp.serve_inbound_conn(tcp, peer, srv, srv),
        )
        .await
      }
      _ => {
        select(
          abort.aborted(),
          self.smtp.serve_submit_conn(tcp, peer, srv, srv),
        )
        .await
      }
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

fn build_mail_bridge<B: KvStore + CdcSource + Clone, O: ObjStore>(
  backend: B,
  obj: O,
  mail_cfg: &MailServerConfig,
) -> Result<Rc<TenantMailBridge<B, O>>> {
  let tenant = Rc::new(
    TenantPlane::new(backend.clone())
      .map_err(|err| Error::Invalid(format!("mail tenant plane init failed: {err}")))?,
  );
  let plane = MailPlane::new(backend, obj)
    .map_err(|err| Error::Invalid(format!("mail plane init failed: {err}")))?;
  let mail = MailServer::with_parts(
    plane,
    mail_cfg.clone(),
    TenantPlaneEmitter(Rc::clone(&tenant)),
  );
  Ok(Rc::new(TenantMailBridge { mail, tenant }))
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
    (None, None) => {
      if matches!(role, ServerRole::Submit465 | ServerRole::Submit587) {
        return Err(Error::Invalid(format!(
          "smtp submission port {port} requires configured tls_cert_path and tls_key_path"
        )));
      }
      Ok(None)
    }
  }
}

fn spawn_mail_port_with_gate<B: KvStore + CdcSource + Clone + 'static, O: ObjStore + 'static>(
  bridge: Rc<TenantMailBridge<B, O>>,
  mail_cfg: &MailServerConfig,
  addr: SocketAddr,
  role: ServerRole,
  stop: &Shutdown,
  gate: Option<DrainGate>,
) -> Result<JoinHandle<Result<()>>> {
  let port = addr.port();
  let cert_store = resolve_mail_cert_store(mail_cfg, role, port)?;
  let core = hio::current_net_core();
  let pool = core.shared_pool();
  let listener = NetListener::bind_tcp(core, addr, ListenerCfg::default())
    .map_err(|err| Error::Invalid(format!("smtp bind port {port} failed: {err}")))?;
  let base_cfg = SmtpServerCfg::new(role, mail_cfg.hostname.clone());
  let smtp_cfg = SmtpServerCfg {
    max_msg_byte: mail_cfg.max_msg_byte,
    enable_starttls: cert_store.is_some() && !matches!(role, ServerRole::Submit465),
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
  let bridge = build_mail_bridge(backend, obj, opt.mail_cfg)?;
  spawn_mail_port_with_gate(bridge, opt.mail_cfg, opt.addr, opt.role, stop, opt.gate)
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
) -> Result<Vec<JoinHandle<Result<()>>>> {
  spawn_mail_listeners_with_gate(backend, obj, stop, mail_cfg, None)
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
) -> Result<Vec<JoinHandle<Result<()>>>> {
  if gate.as_ref().is_some_and(DrainGate::is_draining) {
    return Ok(Vec::new());
  }
  let mut port_li = mail_cfg.port_li.clone();
  port_li.sort_unstable();
  port_li.dedup();
  for &port in &port_li {
    if port != 0 {
      let _ = resolve_mail_cert_store(&mail_cfg, mail_role_for_port(port), port)?;
    }
  }
  let bridge = build_mail_bridge(backend, obj, &mail_cfg)?;
  let mut handle_li = Vec::with_capacity(port_li.len());
  for port in port_li {
    if port == 0 {
      continue;
    }
    let role = mail_role_for_port(port);
    handle_li.push(spawn_mail_port_with_gate(
      Rc::clone(&bridge),
      &mail_cfg,
      mail_bind_addr(port),
      role,
      stop,
      gate.clone(),
    )?);
  }
  Ok(handle_li)
}
