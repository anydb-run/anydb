//! Per-core SMTP listener assembly, tenant-plane mail bridge, and domain verification helpers.

use core::{
  cell::{Cell, RefCell},
  convert::Infallible,
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
  time::Duration,
};
use std::{
  net::{IpAddr, Ipv6Addr, SocketAddr},
  rc::Rc,
};

use anydb_mail_core::{DkimKeyring, MailPlane};
use anydb_mail_route::MailIpConfig;
use anydb_mail_server::{
  Error as MailServerError, MailCertStore, MailServerConfig, cert::MailCertDiskWatch,
};
use anydb_net::{
  CoreHook, CoreServer, Error as NetError, NetListener, NetTcpStream, NetUdsStream, Shutdown,
};
use anydb_spi_kv::{CdcSource, KvStore};
use anydb_spi_net::{
  DehydratedOverlay, HandshakeOutcome, IdleSessionSpi, NetErr, NetResult, ProtocolServerSpi,
  RawConn as SpiRawConn, RunOutcome, SpiResumedConn, SpiRunOutcome,
};
use anydb_spi_obj::ObjStore;
use hio_cert::{CertStore, CertStoreCfg, SystemClock};
use hio_conn::{CoreCfg, ListenerCfg};
use hio_ctrl::ExpBackoff;
use hio_exec::{Either, JoinHandle, cold_pin, select, sleep, spawn_local};
use hio_net::{AcceptBackoff, retry_accept_with};
use hio_smtp::{ServerRole, ServerTlsCfg, SmtpServer, SmtpServerCfg};
use hio_sync::{AbortSource, AbortToken};
use ihash::{HashMap, HashMapExt};
use log::warn;
use sd_reload::{DrainGate, DrainGuard};

type TcpListener = hio_tcp::TcpListener<hio::PlatDriver>;
type TcpStream = hio_tcp::TcpStream<hio::PlatDriver>;
type MailTlsStore = CertStore<MailCertStore, SystemClock>;
type MailTlsBundle = (MailCertStore, MailTlsStore, Option<MailCertDiskWatch>);
type MailTlsWatch<B> = (Option<MailTlsStore>, Option<MailCertWatchOpt<B>>);

use super::{
  mail_bridge::{TenantMailBridge, build_mail_bridge},
  mail_cert_cdc::{
    MailCertWatchOpt, install_rustls_pair_check, probe_cert_index, warm_load_all_tenant_certs,
    watch_mail_cert_cdc,
  },
  systemd_socket, wait_stop_or_drain,
};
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
      return Err(NetError::State("mail active session limit reached"));
    }
    if let Some(drain_gate) = &self.gate {
      let guard = drain_gate
        .enter()
        .ok_or_else(|| NetError::State("mail listener draining"))?;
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
  smtp: SmtpServer<MailCertStore, SystemClock>,
  bridge: Rc<TenantMailBridge<B, O>>,
}

impl<B: KvStore + CdcSource + Clone + 'static, O: ObjStore + 'static> MailSmtpProtocol<B, O> {
  async fn serve_conn(&self, tcp: TcpStream, peer: SocketAddr, abort: AbortToken) {
    let srv: &TenantMailBridge<B, O> = &self.bridge;
    let res = match self.role {
      ServerRole::Inbound25 => {
        select(
          abort.aborted(),
          cold_pin(|| self.smtp.serve_inbound_conn(tcp, peer, srv, srv)),
        )
        .await
      }
      _ => {
        select(
          abort.aborted(),
          cold_pin(|| self.smtp.serve_submit_conn(tcp, peer, srv, srv)),
        )
        .await
      }
    };
    if let Either::Right(Err(err)) = res {
      log::debug!("anydbd: smtp port {} session ended: {err}", self.port);
    }
  }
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
    self.serve_conn(stream.into_inner(), peer, abort).await;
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

fn mail_probe_port(port_li: &[u16]) -> Option<u16> {
  port_li
    .iter()
    .copied()
    .find(|&p| {
      matches!(
        mail_role_for_port(p),
        ServerRole::Submit465 | ServerRole::Submit587
      )
    })
    .or_else(|| port_li.iter().copied().find(|&p| p != 0))
}

struct AdoptedMailAdmission {
  max_active_sessions: usize,
  gate: Option<DrainGate>,
  active_cnt: Rc<Cell<usize>>,
}

impl AdoptedMailAdmission {
  fn try_enter(&self) -> Option<AdoptedMailGuard> {
    if self.active_cnt.get() >= self.max_active_sessions {
      return None;
    }
    let drain = match &self.gate {
      Some(g) => Some(g.enter()?),
      None => None,
    };
    self.active_cnt.set(self.active_cnt.get() + 1);
    Some(AdoptedMailGuard {
      active_cnt: Rc::clone(&self.active_cnt),
      _drain: drain,
    })
  }
}

struct AdoptedMailGuard {
  active_cnt: Rc<Cell<usize>>,
  _drain: Option<DrainGuard>,
}

impl Drop for AdoptedMailGuard {
  fn drop(&mut self) {
    self.active_cnt.set(self.active_cnt.get().saturating_sub(1));
  }
}

async fn serve_adopted_mail_listener<
  B: KvStore + CdcSource + Clone + 'static,
  O: ObjStore + 'static,
>(
  listener: TcpListener,
  proto: Rc<MailSmtpProtocol<B, O>>,
  admission: Rc<AdoptedMailAdmission>,
  stop: Shutdown,
  abort: AbortToken,
) -> Result<()> {
  let (port, gate) = (proto.port, admission.gate.clone());
  let accept_backoff = AcceptBackoff::new();
  {
    let mut halt = pin!(wait_reclaim_halt(&stop, gate.as_ref(), &abort));
    loop {
      let (stream, peer) = match select(&mut halt, listener.accept()).await {
        Either::Left(()) => break,
        Either::Right(Ok(pair)) => {
          accept_backoff.reset();
          pair
        }
        Either::Right(Err(err)) => {
          let mut retry = pin!(retry_accept_with(err, &accept_backoff));
          if matches!(select(&mut halt, &mut retry).await, Either::Right(Ok(()))) {
            continue;
          }
          return Err(Error::Invalid(format!(
            "smtp inherited port {port} accept stopped"
          )));
        }
      };
      let Some(guard) = admission.try_enter() else {
        log::debug!("anydbd: smtp inherited port {port} rejected at session limit");
        drop(stream);
        continue;
      };
      let (task_proto, task_abort) = (Rc::clone(&proto), abort.clone());
      spawn_local(async move {
        let _guard = guard;
        task_proto.serve_conn(stream, peer, task_abort).await;
      });
    }
  }
  listener
    .close()
    .await
    .map_err(|err| Error::Invalid(format!("smtp inherited port {port} close failed: {err}")))?;
  if let Some(drain_gate) = gate {
    let _ = select(
      pin!(wait_reclaim_halt(&stop, None, &abort)),
      pin!(drain_gate.drained()),
    )
    .await;
  }
  Ok(())
}

async fn has_tls_cert_store_rows<B: KvStore>(backend: &B) -> bool {
  // Unknown index state keeps the cert store active so warm-load can backfill it.
  probe_cert_index(backend).await.unwrap_or(true)
}

fn probe_db_cert_store<B: KvStore>(backend: &B) -> bool {
  let mut fut = pin!(has_tls_cert_store_rows(backend));
  let mut cx = Context::from_waker(Waker::noop());
  match fut.as_mut().poll(&mut cx) {
    Poll::Ready(has_rows) => has_rows,
    // Async storage backends cannot drain synchronously here; keep `MailCertStore`
    // and `watch_mail_cert_cdc` active so warm-load/CDC populates SNI certs.
    Poll::Pending => true,
  }
}

fn trim_opt(val: Option<&str>) -> Option<&str> {
  val.map(str::trim).filter(|s| !s.is_empty())
}

fn init_cert_store(store: MailCertStore) -> (MailCertStore, CertStore<MailCertStore, SystemClock>) {
  install_rustls_pair_check(&store);
  // Mail SNI loads are in-memory and CDC can add a wildcard row at any time.
  // A negative answer cached for a sibling host cannot be purged by wildcard
  // invalidation, so keep negative caching disabled for these listeners.
  let cfg = CertStoreCfg::default().with_max_neg_cnt(0);
  let tls_store = CertStore::new(store.clone(), SystemClock, cfg);
  (store, tls_store)
}

fn resolve_mail_tls_cfg(
  mail_cfg: &MailServerConfig,
  role: ServerRole,
  port: u16,
  db_cert_store_enabled: bool,
) -> Result<Option<MailTlsBundle>> {
  let disk_watch = match (
    trim_opt(mail_cfg.tls_cert_path.as_deref()),
    trim_opt(mail_cfg.tls_key_path.as_deref()),
  ) {
    (Some(c), Some(k)) => Some(MailCertDiskWatch::new(c, k)),
    (None, None) => None,
    _ => {
      return Err(Error::Invalid(format!(
        "smtp port {port} requires both tls_cert_path and tls_key_path"
      )));
    }
  };
  if let Some(snapshot) = mail_cfg.tls_cert_snapshot.as_ref() {
    let (store, tls_store) = init_cert_store(
      MailCertStore::try_from_pem(snapshot.cert_pem.clone(), snapshot.key_pem.clone())
        .map_err(|err| Error::Invalid(format!("smtp port {port} tls load failed: {err}")))?,
    );
    return Ok(Some((store, tls_store, disk_watch)));
  }
  if disk_watch.is_some() {
    let err = MailServerError::Config(
      "tls certificate snapshot must be preloaded before listener assembly",
    );
    return Err(Error::Invalid(format!(
      "smtp port {port} tls load failed: {err}"
    )));
  }
  if db_cert_store_enabled {
    let (store, tls_store) = init_cert_store(MailCertStore::empty());
    return Ok(Some((store, tls_store, None)));
  }
  if matches!(role, ServerRole::Submit465 | ServerRole::Submit587) {
    return Err(Error::Invalid(format!(
      "smtp submission port {port} requires configured tls_cert_path and tls_key_path"
    )));
  }
  Ok(None)
}

struct TlsWatchReq<'a, B> {
  backend: &'a B,
  keyring: &'a DkimKeyring,
  mail_cfg: &'a MailServerConfig,
  role: ServerRole,
  port: u16,
  stop: &'a Shutdown,
  gate: Option<DrainGate>,
}

fn resolve_tls_watch<B: KvStore + CdcSource + Clone + 'static>(
  req: TlsWatchReq<'_, B>,
) -> Result<MailTlsWatch<B>> {
  if req.mail_cfg.tls_enabled == Some(false) {
    return Ok((None, None));
  }
  let has_disk_path = trim_opt(req.mail_cfg.tls_cert_path.as_deref()).is_some()
    || trim_opt(req.mail_cfg.tls_key_path.as_deref()).is_some();
  let db_cert_store_enabled =
    req.mail_cfg.tls_cert_snapshot.is_none() && !has_disk_path && probe_db_cert_store(req.backend);
  let Some((mail_store, tls_store, disk_watch)) =
    resolve_mail_tls_cfg(req.mail_cfg, req.role, req.port, db_cert_store_enabled)?
  else {
    return Ok((None, None));
  };
  if db_cert_store_enabled {
    let mut warm = pin!(warm_load_all_tenant_certs(
      req.backend,
      req.keyring,
      &mail_store,
      &tls_store,
    ));
    let mut cx = Context::from_waker(Waker::noop());
    let _ = warm.as_mut().poll(&mut cx);
  }
  Ok((
    Some(tls_store.clone()),
    Some(MailCertWatchOpt {
      backend: req.backend.clone(),
      keyring: req.keyring.clone(),
      mail_store,
      tls_store,
      disk_watch,
      stop: req.stop.child(),
      gate: req.gate,
    }),
  ))
}

const MAIL_RECLAIM_BATCH_LIMIT: usize = 64;
const MAIL_RECLAIM_IDLE_MIN: Duration = Duration::from_millis(50);
const MAIL_RECLAIM_IDLE_MAX: Duration = Duration::from_secs(30);
const MAIL_RECLAIM_ERR_MIN: Duration = Duration::from_millis(200);
const MAIL_RECLAIM_ERR_MAX: Duration = Duration::from_secs(30);

struct AbortOnDrop(AbortSource);

impl Drop for AbortOnDrop {
  fn drop(&mut self) {
    self.0.abort();
  }
}

async fn wait_reclaim_halt(stop: &Shutdown, gate: Option<&DrainGate>, abort: &AbortToken) {
  if !abort.is_aborted() {
    let _ = select(pin!(wait_stop_or_drain(stop, gate)), pin!(abort.aborted())).await;
  }
}

async fn run_mail_reclaim_loop<B: KvStore + CdcSource + Clone + 'static, O: ObjStore + 'static>(
  plane: Rc<MailPlane<B, O>>,
  stop: Shutdown,
  gate: Option<DrainGate>,
  abort: AbortToken,
) {
  let mut idle_backoff =
    ExpBackoff::from_duration(MAIL_RECLAIM_IDLE_MIN, MAIL_RECLAIM_IDLE_MAX).state();
  let mut err_backoff =
    ExpBackoff::from_duration(MAIL_RECLAIM_ERR_MIN, MAIL_RECLAIM_ERR_MAX).state();
  let mut halt_wait = pin!(wait_reclaim_halt(&stop, gate.as_ref(), &abort));
  let mut next_delay = idle_backoff.next_equal_jitter();
  loop {
    let mut tick = pin!(sleep(next_delay));
    if matches!(select(&mut halt_wait, &mut tick).await, Either::Left(())) {
      break;
    }
    let mut step = pin!(plane.reclaim_all_unreferenced_objects(MAIL_RECLAIM_BATCH_LIMIT));
    next_delay = match select(&mut halt_wait, &mut step).await {
      Either::Left(()) => break,
      Either::Right(Ok(report)) => {
        err_backoff.reset();
        if report.deleted_obj_cnt > 0 || report.resolved_entry_cnt > 0 {
          idle_backoff.reset();
        }
        idle_backoff.next_equal_jitter()
      }
      Either::Right(Err(err)) => {
        warn!("mail background object reclaim pass failed: {err}");
        idle_backoff.reset();
        err_backoff.next_equal_jitter()
      }
    };
  }
}

fn spawn_mail_cert_watch_task<B: KvStore + CdcSource + Clone + 'static>(
  opt: MailCertWatchOpt<B>,
) -> JoinHandle<()> {
  spawn_local(cold_pin(move || async move {
    if opt.stop.hit() || opt.gate.as_ref().is_some_and(DrainGate::is_draining) {
      return;
    }
    let warm_ok = {
      let halt = pin!(wait_stop_or_drain(&opt.stop, opt.gate.as_ref()));
      let warm = pin!(warm_load_all_tenant_certs(
        &opt.backend,
        &opt.keyring,
        &opt.mail_store,
        &opt.tls_store,
      ));
      matches!(select(halt, warm).await, Either::Right(()))
    };
    if warm_ok && let Err(err) = watch_mail_cert_cdc(opt).await {
      warn!("mail cert cdc watch stopped with error: {err}");
    }
  }))
}

struct MailPortSpawn<'a, B: KvStore + CdcSource + Clone + 'static, O: ObjStore> {
  bridge: Rc<TenantMailBridge<B, O>>,
  mail_cfg: &'a MailServerConfig,
  mail_ip_cfg: Option<MailIpConfig>,
  addr: SocketAddr,
  role: ServerRole,
  tls_store: Option<CertStore<MailCertStore, SystemClock>>,
  cert_watch: Option<MailCertWatchOpt<B>>,
  stop: &'a Shutdown,
  gate: Option<DrainGate>,
  with_reclaim: bool,
}

#[inline(never)]
fn spawn_adopted_mail_server<B: KvStore + CdcSource + Clone + 'static, O: ObjStore + 'static>(
  adopted_listener: TcpListener,
  proto: MailSmtpProtocol<B, O>,
  gate: Option<DrainGate>,
  stop: Shutdown,
) -> (JoinHandle<Result<()>>, Option<AbortOnDrop>) {
  let serve_abort = AbortSource::new();
  let serve_tok = serve_abort.token();
  let admission = Rc::new(AdoptedMailAdmission {
    max_active_sessions: MAX_ACTIVE_MAIL_SESSIONS,
    gate,
    active_cnt: Rc::new(Cell::new(0)),
  });
  let proto = Rc::new(proto);
  let handle = spawn_local(cold_pin(move || async move {
    cold_pin(move || {
      serve_adopted_mail_listener(adopted_listener, proto, admission, stop, serve_tok)
    })
    .await
  }));
  (handle, Some(AbortOnDrop(serve_abort)))
}

#[inline(never)]
fn spawn_mail_core_server<B: KvStore + CdcSource + Clone + 'static, O: ObjStore + 'static>(
  listener: NetListener,
  proto: MailSmtpProtocol<B, O>,
  gate: Option<DrainGate>,
  stop: Shutdown,
  port: u16,
) -> Result<(JoinHandle<Result<()>>, Option<AbortOnDrop>)> {
  let hook = MailSmtpHook {
    max_active_sessions: MAX_ACTIVE_MAIL_SESSIONS,
    gate,
    guard_map: RefCell::new(HashMap::new()),
    active_cnt: Cell::new(0),
  };
  let core_srv = CoreServer::build(listener, proto, hook, CoreCfg::default(), stop)
    .map_err(|err| Error::Invalid(format!("smtp port {port} server init failed: {err}")))?;
  let handle = spawn_local(cold_pin(move || async move {
    cold_pin(move || core_srv.run())
      .await
      .map_err(|err| Error::Invalid(format!("smtp port {port} serve failed: {err}")))
  }));
  Ok((handle, None))
}

fn spawn_mail_port_with_gate<B: KvStore + CdcSource + Clone + 'static, O: ObjStore + 'static>(
  req: MailPortSpawn<'_, B, O>,
) -> Result<JoinHandle<Result<()>>> {
  let port = req.addr.port();
  let core = hio::current_net_core();
  let pool = core.shared_pool();
  let usage_stop = req.stop.child();
  let outbound_stop = req.stop.child();
  let (reclaim_guard, reclaim_handle, usage_handle, outbound_handle) = if req.with_reclaim {
    let r_abort = AbortSource::new();
    let r_plane = req.bridge.plane_rc();
    let r_stop = req.stop.clone();
    let r_gate = req.gate.clone();
    let r_tok = r_abort.token();
    let r_handle = spawn_local(cold_pin(move || async move {
      run_mail_reclaim_loop(r_plane, r_stop, r_gate, r_tok).await;
    }));
    let u_handle = req.bridge.spawn_usage_task(&usage_stop, req.gate.clone());
    let o_handle =
      req
        .bridge
        .spawn_outbound_task(req.mail_ip_cfg, &outbound_stop, req.gate.clone());
    (
      Some(AbortOnDrop(r_abort)),
      Some(r_handle),
      u_handle,
      o_handle,
    )
  } else {
    (None, None, None, None)
  };
  let cert_watch_stop = req.cert_watch.as_ref().map(|opt| opt.stop.clone());
  let cert_watch_handle = req.cert_watch.map(spawn_mail_cert_watch_task);
  let smtp_cfg = SmtpServerCfg {
    max_msg_byte: req.mail_cfg.max_msg_byte,
    enable_starttls: req.tls_store.is_some() && !matches!(req.role, ServerRole::Submit465),
    ..SmtpServerCfg::new(req.role, req.mail_cfg.hostname.clone())
  };
  let smtp = match req.tls_store {
    Some(store) => SmtpServer::with_cert_store(smtp_cfg, store, pool),
    None => SmtpServer::new(smtp_cfg, ServerTlsCfg::None, pool),
  };
  let proto = MailSmtpProtocol {
    port,
    role: req.role,
    smtp,
    bridge: req.bridge,
  };
  let (serve_handle, serve_abort_guard) = match systemd_socket::adopt_tcp_listener(port)? {
    Some(std_listener) => {
      let adopted_listener = TcpListener::from_std(core.clone(), std_listener)
        .map_err(|err| Error::Invalid(format!("smtp adopt port {port} failed: {err}")))?;
      spawn_adopted_mail_server(adopted_listener, proto, req.gate, req.stop.clone())
    }
    None => {
      let listener = NetListener::bind_tcp(core, req.addr, ListenerCfg::default())
        .map_err(|err| Error::Invalid(format!("smtp bind port {port} failed: {err}")))?;
      spawn_mail_core_server(listener, proto, req.gate, req.stop.clone(), port)?
    }
  };
  Ok(spawn_local(async move {
    let serve_res = serve_handle.await.unwrap_or_else(|err| {
      Err(Error::Invalid(format!(
        "smtp port {port} serve task join failed: {err}"
      )))
    });
    drop(serve_abort_guard);
    drop(reclaim_guard);
    usage_stop.trigger();
    outbound_stop.trigger();
    if let Some(watch_stop) = cert_watch_stop {
      watch_stop.trigger();
    }
    for (label, handle) in [
      ("usage flush", usage_handle),
      ("outbound delivery", outbound_handle),
      ("cert cdc watch", cert_watch_handle),
      ("background object reclaim", reclaim_handle),
    ] {
      if let Some(task) = handle
        && let Err(err) = task.await
      {
        warn!("mail {label} task join failed: {err}");
      }
    }
    serve_res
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
  let (tls_store, cert_watch) = resolve_tls_watch(TlsWatchReq {
    backend: &backend,
    keyring: opt.dkim_keyring,
    mail_cfg: opt.mail_cfg,
    role: opt.role,
    port: opt.addr.port(),
    stop,
    gate: opt.gate.clone(),
  })?;
  let bridge = build_mail_bridge(backend, obj, opt.mail_cfg, opt.dkim_keyring.clone())?;
  spawn_mail_port_with_gate(MailPortSpawn {
    bridge,
    mail_cfg: opt.mail_cfg,
    mail_ip_cfg: None,
    addr: opt.addr,
    role: opt.role,
    tls_store,
    cert_watch,
    stop,
    gate: opt.gate,
    with_reclaim: true,
  })
}

/// Options for spawning per-core SMTP listeners with preloaded outbound IP config.
pub(super) struct MailListenersOpt<'a> {
  pub(super) mail_cfg: MailServerConfig,
  pub(super) mail_ip_cfg: Option<MailIpConfig>,
  pub(super) gate: Option<DrainGate>,
  pub(super) dkim_keyring: DkimKeyring,
  pub(super) stop: &'a Shutdown,
}

/// Spawns per-core SMTP listeners from `opt` without worker-core disk reads.
pub(super) fn spawn_mail_listeners_with_opt<
  B: KvStore + CdcSource + Clone + 'static,
  O: ObjStore + Clone + 'static,
>(
  backend: B,
  obj: O,
  opt: MailListenersOpt<'_>,
) -> Result<Vec<JoinHandle<Result<()>>>> {
  if opt.gate.as_ref().is_some_and(DrainGate::is_draining) {
    return Ok(Vec::new());
  }
  let mut port_li = opt.mail_cfg.port_li.clone();
  port_li.sort_unstable();
  port_li.dedup();
  let (tls_store, mut cert_watch) = match mail_probe_port(&port_li) {
    Some(port) => resolve_tls_watch(TlsWatchReq {
      backend: &backend,
      keyring: &opt.dkim_keyring,
      mail_cfg: &opt.mail_cfg,
      role: mail_role_for_port(port),
      port,
      stop: opt.stop,
      gate: opt.gate.clone(),
    })?,
    None => (None, None),
  };
  let bridge = build_mail_bridge(backend, obj, &opt.mail_cfg, opt.dkim_keyring)?;
  let mut handle_li = Vec::with_capacity(port_li.len());
  let mut reclaim_spawned = false;
  let mut mail_ip_cfg = opt.mail_ip_cfg;
  for port in port_li.into_iter().filter(|&p| p != 0) {
    handle_li.push(spawn_mail_port_with_gate(MailPortSpawn {
      bridge: Rc::clone(&bridge),
      mail_cfg: &opt.mail_cfg,
      mail_ip_cfg: if reclaim_spawned {
        None
      } else {
        mail_ip_cfg.take()
      },
      addr: mail_bind_addr(port),
      role: mail_role_for_port(port),
      tls_store: tls_store.clone(),
      cert_watch: cert_watch.take(),
      stop: opt.stop,
      gate: opt.gate.clone(),
      with_reclaim: !reclaim_spawned,
    })?);
    reclaim_spawned = true;
  }
  Ok(handle_li)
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
  spawn_mail_listeners_with_opt(
    backend,
    obj,
    MailListenersOpt {
      mail_cfg,
      mail_ip_cfg: None,
      gate,
      dkim_keyring,
      stop,
    },
  )
}
