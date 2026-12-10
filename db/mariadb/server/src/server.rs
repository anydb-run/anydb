//! Per-core MariaDB listener over the shared `anydb_net` driver.

use core::{
  cell::{Cell, RefCell},
  result::Result as CoreResult,
  time::Duration,
};
use std::{rc::Rc, time::Instant};

use anydb_base::{EngineKind, Error as BaseError, TimeoutBudget};
use anydb_engine_spi::{
  ConnLease, EngineAuthSpi, EngineLoginReq, HandshakeOutcome, IdleParkReq, InlineOutcome,
  ProtocolServerSpi, RawConn, ResumedConn, RunOutcome,
};
use anydb_kv::{KvClient, TiKvClient};
use anydb_mariadb_err::MariaDbDiag;
use anydb_mariadb_proto::{
  AUTH_MYSQL_NATIVE_PASSWORD, AuthPlugin, CLIENT_DEPRECATE_EOF, CLIENT_MULTI_STATEMENTS,
  CLIENT_SSL, COM_PING, COM_QUIT, HandshakeResponse41, HandshakeV10, PacketHeader,
  SERVER_CAPABILITY, SERVER_STATUS_AUTOCOMMIT, SERVER_VERSION, SSL_REQUEST_LEN, SslRequest,
  caching_sha2_password, verify_credential,
};
use anydb_net::{CoreCfg, CoreHook, TlsAcceptorSlot};
use anydb_usage::UsageSender;
use getrandom::fill as fill_random;
use hio::{Either, select, sync::AbortToken, time::timeout};
use hipstr::LocalHipStr;
use ihash::{HashMap, HashMapExt};

use crate::{
  auth::MariaDbAuthPlane,
  command::{self, Control},
  engine::MariaDbEngine,
  error::{Error, Result},
  host::{TENANT_ATTR, connect_attr},
  idle::MariaDbIdle,
  session::MariaDbSession,
  wire::{MariaDbIo, MariaDbWire, auth_switch_payload, err_payload, ok_payload},
};

/// Lazy engine constructor of one listener.
type EngineFactory<B> = fn() -> Option<MariaDbEngine<B>>;

/// Bound on one complete login negotiation.
const STARTUP_TIMEOUT: Duration = Duration::from_secs(5);
/// Capability bits this listener advertises.
///
/// Multi-statement scripts are not wired yet, so the bit is cleared before it
/// reaches the client.
const HANDSHAKE_CAPABILITY: u32 = SERVER_CAPABILITY & !CLIENT_MULTI_STATEMENTS;
/// `AuthMoreData` payload acknowledging `caching_sha2_password` fast auth.
const AUTH_MORE_DATA_FAST_OK: [u8; 2] = [0x01, 0x03];
/// `AuthMoreData` payload requesting the plaintext password over TLS.
const AUTH_MORE_DATA_FULL_AUTH: [u8; 2] = [0x01, 0x04];

/// Active MariaDB session transport and state.
pub struct MariaDbConn<B: KvClient = TiKvClient> {
  /// Buffered wire transport.
  pub(crate) wire: MariaDbWire,
  /// Session state.
  pub(crate) session: Box<MariaDbSession<B>>,
  /// Reserved connection slot until the driver reports the identifier.
  pub(crate) lease: Option<ConnLease>,
  /// Driver connection identifier; zero before `conn_started`.
  pub(crate) id: u64,
}

/// Per-core MariaDB protocol server.
pub struct MariaDbServer<B: KvClient = TiKvClient> {
  /// Login resolver and connection-slot accounting.
  auth: Rc<MariaDbAuthPlane<B>>,
  /// Reserved connection slot of every live driver identifier.
  guard: Rc<RefCell<HashMap<u64, ConnLease>>>,
  /// TLS acceptor of this listener, when the daemon configured one.
  tls: Option<TlsAcceptorSlot>,
  /// Whether the listener expects TLS before the MariaDB handshake.
  tls_immediate: bool,
  /// Deployment default tenant used when no routing hint is present.
  default_tenant: Option<LocalHipStr<'static>>,
  /// Billing ring shared with the Infra core.
  usage: Option<UsageSender>,
  /// Cluster node identifier stamped into usage slices.
  node_id: u64,
  /// Next wire connection identifier.
  conn_id: Cell<u32>,
  /// Shared storage engine, created on first use.
  engine: RefCell<Option<Rc<MariaDbEngine<B>>>>,
  /// Lazy engine constructor used when no engine was attached.
  engine_factory: Option<EngineFactory<B>>,
}

impl<B: KvClient> MariaDbServer<B> {
  /// Builds a listener sharing an existing per-core auth plane.
  #[must_use]
  pub fn from_shared(auth: Rc<MariaDbAuthPlane<B>>) -> Self {
    Self {
      auth,
      guard: Rc::new(RefCell::new(HashMap::new())),
      tls: None,
      tls_immediate: false,
      default_tenant: None,
      usage: None,
      node_id: 0,
      conn_id: Cell::new(0),
      engine: RefCell::new(None),
      engine_factory: None,
    }
  }

  /// Attaches one lazy engine constructor used when no engine is shared.
  #[must_use]
  pub fn with_engine_factory(mut self, factory: EngineFactory<B>) -> Self {
    self.engine_factory = Some(factory);
    self
  }

  /// Shares an already built storage engine across every session.
  #[must_use]
  pub fn with_engine(mut self, engine: Rc<MariaDbEngine<B>>) -> Self {
    self.engine = RefCell::new(Some(engine));
    self
  }

  /// Borrows or lazily creates the shared storage engine.
  fn engine(&self) -> Result<Rc<MariaDbEngine<B>>> {
    if let Some(engine) = self.engine.borrow().as_ref() {
      return Ok(Rc::clone(engine));
    }
    let factory = self
      .engine_factory
      .ok_or(Error::Protocol("storage engine is unavailable"))?;
    let engine = Rc::new(factory().ok_or(Error::Protocol("storage engine is unavailable"))?);
    *self.engine.borrow_mut() = Some(Rc::clone(&engine));
    Ok(engine)
  }

  /// Binds a deployment tenant used when no routing hint is present.
  #[must_use]
  pub fn with_default_tenant(mut self, tenant: impl Into<LocalHipStr<'static>>) -> Self {
    self.default_tenant = Some(tenant.into());
    self
  }

  /// Attaches the billing ring of the owning worker core.
  #[must_use]
  pub fn with_usage(mut self, sender: UsageSender) -> Self {
    self.usage = Some(sender);
    self
  }

  /// Stamps the cluster node identifier into every usage slice.
  #[must_use]
  pub fn with_node_id(mut self, node_id: u64) -> Self {
    self.node_id = node_id;
    self
  }

  /// Builds the driver hook that releases parked connection slots.
  #[must_use]
  pub fn hook(&self) -> MariaDbHook<B> {
    MariaDbHook {
      auth: Rc::clone(&self.auth),
      guard: Rc::clone(&self.guard),
    }
  }

  /// Enables TLS negotiation.
  ///
  /// `immediate` listeners expect the TLS handshake before the MariaDB
  /// handshake; a plaintext listener upgrades on an `SslRequest` frame.
  #[must_use]
  pub fn with_tls(mut self, slot: TlsAcceptorSlot, immediate: bool) -> Self {
    self.tls = Some(slot);
    self.tls_immediate = immediate;
    self
  }

  /// Capability bits of this listener.
  fn capability(&self) -> u32 {
    if self.tls.is_some() {
      HANDSHAKE_CAPABILITY | CLIENT_SSL
    } else {
      HANDSHAKE_CAPABILITY
    }
  }

  /// Allocates the next wire connection identifier.
  fn next_conn_id(&self) -> u32 {
    let id = self.conn_id.get().wrapping_add(1);
    self.conn_id.set(id);
    id
  }

  /// Generates the challenge nonce of one authentication plugin.
  ///
  /// The nonce comes from the operating system CSPRNG, so a captured challenge
  /// never repeats. `mysql_native_password` and `caching_sha2_password` travel
  /// through NUL-terminated handshake fields, so every zero byte is mapped into
  /// `1..=255`; `client_ed25519` carries an exact byte string and keeps the raw
  /// random bytes.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Auth`] when the OS entropy source fails.
  fn scramble(plugin: AuthPlugin) -> Result<Vec<u8>> {
    let mut raw = vec![0_u8; plugin.scramble_len()];
    fill_random(&mut raw).map_err(|_| Error::Auth)?;
    if plugin != AuthPlugin::ClientEd25519 {
      for byte in &mut raw {
        *byte = (*byte % 255) + 1;
      }
    }
    Ok(raw)
  }

  /// Negotiates one accepted transport into an authenticated connection.
  async fn login(&self, raw: RawConn, abort: AbortToken) -> Result<MariaDbConn<B>> {
    ensure_alive(&abort)?;
    let (stream, peer) = match raw {
      RawConn::Tcp(stream, peer) => (stream, Some(peer)),
      RawConn::Uds(_) => {
        return Err(Error::Unsupported("MariaDB UDS transport is not wired yet"));
      }
    };
    let mut sni: Option<Box<str>> = None;
    let mut wire = if self.tls_immediate {
      let slot = self
        .tls
        .as_ref()
        .ok_or(Error::Unsupported("TLS listener without certificate"))?;
      let (tls, captured) = slot
        .get()
        .accept_with_sni(stream)
        .await
        .map_err(|_| Error::Protocol("TLS handshake failed"))?;
      sni = captured;
      MariaDbWire::new(MariaDbIo::Tls(tls), peer)
    } else {
      MariaDbWire::new(MariaDbIo::Tcp(stream), peer)
    };

    let (mut scramble, mut seq, mut packet) = self.send_handshake(&mut wire, &abort).await?;
    if !self.tls_immediate && packet.len() == SSL_REQUEST_LEN {
      let ssl = SslRequest::decode(&packet)?;
      if ssl.capability & CLIENT_SSL == 0 {
        return Err(Error::Protocol("SSL request without CLIENT_SSL"));
      }
      let slot = self
        .tls
        .as_ref()
        .ok_or(Error::Unsupported("SSL request on a plaintext listener"))?;
      let stream = wire.into_tcp()?;
      let (tls, captured) = slot
        .get()
        .accept_with_sni(stream)
        .await
        .map_err(|_| Error::Protocol("TLS handshake failed"))?;
      sni = captured;
      wire = MariaDbWire::new(MariaDbIo::Tls(tls), peer);
      let (next_seq, next_packet) = read_packet_abort(&mut wire, &abort).await?;
      seq = next_seq;
      packet = next_packet;
    }
    if abort.is_aborted() {
      return Err(Error::Canceled);
    }

    let response = HandshakeResponse41::decode(&packet)?;
    let username = response.username.to_owned();
    let database = response.database.unwrap_or("").to_owned();
    let plugin_name = response
      .auth_plugin_name
      .unwrap_or(AUTH_MYSQL_NATIVE_PASSWORD)
      .to_owned();
    let mut client_response = response.auth_response.to_vec();
    let tenant_hint = response
      .connect_attr
      .and_then(|raw| connect_attr(raw, TENANT_ATTR))
      .map(str::to_owned);
    // An IPv4-mapped IPv6 peer must match the same ACL as its IPv4 form.
    let peer_host = wire.peer().map(|addr| addr.ip().to_canonical().to_string());
    let login_req = EngineLoginReq {
      engine: EngineKind::MariaDb,
      role_name: &username,
      database_name: &database,
      tenant_hint: tenant_hint.as_deref(),
      sni_host: sni.as_deref(),
      is_tls: wire.is_tls(),
      default_tenant: self.default_tenant.as_ref().map(|name| name.as_str()),
    };
    let deadline = Instant::now() + STARTUP_TIMEOUT;
    let budget = TimeoutBudget::new(Some(deadline), None, None);
    let login = match self
      .auth
      .resolve_with_host(&login_req, peer_host.as_deref(), budget, &abort)
      .await
    {
      Ok(login) => login,
      Err(err) => {
        let diag = access_denied(&username, peer_host.as_deref().unwrap_or(""));
        let _ = send_error(&mut wire, seq, &diag).await;
        return Err(Error::from(err));
      }
    };

    // An empty plugin name means the client did not negotiate `CLIENT_PLUGIN_AUTH`
    // and therefore uses the plugin advertised by the handshake. Any other name
    // is compared with the resolved plugin; an unknown one is switched like a
    // known mismatch instead of failing before negotiation.
    let client_plugin = if plugin_name.is_empty() {
      Some(AuthPlugin::MysqlNativePassword)
    } else {
      AuthPlugin::from_name(plugin_name.as_bytes()).ok()
    };
    if client_plugin != Some(login.plugin) {
      let switched = Self::scramble(login.plugin)?;
      wire
        .write_packet(
          &auth_switch_payload(login.plugin, &switched),
          seq.wrapping_add(1),
        )
        .await?;
      let (next_seq, next_packet) = read_packet_abort(&mut wire, &abort).await?;
      seq = next_seq;
      client_response = next_packet;
      scramble = switched;
    }
    if login.plugin == AuthPlugin::CachingSha2Password {
      if verify_credential(&login.credential, &scramble, &client_response) {
        wire
          .write_packet(&AUTH_MORE_DATA_FAST_OK, seq.wrapping_add(1))
          .await?;
        seq = seq.wrapping_add(1);
      } else if wire.is_tls() {
        wire
          .write_packet(&AUTH_MORE_DATA_FULL_AUTH, seq.wrapping_add(1))
          .await?;
        let (next_seq, password) = read_packet_abort(&mut wire, &abort).await?;
        seq = next_seq;
        let password = password.strip_suffix(&[0]).unwrap_or(&password);
        let token = caching_sha2_password(password, &scramble);
        if !verify_credential(&login.credential, &scramble, &token) {
          let diag = access_denied(&username, peer_host.as_deref().unwrap_or(""));
          let _ = send_error(&mut wire, seq, &diag).await;
          return Err(Error::Auth);
        }
      } else {
        // A plaintext peer cannot be asked for the password; reject it instead
        // of sending the full-auth request in the clear.
        let diag = access_denied(&username, peer_host.as_deref().unwrap_or(""));
        let _ = send_error(&mut wire, seq, &diag).await;
        return Err(Error::Auth);
      }
    } else if !verify_credential(&login.credential, &scramble, &client_response) {
      let diag = access_denied(&username, peer_host.as_deref().unwrap_or(""));
      let _ = send_error(&mut wire, seq, &diag).await;
      return Err(Error::Auth);
    }

    let lease = match self
      .auth
      .acquire_conn_lease(&login, TimeoutBudget::empty(), &abort)
      .await
    {
      Ok(lease) => lease,
      Err(err) => {
        let diag = MariaDbDiag::from_error(&err);
        let _ = send_error(&mut wire, seq, &diag).await;
        return Err(Error::from(err));
      }
    };
    if abort.is_aborted() {
      let _ = self.auth.release_conn_lease(lease).await;
      return Err(Error::Canceled);
    }
    let usage_sink = self.usage.as_ref().map(UsageSender::sink);
    let mut session =
      MariaDbSession::<B>::with_backend(login.auth.identity, self.node_id, usage_sink);
    session.client_deprecate_eof = response.capability & CLIENT_DEPRECATE_EOF != 0;
    session.peer_host = peer_host.map(LocalHipStr::from);
    session.engine = Some(self.engine()?);
    if let Err(err) = wire
      .write_packet(&ok_payload(SERVER_STATUS_AUTOCOMMIT), seq.wrapping_add(1))
      .await
    {
      let _ = self.auth.release_conn_lease(lease).await;
      return Err(err);
    }
    Ok(MariaDbConn {
      wire,
      session: Box::new(session),
      lease: Some(lease),
      id: 0,
    })
  }

  /// Sends the initial handshake and reads the first client packet.
  async fn send_handshake(
    &self,
    wire: &mut MariaDbWire,
    abort: &AbortToken,
  ) -> Result<(Vec<u8>, u8, Vec<u8>)> {
    let capability = self.capability();
    let scramble = Self::scramble(AuthPlugin::MysqlNativePassword)?;
    let mut body = Vec::with_capacity(96);
    HandshakeV10::new(
      SERVER_VERSION,
      self.next_conn_id(),
      &scramble,
      AUTH_MYSQL_NATIVE_PASSWORD,
      capability,
    )
    .encode(&mut body)?;
    wire.write_packet(&body, 0).await?;
    let (seq, packet) = read_packet_abort(wire, abort).await?;
    Ok((scramble, seq, packet))
  }

  /// Releases the reserved slot of one closed connection.
  async fn close_conn(&self, mut conn: MariaDbConn<B>) {
    conn.session.flush_usage();
    if let Some(lease) = conn.lease.take() {
      let _ = self.auth.release_conn_lease(lease).await;
    }
    self.release_guard(conn.id).await;
  }

  /// Releases the slot reserved for one driver connection identifier.
  async fn release_guard(&self, id: u64) {
    let lease = self.guard.borrow_mut().remove(&id);
    if let Some(lease) = lease {
      let _ = self.auth.release_conn_lease(lease).await;
    }
  }

  /// Parks one connection at a clean boundary.
  ///
  /// The reserved slot stays in the driver guard map, so a later close or
  /// shutdown drain releases it even though the parked state carries no lease.
  fn park_conn(&self, mut conn: MariaDbConn<B>, abort: AbortToken) -> RunOutcome<MariaDbIdle<B>> {
    conn.session.flush_usage();
    let peer = conn.wire.peer();
    let Ok((io, tls)) = conn.wire.into_idle() else {
      return RunOutcome::Closed;
    };
    RunOutcome::Idle(Box::new(IdleParkReq {
      io,
      tls,
      abort,
      session: MariaDbIdle::new(conn.session, peer),
      deep_delay_ms: 0,
    }))
  }
}

/// Driver hook that releases the connection slot of a parked socket.
///
/// The driver never reopens the executor of a parked connection it closes, so
/// the durable `SYS_CONN_LEASE` row must be released here instead of in
/// [`MariaDbIdle`].
pub struct MariaDbHook<B: KvClient = TiKvClient> {
  /// Shared per-core login resolver.
  auth: Rc<MariaDbAuthPlane<B>>,
  /// Reserved connection slot of every live driver identifier.
  guard: Rc<RefCell<HashMap<u64, ConnLease>>>,
}

impl<B: KvClient> CoreHook<MariaDbServer<B>> for MariaDbHook<B> {
  fn conn_started(&self, id: u64, conn: &mut MariaDbConn<B>) {
    conn.id = id;
    conn.session.connection_id = id;
    if let Some(lease) = conn.lease.take() {
      self.guard.borrow_mut().insert(id, lease);
    }
  }

  async fn conn_closed(&self, id: u64) {
    let lease = self.guard.borrow_mut().remove(&id);
    if let Some(lease) = lease {
      let _ = self.auth.release_conn_lease(lease).await;
    }
  }

  fn shutdown_started(&self) {}

  async fn shutdown_idle(&self, _conn: ResumedConn<MariaDbIdle<B>>) {}

  async fn idle_timeout(&self, _conn: ResumedConn<MariaDbIdle<B>>) {}

  fn shutdown_abort(&self) {}
}

impl<B: KvClient> ProtocolServerSpi for MariaDbServer<B> {
  type Conn = MariaDbConn<B>;
  type Idle = MariaDbIdle<B>;

  async fn handshake(
    &self,
    raw: RawConn,
    abort: AbortToken,
  ) -> CoreResult<HandshakeOutcome<Self::Conn>, BaseError> {
    self
      .login(raw, abort)
      .await
      .map(HandshakeOutcome::Conn)
      .map_err(BaseError::from)
  }

  async fn run_active(
    &self,
    conn: Self::Conn,
    abort: AbortToken,
    idle_park_delay: Duration,
  ) -> RunOutcome<Self::Idle> {
    let mut conn = conn;
    let mut handled = false;
    loop {
      if abort.is_aborted() {
        self.close_conn(conn).await;
        return RunOutcome::Closed;
      }
      // An explicit transaction keeps the session hot: dehydrating it would
      // lose the open transaction, so the loop waits for the next command.
      // Parking also drops every buffered byte, so a pipelined command or a
      // partial frame must first be drained to a clean message boundary.
      let can_park = conn.session.is_clean_idle();
      if handled && can_park && idle_park_delay.is_zero() && conn.wire.is_clean_idle() {
        return self.park_conn(conn, abort);
      }
      let read = if handled && can_park {
        match timeout(idle_park_delay, conn.wire.read_packet()).await {
          Ok(Ok(Some(packet))) => Some(packet),
          Ok(Ok(None) | Err(_)) => None,
          Err(_) if conn.wire.is_clean_idle() => return self.park_conn(conn, abort),
          Err(_) => {
            // The idle window closed in the middle of a frame; finish it before
            // the next parking decision instead of dropping its bytes.
            match select(abort.aborted(), conn.wire.read_packet()).await {
              Either::Left(()) => None,
              Either::Right(Ok(Some(packet))) => Some(packet),
              Either::Right(Ok(None) | Err(_)) => None,
            }
          }
        }
      } else {
        match select(abort.aborted(), conn.wire.read_packet()).await {
          Either::Left(()) => None,
          Either::Right(Ok(Some(packet))) => Some(packet),
          Either::Right(Ok(None) | Err(_)) => None,
        }
      };
      let Some((seq, payload)) = read else {
        self.close_conn(conn).await;
        return RunOutcome::Closed;
      };
      handled = true;
      let started = Instant::now();
      match command::dispatch(&mut conn.wire, &mut conn.session, seq, &payload, &abort).await {
        Ok(Control::Continue) => {
          let elapsed = u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX);
          let net_byte = conn
            .wire
            .take_tx_byte()
            .saturating_add(payload.len() as u64);
          conn.session.add_usage(net_byte, 1, elapsed);
        }
        Ok(Control::Close) => {
          self.close_conn(conn).await;
          return RunOutcome::Closed;
        }
        Err(err) => {
          if abort.is_aborted() {
            self.close_conn(conn).await;
            return RunOutcome::Closed;
          }
          let _ = send_error(&mut conn.wire, seq, &err.diag()).await;
          if matches!(err, Error::Io(_) | Error::Proto(_) | Error::Canceled) {
            self.close_conn(conn).await;
            return RunOutcome::Closed;
          }
        }
      }
    }
  }

  async fn resume(
    &self,
    idle: ResumedConn<Self::Idle>,
    abort: AbortToken,
  ) -> CoreResult<Self::Conn, BaseError> {
    let ResumedConn {
      io,
      tls,
      session,
      rx_prefix,
      ..
    } = idle;
    let MariaDbIdle { session, peer, .. } = session;
    let Some(session) = session else {
      return Err(BaseError::Protocol("MariaDB idle session state is gone"));
    };
    if abort.is_aborted() {
      return Err(BaseError::Canceled);
    }
    Ok(MariaDbConn {
      wire: MariaDbWire::with_prefix(MariaDbIo::from_idle(io, tls), peer, &rx_prefix),
      session,
      lease: None,
      id: 0,
    })
  }

  fn try_inline_idle(
    &self,
    slot: &mut Self::Idle,
    rx_buf: &[u8],
    tx_buf: &mut Vec<u8>,
  ) -> InlineOutcome {
    let Ok(header) = PacketHeader::decode(rx_buf) else {
      return InlineOutcome::Unpark;
    };
    let end = header.frame_len();
    let Some(payload) = rx_buf.get(4..end) else {
      return InlineOutcome::Unpark;
    };
    match payload {
      [COM_QUIT] => InlineOutcome::Close,
      [COM_PING] => {
        // The live session variables may already be dehydrated, so the parked
        // copy is the authoritative autocommit bit.
        let status = if slot.autocommit {
          SERVER_STATUS_AUTOCOMMIT
        } else {
          0
        };
        let body = ok_payload(status);
        let reply = PacketHeader {
          payload_len: body.len() as u32,
          sequence_id: header.sequence_id.wrapping_add(1),
        };
        tx_buf.extend_from_slice(&reply.encode());
        tx_buf.extend_from_slice(&body);
        InlineOutcome::Handled { consumed: end }
      }
      _ => InlineOutcome::Unpark,
    }
  }

  fn handle_cancel(&self, _id: u64, _secret: &[u8]) -> bool {
    false
  }
}

/// Rejects one handshake step when the driver began draining the core.
fn ensure_alive(abort: &AbortToken) -> Result<()> {
  if abort.is_aborted() {
    Err(Error::Canceled)
  } else {
    Ok(())
  }
}

/// Reads one exact handshake packet while racing the shutdown token.
async fn read_packet_abort(wire: &mut MariaDbWire, abort: &AbortToken) -> Result<(u8, Vec<u8>)> {
  ensure_alive(abort)?;
  match select(
    abort.aborted(),
    timeout(STARTUP_TIMEOUT, wire.read_packet_exact()),
  )
  .await
  {
    Either::Left(()) => Err(Error::Canceled),
    Either::Right(Err(_)) => Err(Error::Protocol("handshake timed out")),
    Either::Right(Ok(Ok(Some(packet)))) => Ok(packet),
    Either::Right(Ok(Ok(None))) => Err(Error::Protocol("peer closed during handshake")),
    Either::Right(Ok(Err(err))) => Err(err),
  }
}

/// Sends one ERR packet.
async fn send_error(wire: &mut MariaDbWire, seq: u8, diag: &MariaDbDiag) -> Result<()> {
  wire
    .write_packet(&err_payload(diag), seq.wrapping_add(1))
    .await
}

/// Builds the access-denied diagnostic of one rejected login.
fn access_denied(user: &str, host: &str) -> MariaDbDiag {
  MariaDbDiag::new(
    1045,
    "28000",
    format!("Access denied for user '{user}'@'{host}' (using password: YES)"),
  )
}

/// Network tunables a MariaDB core listener starts with.
#[must_use]
pub fn core_cfg() -> CoreCfg {
  CoreCfg::default()
}
