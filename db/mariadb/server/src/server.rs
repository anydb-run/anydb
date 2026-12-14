//! Per-core MariaDB listener over the shared `anydb_net` driver.

use core::{
  cell::{Cell, RefCell},
  result::Result as CoreResult,
  str::from_utf8,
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
  CLIENT_SSL, COM_BINLOG_DUMP, COM_INIT_DB, COM_PING, COM_QUERY, COM_QUIT, COM_REGISTER_SLAVE,
  COM_STMT_EXECUTE, COM_STMT_PREPARE, HandshakeResponse41, HandshakeV10, PacketHeader,
  SERVER_CAPABILITY, SERVER_STATUS_AUTOCOMMIT, SERVER_VERSION, SSL_REQUEST_LEN, SslRequest,
  caching_sha2_password, verify_credential,
};
use anydb_net::{CoreCfg, IdleTransport, IoStream, SessionIdentityTable, TlsAcceptorSlot};
use anydb_usage::UsageSender;
use getrandom::fill as fill_random;
use hio::{Either, select, sync::AbortToken, time::timeout};
use hipstr::LocalHipStr;
use ihash::{HashMap, HashMapExt};

use crate::{
  auth::MariaDbAuthPlane,
  command::{self, Control},
  engine::{COMMAND_QUERY, COMMAND_SLEEP, MariaDbEngine},
  error::{Error, Result},
  hook::MariaDbHook,
  host::{TENANT_ATTR, connect_attr},
  idle::MariaDbIdle,
  module::repl::spawn_core_driver,
  session::MariaDbSession,
  wire::{
    MariaDbWire, STARTUP_TIMEOUT, auth_switch_payload, ensure_alive, err_payload, ok_payload,
    read_packet_abort,
  },
};

/// Lazy engine constructor of one listener.
type EngineFactory<B> = fn() -> Option<MariaDbEngine<B>>;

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
  /// Interned authenticated identities shared by every parked session.
  identities: Rc<SessionIdentityTable>,
  /// Delay before a parked connection enters deep dehydration.
  deep_idle: Duration,
  /// Counter of deep dehydrations performed by this listener.
  deep_dehydrate_cnt: Rc<Cell<u64>>,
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
      identities: Rc::new(SessionIdentityTable::new()),
      deep_idle: CoreCfg::default().deep_idle,
      deep_dehydrate_cnt: Rc::new(Cell::new(0)),
    }
  }

  /// Sets the delay before a parked connection is deep dehydrated.
  #[must_use]
  pub fn with_deep_idle(mut self, deep_idle: Duration) -> Self {
    self.deep_idle = deep_idle;
    self
  }

  /// Number of distinct identities interned for parked sessions.
  #[must_use]
  pub fn identity_cnt(&self) -> usize {
    self.identities.len()
  }

  /// Shared identity table used by parked sessions.
  #[must_use]
  pub fn identity_table(&self) -> Rc<SessionIdentityTable> {
    Rc::clone(&self.identities)
  }

  /// Number of parked sessions that released their boxed session state.
  #[must_use]
  pub fn deep_dehydrate_cnt(&self) -> u64 {
    self.deep_dehydrate_cnt.get()
  }

  /// Shared deep-dehydration counter observed by the listener.
  #[must_use]
  pub fn deep_dehydrate_counter(&self) -> Rc<Cell<u64>> {
    Rc::clone(&self.deep_dehydrate_cnt)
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

  /// Prepares the per-core inbound replication driver over `engine`.
  ///
  /// Replication is demand driven: the applier pump spawns when a `START
  /// SLAVE` marks the durable slot row as running, so an idle core holds no
  /// applier task and wakes no timer. Listener start still calls this once per
  /// worker core to keep the module bootstrap explicit.
  pub fn spawn_replication_driver(engine: Rc<MariaDbEngine<B>>) {
    spawn_core_driver(engine);
  }

  /// Builds the driver hook that releases parked connection slots.
  #[must_use]
  pub fn hook(&self) -> MariaDbHook<B> {
    MariaDbHook {
      auth: Rc::clone(&self.auth),
      guard: Rc::clone(&self.guard),
      engine: RefCell::new(None),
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
      MariaDbWire::new(IoStream::Tls(tls), peer)
    } else {
      MariaDbWire::new(IoStream::Tcp(stream), peer)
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
      wire = MariaDbWire::new(IoStream::Tls(tls), peer);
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
        self.record_aborted_connect();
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
          self.record_aborted_connect();
          let diag = access_denied(&username, peer_host.as_deref().unwrap_or(""));
          let _ = send_error(&mut wire, seq, &diag).await;
          return Err(Error::Auth);
        }
      } else {
        // A plaintext peer cannot be asked for the password; reject it instead
        // of sending the full-auth request in the clear.
        self.record_aborted_connect();
        let diag = access_denied(&username, peer_host.as_deref().unwrap_or(""));
        let _ = send_error(&mut wire, seq, &diag).await;
        return Err(Error::Auth);
      }
    } else if !verify_credential(&login.credential, &scramble, &client_response) {
      self.record_aborted_connect();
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
        self.record_aborted_connect();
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
      wire: wire.into_framed()?,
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

  /// Counts one failed handshake or authentication attempt.
  fn record_aborted_connect(&self) {
    if let Ok(engine) = self.engine() {
      engine.status().inc_aborted_connect();
    }
  }

  /// Releases the reserved slot of one closed connection.
  ///
  /// `aborted` marks a client that dropped the transport without `COM_QUIT`;
  /// it feeds the `Aborted_clients` status counter.
  async fn close_conn(&self, mut conn: MariaDbConn<B>, aborted: bool) {
    conn.session.flush_usage();
    if aborted {
      conn.session.record_aborted_client();
    }
    conn.session.unregister_process();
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
    let identity = self.identities.intern_ref(&conn.session.identity);
    let Ok(idle) = conn.wire.into_idle() else {
      return RunOutcome::Closed;
    };
    let deep_delay_ms = u64::try_from(self.deep_idle.as_millis()).unwrap_or(u64::MAX);
    RunOutcome::Idle(Box::new(IdleParkReq {
      io: idle.io,
      tls: idle.tls,
      abort,
      session: MariaDbIdle::new(
        conn.session,
        peer,
        identity,
        Rc::clone(&self.deep_dehydrate_cnt),
      ),
      deep_delay_ms,
    }))
  }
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
        self.close_conn(conn, false).await;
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
        self.close_conn(conn, !abort.is_aborted()).await;
        return RunOutcome::Closed;
      };
      handled = true;
      let started = Instant::now();
      let (label, info) = command_head(&payload, &conn.session);
      conn.session.process_begin(label, info);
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
          conn.session.process_end();
          self.close_conn(conn, false).await;
          return RunOutcome::Closed;
        }
        Err(err) => {
          if abort.is_aborted() {
            self.close_conn(conn, false).await;
            return RunOutcome::Closed;
          }
          let _ = send_error(&mut conn.wire, seq, &err.diag()).await;
          if matches!(err, Error::Io(_) | Error::Proto(_) | Error::Canceled) {
            self.close_conn(conn, true).await;
            return RunOutcome::Closed;
          }
        }
      }
      conn.session.process_end();
      if label == COMMAND_QUERY && started.elapsed().as_secs_f64() > conn.session.long_query_secs()
      {
        conn.session.record_slow_query();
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
    let MariaDbIdle {
      mut session,
      identity,
      overlay,
      peer,
      peer_host,
      deprecate_eof,
      ..
    } = session;
    let mut session = match session.take() {
      Some(session) => session,
      None => {
        let usage_sink = self.usage.as_ref().map(UsageSender::sink);
        let mut rebuilt = Box::new(MariaDbSession::<B>::with_backend(
          (*identity).clone(),
          self.node_id,
          usage_sink,
        ));
        rebuilt.client_deprecate_eof = deprecate_eof;
        rebuilt.peer_host = peer_host;
        rebuilt.engine = Some(self.engine()?);
        rebuilt
      }
    };
    if let Some(payload) = overlay {
      session
        .restore_overlay(&payload)
        .map_err(|_| BaseError::Protocol("corrupt MariaDB idle overlay"))?;
    };
    if abort.is_aborted() {
      return Err(BaseError::Canceled);
    }
    let pool = hio::current_net_core().shared_pool();
    let io = IoStream::from_idle(IdleTransport { io, tls, pool });
    Ok(MariaDbConn {
      wire: MariaDbWire::with_prefix(io, peer, &rx_prefix),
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

/// Command label and statement text of one dispatched frame.
///
/// The observation sits at the dispatch boundary instead of `exec::run`, so
/// `SHOW`, `CALL` and cooperative `SELECT` statement text reaches the process
/// registry even though those statements never pass through `exec::run`.
fn command_head<B: KvClient>(
  payload: &[u8],
  session: &MariaDbSession<B>,
) -> (&'static str, Option<String>) {
  let head = payload.first();
  let info = match head {
    Some(&COM_QUERY) | Some(&COM_STMT_PREPARE) => payload
      .get(1..)
      .and_then(|raw| from_utf8(raw).ok())
      .map(str::to_owned),
    Some(&COM_STMT_EXECUTE) => payload
      .get(1..5)
      .map(|raw| u32::from_le_bytes([raw[0], raw[1], raw[2], raw[3]]))
      .and_then(|id| session.prepared(id))
      .and_then(|prepared| from_utf8(&prepared.sql).ok())
      .map(str::to_owned),
    _ => None,
  };
  let label = match head {
    Some(&COM_PING) => "Ping",
    Some(&COM_QUIT) => "Quit",
    Some(&COM_INIT_DB) => "Init DB",
    Some(&COM_BINLOG_DUMP) => "Binlog Dump",
    Some(&COM_REGISTER_SLAVE) => "Register Slave",
    Some(&COM_STMT_PREPARE) => "Prepare",
    Some(&COM_STMT_EXECUTE) => "Execute",
    Some(_) => COMMAND_QUERY,
    None => COMMAND_SLEEP,
  };
  (label, info)
}

/// Network tunables a MariaDB core listener starts with.
#[must_use]
pub fn core_cfg() -> CoreCfg {
  CoreCfg::default()
}

mod lease;

pub(crate) use lease::{REPL_LEASE_TTL_MS, release_replica_lease, renew_replica_lease};
