//! Per-core `!Send` SMTP server supporting ports `25`, `465`, and `587`.

use core::{
  cell::RefCell,
  future::Future,
  mem::take,
  net::{IpAddr, SocketAddr},
};
use std::{net::TcpListener as StdTcpListener, rc::Rc};

use hio_buf::BufPool;
use hio_cert::{CertStore, Clock, SharedCfg, StaticCert, SystemClock};
use hio_cert_trait::CertLoader;
#[cfg(any(feature = "recv", feature = "send"))]
use hio_exec::{Either, select, try_spawn_local};
use hio_net::NetCore;
#[cfg(any(feature = "recv", feature = "send"))]
use hio_net::retry_accept;
#[cfg(any(feature = "recv", feature = "send"))]
use hio_sync::{AbortToken, Gate};
use hio_tcp::{TcpListener, TcpStream};
#[cfg(any(feature = "recv", feature = "send"))]
use hio_trait::IoResult;
use hio_trait::{NetStdDriver, TcpDriver};
#[cfg(any(feature = "recv", feature = "send"))]
use log::debug;
use rustls::ServerConfig;

use crate::{
  error::{Result, SmtpError},
  io::{BufferedConn, ConnGuard, ConnLimiter},
  proto::{DEFAULT_MAX_CONN, DEFAULT_MAX_CONN_PER_IP, ServerRole, SmtpServerCfg},
  spi::SmtpDeliverSpi,
};
#[cfg(any(feature = "recv", feature = "send"))]
use crate::{
  proto::{format_ehlo_reply, format_reply_line, is_starttls_allowed, parse_cmd_line},
  session::{bump_bad_cmd, read_cmd_or_reject, stream_data, write_deliver_err},
};
#[cfg(feature = "send")]
use crate::{
  session::{AuthStep, SubmitState, handle_submit_auth, handle_submit_mail, handle_submit_rcpt},
  spi::{SmtpAuthSpi, SubmitMeta},
};
#[cfg(feature = "recv")]
use crate::{
  session::{InboundState, handle_inbound_mail, handle_inbound_rcpt},
  spi::{InboundMeta, SmtpRouteSpi},
};

/// TLS configuration source attached to [`SmtpServer`].
pub enum ServerTlsCfg<L: CertLoader = StaticCert, C: Clock = SystemClock> {
  /// Plaintext only; `STARTTLS` is disabled and port `465` rejects connections.
  None,
  /// Single fixed rustls server configuration.
  Fixed(SharedCfg<ServerConfig>),
  /// Dynamic SNI certificate cache backed by [`CertStore`].
  Store(CertStore<L, C>),
}

impl<L: CertLoader, C: Clock> ServerTlsCfg<L, C> {
  /// Returns whether TLS termination is configured.
  #[inline]
  const fn is_configured(&self) -> bool {
    !matches!(self, Self::None)
  }
}

/// Retries transient listener accept errors via `hio_net::retry_accept`.
#[cfg(any(feature = "recv", feature = "send"))]
async fn accept_step<D: TcpDriver>(
  listener: &TcpListener<D>,
) -> IoResult<(TcpStream<D>, SocketAddr)> {
  loop {
    match listener.accept().await {
      Ok(conn) => return Ok(conn),
      Err(err) => retry_accept(err).await?,
    }
  }
}

/// Accepts connections concurrently on the local `hio_exec` scheduler until `stop` fires.
#[cfg(any(feature = "recv", feature = "send"))]
async fn run_accept_loop<D, F, Fut>(
  listener: TcpListener<D>,
  stop: &AbortToken,
  mut spawn_conn: F,
) -> Result<()>
where
  D: TcpDriver + 'static,
  F: FnMut(TcpStream<D>, SocketAddr) -> Fut,
  Fut: Future<Output = ()> + 'static,
{
  let gate = Rc::new(Gate::new());
  loop {
    match select(stop.aborted(), accept_step(&listener)).await {
      Either::Left(()) => break,
      Either::Right(Ok((stream, peer))) => {
        let Ok(guard) = gate.enter_owned() else {
          break;
        };
        let conn_stop = stop.clone();
        let conn_fut = spawn_conn(stream, peer);
        if let Err(err) = try_spawn_local(async move {
          let _guard = guard;
          let _ = select(conn_stop.aborted(), conn_fut).await;
        }) {
          return Err(SmtpError::Protocol(format!(
            "failed to spawn SMTP connection task for {peer}: {err}"
          )));
        }
      }
      Either::Right(Err(err)) => return Err(SmtpError::Io(err)),
    }
  }
  let _ = listener.close().await;
  let _ = gate.close().await;
  Ok(())
}

/// Per-core `!Send` SMTP server handling inbound MX (`25`) and submission (`465`/`587`).
pub struct SmtpServer<L: CertLoader = StaticCert, C: Clock = SystemClock> {
  cfg: SmtpServerCfg,
  tls: ServerTlsCfg<L, C>,
  pool: Rc<BufPool>,
  conn_limiter: Rc<RefCell<ConnLimiter>>,
}

impl SmtpServer<StaticCert, SystemClock> {
  /// Creates a plaintext-only server configuration.
  pub fn plaintext(cfg: SmtpServerCfg, pool: Rc<BufPool>) -> Self {
    Self {
      cfg,
      tls: ServerTlsCfg::None,
      pool,
      conn_limiter: Rc::new(RefCell::new(ConnLimiter::default())),
    }
  }

  /// Creates a server using one prebuilt rustls [`ServerConfig`].
  pub fn with_fixed_tls(
    cfg: SmtpServerCfg,
    server_cfg: SharedCfg<ServerConfig>,
    pool: Rc<BufPool>,
  ) -> Self {
    Self {
      cfg,
      tls: ServerTlsCfg::Fixed(server_cfg),
      pool,
      conn_limiter: Rc::new(RefCell::new(ConnLimiter::default())),
    }
  }

  /// Adopts a pre-bound standard TCP listener (such as a systemd socket descriptor).
  ///
  /// # Errors
  ///
  /// Propagates backend adoption failures as [`SmtpError::Io`].
  #[inline]
  pub fn from_std_listener<D: TcpDriver + NetStdDriver>(
    core: NetCore<D>,
    listener: StdTcpListener,
  ) -> Result<TcpListener<D>> {
    TcpListener::from_std(core, listener).map_err(SmtpError::from)
  }
}

impl<L: CertLoader, C: Clock> SmtpServer<L, C> {
  /// Creates a server with an explicit TLS configuration source.
  pub fn new(cfg: SmtpServerCfg, tls: ServerTlsCfg<L, C>, pool: Rc<BufPool>) -> Self {
    Self {
      cfg,
      tls,
      pool,
      conn_limiter: Rc::new(RefCell::new(ConnLimiter::default())),
    }
  }

  /// Creates a server backed by a dynamic SNI [`CertStore`].
  pub fn with_cert_store(cfg: SmtpServerCfg, store: CertStore<L, C>, pool: Rc<BufPool>) -> Self {
    Self {
      cfg,
      tls: ServerTlsCfg::Store(store),
      pool,
      conn_limiter: Rc::new(RefCell::new(ConnLimiter::default())),
    }
  }

  fn try_acquire_conn(&self, peer_ip: IpAddr) -> Option<ConnGuard> {
    let max_conn = if self.cfg.max_conn == 0 {
      DEFAULT_MAX_CONN
    } else {
      self.cfg.max_conn
    };
    let max_per_ip = if self.cfg.max_conn_per_ip == 0 {
      DEFAULT_MAX_CONN_PER_IP
    } else {
      self.cfg.max_conn_per_ip
    };
    ConnLimiter::try_acquire(&self.conn_limiter, peer_ip, max_conn, max_per_ip)
  }

  /// Returns the active server configuration.
  #[inline]
  pub fn cfg(&self) -> &SmtpServerCfg {
    &self.cfg
  }

  /// Upgrades `conn` from plaintext to TLS using the configured source.
  async fn upgrade_tls<D: TcpDriver>(&self, conn: &mut BufferedConn<D>) -> Result<()> {
    match &self.tls {
      ServerTlsCfg::None => Err(SmtpError::Protocol("TLS is not configured".to_owned())),
      ServerTlsCfg::Fixed(cfg) => conn.upgrade_server_fixed(cfg).await,
      ServerTlsCfg::Store(store) => conn.upgrade_server_store(store).await,
    }
  }

  /// Accepts and serves inbound MX connections (port `25`) until `stop` fires.
  ///
  /// # Errors
  ///
  /// Returns fatal listener accept failures or role mismatches.
  #[cfg(feature = "recv")]
  pub async fn serve_inbound_listener<D, R, Del>(
    self: Rc<Self>,
    listener: TcpListener<D>,
    route: Rc<R>,
    deliver: Rc<Del>,
    stop: &AbortToken,
  ) -> Result<()>
  where
    D: TcpDriver + 'static,
    R: SmtpRouteSpi + 'static,
    Del: SmtpDeliverSpi<RouteCtx = R::RouteCtx> + 'static,
    L: 'static,
    C: 'static,
  {
    if self.cfg.role != ServerRole::Inbound25 {
      return Err(SmtpError::Protocol(
        "serve_inbound_listener requires ServerRole::Inbound25".to_owned(),
      ));
    }
    run_accept_loop(listener, stop, |stream, peer| {
      let srv = Rc::clone(&self);
      let route = Rc::clone(&route);
      let deliver = Rc::clone(&deliver);
      async move {
        if let Err(err) = srv
          .serve_inbound_conn(stream, peer, route.as_ref(), deliver.as_ref())
          .await
        {
          debug!("inbound SMTP session {peer} ended: {err}");
        }
      }
    })
    .await
  }

  /// Serves a single inbound MX connection (port `25`).
  ///
  /// # Errors
  ///
  /// Returns transport, timeout, protocol, or role mismatch errors.
  #[cfg(feature = "recv")]
  pub async fn serve_inbound_conn<D, R, Del>(
    &self,
    stream: TcpStream<D>,
    peer: SocketAddr,
    route: &R,
    deliver: &Del,
  ) -> Result<()>
  where
    D: TcpDriver,
    R: SmtpRouteSpi,
    Del: SmtpDeliverSpi<RouteCtx = R::RouteCtx>,
  {
    if self.cfg.role != ServerRole::Inbound25 {
      return Err(SmtpError::Protocol(
        "serve_inbound_conn requires ServerRole::Inbound25".to_owned(),
      ));
    }
    let mut conn = BufferedConn::with_limits(
      stream,
      Rc::clone(&self.pool),
      self.cfg.io_timeout,
      self.cfg.session_timeout,
      self.cfg.session_max_byte,
    );
    let Some(_conn_guard) = self.try_acquire_conn(peer.ip()) else {
      let _ = conn
        .write_all(b"421 4.3.2 Too many concurrent connections\r\n")
        .await;
      return Err(SmtpError::Protocol(
        "concurrent connection limit exceeded".to_owned(),
      ));
    };
    let greeting = format_reply_line(220, &format!("{} ESMTP ready", self.cfg.hostname));
    conn.write_all(&greeting).await?;

    let mut state = InboundState::<R::RouteCtx>::new();
    let mut reply_buf = Vec::with_capacity(512);
    let mut line_buf = String::with_capacity(256);
    let mut bad_cmd_cnt: u32 = 0;

    loop {
      reply_buf.clear();
      if !read_cmd_or_reject(&mut conn, &mut line_buf).await? {
        break;
      }

      let mut should_quit = false;
      let mut do_starttls = false;
      let mut do_data = false;

      loop {
        match parse_cmd_line(&line_buf) {
          None => {
            reply_buf.extend_from_slice(b"500 5.5.2 Empty command\r\n");
            if bump_bad_cmd(&mut bad_cmd_cnt, self.cfg.max_bad_cmd, &mut reply_buf) {
              should_quit = true;
              break;
            }
          }
          Some((verb, arg)) => match verb.as_str() {
            "EHLO" => {
              if arg.is_empty() {
                reply_buf.extend_from_slice(b"501 5.5.4 EHLO requires domain argument\r\n");
                if bump_bad_cmd(&mut bad_cmd_cnt, self.cfg.max_bad_cmd, &mut reply_buf) {
                  should_quit = true;
                  break;
                }
              } else {
                bad_cmd_cnt = 0;
                state.ehlo = Some(arg.to_owned());
                let reply = format_ehlo_reply(&self.cfg, conn.is_tls(), self.tls.is_configured());
                reply_buf.extend_from_slice(&reply);
              }
            }
            "HELO" => {
              if arg.is_empty() {
                reply_buf.extend_from_slice(b"501 5.5.4 HELO requires domain argument\r\n");
                if bump_bad_cmd(&mut bad_cmd_cnt, self.cfg.max_bad_cmd, &mut reply_buf) {
                  should_quit = true;
                  break;
                }
              } else {
                bad_cmd_cnt = 0;
                state.ehlo = Some(arg.to_owned());
                let reply = format_reply_line(250, &self.cfg.hostname);
                reply_buf.extend_from_slice(&reply);
              }
            }
            "STARTTLS" => {
              if !is_starttls_allowed(&self.cfg, conn.is_tls(), self.tls.is_configured()) {
                reply_buf.extend_from_slice(b"454 4.7.0 TLS not available\r\n");
                if bump_bad_cmd(&mut bad_cmd_cnt, self.cfg.max_bad_cmd, &mut reply_buf) {
                  should_quit = true;
                  break;
                }
              } else if !arg.is_empty() {
                reply_buf.extend_from_slice(b"501 5.5.4 Syntax error in STARTTLS\r\n");
                if bump_bad_cmd(&mut bad_cmd_cnt, self.cfg.max_bad_cmd, &mut reply_buf) {
                  should_quit = true;
                  break;
                }
              } else if conn.has_buffered_byte() {
                reply_buf.extend_from_slice(b"501 5.5.2 Unexpected pipelined data\r\n");
                should_quit = true;
                break;
              } else {
                bad_cmd_cnt = 0;
                reply_buf.extend_from_slice(b"220 2.0.0 Ready to start TLS\r\n");
                do_starttls = true;
                break;
              }
            }
            "AUTH" => {
              reply_buf.extend_from_slice(b"502 5.5.1 Command not implemented\r\n");
              if bump_bad_cmd(&mut bad_cmd_cnt, self.cfg.max_bad_cmd, &mut reply_buf) {
                should_quit = true;
                break;
              }
            }
            "MAIL" => {
              if handle_inbound_mail(&self.cfg, peer, arg, &mut state, route, &mut reply_buf).await
              {
                bad_cmd_cnt = 0;
              } else if bump_bad_cmd(&mut bad_cmd_cnt, self.cfg.max_bad_cmd, &mut reply_buf) {
                should_quit = true;
                break;
              }
            }
            "RCPT" => {
              if handle_inbound_rcpt(&self.cfg, peer, arg, &mut state, route, &mut reply_buf).await
              {
                bad_cmd_cnt = 0;
              } else if bump_bad_cmd(&mut bad_cmd_cnt, self.cfg.max_bad_cmd, &mut reply_buf) {
                should_quit = true;
                break;
              }
            }
            "DATA" => {
              if state.sender.is_none() || state.rcpt_li.is_empty() {
                reply_buf.extend_from_slice(b"503 5.5.1 Need MAIL and RCPT commands\r\n");
                if bump_bad_cmd(&mut bad_cmd_cnt, self.cfg.max_bad_cmd, &mut reply_buf) {
                  should_quit = true;
                  break;
                }
              } else {
                bad_cmd_cnt = 0;
                do_data = true;
                break;
              }
            }
            "RSET" => {
              bad_cmd_cnt = 0;
              state.reset_tx();
              reply_buf.extend_from_slice(b"250 2.0.0 OK\r\n");
            }
            "NOOP" => {
              bad_cmd_cnt = 0;
              reply_buf.extend_from_slice(b"250 2.0.0 OK\r\n");
            }
            "QUIT" => {
              reply_buf.extend_from_slice(b"221 2.0.0 Bye\r\n");
              should_quit = true;
              break;
            }
            _ => {
              reply_buf.extend_from_slice(b"500 5.5.1 Command not recognized\r\n");
              if bump_bad_cmd(&mut bad_cmd_cnt, self.cfg.max_bad_cmd, &mut reply_buf) {
                should_quit = true;
                break;
              }
            }
          },
        }
        if !conn.has_buffered_line() || !read_cmd_or_reject(&mut conn, &mut line_buf).await? {
          break;
        }
      }

      if !reply_buf.is_empty() {
        conn.write_all(&reply_buf).await?;
        reply_buf.clear();
      }
      if do_starttls {
        self.upgrade_tls(&mut conn).await?;
        state.reset_all();
        continue;
      }
      if do_data {
        let meta = InboundMeta {
          peer,
          ehlo: state.ehlo.clone().unwrap_or_default(),
          sender: state.sender.take().unwrap_or_default(),
          rcpt_li: take(&mut state.rcpt_li),
          tls_used: conn.is_tls(),
        };
        match deliver.begin_inbound(&meta).await {
          Ok(tx) => {
            stream_data(&mut conn, deliver, tx, self.cfg.max_msg_byte).await?;
          }
          Err(err) => {
            write_deliver_err(&mut conn, deliver, &err).await?;
          }
        }
        state.reset_tx();
      }
      if should_quit {
        break;
      }
    }
    Ok(())
  }

  /// Accepts and serves authenticated submission connections (`465`/`587`) until `stop` fires.
  ///
  /// # Errors
  ///
  /// Returns fatal listener accept failures or role mismatches.
  #[cfg(feature = "send")]
  pub async fn serve_submit_listener<D, A, Del>(
    self: Rc<Self>,
    listener: TcpListener<D>,
    auth: Rc<A>,
    deliver: Rc<Del>,
    stop: &AbortToken,
  ) -> Result<()>
  where
    D: TcpDriver + 'static,
    A: SmtpAuthSpi + 'static,
    Del: SmtpDeliverSpi<Principal = A::Principal> + 'static,
    L: 'static,
    C: 'static,
  {
    if !matches!(self.cfg.role, ServerRole::Submit465 | ServerRole::Submit587) {
      return Err(SmtpError::Protocol(
        "serve_submit_listener requires Submit465 or Submit587".to_owned(),
      ));
    }
    run_accept_loop(listener, stop, |stream, peer| {
      let srv = Rc::clone(&self);
      let auth = Rc::clone(&auth);
      let deliver = Rc::clone(&deliver);
      async move {
        if let Err(err) = srv
          .serve_submit_conn(stream, peer, auth.as_ref(), deliver.as_ref())
          .await
        {
          debug!("submission SMTP session {peer} ended: {err}");
        }
      }
    })
    .await
  }

  /// Serves a single authenticated submission connection (`465` or `587`).
  ///
  /// # Errors
  ///
  /// Returns transport, TLS, timeout, protocol, or role mismatch errors.
  #[cfg(feature = "send")]
  pub async fn serve_submit_conn<D, A, Del>(
    &self,
    stream: TcpStream<D>,
    peer: SocketAddr,
    auth: &A,
    deliver: &Del,
  ) -> Result<()>
  where
    D: TcpDriver,
    A: SmtpAuthSpi,
    Del: SmtpDeliverSpi<Principal = A::Principal>,
  {
    if !matches!(self.cfg.role, ServerRole::Submit465 | ServerRole::Submit587) {
      return Err(SmtpError::Protocol(
        "serve_submit_conn requires Submit465 or Submit587".to_owned(),
      ));
    }
    let mut conn = BufferedConn::with_limits(
      stream,
      Rc::clone(&self.pool),
      self.cfg.io_timeout,
      self.cfg.session_timeout,
      self.cfg.session_max_byte,
    );
    let Some(_conn_guard) = self.try_acquire_conn(peer.ip()) else {
      let _ = conn
        .write_all(b"421 4.3.2 Too many concurrent connections\r\n")
        .await;
      return Err(SmtpError::Protocol(
        "concurrent connection limit exceeded".to_owned(),
      ));
    };
    if self.cfg.role == ServerRole::Submit465 {
      if !self.tls.is_configured() {
        return Err(SmtpError::Protocol(
          "implicit TLS configuration required for port 465".to_owned(),
        ));
      }
      self.upgrade_tls(&mut conn).await?;
    }

    let greeting = format_reply_line(220, &format!("{} ESMTP ready", self.cfg.hostname));
    conn.write_all(&greeting).await?;

    let mut state = SubmitState::<A::Principal>::new(peer);
    let mut reply_buf = Vec::with_capacity(512);
    let mut line_buf = String::with_capacity(256);
    let mut bad_cmd_cnt: u32 = 0;

    loop {
      reply_buf.clear();
      if !read_cmd_or_reject(&mut conn, &mut line_buf).await? {
        break;
      }

      let mut should_quit = false;
      let mut do_starttls = false;
      let mut do_data = false;

      loop {
        match parse_cmd_line(&line_buf) {
          None => {
            reply_buf.extend_from_slice(b"500 5.5.2 Empty command\r\n");
            if bump_bad_cmd(&mut bad_cmd_cnt, self.cfg.max_bad_cmd, &mut reply_buf) {
              should_quit = true;
              break;
            }
          }
          Some((verb, arg)) => match verb.as_str() {
            "EHLO" => {
              if arg.is_empty() {
                reply_buf.extend_from_slice(b"501 5.5.4 EHLO requires domain argument\r\n");
                if bump_bad_cmd(&mut bad_cmd_cnt, self.cfg.max_bad_cmd, &mut reply_buf) {
                  should_quit = true;
                  break;
                }
              } else {
                bad_cmd_cnt = 0;
                state.ehlo = Some(arg.to_owned());
                let reply = format_ehlo_reply(&self.cfg, conn.is_tls(), self.tls.is_configured());
                reply_buf.extend_from_slice(&reply);
              }
            }
            "HELO" => {
              if arg.is_empty() {
                reply_buf.extend_from_slice(b"501 5.5.4 HELO requires domain argument\r\n");
                if bump_bad_cmd(&mut bad_cmd_cnt, self.cfg.max_bad_cmd, &mut reply_buf) {
                  should_quit = true;
                  break;
                }
              } else {
                bad_cmd_cnt = 0;
                state.ehlo = Some(arg.to_owned());
                let reply = format_reply_line(250, &self.cfg.hostname);
                reply_buf.extend_from_slice(&reply);
              }
            }
            "STARTTLS" => {
              if !is_starttls_allowed(&self.cfg, conn.is_tls(), self.tls.is_configured()) {
                reply_buf.extend_from_slice(b"502 5.5.1 TLS already active or unavailable\r\n");
                if bump_bad_cmd(&mut bad_cmd_cnt, self.cfg.max_bad_cmd, &mut reply_buf) {
                  should_quit = true;
                  break;
                }
              } else if !arg.is_empty() {
                reply_buf.extend_from_slice(b"501 5.5.4 Syntax error in STARTTLS\r\n");
                if bump_bad_cmd(&mut bad_cmd_cnt, self.cfg.max_bad_cmd, &mut reply_buf) {
                  should_quit = true;
                  break;
                }
              } else if conn.has_buffered_byte() {
                reply_buf.extend_from_slice(b"501 5.5.2 Unexpected pipelined data\r\n");
                should_quit = true;
                break;
              } else {
                bad_cmd_cnt = 0;
                reply_buf.extend_from_slice(b"220 2.0.0 Ready to start TLS\r\n");
                do_starttls = true;
                break;
              }
            }
            "AUTH" => {
              if !reply_buf.is_empty() {
                conn.write_all(&reply_buf).await?;
                reply_buf.clear();
              }
              if conn.has_buffered_byte() {
                reply_buf.extend_from_slice(b"501 5.5.2 Pipelining not permitted with AUTH\r\n");
                should_quit = true;
                break;
              }
              match handle_submit_auth(&self.cfg, arg, &mut conn, &mut state, auth, &mut reply_buf)
                .await?
              {
                AuthStep::Accepted => {
                  bad_cmd_cnt = 0;
                }
                AuthStep::Rejected { syntax_err } => {
                  if syntax_err
                    && bump_bad_cmd(&mut bad_cmd_cnt, self.cfg.max_bad_cmd, &mut reply_buf)
                  {
                    should_quit = true;
                    break;
                  }
                }
                AuthStep::CloseSession => {
                  should_quit = true;
                  break;
                }
              }
            }
            "MAIL" => {
              if handle_submit_mail(
                &self.cfg,
                arg,
                conn.is_tls(),
                &mut state,
                deliver,
                &mut reply_buf,
              )
              .await
              {
                bad_cmd_cnt = 0;
              } else if bump_bad_cmd(&mut bad_cmd_cnt, self.cfg.max_bad_cmd, &mut reply_buf) {
                should_quit = true;
                break;
              }
            }
            "RCPT" => {
              if handle_submit_rcpt(&self.cfg, arg, conn.is_tls(), &mut state, &mut reply_buf) {
                bad_cmd_cnt = 0;
              } else if bump_bad_cmd(&mut bad_cmd_cnt, self.cfg.max_bad_cmd, &mut reply_buf) {
                should_quit = true;
                break;
              }
            }
            "DATA" => {
              if !conn.is_tls() {
                reply_buf.extend_from_slice(b"530 5.7.0 Must issue a STARTTLS command first\r\n");
                if bump_bad_cmd(&mut bad_cmd_cnt, self.cfg.max_bad_cmd, &mut reply_buf) {
                  should_quit = true;
                  break;
                }
              } else if state.principal.is_none() {
                reply_buf.extend_from_slice(b"530 5.7.0 Authentication required\r\n");
                if bump_bad_cmd(&mut bad_cmd_cnt, self.cfg.max_bad_cmd, &mut reply_buf) {
                  should_quit = true;
                  break;
                }
              } else if state.sender.is_none() || state.rcpt_li.is_empty() {
                reply_buf.extend_from_slice(b"503 5.5.1 Need MAIL and RCPT commands\r\n");
                if bump_bad_cmd(&mut bad_cmd_cnt, self.cfg.max_bad_cmd, &mut reply_buf) {
                  should_quit = true;
                  break;
                }
              } else {
                bad_cmd_cnt = 0;
                do_data = true;
                break;
              }
            }
            "RSET" => {
              bad_cmd_cnt = 0;
              state.reset_tx();
              reply_buf.extend_from_slice(b"250 2.0.0 OK\r\n");
            }
            "NOOP" => {
              bad_cmd_cnt = 0;
              reply_buf.extend_from_slice(b"250 2.0.0 OK\r\n");
            }
            "QUIT" => {
              reply_buf.extend_from_slice(b"221 2.0.0 Bye\r\n");
              should_quit = true;
              break;
            }
            _ => {
              reply_buf.extend_from_slice(b"500 5.5.1 Command not recognized\r\n");
              if bump_bad_cmd(&mut bad_cmd_cnt, self.cfg.max_bad_cmd, &mut reply_buf) {
                should_quit = true;
                break;
              }
            }
          },
        }
        if !conn.has_buffered_line() || !read_cmd_or_reject(&mut conn, &mut line_buf).await? {
          break;
        }
      }

      if !reply_buf.is_empty() {
        conn.write_all(&reply_buf).await?;
        reply_buf.clear();
      }
      if do_starttls {
        self.upgrade_tls(&mut conn).await?;
        state.reset_all();
        continue;
      }
      if do_data {
        let Some(principal) = state.principal.take() else {
          conn
            .write_all(b"530 5.7.0 Authentication required\r\n")
            .await?;
          continue;
        };
        let meta = SubmitMeta {
          peer,
          ehlo: state.ehlo.clone().unwrap_or_default(),
          principal,
          sender: state.sender.take().unwrap_or_default(),
          rcpt_li: take(&mut state.rcpt_li),
          tls_used: conn.is_tls(),
        };
        let tx_res = deliver.begin_submit(&meta).await;
        // Restore principal so subsequent transactions on the same session remain authenticated.
        state.principal = Some(meta.principal);
        match tx_res {
          Ok(tx) => {
            stream_data(&mut conn, deliver, tx, self.cfg.max_msg_byte).await?;
          }
          Err(err) => {
            write_deliver_err(&mut conn, deliver, &err).await?;
          }
        }
        state.reset_tx();
      }
      if should_quit {
        break;
      }
    }
    Ok(())
  }
}
