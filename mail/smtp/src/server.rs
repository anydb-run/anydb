//! Per-core `!Send` SMTP server supporting ports `25`, `465`, and `587`.

use core::mem::take;
use std::{
  net::{SocketAddr, TcpListener as StdTcpListener},
  rc::Rc,
};

use hio_buf::BufPool;
use hio_cert::{CertStore, Clock, SharedCfg, StaticCert, SystemClock};
use hio_cert_trait::CertLoader;
use hio_exec::{Either, select};
use hio_net::NetCore;
use hio_sync::AbortToken;
use hio_tcp::{TcpListener, TcpStream};
use hio_trait::{NetStdDriver, TcpDriver};
use log::debug;
use rustls::ServerConfig;

use crate::{
  error::{Result, SmtpError},
  io::BufferedConn,
  proto::{
    ServerRole, SmtpServerCfg, format_ehlo_reply, format_reply_line, is_starttls_allowed,
    parse_cmd_line, sanitize_reply_msg,
  },
  session::stream_data,
  spi::SmtpDeliverSpi,
};
#[cfg(feature = "recv")]
use crate::{
  session::{InboundState, handle_inbound_mail, handle_inbound_rcpt},
  spi::{InboundMeta, SmtpRouteSpi},
};
#[cfg(feature = "send")]
use crate::{
  session::{SubmitState, handle_submit_auth, handle_submit_mail, handle_submit_rcpt},
  spi::{SmtpAuthSpi, SubmitMeta},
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

/// Per-core `!Send` SMTP server handling inbound MX (`25`) and submission (`465`/`587`).
pub struct SmtpServer<L: CertLoader = StaticCert, C: Clock = SystemClock> {
  cfg: SmtpServerCfg,
  tls: ServerTlsCfg<L, C>,
  pool: Rc<BufPool>,
}

impl SmtpServer<StaticCert, SystemClock> {
  /// Creates a plaintext-only server configuration.
  pub fn plaintext(cfg: SmtpServerCfg, pool: Rc<BufPool>) -> Self {
    Self {
      cfg,
      tls: ServerTlsCfg::None,
      pool,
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
    Self { cfg, tls, pool }
  }

  /// Creates a server backed by a dynamic SNI [`CertStore`].
  pub fn with_cert_store(cfg: SmtpServerCfg, store: CertStore<L, C>, pool: Rc<BufPool>) -> Self {
    Self {
      cfg,
      tls: ServerTlsCfg::Store(store),
      pool,
    }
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
    &self,
    listener: TcpListener<D>,
    route: &R,
    deliver: &Del,
    stop: &AbortToken,
  ) -> Result<()>
  where
    D: TcpDriver,
    R: SmtpRouteSpi,
    Del: SmtpDeliverSpi<RouteCtx = R::RouteCtx>,
  {
    if self.cfg.role != ServerRole::Inbound25 {
      return Err(SmtpError::Protocol(
        "serve_inbound_listener requires ServerRole::Inbound25".to_owned(),
      ));
    }
    loop {
      if stop.is_aborted() {
        return Ok(());
      }
      let (stream, peer) = match select(stop.aborted(), listener.accept()).await {
        Either::Left(_) => return Ok(()),
        Either::Right(res) => res?,
      };
      if let Err(err) = self.serve_inbound_conn(stream, peer, route, deliver).await {
        debug!("inbound SMTP session {peer} ended: {err}");
      }
    }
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
    let mut conn = BufferedConn::plain(stream, Rc::clone(&self.pool), self.cfg.io_timeout);
    let greeting = format_reply_line(220, &format!("{} ESMTP ready", self.cfg.hostname));
    conn.write_all(&greeting).await?;

    let mut state = InboundState::<R::RouteCtx>::new();
    let mut reply_buf = Vec::with_capacity(512);
    let mut line_buf = String::with_capacity(256);

    loop {
      reply_buf.clear();
      if !conn.read_cmd_line_into(&mut line_buf).await? {
        break;
      }

      let mut should_quit = false;
      let mut do_starttls = false;
      let mut do_data = false;

      loop {
        match parse_cmd_line(&line_buf) {
          None => {
            reply_buf.extend_from_slice(b"500 5.5.2 Empty command\r\n");
          }
          Some((verb, arg)) => match verb.as_str() {
            "EHLO" => {
              if arg.is_empty() {
                reply_buf.extend_from_slice(b"501 5.5.4 EHLO requires domain argument\r\n");
              } else {
                state.ehlo = Some(arg.to_owned());
                let reply = format_ehlo_reply(&self.cfg, conn.is_tls(), self.tls.is_configured());
                reply_buf.extend_from_slice(&reply);
              }
            }
            "HELO" => {
              if arg.is_empty() {
                reply_buf.extend_from_slice(b"501 5.5.4 HELO requires domain argument\r\n");
              } else {
                state.ehlo = Some(arg.to_owned());
                let reply = format_reply_line(250, &self.cfg.hostname);
                reply_buf.extend_from_slice(&reply);
              }
            }
            "STARTTLS" => {
              if !is_starttls_allowed(&self.cfg, conn.is_tls(), self.tls.is_configured()) {
                reply_buf.extend_from_slice(b"454 4.7.0 TLS not available\r\n");
              } else if !arg.is_empty() {
                reply_buf.extend_from_slice(b"501 5.5.4 Syntax error in STARTTLS\r\n");
              } else if conn.has_buffered_byte() {
                reply_buf.extend_from_slice(b"501 5.5.2 Unexpected pipelined data\r\n");
              } else {
                reply_buf.extend_from_slice(b"220 2.0.0 Ready to start TLS\r\n");
                do_starttls = true;
                break;
              }
            }
            "AUTH" => {
              reply_buf.extend_from_slice(b"502 5.5.1 Command not implemented\r\n");
            }
            "MAIL" => {
              handle_inbound_mail(&self.cfg, peer, arg, &mut state, route, &mut reply_buf).await;
            }
            "RCPT" => {
              handle_inbound_rcpt(&self.cfg, peer, arg, &mut state, route, &mut reply_buf).await;
            }
            "DATA" => {
              if state.sender.is_none() || state.rcpt_li.is_empty() {
                reply_buf.extend_from_slice(b"503 5.5.1 Need MAIL and RCPT commands\r\n");
              } else {
                do_data = true;
                break;
              }
            }
            "RSET" => {
              state.reset_tx();
              reply_buf.extend_from_slice(b"250 2.0.0 OK\r\n");
            }
            "NOOP" => {
              reply_buf.extend_from_slice(b"250 2.0.0 OK\r\n");
            }
            "QUIT" => {
              reply_buf.extend_from_slice(b"221 2.0.0 Bye\r\n");
              should_quit = true;
              break;
            }
            _ => {
              reply_buf.extend_from_slice(b"500 5.5.1 Command not recognized\r\n");
            }
          },
        }
        if !conn.has_buffered_line() || !conn.read_cmd_line_into(&mut line_buf).await? {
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
            let reply = format_reply_line(
              451,
              &format!("4.3.0 {}", sanitize_reply_msg(&err.to_string())),
            );
            conn.write_all(&reply).await?;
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
    &self,
    listener: TcpListener<D>,
    auth: &A,
    deliver: &Del,
    stop: &AbortToken,
  ) -> Result<()>
  where
    D: TcpDriver,
    A: SmtpAuthSpi,
    Del: SmtpDeliverSpi<Principal = A::Principal>,
  {
    if !matches!(self.cfg.role, ServerRole::Submit465 | ServerRole::Submit587) {
      return Err(SmtpError::Protocol(
        "serve_submit_listener requires Submit465 or Submit587".to_owned(),
      ));
    }
    loop {
      if stop.is_aborted() {
        return Ok(());
      }
      let (stream, peer) = match select(stop.aborted(), listener.accept()).await {
        Either::Left(_) => return Ok(()),
        Either::Right(res) => res?,
      };
      if let Err(err) = self.serve_submit_conn(stream, peer, auth, deliver).await {
        debug!("submission SMTP session {peer} ended: {err}");
      }
    }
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
    let mut conn = BufferedConn::plain(stream, Rc::clone(&self.pool), self.cfg.io_timeout);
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

    let mut state = SubmitState::<A::Principal>::new();
    let mut reply_buf = Vec::with_capacity(512);
    let mut line_buf = String::with_capacity(256);

    loop {
      reply_buf.clear();
      if !conn.read_cmd_line_into(&mut line_buf).await? {
        break;
      }

      let mut should_quit = false;
      let mut do_starttls = false;
      let mut do_data = false;

      loop {
        match parse_cmd_line(&line_buf) {
          None => {
            reply_buf.extend_from_slice(b"500 5.5.2 Empty command\r\n");
          }
          Some((verb, arg)) => match verb.as_str() {
            "EHLO" => {
              if arg.is_empty() {
                reply_buf.extend_from_slice(b"501 5.5.4 EHLO requires domain argument\r\n");
              } else {
                state.ehlo = Some(arg.to_owned());
                let reply = format_ehlo_reply(&self.cfg, conn.is_tls(), self.tls.is_configured());
                reply_buf.extend_from_slice(&reply);
              }
            }
            "HELO" => {
              if arg.is_empty() {
                reply_buf.extend_from_slice(b"501 5.5.4 HELO requires domain argument\r\n");
              } else {
                state.ehlo = Some(arg.to_owned());
                let reply = format_reply_line(250, &self.cfg.hostname);
                reply_buf.extend_from_slice(&reply);
              }
            }
            "STARTTLS" => {
              if !is_starttls_allowed(&self.cfg, conn.is_tls(), self.tls.is_configured()) {
                reply_buf.extend_from_slice(b"502 5.5.1 TLS already active or unavailable\r\n");
              } else if !arg.is_empty() {
                reply_buf.extend_from_slice(b"501 5.5.4 Syntax error in STARTTLS\r\n");
              } else if conn.has_buffered_byte() {
                reply_buf.extend_from_slice(b"501 5.5.2 Unexpected pipelined data\r\n");
              } else {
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
              handle_submit_auth(&self.cfg, arg, &mut conn, &mut state, auth, &mut reply_buf)
                .await?;
            }
            "MAIL" => {
              handle_submit_mail(&self.cfg, arg, conn.is_tls(), &mut state, &mut reply_buf);
            }
            "RCPT" => {
              handle_submit_rcpt(&self.cfg, arg, conn.is_tls(), &mut state, &mut reply_buf);
            }
            "DATA" => {
              if !conn.is_tls() {
                reply_buf.extend_from_slice(b"530 5.7.0 Must issue a STARTTLS command first\r\n");
              } else if state.principal.is_none() {
                reply_buf.extend_from_slice(b"530 5.7.0 Authentication required\r\n");
              } else if state.sender.is_none() || state.rcpt_li.is_empty() {
                reply_buf.extend_from_slice(b"503 5.5.1 Need MAIL and RCPT commands\r\n");
              } else {
                do_data = true;
                break;
              }
            }
            "RSET" => {
              state.reset_tx();
              reply_buf.extend_from_slice(b"250 2.0.0 OK\r\n");
            }
            "NOOP" => {
              reply_buf.extend_from_slice(b"250 2.0.0 OK\r\n");
            }
            "QUIT" => {
              reply_buf.extend_from_slice(b"221 2.0.0 Bye\r\n");
              should_quit = true;
              break;
            }
            _ => {
              reply_buf.extend_from_slice(b"500 5.5.1 Command not recognized\r\n");
            }
          },
        }
        if !conn.has_buffered_line() || !conn.read_cmd_line_into(&mut line_buf).await? {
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
            let reply = format_reply_line(
              451,
              &format!("4.3.0 {}", sanitize_reply_msg(&err.to_string())),
            );
            conn.write_all(&reply).await?;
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
