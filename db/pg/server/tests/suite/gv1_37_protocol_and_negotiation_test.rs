//! GV1_37 regressions: CopyFail / unknown frame rejection in replication,
//! one-shot `ssl_done`/`gss_done` and direct-TLS `SSLRequest` handling, and
//! bounded sliding-window cancel rate limiting.

use core::{
  cell::Cell,
  net::{IpAddr, Ipv4Addr},
  time::Duration,
};
use std::{
  io::{self, Error as IoError},
  rc::Rc,
  time::Instant,
};

use anydb_base::TimeoutBudget;
use anydb_net::TlsAcceptorSlot;
use anydb_pg_net::{Error as NetError, NetCfg, PgStream, StreamCfg, TLS_ACCEPT, TLS_REJECT};
use anydb_pg_proto::{
  BeMessage, FeMessage, GSSENC_REQUEST_CODE, PgResult, ReplFrame, ReplHandlerSpi, ReplOutcome,
  ReplStreamSpi, SSL_REQUEST_CODE,
};
use anydb_pg_server::{CancelRateLimiter, Incoming, Listener, Server, SessionOpenSpi};
use anydb_spi_tenant::SessionIdentity;
use hio::{current_net_core, tcp::connect, tls::TlsConnector};
use hio_buf::{ReadRentExt, WriteRentExt};
use hio_cert::client::client_config_builder;
use hio_conn::{IoStream, TlsSource};
use hio_exec::timeout;
use hio_sync::{AbortSource, AbortToken};
use rcgen::{CertifiedKey, generate_simple_self_signed};
use rustls::{ClientConfig, RootCertStore, pki_types::CertificateDer};
use support::{
  PASSWORD, USER,
  auth::MockAuth,
  client::Client,
  harness::{bind, cfg},
  hook::NoHook,
  session::MockSession,
  wire::{error_response, expect_tag, frame_timeout},
};

use crate::support;

struct Material {
  cert_der: Vec<u8>,
  key_der: Vec<u8>,
  cert: CertificateDer<'static>,
  name: String,
}

impl Material {
  fn new(name: &str) -> io::Result<Self> {
    let CertifiedKey { cert, signing_key } = generate_simple_self_signed(vec![name.to_owned()])
      .map_err(|_| IoError::other("certificate generation"))?;
    let cert_der = cert.der().to_vec();
    Ok(Self {
      cert_der: cert_der.clone(),
      key_der: signing_key.serialize_der(),
      cert: CertificateDer::from(cert_der),
      name: name.to_owned(),
    })
  }

  fn source(&self) -> TlsSource {
    TlsSource::der(self.cert_der.clone(), self.key_der.clone())
  }
}

fn client_cfg(material: &Material) -> io::Result<ClientConfig> {
  let mut root = RootCertStore::empty();
  let _ = root.add(material.cert.clone());
  let builder = client_config_builder().map_err(IoError::other)?;
  Ok(builder.with_root_certificates(root).with_no_client_auth())
}

fn negotiation_packet(code: u32) -> [u8; 8] {
  let mut packet = [0_u8; 8];
  packet[..4].copy_from_slice(&8_u32.to_be_bytes());
  packet[4..].copy_from_slice(&code.to_be_bytes());
  packet
}

fn startup_packet() -> io::Result<Vec<u8>> {
  let mut body = Vec::with_capacity(24);
  body.extend_from_slice(&0x0003_0000_u32.to_be_bytes());
  body.extend_from_slice(b"user\0postgres\0\0");
  let len = u32::try_from(body.len() + 4).map_err(|_| IoError::other("startup length"))?;
  let mut out = Vec::with_capacity(len as usize);
  out.extend_from_slice(&len.to_be_bytes());
  out.extend_from_slice(&body);
  Ok(out)
}

#[hio::test]
async fn gv1_37_repeated_ssl_and_gss_requests_are_rejected() -> io::Result<()> {
  for code in [SSL_REQUEST_CODE, GSSENC_REQUEST_CODE] {
    let listener = Listener::bind_tcp(
      current_net_core(),
      (Ipv4Addr::LOCALHOST, 0),
      NetCfg::default(),
    )?;
    let addr = listener.tcp_addr()?;
    let server = async move { listener.accept().await };
    let client = async move {
      let mut tcp = connect(addr).await?;
      let pkt = negotiation_packet(code);
      tcp.write_all(pkt.to_vec()).await.0?;
      let (res, reply) = tcp.read_exact(vec![0_u8; 1]).await;
      res?;
      assert_eq!(reply[0], TLS_REJECT);
      // Sending a second identical negotiation packet must be rejected.
      let _ = tcp.write_all(pkt.to_vec()).await.0;
      Ok::<u8, io::Error>(reply[0])
    };
    let (srv_res, first_reply) = timeout(Duration::from_secs(10), async {
      hio::join(server, client).await
    })
    .await
    .map_err(|_| IoError::other("repeated negotiation test timed out"))?;
    assert_eq!(first_reply?, TLS_REJECT);
    assert!(matches!(srv_res, Err(NetError::NegotiationLimit)));
  }
  Ok(())
}

#[hio::test]
async fn gv1_37_direct_tls_declines_first_ssl_request_and_rejects_repeat() -> io::Result<()> {
  let material = Material::new("gv1-37-direct.local")?;
  let root = client_cfg(&material)?;

  // Case 1: one `SSLRequest` over direct TLS receives `'N'`, then normal startup succeeds.
  {
    let slot = TlsAcceptorSlot::with_pool(material.source(), current_net_core().shared_pool())
      .map_err(IoError::other)?;
    let listener = Listener::bind_tcp(
      current_net_core(),
      (Ipv4Addr::LOCALHOST, 0),
      NetCfg {
        tls: Some(slot),
        ..NetCfg::default()
      },
    )?;
    let addr = listener.tcp_addr()?;
    let name = material.name.clone();
    let startup = startup_packet()?;
    let root_ok = root.clone();

    let server = async move {
      let Incoming::Conn(conn) = listener.accept().await.map_err(IoError::other)? else {
        return Err(IoError::other("expected session"));
      };
      let mut conn = *conn;
      conn.read_startup().await.map_err(IoError::other)?;
      let frame = conn
        .read_frame()
        .await
        .map_err(IoError::other)?
        .ok_or_else(|| IoError::other("missing echo request"))?;
      let body = frame.body.to_vec();
      conn
        .write_frame(b'Z', &body)
        .await
        .map_err(IoError::other)?;
      conn.flush().await.map_err(IoError::other)?;
      Ok(body)
    };
    let client = async move {
      let tcp = connect(addr).await?;
      let tls = TlsConnector::new(root_ok.into(), current_net_core().shared_pool())
        .connect(&name, tcp)
        .await
        .map_err(IoError::other)?;
      let pool = current_net_core().shared_pool();
      let mut stream = PgStream::with_pool(IoStream::Tls(tls), StreamCfg::default(), pool);
      stream
        .write_raw(&negotiation_packet(SSL_REQUEST_CODE))
        .await
        .map_err(IoError::other)?;
      let (res, reply) = stream.io_mut().read_exact(vec![0_u8; 1]).await;
      res?;
      assert_eq!(reply[0], TLS_REJECT);
      stream.io_mut().write_all(startup).await.0?;
      stream.push_frame(b'Q', b"ok\0").map_err(IoError::other)?;
      stream.flush().await.map_err(IoError::other)?;
      let echoed = stream
        .read_frame()
        .await
        .map_err(IoError::other)?
        .ok_or_else(|| IoError::other("missing echo"))?;
      Ok((reply[0], echoed.tag, echoed.body.to_vec()))
    };
    let (srv_body, (reply_byte, echo_tag, echo_body)) = timeout(Duration::from_secs(10), async {
      hio::try_join(server, client).await
    })
    .await
    .map_err(|_| IoError::other("direct TLS single SSLRequest timed out"))??;
    assert_eq!(reply_byte, TLS_REJECT);
    assert_eq!(srv_body, b"ok\0");
    assert_eq!(echo_tag, b'Z');
    assert_eq!(echo_body, b"ok\0");
  }

  // Case 2: a second `SSLRequest` inside direct TLS must be rejected.
  {
    let slot = TlsAcceptorSlot::with_pool(material.source(), current_net_core().shared_pool())
      .map_err(IoError::other)?;
    let listener = Listener::bind_tcp(
      current_net_core(),
      (Ipv4Addr::LOCALHOST, 0),
      NetCfg {
        tls: Some(slot),
        ..NetCfg::default()
      },
    )?;
    let addr = listener.tcp_addr()?;
    let name = material.name.clone();
    let server = async move { listener.accept().await };
    let client = async move {
      let tcp = connect(addr).await?;
      let tls = TlsConnector::new(root.into(), current_net_core().shared_pool())
        .connect(&name, tcp)
        .await
        .map_err(IoError::other)?;
      let pkt = negotiation_packet(SSL_REQUEST_CODE);
      let mut io_tls = IoStream::Tls(tls);
      io_tls.write_all(pkt.to_vec()).await.0?;
      let (res, reply) = io_tls.read_exact(vec![0_u8; 1]).await;
      res?;
      assert_eq!(reply[0], TLS_REJECT);
      let _ = io_tls.write_all(pkt.to_vec()).await.0;
      Ok::<u8, io::Error>(reply[0])
    };
    let (srv_res, first_reply) = timeout(Duration::from_secs(10), async {
      hio::join(server, client).await
    })
    .await
    .map_err(|_| IoError::other("direct TLS repeat SSLRequest timed out"))?;
    assert_eq!(first_reply?, TLS_REJECT);
    assert!(matches!(srv_res, Err(NetError::NegotiationLimit)));
  }

  Ok(())
}

#[hio::test]
async fn gv1_37_post_handshake_gss_request_is_rejected() -> io::Result<()> {
  let material = Material::new("gv1-37-inject.local")?;
  let root = client_cfg(&material)?;
  let slot = TlsAcceptorSlot::with_pool(material.source(), current_net_core().shared_pool())
    .map_err(IoError::other)?;
  let listener = Listener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    NetCfg {
      tls: Some(slot),
      ..NetCfg::default()
    },
  )?;
  let addr = listener.tcp_addr()?;
  let name = material.name.clone();

  let server = async move { listener.accept().await };
  let client = async move {
    let mut tcp = connect(addr).await?;
    tcp
      .write_all(negotiation_packet(GSSENC_REQUEST_CODE).to_vec())
      .await
      .0?;
    let (res, reply) = tcp.read_exact(vec![0_u8; 1]).await;
    res?;
    assert_eq!(reply[0], TLS_REJECT);
    tcp
      .write_all(negotiation_packet(SSL_REQUEST_CODE).to_vec())
      .await
      .0?;
    let (res, reply) = tcp.read_exact(vec![0_u8; 1]).await;
    res?;
    assert_eq!(reply[0], TLS_ACCEPT);
    let tls = TlsConnector::new(root.into(), current_net_core().shared_pool())
      .connect(&name, tcp)
      .await
      .map_err(IoError::other)?;
    let mut io_tls = IoStream::Tls(tls);
    // The one-shot GSS refusal already happened before TLS; injecting another
    // request inside the encrypted channel must not be answered a second time.
    let _ = io_tls
      .write_all(negotiation_packet(GSSENC_REQUEST_CODE).to_vec())
      .await
      .0;
    Ok::<(), io::Error>(())
  };

  let (srv_res, cli_res) = timeout(Duration::from_secs(10), async {
    hio::join(server, client).await
  })
  .await
  .map_err(|_| IoError::other("post-handshake injection test timed out"))?;
  cli_res?;
  assert!(matches!(srv_res, Err(NetError::NegotiationLimit)));
  Ok(())
}

#[hio::test]
async fn gv1_37_repl_copy_fail_and_unknown_frame_return_error_instead_of_copy_zero()
-> io::Result<()> {
  struct HoldStream {
    step: usize,
    finished: Rc<Cell<bool>>,
  }

  impl ReplStreamSpi for HoldStream {
    async fn next_frame<'s>(&'s mut self, abort: &AbortToken) -> PgResult<Option<ReplFrame<'s>>> {
      if self.step == 0 {
        self.step = 1;
        return Ok(Some(ReplFrame::CopyBothStart));
      }
      abort.aborted().await;
      Ok(None)
    }

    async fn on_standby_status(&mut self, _data: &[u8], _abort: &AbortToken) -> PgResult<()> {
      Ok(())
    }

    async fn finish(&mut self, _abort: &AbortToken) -> PgResult<()> {
      self.finished.set(true);
      Ok(())
    }
  }

  struct HoldRepl(Rc<Cell<bool>>);

  impl ReplHandlerSpi for HoldRepl {
    type Stream = HoldStream;

    async fn cleanup(&mut self) {}

    async fn handle_command<'s>(
      &'s mut self,
      _session: &SessionIdentity,
      _cmd: &str,
      _timeout: TimeoutBudget,
      _abort: &AbortToken,
    ) -> PgResult<ReplOutcome<'s, Self::Stream>> {
      Ok(ReplOutcome::Stream(HoldStream {
        step: 0,
        finished: Rc::clone(&self.0),
      }))
    }
  }

  struct HoldOpen(Rc<Cell<bool>>);

  impl SessionOpenSpi for HoldOpen {
    type Session = MockSession;
    type Repl = HoldRepl;

    async fn open_session(
      &self,
      _auth: &SessionIdentity,
      _bypass_rls: bool,
    ) -> PgResult<Self::Session> {
      Ok(MockSession::new())
    }

    async fn open_repl(&self, _auth: &SessionIdentity) -> PgResult<Self::Repl> {
      Ok(HoldRepl(Rc::clone(&self.0)))
    }
  }

  // Case 1: `CopyFail` aborts the stream and sends `ErrorResponse`, not `CopyDone`/`COPY 0`.
  {
    let config = cfg(false);
    let listener = bind(&config, None).map_err(IoError::other)?;
    let addr = listener.tcp_addr().map_err(IoError::other)?;
    let finished = Rc::new(Cell::new(false));
    let server_finished = Rc::clone(&finished);
    let mut server = Server::new(config, MockAuth::new(), None, NoHook).map_err(IoError::other)?;
    let server_task = async move {
      let Incoming::Conn(conn) = listener.accept().await.map_err(IoError::other)? else {
        return Err(IoError::other("expected session"));
      };
      let abort = AbortSource::new();
      let mut open = HoldOpen(server_finished);
      server
        .serve_conn(*conn, None, &abort.token(), &mut open)
        .await
        .map_err(IoError::other)
    };
    let client = async move {
      let mut client = Client::dial(addr).await?;
      client
        .login_with(
          &[
            ("user", USER),
            ("database", "appdb"),
            ("replication", "database"),
          ],
          PASSWORD,
          0x0003_0000,
        )
        .await?;
      client.query("START_REPLICATION SLOT s LOGICAL 0/0").await?;
      let copy_both = expect_tag(&mut client, b'W').await;
      assert_eq!(copy_both.tag(), b'W');
      client
        .send(&FeMessage::CopyFail {
          message: "subscriber aborted",
        })
        .await?;

      let err_frame = frame_timeout(&mut client, Duration::from_secs(5))
        .await
        .map_err(|_| IoError::other("expected ErrorResponse after CopyFail"))?;
      assert_eq!(err_frame.tag(), b'E');
      let err = error_response(&err_frame);
      let code = err.sqlstate.as_str().to_owned();
      assert_eq!(code, "57014");
      assert!(err.message.contains("subscriber aborted"));
      let ready = frame_timeout(&mut client, Duration::from_secs(5))
        .await
        .map_err(|_| IoError::other("expected ReadyForQuery after CopyFail"))?;
      assert_eq!(ready.tag(), b'Z');
      client.send(&FeMessage::Terminate).await?;
      Ok::<_, io::Error>((code, ready.tag()))
    };
    let (_, (sqlstate, ready_tag)) = timeout(Duration::from_secs(10), async {
      hio::try_join(server_task, client).await
    })
    .await
    .map_err(|_| IoError::other("CopyFail test timed out"))??;
    assert_eq!(sqlstate, "57014");
    assert_eq!(ready_tag, b'Z');
    assert!(finished.get());
  }

  // Case 2: unknown tag during `CopyBoth` fails with SQLSTATE `08P01` and closes cleanly.
  {
    let config = cfg(false);
    let listener = bind(&config, None).map_err(IoError::other)?;
    let addr = listener.tcp_addr().map_err(IoError::other)?;
    let finished = Rc::new(Cell::new(false));
    let server_finished = Rc::clone(&finished);
    let mut server = Server::new(config, MockAuth::new(), None, NoHook).map_err(IoError::other)?;
    let server_task = async move {
      let Incoming::Conn(conn) = listener.accept().await.map_err(IoError::other)? else {
        return Err(IoError::other("expected session"));
      };
      let abort = AbortSource::new();
      let mut open = HoldOpen(server_finished);
      server
        .serve_conn(*conn, None, &abort.token(), &mut open)
        .await
        .map_err(IoError::other)
    };
    let client = async move {
      let mut client = Client::dial(addr).await?;
      client
        .login_with(
          &[
            ("user", USER),
            ("database", "appdb"),
            ("replication", "database"),
          ],
          PASSWORD,
          0x0003_0000,
        )
        .await?;
      client.query("START_REPLICATION SLOT s LOGICAL 0/0").await?;
      let _ = expect_tag(&mut client, b'W').await;
      client.write(&[b'?', 0, 0, 0, 4]).await?;

      let err_frame = frame_timeout(&mut client, Duration::from_secs(5))
        .await
        .map_err(|_| IoError::other("expected ErrorResponse for unknown replication frame"))?;
      assert_eq!(err_frame.tag(), b'E');
      let err = error_response(&err_frame);
      let code = err.sqlstate.as_str().to_owned();
      assert_eq!(code, "08P01");
      assert!(matches!(err_frame.be(), BeMessage::ErrorResponse(_)));
      Ok::<_, io::Error>(code)
    };
    let (_, sqlstate) = timeout(Duration::from_secs(10), async {
      hio::try_join(server_task, client).await
    })
    .await
    .map_err(|_| IoError::other("unknown frame test timed out"))??;
    assert_eq!(sqlstate, "08P01");
    assert!(finished.get());
  }

  Ok(())
}

#[test]
fn gv1_37_cancel_rate_limiter_bounds_and_expires_window() {
  let mut limiter = CancelRateLimiter::default();
  let t0 = Instant::now();
  let ip = IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1));
  for _ in 0..32 {
    assert!(limiter.allow(ip, t0));
  }
  assert!(!limiter.allow(ip, t0));
  let after_window = t0 + Duration::from_secs(10);
  assert!(limiter.allow(ip, after_window));

  // Verify entry cap sheds flood traffic beyond 4096 active sources in one window.
  let mut flood_limiter = CancelRateLimiter::default();
  for idx in 0_u32..4096 {
    let octets = idx.to_be_bytes();
    let flood_ip = IpAddr::V4(Ipv4Addr::new(192, octets[1], octets[2], octets[3]));
    assert!(flood_limiter.allow(flood_ip, t0));
  }
  let overflow_ip = IpAddr::V4(Ipv4Addr::new(198, 51, 100, 1));
  assert!(!flood_limiter.allow(overflow_ip, t0));
}
