//! PF2_03 RFC 5321 SMTP state machine, limit enforcement, and cross-chunk outbound
//! dot-stuffing compatibility tests.

#![cfg(all(feature = "recv", feature = "send"))]

use core::{
  cell::RefCell,
  error::Error as StdError,
  iter::repeat_n,
  net::{IpAddr, SocketAddr},
  time::Duration,
};
use std::rc::Rc;

use byte_b64::encode as b64_encode;
use hio_buf::{BufPool, LocalBufMut, WriteRentExt};
use hio_cert::{
  CertStore, CertStoreCfg, SharedCfg, StaticCert, SystemClock, client::client_config_builder,
};
use hio_cert_trait::{CertBundle, CertScope};
use hio_conn::{DialContext, DialOutcome, SourceIpPickerSpi};
use hio_exec::{Executor, spawn_local, yield_now};
use hio_fixture::{KEY_PEM, LOCALHOST_CERT_DER, LOCALHOST_CERT_PEM};
use hio_mock::MockDriver;
use hio_net::NetCore;
use hio_smtp::{
  DeliverReply, DirectTarget, DkimSignMaterial, EnvelopeVerdict, InboundMeta, RouteDecision,
  SendOutcome, SmtpAuthSpi, SmtpClient, SmtpClientCfg, SmtpDeliverSpi, SmtpOutboundSpi,
  SmtpRouteSpi, SmtpServer, SmtpServerCfg, SubmitMeta, parse_reply_code,
};
use hio_sync::AbortSource;
use hio_tcp::{TcpListener, TcpStream};
use hio_tls::{TlsConnector, TlsStream};
use hio_trait::{AsyncReadRent, DriverCfg};
use rustls::{ClientConfig, RootCertStore, pki_types::CertificateDer};

type MockExec = Executor<MockDriver, Rc<MockDriver>>;
type TestResult = Result<(), Box<dyn StdError>>;

type TestCtx = (MockExec, NetCore<MockDriver>, Rc<BufPool>);

fn setup() -> Result<TestCtx, Box<dyn StdError>> {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new())?;
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  let core = NetCore::new(driver);
  let pool = core.shared_pool();
  Ok((exec, core, pool))
}

fn test_cert_store() -> CertStore<StaticCert, SystemClock> {
  let bundle = CertBundle::pem(LOCALHOST_CERT_PEM, KEY_PEM).with_scope(CertScope::Default);
  CertStore::new(
    StaticCert::new(bundle),
    SystemClock,
    CertStoreCfg::default(),
  )
}

fn test_client_tls_cfg() -> Result<SharedCfg<ClientConfig>, Box<dyn StdError>> {
  let mut roots = RootCertStore::empty();
  roots.add(CertificateDer::from(LOCALHOST_CERT_DER.to_vec()))?;
  let cfg = client_config_builder()?
    .with_root_certificates(roots)
    .with_no_client_auth();
  Ok(SharedCfg::new(cfg))
}

enum ClientIo {
  Plain(TcpStream<MockDriver>),
  Tls(TlsStream<TcpStream<MockDriver>>),
}

struct WireClient {
  io: Option<ClientIo>,
  buf: Vec<u8>,
  pos: usize,
  pool: Rc<BufPool>,
}

impl WireClient {
  fn plain(tcp: TcpStream<MockDriver>, pool: Rc<BufPool>) -> Self {
    Self {
      io: Some(ClientIo::Plain(tcp)),
      buf: Vec::new(),
      pos: 0,
      pool,
    }
  }

  async fn write_raw(&mut self, data: &[u8]) -> TestResult {
    let mut tx = LocalBufMut::with_cap(data.len().max(1));
    tx.put_slice(data);
    let frozen = tx.freeze();
    let Some(io) = self.io.as_mut() else {
      return Err("client stream closed".into());
    };
    let res = match io {
      ClientIo::Plain(tcp) => tcp.write_all(frozen).await.0,
      ClientIo::Tls(tls) => tls.write_all(frozen).await.0,
    };
    res?;
    Ok(())
  }

  async fn read_line_opt(&mut self) -> Option<String> {
    loop {
      if let Some(rel) = self.buf[self.pos..].iter().position(|&b| b == b'\n') {
        let len = rel + 1;
        let line = String::from_utf8(self.buf[self.pos..self.pos + len].to_vec()).ok()?;
        self.pos += len;
        if self.pos == self.buf.len() {
          self.buf.clear();
          self.pos = 0;
        }
        return Some(line);
      }
      let rx = LocalBufMut::with_cap(4096);
      let io = self.io.as_mut()?;
      let (res, out) = match io {
        ClientIo::Plain(tcp) => tcp.read(rx).await,
        ClientIo::Tls(tls) => tls.read(rx).await,
      };
      let n = res.ok()?;
      if n == 0 {
        return None;
      }
      self.buf.extend_from_slice(&out.as_slice()[..n]);
    }
  }

  async fn read_reply(&mut self) -> Option<(u16, String)> {
    let mut body = String::new();
    loop {
      let line = self.read_line_opt().await?;
      let (code, more, text) = parse_reply_code(&line)?;
      if !body.is_empty() {
        body.push('\n');
      }
      body.push_str(text);
      if !more {
        return Some((code, body));
      }
    }
  }

  async fn reply_code(&mut self) -> Result<u16, Box<dyn StdError>> {
    let Some((code, _)) = self.read_reply().await else {
      return Err("unexpected EOF waiting for SMTP reply".into());
    };
    Ok(code)
  }

  async fn upgrade_tls(&mut self, sni: &str) -> TestResult {
    let Some(ClientIo::Plain(tcp)) = self.io.take() else {
      return Err("expected plaintext stream for STARTTLS".into());
    };
    let connector = TlsConnector::new(test_client_tls_cfg()?, Rc::clone(&self.pool));
    let tls = connector.connect(sni, tcp).await?;
    self.buf.clear();
    self.pos = 0;
    self.io = Some(ClientIo::Tls(tls));
    Ok(())
  }
}

struct SelectiveRoute;

impl SmtpRouteSpi for SelectiveRoute {
  type RouteCtx = String;
  type Err = &'static str;

  async fn check_mail_from(
    &self,
    _peer: SocketAddr,
    _ehlo: &str,
    _sender: &str,
  ) -> Result<EnvelopeVerdict, Self::Err> {
    Ok(EnvelopeVerdict::Accept)
  }

  async fn check_rcpt_to(
    &self,
    _peer: SocketAddr,
    _ehlo: &str,
    _sender: &str,
    rcpt: &str,
  ) -> Result<RouteDecision<Self::RouteCtx>, Self::Err> {
    if rcpt.starts_with("reject@") {
      Ok(RouteDecision::PermFail {
        code: 550,
        msg: "5.1.1 User unknown".to_owned(),
      })
    } else {
      Ok(RouteDecision::Accept(rcpt.to_owned()))
    }
  }
}

#[derive(Default)]
struct CaptureDeliver {
  mail_li: Rc<RefCell<Vec<Vec<u8>>>>,
}

impl SmtpDeliverSpi for CaptureDeliver {
  type Tx = Vec<u8>;
  type Err = &'static str;
  type RouteCtx = String;
  type Principal = String;

  async fn begin_inbound(
    &self,
    _meta: &InboundMeta<Self::RouteCtx>,
  ) -> Result<Self::Tx, Self::Err> {
    Ok(Vec::new())
  }

  async fn begin_submit(&self, _meta: &SubmitMeta<Self::Principal>) -> Result<Self::Tx, Self::Err> {
    Ok(Vec::new())
  }

  async fn write_chunk(&self, tx: &mut Self::Tx, chunk: &[u8]) -> Result<(), Self::Err> {
    tx.extend_from_slice(chunk);
    Ok(())
  }

  async fn commit(&self, tx: Self::Tx) -> Result<DeliverReply, Self::Err> {
    let mut list = self.mail_li.borrow_mut();
    let id = format!("Q{:04}", list.len() + 1);
    list.push(tx);
    Ok(DeliverReply::queued(id))
  }

  async fn abort(&self, _tx: Self::Tx) {}
}

struct FixedAuth;

impl SmtpAuthSpi for FixedAuth {
  type Principal = String;
  type Err = &'static str;

  async fn verify(
    &self,
    _host: &str,
    user: &str,
    pass: &[u8],
  ) -> Result<Option<Self::Principal>, Self::Err> {
    if user == "alice@example.test" && pass == b"secret" {
      Ok(Some(user.to_owned()))
    } else {
      Ok(None)
    }
  }
}

#[derive(Default)]
struct NoopPicker;

impl SourceIpPickerSpi for NoopPicker {
  type Err = &'static str;

  async fn pick_source(&self, _ctx: &DialContext<'_>) -> Result<Option<IpAddr>, Self::Err> {
    Ok(None)
  }

  async fn report_outcome(
    &self,
    _ctx: &DialContext<'_>,
    _src: Option<IpAddr>,
    _outcome: DialOutcome,
  ) {
  }
}

struct PlainOutbound;

impl SmtpOutboundSpi for PlainOutbound {
  type Picker = NoopPicker;
  type Err = &'static str;

  fn picker(&self) -> &Self::Picker {
    &NoopPicker
  }

  async fn helo_host(&self, _src_ip: IpAddr, _sender_domain: &str) -> Result<String, Self::Err> {
    Ok("out.sender.test".to_owned())
  }

  async fn dkim_key(&self, _sender_domain: &str) -> Result<Vec<DkimSignMaterial>, Self::Err> {
    Ok(Vec::new())
  }
}

#[test]
fn inbound_helo_rset_vrfy_expn_ordering_and_limits() -> TestResult {
  let (exec, core, pool) = setup()?;
  let deliver = Rc::new(CaptureDeliver::default());
  let stored = Rc::clone(&deliver.mail_li);

  exec.block_on(Box::pin(async move {
    let listener = TcpListener::bind(core.clone(), "127.0.0.1:0")?;
    let addr = listener.local_addr()?;
    let mut cfg = SmtpServerCfg::inbound("mx.example.test");
    cfg.max_msg_byte = 1024;
    cfg.max_rcpt_cnt = 2;
    cfg.max_bad_cmd = 20;
    cfg.io_timeout = Duration::from_secs(2);
    let srv = Rc::new(SmtpServer::plaintext(cfg, Rc::clone(&pool)));
    let abort = AbortSource::new();
    let token = abort.token();
    let srv_task = spawn_local(async move {
      let _ = srv
        .serve_inbound_listener(listener, Rc::new(SelectiveRoute), deliver, &token)
        .await;
    });

    let mut cli = WireClient::plain(
      TcpStream::connect(core.clone(), addr).await?,
      Rc::clone(&pool),
    );
    assert_eq!(cli.reply_code().await?, 220);

    // Out-of-order commands before HELO/EHLO return 503.
    cli.write_raw(b"MAIL FROM:<a@sender.test>\r\n").await?;
    assert_eq!(cli.reply_code().await?, 503);
    cli.write_raw(b"RCPT TO:<u@mx.example.test>\r\n").await?;
    assert_eq!(cli.reply_code().await?, 503);
    cli.write_raw(b"DATA\r\n").await?;
    assert_eq!(cli.reply_code().await?, 503);

    // Missing domain argument on EHLO/HELO returns 501.
    cli.write_raw(b"EHLO\r\n").await?;
    assert_eq!(cli.reply_code().await?, 501);
    cli.write_raw(b"HELO\r\n").await?;
    assert_eq!(cli.reply_code().await?, 501);

    // VRFY and EXPN are rejected with 500 5.5.1.
    cli.write_raw(b"VRFY alice\r\n").await?;
    let Some((vrfy_code, vrfy_msg)) = cli.read_reply().await else {
      return Err::<(), Box<dyn StdError>>("missing VRFY reply".into());
    };
    assert_eq!(vrfy_code, 500);
    assert!(vrfy_msg.starts_with("5.5.1"));
    cli.write_raw(b"EXPN team\r\n").await?;
    let Some((expn_code, expn_msg)) = cli.read_reply().await else {
      return Err("missing EXPN reply".into());
    };
    assert_eq!(expn_code, 500);
    assert!(expn_msg.starts_with("5.5.1"));

    // Valid inbound HELO session receives single-line 250.
    cli.write_raw(b"HELO legacy.sender.test\r\n").await?;
    let Some((helo_code, helo_msg)) = cli.read_reply().await else {
      return Err("missing HELO reply".into());
    };
    assert_eq!(helo_code, 250);
    assert!(!helo_msg.contains('\n'));
    assert!(helo_msg.contains("mx.example.test"));

    // DATA after MAIL with zero accepted RCPT returns 503.
    cli.write_raw(b"MAIL FROM:<a@sender.test>\r\n").await?;
    assert_eq!(cli.reply_code().await?, 250);
    cli.write_raw(b"DATA\r\n").await?;
    assert_eq!(cli.reply_code().await?, 503);
    cli
      .write_raw(b"RCPT TO:<reject@mx.example.test>\r\n")
      .await?;
    assert_eq!(cli.reply_code().await?, 550);
    cli.write_raw(b"DATA\r\n").await?;
    assert_eq!(cli.reply_code().await?, 503);

    // RSET clears sender and recipients while preserving HELO/EHLO state.
    cli.write_raw(b"RCPT TO:<u1@mx.example.test>\r\n").await?;
    assert_eq!(cli.reply_code().await?, 250);
    cli.write_raw(b"RSET\r\n").await?;
    assert_eq!(cli.reply_code().await?, 250);
    cli.write_raw(b"DATA\r\n").await?;
    assert_eq!(cli.reply_code().await?, 503);
    cli.write_raw(b"RCPT TO:<u1@mx.example.test>\r\n").await?;
    assert_eq!(cli.reply_code().await?, 503);

    // SIZE overflow, exact max_msg_byte boundary, max_msg_byte + 1, and SMTPUTF8 rejection.
    cli
      .write_raw(b"MAIL FROM:<a@sender.test> SIZE=99999999999999999999999999999\r\n")
      .await?;
    assert_eq!(cli.reply_code().await?, 552);
    cli
      .write_raw(b"MAIL FROM:<a@sender.test> SIZE=1025\r\n")
      .await?;
    assert_eq!(cli.reply_code().await?, 552);
    cli
      .write_raw(b"MAIL FROM:<a@sender.test> SMTPUTF8\r\n")
      .await?;
    assert_eq!(cli.reply_code().await?, 555);
    cli
      .write_raw(b"MAIL FROM:<a@sender.test> SIZE=1024\r\n")
      .await?;
    assert_eq!(cli.reply_code().await?, 250);

    // max_rcpt_cnt == 2 accepts two recipients and rejects the third with 452.
    cli.write_raw(b"RCPT TO:<u1@mx.example.test>\r\n").await?;
    assert_eq!(cli.reply_code().await?, 250);
    cli.write_raw(b"RCPT TO:<u2@mx.example.test>\r\n").await?;
    assert_eq!(cli.reply_code().await?, 250);
    cli.write_raw(b"RCPT TO:<u3@mx.example.test>\r\n").await?;
    let Some((rcpt3_code, rcpt3_msg)) = cli.read_reply().await else {
      return Err("missing 452 reply".into());
    };
    assert_eq!(rcpt3_code, 452);
    assert!(rcpt3_msg.starts_with("4.5.3"));

    // Valid DATA transaction with a 998-byte header value line succeeds.
    cli.write_raw(b"DATA\r\n").await?;
    assert_eq!(cli.reply_code().await?, 354);
    let long_hdr = format!("X-Pad: {}\r\n\r\nok\r\n.\r\n", "x".repeat(989));
    cli.write_raw(long_hdr.as_bytes()).await?;
    assert_eq!(cli.reply_code().await?, 250);
    cli.write_raw(b"QUIT\r\n").await?;
    assert_eq!(cli.reply_code().await?, 221);

    // Separate connection verifies >4096-byte command line is rejected with 500 5.5.2.
    let mut over = WireClient::plain(TcpStream::connect(core, addr).await?, Rc::clone(&pool));
    assert_eq!(over.reply_code().await?, 220);
    let oversized_cmd = format!("EHLO {}\r\n", "a".repeat(4100));
    over.write_raw(oversized_cmd.as_bytes()).await?;
    let Some((over_code, over_msg)) = over.read_reply().await else {
      return Err("missing oversized command reply".into());
    };
    assert_eq!(over_code, 500);
    assert!(over_msg.starts_with("5.5.2"));
    assert!(over.read_reply().await.is_none());

    abort.abort();
    yield_now().await;
    let _ = srv_task.await;
    Ok::<(), Box<dyn StdError>>(())
  }))?;

  assert_eq!(stored.borrow().len(), 1);
  Ok(())
}

#[test]
fn submit_rset_preserves_auth_and_tls_state() -> TestResult {
  let (exec, core, pool) = setup()?;
  let deliver = Rc::new(CaptureDeliver::default());
  let stored = Rc::clone(&deliver.mail_li);

  exec.block_on(Box::pin(async move {
    let listener = TcpListener::bind(core.clone(), "127.0.0.1:0")?;
    let addr = listener.local_addr()?;
    let mut cfg = SmtpServerCfg::submit_587("submit.example.test");
    cfg.auth_fail_delay = Duration::ZERO;
    let srv = Rc::new(SmtpServer::with_cert_store(
      cfg,
      test_cert_store(),
      Rc::clone(&pool),
    ));
    let abort = AbortSource::new();
    let token = abort.token();
    let srv_task = spawn_local(async move {
      let _ = srv
        .serve_submit_listener(listener, Rc::new(FixedAuth), deliver, &token)
        .await;
    });

    let mut cli = WireClient::plain(TcpStream::connect(core, addr).await?, Rc::clone(&pool));
    assert_eq!(cli.reply_code().await?, 220);
    cli.write_raw(b"STARTTLS\r\n").await?;
    assert_eq!(cli.reply_code().await?, 220);
    cli.upgrade_tls("localhost").await?;
    cli.write_raw(b"EHLO mua.example.test\r\n").await?;
    assert_eq!(cli.reply_code().await?, 250);
    let tok = b64_encode(b"\0alice@example.test\0secret");
    cli
      .write_raw(format!("AUTH PLAIN {tok}\r\n").as_bytes())
      .await?;
    assert_eq!(cli.reply_code().await?, 235);

    // Start a transaction, reset it, and send a fresh message without re-authenticating.
    cli.write_raw(b"MAIL FROM:<alice@example.test>\r\n").await?;
    assert_eq!(cli.reply_code().await?, 250);
    cli.write_raw(b"RCPT TO:<discard@remote.test>\r\n").await?;
    assert_eq!(cli.reply_code().await?, 250);
    cli.write_raw(b"RSET\r\n").await?;
    assert_eq!(cli.reply_code().await?, 250);
    cli.write_raw(b"DATA\r\n").await?;
    assert_eq!(cli.reply_code().await?, 503);

    cli.write_raw(b"MAIL FROM:<alice@example.test>\r\n").await?;
    assert_eq!(cli.reply_code().await?, 250);
    cli.write_raw(b"RCPT TO:<bob@remote.test>\r\n").await?;
    assert_eq!(cli.reply_code().await?, 250);
    cli.write_raw(b"DATA\r\n").await?;
    assert_eq!(cli.reply_code().await?, 354);
    cli
      .write_raw(b"Subject: after-rset\r\n\r\nstill-authed\r\n.\r\n")
      .await?;
    assert_eq!(cli.reply_code().await?, 250);
    cli.write_raw(b"QUIT\r\n").await?;
    assert_eq!(cli.reply_code().await?, 221);

    abort.abort();
    yield_now().await;
    let _ = srv_task.await;
    Ok::<(), Box<dyn StdError>>(())
  }))?;

  assert_eq!(stored.borrow().len(), 1);
  assert_eq!(
    stored.borrow()[0],
    b"Subject: after-rset\r\n\r\nstill-authed\r\n"
  );
  Ok(())
}

#[test]
fn outbound_dot_stuffing_preserves_dots_across_16k_chunk_boundary() -> TestResult {
  let (exec, core, pool) = setup()?;
  let deliver = Rc::new(CaptureDeliver::default());
  let stored = Rc::clone(&deliver.mail_li);

  // Place `\r\n.` right across the 16 KiB `SEND_CHUNK_BYTE` split in `client_tx.rs`.
  let prefix = b"Subject: dot-split\r\n\r\n";
  let pad_len = (16 * 1024) - prefix.len() - 1;
  let mut msg = Vec::with_capacity(16 * 1024 + 128);
  msg.extend_from_slice(prefix);
  msg.extend(repeat_n(b'A', pad_len));
  msg.extend_from_slice(b"\r\n.leading-across-boundary\r\n..\r\n.\r\ntail\r\n");
  let expected = msg.clone();

  exec.block_on(Box::pin(async move {
    let listener = TcpListener::bind(core.clone(), "127.0.0.1:0")?;
    let addr = listener.local_addr()?;
    let srv = Rc::new(SmtpServer::plaintext(
      SmtpServerCfg::inbound("localhost"),
      Rc::clone(&pool),
    ));
    let abort = AbortSource::new();
    let token = abort.token();
    let srv_task = spawn_local(async move {
      let _ = srv
        .serve_inbound_listener(listener, Rc::new(SelectiveRoute), deliver, &token)
        .await;
    });

    let cli_cfg = SmtpClientCfg::new(SocketAddr::from(([127, 0, 0, 1], 53)));
    let client = SmtpClient::new(core, cli_cfg, PlainOutbound, test_client_tls_cfg()?);
    let out = client
      .send_direct(
        DirectTarget::new(addr, "localhost"),
        "a@sender.test",
        "sender.test",
        &["u@local.test".to_owned()],
        &msg,
      )
      .await?;
    assert!(matches!(
      &out[0].outcome,
      SendOutcome::Delivered { code: 250, .. }
    ));

    abort.abort();
    yield_now().await;
    let _ = srv_task.await;
    Ok::<(), Box<dyn StdError>>(())
  }))?;

  let saved = stored.borrow();
  assert_eq!(saved.len(), 1);
  assert_eq!(saved[0], expected);
  Ok(())
}
