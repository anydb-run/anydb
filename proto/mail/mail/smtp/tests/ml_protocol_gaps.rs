//! Regression tests for ML12/ML14/ML15/ML22 SMTP session & SPI status mapping gaps.

#![cfg(all(feature = "recv", feature = "send"))]

use core::{
  cell::{Cell, RefCell},
  fmt::{Display, Formatter, Result as FmtResult},
  net::SocketAddr,
  time::Duration,
};
use std::rc::Rc;

use byte_b64::encode as b64_encode;
use hio_buf::{BufPool, LocalBufMut, WriteRentExt};
use hio_cert::{
  CertStore, CertStoreCfg, SharedCfg, StaticCert, SystemClock, client::client_config_builder,
};
use hio_cert_trait::{CertBundle, CertScope};
use hio_exec::{Executor, spawn_local, try_now_ns};
use hio_fixture::{KEY_PEM, LOCALHOST_CERT_DER, LOCALHOST_CERT_PEM};
use hio_mock::MockDriver;
use hio_net::NetCore;
use hio_smtp::{
  DeliverReply, EnhancedCode, EnvelopeVerdict, InboundMeta, RouteDecision, SmtpAuthSpi,
  SmtpDeliverSpi, SmtpErrClass, SmtpRouteSpi, SmtpServer, SmtpServerCfg, SubmitMeta,
  parse_reply_code,
};
use hio_sync::AbortSource;
use hio_tcp::{TcpListener, TcpStream};
use hio_tls::{TlsConnector, TlsStream};
use hio_trait::{AsyncReadRent, DriverCfg};
use rustls::{ClientConfig, RootCertStore, pki_types::CertificateDer};

type MockExec = Executor<MockDriver, Rc<MockDriver>>;

fn setup() -> (MockExec, NetCore<MockDriver>, Rc<BufPool>) {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  let core = NetCore::new(driver);
  let pool = core.shared_pool();
  (exec, core, pool)
}

fn test_cert_store() -> CertStore<StaticCert, SystemClock> {
  let bundle = CertBundle::pem(LOCALHOST_CERT_PEM, KEY_PEM).with_scope(CertScope::Default);
  CertStore::new(
    StaticCert::new(bundle),
    SystemClock,
    CertStoreCfg::default(),
  )
}

fn test_client_tls_cfg() -> SharedCfg<ClientConfig> {
  let mut roots = RootCertStore::empty();
  roots
    .add(CertificateDer::from(LOCALHOST_CERT_DER.to_vec()))
    .expect("add localhost cert");
  let cfg = client_config_builder()
    .expect("client config builder")
    .with_root_certificates(roots)
    .with_no_client_auth();
  SharedCfg::new(cfg)
}

#[derive(Debug, Clone)]
enum ScriptedErr {
  LoopDepth,
  PolicyDenied(&'static str),
  TooLarge,
  RecipientInvalid,
  QuotaTemp,
  TempAuth,
  TempInternal(&'static str),
  Custom {
    code: u16,
    enhanced: EnhancedCode,
    msg: &'static str,
  },
}

impl Display for ScriptedErr {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    match self {
      Self::LoopDepth => f.write_str("mail forwarding or hop limit exceeded"),
      Self::PolicyDenied(msg) => f.write_str(msg),
      Self::TooLarge => f.write_str("message exceeds configured size limit"),
      Self::RecipientInvalid => f.write_str("recipient address is suppressed"),
      Self::QuotaTemp => f.write_str("mail delivery quota exceeded"),
      Self::TempAuth => f.write_str("dns lookup timeout"),
      Self::TempInternal(msg) => f.write_str(msg),
      Self::Custom { msg, .. } => f.write_str(msg),
    }
  }
}

enum ClientIo {
  Plain(TcpStream<MockDriver>),
  Tls(TlsStream<TcpStream<MockDriver>>),
}

struct RawClient {
  io: Option<ClientIo>,
  buf: Vec<u8>,
  pos: usize,
  pool: Rc<BufPool>,
}

impl RawClient {
  fn plain(tcp: TcpStream<MockDriver>, pool: Rc<BufPool>) -> Self {
    Self {
      io: Some(ClientIo::Plain(tcp)),
      buf: Vec::new(),
      pos: 0,
      pool,
    }
  }

  async fn write_raw(&mut self, data: &[u8]) {
    let mut tx = LocalBufMut::with_cap(data.len().max(1));
    tx.put_slice(data);
    let frozen = tx.freeze();
    let res = match self.io.as_mut().expect("io") {
      ClientIo::Plain(tcp) => tcp.write_all(frozen).await.0,
      ClientIo::Tls(tls) => tls.write_all(frozen).await.0,
    };
    res.expect("write_all");
  }

  async fn read_line_opt(&mut self) -> Option<String> {
    loop {
      if let Some(rel) = self.buf[self.pos..].iter().position(|&b| b == b'\n') {
        let len = rel + 1;
        let line = String::from_utf8(self.buf[self.pos..self.pos + len].to_vec()).expect("utf8");
        self.pos += len;
        if self.pos == self.buf.len() {
          self.buf.clear();
          self.pos = 0;
        }
        return Some(line);
      }
      let rx = LocalBufMut::with_cap(4096);
      let (res, out) = match self.io.as_mut().expect("io") {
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

  async fn upgrade_tls(&mut self, sni: &str) {
    let Some(ClientIo::Plain(tcp)) = self.io.take() else {
      panic!("expected plaintext");
    };
    let connector = TlsConnector::new(test_client_tls_cfg(), Rc::clone(&self.pool));
    let tls = connector.connect(sni, tcp).await.expect("tls connect");
    self.buf.clear();
    self.pos = 0;
    self.io = Some(ClientIo::Tls(tls));
  }
}

struct AcceptAllRoute;

impl SmtpRouteSpi for AcceptAllRoute {
  type RouteCtx = ();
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
    _rcpt: &str,
  ) -> Result<RouteDecision<Self::RouteCtx>, Self::Err> {
    Ok(RouteDecision::Accept(()))
  }
}

struct ScriptedCommitDeliver {
  next_err: Rc<RefCell<Option<ScriptedErr>>>,
  tx_cnt: Rc<Cell<usize>>,
}

impl SmtpDeliverSpi for ScriptedCommitDeliver {
  type Tx = usize;
  type Err = ScriptedErr;
  type RouteCtx = ();
  type Principal = String;

  async fn begin_inbound(
    &self,
    _meta: &InboundMeta<Self::RouteCtx>,
  ) -> Result<Self::Tx, Self::Err> {
    let id = self.tx_cnt.get() + 1;
    self.tx_cnt.set(id);
    Ok(id)
  }

  async fn begin_submit(&self, _meta: &SubmitMeta<Self::Principal>) -> Result<Self::Tx, Self::Err> {
    let id = self.tx_cnt.get() + 1;
    self.tx_cnt.set(id);
    Ok(id)
  }

  async fn write_chunk(&self, _tx: &mut Self::Tx, _chunk: &[u8]) -> Result<(), Self::Err> {
    Ok(())
  }

  async fn commit(&self, _tx: Self::Tx) -> Result<DeliverReply, Self::Err> {
    if let Some(err) = self.next_err.borrow_mut().take() {
      return Err(err);
    }
    Ok(DeliverReply::queued("q-ok"))
  }

  async fn abort(&self, _tx: Self::Tx) {}

  fn deliver_err_class(&self, err: &Self::Err) -> SmtpErrClass {
    match err {
      ScriptedErr::LoopDepth => SmtpErrClass::LoopDepth,
      ScriptedErr::PolicyDenied(_) => SmtpErrClass::PolicyDenied,
      ScriptedErr::TooLarge => SmtpErrClass::MessageTooLarge,
      ScriptedErr::RecipientInvalid => SmtpErrClass::RecipientInvalid,
      ScriptedErr::QuotaTemp => SmtpErrClass::QuotaTemp,
      ScriptedErr::TempAuth => SmtpErrClass::TempAuth,
      ScriptedErr::TempInternal(_) => SmtpErrClass::TempInternal,
      ScriptedErr::Custom { code, enhanced, .. } => SmtpErrClass::Custom {
        code: *code,
        enhanced: *enhanced,
        detail: None,
      },
    }
  }
}

struct FixedPrincipalAuth;

impl SmtpAuthSpi for FixedPrincipalAuth {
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

struct OwnershipSubmitDeliver {
  begin_cnt: Rc<Cell<usize>>,
}

impl SmtpDeliverSpi for OwnershipSubmitDeliver {
  type Tx = usize;
  type Err = ScriptedErr;
  type RouteCtx = ();
  type Principal = String;

  async fn begin_inbound(
    &self,
    _meta: &InboundMeta<Self::RouteCtx>,
  ) -> Result<Self::Tx, Self::Err> {
    Ok(0)
  }

  async fn begin_submit(&self, _meta: &SubmitMeta<Self::Principal>) -> Result<Self::Tx, Self::Err> {
    self.begin_cnt.set(self.begin_cnt.get() + 1);
    Ok(self.begin_cnt.get())
  }

  async fn check_submit_sender(
    &self,
    _peer: SocketAddr,
    _ehlo: &str,
    principal: &Self::Principal,
    sender: &str,
  ) -> Result<EnvelopeVerdict, Self::Err> {
    let owned = if let Some((local, dom)) = principal.split_once('@') {
      let Some((s_local, s_dom)) = sender.split_once('@') else {
        return Ok(EnvelopeVerdict::PermFail {
          code: 553,
          msg: "5.7.1 Sender address syntax rejected".to_owned(),
        });
      };
      let base_local = s_local.split_once('+').map_or(s_local, |(base, _)| base);
      dom.eq_ignore_ascii_case(s_dom) && local.eq_ignore_ascii_case(base_local)
    } else {
      false
    };
    if owned {
      Ok(EnvelopeVerdict::Accept)
    } else {
      Ok(EnvelopeVerdict::PermFail {
        code: 553,
        msg: "5.7.1 Sender does not belong to authenticated mailbox".to_owned(),
      })
    }
  }

  async fn write_chunk(&self, _tx: &mut Self::Tx, _chunk: &[u8]) -> Result<(), Self::Err> {
    Ok(())
  }

  async fn commit(&self, tx: Self::Tx) -> Result<DeliverReply, Self::Err> {
    Ok(DeliverReply::queued(format!("sub-{tx}")))
  }

  async fn abort(&self, _tx: Self::Tx) {}
}

#[test]
fn ml22_ml15_ml12_deliver_errors_map_to_precise_smtp_enhanced_codes() {
  let (exec, core, pool) = setup();
  let next_err = Rc::new(RefCell::new(None));
  let deliver = Rc::new(ScriptedCommitDeliver {
    next_err: Rc::clone(&next_err),
    tx_cnt: Rc::new(Cell::new(0)),
  });

  exec.block_on(Box::pin(async {
    let listener = TcpListener::bind(core.clone(), "127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("addr");
    let mut cfg = SmtpServerCfg::inbound("mx.test");
    cfg.io_timeout = Duration::from_secs(2);
    let srv = Rc::new(SmtpServer::plaintext(cfg, Rc::clone(&pool)));
    let abort = AbortSource::new();
    let token = abort.token();
    let srv_task = spawn_local(async move {
      let _ = srv
        .serve_inbound_listener(listener, Rc::new(AcceptAllRoute), deliver, &token)
        .await;
    });

    let mut cli = RawClient::plain(
      TcpStream::connect(core, addr).await.expect("connect"),
      Rc::clone(&pool),
    );
    assert_eq!(cli.read_reply().await.expect("220").0, 220);
    cli.write_raw(b"EHLO mta.sender.test\r\n").await;
    assert_eq!(cli.read_reply().await.expect("ehlo").0, 250);

    let cases = [
      (ScriptedErr::LoopDepth, 550u16, "5.4.6"),
      (
        ScriptedErr::PolicyDenied("message rejected by DMARC policy"),
        550u16,
        "5.7.1",
      ),
      (
        ScriptedErr::PolicyDenied("mail server permission denied"),
        550u16,
        "5.7.1",
      ),
      (ScriptedErr::TooLarge, 552u16, "5.3.4"),
      (ScriptedErr::RecipientInvalid, 550u16, "5.1.1"),
      (ScriptedErr::QuotaTemp, 452u16, "4.2.2"),
      (ScriptedErr::TempAuth, 451u16, "4.7.1"),
      (
        ScriptedErr::TempInternal("500 permission denied quota exceeded"),
        451u16,
        "4.3.0",
      ),
      (
        ScriptedErr::Custom {
          code: 554,
          enhanced: EnhancedCode::POLICY_DENIED,
          msg: "explicit custom reject",
        },
        554u16,
        "5.7.1",
      ),
    ];

    for (err_val, want_code, want_enh) in cases {
      let err_msg = err_val.to_string();
      *next_err.borrow_mut() = Some(err_val);
      cli.write_raw(b"MAIL FROM:<a@sender.test>\r\n").await;
      assert_eq!(cli.read_reply().await.expect("mail").0, 250);
      cli.write_raw(b"RCPT TO:<u@local.test>\r\n").await;
      assert_eq!(cli.read_reply().await.expect("rcpt").0, 250);
      cli.write_raw(b"DATA\r\n").await;
      assert_eq!(cli.read_reply().await.expect("354").0, 354);
      cli.write_raw(b"Subject: probe\r\n\r\nhello\r\n.\r\n").await;
      let (code, text) = cli.read_reply().await.expect("commit reply");
      assert_eq!(code, want_code, "error '{err_msg}' got text '{text}'");
      assert!(
        text.starts_with(want_enh),
        "expected enhanced code '{want_enh}' in reply '{text}'"
      );
    }

    cli.write_raw(b"QUIT\r\n").await;
    assert_eq!(cli.read_reply().await.expect("221").0, 221);
    abort.abort();
    let _ = srv_task.await;
  }));
}

#[test]
fn ml12_submit_early_mail_from_rejection_aborts_before_rcpt_and_data() {
  let (exec, core, pool) = setup();
  let begin_cnt = Rc::new(Cell::new(0));
  let deliver = Rc::new(OwnershipSubmitDeliver {
    begin_cnt: Rc::clone(&begin_cnt),
  });

  exec.block_on(Box::pin(async {
    let listener = TcpListener::bind(core.clone(), "127.0.0.1:0").expect("bind 587");
    let addr = listener.local_addr().expect("addr");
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
        .serve_submit_listener(listener, Rc::new(FixedPrincipalAuth), deliver, &token)
        .await;
    });

    let mut cli = RawClient::plain(
      TcpStream::connect(core, addr).await.expect("connect"),
      Rc::clone(&pool),
    );
    assert_eq!(cli.read_reply().await.expect("220").0, 220);
    cli.write_raw(b"STARTTLS\r\n").await;
    assert_eq!(cli.read_reply().await.expect("220 tls").0, 220);
    cli.upgrade_tls("localhost").await;

    cli.write_raw(b"EHLO mua.example.test\r\n").await;
    assert_eq!(cli.read_reply().await.expect("ehlo").0, 250);

    let auth_tok = b64_encode(b"\0alice@example.test\0secret");
    cli
      .write_raw(format!("AUTH PLAIN {auth_tok}\r\n").as_bytes())
      .await;
    assert_eq!(cli.read_reply().await.expect("235").0, 235);

    // Cross-user spoofed MAIL FROM is rejected immediately before RCPT/DATA.
    cli.write_raw(b"MAIL FROM:<admin@example.test>\r\n").await;
    let (spoof_code, spoof_msg) = cli.read_reply().await.expect("spoof reject");
    assert_eq!(spoof_code, 553);
    assert!(spoof_msg.starts_with("5.7.1"));
    assert_eq!(
      begin_cnt.get(),
      0,
      "begin_submit must not run on rejected MAIL FROM"
    );

    // Owned subaddress sender succeeds through DATA.
    cli
      .write_raw(b"MAIL FROM:<alice+alerts@example.test>\r\n")
      .await;
    assert_eq!(cli.read_reply().await.expect("owned mail").0, 250);
    cli.write_raw(b"RCPT TO:<bob@remote.test>\r\n").await;
    assert_eq!(cli.read_reply().await.expect("rcpt").0, 250);
    cli.write_raw(b"DATA\r\n").await;
    assert_eq!(cli.read_reply().await.expect("354").0, 354);
    cli
      .write_raw(b"From: <alice+alerts@example.test>\r\nSubject: ok\r\n\r\nhi\r\n.\r\n")
      .await;
    assert_eq!(cli.read_reply().await.expect("250").0, 250);
    assert_eq!(begin_cnt.get(), 1);

    cli.write_raw(b"QUIT\r\n").await;
    assert_eq!(cli.read_reply().await.expect("221").0, 221);
    abort.abort();
    let _ = srv_task.await;
  }));
}

#[test]
fn ml14_auth_fail_delay_throttles_consecutive_bad_auth_attempts() {
  let (exec, core, pool) = setup();
  let deliver = Rc::new(OwnershipSubmitDeliver {
    begin_cnt: Rc::new(Cell::new(0)),
  });

  exec.block_on(Box::pin(async {
    let listener = TcpListener::bind(core.clone(), "127.0.0.1:0").expect("bind 587");
    let addr = listener.local_addr().expect("addr");
    let mut cfg = SmtpServerCfg::submit_587("submit.example.test");
    cfg.auth_fail_delay = Duration::from_millis(60);
    cfg.max_auth_fail = 3;
    let srv = Rc::new(SmtpServer::with_cert_store(
      cfg,
      test_cert_store(),
      Rc::clone(&pool),
    ));
    let abort = AbortSource::new();
    let token = abort.token();
    let srv_task = spawn_local(async move {
      let _ = srv
        .serve_submit_listener(listener, Rc::new(FixedPrincipalAuth), deliver, &token)
        .await;
    });

    let mut cli = RawClient::plain(
      TcpStream::connect(core, addr).await.expect("connect"),
      Rc::clone(&pool),
    );
    assert_eq!(cli.read_reply().await.expect("220").0, 220);
    cli.write_raw(b"STARTTLS\r\n").await;
    assert_eq!(cli.read_reply().await.expect("220 tls").0, 220);
    cli.upgrade_tls("localhost").await;
    cli.write_raw(b"EHLO mua.example.test\r\n").await;
    assert_eq!(cli.read_reply().await.expect("ehlo").0, 250);

    let bad_tok = b64_encode(b"\0alice@example.test\0wrong");
    let t0 = try_now_ns().expect("now");
    cli
      .write_raw(format!("AUTH PLAIN {bad_tok}\r\n").as_bytes())
      .await;
    assert_eq!(cli.read_reply().await.expect("535-1").0, 535);
    cli
      .write_raw(format!("AUTH PLAIN {bad_tok}\r\n").as_bytes())
      .await;
    assert_eq!(cli.read_reply().await.expect("535-2").0, 535);
    let t1 = try_now_ns().expect("now");
    assert!(
      t1.saturating_sub(t0) >= 120_000_000,
      "expected >= 120ms across two failed AUTH attempts, got {}ns",
      t1.saturating_sub(t0)
    );

    cli.write_raw(b"QUIT\r\n").await;
    assert_eq!(cli.read_reply().await.expect("221").0, 221);
    abort.abort();
    let _ = srv_task.await;
  }));
}
