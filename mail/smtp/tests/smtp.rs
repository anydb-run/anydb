//! Loopback integration and codec tests for `hio_smtp`.

#[cfg(any(feature = "recv", feature = "send"))]
use core::cell::{Cell, RefCell};
#[cfg(feature = "recv")]
use core::net::SocketAddr;
#[cfg(any(feature = "recv", feature = "send"))]
use std::rc::Rc;

#[cfg(feature = "send")]
use base64::{Engine as _, engine::general_purpose::STANDARD};
#[cfg(any(feature = "recv", feature = "send"))]
use hio_buf::{BufPool, LocalBufMut, WriteRentExt};
#[cfg(any(feature = "recv", feature = "send"))]
use hio_cert::{
  CertStore, CertStoreCfg, SharedCfg, StaticCert, SystemClock, client::client_config_builder,
};
#[cfg(any(feature = "recv", feature = "send"))]
use hio_cert_trait::{CertBundle, CertScope};
#[cfg(any(feature = "recv", feature = "send"))]
use hio_exec::{Executor, spawn_local, yield_now};
#[cfg(any(feature = "recv", feature = "send"))]
use hio_fixture::{KEY_PEM, LOCALHOST_CERT_DER, LOCALHOST_CERT_PEM};
#[cfg(any(feature = "recv", feature = "send"))]
use hio_mock::MockDriver;
#[cfg(any(feature = "recv", feature = "send"))]
use hio_net::NetCore;
#[cfg(any(feature = "recv", feature = "send"))]
use hio_smtp::{DeliverReply, SmtpDeliverSpi, SmtpServer, SmtpServerCfg};
#[cfg(feature = "recv")]
use hio_smtp::{EnvelopeVerdict, InboundMeta, RouteDecision, SmtpRouteSpi};
#[cfg(feature = "send")]
use hio_smtp::{SmtpAuthSpi, SubmitMeta, decode_auth_plain};
use hio_smtp::{
  extract_size_param, parse_cmd_line, parse_envelope_addr, parse_reply_code, sanitize_reply_msg,
  split_email_domain,
};
#[cfg(any(feature = "recv", feature = "send"))]
use hio_sync::AbortSource;
#[cfg(any(feature = "recv", feature = "send"))]
use hio_tcp::{TcpListener, TcpStream};
#[cfg(any(feature = "recv", feature = "send"))]
use hio_tls::{TlsConnector, TlsStream};
#[cfg(any(feature = "recv", feature = "send"))]
use hio_trait::{AsyncReadRent, DriverCfg};
#[cfg(any(feature = "recv", feature = "send"))]
use rustls::{ClientConfig, RootCertStore, pki_types::CertificateDer};

#[cfg(any(feature = "recv", feature = "send"))]
type MockExec = Executor<MockDriver, Rc<MockDriver>>;

#[cfg(any(feature = "recv", feature = "send"))]
fn setup() -> (MockExec, NetCore<MockDriver>, Rc<BufPool>) {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  let core = NetCore::new(driver);
  let pool = core.shared_pool();
  (exec, core, pool)
}

#[cfg(any(feature = "recv", feature = "send"))]
fn test_cert_store() -> CertStore<StaticCert, SystemClock> {
  let bundle = CertBundle::pem(LOCALHOST_CERT_PEM, KEY_PEM).with_scope(CertScope::Default);
  CertStore::new(
    StaticCert::new(bundle),
    SystemClock,
    CertStoreCfg::default(),
  )
}

#[cfg(any(feature = "recv", feature = "send"))]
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

#[cfg(any(feature = "recv", feature = "send"))]
enum ClientIo {
  Plain(TcpStream<MockDriver>),
  Tls(TlsStream<TcpStream<MockDriver>>),
}

#[cfg(any(feature = "recv", feature = "send"))]
struct TestClient {
  io: Option<ClientIo>,
  buf: Vec<u8>,
  pos: usize,
  pool: Rc<BufPool>,
}

#[cfg(any(feature = "recv", feature = "send"))]
impl TestClient {
  fn plain(tcp: TcpStream<MockDriver>, pool: Rc<BufPool>) -> Self {
    Self {
      io: Some(ClientIo::Plain(tcp)),
      buf: Vec::new(),
      pos: 0,
      pool,
    }
  }

  #[cfg(feature = "send")]
  fn tls(stream: TlsStream<TcpStream<MockDriver>>, pool: Rc<BufPool>) -> Self {
    Self {
      io: Some(ClientIo::Tls(stream)),
      buf: Vec::new(),
      pos: 0,
      pool,
    }
  }

  async fn write_raw(&mut self, data: &[u8]) {
    let mut tx = LocalBufMut::with_cap(data.len());
    tx.put_slice(data);
    let frozen = tx.freeze();
    let res = match self.io.as_mut().expect("io") {
      ClientIo::Plain(tcp) => tcp.write_all(frozen).await.0,
      ClientIo::Tls(tls) => tls.write_all(frozen).await.0,
    };
    res.expect("write_all");
  }

  async fn read_line(&mut self) -> String {
    loop {
      if let Some(rel) = self.buf[self.pos..].iter().position(|&b| b == b'\n') {
        let len = rel + 1;
        let line = String::from_utf8(self.buf[self.pos..self.pos + len].to_vec()).expect("utf8");
        self.pos += len;
        if self.pos == self.buf.len() {
          self.buf.clear();
          self.pos = 0;
        }
        return line;
      }
      let rx = LocalBufMut::with_cap(4096);
      let (res, out) = match self.io.as_mut().expect("io") {
        ClientIo::Plain(tcp) => tcp.read(rx).await,
        ClientIo::Tls(tls) => tls.read(rx).await,
      };
      let n = res.expect("read");
      assert!(n > 0, "unexpected EOF waiting for SMTP reply");
      self.buf.extend_from_slice(&out.as_slice()[..n]);
    }
  }

  async fn read_reply(&mut self) -> (u16, String) {
    let mut body = String::new();
    loop {
      let line = self.read_line().await;
      let (code, more, text) = parse_reply_code(&line).expect("reply code");
      if !body.is_empty() {
        body.push('\n');
      }
      body.push_str(text);
      if !more {
        return (code, body);
      }
    }
  }

  async fn upgrade_tls(&mut self, sni: &str) {
    let Some(ClientIo::Plain(tcp)) = self.io.take() else {
      panic!("expected plaintext socket");
    };
    let connector = TlsConnector::new(test_client_tls_cfg(), Rc::clone(&self.pool));
    let tls = connector.connect(sni, tcp).await.expect("tls connect");
    self.buf.clear();
    self.pos = 0;
    self.io = Some(ClientIo::Tls(tls));
  }
}

#[cfg(any(feature = "recv", feature = "send"))]
#[derive(Clone, Default)]
struct StoredMail {
  #[cfg(feature = "recv")]
  inbound_sender: String,
  #[cfg(feature = "recv")]
  inbound_rcpt_li: Vec<(String, String)>,
  #[cfg(feature = "send")]
  submit_principal: String,
  #[cfg(feature = "send")]
  submit_rcpt_li: Vec<String>,
  tls_used: bool,
  body: Vec<u8>,
}

#[cfg(any(feature = "recv", feature = "send"))]
#[derive(Default)]
struct CaptureDeliver {
  mail_li: Rc<RefCell<Vec<StoredMail>>>,
  abort_cnt: Rc<Cell<usize>>,
}

#[cfg(any(feature = "recv", feature = "send"))]
impl SmtpDeliverSpi for CaptureDeliver {
  type Tx = StoredMail;
  type Err = &'static str;
  #[cfg(feature = "recv")]
  type RouteCtx = String;
  #[cfg(feature = "send")]
  type Principal = String;

  #[cfg(feature = "recv")]
  async fn begin_inbound(&self, meta: &InboundMeta<Self::RouteCtx>) -> Result<Self::Tx, Self::Err> {
    Ok(StoredMail {
      inbound_sender: meta.sender.clone(),
      inbound_rcpt_li: meta.rcpt_li.clone(),
      #[cfg(feature = "send")]
      submit_principal: String::new(),
      #[cfg(feature = "send")]
      submit_rcpt_li: Vec::new(),
      tls_used: meta.tls_used,
      body: Vec::new(),
    })
  }

  #[cfg(feature = "send")]
  async fn begin_submit(&self, meta: &SubmitMeta<Self::Principal>) -> Result<Self::Tx, Self::Err> {
    Ok(StoredMail {
      #[cfg(feature = "recv")]
      inbound_sender: String::new(),
      #[cfg(feature = "recv")]
      inbound_rcpt_li: Vec::new(),
      submit_principal: meta.principal.clone(),
      submit_rcpt_li: meta.rcpt_li.clone(),
      tls_used: meta.tls_used,
      body: Vec::new(),
    })
  }

  async fn write_chunk(&self, tx: &mut Self::Tx, chunk: &[u8]) -> Result<(), Self::Err> {
    tx.body.extend_from_slice(chunk);
    Ok(())
  }

  async fn commit(&self, tx: Self::Tx) -> Result<DeliverReply, Self::Err> {
    let mut list = self.mail_li.borrow_mut();
    let id = format!("Q{:04}", list.len() + 1);
    list.push(tx);
    Ok(DeliverReply::queued(id))
  }

  async fn abort(&self, _tx: Self::Tx) {
    self.abort_cnt.set(self.abort_cnt.get() + 1);
  }
}

#[cfg(feature = "recv")]
struct TestRoute;

#[cfg(feature = "recv")]
impl SmtpRouteSpi for TestRoute {
  type RouteCtx = String;
  type Err = &'static str;

  async fn check_mail_from(
    &self,
    _peer: SocketAddr,
    _ehlo: &str,
    sender: &str,
  ) -> Result<EnvelopeVerdict, Self::Err> {
    if sender == "blocked@example.test" {
      Ok(EnvelopeVerdict::PermFail {
        code: 550,
        msg: "5.7.1 Sender rejected".to_owned(),
      })
    } else {
      Ok(EnvelopeVerdict::Accept)
    }
  }

  async fn check_rcpt_to(
    &self,
    _peer: SocketAddr,
    _ehlo: &str,
    _sender: &str,
    rcpt: &str,
  ) -> Result<RouteDecision<Self::RouteCtx>, Self::Err> {
    if rcpt.starts_with("bad@") {
      Ok(RouteDecision::PermFail {
        code: 550,
        msg: "5.1.1 User unknown".to_owned(),
      })
    } else {
      Ok(RouteDecision::Accept(format!("box:{rcpt}")))
    }
  }
}

#[cfg(feature = "send")]
struct TestAuth;

#[cfg(feature = "send")]
impl SmtpAuthSpi for TestAuth {
  type Principal = String;
  type Err = &'static str;

  async fn verify(
    &self,
    _host: &str,
    user: &str,
    pass: &[u8],
  ) -> Result<Option<Self::Principal>, Self::Err> {
    if user == "alice@example.test" && pass == b"s3cr3t!" {
      Ok(Some(format!("uid:{user}")))
    } else {
      Ok(None)
    }
  }
}

#[test]
fn proto_parsers_and_sanitizers() {
  assert_eq!(
    parse_cmd_line("mail from:<a@example.test>\r\n"),
    Some(("MAIL".to_owned(), "from:<a@example.test>"))
  );
  assert_eq!(
    parse_cmd_line("STARTTLS\t\r\n"),
    Some(("STARTTLS".to_owned(), ""))
  );
  assert_eq!(parse_cmd_line("\r\n"), None);

  assert_eq!(
    parse_envelope_addr("FROM:<>", "FROM", true),
    Some(String::new())
  );
  assert_eq!(parse_envelope_addr("FROM:<>", "FROM", false), None);
  assert_eq!(
    parse_envelope_addr("FROM:<alice@example.test> SIZE=2048", "FROM", true),
    Some("alice@example.test".to_owned())
  );
  assert_eq!(
    extract_size_param("FROM:<alice@example.test> SIZE=2048 BODY=8BITMIME"),
    Some(2048)
  );
  assert_eq!(
    parse_envelope_addr("FROM:alice@example.test", "FROM", true),
    None
  );
  assert_eq!(parse_envelope_addr("TO:<a@b@c.test>", "TO", false), None);
  assert_eq!(
    split_email_domain("alice@example.test"),
    Some("example.test")
  );
  assert_eq!(
    parse_reply_code("250-PIPELINING\r\n"),
    Some((250, true, "PIPELINING"))
  );
  assert_eq!(parse_reply_code("250 OK\r\n"), Some((250, false, "OK")));
  assert_eq!(parse_reply_code("221"), Some((221, false, "")));
  assert_eq!(sanitize_reply_msg("ok\r\n250 injected"), "ok  250 injected");
}

#[cfg(feature = "send")]
#[test]
fn proto_auth_plain_decode() {
  let encoded = STANDARD.encode(b"\0alice@example.test\0p@ss\x01");
  assert_eq!(
    decode_auth_plain(&encoded),
    Some(("alice@example.test".to_owned(), b"p@ss\x01".to_vec()))
  );
  assert_eq!(decode_auth_plain("not-valid-base64!!!"), None);
}

#[cfg(feature = "recv")]
#[test]
fn inbound_25_dot_unstuff_reject_size_and_starttls() {
  let (exec, core, pool) = setup();
  let mail_li = Rc::new(RefCell::new(Vec::new()));
  let abort_cnt = Rc::new(Cell::new(0));
  let deliver = CaptureDeliver {
    mail_li: Rc::clone(&mail_li),
    abort_cnt: Rc::clone(&abort_cnt),
  };

  exec.block_on(async {
    let listener = TcpListener::bind(core.clone(), "127.0.0.1:0").expect("bind 25");
    let addr = listener.local_addr().expect("addr");

    let mut cfg = SmtpServerCfg::inbound("mx.example.test");
    cfg.max_msg_byte = 128;
    let server = Rc::new(SmtpServer::with_cert_store(
      cfg,
      test_cert_store(),
      Rc::clone(&pool),
    ));
    let abort = AbortSource::new();
    let token = abort.token();

    let srv_task = spawn_local(async move {
      server
        .serve_inbound_listener(listener, Rc::new(TestRoute), Rc::new(deliver), &token)
        .await
        .expect("serve inbound");
    });

    let tcp = TcpStream::connect(core, addr).await.expect("connect");
    let mut cli = TestClient::plain(tcp, pool);
    assert_eq!(cli.read_reply().await.0, 220);

    cli.write_raw(b"EHLO client.example\r\n").await;
    let (code, ehlo_txt) = cli.read_reply().await;
    assert_eq!(code, 250);
    assert!(ehlo_txt.contains("STARTTLS"));
    assert!(!ehlo_txt.contains("AUTH"));

    // Upgrade via opportunistic STARTTLS and ensure session requires fresh EHLO.
    cli.write_raw(b"STARTTLS\r\n").await;
    assert_eq!(cli.read_reply().await.0, 220);
    cli.upgrade_tls("localhost").await;

    cli.write_raw(b"MAIL FROM:<>\r\n").await;
    assert_eq!(cli.read_reply().await.0, 503);

    cli.write_raw(b"EHLO client.example\r\n").await;
    let (code, ehlo_tls) = cli.read_reply().await;
    assert_eq!(code, 250);
    assert!(!ehlo_tls.contains("STARTTLS"));

    // SIZE parameter rejection.
    cli.write_raw(b"MAIL FROM:<> SIZE=999\r\n").await;
    assert_eq!(cli.read_reply().await.0, 552);

    // Pipelined valid envelope + one rejected recipient.
    cli
      .write_raw(b"MAIL FROM:<>\r\nRCPT TO:<bad@example.test>\r\nRCPT TO:<ok@example.test>\r\n")
      .await;
    assert_eq!(cli.read_reply().await.0, 250);
    assert_eq!(cli.read_reply().await.0, 550);
    assert_eq!(cli.read_reply().await.0, 250);

    cli.write_raw(b"DATA\r\n").await;
    assert_eq!(cli.read_reply().await.0, 354);
    cli
      .write_raw(b"Subject: hi\r\n\r\n..dot line\r\nplain\r\n.\r\n")
      .await;
    let (data_code, data_msg) = cli.read_reply().await;
    assert_eq!(data_code, 250);
    assert!(data_msg.contains("queued as Q0001"));

    // Streamed DATA overflow triggers abort + 552.
    cli
      .write_raw(b"MAIL FROM:<sender@example.test>\r\nRCPT TO:<ok@example.test>\r\nDATA\r\n")
      .await;
    assert_eq!(cli.read_reply().await.0, 250);
    assert_eq!(cli.read_reply().await.0, 250);
    assert_eq!(cli.read_reply().await.0, 354);
    let big = format!("{}\r\n.\r\n", "A".repeat(200));
    cli.write_raw(big.as_bytes()).await;
    assert_eq!(cli.read_reply().await.0, 552);

    cli.write_raw(b"QUIT\r\n").await;
    assert_eq!(cli.read_reply().await.0, 221);

    abort.abort();
    yield_now().await;
    let _ = srv_task.await;
  });

  assert_eq!(abort_cnt.get(), 1);
  let stored = mail_li.borrow();
  assert_eq!(stored.len(), 1);
  assert_eq!(stored[0].inbound_sender, "");
  assert_eq!(
    stored[0].inbound_rcpt_li,
    vec![(
      "ok@example.test".to_owned(),
      "box:ok@example.test".to_owned()
    )]
  );
  assert!(stored[0].tls_used);
  assert_eq!(stored[0].body, b"Subject: hi\r\n\r\n.dot line\r\nplain\r\n");
}

#[cfg(feature = "send")]
#[test]
fn submit_465_implicit_tls_plain_and_login_auth() {
  let (exec, core, pool) = setup();
  let mail_li = Rc::new(RefCell::new(Vec::new()));
  let deliver = CaptureDeliver {
    mail_li: Rc::clone(&mail_li),
    abort_cnt: Rc::new(Cell::new(0)),
  };

  exec.block_on(async {
    let listener = TcpListener::bind(core.clone(), "127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("addr");
    let cfg = SmtpServerCfg::submit_465("smtp.example.test");
    let server = Rc::new(SmtpServer::with_cert_store(
      cfg,
      test_cert_store(),
      Rc::clone(&pool),
    ));
    let abort = AbortSource::new();
    let token = abort.token();

    let srv_task = spawn_local(async move {
      server
        .serve_submit_listener(listener, Rc::new(TestAuth), Rc::new(deliver), &token)
        .await
        .expect("serve 465");
    });

    let tcp = TcpStream::connect(core.clone(), addr)
      .await
      .expect("connect");
    let connector = TlsConnector::new(test_client_tls_cfg(), Rc::clone(&pool));
    let tls = connector
      .connect("localhost", tcp)
      .await
      .expect("tls connect");
    let mut cli = TestClient::tls(tls, Rc::clone(&pool));
    assert_eq!(cli.read_reply().await.0, 220);

    cli.write_raw(b"EHLO mua.example\r\n").await;
    let (code, ehlo_txt) = cli.read_reply().await;
    assert_eq!(code, 250);
    assert!(ehlo_txt.contains("AUTH PLAIN LOGIN"));
    assert!(!ehlo_txt.contains("STARTTLS"));

    // Unauthenticated MAIL FROM rejected.
    cli.write_raw(b"MAIL FROM:<alice@example.test>\r\n").await;
    assert_eq!(cli.read_reply().await.0, 530);

    // Wrong password returns 535.
    let bad = STANDARD.encode(b"\0alice@example.test\0wrong");
    cli
      .write_raw(format!("AUTH PLAIN {bad}\r\n").as_bytes())
      .await;
    assert_eq!(cli.read_reply().await.0, 535);

    // Valid AUTH PLAIN succeeds and delivers.
    let good = STANDARD.encode(b"\0alice@example.test\0s3cr3t!");
    cli
      .write_raw(format!("AUTH PLAIN {good}\r\n").as_bytes())
      .await;
    assert_eq!(cli.read_reply().await.0, 235);

    cli
      .write_raw(b"MAIL FROM:<alice@example.test>\r\nRCPT TO:<bob@example.test>\r\nDATA\r\n")
      .await;
    assert_eq!(cli.read_reply().await.0, 250);
    assert_eq!(cli.read_reply().await.0, 250);
    assert_eq!(cli.read_reply().await.0, 354);
    cli.write_raw(b"Subject: plain\r\n\r\nhello\r\n.\r\n").await;
    assert_eq!(cli.read_reply().await.0, 250);

    cli.write_raw(b"QUIT\r\n").await;
    assert_eq!(cli.read_reply().await.0, 221);

    // Second connection using AUTH LOGIN over implicit TLS.
    let tcp2 = TcpStream::connect(core, addr).await.expect("connect 2");
    let tls2 = connector
      .connect("localhost", tcp2)
      .await
      .expect("tls connect 2");
    let mut cli2 = TestClient::tls(tls2, pool);
    assert_eq!(cli2.read_reply().await.0, 220);
    cli2.write_raw(b"EHLO mua.example\r\n").await;
    assert_eq!(cli2.read_reply().await.0, 250);
    cli2.write_raw(b"AUTH LOGIN\r\n").await;
    assert_eq!(cli2.read_reply().await.0, 334);
    let u = STANDARD.encode(b"alice@example.test");
    cli2.write_raw(format!("{u}\r\n").as_bytes()).await;
    assert_eq!(cli2.read_reply().await.0, 334);
    let p = STANDARD.encode(b"s3cr3t!");
    cli2.write_raw(format!("{p}\r\n").as_bytes()).await;
    assert_eq!(cli2.read_reply().await.0, 235);
    cli2
      .write_raw(b"MAIL FROM:<alice@example.test>\r\nRCPT TO:<dave@example.test>\r\nDATA\r\n")
      .await;
    assert_eq!(cli2.read_reply().await.0, 250);
    assert_eq!(cli2.read_reply().await.0, 250);
    assert_eq!(cli2.read_reply().await.0, 354);
    cli2
      .write_raw(b"Subject: login\r\n\r\nhello2\r\n.\r\n")
      .await;
    assert_eq!(cli2.read_reply().await.0, 250);
    cli2.write_raw(b"QUIT\r\n").await;
    assert_eq!(cli2.read_reply().await.0, 221);

    abort.abort();
    yield_now().await;
    let _ = srv_task.await;
  });

  let stored = mail_li.borrow();
  assert_eq!(stored.len(), 2);
  assert_eq!(stored[0].submit_principal, "uid:alice@example.test");
  assert_eq!(
    stored[0].submit_rcpt_li,
    vec!["bob@example.test".to_owned()]
  );
  assert!(stored[0].tls_used);
  assert_eq!(stored[1].submit_principal, "uid:alice@example.test");
  assert_eq!(
    stored[1].submit_rcpt_li,
    vec!["dave@example.test".to_owned()]
  );
  assert!(stored[1].tls_used);
}

#[cfg(feature = "send")]
#[test]
fn submit_465_auth_login_and_587_mandatory_starttls() {
  let (exec, core, pool) = setup();
  let mail_li = Rc::new(RefCell::new(Vec::new()));
  let deliver = CaptureDeliver {
    mail_li: Rc::clone(&mail_li),
    abort_cnt: Rc::new(Cell::new(0)),
  };

  exec.block_on(async {
    // Port 587 server.
    let listener = TcpListener::bind(core.clone(), "127.0.0.1:0").expect("bind 587");
    let addr = listener.local_addr().expect("addr");
    let cfg = SmtpServerCfg::submit_587("submit.example.test");
    let server = Rc::new(SmtpServer::with_cert_store(
      cfg,
      test_cert_store(),
      Rc::clone(&pool),
    ));
    let abort = AbortSource::new();
    let token = abort.token();

    let srv_task = spawn_local(async move {
      server
        .serve_submit_listener(listener, Rc::new(TestAuth), Rc::new(deliver), &token)
        .await
        .expect("serve 587");
    });

    let tcp = TcpStream::connect(core, addr).await.expect("connect");
    let mut cli = TestClient::plain(tcp, pool);
    assert_eq!(cli.read_reply().await.0, 220);

    // Before STARTTLS: AUTH is hidden and rejected.
    cli.write_raw(b"EHLO mua.example\r\n").await;
    let (code, ehlo_plain) = cli.read_reply().await;
    assert_eq!(code, 250);
    assert!(ehlo_plain.contains("STARTTLS"));
    assert!(!ehlo_plain.contains("AUTH"));

    let good = STANDARD.encode(b"\0alice@example.test\0s3cr3t!");
    cli
      .write_raw(format!("AUTH PLAIN {good}\r\n").as_bytes())
      .await;
    assert_eq!(cli.read_reply().await.0, 538);

    cli.write_raw(b"MAIL FROM:<alice@example.test>\r\n").await;
    assert_eq!(cli.read_reply().await.0, 530);

    // Upgrade via STARTTLS -> AUTH LOGIN becomes available.
    cli.write_raw(b"STARTTLS\r\n").await;
    assert_eq!(cli.read_reply().await.0, 220);
    cli.upgrade_tls("localhost").await;

    cli.write_raw(b"EHLO mua.example\r\n").await;
    let (code, ehlo_tls) = cli.read_reply().await;
    assert_eq!(code, 250);
    assert!(ehlo_tls.contains("AUTH PLAIN LOGIN"));
    assert!(!ehlo_tls.contains("STARTTLS"));

    cli.write_raw(b"AUTH LOGIN\r\n").await;
    assert_eq!(cli.read_reply().await.0, 334);
    let u = STANDARD.encode(b"alice@example.test");
    cli.write_raw(format!("{u}\r\n").as_bytes()).await;
    assert_eq!(cli.read_reply().await.0, 334);
    let p = STANDARD.encode(b"s3cr3t!");
    cli.write_raw(format!("{p}\r\n").as_bytes()).await;
    assert_eq!(cli.read_reply().await.0, 235);

    cli
      .write_raw(b"MAIL FROM:<alice@example.test>\r\nRCPT TO:<carol@example.test>\r\nDATA\r\n")
      .await;
    assert_eq!(cli.read_reply().await.0, 250);
    assert_eq!(cli.read_reply().await.0, 250);
    assert_eq!(cli.read_reply().await.0, 354);
    cli
      .write_raw(b"Subject: starttls\r\n\r\nbody\r\n.\r\n")
      .await;
    assert_eq!(cli.read_reply().await.0, 250);

    cli.write_raw(b"QUIT\r\n").await;
    assert_eq!(cli.read_reply().await.0, 221);

    abort.abort();
    yield_now().await;
    let _ = srv_task.await;
  });

  let stored = mail_li.borrow();
  assert_eq!(stored.len(), 1);
  assert_eq!(stored[0].submit_principal, "uid:alice@example.test");
  assert_eq!(
    stored[0].submit_rcpt_li,
    vec!["carol@example.test".to_owned()]
  );
  assert!(stored[0].tls_used);
}

#[cfg(feature = "recv")]
#[test]
fn idle_smtp_sessions_hold_zero_pooled_blocks() {
  let (exec, core, _cli_pool) = setup();
  let srv_pool = Rc::new(BufPool::new());
  let deliver = CaptureDeliver::default();

  exec.block_on(async {
    let listener = TcpListener::bind(core.clone(), "127.0.0.1:0").expect("bind 25");
    let addr = listener.local_addr().expect("addr");
    let server = Rc::new(SmtpServer::plaintext(
      SmtpServerCfg::inbound("mx.example.test"),
      Rc::clone(&srv_pool),
    ));
    let deliver = Rc::new(deliver);

    let mut srv_tasks = Vec::new();
    let mut clients = Vec::new();
    for _ in 0..32 {
      let srv = Rc::clone(&server);
      let del = Rc::clone(&deliver);
      let accept_fut = listener.accept();
      let cli_fut = TcpStream::connect(core.clone(), addr);
      let (accepted, cli_tcp) = hio_exec::join(accept_fut, cli_fut).await;
      let (stream, peer) = accepted.expect("accept");
      let cli_tcp = cli_tcp.expect("connect");
      srv_tasks.push(spawn_local(async move {
        let _ = srv
          .serve_inbound_conn(stream, peer, &TestRoute, del.as_ref())
          .await;
      }));
      let mut cli = TestClient::plain(cli_tcp, core.shared_pool());
      assert_eq!(cli.read_reply().await.0, 220);
      cli.write_raw(b"EHLO peer.example\r\n").await;
      assert_eq!(cli.read_reply().await.0, 250);
      clients.push(cli);
    }

    // Let all server tasks finish draining their EHLO buffers and park waiting on next command.
    yield_now().await;
    assert_eq!(
      srv_pool.total_live_block_cnt(),
      0,
      "idle SMTP sessions must return all read/write buffers to BufPool"
    );

    for mut cli in clients {
      cli.write_raw(b"QUIT\r\n").await;
      assert_eq!(cli.read_reply().await.0, 221);
    }
    yield_now().await;
    for task in srv_tasks {
      let _ = task.await;
    }
    assert_eq!(srv_pool.total_live_block_cnt(), 0);
  });
}

#[cfg(feature = "recv")]
#[test]
fn stream_1mib_data_reuses_bounded_pool_blocks() {
  let (exec, core, _cli_pool) = setup();
  let srv_pool = Rc::new(BufPool::new());
  let mail_li = Rc::new(RefCell::new(Vec::new()));
  let deliver = CaptureDeliver {
    mail_li: Rc::clone(&mail_li),
    abort_cnt: Rc::new(Cell::new(0)),
  };

  exec.block_on(async {
    let listener = TcpListener::bind(core.clone(), "127.0.0.1:0").expect("bind 25");
    let addr = listener.local_addr().expect("addr");
    let server = Rc::new(SmtpServer::plaintext(
      SmtpServerCfg::inbound("mx.example.test"),
      Rc::clone(&srv_pool),
    ));
    let abort = AbortSource::new();
    let token = abort.token();
    let srv_task = spawn_local(async move {
      server
        .serve_inbound_listener(listener, Rc::new(TestRoute), Rc::new(deliver), &token)
        .await
        .expect("serve");
    });

    let tcp = TcpStream::connect(core.clone(), addr)
      .await
      .expect("connect");
    let mut cli = TestClient::plain(tcp, core.shared_pool());
    assert_eq!(cli.read_reply().await.0, 220);
    cli
      .write_raw(
        b"EHLO big.example\r\nMAIL FROM:<a@big.example>\r\nRCPT TO:<u@example.test>\r\nDATA\r\n",
      )
      .await;
    assert_eq!(cli.read_reply().await.0, 250);
    assert_eq!(cli.read_reply().await.0, 250);
    assert_eq!(cli.read_reply().await.0, 250);
    assert_eq!(cli.read_reply().await.0, 354);

    let line = b"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcd\r\n";
    let repeat_cnt = 16 * 1024;
    let mut chunk = Vec::with_capacity(line.len() * 256);
    for _ in 0..256 {
      chunk.extend_from_slice(line);
    }
    for _ in 0..(repeat_cnt / 256) {
      cli.write_raw(&chunk).await;
    }
    cli.write_raw(b".\r\n").await;
    assert_eq!(cli.read_reply().await.0, 250);

    cli.write_raw(b"QUIT\r\n").await;
    assert_eq!(cli.read_reply().await.0, 221);

    abort.abort();
    yield_now().await;
    let _ = srv_task.await;

    assert_eq!(srv_pool.total_live_block_cnt(), 0);
    assert!(
      srv_pool.total_arena_cnt() <= 2,
      "1 MiB streaming should reuse bounded pool arenas, got {}",
      srv_pool.total_arena_cnt()
    );
    let stored = mail_li.borrow();
    assert_eq!(stored.len(), 1);
    assert_eq!(stored[0].body.len(), line.len() * repeat_cnt);
  });
}
