//! Regression and protocol-hardening tests for ML11, ML14, ML16, and ML22.

#![cfg(all(feature = "recv", feature = "send"))]

use core::{
  cell::{Cell, RefCell},
  net::{IpAddr, SocketAddr},
  time::Duration,
};
use std::rc::Rc;

use base64::{Engine as _, engine::general_purpose::STANDARD};
use dns_wire::{CLASS_IN, Header, Message, QType, RCode, RData, ResourceRecord};
use hio_buf::{BufPool, LocalBufMut, WriteRentExt};
use hio_cert::{
  CertStore, CertStoreCfg, SharedCfg, StaticCert, SystemClock, client::client_config_builder,
};
use hio_cert_trait::{CertBundle, CertScope};
use hio_conn::{DialContext, DialOutcome, SourceIpPickerSpi};
use hio_dns::hio_udp::UdpSock;
use hio_exec::{Executor, sleep, spawn_local, yield_now};
use hio_fixture::{KEY_PEM, LOCALHOST_CERT_DER, LOCALHOST_CERT_PEM};
use hio_mock::MockDriver;
use hio_net::NetCore;
use hio_smtp::{
  DaneCertVerifier, DeliverReply, DkimSignMaterial, EnvelopeVerdict, InboundMeta, RouteDecision,
  SendOutcome, SmtpAuthSpi, SmtpClient, SmtpClientCfg, SmtpDeliverSpi, SmtpOutboundSpi,
  SmtpRouteSpi, SmtpServer, SmtpServerCfg, SubmitMeta, decode_auth_plain, extract_size_param,
  format_ehlo_reply, parse_cmd_line, parse_envelope_addr,
};
use hio_sync::AbortSource;
use hio_tcp::{TcpListener, TcpStream};
use hio_tls::{TlsConnector, TlsStream};
use hio_trait::{AsyncReadRent, DriverCfg};
use rustls::{
  CertificateError, ClientConfig, Error as RustlsError, RootCertStore,
  client::danger::{ServerCertVerified, ServerCertVerifier},
  pki_types::{CertificateDer, ServerName, UnixTime},
};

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

fn test_client_tls_cfg(with_localhost_ca: bool) -> SharedCfg<ClientConfig> {
  let mut roots = RootCertStore::empty();
  if with_localhost_ca {
    roots
      .add(CertificateDer::from(LOCALHOST_CERT_DER.to_vec()))
      .expect("add localhost cert");
  }
  let cfg = client_config_builder()
    .expect("client config builder")
    .with_root_certificates(roots)
    .with_no_client_auth();
  SharedCfg::new(cfg)
}

/// Computes SHA-256 via `rustls_graviola_quic`'s FIPS provider (independent of `dane.rs`).
fn independent_sha256(data: &[u8]) -> Vec<u8> {
  let provider = rustls_graviola_quic::default_provider();
  let hash_alg = provider
    .cipher_suites
    .iter()
    .find_map(|cs| cs.tls13().map(|s| s.common.hash_provider))
    .expect("sha256 suite");
  hash_alg.hash(data).as_ref().to_vec()
}

/// Extracts SPKI DER by locating the SubjectPublicKeyInfo sequence in `LOCALHOST_CERT_DER`.
fn independent_spki_der(cert_der: &[u8]) -> Vec<u8> {
  fn read_tlv(buf: &[u8]) -> (u8, &[u8], &[u8]) {
    let tag = buf[0];
    let (len, hdr) = if buf[1] & 0x80 == 0 {
      (usize::from(buf[1]), 2)
    } else {
      let cnt = usize::from(buf[1] & 0x7f);
      let mut val = 0usize;
      for &b in &buf[2..2 + cnt] {
        val = (val << 8) | usize::from(b);
      }
      (val, 2 + cnt)
    };
    (tag, &buf[hdr..hdr + len], &buf[hdr + len..])
  }
  let (_, cert_body, _) = read_tlv(cert_der);
  let (_, mut tbs, _) = read_tlv(cert_body);
  let (tag0, _, rest) = read_tlv(tbs);
  tbs = rest;
  if tag0 == 0xa0 {
    let (_, _, rest2) = read_tlv(tbs);
    tbs = rest2;
  }
  for _ in 0..4 {
    let (_, _, rest_i) = read_tlv(tbs);
    tbs = rest_i;
  }
  let (tag, spki_val, rem) = read_tlv(tbs);
  assert_eq!(tag, 0x30);
  let total_len = tbs.len() - rem.len();
  assert!(spki_val.len() < total_len);
  tbs[..total_len].to_vec()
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
    assert!(self.try_write_raw(data).await, "unexpected write failure");
  }

  async fn try_write_raw(&mut self, data: &[u8]) -> bool {
    let mut tx = LocalBufMut::with_cap(data.len().max(1));
    tx.put_slice(data);
    let frozen = tx.freeze();
    let res = match self.io.as_mut().expect("io") {
      ClientIo::Plain(tcp) => tcp.write_all(frozen).await.0,
      ClientIo::Tls(tls) => tls.write_all(frozen).await.0,
    };
    res.is_ok()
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
      let n = match res {
        Ok(n) => n,
        Err(_) => return None,
      };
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
      let (code, more, text) = hio_smtp::parse_reply_code(&line)?;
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
    let connector = TlsConnector::new(test_client_tls_cfg(true), Rc::clone(&self.pool));
    let tls = connector.connect(sni, tcp).await.expect("tls connect");
    self.buf.clear();
    self.pos = 0;
    self.io = Some(ClientIo::Tls(tls));
  }
}

#[derive(Default)]
struct RecordingRoute {
  mail_from_cnt: Rc<Cell<usize>>,
}

impl SmtpRouteSpi for RecordingRoute {
  type RouteCtx = String;
  type Err = &'static str;

  async fn check_mail_from(
    &self,
    _peer: SocketAddr,
    _ehlo: &str,
    _sender: &str,
  ) -> Result<EnvelopeVerdict, Self::Err> {
    self.mail_from_cnt.set(self.mail_from_cnt.get() + 1);
    Ok(EnvelopeVerdict::Accept)
  }

  async fn check_rcpt_to(
    &self,
    _peer: SocketAddr,
    _ehlo: &str,
    _sender: &str,
    rcpt: &str,
  ) -> Result<RouteDecision<Self::RouteCtx>, Self::Err> {
    Ok(RouteDecision::Accept(format!("box:{rcpt}")))
  }
}

#[derive(Default)]
struct CaptureDeliver {
  mail_li: Rc<RefCell<Vec<Vec<u8>>>>,
  abort_cnt: Rc<Cell<usize>>,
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
    let id = format!("Q{}", list.len() + 1);
    list.push(tx);
    Ok(DeliverReply::queued(id))
  }

  async fn abort(&self, _tx: Self::Tx) {
    self.abort_cnt.set(self.abort_cnt.get() + 1);
  }
}

struct CaptureIpAuth {
  seen_hosts: Rc<RefCell<Vec<String>>>,
}

impl SmtpAuthSpi for CaptureIpAuth {
  type Principal = String;
  type Err = &'static str;

  async fn verify(
    &self,
    host: &str,
    user: &str,
    pass: &[u8],
  ) -> Result<Option<Self::Principal>, Self::Err> {
    self.seen_hosts.borrow_mut().push(host.to_owned());
    if user == "alice@example.test" && pass == b"good" {
      Ok(Some("alice".to_owned()))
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

struct SimpleOutbound;

impl SmtpOutboundSpi for SimpleOutbound {
  type Picker = NoopPicker;
  type Err = &'static str;

  fn picker(&self) -> &Self::Picker {
    &NoopPicker
  }

  async fn helo_host(&self, _src_ip: IpAddr, _sender_domain: &str) -> Result<String, Self::Err> {
    Ok("mta.sender.test".to_owned())
  }

  async fn dkim_key(&self, _sender_domain: &str) -> Result<Vec<DkimSignMaterial>, Self::Err> {
    Ok(Vec::new())
  }
}

#[test]
fn ml11_rejects_bare_cr_lf_smuggling_in_commands_and_data() {
  assert_eq!(parse_cmd_line("NOOP\n"), None);
  assert_eq!(parse_cmd_line("NOOP\r"), None);
  assert_eq!(parse_cmd_line("NOOP\rEHLO x\r\n"), None);
  assert_eq!(parse_cmd_line("NOOP\r\n"), Some(("NOOP".to_owned(), "")));

  let smuggle_payloads: [&[u8]; 5] = [
    b"Subject: x\r\n\r\nbody.\nMAIL FROM:<evil@attacker.test>\r\n\r\n.\r\n",
    b"Subject: x\r\n\r\nbody\r.\r\nMAIL FROM:<evil@attacker.test>\r\n\r\n.\r\n",
    b"Subject: x\r\n\r\nbody\n.\r\nMAIL FROM:<evil@attacker.test>\r\n\r\n.\r\n",
    b"Subject: x\r\n\r\nbody\r\n.\nMAIL FROM:<evil@attacker.test>\r\n\r\n.\r\n",
    b"Subject: x\r\n\r\nbare\rcr\r\n.\r\nMAIL FROM:<evil@attacker.test>\r\n",
  ];

  for payload in smuggle_payloads {
    let (exec, core, pool) = setup();
    let mail_from_cnt = Rc::new(Cell::new(0));
    let route = RecordingRoute {
      mail_from_cnt: Rc::clone(&mail_from_cnt),
    };
    let mail_li = Rc::new(RefCell::new(Vec::new()));
    let abort_cnt = Rc::new(Cell::new(0));
    let deliver = CaptureDeliver {
      mail_li: Rc::clone(&mail_li),
      abort_cnt: Rc::clone(&abort_cnt),
    };

    exec.block_on(async {
      let listener = TcpListener::bind(core.clone(), "127.0.0.1:0").expect("bind");
      let addr = listener.local_addr().expect("addr");
      let server = Rc::new(SmtpServer::plaintext(
        SmtpServerCfg::inbound("mx.test"),
        Rc::clone(&pool),
      ));
      let abort = AbortSource::new();
      let token = abort.token();
      let srv_task = spawn_local(async move {
        let _ = server
          .serve_inbound_listener(listener, Rc::new(route), Rc::new(deliver), &token)
          .await;
      });

      let tcp = TcpStream::connect(core, addr).await.expect("connect");
      let mut cli = RawClient::plain(tcp, pool);
      assert_eq!(cli.read_reply().await.expect("220").0, 220);
      cli.write_raw(b"EHLO peer.test\r\n").await;
      assert_eq!(cli.read_reply().await.expect("ehlo").0, 250);
      cli
        .write_raw(b"MAIL FROM:<a@peer.test>\r\nRCPT TO:<u@mx.test>\r\nDATA\r\n")
        .await;
      assert_eq!(cli.read_reply().await.expect("mail").0, 250);
      assert_eq!(cli.read_reply().await.expect("rcpt").0, 250);
      assert_eq!(cli.read_reply().await.expect("data").0, 354);

      // Stream byte-by-byte / small slices across framing boundaries.
      for chunk in payload.chunks(3) {
        if !cli.try_write_raw(chunk).await {
          break;
        }
        yield_now().await;
      }
      let (code, msg) = cli.read_reply().await.expect("500 smuggle");
      assert_eq!(code, 500, "smuggling must fail with 500: {msg}");
      assert!(msg.starts_with("5.5.2"));
      assert!(
        cli.read_reply().await.is_none(),
        "session must close after smuggling"
      );

      abort.abort();
      let _ = srv_task.await;
    });

    assert_eq!(
      mail_from_cnt.get(),
      1,
      "injected MAIL FROM must never execute"
    );
    assert!(mail_li.borrow().is_empty());
    assert_eq!(abort_cnt.get(), 1);
  }

  // Command line bare LF must be rejected with 500 5.5.2.
  let (exec, core, pool) = setup();
  let route = RecordingRoute::default();
  let deliver = CaptureDeliver::default();
  exec.block_on(async {
    let listener = TcpListener::bind(core.clone(), "127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("addr");
    let server = Rc::new(SmtpServer::plaintext(
      SmtpServerCfg::inbound("mx.test"),
      Rc::clone(&pool),
    ));
    let abort = AbortSource::new();
    let token = abort.token();
    let srv_task = spawn_local(async move {
      let _ = server
        .serve_inbound_listener(listener, Rc::new(route), Rc::new(deliver), &token)
        .await;
    });

    let tcp = TcpStream::connect(core, addr).await.expect("connect");
    let mut cli = RawClient::plain(tcp, pool);
    assert_eq!(cli.read_reply().await.expect("220").0, 220);
    cli.write_raw(b"EHLO peer.test\n").await;
    let (code, _) = cli.read_reply().await.expect("500");
    assert_eq!(code, 500);
    assert!(cli.read_reply().await.is_none());

    abort.abort();
    let _ = srv_task.await;
  });
}

#[test]
fn ml14_conn_limits_session_lifetime_bad_cmd_and_real_client_ip() {
  let (exec, core, pool) = setup();
  let route = RecordingRoute::default();
  let deliver = CaptureDeliver::default();

  exec.block_on(async {
    let listener = TcpListener::bind(core.clone(), "127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("addr");
    let mut cfg = SmtpServerCfg::inbound("mx.test");
    cfg.max_conn = 2;
    cfg.max_conn_per_ip = 2;
    cfg.max_bad_cmd = 3;
    cfg.session_timeout = Duration::from_millis(60);
    cfg.io_timeout = Duration::from_millis(200);
    let server = Rc::new(SmtpServer::plaintext(cfg, Rc::clone(&pool)));
    let abort = AbortSource::new();
    let token = abort.token();
    let srv_task = spawn_local(async move {
      let _ = server
        .serve_inbound_listener(listener, Rc::new(route), Rc::new(deliver), &token)
        .await;
    });

    // Open 2 concurrent connections up to max_conn=2.
    let mut c1 = RawClient::plain(
      TcpStream::connect(core.clone(), addr).await.unwrap(),
      Rc::clone(&pool),
    );
    let mut c2 = RawClient::plain(
      TcpStream::connect(core.clone(), addr).await.unwrap(),
      Rc::clone(&pool),
    );
    assert_eq!(c1.read_reply().await.expect("c1 220").0, 220);
    assert_eq!(c2.read_reply().await.expect("c2 220").0, 220);

    // 3rd concurrent connection is rejected with 421 4.3.2.
    let mut c3 = RawClient::plain(
      TcpStream::connect(core.clone(), addr).await.unwrap(),
      Rc::clone(&pool),
    );
    let (code3, _) = c3.read_reply().await.expect("c3 421");
    assert_eq!(code3, 421);
    assert!(c3.read_reply().await.is_none());

    // c1 hits max_bad_cmd=3 and disconnects with 421 4.7.0.
    c1.write_raw(b"BOGUS1\r\n").await;
    assert_eq!(c1.read_reply().await.expect("bad1").0, 500);
    c1.write_raw(b"BOGUS2\r\n").await;
    assert_eq!(c1.read_reply().await.expect("bad2").0, 500);
    c1.write_raw(b"BOGUS3\r\n").await;
    assert_eq!(c1.read_reply().await.expect("bad3").0, 500);
    assert_eq!(c1.read_reply().await.expect("421 bad").0, 421);
    assert!(c1.read_reply().await.is_none());

    // c2 keeps sending NOOP past session_timeout (60ms < io_timeout 200ms) -> Slowloris cut off!
    sleep(Duration::from_millis(35)).await;
    c2.write_raw(b"NOOP\r\n").await;
    assert_eq!(c2.read_reply().await.expect("noop").0, 250);
    sleep(Duration::from_millis(40)).await;
    let _ = c2.try_write_raw(b"NOOP\r\n").await;
    assert!(
      c2.read_reply().await.is_none(),
      "session deadline must terminate idle/slow client"
    );

    abort.abort();
    let _ = srv_task.await;
  });

  // Verify submission AUTH passes real client IP (`127.0.0.1`), requires EHLO, and cuts off after max_auth_fail=2.
  let (exec, core, pool) = setup();
  let seen_hosts = Rc::new(RefCell::new(Vec::new()));
  let auth = CaptureIpAuth {
    seen_hosts: Rc::clone(&seen_hosts),
  };
  let deliver = CaptureDeliver::default();
  exec.block_on(async {
    let listener = TcpListener::bind(core.clone(), "127.0.0.1:0").expect("bind 587");
    let addr = listener.local_addr().expect("addr");
    let mut cfg = SmtpServerCfg::submit_587("submit.example.test");
    cfg.max_auth_fail = 2;
    let server = Rc::new(SmtpServer::with_cert_store(
      cfg,
      test_cert_store(),
      Rc::clone(&pool),
    ));
    let abort = AbortSource::new();
    let token = abort.token();
    let srv_task = spawn_local(async move {
      let _ = server
        .serve_submit_listener(listener, Rc::new(auth), Rc::new(deliver), &token)
        .await;
    });

    let mut cli = RawClient::plain(TcpStream::connect(core, addr).await.unwrap(), pool);
    assert_eq!(cli.read_reply().await.expect("220").0, 220);
    cli.write_raw(b"STARTTLS\r\n").await;
    assert_eq!(cli.read_reply().await.expect("220 tls").0, 220);
    cli.upgrade_tls("localhost").await;

    // Skipping EHLO before AUTH returns 503.
    let bad_auth = STANDARD.encode(b"\0alice@example.test\0wrong");
    cli
      .write_raw(format!("AUTH PLAIN {bad_auth}\r\n").as_bytes())
      .await;
    assert_eq!(cli.read_reply().await.expect("503").0, 503);

    cli.write_raw(b"EHLO mua.test\r\n").await;
    assert_eq!(cli.read_reply().await.expect("ehlo").0, 250);

    // 1st wrong AUTH -> 535; 2nd wrong AUTH -> 455 close.
    cli
      .write_raw(format!("AUTH PLAIN {bad_auth}\r\n").as_bytes())
      .await;
    assert_eq!(cli.read_reply().await.expect("535").0, 535);
    cli
      .write_raw(format!("AUTH PLAIN {bad_auth}\r\n").as_bytes())
      .await;
    let (code, _) = cli.read_reply().await.expect("455");
    assert_eq!(code, 455);
    assert!(cli.read_reply().await.is_none());

    abort.abort();
    let _ = srv_task.await;
  });

  let hosts = seen_hosts.borrow();
  assert_eq!(hosts.as_slice(), ["127.0.0.1", "127.0.0.1"]);
}

#[test]
fn ml22_esmtp_syntax_ehlo_auth_pipelining_and_helo_fallback() {
  let cfg = SmtpServerCfg::inbound("mx.test");
  let ehlo = String::from_utf8(format_ehlo_reply(&cfg, false, false)).expect("utf8");
  assert!(ehlo.contains("ENHANCEDSTATUSCODES"));
  assert!(!ehlo.contains("SMTPUTF8"));

  // Quoted local-part with '>' and escapes, domainless Postmaster, and IPv4/IPv6 literals.
  assert_eq!(
    parse_envelope_addr("FROM:<\"a>b \\\"c\\\" d\"@example.test>", "FROM", false),
    Some("\"a>b \\\"c\\\" d\"@example.test".to_owned())
  );
  assert_eq!(
    parse_envelope_addr("TO:<Postmaster>", "TO", false),
    Some("Postmaster".to_owned())
  );
  assert_eq!(
    parse_envelope_addr("FROM:<u@[192.0.2.1]>", "FROM", false),
    Some("u@[192.0.2.1]".to_owned())
  );
  assert_eq!(
    parse_envelope_addr("TO:<u@[IPv6:2001:db8::1]>", "TO", false),
    Some("u@[IPv6:2001:db8::1]".to_owned())
  );
  assert_eq!(parse_envelope_addr("TO:<u@[999.0.0.1]>", "TO", false), None);
  assert_eq!(
    parse_envelope_addr(
      &format!("TO:<{}@example.test>", "a".repeat(65)),
      "TO",
      false
    ),
    None
  );

  // Strict SIZE extraction rejects non-digits and duplicate SIZE=.
  assert_eq!(extract_size_param("FROM:<a@b.test> SIZE=+10"), None);
  assert_eq!(extract_size_param("FROM:<a@b.test> SIZE=10 SIZE=20"), None);
  assert_eq!(
    extract_size_param("FROM:<a@b.test> SIZE=512 BODY=8BITMIME"),
    Some(512)
  );

  // AUTH PLAIN rejects authzid != authcid.
  assert_eq!(
    decode_auth_plain(&STANDARD.encode(b"admin\0alice@example.test\0secret")),
    None
  );
  assert_eq!(
    decode_auth_plain(&STANDARD.encode(b"alice@example.test\0alice@example.test\0secret")),
    Some(("alice@example.test".to_owned(), b"secret".to_vec()))
  );

  // Server rejects unknown MAIL/RCPT parameters (555), malformed SIZE (501), and pipelined AUTH (501).
  let (exec, core, pool) = setup();
  let route = RecordingRoute::default();
  let deliver = CaptureDeliver::default();
  let seen_hosts = Rc::new(RefCell::new(Vec::new()));
  let auth = CaptureIpAuth {
    seen_hosts: Rc::clone(&seen_hosts),
  };
  exec.block_on(async {
    let in_listener = TcpListener::bind(core.clone(), "127.0.0.1:0").expect("bind 25");
    let in_addr = in_listener.local_addr().expect("addr 25");
    let srv25 = Rc::new(SmtpServer::plaintext(
      SmtpServerCfg::inbound("mx.test"),
      Rc::clone(&pool),
    ));
    let abort25 = AbortSource::new();
    let tok25 = abort25.token();
    let deliver_in = Rc::new(CaptureDeliver::default());
    let route = Rc::new(route);
    let task25 = spawn_local(async move {
      let _ = srv25
        .serve_inbound_listener(in_listener, route, deliver_in, &tok25)
        .await;
    });

    let mut c25 = RawClient::plain(
      TcpStream::connect(core.clone(), in_addr).await.unwrap(),
      Rc::clone(&pool),
    );
    assert_eq!(c25.read_reply().await.expect("220").0, 220);
    c25.write_raw(b"EHLO p.test\r\n").await;
    assert_eq!(c25.read_reply().await.expect("ehlo").0, 250);
    c25.write_raw(b"MAIL FROM:<a@p.test> SIZE=bad\r\n").await;
    assert_eq!(c25.read_reply().await.expect("501").0, 501);
    c25.write_raw(b"MAIL FROM:<a@p.test> REQUIRETLS\r\n").await;
    assert_eq!(c25.read_reply().await.expect("555").0, 555);
    c25
      .write_raw(b"MAIL FROM:<\"x>y\"@p.test> BODY=8BITMIME\r\n")
      .await;
    assert_eq!(c25.read_reply().await.expect("250").0, 250);
    c25
      .write_raw(b"RCPT TO:<Postmaster> NOTIFY=NEVER\r\n")
      .await;
    assert_eq!(c25.read_reply().await.expect("555 rcpt").0, 555);
    c25.write_raw(b"RCPT TO:<Postmaster>\r\nQUIT\r\n").await;
    assert_eq!(c25.read_reply().await.expect("250 rcpt").0, 250);
    assert_eq!(c25.read_reply().await.expect("221").0, 221);

    abort25.abort();
    let _ = task25.await;

    // AUTH pipelining rejection on submission port 587.
    let sub_listener = TcpListener::bind(core.clone(), "127.0.0.1:0").expect("bind 587");
    let sub_addr = sub_listener.local_addr().expect("addr 587");
    let srv587 = Rc::new(SmtpServer::with_cert_store(
      SmtpServerCfg::submit_587("submit.test"),
      test_cert_store(),
      Rc::clone(&pool),
    ));
    let abort587 = AbortSource::new();
    let tok587 = abort587.token();
    let task587 = spawn_local(async move {
      let _ = srv587
        .serve_submit_listener(sub_listener, Rc::new(auth), Rc::new(deliver), &tok587)
        .await;
    });

    let mut c587 = RawClient::plain(
      TcpStream::connect(core.clone(), sub_addr).await.unwrap(),
      Rc::clone(&pool),
    );
    assert_eq!(c587.read_reply().await.expect("220").0, 220);
    c587.write_raw(b"STARTTLS\r\n").await;
    assert_eq!(c587.read_reply().await.expect("220").0, 220);
    c587.upgrade_tls("localhost").await;
    c587.write_raw(b"EHLO mua.test\r\n").await;
    assert_eq!(c587.read_reply().await.expect("ehlo").0, 250);
    let cred = STANDARD.encode(b"\0alice@example.test\0good");
    c587
      .write_raw(format!("AUTH PLAIN {cred}\r\nMAIL FROM:<alice@example.test>\r\n").as_bytes())
      .await;
    assert_eq!(c587.read_reply().await.expect("501 pipeline").0, 501);
    abort587.abort();
    let _ = task587.await;

    // SmtpClient falls back from EHLO 502 to HELO on legacy servers.
    let helo_listener = TcpListener::bind(core.clone(), "127.0.0.1:0").expect("bind legacy");
    let helo_addr = helo_listener.local_addr().expect("legacy addr");
    let helo_task = spawn_local(async move {
      let (stream, _) = helo_listener.accept().await.expect("accept");
      let mut srv = RawClient::plain(stream, Rc::clone(&pool));
      srv.write_raw(b"220 legacy.test SMTP\r\n").await;
      let ehlo = srv.read_line_opt().await.expect("ehlo");
      assert!(ehlo.starts_with("EHLO "));
      srv.write_raw(b"502 5.5.1 EHLO unsupported\r\n").await;
      let helo = srv.read_line_opt().await.expect("helo");
      assert!(helo.starts_with("HELO "));
      srv.write_raw(b"250 legacy.test\r\n").await;
      let mail = srv.read_line_opt().await.expect("mail");
      assert_eq!(mail, "MAIL FROM:<a@sender.test>\r\n");
      srv.write_raw(b"250 OK\r\n").await;
      let rcpt = srv.read_line_opt().await.expect("rcpt");
      assert_eq!(rcpt, "RCPT TO:<b@legacy.test>\r\n");
      srv.write_raw(b"250 OK\r\n").await;
      assert_eq!(srv.read_line_opt().await.expect("data"), "DATA\r\n");
      srv.write_raw(b"354 Go\r\n").await;
      while let Some(line) = srv.read_line_opt().await {
        if line == ".\r\n" {
          break;
        }
      }
      srv.write_raw(b"250 Queued\r\n").await;
      let _ = srv.read_line_opt().await;
    });

    let cli_cfg = SmtpClientCfg::new(SocketAddr::from(([127, 0, 0, 1], 53)));
    let client = SmtpClient::new(core, cli_cfg, SimpleOutbound, test_client_tls_cfg(false));
    let out = client
      .send_direct(
        hio_smtp::DirectTarget::new(helo_addr, "legacy.test"),
        "a@sender.test",
        "sender.test",
        &["b@legacy.test".to_owned()],
        b"Subject: helo\r\n\r\nhi\r\n",
      )
      .await
      .expect("helo fallback");
    assert!(matches!(
      &out[0].outcome,
      SendOutcome::Delivered { code: 250, .. }
    ));
    let _ = helo_task.await;
  });
  assert!(
    seen_hosts.borrow().is_empty(),
    "pipelined AUTH must not call verify"
  );
}

#[derive(Clone)]
enum TlsaTestMode {
  SecureEe { digest: Vec<u8> },
  UnsignedEe { digest: Vec<u8> },
  ServFail,
}

async fn spawn_mock_dns_server(
  core: NetCore<MockDriver>,
  smtp_port: u16,
  mode: TlsaTestMode,
  stop: hio_sync::AbortToken,
) -> (SocketAddr, hio_exec::JoinHandle<()>) {
  let udp = UdpSock::bind(core, SocketAddr::from(([127, 0, 0, 1], 0))).expect("bind dns");
  let dns_addr = udp.local_addr().expect("dns addr");
  let tlsa_owner = format!("_{smtp_port}._tcp.localhost");
  let task = spawn_local(async move {
    let mut rx = LocalBufMut::with_cap(2048);
    while !stop.is_aborted() {
      let (res, buf) = match hio_exec::select(stop.aborted(), udp.recv_from(rx)).await {
        hio_exec::Either::Left(_) => break,
        hio_exec::Either::Right(pair) => pair,
      };
      rx = buf;
      let Ok((n, peer)) = res else {
        break;
      };
      let Ok(req) = Message::decode(&rx.as_slice()[..n]) else {
        continue;
      };
      let mut header = Header {
        id: req.header.id,
        qdcount: u16::try_from(req.question_li.len()).unwrap_or(1),
        ..Header::default()
      };
      header.set_response(true);
      header.set_rd(req.header.is_rd());
      header.set_aa(true);
      header.set_rcode(RCode::NoError);
      let mut reply = Message {
        header,
        question_li: req.question_li.clone(),
        answer_li: Vec::new(),
        authority_li: Vec::new(),
        additional_li: Vec::new(),
      };
      let q = &req.question_li[0];
      if q.qtype == QType::Mx.code() && q.name.eq_ignore_ascii_case("dane.test") {
        reply.answer_li.push(ResourceRecord {
          name: q.name.clone(),
          rclass: CLASS_IN,
          ttl: 60,
          rdata: RData::Mx {
            pref: 10,
            exchange: "localhost".to_owned(),
          },
        });
      } else if q.qtype == QType::A.code() && q.name.eq_ignore_ascii_case("localhost") {
        reply.answer_li.push(ResourceRecord {
          name: q.name.clone(),
          rclass: CLASS_IN,
          ttl: 60,
          rdata: RData::A([127, 0, 0, 1]),
        });
      } else if q.qtype == QType::Tlsa.code() && q.name.eq_ignore_ascii_case(&tlsa_owner) {
        match &mode {
          TlsaTestMode::SecureEe { digest } => {
            reply.header.set_ad(true);
            reply.answer_li.push(ResourceRecord {
              name: q.name.clone(),
              rclass: CLASS_IN,
              ttl: 60,
              rdata: RData::Tlsa {
                usage: 3,
                selector: 1,
                matching_type: 1,
                data: digest.clone(),
              },
            });
          }
          TlsaTestMode::UnsignedEe { digest } => {
            reply.header.set_ad(false);
            reply.answer_li.push(ResourceRecord {
              name: q.name.clone(),
              rclass: CLASS_IN,
              ttl: 60,
              rdata: RData::Tlsa {
                usage: 3,
                selector: 1,
                matching_type: 1,
                data: digest.clone(),
              },
            });
          }
          TlsaTestMode::ServFail => {
            reply.header.set_rcode(RCode::ServFail);
          }
        }
      } else {
        reply.header.set_rcode(RCode::NxDomain);
      }
      if let Ok(bytes) = reply.encode() {
        let mut tx = LocalBufMut::with_cap(bytes.len());
        tx.put_slice(&bytes);
        let _ = udp.send_to(tx.freeze(), peer).await;
      }
    }
  });
  (dns_addr, task)
}

#[test]
fn ml16_dane_verifier_and_end_to_end_dnssec_policy() {
  let spki = independent_spki_der(LOCALHOST_CERT_DER);
  let good_digest = independent_sha256(&spki);
  let wrong_digest = vec![0xAA; 32];

  // Direct DaneCertVerifier checks: 3 1 1 match vs mismatch, and 2 1 1 TA match vs mismatch.
  let alg = rustls_graviola_quic::default_provider().signature_verification_algorithms;
  let ee_cert = CertificateDer::from(LOCALHOST_CERT_DER.to_vec());
  let name = ServerName::try_from("localhost").expect("server name");
  let now = UnixTime::now();

  let verifier_ok = DaneCertVerifier::new(
    vec![hio_dns::TlsaRecord {
      usage: 3,
      selector: 1,
      matching_type: 1,
      cert_data: good_digest.clone(),
    }],
    alg,
  );
  let _: ServerCertVerified = verifier_ok
    .verify_server_cert(&ee_cert, &[], &name, &[], now)
    .expect("3 1 1 match");

  let verifier_bad = DaneCertVerifier::new(
    vec![hio_dns::TlsaRecord {
      usage: 3,
      selector: 1,
      matching_type: 1,
      cert_data: wrong_digest.clone(),
    }],
    alg,
  );
  assert!(matches!(
    verifier_bad.verify_server_cert(&ee_cert, &[], &name, &[], now),
    Err(RustlsError::InvalidCertificate(
      CertificateError::UnknownIssuer
    ))
  ));

  let ta_ok = DaneCertVerifier::new(
    vec![hio_dns::TlsaRecord {
      usage: 2,
      selector: 1,
      matching_type: 1,
      cert_data: good_digest.clone(),
    }],
    alg,
  );
  let _: ServerCertVerified = ta_ok
    .verify_server_cert(&ee_cert, &[], &name, &[], now)
    .expect("2 1 1 match");

  // Case 1: AD=1 + valid 3 1 1 succeeds WITHOUT any WebPKI root CAs!
  let (exec, core, pool) = setup();
  let mail_li = Rc::new(RefCell::new(Vec::new()));
  let deliver = CaptureDeliver {
    mail_li: Rc::clone(&mail_li),
    abort_cnt: Rc::new(Cell::new(0)),
  };
  exec.block_on(async {
    let listener = TcpListener::bind(core.clone(), "127.0.0.1:0").expect("bind");
    let smtp_addr = listener.local_addr().expect("addr");
    let server = Rc::new(SmtpServer::with_cert_store(
      SmtpServerCfg::inbound("localhost"),
      test_cert_store(),
      Rc::clone(&pool),
    ));
    let stop = AbortSource::new();
    let tok = stop.token();
    let route = Rc::new(RecordingRoute::default());
    let srv_task = spawn_local(async move {
      let _ = server
        .serve_inbound_listener(listener, route, Rc::new(deliver), &tok)
        .await;
    });

    let (dns_addr, dns_task) = spawn_mock_dns_server(
      core.clone(),
      smtp_addr.port(),
      TlsaTestMode::SecureEe {
        digest: good_digest.clone(),
      },
      stop.token(),
    )
    .await;

    let mut cli_cfg = SmtpClientCfg::new(dns_addr);
    cli_cfg.default_port = smtp_addr.port();
    let client = SmtpClient::new(core, cli_cfg, SimpleOutbound, test_client_tls_cfg(false));
    let res = client
      .send_mail(
        "a@sender.test",
        "sender.test",
        &["b@dane.test".to_owned()],
        b"Subject: dane\r\n\r\nhi\r\n",
      )
      .await
      .expect("send_mail");
    assert!(matches!(
      &res[0].outcome,
      SendOutcome::Delivered { code: 250, .. }
    ));

    stop.abort();
    let _ = srv_task.await;
    let _ = dns_task.await;
  });
  assert_eq!(mail_li.borrow().len(), 1);

  // Case 2: AD=1 + mismatched 3 1 1 returns TempFail and delivers 0 messages.
  // Case 3: DNSSEC SERVFAIL returns TempFail without downgrading to plaintext.
  for mode in [
    TlsaTestMode::SecureEe {
      digest: wrong_digest.clone(),
    },
    TlsaTestMode::ServFail,
  ] {
    let (exec, core, pool) = setup();
    let mail_from_cnt = Rc::new(Cell::new(0));
    let route = Rc::new(RecordingRoute {
      mail_from_cnt: Rc::clone(&mail_from_cnt),
    });
    let deliver = CaptureDeliver::default();
    exec.block_on(async {
      let listener = TcpListener::bind(core.clone(), "127.0.0.1:0").expect("bind");
      let smtp_addr = listener.local_addr().expect("addr");
      let server = Rc::new(SmtpServer::with_cert_store(
        SmtpServerCfg::inbound("localhost"),
        test_cert_store(),
        Rc::clone(&pool),
      ));
      let stop = AbortSource::new();
      let tok = stop.token();
      let srv_task = spawn_local(async move {
        let _ = server
          .serve_inbound_listener(listener, route, Rc::new(deliver), &tok)
          .await;
      });
      let (dns_addr, dns_task) =
        spawn_mock_dns_server(core.clone(), smtp_addr.port(), mode, stop.token()).await;
      let mut cli_cfg = SmtpClientCfg::new(dns_addr);
      cli_cfg.default_port = smtp_addr.port();
      let client = SmtpClient::new(core, cli_cfg, SimpleOutbound, test_client_tls_cfg(true));
      let res = client
        .send_mail(
          "a@sender.test",
          "sender.test",
          &["b@dane.test".to_owned()],
          b"Subject: fail\r\n\r\nhi\r\n",
        )
        .await
        .expect("tempfail");
      assert!(matches!(
        &res[0].outcome,
        SendOutcome::TempFail { code: 451, .. }
      ));
      stop.abort();
      let _ = srv_task.await;
      let _ = dns_task.await;
    });
    assert_eq!(
      mail_from_cnt.get(),
      0,
      "failed DANE/DNSSEC must abort before MAIL FROM"
    );
  }

  // Case 4: AD=0 with bad TLSA record falls back to normal WebPKI opportunistic STARTTLS.
  let (exec, core, pool) = setup();
  let deliver = CaptureDeliver::default();
  let delivered_li = Rc::clone(&deliver.mail_li);
  exec.block_on(async {
    let listener = TcpListener::bind(core.clone(), "127.0.0.1:0").expect("bind");
    let smtp_addr = listener.local_addr().expect("addr");
    let server = Rc::new(SmtpServer::with_cert_store(
      SmtpServerCfg::inbound("localhost"),
      test_cert_store(),
      Rc::clone(&pool),
    ));
    let stop = AbortSource::new();
    let tok = stop.token();
    let route = Rc::new(RecordingRoute::default());
    let srv_task = spawn_local(async move {
      let _ = server
        .serve_inbound_listener(listener, route, Rc::new(deliver), &tok)
        .await;
    });
    let (dns_addr, dns_task) = spawn_mock_dns_server(
      core.clone(),
      smtp_addr.port(),
      TlsaTestMode::UnsignedEe {
        digest: wrong_digest,
      },
      stop.token(),
    )
    .await;
    let mut cli_cfg = SmtpClientCfg::new(dns_addr);
    cli_cfg.default_port = smtp_addr.port();
    let client = SmtpClient::new(core, cli_cfg, SimpleOutbound, test_client_tls_cfg(true));
    let res = client
      .send_mail(
        "a@sender.test",
        "sender.test",
        &["b@dane.test".to_owned()],
        b"Subject: unsigned\r\n\r\nhi\r\n",
      )
      .await
      .expect("unsigned fallback");
    assert!(matches!(
      &res[0].outcome,
      SendOutcome::Delivered { code: 250, .. }
    ));
    stop.abort();
    let _ = srv_task.await;
    let _ = dns_task.await;
  });
  assert_eq!(delivered_li.borrow().len(), 1);
}
