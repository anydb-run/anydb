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

#[path = "smtp/part1.rs"]
mod part1;
#[path = "smtp/part2.rs"]
mod part2;
