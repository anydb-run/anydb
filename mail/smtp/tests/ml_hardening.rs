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
  SmtpRouteSpi, SmtpServer, SmtpServerCfg, SubmitMeta, TlsaEntry, decode_auth_plain,
  extract_size_param, format_ehlo_reply, parse_cmd_line, parse_envelope_addr,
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

#[path = "ml_hardening/part1.rs"]
mod part1;
#[path = "ml_hardening/part2.rs"]
mod part2;
