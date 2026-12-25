//! Integration tests for ML23: outbound connection pool, `RSET` reuse,
//! `max_deliveries_per_conn`, idle eviction, MX/A shuffling, `421`/`450` failover,
//! `DATA` termination timeout ambiguity, opportunistic TLS negative cache,
//! and zero-copy / segmented DKIM payload streaming.

#![cfg(all(feature = "recv", feature = "send"))]

use core::{
  cell::{Cell, RefCell},
  net::{IpAddr, Ipv4Addr, SocketAddr},
  time::Duration,
};
use std::rc::Rc;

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
  DeliverReply, DkimSignMaterial, EnvelopeVerdict, FailStage, InboundMeta, RouteDecision,
  SendOutcome, SmtpClient, SmtpClientCfg, SmtpDeliverSpi, SmtpOutboundSpi, SmtpRouteSpi,
  SmtpServer, SmtpServerCfg, SubmitMeta, parse_cmd_line,
};
use hio_sync::{AbortSource, AbortToken};
use hio_tcp::{TcpListener, TcpStream};
use hio_tls::{TlsAcceptor, TlsStream};
use hio_trait::{AsyncReadRent, DriverCfg};
use mail_auth_core::{DkimKey, Ed25519KeyPair, verify_dkim_msg};
use rustls::{ClientConfig, RootCertStore, pki_types::CertificateDer};

type MockExec = Executor<MockDriver, Rc<MockDriver>>;
type PickLog = Rc<RefCell<Vec<(String, Option<IpAddr>)>>>;
type MxZoneList = Vec<(String, Vec<(u16, String)>)>;
type AZoneList = Vec<(String, Vec<[u8; 4]>)>;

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

struct DynamicPicker {
  next_src: Rc<Cell<Option<IpAddr>>>,
  picked_li: PickLog,
}

impl SourceIpPickerSpi for DynamicPicker {
  type Err = &'static str;

  async fn pick_source(&self, ctx: &DialContext<'_>) -> Result<Option<IpAddr>, Self::Err> {
    let src = self.next_src.get();
    self
      .picked_li
      .borrow_mut()
      .push((ctx.sender_domain.to_owned(), src));
    Ok(src)
  }

  async fn report_outcome(
    &self,
    _ctx: &DialContext<'_>,
    _src: Option<IpAddr>,
    _outcome: DialOutcome,
  ) {
  }
}

struct TestOutbound {
  picker: DynamicPicker,
  dkim_key: Option<Ed25519KeyPair>,
}

impl SmtpOutboundSpi for TestOutbound {
  type Picker = DynamicPicker;
  type Err = &'static str;

  fn picker(&self) -> &Self::Picker {
    &self.picker
  }

  async fn helo_host(&self, _src_ip: IpAddr, _sender_domain: &str) -> Result<String, Self::Err> {
    Ok("mta.sender.test".to_owned())
  }

  async fn dkim_key(&self, sender_domain: &str) -> Result<Vec<DkimSignMaterial>, Self::Err> {
    Ok(
      self
        .dkim_key
        .iter()
        .map(|k| DkimSignMaterial {
          domain: sender_domain.to_owned(),
          selector: "s1".to_owned(),
          key: DkimKey::Ed25519(k.clone()),
          header_li: Vec::new(),
        })
        .collect(),
    )
  }
}

#[derive(Default)]
struct ServerStats {
  accept_cnt: usize,
  tls_cnt: usize,
  ehlo_cnt: usize,
  starttls_cnt: usize,
  rset_cnt: usize,
  mail_cnt: usize,
  quit_cnt: usize,
  dot_received_cnt: usize,
  bodies: Vec<Vec<u8>>,
}

#[derive(Clone, Copy)]
enum MockBehavior {
  NormalTls,
  NormalPlain,
  Greet421,
  Rcpt450,
  DataDotStall { stall: Duration },
  BrokenStartTls,
}

enum SrvIo {
  Plain(TcpStream<MockDriver>),
  Tls(TlsStream<TcpStream<MockDriver>>),
}

struct SrvConn {
  io: Option<SrvIo>,
  buf: Vec<u8>,
  pos: usize,
  pool: Rc<BufPool>,
}

impl SrvConn {
  fn new(tcp: TcpStream<MockDriver>, pool: Rc<BufPool>) -> Self {
    Self {
      io: Some(SrvIo::Plain(tcp)),
      buf: Vec::new(),
      pos: 0,
      pool,
    }
  }

  async fn write_all(&mut self, data: &[u8]) -> bool {
    let mut tx = LocalBufMut::with_cap(data.len().max(1));
    tx.put_slice(data);
    let frozen = tx.freeze();
    let res = match self.io.as_mut().expect("io") {
      SrvIo::Plain(tcp) => tcp.write_all(frozen).await.0,
      SrvIo::Tls(tls) => tls.write_all(frozen).await.0,
    };
    res.is_ok()
  }

  async fn read_line(&mut self) -> Option<String> {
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
      let (res, out) = match self.io.as_mut().expect("io") {
        SrvIo::Plain(tcp) => tcp.read(rx).await,
        SrvIo::Tls(tls) => tls.read(rx).await,
      };
      let n = res.ok()?;
      if n == 0 {
        return None;
      }
      self.buf.extend_from_slice(&out.as_slice()[..n]);
    }
  }

  async fn upgrade_tls(&mut self, store: &CertStore<StaticCert, SystemClock>) -> bool {
    let Some(SrvIo::Plain(tcp)) = self.io.take() else {
      return false;
    };
    let res =
      TlsAcceptor::accept_with_resolver(&self.pool, tcp, async |sni| store.resolve_tcp(sni).await)
        .await;
    match res {
      Ok(tls) => {
        self.buf.clear();
        self.pos = 0;
        self.io = Some(SrvIo::Tls(tls));
        true
      }
      Err(_) => false,
    }
  }
}

async fn handle_mock_smtp_conn(
  stream: TcpStream<MockDriver>,
  pool: Rc<BufPool>,
  store: Rc<CertStore<StaticCert, SystemClock>>,
  stats: Rc<RefCell<ServerStats>>,
  behavior: MockBehavior,
  stop: AbortToken,
) {
  let mut conn = SrvConn::new(stream, pool);
  if matches!(behavior, MockBehavior::Greet421) {
    let _ = conn.write_all(b"421 4.3.2 Busy, try backup MX\r\n").await;
    return;
  }
  if !conn.write_all(b"220 mock.mx ESMTP ready\r\n").await {
    return;
  }
  let mut tls_active = false;
  loop {
    let line = match hio_exec::select(stop.aborted(), conn.read_line()).await {
      hio_exec::Either::Left(_) => return,
      hio_exec::Either::Right(Some(line)) => line,
      hio_exec::Either::Right(None) => return,
    };
    let Some((verb, _arg)) = parse_cmd_line(&line) else {
      break;
    };
    match verb.as_str() {
      "EHLO" => {
        stats.borrow_mut().ehlo_cnt += 1;
        let adv_tls = !tls_active
          && matches!(
            behavior,
            MockBehavior::NormalTls | MockBehavior::BrokenStartTls
          );
        let mut resp = String::from("250-mock.mx\r\n250-SIZE 10485760\r\n");
        if adv_tls {
          resp.push_str("250-STARTTLS\r\n");
        }
        resp.push_str("250 8BITMIME\r\n");
        if !conn.write_all(resp.as_bytes()).await {
          return;
        }
      }
      "STARTTLS" => {
        stats.borrow_mut().starttls_cnt += 1;
        if matches!(behavior, MockBehavior::BrokenStartTls) {
          let _ = conn.write_all(b"220 2.0.0 Ready to start TLS\r\n").await;
          let _ = conn.write_all(b"NOT-VALID-TLS-RECORD\r\n").await;
          return;
        }
        if !conn.write_all(b"220 2.0.0 Ready to start TLS\r\n").await {
          return;
        }
        if !conn.upgrade_tls(&store).await {
          return;
        }
        tls_active = true;
        stats.borrow_mut().tls_cnt += 1;
      }
      "RSET" => {
        stats.borrow_mut().rset_cnt += 1;
        if !conn.write_all(b"250 2.0.0 OK\r\n").await {
          return;
        }
      }
      "MAIL" => {
        stats.borrow_mut().mail_cnt += 1;
        if !conn.write_all(b"250 2.1.0 OK\r\n").await {
          return;
        }
      }
      "RCPT" => {
        if matches!(behavior, MockBehavior::Rcpt450) {
          if !conn
            .write_all(b"450 4.2.1 Temporarily unavailable\r\n")
            .await
          {
            return;
          }
        } else if !conn.write_all(b"250 2.1.5 OK\r\n").await {
          return;
        }
      }
      "DATA" => {
        if !conn
          .write_all(b"354 End data with <CR><LF>.<CR><LF>\r\n")
          .await
        {
          return;
        }
        let mut body = Vec::new();
        while let Some(dline) = conn.read_line().await {
          if dline == ".\r\n" {
            stats.borrow_mut().dot_received_cnt += 1;
            break;
          }
          if let Some(rest) = dline.strip_prefix("..") {
            body.push(b'.');
            body.extend_from_slice(rest.as_bytes());
          } else {
            body.extend_from_slice(dline.as_bytes());
          }
        }
        stats.borrow_mut().bodies.push(body);
        if let MockBehavior::DataDotStall { stall } = behavior {
          let _ = hio_exec::select(stop.aborted(), sleep(stall)).await;
          return;
        }
        if !conn.write_all(b"250 2.0.0 Queued\r\n").await {
          return;
        }
      }
      "QUIT" => {
        stats.borrow_mut().quit_cnt += 1;
        let _ = conn.write_all(b"221 2.0.0 Bye\r\n").await;
        return;
      }
      _ => {
        if !conn.write_all(b"500 Unknown\r\n").await {
          return;
        }
      }
    }
  }
}

async fn spawn_mock_smtp(
  core: NetCore<MockDriver>,
  bind_addr: SocketAddr,
  pool: Rc<BufPool>,
  behavior: MockBehavior,
  stop: AbortToken,
) -> (
  SocketAddr,
  Rc<RefCell<ServerStats>>,
  hio_exec::JoinHandle<()>,
) {
  let listener = TcpListener::bind(core, bind_addr).expect("bind mock smtp");
  let local_addr = listener.local_addr().expect("local addr");
  let stats = Rc::new(RefCell::new(ServerStats::default()));
  let stats_ret = Rc::clone(&stats);
  let store = Rc::new(test_cert_store());
  let task = spawn_local(async move {
    let mut children = Vec::new();
    while !stop.is_aborted() {
      let accepted = match hio_exec::select(stop.aborted(), listener.accept()).await {
        hio_exec::Either::Left(_) => break,
        hio_exec::Either::Right(res) => res,
      };
      let Ok((stream, _)) = accepted else {
        break;
      };
      stats.borrow_mut().accept_cnt += 1;
      let child_pool = Rc::clone(&pool);
      let child_store = Rc::clone(&store);
      let child_stats = Rc::clone(&stats);
      let child_stop = stop.clone();
      children.push(spawn_local(async move {
        handle_mock_smtp_conn(
          stream,
          child_pool,
          child_store,
          child_stats,
          behavior,
          child_stop,
        )
        .await;
      }));
    }
    for c in children {
      let _ = c.await;
    }
  });
  (local_addr, stats_ret, task)
}

#[derive(Clone)]
enum DnsSpec {
  MxRecords(MxZoneList, AZoneList),
}

async fn spawn_dns(
  core: NetCore<MockDriver>,
  spec: DnsSpec,
  stop: AbortToken,
) -> (SocketAddr, hio_exec::JoinHandle<()>) {
  let udp = UdpSock::bind(core, SocketAddr::from(([127, 0, 0, 1], 0))).expect("bind dns");
  let dns_addr = udp.local_addr().expect("dns addr");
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
      let DnsSpec::MxRecords(mx_map, a_map) = &spec;
      if q.qtype == QType::Mx.code() {
        if let Some((_, list)) = mx_map
          .iter()
          .find(|(dom, _)| dom.eq_ignore_ascii_case(&q.name))
        {
          for (pref, exchange) in list {
            reply.answer_li.push(ResourceRecord {
              name: q.name.clone(),
              rclass: CLASS_IN,
              ttl: 60,
              rdata: RData::Mx {
                pref: *pref,
                exchange: exchange.clone(),
              },
            });
          }
        }
      } else if q.qtype == QType::A.code()
        && let Some((_, ips)) = a_map
          .iter()
          .find(|(host, _)| host.eq_ignore_ascii_case(&q.name))
      {
        for octet in ips {
          reply.answer_li.push(ResourceRecord {
            name: q.name.clone(),
            rclass: CLASS_IN,
            ttl: 60,
            rdata: RData::A(*octet),
          });
        }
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

#[path = "ml23_pool/part1.rs"]
mod part1;
#[path = "ml23_pool/part2.rs"]
mod part2;
