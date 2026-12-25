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

#[test]
fn ml23_pool_reuses_tcp_tls_with_rset_respects_cap_and_evicts_idle() {
  let (exec, core, pool) = setup();
  let next_src = Rc::new(Cell::new(None));
  let picked_li = Rc::new(RefCell::new(Vec::new()));

  exec.block_on(async {
    let stop = AbortSource::new();
    let (smtp_addr, stats, srv_task) = spawn_mock_smtp(
      core.clone(),
      SocketAddr::from(([127, 0, 0, 1], 0)),
      Rc::clone(&pool),
      MockBehavior::NormalTls,
      stop.token(),
    )
    .await;
    let (dns_addr, dns_task) = spawn_dns(
      core.clone(),
      DnsSpec::MxRecords(
        vec![("pool.test".to_owned(), vec![(10, "localhost".to_owned())])],
        vec![("localhost".to_owned(), vec![[127, 0, 0, 1]])],
      ),
      stop.token(),
    )
    .await;

    let mut cfg = SmtpClientCfg::new(dns_addr);
    cfg.default_port = smtp_addr.port();
    cfg.require_tls = true;
    cfg.max_pool_conn = 8;
    cfg.max_deliveries_per_conn = 3;
    cfg.timeouts.idle = Duration::from_millis(250);

    let outbound = TestOutbound {
      picker: DynamicPicker {
        next_src: Rc::clone(&next_src),
        picked_li: Rc::clone(&picked_li),
      },
      dkim_key: None,
    };
    let client = SmtpClient::new(core, cfg, outbound, test_client_tls_cfg());

    // 3 consecutive deliveries to the same MX reuse 1 TCP + 1 TLS session via 2 RSETs,
    // then QUIT on the 3rd because max_deliveries_per_conn = 3.
    for i in 1..=3_u8 {
      let body = format!("Subject: msg {i}\r\n\r\nhello {i}\r\n");
      let res = client
        .send_mail(
          "a@sender.test",
          "sender.test",
          &["u@pool.test".to_owned()],
          body.as_bytes(),
        )
        .await
        .expect("send");
      assert!(matches!(
        &res[0].outcome,
        SendOutcome::Delivered { mx_host, code: 250, .. } if mx_host == "localhost"
      ));
      let expected_pool_len = if i < 3 { 1 } else { 0 };
      assert_eq!(client.pool_len(), expected_pool_len);
    }
    yield_now().await;

    {
      let st = stats.borrow();
      assert_eq!(st.accept_cnt, 1, "3 mails must share 1 TCP connection");
      assert_eq!(st.tls_cnt, 1, "3 mails must share 1 TLS handshake");
      assert_eq!(st.ehlo_cnt, 2, "only pre-TLS and post-TLS EHLO once");
      assert_eq!(st.rset_cnt, 2, "2 RSET commands before mails #2 and #3");
      assert_eq!(st.mail_cnt, 3);
      assert_eq!(st.quit_cnt, 1, "3rd delivery hits cap and emits QUIT");
      assert_eq!(st.bodies.len(), 3);
    }
    let caps = client
      .cached_ehlo_caps("localhost", smtp_addr.port(), true)
      .expect("cached post-TLS EHLO caps");
    assert!(caps.eight_bit_mime);
    assert_eq!(caps.size_limit, Some(10_485_760));

    // Mail #4 opens a fresh connection and leaves it pooled; idle timeout evicts it.
    let res4 = client
      .send_mail(
        "a@sender.test",
        "sender.test",
        &["u@pool.test".to_owned()],
        b"Subject: msg 4\r\n\r\nhello 4\r\n",
      )
      .await
      .expect("send 4");
    assert!(matches!(
      &res4[0].outcome,
      SendOutcome::Delivered { code: 250, .. }
    ));
    assert_eq!(client.pool_len(), 1);
    assert_eq!(stats.borrow().accept_cnt, 2);

    sleep(Duration::from_millis(300)).await;
    assert_eq!(client.evict_idle(), 1);
    assert_eq!(client.pool_len(), 0);

    // Mail #5 after idle eviction dials a new TCP connection.
    let _ = client
      .send_mail(
        "a@sender.test",
        "sender.test",
        &["u@pool.test".to_owned()],
        b"Subject: msg 5\r\n\r\nhello 5\r\n",
      )
      .await
      .expect("send 5");
    assert_eq!(stats.borrow().accept_cnt, 3);
    assert_eq!(client.pool_len(), 1);

    // Different src_ip in picker isolates pool keys: 127.0.0.2 must NOT reuse None entry.
    next_src.set(Some(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 2))));
    let res6 = client
      .send_mail(
        "a@sender2.test",
        "sender2.test",
        &["u@pool.test".to_owned()],
        b"Subject: msg 6\r\n\r\nhello 6\r\n",
      )
      .await
      .expect("send 6");
    assert!(matches!(
      &res6[0].outcome,
      SendOutcome::Delivered {
        src_ip: Some(IpAddr::V4(_)),
        code: 250,
        ..
      }
    ));
    assert_eq!(stats.borrow().accept_cnt, 4);
    assert_eq!(client.pool_len(), 2);

    // Subsequent delivery with src_ip = 127.0.0.2 reuses that bucket's pooled connection via RSET.
    let res7 = client
      .send_mail(
        "a@sender2.test",
        "sender2.test",
        &["u@pool.test".to_owned()],
        b"Subject: msg 7\r\n\r\nhello 7\r\n",
      )
      .await
      .expect("send 7");
    assert!(matches!(
      &res7[0].outcome,
      SendOutcome::Delivered { code: 250, .. }
    ));
    assert_eq!(stats.borrow().accept_cnt, 4);
    assert_eq!(stats.borrow().rset_cnt, 3);
    assert_eq!(client.pool_len(), 2);

    // Switching back to None reuses the original None bucket's pooled connection via RSET.
    next_src.set(None);
    let res8 = client
      .send_mail(
        "a@sender.test",
        "sender.test",
        &["u@pool.test".to_owned()],
        b"Subject: msg 8\r\n\r\nhello 8\r\n",
      )
      .await
      .expect("send 8");
    assert!(matches!(
      &res8[0].outcome,
      SendOutcome::Delivered { code: 250, .. }
    ));
    assert_eq!(stats.borrow().accept_cnt, 4);
    assert_eq!(stats.borrow().rset_cnt, 4);
    assert_eq!(client.pool_len(), 2);

    drop(client);
    stop.abort();
    let _ = srv_task.await;
    let _ = dns_task.await;
  });
}

#[test]
fn ml23_equal_pref_mx_and_same_family_addr_shuffling() {
  let (exec, core, pool) = setup();

  exec.block_on(async {
    let stop = AbortSource::new();
    let port = 25251_u16;
    let (_, stats_a, task_a) = spawn_mock_smtp(
      core.clone(),
      SocketAddr::from(([10, 20, 0, 1], port)),
      Rc::clone(&pool),
      MockBehavior::NormalPlain,
      stop.token(),
    )
    .await;
    let (_, stats_b, task_b) = spawn_mock_smtp(
      core.clone(),
      SocketAddr::from(([10, 20, 0, 2], port)),
      Rc::clone(&pool),
      MockBehavior::NormalPlain,
      stop.token(),
    )
    .await;
    let (_, stats_backup, task_bak) = spawn_mock_smtp(
      core.clone(),
      SocketAddr::from(([10, 20, 0, 3], port)),
      Rc::clone(&pool),
      MockBehavior::NormalPlain,
      stop.token(),
    )
    .await;
    let (_, stats_c, task_c) = spawn_mock_smtp(
      core.clone(),
      SocketAddr::from(([10, 20, 1, 1], port)),
      Rc::clone(&pool),
      MockBehavior::NormalPlain,
      stop.token(),
    )
    .await;
    let (_, stats_d, task_d) = spawn_mock_smtp(
      core.clone(),
      SocketAddr::from(([10, 20, 1, 2], port)),
      Rc::clone(&pool),
      MockBehavior::NormalPlain,
      stop.token(),
    )
    .await;

    let (dns_addr, dns_task) = spawn_dns(
      core.clone(),
      DnsSpec::MxRecords(
        vec![
          (
            "balanced.test".to_owned(),
            vec![
              (10, "mx-a.balanced.test".to_owned()),
              (10, "mx-b.balanced.test".to_owned()),
              (20, "mx-backup.balanced.test".to_owned()),
            ],
          ),
          (
            "multi-a.test".to_owned(),
            vec![(10, "mx.multi-a.test".to_owned())],
          ),
        ],
        vec![
          ("mx-a.balanced.test".to_owned(), vec![[10, 20, 0, 1]]),
          ("mx-b.balanced.test".to_owned(), vec![[10, 20, 0, 2]]),
          ("mx-backup.balanced.test".to_owned(), vec![[10, 20, 0, 3]]),
          (
            "mx.multi-a.test".to_owned(),
            vec![[10, 20, 1, 1], [10, 20, 1, 2]],
          ),
        ],
      ),
      stop.token(),
    )
    .await;

    let mut cfg = SmtpClientCfg::new(dns_addr);
    cfg.default_port = port;
    cfg.max_pool_conn = 0;

    let outbound = TestOutbound {
      picker: DynamicPicker {
        next_src: Rc::new(Cell::new(None)),
        picked_li: Rc::new(RefCell::new(Vec::new())),
      },
      dkim_key: None,
    };
    let client = SmtpClient::new(core, cfg, outbound, test_client_tls_cfg());

    for _ in 0..30 {
      let res = client
        .send_mail(
          "a@sender.test",
          "sender.test",
          &["u@balanced.test".to_owned()],
          b"Subject: bal\r\n\r\nhi\r\n",
        )
        .await
        .expect("send balanced");
      assert!(matches!(
        &res[0].outcome,
        SendOutcome::Delivered { code: 250, .. }
      ));
    }

    let cnt_a = stats_a.borrow().accept_cnt;
    let cnt_b = stats_b.borrow().accept_cnt;
    let cnt_bak = stats_backup.borrow().accept_cnt;
    assert_eq!(cnt_a + cnt_b, 30);
    assert!(
      cnt_a >= 5 && cnt_b >= 5,
      "skewed MX shuffle: a={cnt_a}, b={cnt_b}"
    );
    assert_eq!(
      cnt_bak, 0,
      "lower-priority MX must not be hit when pref-10 MXs succeed"
    );

    for _ in 0..30 {
      let res = client
        .send_mail(
          "a@sender.test",
          "sender.test",
          &["u@multi-a.test".to_owned()],
          b"Subject: a-rec\r\n\r\nhi\r\n",
        )
        .await
        .expect("send multi-a");
      assert!(matches!(
        &res[0].outcome,
        SendOutcome::Delivered { code: 250, .. }
      ));
    }
    let cnt_c = stats_c.borrow().accept_cnt;
    let cnt_d = stats_d.borrow().accept_cnt;
    assert_eq!(cnt_c + cnt_d, 30);
    assert!(
      cnt_c >= 5 && cnt_d >= 5,
      "skewed A shuffle: c={cnt_c}, d={cnt_d}"
    );

    stop.abort();
    let _ = task_a.await;
    let _ = task_b.await;
    let _ = task_bak.await;
    let _ = task_c.await;
    let _ = task_d.await;
    let _ = dns_task.await;
  });
}

#[test]
fn ml23_421_450_failover_and_data_dot_timeout_no_retry() {
  let (exec, core, pool) = setup();

  exec.block_on(async {
    let stop = AbortSource::new();
    let port = 25252_u16;
    let (_, stats_421, task_421) = spawn_mock_smtp(
      core.clone(),
      SocketAddr::from(([10, 30, 0, 1], port)),
      Rc::clone(&pool),
      MockBehavior::Greet421,
      stop.token(),
    )
    .await;
    let (_, stats_450, task_450) = spawn_mock_smtp(
      core.clone(),
      SocketAddr::from(([10, 30, 0, 2], port)),
      Rc::clone(&pool),
      MockBehavior::Rcpt450,
      stop.token(),
    )
    .await;
    let (_, stats_ok, task_ok) = spawn_mock_smtp(
      core.clone(),
      SocketAddr::from(([10, 30, 0, 3], port)),
      Rc::clone(&pool),
      MockBehavior::NormalPlain,
      stop.token(),
    )
    .await;
    let (_, stats_dot_stall, task_dot_stall) = spawn_mock_smtp(
      core.clone(),
      SocketAddr::from(([10, 30, 1, 1], port)),
      Rc::clone(&pool),
      MockBehavior::DataDotStall {
        stall: Duration::from_millis(200),
      },
      stop.token(),
    )
    .await;
    let (_, stats_dot_bak, task_dot_bak) = spawn_mock_smtp(
      core.clone(),
      SocketAddr::from(([10, 30, 1, 2], port)),
      Rc::clone(&pool),
      MockBehavior::NormalPlain,
      stop.token(),
    )
    .await;

    let (dns_addr, dns_task) = spawn_dns(
      core.clone(),
      DnsSpec::MxRecords(
        vec![
          (
            "failover421.test".to_owned(),
            vec![
              (10, "mx421.test".to_owned()),
              (20, "mx450.test".to_owned()),
              (30, "mxok.test".to_owned()),
            ],
          ),
          (
            "dotstall.test".to_owned(),
            vec![
              (10, "mxdot.test".to_owned()),
              (20, "mxdot-bak.test".to_owned()),
            ],
          ),
        ],
        vec![
          ("mx421.test".to_owned(), vec![[10, 30, 0, 1]]),
          ("mx450.test".to_owned(), vec![[10, 30, 0, 2]]),
          ("mxok.test".to_owned(), vec![[10, 30, 0, 3]]),
          ("mxdot.test".to_owned(), vec![[10, 30, 1, 1]]),
          ("mxdot-bak.test".to_owned(), vec![[10, 30, 1, 2]]),
        ],
      ),
      stop.token(),
    )
    .await;

    let mut cfg = SmtpClientCfg::new(dns_addr);
    cfg.default_port = port;
    cfg.timeouts.data_dot = Duration::from_millis(35);

    let outbound = TestOutbound {
      picker: DynamicPicker {
        next_src: Rc::new(Cell::new(None)),
        picked_li: Rc::new(RefCell::new(Vec::new())),
      },
      dkim_key: None,
    };
    let client = SmtpClient::new(core, cfg, outbound, test_client_tls_cfg());

    // 421 banner on MX1 + 450 all-RCPT on MX2 must fail over to MX3.
    let res_failover = client
      .send_mail(
        "a@sender.test",
        "sender.test",
        &["u@failover421.test".to_owned()],
        b"Subject: failover\r\n\r\nhi\r\n",
      )
      .await
      .expect("failover");
    assert!(matches!(
      &res_failover[0].outcome,
      SendOutcome::Delivered { mx_host, code: 250, .. } if mx_host == "mxok.test"
    ));
    assert_eq!(stats_421.borrow().accept_cnt, 1);
    assert_eq!(stats_450.borrow().accept_cnt, 1);
    assert_eq!(stats_ok.borrow().bodies.len(), 1);

    // DATA dot timeout after sending .\r\n MUST NOT switch to backup MX (prevents duplicates).
    let res_dot = client
      .send_mail(
        "a@sender.test",
        "sender.test",
        &["u@dotstall.test".to_owned()],
        b"Subject: dot timeout\r\n\r\nbody\r\n",
      )
      .await
      .expect("dot timeout result");
    assert!(matches!(
      &res_dot[0].outcome,
      SendOutcome::TempFail {
        mx_host,
        code: 451,
        stage: FailStage::DataDot,
        ..
      } if mx_host == "mxdot.test"
    ));
    assert!(res_dot[0].outcome.is_ambiguous_data_dot());
    assert_eq!(stats_dot_stall.borrow().dot_received_cnt, 1);
    assert_eq!(
      stats_dot_bak.borrow().accept_cnt,
      0,
      "backup MX must never be dialed after ambiguous DATA dot timeout"
    );

    drop(client);
    stop.abort();
    let _ = task_421.await;
    let _ = task_450.await;
    let _ = task_ok.await;
    let _ = task_dot_stall.await;
    let _ = task_dot_bak.await;
    let _ = dns_task.await;
  });
}

#[test]
fn ml23_opportunistic_tls_neg_cache_skips_handshake_and_respects_require_tls() {
  let (exec, core, pool) = setup();

  exec.block_on(async {
    let stop = AbortSource::new();
    let (smtp_addr, stats, srv_task) = spawn_mock_smtp(
      core.clone(),
      SocketAddr::from(([127, 0, 0, 1], 0)),
      Rc::clone(&pool),
      MockBehavior::BrokenStartTls,
      stop.token(),
    )
    .await;
    let (dns_addr, dns_task) = spawn_dns(
      core.clone(),
      DnsSpec::MxRecords(
        vec![(
          "brokentls.test".to_owned(),
          vec![(10, "localhost".to_owned())],
        )],
        vec![("localhost".to_owned(), vec![[127, 0, 0, 1]])],
      ),
      stop.token(),
    )
    .await;

    // Case A: opportunistic TLS remembers broken TLS for ttl=200ms and skips STARTTLS on retry.
    let mut cfg = SmtpClientCfg::new(dns_addr);
    cfg.default_port = smtp_addr.port();
    cfg.require_tls = false;
    cfg.max_pool_conn = 0;
    cfg.tls_neg_ttl = Duration::from_millis(200);
    let outbound = TestOutbound {
      picker: DynamicPicker {
        next_src: Rc::new(Cell::new(None)),
        picked_li: Rc::new(RefCell::new(Vec::new())),
      },
      dkim_key: None,
    };
    let client = SmtpClient::new(core.clone(), cfg, outbound, test_client_tls_cfg());

    let r1 = client
      .send_mail(
        "a@sender.test",
        "sender.test",
        &["u@brokentls.test".to_owned()],
        b"Subject: tls1\r\n\r\nhi 1\r\n",
      )
      .await
      .expect("mail 1");
    assert!(matches!(
      &r1[0].outcome,
      SendOutcome::Delivered { code: 250, .. }
    ));
    assert_eq!(stats.borrow().starttls_cnt, 1);

    let r2 = client
      .send_mail(
        "a@sender.test",
        "sender.test",
        &["u@brokentls.test".to_owned()],
        b"Subject: tls2\r\n\r\nhi 2\r\n",
      )
      .await
      .expect("mail 2");
    assert!(matches!(
      &r2[0].outcome,
      SendOutcome::Delivered { code: 250, .. }
    ));
    assert_eq!(
      stats.borrow().starttls_cnt,
      1,
      "within neg-cache TTL, mail 2 must skip STARTTLS"
    );

    // Advance past neg-cache TTL: STARTTLS is probed again.
    sleep(Duration::from_millis(250)).await;
    let r3 = client
      .send_mail(
        "a@sender.test",
        "sender.test",
        &["u@brokentls.test".to_owned()],
        b"Subject: tls3\r\n\r\nhi 3\r\n",
      )
      .await
      .expect("mail 3");
    assert!(matches!(
      &r3[0].outcome,
      SendOutcome::Delivered { code: 250, .. }
    ));
    assert_eq!(
      stats.borrow().starttls_cnt,
      2,
      "after neg-cache TTL expiry, STARTTLS must be attempted again"
    );

    // Case B: require_tls = true NEVER skips STARTTLS and fails at FailStage::StartTls.
    let mut strict_cfg = SmtpClientCfg::new(dns_addr);
    strict_cfg.default_port = smtp_addr.port();
    strict_cfg.require_tls = true;
    strict_cfg.max_pool_conn = 0;
    strict_cfg.tls_neg_ttl = Duration::from_millis(200);
    let strict_out = TestOutbound {
      picker: DynamicPicker {
        next_src: Rc::new(Cell::new(None)),
        picked_li: Rc::new(RefCell::new(Vec::new())),
      },
      dkim_key: None,
    };
    let strict_client = SmtpClient::new(core, strict_cfg, strict_out, test_client_tls_cfg());
    for expected_cnt in [3_usize, 4_usize] {
      let res = strict_client
        .send_mail(
          "a@sender.test",
          "sender.test",
          &["u@brokentls.test".to_owned()],
          b"Subject: strict\r\n\r\nhi\r\n",
        )
        .await
        .expect("strict tempfail");
      assert!(matches!(
        &res[0].outcome,
        SendOutcome::TempFail {
          stage: FailStage::StartTls,
          ..
        }
      ));
      assert_eq!(stats.borrow().starttls_cnt, expected_cnt);
    }

    drop(client);
    stop.abort();
    let _ = srv_task.await;
    let _ = dns_task.await;
  });
}

#[derive(Default)]
struct CaptureRoute;

impl SmtpRouteSpi for CaptureRoute {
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
    Ok(RouteDecision::Accept(rcpt.to_owned()))
  }
}

#[derive(Default)]
struct CaptureDeliver {
  bodies: Rc<RefCell<Vec<Vec<u8>>>>,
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
    let mut list = self.bodies.borrow_mut();
    let id = format!("Q{}", list.len() + 1);
    list.push(tx);
    Ok(DeliverReply::queued(id))
  }

  async fn abort(&self, _tx: Self::Tx) {}
}

#[test]
fn ml23_prepare_payload_zero_copy_unsigned_and_dkim_large_dot_stuffed() {
  let (exec, core, pool) = setup();
  let bodies = Rc::new(RefCell::new(Vec::new()));
  let deliver = CaptureDeliver {
    bodies: Rc::clone(&bodies),
  };

  let mut raw_msg = Vec::from(
    b"From: a@sender.test\r\nTo: u@large.test\r\nSubject: Large multi-chunk\r\n\r\n.start-dot\r\n"
      .as_slice(),
  );
  let block = b"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcde\r\n";
  for _ in 0..600 {
    raw_msg.extend_from_slice(block);
  }
  raw_msg.extend_from_slice(b".end-dot\r\n");
  assert!(raw_msg.len() > 36_000, "must span multiple 16KiB chunks");

  let dkim_key = Ed25519KeyPair::generate().expect("ed25519");
  let dkim_txt = dkim_key.dkim_txt_value();

  exec.block_on(async {
    let stop = AbortSource::new();
    let listener = TcpListener::bind(core.clone(), "127.0.0.1:0").expect("bind smtp");
    let smtp_addr = listener.local_addr().expect("smtp addr");
    let srv = Rc::new(SmtpServer::plaintext(
      SmtpServerCfg::inbound("localhost"),
      Rc::clone(&pool),
    ));
    let tok = stop.token();
    let route = Rc::new(CaptureRoute);
    let deliver = Rc::new(deliver);
    let srv_task = spawn_local(async move {
      let _ = srv
        .serve_inbound_listener(listener, route, deliver, &tok)
        .await;
    });
    let (dns_addr, dns_task) = spawn_dns(
      core.clone(),
      DnsSpec::MxRecords(
        vec![("large.test".to_owned(), vec![(10, "localhost".to_owned())])],
        vec![("localhost".to_owned(), vec![[127, 0, 0, 1]])],
      ),
      stop.token(),
    )
    .await;

    // 1. Unsigned delivery preserves exact byte-for-byte payload without full to_vec() copy.
    let mut cfg = SmtpClientCfg::new(dns_addr);
    cfg.default_port = smtp_addr.port();
    let unsigned_client = SmtpClient::new(
      core.clone(),
      cfg.clone(),
      TestOutbound {
        picker: DynamicPicker {
          next_src: Rc::new(Cell::new(None)),
          picked_li: Rc::new(RefCell::new(Vec::new())),
        },
        dkim_key: None,
      },
      test_client_tls_cfg(),
    );
    let r_plain = unsigned_client
      .send_mail(
        "a@sender.test",
        "sender.test",
        &["u@large.test".to_owned()],
        &raw_msg,
      )
      .await
      .expect("unsigned send");
    assert!(matches!(
      &r_plain[0].outcome,
      SendOutcome::Delivered { code: 250, .. }
    ));

    // 2. DKIM-signed delivery prepends signature header cleanly while streaming borrowed body.
    let signed_client = SmtpClient::new(
      core,
      cfg,
      TestOutbound {
        picker: DynamicPicker {
          next_src: Rc::new(Cell::new(None)),
          picked_li: Rc::new(RefCell::new(Vec::new())),
        },
        dkim_key: Some(dkim_key),
      },
      test_client_tls_cfg(),
    );
    let r_signed = signed_client
      .send_mail(
        "a@sender.test",
        "sender.test",
        &["u@large.test".to_owned()],
        &raw_msg,
      )
      .await
      .expect("signed send");
    assert!(matches!(
      &r_signed[0].outcome,
      SendOutcome::Delivered { code: 250, .. }
    ));

    drop(unsigned_client);
    drop(signed_client);
    stop.abort();
    let _ = srv_task.await;
    let _ = dns_task.await;
  });

  let stored = bodies.borrow();
  assert_eq!(stored.len(), 2);
  assert_eq!(stored[0], raw_msg);
  assert!(stored[1].starts_with(b"DKIM-Signature:"));
  verify_dkim_msg(&stored[1], &dkim_txt).expect("DKIM verify on large segmented payload");
}
