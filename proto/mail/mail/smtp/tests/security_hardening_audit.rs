//! Regression tests for outbound SMTP hardening: DNS SERVFAIL non-fallback,
//! envelope injection rejection, bounded multi-line replies, stale pool 421
//! recovery, opportunistic TLS downgrade pool exclusion, and EHLO state reset.

#![cfg(all(feature = "recv", feature = "send"))]

use core::{
  cell::Cell,
  error::Error as StdError,
  net::{IpAddr, SocketAddr},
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
use hio_exec::{Either, Executor, sleep, spawn_local, yield_now};
use hio_fixture::{KEY_PEM, LOCALHOST_CERT_DER, LOCALHOST_CERT_PEM};
use hio_mock::MockDriver;
use hio_net::NetCore;
use hio_smtp::{
  DeliverReply, DirectTarget, DkimSignMaterial, EnvelopeVerdict, FailStage, InboundMeta,
  RouteDecision, SendOutcome, SmtpClient, SmtpClientCfg, SmtpDeliverSpi, SmtpError,
  SmtpOutboundSpi, SmtpRouteSpi, SmtpServer, SmtpServerCfg, SubmitMeta, parse_cmd_line,
  parse_reply_code,
};
use hio_sync::{AbortSource, AbortToken};
use hio_tcp::{TcpListener, TcpStream};
use hio_tls::{TlsAcceptor, TlsStream};
use hio_trait::{AsyncReadRent, DriverCfg};
use hio_udp::UdpSock;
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
    let res = match self.io.as_mut() {
      Some(SrvIo::Plain(tcp)) => tcp.write_all(tx.freeze()).await.0,
      Some(SrvIo::Tls(tls)) => tls.write_all(tx.freeze()).await.0,
      None => return false,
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
      let (res, out) = match self.io.as_mut() {
        Some(SrvIo::Plain(tcp)) => tcp.read(rx).await,
        Some(SrvIo::Tls(tls)) => tls.read(rx).await,
        None => return None,
      };
      let n = res.ok()?;
      if n == 0 {
        return None;
      }
      self.buf.extend_from_slice(&out.as_slice()[..n]);
    }
  }

  async fn read_code(&mut self) -> Option<u16> {
    loop {
      let line = self.read_line().await?;
      let (code, more, _) = parse_reply_code(&line)?;
      if !more {
        return Some(code);
      }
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

#[derive(Clone, Copy)]
enum DnsMode {
  MxServFailWithA,
  AddrServFail,
  PoolLocalhost,
}

async fn spawn_test_dns(
  core: NetCore<MockDriver>,
  mode: DnsMode,
  stop: AbortToken,
) -> Result<(SocketAddr, hio_exec::JoinHandle<()>), Box<dyn StdError>> {
  let udp = UdpSock::bind(core, SocketAddr::from(([127, 0, 0, 1], 0)))?;
  let dns_addr = udp.local_addr()?;
  let task = spawn_local(async move {
    let mut rx = LocalBufMut::with_cap(2048);
    while !stop.is_aborted() {
      let (res, buf) = match hio_exec::select(stop.aborted(), udp.recv_from(rx)).await {
        Either::Left(_) => break,
        Either::Right(pair) => pair,
      };
      rx = buf;
      let Ok((n, peer)) = res else { break };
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
      match mode {
        DnsMode::MxServFailWithA => {
          if q.qtype == QType::Mx.code() {
            reply.header.set_rcode(RCode::ServFail);
          } else if q.qtype == QType::A.code() {
            reply.answer_li.push(ResourceRecord {
              name: q.name.clone(),
              rclass: CLASS_IN,
              ttl: 60,
              rdata: RData::A([127, 0, 0, 1]),
            });
          }
        }
        DnsMode::AddrServFail => {
          if q.qtype == QType::Mx.code() {
            reply.answer_li.push(ResourceRecord {
              name: q.name.clone(),
              rclass: CLASS_IN,
              ttl: 60,
              rdata: RData::Mx {
                pref: 10,
                exchange: "mx.fault.test".to_owned(),
              },
            });
          } else if q.qtype == QType::A.code() || q.qtype == QType::Aaaa.code() {
            reply.header.set_rcode(RCode::ServFail);
          }
        }
        DnsMode::PoolLocalhost => {
          if q.qtype == QType::Mx.code() {
            reply.answer_li.push(ResourceRecord {
              name: q.name.clone(),
              rclass: CLASS_IN,
              ttl: 60,
              rdata: RData::Mx {
                pref: 10,
                exchange: "localhost".to_owned(),
              },
            });
          } else if q.qtype == QType::A.code() {
            reply.answer_li.push(ResourceRecord {
              name: q.name.clone(),
              rclass: CLASS_IN,
              ttl: 60,
              rdata: RData::A([127, 0, 0, 1]),
            });
          } else {
            reply.header.set_rcode(RCode::NxDomain);
          }
        }
      }
      if let Ok(bytes) = reply.encode() {
        let mut tx = LocalBufMut::with_cap(bytes.len());
        tx.put_slice(&bytes);
        let _ = udp.send_to(tx.freeze(), peer).await;
      }
    }
  });
  Ok((dns_addr, task))
}

#[test]
fn dns_servfail_never_falls_back_to_implicit_mx_or_450_no_record() -> TestResult {
  for mode in [DnsMode::MxServFailWithA, DnsMode::AddrServFail] {
    let (exec, core, _pool) = setup()?;
    let tls_cfg = test_client_tls_cfg()?;
    exec.block_on(Box::pin(async move {
      let stop = AbortSource::new();
      let (dns_addr, dns_task) = spawn_test_dns(core.clone(), mode, stop.token()).await?;
      let client = SmtpClient::new(core, SmtpClientCfg::new(dns_addr), SimpleOutbound, tls_cfg);
      let res = client
        .send_mail(
          "a@sender.test",
          "sender.test",
          &["u@servfail.test".to_owned()],
          b"Subject: dns\r\n\r\nhi\r\n",
        )
        .await?;
      assert!(matches!(
        &res[0].outcome,
        SendOutcome::TempFail {
          code: 451,
          stage: FailStage::Dns,
          ..
        }
      ));
      stop.abort();
      let _ = dns_task.await;
      Ok::<(), Box<dyn StdError>>(())
    }))?;
  }
  Ok(())
}

#[test]
fn client_rejects_envelope_parameter_injection_and_allows_null_bounce_sender() -> TestResult {
  let (exec, core, pool) = setup()?;
  let tls_cfg = test_client_tls_cfg()?;
  exec.block_on(Box::pin(async move {
    let listener = TcpListener::bind(core.clone(), "127.0.0.1:0")?;
    let addr = listener.local_addr()?;
    let srv_pool = Rc::clone(&pool);
    let srv_task = spawn_local(async move {
      let Ok((tcp, _)) = listener.accept().await else {
        return;
      };
      let mut conn = SrvConn::new(tcp, srv_pool);
      if !conn.write_all(b"220 mx.test ESMTP\r\n").await {
        return;
      }
      while let Some(line) = conn.read_line().await {
        let Some((verb, _)) = parse_cmd_line(&line) else {
          break;
        };
        match verb.as_str() {
          "DATA" => {
            if !conn.write_all(b"354 Go\r\n").await {
              return;
            }
            while let Some(d) = conn.read_line().await {
              if d == ".\r\n" {
                break;
              }
            }
            if !conn.write_all(b"250 OK\r\n").await {
              return;
            }
          }
          "QUIT" => {
            let _ = conn.write_all(b"221 Bye\r\n").await;
            return;
          }
          _ => {
            if !conn.write_all(b"250 OK\r\n").await {
              return;
            }
          }
        }
      }
    });

    let client = SmtpClient::new(
      core,
      SmtpClientCfg::new(SocketAddr::from(([127, 0, 0, 1], 53))),
      SimpleOutbound,
      tls_cfg,
    );

    let bad_rcpt = client
      .send_mail(
        "a@sender.test",
        "sender.test",
        &["victim@dest.test> BODY=8BITMIME".to_owned()],
        b"Subject: x\r\n\r\nhi\r\n",
      )
      .await;
    assert!(matches!(bad_rcpt, Err(SmtpError::InvalidAddr(_))));

    let bad_sender = client
      .send_direct(
        DirectTarget::new(addr, "mx.test"),
        "a@sender.test> SIZE=1",
        "sender.test",
        &["b@mx.test".to_owned()],
        b"Subject: x\r\n\r\nhi\r\n",
      )
      .await;
    assert!(matches!(bad_sender, Err(SmtpError::InvalidAddr(_))));

    // Null reverse-path `""` remains valid for RFC 3464 DSN emission.
    let dsn_ok = client
      .send_direct(
        DirectTarget::new(addr, "mx.test"),
        "",
        "sender.test",
        &["b@mx.test".to_owned()],
        b"Subject: dsn\r\n\r\nbounce\r\n",
      )
      .await?;
    assert!(matches!(
      &dsn_ok[0].outcome,
      SendOutcome::Delivered { code: 250, .. }
    ));

    let _ = srv_task.await;
    Ok::<(), Box<dyn StdError>>(())
  }))
}

#[test]
fn client_caps_unbounded_multiline_smtp_replies() -> TestResult {
  let (exec, core, _pool) = setup()?;
  let tls_cfg = test_client_tls_cfg()?;
  exec.block_on(Box::pin(async move {
    let listener = TcpListener::bind(core.clone(), "127.0.0.1:0")?;
    let addr = listener.local_addr()?;
    let srv_task = spawn_local(async move {
      let Ok((mut tcp, _)) = listener.accept().await else {
        return;
      };
      for _ in 0..80_u8 {
        let mut w = LocalBufMut::with_cap(32);
        w.put_slice(b"250-flood.mx line\r\n");
        if tcp.write_all(w.freeze()).await.0.is_err() {
          break;
        }
      }
      let mut w = LocalBufMut::with_cap(32);
      w.put_slice(b"250 flood.mx end\r\n");
      let _ = tcp.write_all(w.freeze()).await.0;
    });

    let client = SmtpClient::new(
      core,
      SmtpClientCfg::new(SocketAddr::from(([127, 0, 0, 1], 53))),
      SimpleOutbound,
      tls_cfg,
    );
    let out = client
      .send_direct(
        DirectTarget::new(addr, "flood.mx"),
        "a@sender.test",
        "sender.test",
        &["b@flood.mx".to_owned()],
        b"Subject: x\r\n\r\nhi\r\n",
      )
      .await?;
    assert!(matches!(
      &out[0].outcome,
      SendOutcome::TempFail {
        code: 451,
        stage: FailStage::Banner,
        ..
      }
    ));
    let _ = srv_task.await;
    Ok::<(), Box<dyn StdError>>(())
  }))
}

#[test]
fn stale_pooled_421_redials_fresh_and_tls_downgrade_is_never_pooled() -> TestResult {
  let (exec, core, pool) = setup()?;
  let tls_cfg = test_client_tls_cfg()?;
  exec.block_on(Box::pin(async move {
    let stop = AbortSource::new();
    let listener = TcpListener::bind(core.clone(), "127.0.0.1:0")?;
    let smtp_addr = listener.local_addr()?;
    let store = Rc::new(test_cert_store());
    let conn_seq = Rc::new(Cell::new(0_usize));
    let tls_ok_cnt = Rc::new(Cell::new(0_usize));
    let mail_cnt = Rc::new(Cell::new(0_usize));
    let conn_seq_srv = Rc::clone(&conn_seq);
    let tls_ok_srv = Rc::clone(&tls_ok_cnt);
    let mail_srv = Rc::clone(&mail_cnt);
    let pool_srv = Rc::clone(&pool);
    let tok = stop.token();

    // Conn #1 breaks STARTTLS -> plaintext reconnect #2 succeeds (not pooled).
    // Conn #3 (after tls_neg_ttl) succeeds STARTTLS + Mail #2, then 421s Mail #3 -> redials #4.
    let srv_task = spawn_local(async move {
      let mut tasks = Vec::new();
      while !tok.is_aborted() {
        let accepted = match hio_exec::select(tok.aborted(), listener.accept()).await {
          Either::Left(_) => break,
          Either::Right(res) => res,
        };
        let Ok((tcp, _)) = accepted else { break };
        let id = conn_seq_srv.get() + 1;
        conn_seq_srv.set(id);
        let c_pool = Rc::clone(&pool_srv);
        let c_store = Rc::clone(&store);
        let c_tls_ok = Rc::clone(&tls_ok_srv);
        let c_mail = Rc::clone(&mail_srv);
        let c_tok = tok.clone();
        tasks.push(spawn_local(async move {
          let mut conn = SrvConn::new(tcp, c_pool);
          if !conn.write_all(b"220 localhost ESMTP\r\n").await {
            return;
          }
          let mut tls_active = false;
          let mut served_here = 0_usize;
          loop {
            let line = match hio_exec::select(c_tok.aborted(), conn.read_line()).await {
              Either::Left(_) => return,
              Either::Right(Some(line)) => line,
              Either::Right(None) => return,
            };
            let Some((verb, _)) = parse_cmd_line(&line) else {
              break;
            };
            match verb.as_str() {
              "EHLO" => {
                let msg = if tls_active {
                  b"250-localhost\r\n250 8BITMIME\r\n".as_slice()
                } else {
                  b"250-localhost\r\n250-STARTTLS\r\n250 8BITMIME\r\n".as_slice()
                };
                if !conn.write_all(msg).await {
                  return;
                }
              }
              "STARTTLS" => {
                if id == 1 {
                  let _ = conn.write_all(b"220 Ready\r\nNOT-TLS\r\n").await;
                  return;
                }
                if !conn.write_all(b"220 Ready\r\n").await {
                  return;
                }
                if !conn.upgrade_tls(&c_store).await {
                  return;
                }
                tls_active = true;
                c_tls_ok.set(c_tls_ok.get() + 1);
              }
              "RSET" | "RCPT" => {
                if !conn.write_all(b"250 OK\r\n").await {
                  return;
                }
              }
              "MAIL" => {
                if id == 3 && served_here >= 1 {
                  let _ = conn.write_all(b"421 4.7.0 Closing cached conn\r\n").await;
                  return;
                }
                if !conn.write_all(b"250 OK\r\n").await {
                  return;
                }
              }
              "DATA" => {
                if !conn.write_all(b"354 Go\r\n").await {
                  return;
                }
                loop {
                  let d = match hio_exec::select(c_tok.aborted(), conn.read_line()).await {
                    Either::Left(_) => return,
                    Either::Right(Some(d)) => d,
                    Either::Right(None) => break,
                  };
                  if d == ".\r\n" {
                    break;
                  }
                }
                served_here += 1;
                c_mail.set(c_mail.get() + 1);
                if !conn.write_all(b"250 Queued\r\n").await {
                  return;
                }
              }
              "QUIT" => {
                let _ = conn.write_all(b"221 Bye\r\n").await;
                return;
              }
              _ => {
                let _ = conn.write_all(b"500 Err\r\n").await;
              }
            }
          }
        }));
      }
      for t in tasks {
        let _ = t.await;
      }
    });

    let (dns_addr, dns_task) =
      spawn_test_dns(core.clone(), DnsMode::PoolLocalhost, stop.token()).await?;

    let mut cfg = SmtpClientCfg::new(dns_addr);
    cfg.default_port = smtp_addr.port();
    cfg.max_pool_conn = 4;
    cfg.max_deliveries_per_conn = 10;
    cfg.timeouts.idle = Duration::from_secs(10);
    cfg.tls_neg_ttl = Duration::from_millis(60);
    let client = SmtpClient::new(core, cfg, SimpleOutbound, tls_cfg);

    let r1 = client
      .send_mail(
        "a@sender.test",
        "sender.test",
        &["u@poolfix.test".to_owned()],
        b"Subject: m1\r\n\r\nhi\r\n",
      )
      .await?;
    assert!(matches!(
      &r1[0].outcome,
      SendOutcome::Delivered { code: 250, .. }
    ));
    assert_eq!(client.pool_len(), 0);

    sleep(Duration::from_millis(80)).await;
    let r2 = client
      .send_mail(
        "a@sender.test",
        "sender.test",
        &["u@poolfix.test".to_owned()],
        b"Subject: m2\r\n\r\nhi\r\n",
      )
      .await?;
    assert!(matches!(
      &r2[0].outcome,
      SendOutcome::Delivered { code: 250, .. }
    ));
    assert_eq!(tls_ok_cnt.get(), 1);
    assert_eq!(client.pool_len(), 1);

    let r3 = client
      .send_mail(
        "a@sender.test",
        "sender.test",
        &["u@poolfix.test".to_owned()],
        b"Subject: m3\r\n\r\nhi\r\n",
      )
      .await?;
    assert!(matches!(
      &r3[0].outcome,
      SendOutcome::Delivered { code: 250, .. }
    ));
    assert_eq!(mail_cnt.get(), 3);
    assert_eq!(conn_seq.get(), 4);

    drop(client);
    stop.abort();
    let _ = srv_task.await;
    let _ = dns_task.await;
    Ok::<(), Box<dyn StdError>>(())
  }))
}

#[derive(Default)]
struct AcceptRoute;

impl SmtpRouteSpi for AcceptRoute {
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

#[derive(Default)]
struct EmptyDeliver;

impl SmtpDeliverSpi for EmptyDeliver {
  type Tx = ();
  type Err = &'static str;
  type RouteCtx = ();
  type Principal = ();

  async fn begin_inbound(
    &self,
    _meta: &InboundMeta<Self::RouteCtx>,
  ) -> Result<Self::Tx, Self::Err> {
    Ok(())
  }

  async fn begin_submit(&self, _meta: &SubmitMeta<Self::Principal>) -> Result<Self::Tx, Self::Err> {
    Ok(())
  }

  async fn write_chunk(&self, _tx: &mut Self::Tx, _chunk: &[u8]) -> Result<(), Self::Err> {
    Ok(())
  }

  async fn commit(&self, _tx: Self::Tx) -> Result<DeliverReply, Self::Err> {
    Ok(DeliverReply::queued("q1"))
  }

  async fn abort(&self, _tx: Self::Tx) {}
}

#[test]
fn server_ehlo_resets_prior_mail_transaction_state() -> TestResult {
  let (exec, core, pool) = setup()?;
  exec.block_on(Box::pin(async move {
    let listener = TcpListener::bind(core.clone(), "127.0.0.1:0")?;
    let addr = listener.local_addr()?;
    let srv = Rc::new(SmtpServer::plaintext(
      SmtpServerCfg::inbound("mx.reset.test"),
      Rc::clone(&pool),
    ));
    let abort = AbortSource::new();
    let tok = abort.token();
    let srv_task = spawn_local(async move {
      let _ = srv
        .serve_inbound_listener(listener, Rc::new(AcceptRoute), Rc::new(EmptyDeliver), &tok)
        .await;
    });

    let tcp = TcpStream::connect(core, addr).await?;
    let mut cli = SrvConn::new(tcp, pool);
    assert_eq!(cli.read_code().await, Some(220));
    cli.write_all(b"EHLO one.test\r\n").await;
    assert_eq!(cli.read_code().await, Some(250));
    cli.write_all(b"MAIL FROM:<a@one.test>\r\n").await;
    assert_eq!(cli.read_code().await, Some(250));
    cli.write_all(b"RCPT TO:<u@mx.reset.test>\r\n").await;
    assert_eq!(cli.read_code().await, Some(250));

    // Re-issuing EHLO must reset prior MAIL/RCPT state so DATA returns 503.
    cli.write_all(b"EHLO two.test\r\n").await;
    assert_eq!(cli.read_code().await, Some(250));
    cli.write_all(b"DATA\r\n").await;
    assert_eq!(cli.read_code().await, Some(503));
    cli.write_all(b"QUIT\r\n").await;
    assert_eq!(cli.read_code().await, Some(221));

    abort.abort();
    yield_now().await;
    let _ = srv_task.await;
    Ok::<(), Box<dyn StdError>>(())
  }))
}
