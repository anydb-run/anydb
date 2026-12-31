//! Outbound `SmtpClient` loopback integration tests (MX/A/TLSA DNS, DKIM, picker).

#![cfg(all(feature = "recv", feature = "send"))]

use core::{
  cell::{Cell, RefCell},
  net::{IpAddr, SocketAddr},
};
use std::rc::Rc;

use dns_wire::{CLASS_IN, QType, RData, ResourceRecord};
use hio_buf::BufPool;
use hio_cert::{
  CertStore, CertStoreCfg, SharedCfg, StaticCert, SystemClock, client::client_config_builder,
};
use hio_cert_trait::{CertBundle, CertScope};
use hio_conn::{DialContext, DialOutcome, SourceIpPickerSpi};
use hio_dns::{DnsQuery, DnsServer, DnsServerCfg, DnsZoneReply, DnsZoneSpi};
use hio_exec::{Executor, spawn_local, yield_now};
use hio_fixture::{KEY_PEM, LOCALHOST_CERT_DER, LOCALHOST_CERT_PEM};
use hio_mock::MockDriver;
use hio_net::NetCore;
use hio_smtp::{
  DeliverReply, DirectTarget, DkimSignMaterial, EnvelopeVerdict, InboundMeta, RouteDecision,
  SendOutcome, SmtpClient, SmtpClientCfg, SmtpDeliverSpi, SmtpOutboundSpi, SmtpRouteSpi,
  SmtpServer, SmtpServerCfg, SubmitMeta,
};
use hio_sync::AbortSource;
use hio_tcp::TcpListener;
use hio_trait::DriverCfg;
use hio_udp::UdpSock;
use mail_auth_core::{DkimKey, Ed25519KeyPair, verify_dkim_msg};
use rustls::{ClientConfig, RootCertStore, pki_types::CertificateDer};

type MockExec = Executor<MockDriver, Rc<MockDriver>>;
type PickLog = Rc<RefCell<Vec<(String, SocketAddr, String)>>>;
type ReportLog = Rc<RefCell<Vec<(String, DialOutcome)>>>;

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

#[derive(Default)]
struct RecordingPicker {
  pick_li: PickLog,
  report_li: ReportLog,
}

impl SourceIpPickerSpi for RecordingPicker {
  type Err = &'static str;

  async fn pick_source(&self, ctx: &DialContext<'_>) -> Result<Option<IpAddr>, Self::Err> {
    self.pick_li.borrow_mut().push((
      ctx.target_host.to_owned(),
      ctx.target_addr,
      ctx.sender_domain.to_owned(),
    ));
    Ok(None)
  }

  async fn report_outcome(
    &self,
    ctx: &DialContext<'_>,
    _src: Option<IpAddr>,
    outcome: DialOutcome,
  ) {
    self
      .report_li
      .borrow_mut()
      .push((ctx.target_host.to_owned(), outcome));
  }
}

struct TestOutbound {
  picker: RecordingPicker,
  dkim_key: Ed25519KeyPair,
}

impl SmtpOutboundSpi for TestOutbound {
  type Picker = RecordingPicker;
  type Err = &'static str;

  fn picker(&self) -> &Self::Picker {
    &self.picker
  }

  async fn helo_host(&self, _src_ip: IpAddr, _sender_domain: &str) -> Result<String, Self::Err> {
    Ok("out.sender.test".to_owned())
  }

  async fn dkim_key(&self, sender_domain: &str) -> Result<Vec<DkimSignMaterial>, Self::Err> {
    Ok(vec![DkimSignMaterial {
      domain: sender_domain.to_owned(),
      selector: "s1".to_owned(),
      key: DkimKey::Ed25519(self.dkim_key.clone()),
      header_li: Vec::new(),
    }])
  }
}

struct LocalMxZone;

impl DnsZoneSpi for LocalMxZone {
  type Err = &'static str;

  async fn lookup(&self, req: &DnsQuery<'_>) -> Result<DnsZoneReply, Self::Err> {
    let rr = |rdata: RData| ResourceRecord {
      name: req.name_norm.to_owned(),
      rclass: CLASS_IN,
      ttl: 60,
      rdata,
    };
    let answer_li = match (req.name_norm, req.qtype) {
      ("dest.test", QType::Mx) => vec![rr(RData::Mx {
        pref: 10,
        exchange: "localhost".to_owned(),
      })],
      ("localhost", QType::A) => vec![rr(RData::A([127, 0, 0, 1]))],
      _ => return Ok(DnsZoneReply::nxdomain(true)),
    };
    Ok(DnsZoneReply::noerror(true, answer_li))
  }
}

struct TestRoute;

impl SmtpRouteSpi for TestRoute {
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

#[derive(Default)]
struct StoredMail {
  tls_used: bool,
  body: Vec<u8>,
}

#[derive(Default)]
struct CaptureDeliver {
  mail_li: Rc<RefCell<Vec<StoredMail>>>,
  abort_cnt: Rc<Cell<usize>>,
}

impl SmtpDeliverSpi for CaptureDeliver {
  type Tx = StoredMail;
  type Err = &'static str;
  type RouteCtx = String;
  type Principal = String;

  async fn begin_inbound(&self, meta: &InboundMeta<Self::RouteCtx>) -> Result<Self::Tx, Self::Err> {
    Ok(StoredMail {
      tls_used: meta.tls_used,
      body: Vec::new(),
    })
  }

  async fn begin_submit(&self, meta: &SubmitMeta<Self::Principal>) -> Result<Self::Tx, Self::Err> {
    Ok(StoredMail {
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

struct DualOutbound {
  picker: RecordingPicker,
  keys: Vec<(String, DkimKey)>,
}

impl SmtpOutboundSpi for DualOutbound {
  type Picker = RecordingPicker;
  type Err = &'static str;

  fn picker(&self) -> &Self::Picker {
    &self.picker
  }

  async fn helo_host(&self, _src_ip: IpAddr, _sender_domain: &str) -> Result<String, Self::Err> {
    Ok("out.dual.test".to_owned())
  }

  async fn dkim_key(&self, sender_domain: &str) -> Result<Vec<DkimSignMaterial>, Self::Err> {
    Ok(
      self
        .keys
        .iter()
        .map(|(selector, key)| DkimSignMaterial {
          domain: sender_domain.to_owned(),
          selector: selector.clone(),
          key: key.clone(),
          header_li: Vec::new(),
        })
        .collect(),
    )
  }
}

#[test]
fn ml20_outbound_dual_rsa_and_ed25519_signing_verified_with_verify_dkim_all() {
  use hio_exec::spawn_local;
  use hio_smtp::{DirectTarget, SendOutcome, SmtpServer, SmtpServerCfg};
  use hio_sync::AbortSource;
  use hio_tcp::TcpListener;
  use mail_auth_core::{DkimAlg, DkimVerifyOpts, RsaKeyPair, verify_dkim_all};

  let rsa = RsaKeyPair::from_seed([0x42_u8; 32]).expect("rsa key");
  let rsa_txt = rsa.dkim_txt_value().expect("rsa txt");
  let ed = Ed25519KeyPair::generate().expect("ed key");
  let ed_txt = ed.dkim_txt_value();

  // Case 1: both RSA-2048 (s1) and Ed25519 (s2) active -> outbound message carries two valid DKIM signatures.
  {
    let (exec, core, pool) = setup();
    let mail_li = Rc::new(RefCell::new(Vec::new()));
    let abort_cnt = Rc::new(Cell::new(0));
    let deliver = CaptureDeliver {
      mail_li: Rc::clone(&mail_li),
      abort_cnt,
    };

    exec.block_on(Box::pin(async {
      let listener = TcpListener::bind(core.clone(), "127.0.0.1:0").expect("bind");
      let addr = listener.local_addr().expect("addr");
      let server = Rc::new(SmtpServer::plaintext(
        SmtpServerCfg::inbound("mx.dual.test"),
        pool,
      ));
      let abort = AbortSource::new();
      let token = abort.token();
      let srv_task = spawn_local(async move {
        let _ = server
          .serve_inbound_listener(listener, Rc::new(TestRoute), Rc::new(deliver), &token)
          .await;
      });

      let outbound = DualOutbound {
        picker: RecordingPicker::default(),
        keys: vec![
          ("s1".to_owned(), DkimKey::Rsa(rsa.clone())),
          ("s2".to_owned(), DkimKey::Ed25519(ed.clone())),
        ],
      };
      let client = SmtpClient::new(
        core,
        SmtpClientCfg::new(addr),
        outbound,
        test_client_tls_cfg(),
      );
      let raw =
        b"From: alice@sender.test\r\nTo: bob@mx.dual.test\r\nSubject: dual\r\n\r\nhello dual\r\n";
      let res_li = client
        .send_direct(
          DirectTarget::new(addr, "mx.dual.test"),
          "alice@sender.test",
          "sender.test",
          &["bob@mx.dual.test".to_owned()],
          raw,
        )
        .await
        .expect("send dual");
      assert!(matches!(res_li[0].outcome, SendOutcome::Delivered { .. }));

      abort.abort();
      let _ = srv_task.await;
    }));

    let stored = &mail_li.borrow()[0];
    let checks = verify_dkim_all(&stored.body, &DkimVerifyOpts::default(), |dom, sel| match (
      dom, sel,
    ) {
      ("sender.test", "s1") => Ok(rsa_txt.clone()),
      ("sender.test", "s2") => Ok(ed_txt.clone()),
      _ => Err(mail_auth_core::Error::InvalidPublicKey),
    });
    assert_eq!(checks.len(), 2);
    let mut saw_rsa = false;
    let mut saw_ed = false;
    for chk in checks {
      chk.result.expect("each DKIM signature must verify");
      let sig = chk.sig.expect("parsed sig");
      assert_eq!(sig.domain, "sender.test");
      match (sig.selector, sig.alg) {
        ("s1", DkimAlg::Rsa2048Sha256) => saw_rsa = true,
        ("s2", DkimAlg::Ed25519Sha256) => saw_ed = true,
        other => panic!("unexpected selector/alg: {other:?}"),
      }
    }
    assert!(
      saw_rsa && saw_ed,
      "both RSA and Ed25519 signatures required"
    );
  }

  // Case 2: only Ed25519 (s2) active -> outbound message carries exactly one signature.
  {
    let (exec, core, pool) = setup();
    let mail_li = Rc::new(RefCell::new(Vec::new()));
    let abort_cnt = Rc::new(Cell::new(0));
    let deliver = CaptureDeliver {
      mail_li: Rc::clone(&mail_li),
      abort_cnt,
    };

    exec.block_on(Box::pin(async {
      let listener = TcpListener::bind(core.clone(), "127.0.0.1:0").expect("bind");
      let addr = listener.local_addr().expect("addr");
      let server = Rc::new(SmtpServer::plaintext(
        SmtpServerCfg::inbound("mx.dual.test"),
        pool,
      ));
      let abort = AbortSource::new();
      let token = abort.token();
      let srv_task = spawn_local(async move {
        let _ = server
          .serve_inbound_listener(listener, Rc::new(TestRoute), Rc::new(deliver), &token)
          .await;
      });

      let outbound = DualOutbound {
        picker: RecordingPicker::default(),
        keys: vec![("s2".to_owned(), DkimKey::Ed25519(ed.clone()))],
      };
      let client = SmtpClient::new(
        core,
        SmtpClientCfg::new(addr),
        outbound,
        test_client_tls_cfg(),
      );
      let raw = b"From: alice@sender.test\r\nTo: bob@mx.dual.test\r\nSubject: single\r\n\r\nhello single\r\n";
      let res_li = client
        .send_direct(
          DirectTarget::new(addr, "mx.dual.test"),
          "alice@sender.test",
          "sender.test",
          &["bob@mx.dual.test".to_owned()],
          raw,
        )
        .await
        .expect("send single");
      assert!(matches!(res_li[0].outcome, SendOutcome::Delivered { .. }));

      abort.abort();
      let _ = srv_task.await;
    }));

    let stored = &mail_li.borrow()[0];
    let checks = verify_dkim_all(&stored.body, &DkimVerifyOpts::default(), |dom, sel| match (
      dom, sel,
    ) {
      ("sender.test", "s2") => Ok(ed_txt.clone()),
      _ => Err(mail_auth_core::Error::InvalidPublicKey),
    });
    assert_eq!(checks.len(), 1);
    checks[0].result.as_ref().expect("single sig verifies");
    let sig = checks[0].sig.as_ref().expect("parsed sig");
    assert_eq!(sig.selector, "s2");
    assert_eq!(sig.alg, DkimAlg::Ed25519Sha256);
  }
}

#[test]
fn client_send_mail_dkim_partial_reject_and_picker() {
  let (exec, core, pool) = setup();
  let mail_li = Rc::new(RefCell::new(Vec::new()));
  let deliver = CaptureDeliver {
    mail_li: Rc::clone(&mail_li),
    abort_cnt: Rc::new(Cell::new(0)),
  };
  let dkim_key = Ed25519KeyPair::generate().expect("ed25519 key");
  let dkim_txt = dkim_key.dkim_txt_value();
  let pick_li = Rc::new(RefCell::new(Vec::new()));
  let report_li = Rc::new(RefCell::new(Vec::new()));

  let raw_msg = b"From: alice@sender.test\r\nTo: ok@dest.test\r\nSubject: DKIM test\r\n\r\n.dot line\r\nhello world\r\n";

  exec.block_on(Box::pin(async {
    let udp = UdpSock::bind(core.clone(), SocketAddr::from(([127, 0, 0, 1], 0))).expect("bind dns");
    let dns_addr = udp.local_addr().expect("dns addr");
    let dns_abort = AbortSource::new();
    let dns_token = dns_abort.token();
    let dns_task = spawn_local(async move {
      let _ = DnsServer::<MockDriver, LocalMxZone>::serve_udp(
        udp,
        &LocalMxZone,
        DnsServerCfg::default(),
        &dns_token,
      )
      .await;
    });

    let listener = TcpListener::bind(core.clone(), "127.0.0.1:0").expect("bind smtp");
    let smtp_addr = listener.local_addr().expect("smtp addr");
    let srv_cfg = SmtpServerCfg::inbound("localhost");
    let server = Rc::new(SmtpServer::with_cert_store(
      srv_cfg,
      test_cert_store(),
      Rc::clone(&pool),
    ));
    let smtp_abort = AbortSource::new();
    let smtp_token = smtp_abort.token();
    let srv_task = spawn_local(async move {
      server
        .serve_inbound_listener(listener, Rc::new(TestRoute), Rc::new(deliver), &smtp_token)
        .await
        .expect("serve inbound");
    });

    let mut cli_cfg = SmtpClientCfg::new(dns_addr);
    cli_cfg.default_port = smtp_addr.port();
    cli_cfg.require_tls = true;
    let outbound = TestOutbound {
      picker: RecordingPicker {
        pick_li: Rc::clone(&pick_li),
        report_li: Rc::clone(&report_li),
      },
      dkim_key,
    };
    let client = SmtpClient::new(core, cli_cfg, outbound, test_client_tls_cfg());

    let rcpt_li = vec!["ok@dest.test".to_owned(), "bad@dest.test".to_owned()];
    let outcome_li = client
      .send_mail("alice@sender.test", "sender.test", &rcpt_li, raw_msg)
      .await
      .expect("send_mail");

    assert_eq!(outcome_li.len(), 2);
    assert!(matches!(
      &outcome_li[0].outcome,
      SendOutcome::Delivered { mx_host, code: 250, .. } if mx_host == "localhost"
    ));
    assert!(matches!(
      &outcome_li[1].outcome,
      SendOutcome::PermFail { code: 550, .. }
    ));

    let direct_res = client
      .send_direct(
        DirectTarget::new(smtp_addr, "localhost"),
        "alice@sender.test",
        "sender.test",
        &["ok@dest.test".to_owned()],
        raw_msg,
      )
      .await
      .expect("send_direct");
    assert_eq!(direct_res.len(), 1);
    assert!(matches!(
      &direct_res[0].outcome,
      SendOutcome::Delivered { code: 250, .. }
    ));

    smtp_abort.abort();
    dns_abort.abort();
    yield_now().await;
    let _ = srv_task.await;
    let _ = dns_task.await;
  }));

  let stored = mail_li.borrow();
  assert_eq!(stored.len(), 2);
  for mail in stored.iter() {
    assert!(mail.tls_used);
    assert!(mail.body.starts_with(b"DKIM-Signature:"));
    assert!(
      mail
        .body
        .windows(b".dot line".len())
        .any(|w| w == b".dot line")
    );
    verify_dkim_msg(&mail.body, &dkim_txt).expect("DKIM verify");
  }

  let picks = pick_li.borrow();
  let reports = report_li.borrow();
  assert_eq!(picks.len(), 2);
  assert_eq!(picks[0].0, "localhost");
  assert_eq!(picks[0].2, "sender.test");
  assert_eq!(reports.len(), 2);
  assert_eq!(reports[0].1, DialOutcome::Connected);
  assert_eq!(reports[1].1, DialOutcome::Connected);
}
