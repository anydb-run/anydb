//! P0/P1 regression suite for RV38_01, RV38_02, RV38_03 and RV38_04.

use core::{
  cell::Cell,
  future::Future,
  hint::spin_loop,
  net::{Ipv4Addr, Ipv6Addr},
  result::Result as StdResult,
  task::{Context, Poll, Waker},
};
use std::{
  net::{IpAddr, SocketAddr},
  rc::Rc,
};

use anydb_mail_core::{
  ACTION_FORWARD, CreateAccountReq, DkimKeyring, MailDomainRecord, MailPlane, OUTBOX_FAILED,
  OutboxRecord, RouteRuleReq, SUPPRESS_COMPLAINT,
};
use anydb_mail_server::{
  AuthDnsErr, AuthDnsSpi, DnsAuthVerifier, Error, InboundAuthInput, InboundAuthSpi, InboundTxReq,
  MAX_DKIM_KEY_QUERIES, MailEventPayload, MailServer, MailServerConfig, OutboxFailNotice,
  RouteOutcome, SubmitTxReq,
};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{
  ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, PutCond, RangeSpec,
};
use anydb_spi_proto::{EventEmitSpi, EventStageReq, EventTxnSink, ProtoResult};
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};
use anydb_spi_tenant::TriggerCtx;
use anydb_spi_type::{DatabaseId, EngineId, Epoch, SchemaId, TenantId};
use hio_smtp::{EnvelopeVerdict, SmtpDeliverSpi};
use mail_auth_core::{
  ArcSealer, AuthResEntry, AuthResMethod, AuthResStatus, DkimCanon, DkimKey, DkimSigner,
  DmarcPolicyAction, ed25519_from_seed,
};

fn block_on<F: Future>(fut: F) -> F::Output {
  let mut fut = core::pin::pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
    spin_loop();
  }
}

fn peer_v6() -> SocketAddr {
  SocketAddr::new(
    IpAddr::V6(Ipv6Addr::new(0x2001, 0x0db8, 0, 0, 0, 0, 0, 0x42)),
    2525,
  )
}

#[derive(Clone, Default)]
struct CountingObjStore {
  inner: MemObjStore,
  puts: Rc<Cell<usize>>,
  deletes: Rc<Cell<usize>>,
}

impl ObjStore for CountingObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.puts.set(self.puts.get() + 1);
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    self.deletes.set(self.deletes.get() + 1);
    self.inner.delete(key).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

#[derive(Clone)]
struct CountingDns {
  txt: Vec<(String, String)>,
  temp_err_names: Vec<String>,
  txt_queries: Rc<Cell<usize>>,
}

impl CountingDns {
  fn new(txt: Vec<(String, String)>, temp_err_names: Vec<String>) -> Self {
    Self {
      txt,
      temp_err_names,
      txt_queries: Rc::new(Cell::new(0)),
    }
  }
}

impl AuthDnsSpi for CountingDns {
  async fn lookup_txt(&self, name: &str) -> StdResult<Vec<String>, AuthDnsErr> {
    self.txt_queries.set(self.txt_queries.get() + 1);
    let q = name.trim_end_matches('.').to_ascii_lowercase();
    if self
      .temp_err_names
      .iter()
      .any(|n| n.eq_ignore_ascii_case(&q))
    {
      return Err(AuthDnsErr::TempError);
    }
    let recs: Vec<String> = self
      .txt
      .iter()
      .filter(|(k, _)| k.to_ascii_lowercase() == q)
      .map(|(_, v)| v.clone())
      .collect();
    if recs.is_empty() {
      Err(AuthDnsErr::NotFound)
    } else {
      Ok(recs)
    }
  }

  async fn lookup_a(&self, _name: &str) -> StdResult<Vec<Ipv4Addr>, AuthDnsErr> {
    Err(AuthDnsErr::NotFound)
  }

  async fn lookup_aaaa(&self, _name: &str) -> StdResult<Vec<Ipv6Addr>, AuthDnsErr> {
    Err(AuthDnsErr::NotFound)
  }

  async fn lookup_mx(&self, _name: &str) -> StdResult<Vec<String>, AuthDnsErr> {
    Err(AuthDnsErr::NotFound)
  }
}

async fn setup_tenant(
  plane: &MailPlane<MemKvStore, MemObjStore>,
  tid: TenantId,
  dom_name: &str,
) -> (u64, u64) {
  let _ = plane
    .create_ip_pool(TenantId::ROOT, "default", true, true, 1)
    .await;
  let (domain, _) = plane
    .create_domain(tid, dom_name, 1, 1, 1)
    .await
    .expect("domain");
  plane
    .verify_domain(tid, domain.domain_id, 2)
    .await
    .expect("verify");
  let acct = plane
    .create_account(&CreateAccountReq {
      tenant_id: tid,
      domain_id: domain.domain_id,
      local_part: "alice",
      password: b"alice-pass",
      principal_id: Some(10),
      storage_quota_byte: 128 * 1024 * 1024,
      now_ms: 3,
    })
    .await
    .expect("alice");
  (domain.domain_id, acct.account_id)
}

#[test]
fn rv38_01_dual_server_concurrent_async_spool_zero_collision_and_budget_enforced() {
  block_on(async {
    let kv = MemKvStore::new();
    let obj = MemObjStore::new();
    let plane_a = MailPlane::new(kv.clone(), obj.clone()).expect("plane a");
    let plane_b = MailPlane::new(kv, obj.clone()).expect("plane b");
    let tid = TenantId::new(2).expect("tenant");
    let (_, acct_id) = setup_tenant(&plane_a, tid, "spool.example").await;

    let cfg = MailServerConfig {
      mem_budget_byte: 1024 * 1024,
      ..MailServerConfig::default()
    };
    let srv_a = MailServer::new(plane_a, cfg.clone());
    let srv_b = MailServer::new(plane_b, cfg);

    let route = match srv_a
      .route_recipient("alice@spool.example", 10)
      .await
      .expect("r")
    {
      RouteOutcome::Accept(c) => c,
      other => panic!("{other:?}"),
    };

    // 1. Two independent MailServer instances in the same process concurrently spill 50 x 512 KiB
    // messages via async ObjStore staging with zero key collision and bounded MemBudget.
    let mut txs = Vec::with_capacity(50);
    for idx in 0..50_usize {
      let srv = if idx % 2 == 0 { &srv_a } else { &srv_b };
      let mut tx = srv.begin_inbound_tx(InboundTxReq {
        peer: peer_v6(),
        helo: "mx.remote.example",
        sender: "sender@remote.example",
        rcpt_li: vec![("alice@spool.example".to_owned(), route.clone())],
        tls_used: true,
      });
      let hdr = format!("From: s@remote.example\r\nSubject: big-{idx}\r\n\r\n");
      srv
        .append_chunk_async(&mut tx, hdr.as_bytes())
        .await
        .expect("hdr");
      let chunk_256k = vec![b'A' + (idx % 20) as u8; 256 * 1024];
      srv
        .append_chunk_async(&mut tx, &chunk_256k)
        .await
        .expect("part1");
      srv
        .append_chunk_async(&mut tx, &chunk_256k)
        .await
        .expect("part2");
      assert!(tx.is_spilled());
      txs.push((idx % 2 == 0, tx));
    }

    for (use_a, tx) in txs {
      let srv = if use_a { &srv_a } else { &srv_b };
      let msg_id: u64 = srv
        .commit_tx_at(tx, 100)
        .await
        .expect("spilled commit")
        .parse()
        .expect("id");
      let raw = srv
        .plane()
        .read_message_raw(tid, acct_id, msg_id)
        .await
        .expect("read msg");
      assert!(raw.len() > 512 * 1024);
    }

    let left = obj
      .list_page(&ListPageReq {
        prefix: "mail/spool/".into(),
        start_after: None,
        limit: 100,
      })
      .await
      .expect("list")
      .item_li;
    assert!(left.is_empty());

    // 2. Materializing a spilled 512 KiB message when active MemBudget headroom < 512 KiB
    // MUST fail with Error::TooLarge rather than allocating past mem_budget_byte, and cleans spool.
    let mut tx_spilled = srv_a.begin_inbound_tx(InboundTxReq {
      peer: peer_v6(),
      helo: "mx.remote.example",
      sender: "sender@remote.example",
      rcpt_li: vec![("alice@spool.example".to_owned(), route.clone())],
      tls_used: true,
    });
    srv_a
      .append_chunk_async(&mut tx_spilled, b"From: s@r.example\r\n\r\n")
      .await
      .expect("hdr");
    let block_300k = vec![b'Z'; 300 * 1024];
    srv_a
      .append_chunk_async(&mut tx_spilled, &block_300k)
      .await
      .expect("spill 300k");
    assert!(tx_spilled.is_spilled());

    // Hold 800 KiB inline across concurrent connections so < 300 KiB budget remains (1 MiB cap).
    let mut holders = Vec::new();
    for _ in 0..4 {
      let mut h = srv_a.begin_inbound_tx(InboundTxReq {
        peer: peer_v6(),
        helo: "mx.remote.example",
        sender: "sender@remote.example",
        rcpt_li: vec![("alice@spool.example".to_owned(), route.clone())],
        tls_used: true,
      });
      srv_a
        .append_chunk_async(&mut h, b"From: s@r.example\r\n\r\n")
        .await
        .expect("hdr");
      srv_a
        .append_chunk_async(&mut h, &vec![b'Y'; 200 * 1024])
        .await
        .expect("hold 200k");
      holders.push(h);
    }
    assert!(matches!(
      srv_a.commit_tx_at(tx_spilled, 200).await,
      Err(Error::TooLarge)
    ));
    for h in holders {
      srv_a.abort_tx_async(h).await;
    }
    assert_eq!(srv_a.mem_budget().used_byte(), 0);
    let left_after_err = obj
      .list_page(&ListPageReq {
        prefix: "mail/spool/".into(),
        start_after: None,
        limit: 100,
      })
      .await
      .expect("list")
      .item_li;
    assert!(left_after_err.is_empty());
  });
}

#[test]
fn rv38_02_unauth_arf_dos_blocked_and_multi_tenant_scoped() {
  block_on(async {
    let kv = MemKvStore::new();
    let obj = MemObjStore::new();
    let plane = MailPlane::new(kv, obj).expect("plane");
    let t2 = TenantId::new(2).expect("t2");
    let t3 = TenantId::new(3).expect("t3");
    let (dom2, _) = setup_tenant(&plane, t2, "t2.example").await;
    let (dom3, _) = setup_tenant(&plane, t3, "t3.example").await;
    plane
      .create_account(&CreateAccountReq {
        tenant_id: t2,
        domain_id: dom2,
        local_part: "fbl",
        password: b"p",
        principal_id: None,
        storage_quota_byte: 1024 * 1024,
        now_ms: 5,
      })
      .await
      .expect("fbl t2");
    plane
      .create_account(&CreateAccountReq {
        tenant_id: t3,
        domain_id: dom3,
        local_part: "fbl",
        password: b"p",
        principal_id: None,
        storage_quota_byte: 1024 * 1024,
        now_ms: 5,
      })
      .await
      .expect("fbl t3");

    let ed_key = DkimKey::Ed25519(ed25519_from_seed(&[0x44_u8; 32]));
    let signer = DkimSigner::new("isp.example", "s1", ed_key)
      .with_canon(DkimCanon::Relaxed, DkimCanon::Relaxed);
    let dkim_txt = signer.dkim_txt_value().expect("txt");
    let dns = CountingDns::new(
      vec![
        ("s1._domainkey.isp.example".to_owned(), dkim_txt),
        (
          "_dmarc.isp.example".to_owned(),
          "v=DMARC1; p=none".to_owned(),
        ),
      ],
      Vec::new(),
    );
    let srv = MailServer::new(plane.clone(), MailServerConfig::default())
      .with_verifier(DnsAuthVerifier::new(dns));

    // 1. Unauthenticated forged ARF delivered to ordinary user `alice@t2.example` OR `fbl@t2.example`
    // MUST NOT write `SUPPRESS_COMPLAINT` or block subsequent submissions.
    let r_alice = match srv
      .route_recipient("alice@t2.example", 10)
      .await
      .expect("r")
    {
      RouteOutcome::Accept(c) => c,
      other => panic!("{other:?}"),
    };
    let r_fbl2 = match srv.route_recipient("fbl@t2.example", 10).await.expect("r") {
      RouteOutcome::Accept(c) => c,
      other => panic!("{other:?}"),
    };
    let r_fbl3 = match srv.route_recipient("fbl@t3.example", 10).await.expect("r") {
      RouteOutcome::Accept(c) => c,
      other => panic!("{other:?}"),
    };

    let forged_arf = b"From: attacker@isp.example\r\n\
To: alice@t2.example\r\n\
Subject: forged fbl\r\n\
Content-Type: multipart/report; report-type=feedback-report; boundary=\"b1\"\r\n\
\r\n--b1\r\nContent-Type: message/feedback-report\r\n\r\n\
Feedback-Type: abuse\r\n\
Original-Rcpt-To: ceo@partner.example\r\n\
Reported-Domain: t2.example\r\n\
--b1--\r\n";

    let mut tx_forged = srv.begin_inbound_tx(InboundTxReq {
      peer: peer_v6(),
      helo: "mx.evil.example",
      sender: "attacker@isp.example",
      rcpt_li: vec![
        ("alice@t2.example".to_owned(), r_alice.clone()),
        ("fbl@t2.example".to_owned(), r_fbl2),
      ],
      tls_used: true,
    });
    srv.append_chunk(&mut tx_forged, forged_arf).expect("chunk");
    let _ = srv
      .commit_tx_at(tx_forged, 100)
      .await
      .expect("deliver normal");
    assert!(
      plane
        .get_suppression(t2, 0, "ceo@partner.example")
        .await
        .expect("sup")
        .is_none()
    );

    // Subsequent submit to ceo@partner.example succeeds cleanly (not DoS-suppressed).
    let principal = srv
      .authenticate("mail.example.com", "alice@t2.example", b"alice-pass")
      .await
      .expect("auth")
      .expect("principal");
    let mut tx_sub = srv.begin_submit_tx(SubmitTxReq {
      peer: peer_v6(),
      helo: "c.example",
      sender: "alice@t2.example",
      rcpt_li: vec!["ceo@partner.example".to_owned()],
      principal,
      tls_used: true,
    });
    srv
      .append_chunk(
        &mut tx_sub,
        b"From: Alice <alice@t2.example>\r\nSubject: ok\r\n\r\nhello",
      )
      .expect("chunk");
    let _ = srv
      .commit_tx_at(tx_sub, 110)
      .await
      .expect("submit succeeds");

    // 2. Authenticated DMARC-PASS ARF copied to `alice@t2.example` + `fbl@t3.example`
    // with `Reported-Domain: t3.example` suppresses ONLY inside tenant t3, NEVER t2!
    let unsigned_t3 = b"From: fbl@isp.example\r\n\
To: fbl@t3.example\r\n\
Subject: valid fbl\r\n\
Content-Type: multipart/report; report-type=feedback-report; boundary=\"b2\"\r\n\
\r\n--b2\r\nContent-Type: message/feedback-report\r\n\r\n\
Feedback-Type: abuse\r\n\
Original-Rcpt-To: complainer@isp.example\r\n\
Reported-Domain: t3.example\r\n\
--b2--\r\n";
    let hdr = signer.sign(unsigned_t3).expect("sign");
    let mut signed_t3 = format!("{hdr}\r\n").into_bytes();
    signed_t3.extend_from_slice(unsigned_t3);

    let mut tx_cc = srv.begin_inbound_tx(InboundTxReq {
      peer: peer_v6(),
      helo: "mx.isp.example",
      sender: "",
      rcpt_li: vec![
        ("alice@t2.example".to_owned(), r_alice),
        ("fbl@t3.example".to_owned(), r_fbl3),
      ],
      tls_used: true,
    });
    srv.append_chunk(&mut tx_cc, &signed_t3).expect("chunk");
    let _ = srv.commit_tx_at(tx_cc, 200).await.expect("commit cc");

    assert!(
      plane
        .get_suppression(t2, 0, "complainer@isp.example")
        .await
        .expect("t2 sup")
        .is_none()
    );
    let t3_sup = plane
      .get_suppression(t3, 0, "complainer@isp.example")
      .await
      .expect("t3 sup")
      .expect("t3 suppressed");
    assert_eq!(t3_sup.reason, SUPPRESS_COMPLAINT);
  });
}

#[derive(Clone)]
struct StageObjectVerifierEmitter {
  obj: CountingObjStore,
  verified_readable_in_stage: Rc<Cell<bool>>,
}

impl EventEmitSpi for StageObjectVerifierEmitter {
  fn has_rules(&self, _tenant_id: TenantId, _engine_id: EngineId, _is_sys: bool) -> bool {
    true
  }

  fn stage_in_txn<S: EventTxnSink>(
    &self,
    _sink: &mut S,
    _ctx: &TriggerCtx,
    req: &EventStageReq<'_>,
  ) -> ProtoResult<usize> {
    let payload: MailEventPayload = icode::decode(&req.input.payload).expect("decode payload");
    let key = ObjKey::parse(&anydb_mail_core::forward_object_key(
      req.origin_tenant_id.get(),
      payload.outbox_id,
    ))
    .expect("canon key");
    let obj = block_on(self.obj.get(&key));
    if obj.is_ok() {
      self.verified_readable_in_stage.set(true);
    }
    Ok(1)
  }
}

async fn update_domain_row(
  plane: &MailPlane<MemKvStore, CountingObjStore>,
  tid: TenantId,
  dom: &MailDomainRecord,
) {
  let mut txn = plane
    .rel()
    .begin(
      tid,
      DatabaseId::new(1),
      SchemaId::new(1),
      MailDomainRecord::TABLE,
    )
    .await
    .expect("begin dom");
  MailDomainRecord::put(&mut txn, dom).await.expect("put dom");
  txn.commit().await.expect("commit dom");
}

#[test]
fn rv38_03_forward_and_dsn_single_upload_ready_in_stage_and_rollback_deletes() {
  block_on(async {
    let kv = MemKvStore::new();
    let counting_obj = CountingObjStore::default();
    let plane = MailPlane::new(kv, counting_obj.clone())
      .expect("plane")
      .with_dkim_keyring(DkimKeyring::with_key(1, [0x33_u8; 32]));
    let tid = TenantId::new(2).expect("tid");
    plane
      .create_ip_pool(TenantId::ROOT, "default", true, true, 1)
      .await
      .expect("pool");
    let (mut dom, _) = plane
      .create_domain(tid, "fwd.example", 1, 1, 1)
      .await
      .expect("dom");
    plane
      .verify_domain(tid, dom.domain_id, 2)
      .await
      .expect("verify");
    dom.daily_send_quota = 1;
    update_domain_row(&plane, tid, &dom).await;

    plane
      .create_route_rule(&RouteRuleReq {
        tenant_id: tid,
        domain_id: dom.domain_id,
        priority: 1,
        match_kind: 0,
        match_pattern: "fwd",
        action: ACTION_FORWARD,
        action_target: "dest@remote.example",
        stop_on_match: true,
      })
      .await
      .expect("rule");

    let emitter = StageObjectVerifierEmitter {
      obj: counting_obj.clone(),
      verified_readable_in_stage: Rc::new(Cell::new(false)),
    };
    let srv =
      MailServer::new(plane.clone(), MailServerConfig::default()).with_emitter(emitter.clone());
    let route = match srv.route_recipient("fwd@fwd.example", 10).await.expect("r") {
      RouteOutcome::Accept(c) => c,
      other => panic!("{other:?}"),
    };

    // 1. Forward performs strictly 1 ObjStore::put, 0 deletes, and object is ALREADY readable inside stage_in_txn.
    let puts_before = counting_obj.puts.get();
    let dels_before = counting_obj.deletes.get();
    let mut tx1 = srv.begin_inbound_tx(InboundTxReq {
      peer: peer_v6(),
      helo: "mx.orig.example",
      sender: "orig@sender.example",
      rcpt_li: vec![("fwd@fwd.example".to_owned(), route.clone())],
      tls_used: true,
    });
    srv
      .append_chunk(&mut tx1, b"From: o@s.example\r\nSubject: f1\r\n\r\nbody")
      .expect("chunk");
    let out_id: u64 = srv
      .commit_tx_at(tx1, 100)
      .await
      .expect("fwd 1")
      .parse()
      .expect("id");
    assert_eq!(counting_obj.puts.get() - puts_before, 1);
    assert_eq!(counting_obj.deletes.get() - dels_before, 0);
    assert!(emitter.verified_readable_in_stage.get());
    assert!(plane.read_outbox_raw(tid, out_id).await.is_ok());

    // 2. Second forward hits daily_send_quota=1 inside create_outbox_with_id and deletes uploaded object.
    let puts_before_err = counting_obj.puts.get();
    let dels_before_err = counting_obj.deletes.get();
    let mut tx2 = srv.begin_inbound_tx(InboundTxReq {
      peer: peer_v6(),
      helo: "mx.orig.example",
      sender: "orig@sender.example",
      rcpt_li: vec![("fwd@fwd.example".to_owned(), route)],
      tls_used: true,
    });
    srv
      .append_chunk(&mut tx2, b"From: o@s.example\r\nSubject: f2\r\n\r\nbody2")
      .expect("chunk");
    assert!(matches!(
      srv.commit_tx_at(tx2, 101).await,
      Err(Error::Mail(anydb_mail_core::Error::QuotaExceeded))
    ));
    assert_eq!(counting_obj.puts.get() - puts_before_err, 1);
    assert_eq!(counting_obj.deletes.get() - dels_before_err, 1);

    // 3. Remote DSN performs strictly 1 ObjStore::put and 0 deletes on success.
    dom.daily_send_quota = 10;
    update_domain_row(&plane, tid, &dom).await;
    let failed_outbox = OutboxRecord {
      outbox_id: out_id,
      tenant_id: tid.get(),
      domain_id: dom.domain_id,
      account_id: None,
      message_id: 0,
      envelope_from: "remote-sender@other.example".to_owned(),
      rcpt_domain: "dest.example".to_owned(),
      rcpt_to_raw: icode::encode(&vec!["bad@dest.example".to_owned()]),
      state: OUTBOX_FAILED,
      ..OutboxRecord::default()
    };
    let dsn_puts = counting_obj.puts.get();
    let dsn_dels = counting_obj.deletes.get();
    let dsn_res = srv
      .handle_outbox_failure(&OutboxFailNotice {
        tenant_id: tid,
        outbox: &failed_outbox,
        smtp_code: Some(550),
        enhanced_code: Some("5.1.1"),
        diagnostic: "550 5.1.1 User unknown",
        orig_headers: None,
        now_ms: 200,
      })
      .await
      .expect("dsn");
    assert_eq!(counting_obj.puts.get() - dsn_puts, 1);
    assert_eq!(counting_obj.deletes.get() - dsn_dels, 0);
    let dsn_id = dsn_res.dsn_outbox_id.expect("remote dsn outbox");
    assert!(plane.read_outbox_raw(tid, dsn_id).await.is_ok());
  });
}

#[test]
fn rv38_04_multi_from_dmarc_fail_closed_dkim_cap_and_arc_temperror() {
  block_on(async {
    // 1. Multiple From addresses in one header OR dual conflicting From headers
    // MUST yield dmarc=permerror and Reject (never fail-open None).
    let dns1 = CountingDns::new(
      vec![(
        "_dmarc.bank.example".to_owned(),
        "v=DMARC1; p=reject".to_owned(),
      )],
      Vec::new(),
    );
    let verifier1 = DnsAuthVerifier::new(dns1);

    let multi_addr_from =
      b"From: Bank <bank@bank.example>, Attacker <a@evil.example>\r\nSubject: phish\r\n\r\nhi";
    let rep1 = verifier1
      .verify_report(&InboundAuthInput {
        peer: peer_v6(),
        helo: "mx.evil.example",
        sender: "a@evil.example",
        raw_eml: multi_addr_from,
      })
      .await;
    assert_eq!(rep1.dmarc_action, DmarcPolicyAction::Reject);
    assert!(
      rep1
        .entries
        .iter()
        .any(|e| e.method == AuthResMethod::Dmarc && e.result == AuthResStatus::PermError)
    );

    let dual_from_hdr =
      b"From: Bank <bank@bank.example>\r\nFrom: Evil <a@evil.example>\r\nSubject: phish\r\n\r\nhi";
    let rep2 = verifier1
      .verify_report(&InboundAuthInput {
        peer: peer_v6(),
        helo: "mx.evil.example",
        sender: "a@evil.example",
        raw_eml: dual_from_hdr,
      })
      .await;
    assert_eq!(rep2.dmarc_action, DmarcPolicyAction::Reject);
    assert!(
      rep2
        .entries
        .iter()
        .any(|e| e.method == AuthResMethod::Dmarc && e.result == AuthResStatus::PermError)
    );

    // 2. 200 distinct DKIM-Signature headers trigger at most MAX_DKIM_KEY_QUERIES DNS lookups.
    let dns_cap = CountingDns::new(Vec::new(), Vec::new());
    let query_counter = Rc::clone(&dns_cap.txt_queries);
    let verifier_cap = DnsAuthVerifier::new(dns_cap);
    let mut flood_msg = String::new();
    for i in 0..200_usize {
      flood_msg.push_str(&format!(
        "DKIM-Signature: v=1; a=ed25519-sha256; c=relaxed/relaxed; d=evil.example; s=s{i}; h=from; bh=AAAA; b=AAAA\r\n"
      ));
    }
    flood_msg.push_str("From: x@evil.example\r\nSubject: dkim-flood\r\n\r\nbody");
    let _ = verifier_cap
      .verify_report(&InboundAuthInput {
        peer: peer_v6(),
        helo: "mx.evil.example",
        sender: "",
        raw_eml: flood_msg.as_bytes(),
      })
      .await;
    // Allow +1 only for DMARC lookup on `_dmarc.evil.example` (+1 for HELO SPF lookup) = bounded <= MAX_DKIM_KEY_QUERIES + 2.
    assert!(
      query_counter.get() <= MAX_DKIM_KEY_QUERIES + 2,
      "unbounded DKIM DNS queries: {}",
      query_counter.get()
    );

    // 3. ARC key DNS TempError produces arc=temperror instead of misclassifying as cryptographic arc=fail.
    let arc_key = DkimKey::Ed25519(ed25519_from_seed(&[0x88_u8; 32]));
    let sealer = ArcSealer::new("hop.example", "a1", arc_key);
    let base_msg = b"From: sender@hop.example\r\nSubject: arc-temp\r\n\r\nbody";
    let arc_set = sealer
      .seal(
        base_msg,
        "mx.hop.example",
        &[AuthResEntry::new(AuthResMethod::Spf, AuthResStatus::Pass)],
        mail_auth_core::ArcChainStatus::None,
      )
      .expect("seal");
    let arc_msg = arc_set.prepend_to(base_msg);

    let dns_temp = CountingDns::new(Vec::new(), vec!["a1._domainkey.hop.example".to_owned()]);
    let verifier_temp = DnsAuthVerifier::new(dns_temp);
    let rep_arc = verifier_temp
      .verify_report(&InboundAuthInput {
        peer: peer_v6(),
        helo: "mx.hop.example",
        sender: "",
        raw_eml: &arc_msg,
      })
      .await;
    assert!(rep_arc.arc_temp_err);
    assert!(
      rep_arc
        .entries
        .iter()
        .any(|e| e.method == AuthResMethod::Arc && e.result == AuthResStatus::TempError)
    );
    assert!(
      !rep_arc
        .entries
        .iter()
        .any(|e| e.method == AuthResMethod::Arc && e.result == AuthResStatus::Fail)
    );
  });
}

#[test]
fn smtp_deliver_spi_check_submit_sender_and_map_deliver_err() {
  block_on(async {
    let kv = MemKvStore::new();
    let obj = MemObjStore::new();
    let plane = MailPlane::new(kv, obj).expect("plane");
    let tid = TenantId::new(2).expect("tid");
    let _ = setup_tenant(&plane, tid, "spi.example").await;
    let srv = MailServer::new(plane, MailServerConfig::default());
    let principal = srv
      .authenticate("mail.spi.example", "alice@spi.example", b"alice-pass")
      .await
      .expect("auth")
      .expect("principal");

    assert_eq!(
      SmtpDeliverSpi::check_submit_sender(
        &srv,
        peer_v6(),
        "c.example",
        &principal,
        "alice+tag@spi.example"
      )
      .await
      .expect("check"),
      EnvelopeVerdict::Accept
    );
    assert!(matches!(
      SmtpDeliverSpi::check_submit_sender(
        &srv,
        peer_v6(),
        "c.example",
        &principal,
        "victim@spi.example"
      )
      .await
      .expect("check"),
      EnvelopeVerdict::PermFail { code: 553, .. }
    ));

    let (c_dmarc, m_dmarc) = SmtpDeliverSpi::map_deliver_err(&srv, &Error::DmarcRejected);
    assert_eq!(c_dmarc, 550);
    assert!(m_dmarc.starts_with("5.7.1 "));
    let (c_loop, m_loop) = SmtpDeliverSpi::map_deliver_err(&srv, &Error::LoopDepthExceeded);
    assert_eq!(c_loop, 550);
    assert!(m_loop.starts_with("5.4.6 "));
    let (c_size, m_size) = SmtpDeliverSpi::map_deliver_err(&srv, &Error::TooLarge);
    assert_eq!(c_size, 552);
    assert!(m_size.starts_with("5.3.4 "));
    let (c_sup, m_sup) = SmtpDeliverSpi::map_deliver_err(&srv, &Error::Suppressed);
    assert_eq!(c_sup, 550);
    assert!(m_sup.starts_with("5.1.1 "));
    let (c_tmp, m_tmp) = SmtpDeliverSpi::map_deliver_err(&srv, &Error::TempError("dns timeout"));
    assert_eq!(c_tmp, 451);
    assert!(m_tmp.starts_with("4.3.0 "));
  });
}
