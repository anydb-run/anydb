//! Batch 2 P0/P1 integration tests (`ML12`, `ML13`, `ML15`, `ML18`, `ML19`, `ML21`, `ML22`, `ML25`, `ML26`).

use core::{
  future::Future,
  hint::spin_loop,
  net::{Ipv4Addr, Ipv6Addr},
  result::Result as StdResult,
  task::{Context, Poll, Waker},
};
use std::{
  cell::RefCell,
  net::{IpAddr, SocketAddr},
  rc::Rc,
};

use anydb_mail_core::{
  ACTION_DISCARD, ACTION_FORWARD, ACTION_MAILBOX, ACTION_WORKER, CreateAccountReq, DkimKeyring,
  MAX_MAIL_HOP_DEPTH, MESSAGE_BOUNCED, MailPlane, OUTBOX_DELIVERED, OUTBOX_FAILED, OUTBOX_PENDING,
  ROUTE_CATCH_ALL, ROUTE_EXACT, ROUTE_PLUS_PREFIX, RouteRuleReq, SUPPRESS_COMPLAINT,
  SUPPRESS_HARD_BOUNCE, V6_RETIRED, forward_object_key, worker_object_key,
};
use anydb_mail_route::{
  AttemptOutcome, BounceClass, MailOutboxScheduler, SchedulerCfg, SourceOutcomeAction,
};
use anydb_mail_server::{
  ARC_STATUS_PASS, AUTH_MASK_ARC_PASS, AUTH_MASK_DKIM_PASS, AUTH_MASK_DMARC_PASS, AuthDnsErr,
  AuthDnsSpi, DnsAuthVerifier, Error, FLAG_DMARC_QUARANTINE, FOLDER_JUNK_QUARANTINE,
  INLINE_SPOOL_CAP_BYTE, InboundTxReq, MailEventPayload, MailServer, MailServerConfig,
  OutboxAttemptCompleteReq, OutboxFailNotice, OutboxSendResultsReq, RouteAction, RouteOutcome,
  SmtpBounceReportReq, SubmitTxReq,
};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{ListPageReq, ObjKey, ObjStore};
use anydb_spi_proto::{EventEmitSpi, EventStageReq, EventTxnSink, ProtoResult};
use anydb_spi_tenant::TriggerCtx;
use anydb_spi_type::{EngineId, TenantId};
use hio_conn::{DialContext, SourceIpPickerSpi};
use mail_auth_core::{
  ArcChainStatus, DkimCanon, DkimKey, DkimSigner, ed25519_from_seed, verify_arc,
};

mod support;
use support::TestNoopEmitter;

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
struct MockDns {
  txt: Vec<(String, String)>,
  temp_err_names: Vec<String>,
}

impl AuthDnsSpi for MockDns {
  async fn lookup_txt(&self, name: &str) -> StdResult<Vec<String>, AuthDnsErr> {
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

type EvEntry = (String, String, u64, u8, MailEventPayload);

#[derive(Clone, Default)]
struct EvLog(Rc<RefCell<Vec<EvEntry>>>);

impl EventEmitSpi for EvLog {
  fn has_rules(&self, _tenant_id: TenantId, _engine_id: EngineId, _is_sys: bool) -> bool {
    true
  }

  fn stage_in_txn<S: EventTxnSink>(
    &self,
    _sink: &mut S,
    ctx: &TriggerCtx,
    req: &EventStageReq<'_>,
  ) -> ProtoResult<usize> {
    let payload: MailEventPayload = icode::decode(&req.input.payload).unwrap_or_default();
    self.0.borrow_mut().push((
      req.input.source_path.clone(),
      req.input.event_kind.clone(),
      req.occurrence_id,
      ctx.hop_depth,
      payload,
    ));
    Ok(1)
  }
}

struct Harness {
  tenant_id: TenantId,
  domain_id: u64,
  account_id: u64,
  plane: MailPlane<MemKvStore, MemObjStore>,
}

async fn setup_domain_and_user() -> Harness {
  let kv = MemKvStore::new();
  let obj = MemObjStore::new();
  let plane = MailPlane::new(kv, obj)
    .expect("plane")
    .with_dkim_keyring(DkimKeyring::with_key(1, [0x77_u8; 32]));
  let tenant_id = TenantId::new(2).expect("tenant");
  let pool = plane
    .create_ip_pool(TenantId::ROOT, "default", true, true, 1)
    .await
    .expect("pool");
  let (domain, _) = plane
    .create_domain(tenant_id, "example.com", 1, pool.pool_id, 1)
    .await
    .expect("domain");
  plane
    .verify_domain(tenant_id, domain.domain_id, 2)
    .await
    .expect("verify");
  let account = plane
    .create_account(&CreateAccountReq {
      tenant_id,
      domain_id: domain.domain_id,
      local_part: "alice",
      password: b"alice-pass",
      principal_id: Some(10),
      storage_quota_byte: 4 * 1024 * 1024,
      now_ms: 3,
    })
    .await
    .expect("account");
  Harness {
    tenant_id,
    domain_id: domain.domain_id,
    account_id: account.account_id,
    plane,
  }
}

#[test]
fn ml12_submit_enforces_mail_from_and_from_header_ownership_with_subaddressing() {
  block_on(async {
    let h = setup_domain_and_user().await;
    let server = MailServer::try_with_parts(h.plane, MailServerConfig::default(), TestNoopEmitter)
      .expect("valid test mail server");
    let principal = server
      .authenticate("mail.example.com", "alice@example.com", b"alice-pass")
      .await
      .expect("auth")
      .expect("principal");

    // 1. Mismatched `From:` header must be rejected even if `MAIL FROM` matches principal.
    let mut tx_spoof_hdr = server.begin_submit_tx(SubmitTxReq {
      peer: peer_v6(),
      helo: "c.example",
      sender: "alice@example.com",
      rcpt_li: vec!["dest@remote.example".to_owned()],
      principal: principal.clone(),
      tls_used: true,
    });
    server
      .append_chunk(
        &mut tx_spoof_hdr,
        b"From: Boss <boss@example.com>\r\nSubject: spoof\r\n\r\nhi",
      )
      .expect("chunk");
    assert!(matches!(
      server.commit_tx(tx_spoof_hdr).await,
      Err(Error::PermissionDenied)
    ));

    // 2. Mismatched `MAIL FROM` must be rejected even if `From:` matches principal.
    let mut tx_spoof_env = server.begin_submit_tx(SubmitTxReq {
      peer: peer_v6(),
      helo: "c.example",
      sender: "boss@example.com",
      rcpt_li: vec!["dest@remote.example".to_owned()],
      principal: principal.clone(),
      tls_used: true,
    });
    server
      .append_chunk(
        &mut tx_spoof_env,
        b"From: Alice <alice@example.com>\r\nSubject: spoof\r\n\r\nhi",
      )
      .expect("chunk");
    assert!(matches!(
      server.commit_tx(tx_spoof_env).await,
      Err(Error::PermissionDenied)
    ));
    assert!(
      server
        .plane()
        .list_outbox(h.tenant_id)
        .await
        .expect("list")
        .is_empty()
    );

    // 3. `+tag` sub-address matching base account succeeds cleanly.
    let mut tx_ok = server.begin_submit_tx(SubmitTxReq {
      peer: peer_v6(),
      helo: "c.example",
      sender: "alice+out@example.com",
      rcpt_li: vec!["dest@remote.example".to_owned()],
      principal,
      tls_used: true,
    });
    server
      .append_chunk(
        &mut tx_ok,
        b"From: Alice <alice+hdr@example.com>\r\nSubject: tag-ok\r\n\r\nhi",
      )
      .expect("chunk");
    let _ = server.commit_tx(tx_ok).await.expect("sub-address commit");
  });
}

#[test]
fn ml13_streaming_spool_budget_and_recipient_dedup_single_raw_object() {
  block_on(async {
    let h = setup_domain_and_user().await;
    let cfg = MailServerConfig {
      mem_budget_byte: 32 * 1024,
      ..MailServerConfig::default()
    };
    let server =
      MailServer::try_with_parts(h.plane, cfg, TestNoopEmitter).expect("valid test mail server");
    let principal = server
      .authenticate("mail.example.com", "alice@example.com", b"alice-pass")
      .await
      .expect("auth")
      .expect("principal");

    // 1. MemBudget stops concurrent heap saturation before OOM and releases cleanly on abort.
    let mut tx1 = server.begin_submit_tx(SubmitTxReq {
      peer: peer_v6(),
      helo: "c.example",
      sender: "alice@example.com",
      rcpt_li: vec!["dest@other.example".to_owned()],
      principal: principal.clone(),
      tls_used: true,
    });
    let mut chunk_a = b"From: Alice <alice@example.com>\r\n\r\n".to_vec();
    chunk_a.extend(vec![b'a'; 24 * 1024]);
    let chunk_a_len = chunk_a.len();
    server
      .append_chunk(&mut tx1, &chunk_a)
      .expect("under budget");
    assert_eq!(server.mem_budget().used_byte(), chunk_a_len);

    let mut tx2 = server.begin_submit_tx(SubmitTxReq {
      peer: peer_v6(),
      helo: "c.example",
      sender: "alice@example.com",
      rcpt_li: vec!["dest@other.example".to_owned()],
      principal: principal.clone(),
      tls_used: true,
    });
    let mut chunk_b = b"From: Alice <alice@example.com>\r\n\r\n".to_vec();
    chunk_b.extend(vec![b'b'; 10 * 1024]);
    assert!(matches!(
      server.append_chunk(&mut tx2, &chunk_b),
      Err(Error::TooLarge)
    ));
    server.abort_tx(tx2);
    server.abort_tx(tx1);
    assert_eq!(server.mem_budget().used_byte(), 0);

    // 2. Streaming > 256 KiB payload spills to auto-cleaned disk spool releasing heap budget.
    let cfg_big = MailServerConfig {
      mem_budget_byte: 2 * 1024 * 1024,
      ..MailServerConfig::default()
    };
    let big_server = MailServer::try_with_parts(
      MailPlane::new(server.plane().store().clone(), server.plane().obj().clone()).expect("reopen"),
      cfg_big,
      TestNoopEmitter,
    )
    .expect("valid test mail server");
    let route = match big_server
      .route_recipient("alice@example.com", 50)
      .await
      .expect("route")
    {
      RouteOutcome::Accept(ctx) => ctx,
      other => panic!("unexpected {other:?}"),
    };
    let mut tx_big = big_server.begin_inbound_tx(InboundTxReq {
      peer: peer_v6(),
      helo: "mx.remote.example",
      sender: "sender@remote.example",
      rcpt_li: vec![("alice@example.com".to_owned(), route)],
      tls_used: true,
    });
    let hdr = b"From: Sender <sender@remote.example>\r\nSubject: big\r\n\r\n";
    big_server
      .append_chunk_async(&mut tx_big, hdr)
      .await
      .expect("hdr");
    let big_chunk = vec![b'X'; INLINE_SPOOL_CAP_BYTE + 32 * 1024];
    for piece in big_chunk.chunks(16 * 1024) {
      big_server
        .append_chunk_async(&mut tx_big, piece)
        .await
        .expect("piece");
    }
    assert!(tx_big.is_spilled());
    assert!(big_server.mem_budget().used_byte() <= INLINE_SPOOL_CAP_BYTE);
    let msg_id = big_server
      .commit_tx_at(tx_big, 100)
      .await
      .expect("spilled inbound commit")
      .parse::<u64>()
      .expect("id");
    assert_eq!(big_server.mem_budget().used_byte(), 0);
    let spool_left = big_server
      .plane()
      .obj()
      .list_page(&ListPageReq {
        prefix: "mail/spool/".into(),
        start_after: None,
        limit: 10,
      })
      .await
      .expect("list spool")
      .item_li;
    assert!(spool_left.is_empty());
    let stored = big_server
      .plane()
      .read_message_raw(h.tenant_id, h.account_id, msg_id)
      .await
      .expect("read big raw");
    assert!(stored.len() > INLINE_SPOOL_CAP_BYTE);

    // 3. Multi-recipient submit deduplicates case-folded duplicates and writes ONE raw object per message.
    let before_objs = big_server
      .plane()
      .obj()
      .list_page(&ListPageReq {
        prefix: format!("mail/{}/", h.tenant_id.get()).into(),
        start_after: None,
        limit: 100,
      })
      .await
      .expect("list objs")
      .item_li
      .len();
    let mut tx_multi = big_server.begin_submit_tx(SubmitTxReq {
      peer: peer_v6(),
      helo: "c.example",
      sender: "alice@example.com",
      rcpt_li: vec![
        "Dup@Dom1.example".to_owned(),
        "dup@dom1.example".to_owned(),
        "second@dom1.example".to_owned(),
        "third@dom2.example".to_owned(),
      ],
      principal,
      tls_used: true,
    });
    big_server
      .append_chunk(
        &mut tx_multi,
        b"From: Alice <alice@example.com>\r\nSubject: dedup\r\n\r\nshared payload",
      )
      .expect("chunk");
    let _ = big_server
      .commit_tx_at(tx_multi, 200)
      .await
      .expect("multi commit");

    let after_objs = big_server
      .plane()
      .obj()
      .list_page(&ListPageReq {
        prefix: format!("mail/{}/", h.tenant_id.get()).into(),
        start_after: None,
        limit: 100,
      })
      .await
      .expect("list objs")
      .item_li
      .len();
    // Strictly 1 new raw blob written despite 4 recipients across 2 domains.
    assert_eq!(after_objs, before_objs + 1);
    let outbox_li = big_server
      .plane()
      .list_outbox(h.tenant_id)
      .await
      .expect("outbox");
    assert_eq!(outbox_li.len(), 2);
    assert_eq!(outbox_li[0].message_id, outbox_li[1].message_id);
  });
}

#[test]
fn ml15_ed25519_dkim_dmarc_reject_quarantine_and_spoofed_auth_results_stripping() {
  block_on(async {
    let h = setup_domain_and_user().await;
    let ed_key = DkimKey::Ed25519(ed25519_from_seed(&[0x55_u8; 32]));
    let signer = DkimSigner::new("remote.example", "ed1", ed_key)
      .with_canon(DkimCanon::Relaxed, DkimCanon::Relaxed);
    let ed_txt = signer.dkim_txt_value().expect("ed txt");

    let raw_unsigned = b"Authentication-Results: mx.local; dkim=pass; dmarc=pass\r\n\
From: Sender <sender@remote.example>\r\n\
To: Alice <alice@example.com>\r\n\
Subject: ed25519\r\n\
Message-ID: <ed@remote.example>\r\n\
\r\nhello world";
    let dkim_hdr = signer.sign(raw_unsigned).expect("sign ed25519");
    let mut signed_valid = format!("{dkim_hdr}\r\n").into_bytes();
    signed_valid.extend_from_slice(raw_unsigned);

    // 1. Tamper body -> DKIM fails & DMARC `p=reject` rejects delivery cleanly.
    let mut tampered = signed_valid.clone();
    tampered.extend_from_slice(b" TAMPERED");
    let cfg = MailServerConfig {
      hostname: "mx.local".to_owned(),
      ..MailServerConfig::default()
    };
    let reject_dns = MockDns {
      txt: vec![
        ("ed1._domainkey.remote.example".to_owned(), ed_txt.clone()),
        (
          "_dmarc.remote.example".to_owned(),
          "v=DMARC1; p=reject".to_owned(),
        ),
      ],
      temp_err_names: Vec::new(),
    };
    let reject_srv = MailServer::try_with_parts(h.plane.clone(), cfg.clone(), TestNoopEmitter)
      .expect("valid test mail server")
      .with_verifier(DnsAuthVerifier::new(reject_dns));
    let route = match reject_srv
      .route_recipient("alice@example.com", 10)
      .await
      .expect("route")
    {
      RouteOutcome::Accept(ctx) => ctx,
      other => panic!("unexpected {other:?}"),
    };
    let mut tx_bad = reject_srv.begin_inbound_tx(InboundTxReq {
      peer: peer_v6(),
      helo: "mx.remote.example",
      sender: "sender@remote.example",
      rcpt_li: vec![("alice@example.com".to_owned(), route.clone())],
      tls_used: true,
    });
    reject_srv
      .append_chunk(&mut tx_bad, &tampered)
      .expect("chunk");
    assert!(matches!(
      reject_srv.commit_tx(tx_bad).await,
      Err(Error::DmarcRejected)
    ));

    // 2. Quarantine policy delivers to Junk with quarantine flag & strips spoofed Authentication-Results.
    let quar_dns = MockDns {
      txt: vec![
        ("ed1._domainkey.remote.example".to_owned(), ed_txt.clone()),
        (
          "_dmarc.remote.example".to_owned(),
          "v=DMARC1; p=quarantine".to_owned(),
        ),
      ],
      temp_err_names: Vec::new(),
    };
    let quar_srv = MailServer::try_with_parts(h.plane.clone(), cfg.clone(), TestNoopEmitter)
      .expect("valid test mail server")
      .with_verifier(DnsAuthVerifier::new(quar_dns));
    let mut tx_quar = quar_srv.begin_inbound_tx(InboundTxReq {
      peer: peer_v6(),
      helo: "mx.remote.example",
      sender: "sender@remote.example",
      rcpt_li: vec![("alice@example.com".to_owned(), route.clone())],
      tls_used: true,
    });
    quar_srv
      .append_chunk(&mut tx_quar, &tampered)
      .expect("chunk");
    let q_id = quar_srv
      .commit_tx(tx_quar)
      .await
      .expect("quarantine commit")
      .parse::<u64>()
      .expect("id");
    let q_row = quar_srv
      .plane()
      .get_message(h.tenant_id, h.account_id, q_id)
      .await
      .expect("get")
      .expect("exists");
    assert_eq!(
      q_row.flag_mask & FLAG_DMARC_QUARANTINE,
      FLAG_DMARC_QUARANTINE
    );
    assert_eq!(q_row.folder_id, FOLDER_JUNK_QUARANTINE);
    let q_raw = String::from_utf8(
      quar_srv
        .plane()
        .read_message_raw(h.tenant_id, h.account_id, q_id)
        .await
        .expect("read"),
    )
    .expect("utf8");
    // Only ONE Authentication-Results header for `mx.local` and it MUST say fail, never the forged pass!
    assert_eq!(q_raw.matches("Authentication-Results: mx.local").count(), 1);
    assert!(q_raw.contains("dmarc=fail"));

    // 3. Valid Ed25519 signature passes DMARC & strict TempError fails closed with Error::TempError.
    let mut tx_ok = quar_srv.begin_inbound_tx(InboundTxReq {
      peer: peer_v6(),
      helo: "mx.remote.example",
      sender: "sender@remote.example",
      rcpt_li: vec![("alice@example.com".to_owned(), route.clone())],
      tls_used: true,
    });
    quar_srv
      .append_chunk(&mut tx_ok, &signed_valid)
      .expect("chunk");
    let ok_id = quar_srv
      .commit_tx(tx_ok)
      .await
      .expect("valid ed25519 commit")
      .parse::<u64>()
      .expect("id");
    let ok_row = quar_srv
      .plane()
      .get_message(h.tenant_id, h.account_id, ok_id)
      .await
      .expect("get")
      .expect("exists");
    assert_eq!(
      ok_row.auth_result_mask & (AUTH_MASK_DKIM_PASS | AUTH_MASK_DMARC_PASS),
      AUTH_MASK_DKIM_PASS | AUTH_MASK_DMARC_PASS
    );

    let strict_cfg = MailServerConfig {
      strict_dmarc_temp_err: true,
      ..cfg
    };
    let temp_srv = MailServer::try_with_parts(h.plane, strict_cfg, TestNoopEmitter)
      .expect("valid test mail server")
      .with_verifier(DnsAuthVerifier::new(MockDns {
        txt: vec![("ed1._domainkey.remote.example".to_owned(), ed_txt)],
        temp_err_names: vec!["_dmarc.remote.example".to_owned()],
      }));
    let mut tx_tmp = temp_srv.begin_inbound_tx(InboundTxReq {
      peer: peer_v6(),
      helo: "mx.remote.example",
      sender: "sender@remote.example",
      rcpt_li: vec![("alice@example.com".to_owned(), route)],
      tls_used: true,
    });
    temp_srv
      .append_chunk(&mut tx_tmp, &signed_valid)
      .expect("chunk");
    assert!(matches!(
      temp_srv.commit_tx(tx_tmp).await,
      Err(Error::TempError(_))
    ));
  });
}

#[test]
fn ml18_ml19_ml21_forward_srs_arc_and_worker_object_reclaim_hop_limits() {
  block_on(async {
    let h = setup_domain_and_user().await;
    // Generate and promote an RSA-2048 active DKIM key on `example.com` so ARC sealing runs.
    let warmup = h
      .plane
      .dkim_begin_rotation(h.tenant_id, h.domain_id, 10)
      .await
      .expect("rotate");
    h.plane
      .dkim_promote(h.tenant_id, h.domain_id, warmup.slot, 11)
      .await
      .expect("promote");
    let mats = anydb_mail_server::dkim_material_for(&h.plane, "example.com")
      .await
      .expect("mat");
    assert_eq!(mats.len(), 1);
    let mat = &mats[0];
    let dkim_txt = mat.key.dkim_txt_value().expect("txt");
    let expected_selector = mat.selector.clone();

    h.plane
      .create_route_rule(&RouteRuleReq {
        tenant_id: h.tenant_id,
        domain_id: h.domain_id,
        priority: 1,
        match_kind: 0,
        match_pattern: "fwd",
        action: ACTION_FORWARD,
        action_target: "dest@remote.example",
        stop_on_match: true,
      })
      .await
      .expect("fwd rule");
    h.plane
      .create_route_rule(&RouteRuleReq {
        tenant_id: h.tenant_id,
        domain_id: h.domain_id,
        priority: 2,
        match_kind: 0,
        match_pattern: "hook",
        action: ACTION_WORKER,
        action_target: "on_mail",
        stop_on_match: true,
      })
      .await
      .expect("worker rule");

    let ev_log = EvLog::default();
    let server = MailServer::try_with_parts(h.plane, MailServerConfig::default(), ev_log.clone())
      .expect("valid test mail server");

    let fwd_route = match server
      .route_recipient("fwd@example.com", 100)
      .await
      .expect("r")
    {
      RouteOutcome::Accept(c) => c,
      other => panic!("{other:?}"),
    };
    let mut tx_fwd = server.begin_inbound_tx(InboundTxReq {
      peer: peer_v6(),
      helo: "mx.orig.example",
      sender: "orig@sender.example",
      rcpt_li: vec![("fwd@example.com".to_owned(), fwd_route.clone())],
      tls_used: true,
    });
    let payload = b"From: Orig <orig@sender.example>\r\nSubject: fwd\r\n\r\nforward body";
    server.append_chunk(&mut tx_fwd, payload).expect("chunk");
    let fwd_id = server
      .commit_tx_at(tx_fwd, 1_700_000_000_000)
      .await
      .expect("fwd commit")
      .parse::<u64>()
      .expect("outbox id");

    let outbox = server
      .plane()
      .get_outbox(h.tenant_id, fwd_id)
      .await
      .expect("get outbox")
      .expect("exists");
    assert_eq!(outbox.hop_depth, 1);
    // SRS rewritten sender onto forwarder domain and reversible via `route_recipient`.
    assert!(outbox.envelope_from.starts_with("SRS0="));
    assert!(outbox.envelope_from.ends_with("@example.com"));
    match server
      .route_recipient(&outbox.envelope_from, 1_700_000_000_000)
      .await
      .expect("srs reverse route")
    {
      RouteOutcome::Accept(ctx) => assert_eq!(
        ctx.action,
        RouteAction::Forward {
          target: "orig@sender.example".to_owned()
        }
      ),
      other => panic!("expected SRS forward reversal, got {other:?}"),
    }
    assert!(matches!(
      server
        .route_recipient(
          "SRS0=BADTAG=ZZ=sender.example=orig@example.com",
          1_700_000_000_000
        )
        .await
        .expect("forged srs"),
      RouteOutcome::PermFail { code: 550, .. }
    ));

    // Read canonical forward object key & verify authentic ARC seal!
    let fwd_raw = server
      .plane()
      .read_outbox_raw(h.tenant_id, fwd_id)
      .await
      .expect("read forward raw");
    let arc_status = verify_arc(&fwd_raw, |dom, sel| {
      if dom.eq_ignore_ascii_case("example.com") && sel.eq_ignore_ascii_case(&expected_selector) {
        Ok(dkim_txt.clone())
      } else {
        Err(mail_auth_core::Error::InvalidPublicKey)
      }
    })
    .expect("verify arc");
    assert_eq!(arc_status, ArcChainStatus::Pass);

    // Worker delivery stages real `worker_object_key`, unique message_id, reclaim & `hop_depth`.
    let worker_route = match server
      .route_recipient("hook@example.com", 101)
      .await
      .expect("w")
    {
      RouteOutcome::Accept(c) => c,
      other => panic!("{other:?}"),
    };
    let mut tx_worker = server
      .begin_inbound_tx(InboundTxReq {
        peer: peer_v6(),
        helo: "mx.orig.example",
        sender: "orig@sender.example",
        rcpt_li: vec![("hook@example.com".to_owned(), worker_route.clone())],
        tls_used: true,
      })
      .with_hop_depth(3);
    server.append_chunk(&mut tx_worker, payload).expect("chunk");
    let worker_msg_id = server
      .commit_tx_at(tx_worker, 1_700_000_000_100)
      .await
      .expect("worker commit")
      .parse::<u64>()
      .expect("worker message id");
    let worker_key =
      ObjKey::parse(&worker_object_key(h.tenant_id.get(), worker_msg_id)).expect("worker key");
    let worker_raw = server
      .plane()
      .obj()
      .get(&worker_key)
      .await
      .expect("worker object readable")
      .data;
    assert!(String::from_utf8_lossy(&worker_raw).contains("forward body"));
    assert!(
      ev_log
        .0
        .borrow()
        .iter()
        .any(|(path, kind, occ, hop, payload)| {
          path == "mail/example.com/hook/on_mail"
            && kind == "receive"
            && *occ == worker_msg_id
            && *hop == 4
            && payload.message_id == worker_msg_id
            && payload.raw_blob_ref.obj_key_hash != 0
            && payload.raw_blob_ref.size_byte > 0
        })
    );
    // Staged `RECLAIM_BODY_WORKER` entry allows reclaim to clean up once no Table 99 ref remains.
    let reclaim = server
      .plane()
      .reclaim_unreferenced_objects(h.tenant_id)
      .await
      .expect("reclaim");
    assert!(reclaim.deleted_obj_cnt >= 1);

    // Loop depth `>= MAX_MAIL_HOP_DEPTH` rejected cleanly.
    let mut tx_loop = server
      .begin_inbound_tx(InboundTxReq {
        peer: peer_v6(),
        helo: "mx.orig.example",
        sender: "orig@sender.example",
        rcpt_li: vec![("hook@example.com".to_owned(), worker_route)],
        tls_used: true,
      })
      .with_hop_depth(MAX_MAIL_HOP_DEPTH - 1);
    server.append_chunk(&mut tx_loop, payload).expect("chunk");
    assert!(matches!(
      server.commit_tx(tx_loop).await,
      Err(Error::LoopDepthExceeded)
    ));
  });
}

#[test]
fn ml22_submit_bcc_strip_trace_headers_received_loop_and_discard_route() {
  block_on(async {
    let h = setup_domain_and_user().await;
    h.plane
      .create_route_rule(&RouteRuleReq {
        tenant_id: h.tenant_id,
        domain_id: h.domain_id,
        priority: 1,
        match_kind: 0,
        match_pattern: "bit-bucket",
        action: ACTION_DISCARD,
        action_target: "",
        stop_on_match: true,
      })
      .await
      .expect("discard rule");

    let cfg = MailServerConfig {
      max_received_hops: 3,
      ..MailServerConfig::default()
    };
    let server =
      MailServer::try_with_parts(h.plane, cfg, TestNoopEmitter).expect("valid test mail server");
    let principal = server
      .authenticate("mail.example.com", "alice@example.com", b"alice-pass")
      .await
      .expect("auth")
      .expect("principal");

    // 1. Submit strips Bcc, injects Date, Message-ID and Received while preserving body.
    let mut tx_sub = server.begin_submit_tx(SubmitTxReq {
      peer: peer_v6(),
      helo: "laptop.home",
      sender: "alice@example.com",
      rcpt_li: vec!["dest@other.example".to_owned()],
      principal: principal.clone(),
      tls_used: true,
    });
    server
      .append_chunk(
        &mut tx_sub,
        b"From: Alice <alice@example.com>\r\n\
          To: Dest <dest@other.example>\r\n\
          Bcc: Secret <secret@other.example>,\r\n\
          \thidden@other.example\r\n\
          Subject: clean\r\n\
          \r\nbody stays intact",
      )
      .expect("chunk");
    let out_id = server
      .commit_tx_at(tx_sub, 1_700_000_000_000)
      .await
      .expect("submit")
      .parse::<u64>()
      .expect("id");
    let out_raw = String::from_utf8(
      server
        .plane()
        .read_outbox_raw(h.tenant_id, out_id)
        .await
        .expect("read"),
    )
    .expect("utf8");
    assert!(!out_raw.contains("Bcc:"));
    assert!(!out_raw.contains("secret@other.example"));
    assert!(out_raw.starts_with("Received: from laptop.home by mail.localhost"));
    assert!(out_raw.contains("Date: "));
    assert!(out_raw.contains("Message-ID: <sub-"));
    assert!(out_raw.ends_with("body stays intact"));

    // 2. Excess Received headers (> max_received_hops = 3) rejected as LoopDepthExceeded.
    let mut tx_loop = server.begin_submit_tx(SubmitTxReq {
      peer: peer_v6(),
      helo: "laptop.home",
      sender: "alice@example.com",
      rcpt_li: vec!["dest@other.example".to_owned()],
      principal,
      tls_used: true,
    });
    server
      .append_chunk(
        &mut tx_loop,
        b"Received: by a\r\nReceived: by b\r\nReceived: by c\r\nReceived: by d\r\nFrom: Alice <alice@example.com>\r\nSubject: loop\r\n\r\nhi",
      )
      .expect("chunk");
    assert!(matches!(
      server.commit_tx(tx_loop).await,
      Err(Error::LoopDepthExceeded)
    ));

    // 3. ACTION_DISCARD silently drops inbound message with zero stored messages.
    assert!(
      server
        .plane()
        .get_message(h.tenant_id, h.account_id, 2)
        .await
        .expect("before discard")
        .is_none()
    );
    let discard_route = match server
      .route_recipient("bit-bucket@example.com", 10)
      .await
      .expect("route")
    {
      RouteOutcome::Accept(ctx) => ctx,
      other => panic!("{other:?}"),
    };
    assert_eq!(discard_route.action, RouteAction::Discard);
    let mut tx_disc = server.begin_inbound_tx(InboundTxReq {
      peer: peer_v6(),
      helo: "mx.remote.example",
      sender: "spammer@remote.example",
      rcpt_li: vec![("bit-bucket@example.com".to_owned(), discard_route)],
      tls_used: false,
    });
    server
      .append_chunk(&mut tx_disc, b"From: x@y\r\nSubject: spam\r\n\r\njunk")
      .expect("chunk");
    assert_eq!(server.commit_tx(tx_disc).await.expect("discard ok"), "0");
    assert!(
      server
        .plane()
        .get_message(h.tenant_id, h.account_id, 2)
        .await
        .expect("get")
        .is_none()
    );
  });
}

#[test]
fn ml25_ml26_source_picker_bounce_failover_dsn_and_arf_complaint_suppression() {
  block_on(async {
    let h = setup_domain_and_user().await;
    // Register Host 1 IPv6 prefix & Host 1 IPv4 fallback pool so SourceRouter can retire IPv6 and failover.
    let cfg = anydb_mail_route::MailIpConfig {
      host_name: "c-us-01".to_owned(),
      weight: 100,
      warmup_started_ms: None,
      pool_li: vec!["default".to_owned()],
      ipv4_li: vec![[198, 51, 100, 10]],
      ipv6_prefix_li: vec![anydb_mail_route::Ipv6PrefixCfg {
        prefix: [0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 1],
        prefix_len: 64,
        iface: "eth0".to_owned(),
        ip6_arpa_delegated: true,
        enable_ndppd: false,
      }],
    };
    anydb_mail_route::apply_ip_config(&h.plane, TenantId::ROOT, 1, &cfg, 10)
      .await
      .expect("apply");
    anydb_mail_route::complete_recovery(&h.plane, TenantId::ROOT, 1, true, true, 11)
      .await
      .expect("online");

    let ev_log = EvLog::default();
    let server = MailServer::try_with_parts(h.plane, MailServerConfig::default(), ev_log.clone())
      .expect("valid test mail server");
    let dial_ctx = DialContext {
      target_host: "mx.remote.example",
      target_addr: SocketAddr::from(([0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 0x99], 25)),
      sender_domain: "example.com",
      attempt: 0,
    };
    let ip1 = server
      .picker()
      .pick_source(&dial_ctx)
      .await
      .expect("pick 1")
      .expect("has ip");
    assert!(ip1.is_ipv6());
    let choice1 = server.picker().last_choice().expect("choice 1");

    // Permanent PTR/rDNS rejection retires IPv6 lease and next pick fails over cleanly to IPv4.
    server
      .picker()
      .report_smtp_bounce(&SmtpBounceReportReq {
        tenant_id: h.tenant_id,
        domain_id: h.domain_id,
        choice: &choice1,
        smtp_code: Some(550),
        enhanced_code: Some("5.7.1"),
        diagnostic: "550 5.7.1 reverse DNS PTR check rejected",
        now_ms: 20,
      })
      .await
      .expect("report bounce");
    let lease = server
      .plane()
      .get_v6_lease(h.tenant_id, h.domain_id, 1)
      .await
      .expect("lease")
      .expect("exists");
    assert_eq!(lease.state, V6_RETIRED);
    let ip2 = server
      .picker()
      .pick_source(&dial_ctx)
      .await
      .expect("pick 2")
      .expect("fallback v4");
    assert!(ip2.is_ipv4());

    // Submit message to badbox@remote.example, fail permanently -> DSN delivered to alice & badbox suppressed!
    let principal = server
      .authenticate("mail.example.com", "alice@example.com", b"alice-pass")
      .await
      .expect("auth")
      .expect("principal");
    let mut tx_sub = server.begin_submit_tx(SubmitTxReq {
      peer: peer_v6(),
      helo: "client.example",
      sender: "alice@example.com",
      rcpt_li: vec!["badbox@remote.example".to_owned()],
      principal: principal.clone(),
      tls_used: true,
    });
    server
      .append_chunk(
        &mut tx_sub,
        b"From: Alice <alice@example.com>\r\nSubject: will bounce\r\n\r\nhello",
      )
      .expect("chunk");
    let outbox_id = server
      .commit_tx_at(tx_sub, 1_700_000_000_000)
      .await
      .expect("submit")
      .parse::<u64>()
      .expect("id");
    let mut outbox = server
      .plane()
      .get_outbox(h.tenant_id, outbox_id)
      .await
      .expect("get outbox")
      .expect("exists");
    outbox.state = OUTBOX_FAILED;
    let dsn = server
      .handle_outbox_failure(&OutboxFailNotice {
        tenant_id: h.tenant_id,
        outbox: &outbox,
        smtp_code: Some(550),
        enhanced_code: Some("5.1.1"),
        diagnostic: "550 5.1.1 User unknown",
        orig_headers: Some(b"From: alice@example.com\r\nSubject: will bounce\r\n"),
        now_ms: 1_700_000_001_000,
      })
      .await
      .expect("handle failure");
    assert_eq!(dsn.bounce_class, BounceClass::InvalidRecipient);
    assert_eq!(dsn.suppressed_cnt, 1);
    let dsn_bytes = dsn.dsn_raw.expect("dsn bytes");
    let dsn_text = String::from_utf8(dsn_bytes).expect("utf8");
    assert!(dsn_text.contains("report-type=delivery-status"));
    assert!(dsn_text.contains("Final-Recipient: rfc822; badbox@remote.example"));
    assert!(dsn_text.contains("Status: 5.1.1"));

    // Originating MessageRecord moved to MESSAGE_BOUNCED and DSN stored with Null Reverse-Path `""`.
    let orig_msg = server
      .plane()
      .get_message(h.tenant_id, h.account_id, outbox.message_id)
      .await
      .expect("orig msg")
      .expect("exists");
    assert_eq!(orig_msg.state, MESSAGE_BOUNCED);
    let dsn_msg = server
      .plane()
      .get_message(
        h.tenant_id,
        h.account_id,
        dsn.local_message_id.expect("local dsn msg"),
      )
      .await
      .expect("dsn msg")
      .expect("exists");
    assert_eq!(dsn_msg.envelope_from, "");

    // Suppression record persisted for badbox@remote.example (`SUPPRESS_HARD_BOUNCE`).
    let sup = server
      .plane()
      .get_suppression(h.tenant_id, h.account_id, "BadBox+promo@Remote.example")
      .await
      .expect("get sup")
      .expect("suppressed");
    assert_eq!(sup.reason, SUPPRESS_HARD_BOUNCE);

    // Double-bounce suppression: failing an outbox with empty envelope_from emits NO DSN!
    outbox.envelope_from.clear();
    let double = server
      .handle_outbox_failure(&OutboxFailNotice {
        tenant_id: h.tenant_id,
        outbox: &outbox,
        smtp_code: Some(550),
        enhanced_code: Some("5.1.1"),
        diagnostic: "550 5.1.1 double bounce check",
        orig_headers: None,
        now_ms: 1_700_000_002_000,
      })
      .await
      .expect("no double bounce");
    assert!(double.dsn_raw.is_none());
    assert!(double.local_message_id.is_none());
    assert!(double.dsn_outbox_id.is_none());

    // Authenticated ARF/FBL complaint report delivered to `fbl@example.com`
    // suppresses complainer tenant-wide (`SUPPRESS_COMPLAINT`) & emits `"complaint"`.
    server
      .plane()
      .create_account(&CreateAccountReq {
        tenant_id: h.tenant_id,
        domain_id: h.domain_id,
        local_part: "fbl",
        password: b"fbl-pass",
        principal_id: None,
        storage_quota_byte: 1024 * 1024,
        now_ms: 40,
      })
      .await
      .expect("fbl account");
    let fbl_route = match server
      .route_recipient("fbl@example.com", 50)
      .await
      .expect("r")
    {
      RouteOutcome::Accept(c) => c,
      other => panic!("{other:?}"),
    };
    let ed_key = DkimKey::Ed25519(ed25519_from_seed(&[0x66_u8; 32]));
    let fbl_signer = DkimSigner::new("isp.example", "fbl1", ed_key)
      .with_canon(DkimCanon::Relaxed, DkimCanon::Relaxed);
    let fbl_txt = fbl_signer.dkim_txt_value().expect("fbl dkim txt");
    let arf_unsigned = b"From: fbl@isp.example\r\n\
To: fbl@example.com\r\n\
Subject: FBL complaint\r\n\
MIME-Version: 1.0\r\n\
Content-Type: multipart/report; report-type=feedback-report; boundary=\"arf-b\"\r\n\
\r\n\
--arf-b\r\n\
Content-Type: text/plain\r\n\r\nAbuse report\r\n\
--arf-b\r\n\
Content-Type: message/feedback-report\r\n\r\n\
Feedback-Type: abuse\r\n\
Original-Mail-From: alice@example.com\r\n\
Original-Rcpt-To: complainer@isp.example\r\n\
Reported-Domain: example.com\r\n\
--arf-b--\r\n";
    let arf_dkim_hdr = fbl_signer.sign(arf_unsigned).expect("sign arf");
    let mut arf_raw = format!("{arf_dkim_hdr}\r\n").into_bytes();
    arf_raw.extend_from_slice(arf_unsigned);

    let fbl_verifier = DnsAuthVerifier::new(MockDns {
      txt: vec![
        ("fbl1._domainkey.isp.example".to_owned(), fbl_txt),
        (
          "_dmarc.isp.example".to_owned(),
          "v=DMARC1; p=reject".to_owned(),
        ),
      ],
      temp_err_names: Vec::new(),
    });
    let auth_cfg = MailServerConfig {
      trusted_fbl_domains: vec!["isp.example".to_owned()],
      ..MailServerConfig::default()
    };
    let auth_server = MailServer::try_with_parts(server.plane().clone(), auth_cfg, ev_log.clone())
      .expect("valid test mail server")
      .with_verifier(fbl_verifier);

    let mut tx_arf = auth_server.begin_inbound_tx(InboundTxReq {
      peer: peer_v6(),
      helo: "mx.isp.example",
      sender: "",
      rcpt_li: vec![("fbl@example.com".to_owned(), fbl_route)],
      tls_used: true,
    });
    auth_server
      .append_chunk(&mut tx_arf, &arf_raw)
      .expect("chunk");
    let _ = auth_server
      .commit_tx_at(tx_arf, 1_700_000_003_000)
      .await
      .expect("arf");

    assert!(
      ev_log
        .0
        .borrow()
        .iter()
        .any(|(path, kind, ..)| { path == "mail/example.com/complaint" && kind == "complaint" })
    );
    let fbl_sup = server
      .plane()
      .get_suppression(h.tenant_id, 0, "complainer@isp.example")
      .await
      .expect("get fbl sup")
      .expect("suppressed");
    assert_eq!(fbl_sup.reason, SUPPRESS_COMPLAINT);

    // Subsequent submit to complainer is blocked as suppressed.
    let mut tx_blocked = server.begin_submit_tx(SubmitTxReq {
      peer: peer_v6(),
      helo: "client.example",
      sender: "alice@example.com",
      rcpt_li: vec!["complainer@isp.example".to_owned()],
      principal,
      tls_used: true,
    });
    server
      .append_chunk(
        &mut tx_blocked,
        b"From: Alice <alice@example.com>\r\nSubject: blocked\r\n\r\nhi",
      )
      .expect("chunk");
    assert!(matches!(
      server.commit_tx(tx_blocked).await,
      Err(Error::Suppressed)
    ));
  });
}

#[test]
fn ml12_cross_tenant_mail_from_rejected_and_explicit_alias_extension_checkpoint() {
  use hio_smtp::{EnvelopeVerdict, SmtpDeliverSpi};

  block_on(async {
    let h = setup_domain_and_user().await;
    let tenant_b = TenantId::new(3).expect("tenant b");
    let (dom_b, _) = h
      .plane
      .create_domain(tenant_b, "tenantb.example", 1, 1, 1)
      .await
      .expect("dom b");
    h.plane
      .verify_domain(tenant_b, dom_b.domain_id, 2)
      .await
      .expect("verify b");
    let acct_b = h
      .plane
      .create_account(&CreateAccountReq {
        tenant_id: tenant_b,
        domain_id: dom_b.domain_id,
        local_part: "alice",
        password: b"bob-pass",
        principal_id: Some(20),
        storage_quota_byte: 1024 * 1024,
        now_ms: 5,
      })
      .await
      .expect("acct b");
    let acct_a2 = h
      .plane
      .create_account(&CreateAccountReq {
        tenant_id: h.tenant_id,
        domain_id: h.domain_id,
        local_part: "bob",
        password: b"bob-a-pass",
        principal_id: Some(11),
        storage_quota_byte: 1024 * 1024,
        now_ms: 6,
      })
      .await
      .expect("bob");

    // Grant alice an explicit plus-prefix alias (`sales@example.com`), bob owns `support@example.com`,
    // catch-all points to alice (must NOT grant send ownership!), and tenant_b has `vip@tenantb.example`.
    h.plane
      .create_route_rule(&RouteRuleReq {
        tenant_id: h.tenant_id,
        domain_id: h.domain_id,
        priority: 1,
        match_kind: ROUTE_PLUS_PREFIX,
        match_pattern: "sales",
        action: ACTION_MAILBOX,
        action_target: &h.account_id.to_string(),
        stop_on_match: true,
      })
      .await
      .expect("sales alias");
    h.plane
      .create_route_rule(&RouteRuleReq {
        tenant_id: h.tenant_id,
        domain_id: h.domain_id,
        priority: 2,
        match_kind: ROUTE_EXACT,
        match_pattern: "support",
        action: ACTION_MAILBOX,
        action_target: &acct_a2.account_id.to_string(),
        stop_on_match: true,
      })
      .await
      .expect("bob support alias");
    h.plane
      .create_route_rule(&RouteRuleReq {
        tenant_id: h.tenant_id,
        domain_id: h.domain_id,
        priority: 99,
        match_kind: ROUTE_CATCH_ALL,
        match_pattern: "*",
        action: ACTION_MAILBOX,
        action_target: &h.account_id.to_string(),
        stop_on_match: true,
      })
      .await
      .expect("catch all");
    h.plane
      .create_route_rule(&RouteRuleReq {
        tenant_id: tenant_b,
        domain_id: dom_b.domain_id,
        priority: 1,
        match_kind: ROUTE_EXACT,
        match_pattern: "vip",
        action: ACTION_MAILBOX,
        action_target: &acct_b.account_id.to_string(),
        stop_on_match: true,
      })
      .await
      .expect("tenant b rule");

    let server = MailServer::try_with_parts(h.plane, MailServerConfig::default(), TestNoopEmitter)
      .expect("valid test mail server");
    let alice = server
      .authenticate("mail.example.com", "alice@example.com", b"alice-pass")
      .await
      .expect("auth")
      .expect("alice");

    // 1. Cross-tenant MAIL FROM & alias are rejected with 553 5.7.1 at check_submit_sender and commit.
    for cross in ["alice@tenantb.example", "vip@tenantb.example"] {
      let verdict = server
        .check_submit_sender(peer_v6(), "c.example", &alice, cross)
        .await
        .expect("verdict");
      assert!(matches!(
        verdict,
        EnvelopeVerdict::PermFail { code: 553, .. }
      ));
      let mut tx = server.begin_submit_tx(SubmitTxReq {
        peer: peer_v6(),
        helo: "c.example",
        sender: cross,
        rcpt_li: vec!["dest@remote.example".to_owned()],
        principal: alice.clone(),
        tls_used: true,
      });
      server
        .append_chunk(&mut tx, b"From: alice@example.com\r\n\r\nhi")
        .expect("chunk");
      assert!(matches!(
        server.commit_tx(tx).await,
        Err(Error::PermissionDenied)
      ));
    }

    // 2. Same-tenant alias belonging to bob or catch-all must also be rejected!
    for unauthorized in ["support@example.com", "anyone@example.com"] {
      assert!(matches!(
        server
          .check_submit_sender(peer_v6(), "c.example", &alice, unauthorized)
          .await
          .expect("verdict"),
        EnvelopeVerdict::PermFail { code: 553, .. }
      ));
    }

    // 3. Alice's authorized explicit alias (`sales+vip@example.com`) passes both MAIL FROM and commit!
    assert_eq!(
      server
        .check_submit_sender(peer_v6(), "c.example", &alice, "sales+vip@example.com")
        .await
        .expect("alias verdict"),
      EnvelopeVerdict::Accept
    );
    let mut tx_alias = server.begin_submit_tx(SubmitTxReq {
      peer: peer_v6(),
      helo: "c.example",
      sender: "sales+vip@example.com",
      rcpt_li: vec!["dest@remote.example".to_owned()],
      principal: alice,
      tls_used: true,
    });
    server
      .append_chunk(
        &mut tx_alias,
        b"From: Sales <sales+vip@example.com>\r\nSubject: ok\r\n\r\nalias body",
      )
      .expect("chunk");
    assert!(server.commit_tx(tx_alias).await.is_ok());
  });
}

#[test]
fn ml18_ml19_ml21_duplicate_forwards_daily_quota_and_worker_auth_telemetry() {
  block_on(async {
    let h = setup_domain_and_user().await;
    // Configure lower daily_send_limit (2) to verify end-to-end MailServer quota enforcement (ML19).
    {
      use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};
      let mut acct = h
        .plane
        .get_account(h.tenant_id, h.account_id)
        .await
        .expect("get acct")
        .expect("exists");
      acct.daily_send_limit = 2;
      let mut txn = h
        .plane
        .rel()
        .begin(
          h.tenant_id,
          anydb_spi_type::DatabaseId::new(1),
          anydb_spi_type::SchemaId::new(1),
          anydb_mail_core::AccountRecord::TABLE,
        )
        .await
        .expect("begin");
      anydb_mail_core::AccountRecord::put(&mut txn, &acct)
        .await
        .expect("put");
      txn.commit().await.expect("commit");
    }

    h.plane
      .create_route_rule(&RouteRuleReq {
        tenant_id: h.tenant_id,
        domain_id: h.domain_id,
        priority: 1,
        match_kind: ROUTE_EXACT,
        match_pattern: "fwd",
        action: ACTION_FORWARD,
        action_target: "dest@remote.example",
        stop_on_match: true,
      })
      .await
      .expect("fwd");
    h.plane
      .create_route_rule(&RouteRuleReq {
        tenant_id: h.tenant_id,
        domain_id: h.domain_id,
        priority: 2,
        match_kind: ROUTE_EXACT,
        match_pattern: "hook",
        action: ACTION_WORKER,
        action_target: "on_mail",
        stop_on_match: true,
      })
      .await
      .expect("worker");

    let ed_key = DkimKey::Ed25519(ed25519_from_seed(&[0x44_u8; 32]));
    let signer = DkimSigner::new("remote.example", "w1", ed_key)
      .with_canon(DkimCanon::Relaxed, DkimCanon::Relaxed);
    let ed_txt = signer.dkim_txt_value().expect("ed txt");
    let raw_unsigned = b"From: Sender <sender@remote.example>\r\n\
To: Hook <hook@example.com>\r\n\
Subject: worker auth\r\n\
Message-ID: <wauth@remote.example>\r\n\
\r\nidentical body";
    let dkim_hdr = signer.sign(raw_unsigned).expect("sign");
    let mut signed_raw = format!("{dkim_hdr}\r\n").into_bytes();
    signed_raw.extend_from_slice(raw_unsigned);

    let dns = MockDns {
      txt: vec![
        ("w1._domainkey.remote.example".to_owned(), ed_txt),
        (
          "_dmarc.remote.example".to_owned(),
          "v=DMARC1; p=none".to_owned(),
        ),
      ],
      temp_err_names: Vec::new(),
    };
    let ev_log = EvLog::default();
    let server = MailServer::try_with_parts(h.plane, MailServerConfig::default(), ev_log.clone())
      .expect("valid test mail server")
      .with_verifier(DnsAuthVerifier::new(dns));

    // 1. ML18: two forwards with identical body allocate distinct outbox/object keys & reclaim on completion.
    let fwd_route = match server
      .route_recipient("fwd@example.com", 10)
      .await
      .expect("r")
    {
      RouteOutcome::Accept(c) => c,
      other => panic!("{other:?}"),
    };
    let mut fwd_ids = Vec::new();
    for sender_addr in ["a@orig.example", "b@orig.example"] {
      let mut tx = server.begin_inbound_tx(InboundTxReq {
        peer: peer_v6(),
        helo: "mx.orig.example",
        sender: sender_addr,
        rcpt_li: vec![("fwd@example.com".to_owned(), fwd_route.clone())],
        tls_used: true,
      });
      server.append_chunk(&mut tx, &signed_raw).expect("chunk");
      let oid = server
        .commit_tx_at(tx, 1_700_000_000_000)
        .await
        .expect("fwd commit")
        .parse::<u64>()
        .expect("oid");
      fwd_ids.push(oid);
    }
    assert_ne!(fwd_ids[0], fwd_ids[1]);
    for oid in &fwd_ids {
      let k = ObjKey::parse(&forward_object_key(h.tenant_id.get(), *oid)).expect("key");
      assert!(
        !server
          .plane()
          .obj()
          .get(&k)
          .await
          .expect("fwd obj")
          .data
          .is_empty()
      );
    }
    // Still pending -> reclaim preserves both objects.
    assert_eq!(
      server
        .plane()
        .reclaim_unreferenced_objects(h.tenant_id)
        .await
        .expect("reclaim while pending")
        .deleted_obj_cnt,
      0
    );
    // Transition both outboxes to terminal OUTBOX_DELIVERED -> reclaim deletes both objects.
    for oid in &fwd_ids {
      let row = server
        .plane()
        .get_outbox(h.tenant_id, *oid)
        .await
        .expect("get")
        .expect("row");
      let mut sched = MailOutboxScheduler::new(SchedulerCfg {
        shard_bucket: row.shard_bucket,
        host_id: 1,
        lease_ms: 1_000,
        max_retry: 3,
        base_backoff_ms: 100,
        max_backoff_ms: 500,
      });
      sched.notify_due(1_700_000_000_000);
      let claimed = sched
        .tick_fenced(server.plane(), h.tenant_id, 1_700_000_000_000)
        .await
        .expect("claim fwd");
      let leased = claimed
        .iter()
        .find(|c| c.record.outbox_id == *oid)
        .expect("claimed target outbox");
      let done = server
        .complete_outbox_attempt(
          &mut sched,
          &OutboxAttemptCompleteReq {
            tenant_id: h.tenant_id,
            leased,
            outcome: AttemptOutcome::Delivered,
            smtp_code: Some(250),
            enhanced_code: None,
            diagnostic: "250 ok",
            err_code: 0,
            mx_host: Some("mx.remote.example"),
            src_ip: None,
            orig_headers: None,
            now_ms: 1_700_000_000_100,
          },
        )
        .await
        .expect("complete fwd");
      assert_eq!(done.outbox.state, OUTBOX_DELIVERED);
    }
    let reclaimed = server
      .plane()
      .reclaim_unreferenced_objects(h.tenant_id)
      .await
      .expect("reclaim terminal");
    assert!(reclaimed.deleted_obj_cnt >= 2);
    for oid in &fwd_ids {
      let k = ObjKey::parse(&forward_object_key(h.tenant_id.get(), *oid)).expect("key");
      assert!(server.plane().obj().get(&k).await.is_err());
    }

    // 2. ML21: Worker event payload carries verified AuthReport mask & arc_status.
    let worker_route = match server
      .route_recipient("hook@example.com", 20)
      .await
      .expect("w")
    {
      RouteOutcome::Accept(c) => c,
      other => panic!("{other:?}"),
    };
    let mut tx_w = server.begin_inbound_tx(InboundTxReq {
      peer: peer_v6(),
      helo: "mx.remote.example",
      sender: "sender@remote.example",
      rcpt_li: vec![("hook@example.com".to_owned(), worker_route.clone())],
      tls_used: true,
    });
    server.append_chunk(&mut tx_w, &signed_raw).expect("chunk");
    let w_msg_id = server
      .commit_tx_at(tx_w, 1_700_000_000_200)
      .await
      .expect("worker commit")
      .parse::<u64>()
      .expect("id");
    assert!(
      ev_log
        .0
        .borrow()
        .iter()
        .any(|(path, kind, occ, _, payload)| {
          path == "mail/example.com/hook/on_mail"
            && kind == "receive"
            && *occ == w_msg_id
            && (payload.auth_result_mask & (AUTH_MASK_DKIM_PASS | AUTH_MASK_DMARC_PASS))
              == (AUTH_MASK_DKIM_PASS | AUTH_MASK_DMARC_PASS)
            && (payload.auth_result_mask & AUTH_MASK_ARC_PASS) == 0
            && payload.arc_status == anydb_mail_server::ARC_STATUS_NONE
        })
    );
    // Confirm reclaim decoder also handles AuthReport-extended MailEventPayload cleanly.
    let w_reclaim = server
      .plane()
      .reclaim_unreferenced_objects(h.tenant_id)
      .await
      .expect("reclaim worker");
    assert!(w_reclaim.deleted_obj_cnt >= 1);

    // Inbound message carrying a valid ARC chain sets ARC_STATUS_PASS + AUTH_MASK_ARC_PASS on Worker payload.
    let arc_sealer = mail_auth_core::ArcSealer::new(
      "remote.example",
      "w1",
      DkimKey::Ed25519(ed25519_from_seed(&[0x44_u8; 32])),
    )
    .with_timestamp(1_700_000_000);
    let arc_set = arc_sealer
      .seal(&signed_raw, "mx.remote.example", &[], ArcChainStatus::None)
      .expect("seal arc");
    let arc_raw = arc_set.prepend_to(&signed_raw);
    let mut tx_w_arc = server.begin_inbound_tx(InboundTxReq {
      peer: peer_v6(),
      helo: "mx.remote.example",
      sender: "sender@remote.example",
      rcpt_li: vec![("hook@example.com".to_owned(), worker_route)],
      tls_used: true,
    });
    server.append_chunk(&mut tx_w_arc, &arc_raw).expect("chunk");
    let w_arc_id = server
      .commit_tx_at(tx_w_arc, 1_700_000_000_250)
      .await
      .expect("worker arc commit")
      .parse::<u64>()
      .expect("arc id");
    assert!(
      ev_log
        .0
        .borrow()
        .iter()
        .any(|(path, kind, occ, _, payload)| {
          path == "mail/example.com/hook/on_mail"
            && kind == "receive"
            && *occ == w_arc_id
            && (payload.auth_result_mask & AUTH_MASK_ARC_PASS) == AUTH_MASK_ARC_PASS
            && payload.arc_status == ARC_STATUS_PASS
        })
    );

    // 3. ML19: MailServer submission respects account daily_send_limit = 2 and blocks the 3rd with QuotaExceeded.
    let principal = server
      .authenticate("mail.example.com", "alice@example.com", b"alice-pass")
      .await
      .expect("auth")
      .expect("alice");
    let mut tx_ok = server.begin_submit_tx(SubmitTxReq {
      peer: peer_v6(),
      helo: "client.example",
      sender: "alice@example.com",
      rcpt_li: vec![
        "r1@remote.example".to_owned(),
        "r2@remote.example".to_owned(),
      ],
      principal: principal.clone(),
      tls_used: true,
    });
    server
      .append_chunk(
        &mut tx_ok,
        b"From: Alice <alice@example.com>\r\nSubject: q1\r\n\r\nhello",
      )
      .expect("chunk");
    assert!(server.commit_tx_at(tx_ok, 1_700_000_000_300).await.is_ok());

    let mut tx_over = server.begin_submit_tx(SubmitTxReq {
      peer: peer_v6(),
      helo: "client.example",
      sender: "alice@example.com",
      rcpt_li: vec!["r3@remote.example".to_owned()],
      principal,
      tls_used: true,
    });
    server
      .append_chunk(
        &mut tx_over,
        b"From: Alice <alice@example.com>\r\nSubject: q2\r\n\r\nblocked",
      )
      .expect("chunk");
    assert!(matches!(
      server.commit_tx_at(tx_over, 1_700_000_000_400).await,
      Err(Error::Mail(anydb_mail_core::Error::QuotaExceeded))
    ));
  });
}

#[test]
fn ml25_ml26_dispatch_loop_switch_source_partial_permfail_and_arf_not_spam() {
  block_on(async {
    let h = setup_domain_and_user().await;
    let ip_cfg = anydb_mail_route::MailIpConfig {
      host_name: "c-us-01".to_owned(),
      weight: 100,
      warmup_started_ms: None,
      pool_li: vec!["default".to_owned()],
      ipv4_li: vec![[198, 51, 100, 10]],
      ipv6_prefix_li: vec![anydb_mail_route::Ipv6PrefixCfg {
        prefix: [0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 1],
        prefix_len: 64,
        iface: "eth0".to_owned(),
        ip6_arpa_delegated: true,
        enable_ndppd: false,
      }],
    };
    anydb_mail_route::apply_ip_config(&h.plane, TenantId::ROOT, 1, &ip_cfg, 10)
      .await
      .expect("apply");
    anydb_mail_route::complete_recovery(&h.plane, TenantId::ROOT, 1, true, true, 11)
      .await
      .expect("online");

    let ev_log = EvLog::default();
    let server = MailServer::try_with_parts(h.plane, MailServerConfig::default(), ev_log.clone())
      .expect("valid test mail server");
    let principal = server
      .authenticate("mail.example.com", "alice@example.com", b"alice-pass")
      .await
      .expect("auth")
      .expect("alice");

    // 1. Submit email, claim via tick_outbox_and_bounce, fail via IPv6 550 5.7.25 rDNS ->
    // `complete_outbox_send_results` retires IPv6, re-queues OUTBOX_PENDING, and next pick fails over to IPv4.
    let mut tx = server.begin_submit_tx(SubmitTxReq {
      peer: peer_v6(),
      helo: "c.example",
      sender: "alice@example.com",
      rcpt_li: vec![
        "good@remote.example".to_owned(),
        "gone@remote.example".to_owned(),
      ],
      principal: principal.clone(),
      tls_used: true,
    });
    server
      .append_chunk(
        &mut tx,
        b"From: Alice <alice@example.com>\r\nSubject: loop\r\n\r\nbody",
      )
      .expect("chunk");
    let outbox_id = server
      .commit_tx_at(tx, 5_000)
      .await
      .expect("submit")
      .parse::<u64>()
      .expect("id");
    let ob = server
      .plane()
      .get_outbox(h.tenant_id, outbox_id)
      .await
      .expect("get")
      .expect("row");

    let dial_ctx = DialContext {
      target_host: "mx.remote.example",
      target_addr: SocketAddr::from(([0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 0x99], 25)),
      sender_domain: "example.com",
      attempt: 0,
    };
    let v6_ip = server
      .picker()
      .pick_source(&dial_ctx)
      .await
      .expect("pick v6")
      .expect("ip");
    assert!(v6_ip.is_ipv6());

    let mut sched = MailOutboxScheduler::new(SchedulerCfg {
      shard_bucket: ob.shard_bucket,
      host_id: 1,
      lease_ms: 500,
      max_retry: 3,
      base_backoff_ms: 50,
      max_backoff_ms: 500,
    });
    sched.notify_due(5_000);
    let tick1 = server
      .tick_outbox_and_bounce(&mut sched, h.tenant_id, 5_000)
      .await
      .expect("tick1");
    assert_eq!(tick1.claimed.len(), 1);
    assert!(tick1.dead_letter_dsn_li.is_empty());

    let step1 = server
      .complete_outbox_send_results(
        &mut sched,
        &OutboxSendResultsReq {
          tenant_id: h.tenant_id,
          leased: &tick1.claimed[0],
          results: &[
            hio_smtp::RcptSendResult {
              rcpt: "good@remote.example".to_owned(),
              outcome: hio_smtp::SendOutcome::PermFail {
                mx_host: "mx.remote.example".to_owned(),
                src_ip: Some(v6_ip),
                code: 550,
                msg: "5.7.25 reverse DNS PTR check rejected".to_owned(),
              },
            },
            hio_smtp::RcptSendResult {
              rcpt: "gone@remote.example".to_owned(),
              outcome: hio_smtp::SendOutcome::PermFail {
                mx_host: "mx.remote.example".to_owned(),
                src_ip: Some(v6_ip),
                code: 550,
                msg: "5.7.25 reverse DNS PTR check rejected".to_owned(),
              },
            },
          ],
          orig_headers: None,
          now_ms: 5_010,
        },
      )
      .await
      .expect("switch source step1");
    assert_eq!(step1.source_action, Some(SourceOutcomeAction::Retired));
    assert_eq!(step1.outbox.state, OUTBOX_PENDING);
    assert!(step1.dsn.is_none());
    assert!(
      server
        .picker()
        .pick_source(&dial_ctx)
        .await
        .expect("v4 failover")
        .expect("ip")
        .is_ipv4()
    );

    // 2. Partial PermFail (one recipient 250, one recipient 550 5.1.1) emits DSN & suppresses gone@remote.example.
    let retry_at = step1.outbox.next_attempt_ms;
    sched.notify_due(retry_at);
    let tick2 = server
      .tick_outbox_and_bounce(&mut sched, h.tenant_id, retry_at)
      .await
      .expect("tick2");
    assert_eq!(tick2.claimed.len(), 1);
    let step2 = server
      .complete_outbox_send_results(
        &mut sched,
        &OutboxSendResultsReq {
          tenant_id: h.tenant_id,
          leased: &tick2.claimed[0],
          results: &[
            hio_smtp::RcptSendResult {
              rcpt: "good@remote.example".to_owned(),
              outcome: hio_smtp::SendOutcome::Delivered {
                mx_host: "mx.remote.example".to_owned(),
                src_ip: Some(IpAddr::V4(Ipv4Addr::new(198, 51, 100, 10))),
                code: 250,
                msg: "ok".to_owned(),
              },
            },
            hio_smtp::RcptSendResult {
              rcpt: "gone@remote.example".to_owned(),
              outcome: hio_smtp::SendOutcome::PermFail {
                mx_host: "mx.remote.example".to_owned(),
                src_ip: Some(IpAddr::V4(Ipv4Addr::new(198, 51, 100, 10))),
                code: 550,
                msg: "5.1.1 User unknown".to_owned(),
              },
            },
          ],
          orig_headers: None,
          now_ms: retry_at + 10,
        },
      )
      .await
      .expect("partial permfail");
    assert_eq!(step2.outbox.state, OUTBOX_DELIVERED);
    assert_eq!(step2.dsn.as_ref().expect("partial dsn").suppressed_cnt, 1);
    assert!(
      server
        .plane()
        .is_recipient_suppressed(h.tenant_id, h.account_id, "gone@remote.example")
        .await
        .expect("gone suppressed")
    );
    assert!(
      !server
        .plane()
        .is_recipient_suppressed(h.tenant_id, h.account_id, "good@remote.example")
        .await
        .expect("good not suppressed")
    );

    // 3. ML26: ARF `Feedback-Type: not-spam` does NOT suppress recipient, while forwarding to suppressed fails.
    server
      .plane()
      .create_account(&CreateAccountReq {
        tenant_id: h.tenant_id,
        domain_id: h.domain_id,
        local_part: "fbl",
        password: b"fbl-pass",
        principal_id: None,
        storage_quota_byte: 1024 * 1024,
        now_ms: 40,
      })
      .await
      .expect("fbl");
    let fbl_route = match server
      .route_recipient("fbl@example.com", 50)
      .await
      .expect("r")
    {
      RouteOutcome::Accept(c) => c,
      other => panic!("{other:?}"),
    };
    let ed_key = DkimKey::Ed25519(ed25519_from_seed(&[0x68_u8; 32]));
    let fbl_signer = DkimSigner::new("isp.example", "fbl1", ed_key)
      .with_canon(DkimCanon::Relaxed, DkimCanon::Relaxed);
    let fbl_txt = fbl_signer.dkim_txt_value().expect("fbl txt");
    let not_spam_unsigned = b"From: fbl@isp.example\r\nTo: fbl@example.com\r\nSubject: not-spam\r\n\
MIME-Version: 1.0\r\nContent-Type: multipart/report; report-type=feedback-report; boundary=\"ns-b\"\r\n\r\n\
--ns-b\r\nContent-Type: text/plain\r\n\r\nReleased\r\n\
--ns-b\r\nContent-Type: message/feedback-report\r\n\r\n\
Feedback-Type: not-spam\r\nOriginal-Rcpt-To: loyal@isp.example\r\nReported-Domain: example.com\r\n--ns-b--\r\n";
    let dkim_hdr = fbl_signer.sign(not_spam_unsigned).expect("sign");
    let mut not_spam_raw = format!("{dkim_hdr}\r\n").into_bytes();
    not_spam_raw.extend_from_slice(not_spam_unsigned);
    let fbl_srv =
      MailServer::try_with_parts(server.plane().clone(), MailServerConfig::default(), ev_log)
        .expect("valid test mail server")
        .with_verifier(DnsAuthVerifier::new(MockDns {
          txt: vec![
            ("fbl1._domainkey.isp.example".to_owned(), fbl_txt),
            (
              "_dmarc.isp.example".to_owned(),
              "v=DMARC1; p=reject".to_owned(),
            ),
          ],
          temp_err_names: Vec::new(),
        }));
    let mut tx_ns = fbl_srv.begin_inbound_tx(InboundTxReq {
      peer: peer_v6(),
      helo: "mx.isp.example",
      sender: "",
      rcpt_li: vec![("fbl@example.com".to_owned(), fbl_route)],
      tls_used: true,
    });
    fbl_srv.append_chunk(&mut tx_ns, &not_spam_raw).expect("c");
    assert!(fbl_srv.commit_tx_at(tx_ns, 6_000).await.is_ok());
    assert!(
      !fbl_srv
        .plane()
        .is_recipient_suppressed(h.tenant_id, 0, "loyal@isp.example")
        .await
        .expect("check not-spam")
    );

    // 4. Exhausted outbox dead-lettered by tick_outbox_and_bounce auto-marks MESSAGE_BOUNCED & sends DSN.
    let mut tx_dead = fbl_srv.begin_submit_tx(SubmitTxReq {
      peer: peer_v6(),
      helo: "c.example",
      sender: "alice@example.com",
      rcpt_li: vec!["deadbox@other.example".to_owned()],
      principal,
      tls_used: true,
    });
    fbl_srv
      .append_chunk(
        &mut tx_dead,
        b"From: Alice <alice@example.com>\r\nSubject: expire\r\n\r\nbody",
      )
      .expect("chunk");
    let dead_ob_id = fbl_srv
      .commit_tx_at(tx_dead, 10_000)
      .await
      .expect("commit dead")
      .parse::<u64>()
      .expect("id");
    let dead_ob = fbl_srv
      .plane()
      .get_outbox(h.tenant_id, dead_ob_id)
      .await
      .expect("get")
      .expect("exists");
    let mut dead_sched = MailOutboxScheduler::new(SchedulerCfg {
      shard_bucket: dead_ob.shard_bucket,
      host_id: 2,
      lease_ms: 100,
      max_retry: 1,
      base_backoff_ms: 50,
      max_backoff_ms: 50,
    });
    dead_sched.notify_due(10_000);
    let claimed_dead = fbl_srv
      .tick_outbox_and_bounce(&mut dead_sched, h.tenant_id, 10_000)
      .await
      .expect("claim 1");
    assert_eq!(claimed_dead.claimed.len(), 1);
    dead_sched.notify_due(10_150);
    let dead_tick = fbl_srv
      .tick_outbox_and_bounce(&mut dead_sched, h.tenant_id, 10_150)
      .await
      .expect("dead letter tick");
    assert_eq!(dead_tick.dead_letter_dsn_li.len(), 1);
    let dsn_text = String::from_utf8(
      dead_tick.dead_letter_dsn_li[0]
        .dsn_raw
        .clone()
        .expect("dsn raw"),
    )
    .expect("utf8");
    assert!(dsn_text.contains("report-type=delivery-status"));
    let dead_msg = fbl_srv
      .plane()
      .get_message(h.tenant_id, h.account_id, dead_ob.message_id)
      .await
      .expect("msg")
      .expect("exists");
    assert_eq!(dead_msg.state, MESSAGE_BOUNCED);

    // 5. Forwarding (`dispatch_forward`) rejects a tenant-suppressed target (`Error::Suppressed`).
    fbl_srv
      .plane()
      .suppress_recipient(&anydb_mail_core::SuppressRecipientReq {
        tenant_id: h.tenant_id,
        account_id: 0,
        rcpt: "blocked-fwd@remote.example",
        reason: SUPPRESS_COMPLAINT,
        detail: "arf",
        now_ms: 11_000,
      })
      .await
      .expect("suppress fwd target");
    fbl_srv
      .plane()
      .create_route_rule(&RouteRuleReq {
        tenant_id: h.tenant_id,
        domain_id: h.domain_id,
        priority: 3,
        match_kind: ROUTE_EXACT,
        match_pattern: "fwdb",
        action: ACTION_FORWARD,
        action_target: "blocked-fwd@remote.example",
        stop_on_match: true,
      })
      .await
      .expect("fwd rule");
    let fwdb_route = match fbl_srv
      .route_recipient("fwdb@example.com", 11_005)
      .await
      .expect("route")
    {
      RouteOutcome::Accept(c) => c,
      other => panic!("{other:?}"),
    };
    let mut tx_fwdb = fbl_srv.begin_inbound_tx(InboundTxReq {
      peer: peer_v6(),
      helo: "mx.orig.example",
      sender: "orig@sender.example",
      rcpt_li: vec![("fwdb@example.com".to_owned(), fwdb_route)],
      tls_used: true,
    });
    fbl_srv
      .append_chunk(&mut tx_fwdb, b"From: o@s.example\r\nSubject: fwd\r\n\r\nhi")
      .expect("chunk");
    assert!(matches!(
      fbl_srv.commit_tx_at(tx_fwdb, 11_010).await,
      Err(Error::Suppressed)
    ));
  });
}

#[test]
fn ml20_dual_active_rsa_and_ed25519_dkim_material_exports_both_and_verifies_all() {
  use anydb_mail_core::{
    DKIM_ACTIVE, DKIM_ALG_ED25519, DkimKeyRecord, dkim_aad, generate_ed25519_secret,
  };
  use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};
  use anydb_spi_type::{DatabaseId, SchemaId};
  use mail_auth_core::{DkimAlg, DkimVerifyOpts, verify_dkim_all};

  block_on(async {
    let h = setup_domain_and_user().await;
    // Slot 0 promoted as active RSA-2048 (`s1`).
    let warmup = h
      .plane
      .dkim_begin_rotation(h.tenant_id, h.domain_id, 10)
      .await
      .expect("dkim warmup");
    h.plane
      .dkim_promote(h.tenant_id, h.domain_id, warmup.slot, 11)
      .await
      .expect("dkim promote");

    let server = MailServer::try_with_parts(
      h.plane.clone(),
      MailServerConfig::default(),
      TestNoopEmitter,
    )
    .expect("valid test mail server");
    let single_keys = server
      .outbound_dkim_key("example.com")
      .await
      .expect("single active key");
    assert_eq!(single_keys.len(), 1);
    assert_eq!(single_keys[0].selector, "s1");
    assert!(matches!(single_keys[0].key, DkimKey::Rsa(_)));

    // Insert slot 1 as an active Ed25519 key (`s2`) alongside RSA-2048 (`s1`).
    let aad = dkim_aad(h.tenant_id.get(), h.domain_id, 1, 1, 1);
    let (_pub_bytes, enc_secret) =
      generate_ed25519_secret(h.plane.dkim_keyring(), 1, &aad).expect("generate ed25519 secret");
    let ed_row = DkimKeyRecord {
      domain_id: h.domain_id,
      slot: 1,
      tenant_id: h.tenant_id.get(),
      alg: DKIM_ALG_ED25519,
      generation: 1,
      state: DKIM_ACTIVE,
      enc_key_ver: 1,
      enc_secret,
      promoted_ms: 20,
      retire_until_ms: 0,
    };
    let mut txn = h
      .plane
      .rel()
      .begin(
        h.tenant_id,
        DatabaseId::new(1),
        SchemaId::new(1),
        DkimKeyRecord::TABLE,
      )
      .await
      .expect("begin dkim txn");
    DkimKeyRecord::put(&mut txn, &ed_row)
      .await
      .expect("put slot 1");
    txn.commit().await.expect("commit slot 1");

    let dual_keys = server
      .outbound_dkim_key("example.com")
      .await
      .expect("dual active keys");
    assert_eq!(dual_keys.len(), 2);

    let raw =
      b"From: alice@example.com\r\nTo: bob@remote.example\r\nSubject: ml20\r\n\r\ndual body\r\n";
    let mut header_buf = Vec::new();
    let mut txt_map: Vec<(String, String)> = Vec::new();
    for mat in &dual_keys {
      let signer = DkimSigner::new(&mat.domain, &mat.selector, mat.key.clone())
        .with_canon(DkimCanon::Relaxed, DkimCanon::Relaxed);
      let hdr = signer.sign(raw).expect("sign");
      header_buf.extend_from_slice(hdr.as_bytes());
      header_buf.extend_from_slice(b"\r\n");
      txt_map.push((mat.selector.clone(), mat.key.dkim_txt_value().expect("txt")));
    }
    let mut signed = header_buf;
    signed.extend_from_slice(raw);

    let checks = verify_dkim_all(&signed, &DkimVerifyOpts::default(), |dom, sel| {
      if dom.eq_ignore_ascii_case("example.com")
        && let Some((_, txt)) = txt_map.iter().find(|(s, _)| s.eq_ignore_ascii_case(sel))
      {
        return Ok(txt.clone());
      }
      Err(mail_auth_core::Error::InvalidPublicKey)
    });
    assert_eq!(checks.len(), 2);
    let mut saw_rsa = false;
    let mut saw_ed = false;
    for chk in checks {
      chk.result.expect("signature verifies");
      let sig = chk.sig.expect("parsed sig");
      match (sig.selector, sig.alg) {
        ("s1", DkimAlg::Rsa2048Sha256) => saw_rsa = true,
        ("s2", DkimAlg::Ed25519Sha256) => saw_ed = true,
        other => panic!("unexpected signature: {other:?}"),
      }
    }
    assert!(saw_rsa && saw_ed);
  });
}

#[test]
fn rv58_02_empty_results_fail_partial_bounce_preserves_state_and_dsn_ignores_quota() {
  use anydb_mail_core::{MESSAGE_QUEUED, MailDomainRecord};
  use anydb_spi_obj::ObjKey;
  use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};

  block_on(async {
    let h = setup_domain_and_user().await;
    // Cap domain daily_send_quota to 1 so normal submission fills the quota to 100%.
    {
      let mut txn = h
        .plane
        .rel()
        .begin(
          h.tenant_id,
          anydb_spi_type::DatabaseId::new(1),
          anydb_spi_type::SchemaId::new(1),
          MailDomainRecord::TABLE,
        )
        .await
        .expect("begin dom");
      let dom_probe = MailDomainRecord {
        tenant_id: h.tenant_id.get(),
        domain_id: h.domain_id,
        ..Default::default()
      };
      let mut dom = MailDomainRecord::get(&txn, &dom_probe.key())
        .await
        .expect("get dom")
        .expect("exists");
      dom.daily_send_quota = 1;
      MailDomainRecord::put(&mut txn, &dom)
        .await
        .expect("put dom");
      txn.commit().await.expect("commit dom");
    }

    let server = MailServer::try_with_parts(h.plane, MailServerConfig::default(), TestNoopEmitter)
      .expect("valid test mail server");
    let alice = server
      .authenticate("mail.example.com", "alice@example.com", b"alice-pass")
      .await
      .expect("auth")
      .expect("alice");

    // 1. Submit 1 message to two recipients -> wait: quota=1 limits domain daily quota to 1 send;
    // reset quota=2, submit 2-recipient message, then drop quota=1 so domain quota is exhausted.
    let mut tx = server.begin_submit_tx(SubmitTxReq {
      peer: peer_v6(),
      helo: "c.example",
      sender: "alice@example.com",
      rcpt_li: vec![
        "ok@remote.example".to_owned(),
        "bad@remote.example".to_owned(),
      ],
      principal: alice,
      tls_used: true,
    });
    server
      .append_chunk(
        &mut tx,
        b"From: Alice <alice@example.com>\r\nSubject: rv58-02\r\n\r\nhi",
      )
      .expect("chunk");
    {
      let mut txn = server
        .plane()
        .rel()
        .begin(
          h.tenant_id,
          anydb_spi_type::DatabaseId::new(1),
          anydb_spi_type::SchemaId::new(1),
          MailDomainRecord::TABLE,
        )
        .await
        .expect("begin dom2");
      let dom_probe = MailDomainRecord {
        tenant_id: h.tenant_id.get(),
        domain_id: h.domain_id,
        ..Default::default()
      };
      let mut dom = MailDomainRecord::get(&txn, &dom_probe.key())
        .await
        .expect("get dom2")
        .expect("exists");
      dom.daily_send_quota = 2;
      MailDomainRecord::put(&mut txn, &dom)
        .await
        .expect("put dom2");
      txn.commit().await.expect("commit dom2");
    }
    let outbox_id = server
      .commit_tx_at(tx, 10_000)
      .await
      .expect("submit")
      .parse::<u64>()
      .expect("id");
    let ob = server
      .plane()
      .get_outbox(h.tenant_id, outbox_id)
      .await
      .expect("ob")
      .expect("exists");
    let msg_before = server
      .plane()
      .get_message(h.tenant_id, h.account_id, ob.message_id)
      .await
      .expect("msg")
      .expect("exists");
    assert_eq!(msg_before.state, MESSAGE_QUEUED);

    let mut sched = MailOutboxScheduler::new(SchedulerCfg {
      shard_bucket: ob.shard_bucket,
      host_id: 1,
      lease_ms: 500,
      max_retry: 2,
      base_backoff_ms: 10,
      max_backoff_ms: 50,
    });
    sched.notify_due(10_000);
    let tick1 = server
      .tick_outbox_and_bounce(&mut sched, h.tenant_id, 10_000)
      .await
      .expect("claim");
    assert_eq!(tick1.claimed.len(), 1);

    // A) Empty results slice MUST fail and leave outbox leased (not fake 250 Delivered).
    assert!(matches!(
      server
        .complete_outbox_send_results(
          &mut sched,
          &OutboxSendResultsReq {
            tenant_id: h.tenant_id,
            leased: &tick1.claimed[0],
            results: &[],
            orig_headers: None,
            now_ms: 10_005,
          },
        )
        .await,
      Err(Error::Config(_))
    ));
    let ob_after_empty = server
      .plane()
      .get_outbox(h.tenant_id, outbox_id)
      .await
      .expect("ob")
      .expect("exists");
    assert_ne!(ob_after_empty.state, OUTBOX_DELIVERED);

    // B) Partial failure (one TempFail + one 550 PermFail) MUST NOT mark originating MessageRecord as MESSAGE_BOUNCED.
    let partial = server
      .complete_outbox_send_results(
        &mut sched,
        &OutboxSendResultsReq {
          tenant_id: h.tenant_id,
          leased: &tick1.claimed[0],
          results: &[
            hio_smtp::RcptSendResult {
              rcpt: "ok@remote.example".to_owned(),
              outcome: hio_smtp::SendOutcome::TempFail {
                mx_host: "mx.remote.example".to_owned(),
                src_ip: None,
                code: 451,
                msg: "try later".to_owned(),
                stage: hio_smtp::FailStage::RcptTo,
              },
            },
            hio_smtp::RcptSendResult {
              rcpt: "bad@remote.example".to_owned(),
              outcome: hio_smtp::SendOutcome::PermFail {
                mx_host: "mx.remote.example".to_owned(),
                src_ip: None,
                code: 550,
                msg: "5.1.1 User unknown".to_owned(),
              },
            },
          ],
          orig_headers: None,
          now_ms: 10_010,
        },
      )
      .await
      .expect("partial");
    assert_eq!(partial.outbox.state, OUTBOX_PENDING);
    assert!(partial.dsn.is_some());
    let msg_after_partial = server
      .plane()
      .get_message(h.tenant_id, h.account_id, ob.message_id)
      .await
      .expect("msg")
      .expect("exists");
    assert_eq!(msg_after_partial.state, MESSAGE_QUEUED);

    // C) Exhausted domain quota does NOT block Null Reverse-Path DSN outbox creation on full failure,
    //    AND full failure updates MessageRecord.mod_seq + folder.highest_mod_seq + mail_sync_state atomically!
    let pre_sync = server
      .plane()
      .get_sync_state(h.tenant_id, h.account_id)
      .await
      .expect("sync")
      .expect("exists");
    let fwd_raw = b"From: rem@remote.example\r\nSubject: x\r\n\r\nhi";
    let fwd_ob = server
      .plane()
      .create_outbox(&anydb_mail_core::OutboxReq {
        tenant_id: h.tenant_id,
        domain_id: h.domain_id,
        account_id: None,
        message_id: 0,
        envelope_from: "rem@remote.example",
        rcpt_domain: "dest.example",
        rcpt_to_li: &["dest@dest.example".to_owned()],
        raw_blob_ref: anydb_mail_core::blob_ref(
          1,
          "k",
          fwd_raw,
          anydb_mail_core::Placement::Inline,
        ),
        trace_id: 77,
        hop_depth: 1,
        now_ms: 10_020,
      })
      .await;
    // Domain quota=2 is already consumed by the 2-recipient submit above; another normal outbox is rejected!
    assert!(matches!(fwd_ob, Err(anydb_mail_core::Error::QuotaExceeded)));

    // Yet terminal full bounce of `ob` emits a remote Null Reverse-Path DSN & bumps mod_seq cleanly.
    let mut remote_ob = ob.clone();
    remote_ob.envelope_from = "ext-sender@external.example".to_owned();
    remote_ob.state = OUTBOX_FAILED;
    let full_dsn = server
      .handle_outbox_failure(&OutboxFailNotice {
        tenant_id: h.tenant_id,
        outbox: &remote_ob,
        smtp_code: Some(550),
        enhanced_code: Some("5.1.1"),
        diagnostic: "5.1.1 User unknown",
        orig_headers: Some(b"Subject: rv58-02\r\n"),
        now_ms: 10_030,
      })
      .await
      .expect("dsn bypasses exhausted quota");
    assert!(full_dsn.dsn_outbox_id.is_some());

    let msg_bounced = server
      .plane()
      .get_message(h.tenant_id, h.account_id, ob.message_id)
      .await
      .expect("msg")
      .expect("exists");
    assert_eq!(msg_bounced.state, MESSAGE_BOUNCED);
    assert!(msg_bounced.mod_seq > pre_sync.last_mod_seq);
    let post_sync = server
      .plane()
      .get_sync_state(h.tenant_id, h.account_id)
      .await
      .expect("sync")
      .expect("exists");
    assert!(post_sync.email_state_mod_seq >= msg_bounced.mod_seq);
    let sent_folder = server
      .plane()
      .get_folder(h.tenant_id, h.account_id, anydb_mail_core::FOLDER_SENT)
      .await
      .expect("sent")
      .expect("exists");
    assert!(sent_folder.highest_mod_seq >= msg_bounced.mod_seq);

    // D) Corrupted raw object hash on complete_outbox_attempt surfaces Error instead of swallowing!
    let raw_key = ObjKey::parse(&anydb_mail_core::raw_object_key(
      h.tenant_id.get(),
      h.account_id,
      ob.message_id,
    ))
    .expect("key");
    server
      .plane()
      .obj()
      .put(
        &raw_key,
        b"tampered-bytes",
        anydb_spi_obj::PutCond::overwrite(),
      )
      .await
      .expect("tamper");
    let retry_at = partial.outbox.next_attempt_ms;
    sched.notify_due(retry_at);
    let tick2 = server
      .tick_outbox_and_bounce(&mut sched, h.tenant_id, retry_at)
      .await
      .expect("claim 2");
    assert_eq!(tick2.claimed.len(), 1);
    assert!(matches!(
      server
        .complete_outbox_attempt(
          &mut sched,
          &OutboxAttemptCompleteReq {
            tenant_id: h.tenant_id,
            leased: &tick2.claimed[0],
            outcome: AttemptOutcome::Permanent,
            smtp_code: Some(550),
            enhanced_code: Some("5.1.1"),
            diagnostic: "permanent fail",
            err_code: 550,
            mx_host: Some("mx.remote.example"),
            src_ip: None,
            orig_headers: None,
            now_ms: retry_at + 5,
          },
        )
        .await,
      Err(Error::Mail(anydb_mail_core::Error::InvalidRow(_)))
    ));
  });
}
