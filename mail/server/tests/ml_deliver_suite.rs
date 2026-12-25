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
  ACTION_DISCARD, ACTION_FORWARD, ACTION_WORKER, CreateAccountReq, DkimKeyring, MESSAGE_BOUNCED,
  MAX_MAIL_HOP_DEPTH, MailPlane, OUTBOX_FAILED, RouteRuleReq, SUPPRESS_COMPLAINT,
  SUPPRESS_HARD_BOUNCE, V6_RETIRED, worker_object_key,
};
use anydb_mail_route::BounceClass;
use anydb_mail_server::{
  AUTH_MASK_DKIM_PASS, AUTH_MASK_DMARC_PASS, AuthDnsErr, AuthDnsSpi, DnsAuthVerifier, Error,
  FLAG_DMARC_QUARANTINE, FOLDER_JUNK_QUARANTINE, INLINE_SPOOL_CAP_BYTE, InboundTxReq,
  MailEventPayload, MailServer, MailServerConfig, OutboxFailNotice, RouteAction, RouteOutcome,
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
    if self.temp_err_names.iter().any(|n| n.eq_ignore_ascii_case(&q)) {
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
    let server = MailServer::new(h.plane, MailServerConfig::default());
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
    let server = MailServer::new(h.plane, cfg);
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
    let big_server = MailServer::new(
      MailPlane::new(
        server.plane().store().clone(),
        server.plane().obj().clone(),
      )
      .expect("reopen"),
      cfg_big,
    );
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
    big_server.append_chunk(&mut tx_big, hdr).expect("hdr");
    let big_chunk = vec![b'X'; INLINE_SPOOL_CAP_BYTE + 32 * 1024];
    for piece in big_chunk.chunks(16 * 1024) {
      big_server.append_chunk(&mut tx_big, piece).expect("piece");
    }
    assert!(tx_big.is_spilled());
    assert_eq!(big_server.mem_budget().used_byte(), 0);
    let msg_id = big_server
      .commit_tx_at(tx_big, 100)
      .await
      .expect("spilled inbound commit")
      .parse::<u64>()
      .expect("id");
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
    let reject_srv =
      MailServer::new(h.plane.clone(), cfg.clone()).with_verifier(DnsAuthVerifier::new(reject_dns));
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
    let quar_srv =
      MailServer::new(h.plane.clone(), cfg.clone()).with_verifier(DnsAuthVerifier::new(quar_dns));
    let mut tx_quar = quar_srv.begin_inbound_tx(InboundTxReq {
      peer: peer_v6(),
      helo: "mx.remote.example",
      sender: "sender@remote.example",
      rcpt_li: vec![("alice@example.com".to_owned(), route.clone())],
      tls_used: true,
    });
    quar_srv.append_chunk(&mut tx_quar, &tampered).expect("chunk");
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
    assert_eq!(q_row.flag_mask & FLAG_DMARC_QUARANTINE, FLAG_DMARC_QUARANTINE);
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
    let temp_srv = MailServer::new(h.plane, strict_cfg).with_verifier(DnsAuthVerifier::new(MockDns {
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
    let mat = anydb_mail_server::dkim_material_for(&h.plane, "example.com")
      .await
      .expect("mat")
      .expect("active dkim");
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
    let server = MailServer::new(h.plane, MailServerConfig::default()).with_emitter(ev_log.clone());

    let fwd_route = match server.route_recipient("fwd@example.com", 100).await.expect("r") {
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
        .route_recipient("SRS0=BADTAG=ZZ=sender.example=orig@example.com", 1_700_000_000_000)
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
    let worker_route = match server.route_recipient("hook@example.com", 101).await.expect("w") {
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
    assert!(ev_log.0.borrow().iter().any(|(path, kind, occ, hop, payload)| {
      path == "mail/example.com/hook/on_mail"
        && kind == "receive"
        && *occ == worker_msg_id
        && *hop == 4
        && payload.message_id == worker_msg_id
        && payload.raw_blob_ref.obj_key_hash != 0
        && payload.raw_blob_ref.size_byte > 0
    }));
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
    let server = MailServer::new(h.plane, cfg);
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
    let server = MailServer::new(h.plane, MailServerConfig::default()).with_emitter(ev_log.clone());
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

    // ARF/FBL complaint report suppresses complainer tenant-wide (`SUPPRESS_COMPLAINT`) & emits `"complaint"`.
    let route = match server.route_recipient("alice@example.com", 50).await.expect("r") {
      RouteOutcome::Accept(c) => c,
      other => panic!("{other:?}"),
    };
    let arf_raw = b"From: fbl@isp.example\r\n\
To: alice@example.com\r\n\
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
    let mut tx_arf = server.begin_inbound_tx(InboundTxReq {
      peer: peer_v6(),
      helo: "mx.isp.example",
      sender: "",
      rcpt_li: vec![("alice@example.com".to_owned(), route)],
      tls_used: true,
    });
    server.append_chunk(&mut tx_arf, arf_raw).expect("chunk");
    let _ = server.commit_tx_at(tx_arf, 1_700_000_003_000).await.expect("arf");

    assert!(ev_log.0.borrow().iter().any(|(path, kind, _, _, _)| {
      path == "mail/example.com/complaint" && kind == "complaint"
    }));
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
