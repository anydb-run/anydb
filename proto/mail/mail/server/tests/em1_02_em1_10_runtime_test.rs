//! Runtime integration tests for `EM1_02` forwarding quota enforcement
//! and `EM1_10` 5xx/ARF forwarding destination circuit breaking.

use core::{
  future::Future,
  hint::spin_loop,
  net::SocketAddr,
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_mail_core::{
  ACTION_FORWARD, CreateAccountReq, DkimKeyring, Error as MailCoreErr, FWD_DEST_VERIFIED,
  MS_PER_UTC_DAY, MailPlane, OUTBOX_FAILED, OutboxRecord, QUOTA_MEMBER_DOMAIN, ROUTE_EXACT,
  RouteRuleReq, UpsertQuotaGroupReq,
};
use anydb_mail_server::{
  AUTH_MASK_SPF_PASS, AuthReport, Error, InboundAuthInput, InboundAuthSpi, InboundTxReq,
  MailServer, MailServerConfig, OutboxFailNotice, RouteOutcome,
};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_proto::{EventEmitSpi, EventStageReq, EventTxnSink, ProtoResult};
use anydb_spi_tenant::TriggerCtx;
use anydb_spi_type::{EngineId, TenantId};
use hio_smtp::SmtpDeliverSpi;

const FWD_DEST_BOUNCED: u8 = 4;
const FWD_REVOKE_HARD_BOUNCE: u8 = 3;
const FWD_REVOKE_COMPLAINT: u8 = 4;

fn block_on<F: Future>(fut: F) -> F::Output {
  let mut fut = pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
    spin_loop();
  }
}

#[derive(Clone, Copy, Default)]
struct NoopEmitter;

impl EventEmitSpi for NoopEmitter {
  fn has_rules(&self, _tenant_id: TenantId, _engine_id: EngineId, _is_sys: bool) -> bool {
    false
  }

  fn stage_in_txn<S: EventTxnSink>(
    &self,
    _sink: &mut S,
    _ctx: &TriggerCtx,
    _req: &EventStageReq<'_>,
  ) -> ProtoResult<usize> {
    Ok(0)
  }
}

#[derive(Clone, Default)]
struct TrustedIspAuthVerifier;

impl InboundAuthSpi for TrustedIspAuthVerifier {
  async fn verify(&self, _peer: SocketAddr, _helo: &str, _sender: &str, _raw_eml: &[u8]) -> u16 {
    AUTH_MASK_SPF_PASS
  }

  async fn verify_report(&self, _input: &InboundAuthInput<'_>) -> AuthReport {
    let mut report = AuthReport::unverified();
    report.mask = AUTH_MASK_SPF_PASS;
    report.spf_domain = Some("isp.example".to_owned());
    report
  }
}

fn new_plane() -> MailPlane<MemKvStore, MemObjStore> {
  MailPlane::new(MemKvStore::new(), MemObjStore::new())
    .expect("plane")
    .with_dkim_keyring(DkimKeyring::with_key(1, [0x42_u8; 32]))
}

fn peer_addr() -> SocketAddr {
  SocketAddr::from(([127, 0, 0, 1], 2525))
}

#[test]
fn em1_02_forward_dispatch_enforces_daily_limit_and_burst_per_min() {
  block_on(Box::pin(async {
    let plane = new_plane();
    let tid = TenantId::new(201).expect("tid");
    plane
      .create_ip_pool(TenantId::ROOT, "default", true, true, 1)
      .await
      .expect("pool");
    let (dom, _) = plane
      .create_domain(tid, "fwd-quota.example", 0, 1, 1)
      .await
      .expect("domain");
    plane
      .verify_domain(tid, dom.domain_id, 2)
      .await
      .expect("verify");

    let grp = plane
      .upsert_quota_group(&UpsertQuotaGroupReq {
        tenant_id: tid,
        group_id: None,
        group_name: "fwd-runtime",
        daily_send_limit: 50,
        daily_send_byte_limit: 0,
        daily_forward_limit: 2,
        burst_per_min: 10,
        reset_tz_offset_min: 0,
        enabled: true,
        now_ms: 3,
      })
      .await
      .expect("upsert group");
    plane
      .assign_quota_group(tid, QUOTA_MEMBER_DOMAIN, dom.domain_id, grp.group_id, 4)
      .await
      .expect("assign group");
    plane
      .allow_forward_dest(tid, "dest@outside.example", false, 5)
      .await
      .expect("allow dest");
    plane
      .create_route_rule(&RouteRuleReq {
        tenant_id: tid,
        domain_id: dom.domain_id,
        priority: 1,
        match_kind: ROUTE_EXACT,
        match_pattern: "fwd",
        action: ACTION_FORWARD,
        action_target: "dest@outside.example",
        stop_on_match: true,
      })
      .await
      .expect("create rule");

    let srv = MailServer::try_with_parts(plane.clone(), MailServerConfig::default(), NoopEmitter)
      .expect("srv")
      .with_bucket_resource_id(1);
    let day0 = 10 * MS_PER_UTC_DAY;
    let route_ctx = match srv
      .route_recipient("fwd@fwd-quota.example", day0)
      .await
      .expect("route")
    {
      RouteOutcome::Accept(ctx) => ctx,
      other => panic!("expected Accept, got {other:?}"),
    };

    for step in 0..2_u64 {
      let mut tx = srv.begin_inbound_tx(InboundTxReq {
        peer: peer_addr(),
        helo: "mx.orig.example",
        sender: "s@orig.example",
        rcpt_li: vec![("fwd@fwd-quota.example".to_owned(), route_ctx.clone())],
        tls_used: true,
      });
      srv
        .append_chunk(
          &mut tx,
          format!(
            "From: s@orig.example\r\nMessage-ID: <fwd-{step}@orig.example>\r\nSubject: \
             fwd-{step}\r\n\r\nhi"
          )
          .as_bytes(),
        )
        .expect("chunk");
      let _ = srv
        .commit_tx_at(tx, day0 + 100 + step * 10)
        .await
        .expect("within daily_forward_limit");
    }

    let usage = plane
      .quota_group_usage_today(tid, grp.group_id, day0 + 150)
      .await
      .expect("usage");
    assert_eq!(usage.forward_cnt, 2);

    // 3rd forward hits daily_forward_limit=2 and maps cleanly to SMTP 550 5.7.1.
    let mut tx_over = srv.begin_inbound_tx(InboundTxReq {
      peer: peer_addr(),
      helo: "mx.orig.example",
      sender: "s@orig.example",
      rcpt_li: vec![("fwd@fwd-quota.example".to_owned(), route_ctx.clone())],
      tls_used: true,
    });
    srv
      .append_chunk(
        &mut tx_over,
        b"From: s@orig.example\r\nMessage-ID: <over@orig.example>\r\nSubject: over\r\n\r\nhi",
      )
      .expect("chunk");
    let err = srv
      .commit_tx_at(tx_over, day0 + 200)
      .await
      .expect_err("daily_forward_limit must reject 3rd forward");
    assert!(matches!(err, Error::Mail(MailCoreErr::QuotaExceeded)));
    assert_eq!(srv.map_deliver_err(&err).0, 550);
    assert_eq!(plane.list_outbox(tid).await.expect("outbox").len(), 2);

    // Raise daily_forward_limit to 20 and tighten burst_per_min=2, then advance past 60s window.
    let _ = plane
      .upsert_quota_group(&UpsertQuotaGroupReq {
        tenant_id: tid,
        group_id: Some(grp.group_id),
        group_name: "fwd-runtime",
        daily_send_limit: 50,
        daily_send_byte_limit: 0,
        daily_forward_limit: 20,
        burst_per_min: 2,
        reset_tz_offset_min: 0,
        enabled: true,
        now_ms: day0 + 300,
      })
      .await
      .expect("raise daily_forward_limit");

    let t_burst = day0 + 70_000;
    for step in 0..2_u64 {
      let mut tx = srv.begin_inbound_tx(InboundTxReq {
        peer: peer_addr(),
        helo: "mx.orig.example",
        sender: "s@orig.example",
        rcpt_li: vec![("fwd@fwd-quota.example".to_owned(), route_ctx.clone())],
        tls_used: true,
      });
      srv
        .append_chunk(
          &mut tx,
          format!(
            "From: s@orig.example\r\nMessage-ID: <burst-{step}@orig.example>\r\nSubject: \
             burst-{step}\r\n\r\nhi"
          )
          .as_bytes(),
        )
        .expect("chunk");
      let _ = srv
        .commit_tx_at(tx, t_burst + step * 100)
        .await
        .expect("within burst_per_min");
    }

    let mut tx_burst_over = srv.begin_inbound_tx(InboundTxReq {
      peer: peer_addr(),
      helo: "mx.orig.example",
      sender: "s@orig.example",
      rcpt_li: vec![("fwd@fwd-quota.example".to_owned(), route_ctx.clone())],
      tls_used: true,
    });
    srv
      .append_chunk(
        &mut tx_burst_over,
        b"From: s@orig.example\r\nMessage-ID: <burst-over@orig.example>\r\nSubject: burst-over\r\n\r\nhi",
      )
      .expect("chunk");
    let burst_err = srv
      .commit_tx_at(tx_burst_over, t_burst + 300)
      .await
      .expect_err("burst_per_min=2 must reject 3rd forward within 60s");
    assert!(matches!(burst_err, Error::Mail(MailCoreErr::QuotaExceeded)));
    assert_eq!(plane.list_outbox(tid).await.expect("outbox").len(), 4);

    // After sliding 60s window expires, forwarding succeeds again.
    let mut tx_recover = srv.begin_inbound_tx(InboundTxReq {
      peer: peer_addr(),
      helo: "mx.orig.example",
      sender: "s@orig.example",
      rcpt_li: vec![("fwd@fwd-quota.example".to_owned(), route_ctx)],
      tls_used: true,
    });
    srv
      .append_chunk(
        &mut tx_recover,
        b"From: s@orig.example\r\nSubject: burst-ok\r\n\r\nhi",
      )
      .expect("chunk");
    let _ = srv
      .commit_tx_at(tx_recover, t_burst + 65_000)
      .await
      .expect("burst window recovered");
    assert_eq!(plane.list_outbox(tid).await.expect("outbox").len(), 5);
  }));
}

#[test]
fn em1_10_5xx_outbox_bounce_circuit_breaks_forward_dest_and_skips_non_forward() {
  block_on(Box::pin(async {
    let plane = new_plane();
    let tid = TenantId::new(202).expect("tid");
    plane
      .create_ip_pool(TenantId::ROOT, "default", true, true, 1)
      .await
      .expect("pool");
    let (dom, _) = plane
      .create_domain(tid, "bounce-fwd.example", 0, 1, 1)
      .await
      .expect("domain");
    plane
      .verify_domain(tid, dom.domain_id, 2)
      .await
      .expect("verify");

    plane
      .allow_forward_dest(tid, "bad-fwd@outside.example", false, 3)
      .await
      .expect("allow bad");
    plane
      .allow_forward_dest(tid, "perm-fwd@outside.example", false, 4)
      .await
      .expect("allow perm");
    plane
      .allow_forward_dest(tid, "good-fwd@outside.example", false, 5)
      .await
      .expect("allow good");

    let rule_bad = plane
      .create_route_rule(&RouteRuleReq {
        tenant_id: tid,
        domain_id: dom.domain_id,
        priority: 1,
        match_kind: ROUTE_EXACT,
        match_pattern: "bad",
        action: ACTION_FORWARD,
        action_target: "bad-fwd@outside.example",
        stop_on_match: true,
      })
      .await
      .expect("rule bad");
    let rule_perm = plane
      .create_route_rule(&RouteRuleReq {
        tenant_id: tid,
        domain_id: dom.domain_id,
        priority: 2,
        match_kind: ROUTE_EXACT,
        match_pattern: "perm",
        action: ACTION_FORWARD,
        action_target: "perm-fwd@outside.example",
        stop_on_match: true,
      })
      .await
      .expect("rule perm");
    let rule_good = plane
      .create_route_rule(&RouteRuleReq {
        tenant_id: tid,
        domain_id: dom.domain_id,
        priority: 3,
        match_kind: ROUTE_EXACT,
        match_pattern: "good",
        action: ACTION_FORWARD,
        action_target: "good-fwd@outside.example",
        stop_on_match: true,
      })
      .await
      .expect("rule good");

    let srv = MailServer::try_with_parts(plane.clone(), MailServerConfig::default(), NoopEmitter)
      .expect("srv")
      .with_bucket_resource_id(1);

    let mk_outbox = |id: u64, rcpt: &str| OutboxRecord {
      outbox_id: id,
      tenant_id: tid.get(),
      domain_id: dom.domain_id,
      account_id: None,
      message_id: 0,
      envelope_from: String::new(),
      rcpt_domain: "outside.example".to_owned(),
      rcpt_to_raw: icode::encode(&vec![rcpt.to_owned()]),
      state: OUTBOX_FAILED,
      ..OutboxRecord::default()
    };

    // 1. Transient 4xx must NOT trip forward destination circuit-breaker.
    let ob_temp = mk_outbox(10, "bad-fwd@outside.example");
    let _ = srv
      .handle_outbox_failure(&OutboxFailNotice {
        tenant_id: tid,
        outbox: &ob_temp,
        smtp_code: Some(451),
        enhanced_code: Some("4.4.1"),
        diagnostic: "451 4.4.1 temporary error",
        orig_headers: None,
        now_ms: 100,
      })
      .await
      .expect("4xx failure");
    let still_ok = plane
      .get_forward_dest(tid, "bad-fwd@outside.example")
      .await
      .expect("get bad")
      .expect("exists");
    assert_eq!(still_ok.verify_state, FWD_DEST_VERIFIED);

    // 2. Non-forward recipient 550 bounce suppresses normally and skips NotFound smoothly.
    let ob_ordinary = mk_outbox(11, "ordinary@other.example");
    let ordinary_dsn = srv
      .handle_outbox_failure(&OutboxFailNotice {
        tenant_id: tid,
        outbox: &ob_ordinary,
        smtp_code: Some(550),
        enhanced_code: Some("5.1.1"),
        diagnostic: "550 5.1.1 User unknown",
        orig_headers: None,
        now_ms: 110,
      })
      .await
      .expect("ordinary 550");
    assert_eq!(ordinary_dsn.suppressed_cnt, 1);
    assert!(
      plane
        .get_suppression(tid, 0, "ordinary@other.example")
        .await
        .expect("sup")
        .is_some()
    );

    // 3. 550 5.1.1 hard bounce on a forwarding destination marks FWD_DEST_BOUNCED and disables rule.
    let ob_bad = mk_outbox(12, "bad-fwd@outside.example");
    let bad_dsn = srv
      .handle_outbox_failure(&OutboxFailNotice {
        tenant_id: tid,
        outbox: &ob_bad,
        smtp_code: Some(550),
        enhanced_code: Some("5.1.1"),
        diagnostic: "550 5.1.1 User unknown",
        orig_headers: None,
        now_ms: 120,
      })
      .await
      .expect("fwd 550");
    assert_eq!(bad_dsn.suppressed_cnt, 1);
    let bad_row = plane
      .get_forward_dest(tid, "bad-fwd@outside.example")
      .await
      .expect("get bad")
      .expect("exists");
    assert_eq!(bad_row.verify_state, FWD_DEST_BOUNCED);
    assert_eq!(bad_row.revoked_reason, FWD_REVOKE_HARD_BOUNCE);
    assert!(
      !plane
        .is_forward_dest_allowed(tid, "bad-fwd@outside.example")
        .await
        .expect("allowed")
    );
    assert!(
      plane
        .get_suppression(tid, 0, "bad-fwd@outside.example")
        .await
        .expect("sup bad")
        .is_some()
    );

    // 4. Generic permanent 554 bounce also trips matching forwarding destination.
    let ob_perm = mk_outbox(13, "perm-fwd@outside.example");
    let _ = srv
      .handle_outbox_failure(&OutboxFailNotice {
        tenant_id: tid,
        outbox: &ob_perm,
        smtp_code: Some(554),
        enhanced_code: Some("5.0.0"),
        diagnostic: "554 5.0.0 permanent delivery rejection",
        orig_headers: None,
        now_ms: 130,
      })
      .await
      .expect("fwd 554");
    let perm_row = plane
      .get_forward_dest(tid, "perm-fwd@outside.example")
      .await
      .expect("get perm")
      .expect("exists");
    assert_eq!(perm_row.verify_state, FWD_DEST_BOUNCED);
    assert_eq!(perm_row.revoked_reason, FWD_REVOKE_HARD_BOUNCE);

    let rules = plane
      .route_rules_of(tid, dom.domain_id)
      .await
      .expect("rules");
    assert!(
      !rules
        .iter()
        .find(|r| r.rule_id == rule_bad.rule_id)
        .expect("rule_bad")
        .enabled
    );
    assert!(
      !rules
        .iter()
        .find(|r| r.rule_id == rule_perm.rule_id)
        .expect("rule_perm")
        .enabled
    );
    assert!(
      rules
        .iter()
        .find(|r| r.rule_id == rule_good.rule_id)
        .expect("rule_good")
        .enabled
    );
    let good_row = plane
      .get_forward_dest(tid, "good-fwd@outside.example")
      .await
      .expect("get good")
      .expect("exists");
    assert_eq!(good_row.verify_state, FWD_DEST_VERIFIED);
  }));
}

#[test]
fn em1_10_arf_complaint_circuit_breaks_forward_dest_and_disables_rules() {
  block_on(Box::pin(async {
    let plane = new_plane();
    let tid = TenantId::new(203).expect("tid");
    plane
      .create_ip_pool(TenantId::ROOT, "default", true, true, 1)
      .await
      .expect("pool");
    let (dom, _) = plane
      .create_domain(tid, "target.example", 0, 1, 1)
      .await
      .expect("domain");
    plane
      .verify_domain(tid, dom.domain_id, 2)
      .await
      .expect("verify");
    let fbl_acct = plane
      .create_account(&CreateAccountReq {
        tenant_id: tid,
        domain_id: dom.domain_id,
        local_part: "fbl",
        password: b"fbl-pass",
        principal_id: None,
        storage_quota_byte: 10_000_000,
        now_ms: 3,
      })
      .await
      .expect("fbl account");
    plane
      .add_mailbox_route(tid, dom.domain_id, 1, "fbl", fbl_acct.account_id)
      .await
      .expect("fbl route");

    plane
      .allow_forward_dest(tid, "complainer+tag@outside.example", false, 4)
      .await
      .expect("allow complainer");
    plane
      .allow_forward_dest(tid, "other-fwd@outside.example", false, 5)
      .await
      .expect("allow other");
    let fwd_rule = plane
      .create_route_rule(&RouteRuleReq {
        tenant_id: tid,
        domain_id: dom.domain_id,
        priority: 2,
        match_kind: ROUTE_EXACT,
        match_pattern: "fwd",
        action: ACTION_FORWARD,
        action_target: "complainer+tag@outside.example",
        stop_on_match: true,
      })
      .await
      .expect("fwd rule");
    let other_rule = plane
      .create_route_rule(&RouteRuleReq {
        tenant_id: tid,
        domain_id: dom.domain_id,
        priority: 3,
        match_kind: ROUTE_EXACT,
        match_pattern: "other",
        action: ACTION_FORWARD,
        action_target: "other-fwd@outside.example",
        stop_on_match: true,
      })
      .await
      .expect("other rule");

    let cfg = MailServerConfig {
      trusted_fbl_domains: vec!["isp.example".to_owned()],
      ..MailServerConfig::default()
    };
    let srv = MailServer::try_with_parts(plane.clone(), cfg, NoopEmitter)
      .expect("srv")
      .with_bucket_resource_id(1)
      .with_verifier(TrustedIspAuthVerifier);

    let fbl_route = match srv
      .route_recipient("fbl@target.example", 10)
      .await
      .expect("route fbl")
    {
      RouteOutcome::Accept(ctx) => ctx,
      other => panic!("expected Accept for fbl, got {other:?}"),
    };

    let arf_raw = b"From: fbl@isp.example\r\nTo: fbl@target.example\r\nSubject: FBL\r\n\
MIME-Version: 1.0\r\n\
Content-Type: multipart/report; report-type=feedback-report; boundary=\"arf-1\"\r\n\r\n\
--arf-1\r\nContent-Type: text/plain\r\n\r\nAbuse report\r\n\
--arf-1\r\nContent-Type: message/feedback-report\r\n\r\n\
Feedback-Type: abuse\r\n\
Original-Rcpt-To: complainer+tag@outside.example\r\n\
Original-Rcpt-To: ordinary-rcpt@outside.example\r\n\
Reported-Domain: target.example\r\n\
--arf-1--\r\n";

    let mut tx = srv.begin_inbound_tx(InboundTxReq {
      peer: peer_addr(),
      helo: "mx.isp.example",
      sender: "",
      rcpt_li: vec![("fbl@target.example".to_owned(), fbl_route)],
      tls_used: true,
    });
    srv.append_chunk(&mut tx, arf_raw).expect("chunk");
    let _ = srv.commit_tx_at(tx, 50).await.expect("deliver arf");

    let tripped = plane
      .get_forward_dest(tid, "complainer+tag@outside.example")
      .await
      .expect("get tripped")
      .expect("exists");
    assert_eq!(tripped.verify_state, FWD_DEST_BOUNCED);
    assert_eq!(tripped.revoked_reason, FWD_REVOKE_COMPLAINT);
    assert!(
      !plane
        .is_forward_dest_allowed(tid, "complainer+tag@outside.example")
        .await
        .expect("allowed")
    );
    assert!(
      plane
        .get_suppression(tid, 0, "ordinary-rcpt@outside.example")
        .await
        .expect("ordinary sup")
        .is_some()
    );

    let rules = plane
      .route_rules_of(tid, dom.domain_id)
      .await
      .expect("rules");
    assert!(
      !rules
        .iter()
        .find(|r| r.rule_id == fwd_rule.rule_id)
        .expect("fwd_rule")
        .enabled
    );
    assert!(
      rules
        .iter()
        .find(|r| r.rule_id == other_rule.rule_id)
        .expect("other_rule")
        .enabled
    );
    let intact = plane
      .get_forward_dest(tid, "other-fwd@outside.example")
      .await
      .expect("get intact")
      .expect("exists");
    assert_eq!(intact.verify_state, FWD_DEST_VERIFIED);

    // Disabled rule no longer routes forwarding mail.
    assert!(matches!(
      srv
        .route_recipient("fwd@target.example", 60)
        .await
        .expect("route fwd after disable"),
      RouteOutcome::PermFail { code: 550, .. }
    ));
  }));
}
