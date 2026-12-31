use anydb_spi_obj::ObjErr;
use anydb_spi_type::{DatabaseId, SchemaId};

use super::*;

#[test]
fn ml12_cross_tenant_mail_from_rejected_and_explicit_alias_extension_checkpoint() {
  use hio_smtp::{EnvelopeVerdict, SmtpDeliverSpi};

  block_on(Box::pin(async {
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
      .expect("valid test mail server")
      .with_bucket_resource_id(1);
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
    let alias_ob_id: u64 = server
      .commit_tx(tx_alias)
      .await
      .expect("alias submit")
      .parse()
      .expect("alias outbox id");
    let alias_ob = server
      .plane()
      .get_outbox(h.tenant_id, alias_ob_id)
      .await
      .expect("get alias outbox")
      .expect("alias outbox exists");
    assert_eq!(alias_ob.envelope_from, "sales+vip@example.com");
    assert_eq!(
      alias_ob.rcpt_to_li().expect("rcpt"),
      vec!["dest@remote.example".to_owned()]
    );
  }));
}

#[test]
fn ml18_ml19_ml21_duplicate_forwards_daily_quota_and_worker_auth_telemetry() {
  block_on(Box::pin(async {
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
          DatabaseId::new(1),
          SchemaId::new(1),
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
      .allow_forward_dest(h.tenant_id, "dest@remote.example", false, 1)
      .await
      .expect("allow dest");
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
      .with_bucket_resource_id(1)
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
      assert!(matches!(
        server.plane().obj().get(&k).await,
        Err(ObjErr::NotFound)
      ));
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
    let ok_ob_id: u64 = server
      .commit_tx_at(tx_ok, 1_700_000_000_300)
      .await
      .expect("submit under quota")
      .parse()
      .expect("ok outbox id");
    let ok_ob = server
      .plane()
      .get_outbox(h.tenant_id, ok_ob_id)
      .await
      .expect("get ok outbox")
      .expect("ok outbox exists");
    assert_eq!(ok_ob.rcpt_domain, "remote.example");
    assert_eq!(ok_ob.state, OUTBOX_PENDING);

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
  }));
}
