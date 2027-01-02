use super::*;

#[test]
fn ml18_ml19_ml21_forward_srs_arc_and_worker_object_reclaim_hop_limits() {
  block_on(Box::pin(async {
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
      .allow_forward_dest(h.tenant_id, "dest@remote.example", false, 11)
      .await
      .expect("allow dest");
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
      .expect("valid test mail server")
      .with_bucket_resource_id(1);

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
          target: "orig@sender.example".to_owned(),
          rule_id: 0,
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
            && payload.raw_blob_ref.coord != anydb_mail_core::MailBlobCoord::None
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
  }));
}

#[test]
fn ml22_submit_bcc_strip_trace_headers_received_loop_and_discard_route() {
  block_on(Box::pin(async {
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
    let server = MailServer::try_with_parts(h.plane, cfg, TestNoopEmitter)
      .expect("valid test mail server")
      .with_bucket_resource_id(1);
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
  }));
}

#[test]
fn ml25_ml26_source_picker_bounce_failover_dsn_and_arf_complaint_suppression() {
  block_on(Box::pin(async {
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
      .expect("valid test mail server")
      .with_bucket_resource_id(1);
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
      .with_bucket_resource_id(1)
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
  }));
}
