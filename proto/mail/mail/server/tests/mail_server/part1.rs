use super::*;

#[test]
fn config_parse_and_reload() {
  assert_eq!(
    MailServerModule.static_schema_li().len(),
    MAIL_SCHEMA_LI.len()
  );
  let cfg = parse_server_config(
    "hostname: mail.example.com\nports:\n  - 25\n  - 587\nmax_msg_byte: 4096\noutbound_concurrency: 8\n",
  )
  .expect("parse");
  assert_eq!(cfg.hostname, "mail.example.com");
  assert_eq!(cfg.port_li, vec![25, 587]);
  assert_eq!(cfg.max_msg_byte, 4096);
  assert_eq!(cfg.outbound_concurrency, 8);
  assert!(matches!(
    parse_server_config("max_msg_byte: nope\n"),
    Err(Error::Config(_))
  ));

  block_on(Box::pin(async {
    let plane = plane();
    let mut server =
      MailServer::try_with_parts(plane, MailServerConfig::default(), TestNoopEmitter)
        .expect("valid test mail server");
    let updated = MailServerConfig {
      hostname: "mx2.example.com".to_owned(),
      max_msg_byte: 1024,
      ..MailServerConfig::default()
    };
    server.reload_config(updated.clone()).expect("reload");
    assert_eq!(server.cfg().hostname, "mx2.example.com");
    assert_eq!(server.cfg().max_msg_byte, 1024);
  }));
}

#[test]
fn auth_cache_hit_cdc_invalidation_and_gate_block() {
  block_on(Box::pin(async {
    assert_eq!(AuthState::scratch_byte(), 4 * 1024 * 1024);
    let setup = setup(plane()).await;
    let server =
      MailServer::try_with_parts(setup.plane, MailServerConfig::default(), TestNoopEmitter)
        .expect("valid test mail server");
    let first = server
      .authenticate("mail.example.com", "user@example.com", b"secret-pass")
      .await
      .expect("auth")
      .expect("principal");
    assert_eq!(first.account_id, setup.account_id);
    assert_eq!(first.principal_id, Some(7));
    let stats = server.auth_stats();
    assert_eq!(stats.cache_miss_cnt, 1);
    assert_eq!(stats.kdf_cnt, 1);
    let second = server
      .authenticate("mail.example.com", "user@example.com", b"secret-pass")
      .await
      .expect("auth")
      .expect("principal");
    assert_eq!(second.account_id, setup.account_id);
    let stats = server.auth_stats();
    assert_eq!(stats.cache_hit_cnt, 1);
    assert_eq!(stats.kdf_cnt, 1);
    assert!(
      server
        .authenticate("mail.example.com", "user@example.com", b"wrong-pass")
        .await
        .expect("auth")
        .is_none()
    );

    server
      .plane()
      .set_account_password(setup.tenant_id, setup.account_id, b"new-pass", 10)
      .await
      .expect("change password");
    server.invalidate_account(setup.tenant_id, setup.account_id);
    assert_eq!(server.auth_stats().invalidate_cnt, 1);
    assert!(
      server
        .authenticate("mail.example.com", "user@example.com", b"secret-pass")
        .await
        .expect("old password")
        .is_none()
    );
    let updated = server
      .authenticate("mail.example.com", "user@example.com", b"new-pass")
      .await
      .expect("new password")
      .expect("updated principal");
    assert_eq!(updated.account_id, setup.account_id);
    assert_eq!(updated.principal_id, Some(7));

    let mut check = server
      .plane()
      .get_domain_check(setup.tenant_id, setup.domain_id)
      .await
      .expect("check")
      .expect("check exists");
    assert_eq!(check.send_verify_state, VERIFY_VERIFIED);
    assert_eq!(check.recv_verify_state, VERIFY_VERIFIED);
    check.send_gate_ok = false;
    server
      .plane()
      .put_check(setup.tenant_id, &check)
      .await
      .expect("gate off");
    assert!(
      server
        .authenticate("mail.example.com", "user@example.com", b"new-pass")
        .await
        .expect("gated auth")
        .is_none()
    );
  }));
}

#[test]
fn inbound_route_rules_delivery_events_and_auth_mask() {
  block_on(Box::pin(async {
    let setup = setup(plane()).await;
    let emitter = RecordingEmitter::new();
    let rsa_key = DkimKey::Rsa(RsaKeyPair::from_seed([0x24u8; 32]).expect("rsa"));
    let signer = DkimSigner::new("remote.example", "s1", rsa_key)
      .with_canon(DkimCanon::Relaxed, DkimCanon::Relaxed);
    let dkim_txt = signer.dkim_txt_value().expect("dkim txt");
    let unsigned = b"From: Sender <sender@remote.example>\r\nTo: User <user@example.com>\r\nSubject: hello\r\nMessage-ID: <hello@remote.example>\r\nMIME-Version: 1.0\r\nContent-Type: text/plain\r\n\r\nhello body";
    let dkim_hdr = signer.sign(unsigned).expect("sign rsa");
    let mut signed_msg = format!("{dkim_hdr}\r\n").into_bytes();
    signed_msg.extend_from_slice(unsigned);

    let verifier = DnsAuthVerifier::new(TestDns {
      txt_li: vec![
        (
          "remote.example".to_owned(),
          "v=spf1 ip4:127.0.0.0/8 -all".to_owned(),
        ),
        ("s1._domainkey.remote.example".to_owned(), dkim_txt),
        (
          "_dmarc.remote.example".to_owned(),
          "v=DMARC1; p=reject; adkim=s; aspf=s".to_owned(),
        ),
      ],
    });
    let server =
      MailServer::try_with_parts(setup.plane, MailServerConfig::default(), emitter.clone())
        .expect("valid test mail server")
        .with_verifier(verifier)
        .with_bucket_resource_id(9);
    let route = match server
      .route_recipient("user@example.com", 100)
      .await
      .expect("route")
    {
      anydb_mail_server::RouteOutcome::Accept(ctx) => ctx,
      other => panic!("expected accept, got {other:?}"),
    };
    assert!(matches!(
      route.action,
      anydb_mail_server::RouteAction::Mailbox { account_id } if account_id == setup.account_id
    ));

    // LocalAuthVerifier stub must NEVER pass forged `bh=AAAA` signatures.
    let stub_mask = anydb_mail_server::LocalAuthVerifier
      .verify(
        test_addr(),
        "mx.remote.example",
        "sender@remote.example",
        &raw_message("hello"),
      )
      .await;
    assert_eq!(stub_mask, 0);

    let mut tx = server.begin_inbound_tx(InboundTxReq {
      peer: test_addr(),
      helo: "mx.remote.example",
      sender: "sender@remote.example",
      rcpt_li: vec![("user@example.com".to_owned(), route)],
      tls_used: true,
    });
    server
      .append_chunk(&mut tx, &signed_msg)
      .expect("write chunk");
    let message_id = server
      .commit_tx(tx)
      .await
      .expect("commit")
      .parse::<u64>()
      .expect("message id");
    let record = server
      .plane()
      .get_message(setup.tenant_id, setup.account_id, message_id)
      .await
      .expect("get message")
      .expect("message exists");
    assert_eq!(record.subject, "hello");
    assert_eq!(
      record.auth_result_mask & (AUTH_MASK_SPF_PASS | AUTH_MASK_DKIM_PASS | AUTH_MASK_DMARC_PASS),
      AUTH_MASK_SPF_PASS | AUTH_MASK_DKIM_PASS | AUTH_MASK_DMARC_PASS
    );
    let stored_raw = server
      .plane()
      .read_message_raw(setup.tenant_id, setup.account_id, message_id)
      .await
      .expect("read stored raw");
    let stored_text = String::from_utf8(stored_raw).expect("utf8");
    assert!(
      stored_text
        .starts_with("Delivered-To: user@example.com\r\nAuthentication-Results: mail.localhost;")
    );
    assert!(stored_text.contains("dkim=pass"));
    assert!(stored_text.contains("dmarc=pass"));
    assert!(record.raw_blob_ref().expect("blob").size_byte > 0);
    let staged = emitter.staged();
    assert_eq!(staged.len(), 1);
    assert_eq!(staged[0].path, "mail/example.com/user");
    assert_eq!(staged[0].kind, "receive");
    assert_eq!(staged[0].occurrence_id, message_id);
    let event_row = server
      .plane()
      .store()
      .get(&staged[0].key, None, None)
      .await
      .expect("event row")
      .expect("persisted event row");
    assert_staged_event_value(&event_row, &staged[0]);

    server
      .plane()
      .allow_forward_dest(setup.tenant_id, "dest@other.example", false, 101)
      .await
      .expect("verify forward dest");
    server
      .plane()
      .create_route_rule(&anydb_mail_core::RouteRuleReq {
        tenant_id: setup.tenant_id,
        domain_id: setup.domain_id,
        priority: 1,
        match_kind: 0,
        match_pattern: "reject",
        action: anydb_mail_core::ACTION_REJECT,
        action_target: "blocked",
        stop_on_match: true,
      })
      .await
      .expect("reject rule");
    assert!(matches!(
      server
        .route_recipient("reject@example.com", 101)
        .await
        .expect("route"),
      anydb_mail_server::RouteOutcome::PermFail { code: 550, .. }
    ));
    server
      .plane()
      .allow_forward_dest(setup.tenant_id, "dest@other.example", false, 101)
      .await
      .expect("verify forward dest");
    server
      .plane()
      .create_route_rule(&anydb_mail_core::RouteRuleReq {
        tenant_id: setup.tenant_id,
        domain_id: setup.domain_id,
        priority: 2,
        match_kind: 0,
        match_pattern: "fwd",
        action: anydb_mail_core::ACTION_FORWARD,
        action_target: "dest@other.example",
        stop_on_match: true,
      })
      .await
      .expect("forward rule");
    let forward_route = match server
      .route_recipient("fwd@example.com", 102)
      .await
      .expect("route")
    {
      anydb_mail_server::RouteOutcome::Accept(ctx) => ctx,
      other => panic!("expected forward accept, got {other:?}"),
    };
    let mut fwd_tx = server.begin_inbound_tx(InboundTxReq {
      peer: test_addr(),
      helo: "mx.remote.example",
      sender: "sender@remote.example",
      rcpt_li: vec![("fwd@example.com".to_owned(), forward_route)],
      tls_used: true,
    });
    server
      .append_chunk(&mut fwd_tx, &raw_message("forwarded"))
      .expect("write");
    let outbox_id = server.commit_tx(fwd_tx).await.expect("forward commit");
    assert!(!outbox_id.is_empty());
    let outbox = server
      .plane()
      .get_outbox(setup.tenant_id, outbox_id.parse::<u64>().expect("id"))
      .await
      .expect("get outbox")
      .expect("outbox exists");
    assert_eq!(outbox.state, OUTBOX_PENDING);
    assert_eq!(
      outbox.rcpt_to_li().expect("rcpt"),
      vec!["dest@other.example".to_owned()]
    );

    emitter.set_fail(true);
    let route2 = match server
      .route_recipient("user@example.com", 103)
      .await
      .expect("route")
    {
      anydb_mail_server::RouteOutcome::Accept(ctx) => ctx,
      other => panic!("expected accept, got {other:?}"),
    };
    let before_event_cnt = emitter.staged().len();
    let mut rollback_tx = server.begin_inbound_tx(InboundTxReq {
      peer: test_addr(),
      helo: "mx.remote.example",
      sender: "sender@remote.example",
      rcpt_li: vec![("user@example.com".to_owned(), route2)],
      tls_used: true,
    });
    server
      .append_chunk(&mut rollback_tx, &raw_message("will-rollback"))
      .expect("write");
    assert!(matches!(
      server.commit_tx(rollback_tx).await,
      Err(Error::Proto(_))
    ));
    assert_eq!(emitter.staged().len(), before_event_cnt);
    assert_eq!(
      count_table(server.plane(), setup.tenant_id, sys_table_id::MAIL_MESSAGE).await,
      1
    );
  }));
}

#[test]
fn submit_delivery_gate_and_outbox_events() {
  block_on(Box::pin(async {
    let setup = setup(plane()).await;
    let emitter = RecordingEmitter::new();
    let server =
      MailServer::try_with_parts(setup.plane, MailServerConfig::default(), emitter.clone())
        .expect("valid test mail server")
        .with_bucket_resource_id(11);
    let principal = server
      .authenticate("mail.example.com", "user@example.com", b"secret-pass")
      .await
      .expect("auth")
      .expect("principal");
    server.check_send_gate(&principal).await.expect("gate open");

    let mut tx = server.begin_submit_tx(SubmitTxReq {
      peer: test_addr(),
      helo: "client.example",
      sender: "user@example.com",
      rcpt_li: vec!["dest@other.example".to_owned()],
      principal: principal.clone(),
      tls_used: true,
    });
    server
      .append_chunk(
        &mut tx,
        &raw_submit_message("user@example.com", "submitted"),
      )
      .expect("write");
    let outbox_id = server.commit_tx(tx).await.expect("submit commit");
    let outbox = server
      .plane()
      .get_outbox(setup.tenant_id, outbox_id.parse::<u64>().expect("id"))
      .await
      .expect("outbox")
      .expect("outbox exists");
    assert_eq!(outbox.rcpt_domain, "other.example");
    assert_eq!(outbox.account_id, Some(setup.account_id));
    assert_eq!(outbox.hop_depth, 1);
    let staged = emitter.staged();
    assert!(staged.iter().any(|ev| {
      ev.path == "mail/example.com/user"
        && ev.kind == "send"
        && ev.occurrence_id == outbox.outbox_id
    }));

    let mut check = server
      .plane()
      .get_domain_check(setup.tenant_id, setup.domain_id)
      .await
      .expect("check")
      .expect("check exists");
    check.send_gate_ok = false;
    server
      .plane()
      .put_check(setup.tenant_id, &check)
      .await
      .expect("gate close");
    assert!(matches!(
      server.check_send_gate(&principal).await,
      Err(Error::PermissionDenied)
    ));
    assert!(
      server
        .authenticate("mail.example.com", "user@example.com", b"secret-pass")
        .await
        .expect("auth")
        .is_none()
    );
    let meta = hio_smtp::SubmitMeta {
      peer: test_addr(),
      ehlo: "client.example".to_owned(),
      principal: principal.clone(),
      sender: "user@example.com".to_owned(),
      rcpt_li: vec!["dest@other.example".to_owned()],
      tls_used: true,
    };
    assert!(matches!(
      hio_smtp::SmtpDeliverSpi::begin_submit(&server, &meta).await,
      Err(Error::PermissionDenied)
    ));
  }));
}

#[test]
fn fcqrdns_helo_and_dkim_key_adapter() {
  block_on(Box::pin(async {
    let setup = setup(plane()).await;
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
    anydb_mail_route::apply_ip_config(&setup.plane, TenantId::ROOT, 1, &cfg, 10)
      .await
      .expect("apply ip");
    anydb_mail_route::complete_recovery(&setup.plane, TenantId::ROOT, 1, true, true, 11)
      .await
      .expect("online");
    let server =
      MailServer::try_with_parts(setup.plane, MailServerConfig::default(), TestNoopEmitter)
        .expect("valid test mail server");
    let lease = server
      .plane()
      .allocate_v6_lease(
        setup.tenant_id,
        setup.domain_id,
        1,
        v6pool::Prefix64::from_octets([0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 1]),
        12,
      )
      .await
      .expect("lease");
    let ip = IpAddr::V6(Ipv6Addr::from(lease.ipv6_addr_arr().expect("ipv6 arr")));
    let helo = server.outbound_helo_host(ip, "example.com");
    assert!(helo.starts_with("v6-"));
    let decoded = v6pool::decode_fcrdns(&helo, "example.com").expect("decode");
    assert_eq!(decoded.1, lease.iid);
    assert_eq!(server.picker().pick_cnt(), 0);

    server
      .plane()
      .dkim_begin_rotation(setup.tenant_id, setup.domain_id, 20)
      .await
      .expect("begin rotation");
    server
      .plane()
      .dkim_promote(setup.tenant_id, setup.domain_id, 0, 21)
      .await
      .expect("promote");
    let keys = server.outbound_dkim_key("example.com").await.expect("dkim");
    assert_eq!(keys.len(), 1);
    let key = &keys[0];
    assert_eq!(key.selector, "s1");
    assert_eq!(key.domain, "example.com");
  }));
}

#[test]
fn source_picker_selects_healthy_v6_adapter() {
  block_on(Box::pin(async {
    let setup = setup(plane()).await;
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
    anydb_mail_route::apply_ip_config(&setup.plane, TenantId::ROOT, 1, &cfg, 10)
      .await
      .expect("apply");
    anydb_mail_route::complete_recovery(&setup.plane, TenantId::ROOT, 1, true, true, 11)
      .await
      .expect("online");
    let server =
      MailServer::try_with_parts(setup.plane, MailServerConfig::default(), TestNoopEmitter)
        .expect("valid test mail server");
    let target = SocketAddr::from(([0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 0x99], 25));
    let ctx = hio_conn::DialContext {
      target_host: "mx.remote.example",
      target_addr: target,
      sender_domain: "example.com",
      attempt: 0,
    };
    let picked = hio_conn::SourceIpPickerSpi::pick_source(server.picker(), &ctx)
      .await
      .expect("pick");
    assert!(picked.is_some_and(|ip| ip.is_ipv6()));
    assert_eq!(server.picker().pick_cnt(), 1);
    hio_conn::SourceIpPickerSpi::report_outcome(
      server.picker(),
      &ctx,
      picked,
      hio_conn::DialOutcome::Connected,
    )
    .await;
    assert_eq!(server.picker().outcome_cnt(), 1);
  }));
}
