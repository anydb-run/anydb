use super::*;

#[test]
fn ml25_ml26_dispatch_loop_switch_source_partial_permfail_and_arf_not_spam() {
  block_on(Box::pin(async {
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
      .expect("valid test mail server")
      .with_bucket_resource_id(1);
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
        .with_bucket_resource_id(1)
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
    let ns_msg_id: u64 = fbl_srv
      .commit_tx_at(tx_ns, 6_000)
      .await
      .expect("not-spam arf commit")
      .parse()
      .expect("arf message id");
    assert!(ns_msg_id > 0);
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
      .allow_forward_dest(h.tenant_id, "blocked-fwd@remote.example", false, 11_001)
      .await
      .expect("allow dest");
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
  }));
}

#[test]
fn ml20_dual_active_rsa_and_ed25519_dkim_material_exports_both_and_verifies_all() {
  use anydb_mail_core::{
    DKIM_ACTIVE, DKIM_ALG_ED25519, DkimKeyRecord, dkim_aad, generate_ed25519_secret,
  };
  use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};
  use anydb_spi_type::{DatabaseId, SchemaId};
  use mail_auth_core::{DkimAlg, DkimVerifyOpts, verify_dkim_all};

  block_on(Box::pin(async {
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
    .expect("valid test mail server")
    .with_bucket_resource_id(1);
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
      generate_ed25519_secret(h.plane.dkim_keyring(), h.tenant_id.get(), 0, 1, &aad)
        .expect("generate ed25519 secret");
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
  }));
}
