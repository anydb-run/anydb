use super::*;

#[test]
fn ml12_submit_enforces_mail_from_and_from_header_ownership_with_subaddressing() {
  block_on(Box::pin(async {
    let h = setup_domain_and_user().await;
    let server = MailServer::try_with_parts(h.plane, MailServerConfig::default(), TestNoopEmitter)
      .expect("valid test mail server")
      .with_bucket_resource_id(1);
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
  }));
}

#[test]
fn ml13_streaming_spool_budget_and_recipient_dedup_single_raw_object() {
  block_on(Box::pin(async {
    let h = setup_domain_and_user().await;
    let cfg = MailServerConfig {
      mem_budget_byte: 32 * 1024,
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
    .expect("valid test mail server")
    .with_bucket_resource_id(1);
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
  }));
}

#[test]
fn ml15_ed25519_dkim_dmarc_reject_quarantine_and_spoofed_auth_results_stripping() {
  block_on(Box::pin(async {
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
      .with_bucket_resource_id(1)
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
      .with_bucket_resource_id(1)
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
      .with_bucket_resource_id(1)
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
  }));
}
