use super::*;

#[test]
fn rv38_01_dual_server_concurrent_async_spool_zero_collision_and_budget_enforced() {
  block_on(Box::pin(async {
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
    let srv_a = MailServer::try_with_parts(plane_a, cfg.clone(), TestNoopEmitter)
      .expect("srv_a")
      .with_bucket_resource_id(1);
    let srv_b = MailServer::try_with_parts(plane_b, cfg, TestNoopEmitter)
      .expect("srv_b")
      .with_bucket_resource_id(1);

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
  }));
}

#[test]
fn rv38_02_unauth_arf_dos_blocked_and_multi_tenant_scoped() {
  block_on(Box::pin(async {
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
    let fbl_cfg = MailServerConfig {
      trusted_fbl_domains: vec!["isp.example".to_owned()],
      ..MailServerConfig::default()
    };
    let srv = MailServer::try_with_parts(plane.clone(), fbl_cfg, TestNoopEmitter)
      .expect("srv")
      .with_bucket_resource_id(1)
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
  }));
}
