use super::*;

#[test]
fn ml19_daily_account_and_domain_quota_enforcement_day_rollover_and_tx_rollback() {
  block_on(Box::pin(async {
    use anydb_mail_core::{
      AccountRecord, CreateAccountReq, MS_PER_UTC_DAY, MailDomainRecord, OutboundMessageInput,
      OutboxReq, QUOTA_SCOPE_ACCOUNT, QUOTA_SCOPE_DOMAIN, blob_ref, raw_object_key,
    };

    let plane = plane();
    let tid = tenant(77);
    let (mut domain, _) = plane
      .create_domain(tid, "quota.example", 1, 1, 1)
      .await
      .expect("domain");
    domain.daily_send_quota = 3;
    {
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
      MailDomainRecord::put(&mut txn, &domain)
        .await
        .expect("put dom");
      txn.commit().await.expect("commit dom");
    }

    let mut alice = plane
      .create_account(&CreateAccountReq {
        tenant_id: tid,
        domain_id: domain.domain_id,
        local_part: "alice",
        password: b"pw",
        principal_id: None,
        storage_quota_byte: 10 * 1024 * 1024,
        now_ms: 10,
      })
      .await
      .expect("alice");
    alice.daily_send_limit = 2;
    let mut bob = plane
      .create_account(&CreateAccountReq {
        tenant_id: tid,
        domain_id: domain.domain_id,
        local_part: "bob",
        password: b"pw",
        principal_id: None,
        storage_quota_byte: 10 * 1024 * 1024,
        now_ms: 10,
      })
      .await
      .expect("bob");
    bob.daily_send_limit = 5;
    {
      let mut txn = plane
        .rel()
        .begin(
          tid,
          DatabaseId::new(1),
          SchemaId::new(1),
          AccountRecord::TABLE,
        )
        .await
        .expect("begin accts");
      AccountRecord::put(&mut txn, &alice)
        .await
        .expect("put alice");
      AccountRecord::put(&mut txn, &bob).await.expect("put bob");
      txn.commit().await.expect("commit accts");
    }

    let day0 = 100 * MS_PER_UTC_DAY + 5_000;
    let day1 = 101 * MS_PER_UTC_DAY + 1_000;
    let raw = raw_mail("quota", b"body");

    // 1. Alice sends 1 message to 2 recipients -> consumes 2 of alice(2) and 2 of domain(3).
    let two_rcpts = vec!["r1@ext.example".to_owned(), "r2@ext.example".to_owned()];
    plane
      .store_outbound_message(
        tid,
        alice.account_id,
        &OutboundMessageInput {
          envelope_from: "alice@quota.example",
          envelope_to_li: &two_rcpts,
          rcpt_domain: "ext.example",
          raw_eml: &raw,
          rfc_message_id: Some("<q1@quota.example>"),
          subject: Some("q1"),
          bucket_resource_id: 1,
          trace_id: 1,
          hop_depth: 0,
          now_ms: day0,
        },
      )
      .await
      .expect("alice 2 rcpts");
    assert_eq!(
      plane
        .daily_quota_usage(tid, QUOTA_SCOPE_ACCOUNT, alice.account_id, day0)
        .await
        .expect("usage"),
      2
    );
    assert_eq!(
      plane
        .daily_quota_usage(tid, QUOTA_SCOPE_DOMAIN, domain.domain_id, day0)
        .await
        .expect("dom usage"),
      2
    );

    // 2. Alice's 3rd recipient on day0 hits account daily_send_limit=2.
    let one_rcpt = vec!["r3@ext.example".to_owned()];
    let err_acct = plane
      .store_outbound_message(
        tid,
        alice.account_id,
        &OutboundMessageInput {
          envelope_from: "alice@quota.example",
          envelope_to_li: &one_rcpt,
          rcpt_domain: "ext.example",
          raw_eml: &raw,
          rfc_message_id: Some("<q2@quota.example>"),
          subject: Some("q2"),
          bucket_resource_id: 1,
          trace_id: 2,
          hop_depth: 0,
          now_ms: day0 + 10,
        },
      )
      .await;
    assert!(matches!(err_acct, Err(Error::QuotaExceeded)));
    assert_eq!(
      plane
        .daily_quota_usage(tid, QUOTA_SCOPE_DOMAIN, domain.domain_id, day0)
        .await
        .expect("dom usage untouched"),
      2
    );

    // 3. Bob tries 2 recipients -> domain only has 1 slot left, fails and rolls back Bob's counter too.
    let err_dom = plane
      .store_outbound_message(
        tid,
        bob.account_id,
        &OutboundMessageInput {
          envelope_from: "bob@quota.example",
          envelope_to_li: &two_rcpts,
          rcpt_domain: "ext.example",
          raw_eml: &raw,
          rfc_message_id: Some("<q3@quota.example>"),
          subject: Some("q3"),
          bucket_resource_id: 1,
          trace_id: 3,
          hop_depth: 0,
          now_ms: day0 + 20,
        },
      )
      .await;
    assert!(matches!(err_dom, Err(Error::QuotaExceeded)));
    assert_eq!(
      plane
        .daily_quota_usage(tid, QUOTA_SCOPE_ACCOUNT, bob.account_id, day0)
        .await
        .expect("bob untouched after rollback"),
      0
    );

    // 4. Bob sends 1 recipient -> succeeds, reaching domain quota 3/3.
    plane
      .store_outbound_message(
        tid,
        bob.account_id,
        &OutboundMessageInput {
          envelope_from: "bob@quota.example",
          envelope_to_li: &one_rcpt,
          rcpt_domain: "ext.example",
          raw_eml: &raw,
          rfc_message_id: Some("<q4@quota.example>"),
          subject: Some("q4"),
          bucket_resource_id: 1,
          trace_id: 4,
          hop_depth: 0,
          now_ms: day0 + 30,
        },
      )
      .await
      .expect("bob 1 rcpt");
    assert_eq!(
      plane
        .daily_quota_usage(tid, QUOTA_SCOPE_DOMAIN, domain.domain_id, day0)
        .await
        .expect("dom full"),
      3
    );

    // 5. Forward quota (`account_id = None`) is rejected when domain daily quota is exhausted.
    let fwd_ref = blob_ref(
      1,
      &raw_object_key(tid.get(), bob.account_id, 1),
      &raw,
      Placement::Inline,
    );
    let err_fwd = plane
      .create_outbox(&OutboxReq {
        tenant_id: tid,
        domain_id: domain.domain_id,
        account_id: None,
        message_id: 0,
        envelope_from: "bounce@quota.example",
        rcpt_domain: "ext.example",
        rcpt_to_li: &one_rcpt,
        raw_blob_ref: fwd_ref,
        trace_id: 5,
        hop_depth: 1,
        now_ms: day0 + 40,
      })
      .await;
    assert!(matches!(err_fwd, Err(Error::QuotaExceeded)));

    // 6. UTC day rollover resets counters to 0 automatically.
    assert_eq!(
      plane
        .daily_quota_usage(tid, QUOTA_SCOPE_ACCOUNT, alice.account_id, day1)
        .await
        .expect("day1 alice"),
      0
    );
    plane
      .create_outbox(&OutboxReq {
        tenant_id: tid,
        domain_id: domain.domain_id,
        account_id: None,
        message_id: 0,
        envelope_from: "bounce@quota.example",
        rcpt_domain: "ext.example",
        rcpt_to_li: &one_rcpt,
        raw_blob_ref: fwd_ref,
        trace_id: 6,
        hop_depth: 1,
        now_ms: day1,
      })
      .await
      .expect("day1 forward succeeds");
    assert_eq!(
      plane
        .daily_quota_usage(tid, QUOTA_SCOPE_DOMAIN, domain.domain_id, day1)
        .await
        .expect("day1 dom"),
      1
    );

    // 7. Caller stage failure rolls back quota deductions inside KvRelTxn cleanly.
    let err_stage = plane
      .store_outbound_message_with(
        tid,
        alice.account_id,
        &OutboundMessageInput {
          envelope_from: "alice@quota.example",
          envelope_to_li: &one_rcpt,
          rcpt_domain: "ext.example",
          raw_eml: &raw,
          rfc_message_id: Some("<q5@quota.example>"),
          subject: Some("q5"),
          bucket_resource_id: 1,
          trace_id: 7,
          hop_depth: 0,
          now_ms: day1 + 10,
        },
        |_w, _m, _o| Err::<(), Error>(Error::Conflict),
      )
      .await;
    assert!(matches!(err_stage, Err(Error::Conflict)));
    assert_eq!(
      plane
        .daily_quota_usage(tid, QUOTA_SCOPE_ACCOUNT, alice.account_id, day1)
        .await
        .expect("alice still 0 after txn rollback"),
      0
    );
    assert_eq!(
      plane
        .daily_quota_usage(tid, QUOTA_SCOPE_DOMAIN, domain.domain_id, day1)
        .await
        .expect("dom still 1 after txn rollback"),
      1
    );
  }));
}

#[test]
fn ml18_loop_depth_circuit_breaker_and_email_binding_increment() {
  block_on(Box::pin(async {
    use anydb_mail_core::{
      CreateAccountReq, MAX_MAIL_HOP_DEPTH, OutboundMessageInput, OutboxReq, blob_ref,
      raw_object_key,
    };

    let plane = plane();
    let tid = tenant(88);
    let (domain, _) = plane
      .create_domain(tid, "loop.example", 1, 1, 1)
      .await
      .expect("domain");
    plane
      .verify_domain(tid, domain.domain_id, 2)
      .await
      .expect("verify domain");
    let acct = plane
      .create_account(&CreateAccountReq {
        tenant_id: tid,
        domain_id: domain.domain_id,
        local_part: "bot",
        password: b"pw",
        principal_id: None,
        storage_quota_byte: 4 * 1024 * 1024,
        now_ms: 1,
      })
      .await
      .expect("account");
    let raw = raw_mail("loop", b"payload");
    let rcpt = vec!["sink@ext.example".to_owned()];

    // 1. alloc_outbox_record & store_outbound_message reject hop_depth >= MAX_MAIL_HOP_DEPTH.
    let dummy_ref = blob_ref(
      1,
      &raw_object_key(tid.get(), acct.account_id, 1),
      &raw,
      Placement::Inline,
    );
    let err_alloc = plane
      .alloc_outbox_record(&OutboxReq {
        tenant_id: tid,
        domain_id: domain.domain_id,
        account_id: Some(acct.account_id),
        message_id: 1,
        envelope_from: "bot@loop.example",
        rcpt_domain: "ext.example",
        rcpt_to_li: &rcpt,
        raw_blob_ref: dummy_ref,
        trace_id: 1,
        hop_depth: MAX_MAIL_HOP_DEPTH,
        now_ms: 5,
      })
      .await;
    assert!(matches!(err_alloc, Err(Error::LoopDepthExceeded)));

    let err_store = plane
      .store_outbound_message(
        tid,
        acct.account_id,
        &OutboundMessageInput {
          envelope_from: "bot@loop.example",
          envelope_to_li: &rcpt,
          rcpt_domain: "ext.example",
          raw_eml: &raw,
          rfc_message_id: Some("<loop@loop.example>"),
          subject: Some("loop"),
          bucket_resource_id: 1,
          trace_id: 2,
          hop_depth: MAX_MAIL_HOP_DEPTH,
          now_ms: 6,
        },
      )
      .await;
    assert!(matches!(err_store, Err(Error::LoopDepthExceeded)));

    // 2. Direct MailEmailBinding::send_email propagates ctx.hop_depth + 1 and breaks at limit.
    let binding = MailEmailBinding::new(plane.clone(), tid, 1);
    let mut near_ctx = TriggerCtx::new(90);
    near_ctx.hop_depth = MAX_MAIL_HOP_DEPTH - 2;
    let ok = binding
      .send_email(
        "MAIL",
        OutboundEmailReq {
          from: "bot@loop.example".into(),
          to: "sink@ext.example".into(),
          subject: "hop".into(),
          body: b"hop-body".to_vec(),
          header_li: Vec::new(),
        },
        near_ctx,
      )
      .await
      .expect("near-limit send succeeds");
    assert_eq!(ok.accepted, 1);
    let outbox_li = plane.list_outbox(tid).await.expect("list outbox");
    assert_eq!(outbox_li.len(), 1);
    assert_eq!(outbox_li[0].hop_depth, MAX_MAIL_HOP_DEPTH - 1);

    let mut over_ctx = TriggerCtx::new(91);
    over_ctx.hop_depth = MAX_MAIL_HOP_DEPTH - 1;
    let err_bind = binding
      .send_email(
        "MAIL",
        OutboundEmailReq {
          from: "bot@loop.example".into(),
          to: "sink@ext.example".into(),
          subject: "hop2".into(),
          body: b"hop2-body".to_vec(),
          header_li: Vec::new(),
        },
        over_ctx,
      )
      .await;
    assert!(matches!(err_bind, Err(WorkerErr::LoopDepthExceeded)));
  }));
}

#[test]
fn ml26_suppression_normalization_enforcement_and_unsuppress() {
  block_on(Box::pin(async {
    use anydb_mail_core::{
      CreateAccountReq, OutboundMessageInput, QUOTA_SCOPE_ACCOUNT, SUPPRESS_COMPLAINT,
      SUPPRESS_HARD_BOUNCE, SuppressRecipientReq, normalize_suppression_rcpt,
    };

    assert_eq!(
      normalize_suppression_rcpt("  <Alice.Smith+Promo2026@Example.COM.> ").expect("norm"),
      "alice.smith@example.com"
    );

    let plane = plane();
    let tid = tenant(99);
    let (domain, _) = plane
      .create_domain(tid, "sup.example", 1, 1, 1)
      .await
      .expect("domain");
    plane
      .verify_domain(tid, domain.domain_id, 2)
      .await
      .expect("verify domain");
    let mut acct1 = plane
      .create_account(&CreateAccountReq {
        tenant_id: tid,
        domain_id: domain.domain_id,
        local_part: "a1",
        password: b"pw",
        principal_id: None,
        storage_quota_byte: 4 * 1024 * 1024,
        now_ms: 1,
      })
      .await
      .expect("a1");
    acct1.daily_send_limit = 5;
    let acct2 = plane
      .create_account(&CreateAccountReq {
        tenant_id: tid,
        domain_id: domain.domain_id,
        local_part: "a2",
        password: b"pw",
        principal_id: None,
        storage_quota_byte: 4 * 1024 * 1024,
        now_ms: 1,
      })
      .await
      .expect("a2");
    {
      let mut txn = plane
        .rel()
        .begin(
          tid,
          DatabaseId::new(1),
          SchemaId::new(1),
          anydb_mail_core::AccountRecord::TABLE,
        )
        .await
        .expect("begin a1");
      anydb_mail_core::AccountRecord::put(&mut txn, &acct1)
        .await
        .expect("put a1");
      txn.commit().await.expect("commit a1");
    }

    // Account-scoped suppression matches normalized +tag variant only for acct1.
    let saved = plane
      .suppress_recipient(&SuppressRecipientReq {
        tenant_id: tid,
        account_id: acct1.account_id,
        rcpt: "Bounce+Tag@Remote.ORG",
        reason: SUPPRESS_HARD_BOUNCE,
        detail: "550 5.1.1 user unknown",
        now_ms: 100,
      })
      .await
      .expect("suppress");
    assert_eq!(saved.rcpt_norm, "bounce@remote.org");
    assert!(
      plane
        .is_recipient_suppressed(tid, acct1.account_id, "<BOUNCE+other@remote.org>")
        .await
        .expect("suppressed")
    );
    assert!(
      !plane
        .is_recipient_suppressed(tid, acct2.account_id, "bounce@remote.org")
        .await
        .expect("other acct unaffected")
    );

    let raw = raw_mail("sup", b"body");
    let blocked_rcpt = vec!["Bounce+Newsletter@remote.org".to_owned()];
    let err1 = plane
      .store_outbound_message(
        tid,
        acct1.account_id,
        &OutboundMessageInput {
          envelope_from: "a1@sup.example",
          envelope_to_li: &blocked_rcpt,
          rcpt_domain: "remote.org",
          raw_eml: &raw,
          rfc_message_id: Some("<s1@sup.example>"),
          subject: Some("s1"),
          bucket_resource_id: 1,
          trace_id: 1,
          hop_depth: 0,
          now_ms: 110,
        },
      )
      .await;
    assert!(matches!(err1, Err(Error::Suppressed)));
    assert_eq!(
      plane
        .daily_quota_usage(tid, QUOTA_SCOPE_ACCOUNT, acct1.account_id, 110)
        .await
        .expect("suppressed send does not consume daily quota"),
      0
    );

    // Tenant-wide suppression (account_id = 0) blocks EmailBinding too.
    plane
      .suppress_recipient(&SuppressRecipientReq {
        tenant_id: tid,
        account_id: 0,
        rcpt: "complainer@isp.example",
        reason: SUPPRESS_COMPLAINT,
        detail: "arf feedback",
        now_ms: 120,
      })
      .await
      .expect("tenant-wide suppress");
    let binding = MailEmailBinding::new(plane.clone(), tid, 1);
    let err_bind = binding
      .send_email(
        "MAIL",
        OutboundEmailReq {
          from: "a2@sup.example".into(),
          to: "Complainer+Alert@isp.example".into(),
          subject: "alert".into(),
          body: b"msg".to_vec(),
          header_li: Vec::new(),
        },
        TriggerCtx::new(2),
      )
      .await;
    assert!(matches!(err_bind, Err(WorkerErr::EmailDenied(_))));

    // Unsuppress restores delivery cleanly.
    assert!(
      plane
        .unsuppress_recipient(tid, acct1.account_id, "bounce@remote.org")
        .await
        .expect("unsuppress 1")
    );
    assert!(
      !plane
        .unsuppress_recipient(tid, acct1.account_id, "bounce@remote.org")
        .await
        .expect("unsuppress 2")
    );
    plane
      .store_outbound_message(
        tid,
        acct1.account_id,
        &OutboundMessageInput {
          envelope_from: "a1@sup.example",
          envelope_to_li: &blocked_rcpt,
          rcpt_domain: "remote.org",
          raw_eml: &raw,
          rfc_message_id: Some("<s2@sup.example>"),
          subject: Some("s2"),
          bucket_resource_id: 1,
          trace_id: 2,
          hop_depth: 0,
          now_ms: 130,
        },
      )
      .await
      .expect("send succeeds after unsuppress");

    // ML13 single-pass parsed reuse stores multiple local recipients cleanly without re-parsing.
    let parsed_once = anydb_mail_core::parse_mail_raw(&raw).expect("parse once");
    let rcpt_pair = vec!["a1@sup.example".to_owned(), "a2@sup.example".to_owned()];
    let inbound_input = InboundMessageInput {
      bucket_resource_id: 1,
      envelope_from: "ext@remote.org",
      envelope_to_li: &rcpt_pair,
      rfc_message_id: "<s2@sup.example>",
      subject: "s2",
      snippet: "body",
      auth_result_mask: 0,
      raw_eml: &raw,
      now_ms: 140,
    };
    let stored1 = plane
      .store_inbound_message_parsed_with(
        tid,
        acct1.account_id,
        &ParsedInboundReq::inbox(&inbound_input, &parsed_once, &[]),
        |_, _| Ok::<(), Error>(()),
      )
      .await
      .expect("parsed reuse 1");
    let stored2 = plane
      .store_inbound_message_parsed_with(
        tid,
        acct2.account_id,
        &ParsedInboundReq::inbox(&inbound_input, &parsed_once, &[]),
        |_, _| Ok::<(), Error>(()),
      )
      .await
      .expect("parsed reuse 2");
    assert_ne!(stored1.message_id, stored2.message_id);
  }));
}
