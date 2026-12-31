//! Regression tests for `RL10_03`: `MailEmailBinding` header injection, multi-domain
//! recipient grouping with shared blob reuse, and strict sender account existence checks.

use core::{
  future::Future,
  hint::spin_loop,
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_mail_core::{
  CreateAccountReq, DkimKeyring, MailEmailBinding, MailPlane, SUPPRESS_HARD_BOUNCE,
  SuppressRecipientReq, group_recipients_by_domain, raw_object_key, split_mailbox_norm,
};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{ObjKey, ObjStore};
use anydb_spi_tenant::TriggerCtx;
use anydb_spi_type::TenantId;
use anydb_spi_worker::{EmailBinding, HeaderItem, OutboundEmailReq, WorkerErr};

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

fn tenant(raw: u64) -> TenantId {
  TenantId::new(raw).expect("non-zero tenant")
}

fn make_plane() -> MailPlane<MemKvStore, MemObjStore> {
  MailPlane::new(MemKvStore::new(), MemObjStore::new())
    .expect("mail plane")
    .with_dkim_keyring(DkimKeyring::with_key(1, [0x4b_u8; 32]))
}

#[test]
fn rl10_03_rejects_header_injection_and_unknown_sender_without_autocreate() {
  block_on(Box::pin(async {
    let plane = make_plane();
    let tid = tenant(31);
    let (dom, _) = plane
      .create_domain(tid, "worker.example", 1, 1, 10)
      .await
      .expect("create domain");
    plane
      .verify_domain(tid, dom.domain_id, 11)
      .await
      .expect("verify domain");
    plane
      .create_account(&CreateAccountReq {
        tenant_id: tid,
        domain_id: dom.domain_id,
        local_part: "bot",
        password: b"pw",
        principal_id: None,
        storage_quota_byte: 1024 * 1024,
        now_ms: 10,
      })
      .await
      .expect("create bot");

    let binding = MailEmailBinding::new(plane.clone(), tid, 1);

    let bad_cases = [
      OutboundEmailReq {
        from: "bot@worker.example".into(),
        to: "ok@ext.test".into(),
        subject: "hi\r\nBcc: evil@example.com".into(),
        body: b"hello".to_vec(),
        header_li: Vec::new(),
      },
      OutboundEmailReq {
        from: "bot@worker.example\nBcc: evil@example.com".into(),
        to: "ok@ext.test".into(),
        subject: "hi".into(),
        body: b"hello".to_vec(),
        header_li: Vec::new(),
      },
      OutboundEmailReq {
        from: "bot@worker.example".into(),
        to: "ok@ext.test".into(),
        subject: "hi".into(),
        body: b"hello".to_vec(),
        header_li: vec![HeaderItem::new("X-Ok", "good\0bad")],
      },
      OutboundEmailReq {
        from: "bot@worker.example".into(),
        to: "ok@ext.test".into(),
        subject: "hi".into(),
        body: b"hello".to_vec(),
        header_li: vec![HeaderItem::new("Bad:Header", "val")],
      },
      OutboundEmailReq {
        from: "bot@worker.example".into(),
        to: "ok@ext.test".into(),
        subject: "hi".into(),
        body: b"hello".to_vec(),
        header_li: vec![HeaderItem::new("Bad Header", "val")],
      },
      OutboundEmailReq {
        from: "bot@worker.example".into(),
        to: "ok@ext.test\r\nBcc: evil@example.com".into(),
        subject: "hi".into(),
        body: b"hello".to_vec(),
        header_li: Vec::new(),
      },
      OutboundEmailReq {
        from: "bot@worker.example".into(),
        to: "ok@ext.test\0bad".into(),
        subject: "hi".into(),
        body: b"hello".to_vec(),
        header_li: Vec::new(),
      },
      OutboundEmailReq {
        from: "bot@worker.example".into(),
        to: "ok@ext.test".into(),
        subject: "hi".into(),
        body: b"hello".to_vec(),
        header_li: vec![HeaderItem::new("", "val")],
      },
      OutboundEmailReq {
        from: "bot@worker.example".into(),
        to: "ok@ext.test".into(),
        subject: "hi".into(),
        body: b"hello".to_vec(),
        header_li: vec![HeaderItem::new("X\x7fBad", "val")],
      },
    ];
    for req in bad_cases {
      let err = binding
        .send_email("MAIL", req, TriggerCtx::new(1))
        .await
        .expect_err("header injection must be denied");
      assert!(matches!(err, WorkerErr::EmailDenied(_)));
    }
    assert!(plane.list_outbox(tid).await.expect("outbox").is_empty());

    let missing_err = binding
      .send_email(
        "MAIL",
        OutboundEmailReq {
          from: "typo_missing@worker.example".into(),
          to: "ok@ext.test".into(),
          subject: "missing sender".into(),
          body: b"hello".to_vec(),
          header_li: Vec::new(),
        },
        TriggerCtx::new(2),
      )
      .await
      .expect_err("unknown sender must be denied without auto-creation");
    assert!(matches!(missing_err, WorkerErr::EmailDenied(_)));
    assert_eq!(
      plane
        .account_by_local(tid, dom.domain_id, "typo_missing")
        .await
        .expect("lookup account")
        .map(|a| a.account_id),
      None
    );
    assert!(plane.list_outbox(tid).await.expect("outbox").is_empty());
  }));
}

#[test]
fn rl10_03_groups_multi_domain_recipients_reuses_single_blob_and_checks_suppression() {
  block_on(Box::pin(async {
    let grouped = group_recipients_by_domain([
      "U1@ALPHA.TEST",
      "<u2@beta.test.>",
      "u1@alpha.test",
      "u3@alpha.test",
    ])
    .expect("group recipients");
    assert_eq!(
      grouped,
      vec![
        (
          "alpha.test".to_owned(),
          vec!["u1@alpha.test".to_owned(), "u3@alpha.test".to_owned()],
        ),
        ("beta.test".to_owned(), vec!["u2@beta.test".to_owned()]),
      ]
    );
    assert_eq!(
      split_mailbox_norm(" <Bot@Worker.EXAMPLE.> "),
      Some(("bot".to_owned(), "worker.example".to_owned()))
    );

    let plane = make_plane();
    let tid = tenant(32);
    let (dom, _) = plane
      .create_domain(tid, "worker.example", 1, 1, 10)
      .await
      .expect("create domain");
    plane
      .verify_domain(tid, dom.domain_id, 11)
      .await
      .expect("verify domain");
    let acct = plane
      .create_account(&CreateAccountReq {
        tenant_id: tid,
        domain_id: dom.domain_id,
        local_part: "bot",
        password: b"pw",
        principal_id: None,
        storage_quota_byte: 1024 * 1024,
        now_ms: 10,
      })
      .await
      .expect("create bot");

    let binding = MailEmailBinding::new(plane.clone(), tid, 1);
    let res = binding
      .send_email(
        "MAIL",
        OutboundEmailReq {
          from: "bot@worker.example".into(),
          to: "u1@alpha.test, u2@beta.test, U1@ALPHA.TEST".into(),
          subject: "multi domain".into(),
          body: b"shared payload body".to_vec(),
          header_li: Vec::new(),
        },
        TriggerCtx::new(7),
      )
      .await
      .expect("multi-domain send");
    assert_eq!(res.accepted, 2);

    let msg = plane
      .get_message(tid, acct.account_id, res.message_id)
      .await
      .expect("get msg")
      .expect("msg exists");
    assert_eq!(msg.message_id, res.message_id);
    assert_eq!(
      msg.envelope_to_li().expect("decode rcpts"),
      vec!["u1@alpha.test".to_owned(), "u2@beta.test".to_owned()]
    );

    let mut outbox_li = plane.list_outbox(tid).await.expect("outbox");
    assert_eq!(outbox_li.len(), 2);
    outbox_li.sort_by(|a, b| a.rcpt_domain.cmp(&b.rcpt_domain));
    assert_eq!(outbox_li[0].rcpt_domain, "alpha.test");
    assert_eq!(
      outbox_li[0].rcpt_to_li().expect("rcpt 0"),
      vec!["u1@alpha.test".to_owned()]
    );
    assert_eq!(outbox_li[1].rcpt_domain, "beta.test");
    assert_eq!(
      outbox_li[1].rcpt_to_li().expect("rcpt 1"),
      vec!["u2@beta.test".to_owned()]
    );
    assert_eq!(outbox_li[0].message_id, msg.message_id);
    assert_eq!(outbox_li[1].message_id, msg.message_id);
    assert_eq!(outbox_li[0].raw_blob_raw, outbox_li[1].raw_blob_raw);
    assert_eq!(outbox_li[0].raw_blob_raw, msg.raw_blob_raw);
    let raw_key_str = raw_object_key(tid.get(), acct.account_id, msg.message_id);
    let obj_key = ObjKey::parse(&raw_key_str).expect("parse key");
    let meta = plane.obj().head(&obj_key).await.expect("head obj");
    assert_eq!(meta.size_byte, msg.raw_size_byte);
    let used_before_block = plane
      .get_account(tid, acct.account_id)
      .await
      .expect("get acct")
      .expect("acct exists")
      .storage_used_byte;
    assert_eq!(used_before_block, msg.storage_size_byte);

    // Suppression on the second domain blocks the entire send atomically with zero partial writes.
    plane
      .suppress_recipient(&SuppressRecipientReq {
        tenant_id: tid,
        account_id: acct.account_id,
        rcpt: "blocked@beta.test",
        reason: SUPPRESS_HARD_BOUNCE,
        detail: "550 5.1.1 user unknown",
        now_ms: 20,
      })
      .await
      .expect("suppress");
    let sup_err = binding
      .send_email(
        "MAIL",
        OutboundEmailReq {
          from: "bot@worker.example".into(),
          to: "ok@alpha.test, blocked@beta.test".into(),
          subject: "blocked second domain".into(),
          body: b"should not persist".to_vec(),
          header_li: Vec::new(),
        },
        TriggerCtx::new(8),
      )
      .await
      .expect_err("suppressed second domain must reject entire send");
    assert!(matches!(sup_err, WorkerErr::EmailDenied(_)));
    assert_eq!(
      plane
        .get_account(tid, acct.account_id)
        .await
        .expect("get acct after blocked")
        .expect("acct exists")
        .storage_used_byte,
      used_before_block
    );
    assert_eq!(
      plane
        .list_outbox(tid)
        .await
        .expect("outbox after blocked")
        .len(),
      2
    );

    // Unconfigured sender domain is also denied without implicit account or domain creation.
    let uncfg_err = binding
      .send_email(
        "MAIL",
        OutboundEmailReq {
          from: "nobody@unconfigured.example".into(),
          to: "ok@alpha.test".into(),
          subject: "unknown domain".into(),
          body: b"deny".to_vec(),
          header_li: Vec::new(),
        },
        TriggerCtx::new(9),
      )
      .await
      .expect_err("unconfigured sender domain must reject");
    assert!(matches!(uncfg_err, WorkerErr::EmailDenied(_)));
    assert_eq!(
      plane
        .domain_by_name(tid, "unconfigured.example")
        .await
        .expect("lookup unconfigured domain")
        .map(|d| d.domain_id),
      None
    );
    assert_eq!(
      plane
        .account_by_local(tid, dom.domain_id, "nobody")
        .await
        .expect("lookup nobody")
        .map(|a| a.account_id),
      None
    );
  }));
}
