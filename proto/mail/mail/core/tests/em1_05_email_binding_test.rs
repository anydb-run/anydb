//! Integration tests for `EM1_05` `MailEmailBinding` `Cc`/`Bcc` envelope routing,
//! raw MIME passthrough, and forbidden header rejection.

use core::{
  future::Future,
  hint::spin_loop,
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_mail_core::{CreateAccountReq, DkimKeyring, MailEmailBinding, MailPlane, raw_object_key};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{ObjKey, ObjStore};
use anydb_spi_tenant::TriggerCtx;
use anydb_spi_type::TenantId;
use anydb_spi_worker::{
  EMAIL_HDR_ENVELOPE_BCC, EMAIL_HDR_RAW_MIME, EmailBinding, HeaderItem, OutboundEmailReq, WorkerErr,
};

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

#[test]
fn em1_05_cc_bcc_raw_mime_and_injection_checks() {
  block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let obj = MemObjStore::new();
    let plane = MailPlane::new(kv, obj)
      .expect("mail plane")
      .with_dkim_keyring(DkimKeyring::with_key(1, [0x2a_u8; 32]));
    let tid = TenantId::new(41).expect("tid");
    let (dom, _) = plane
      .create_domain(tid, "sender.example", 0, 1, 10)
      .await
      .expect("domain");
    plane
      .verify_domain(tid, dom.domain_id, 11)
      .await
      .expect("verify domain");
    let acct = plane
      .create_account(&CreateAccountReq {
        tenant_id: tid,
        domain_id: dom.domain_id,
        local_part: "bot",
        principal_id: None,
        password: b"pw",
        storage_quota_byte: 1024 * 1024,
        now_ms: 10,
      })
      .await
      .expect("account");
    let binding = MailEmailBinding::new(plane.clone(), tid, 1);

    let res = binding
      .send_email(
        "SEND_EMAIL",
        OutboundEmailReq {
          from: "bot@sender.example".into(),
          to: "to@alpha.test".into(),
          subject: "Multi rcpt".into(),
          body: b"MIME body".to_vec(),
          header_li: vec![
            HeaderItem::new("Cc", "\"Bob\" <cc@beta.test>"),
            HeaderItem::new(EMAIL_HDR_ENVELOPE_BCC, "audit@gamma.test"),
          ],
        },
        TriggerCtx::new(9),
      )
      .await
      .expect("send cc+bcc");
    assert_eq!(res.accepted, 3);

    let msg = plane
      .get_message(tid, acct.account_id, res.message_id)
      .await
      .expect("get msg")
      .expect("msg");
    assert_eq!(
      msg.envelope_to_li().expect("rcpts"),
      vec![
        "to@alpha.test".to_owned(),
        "cc@beta.test".to_owned(),
        "audit@gamma.test".to_owned(),
      ]
    );
    let raw_key =
      ObjKey::parse(&raw_object_key(tid.get(), acct.account_id, msg.message_id)).expect("obj key");
    let raw = String::from_utf8(
      plane
        .obj()
        .get(&raw_key)
        .await
        .expect("get raw")
        .data
        .to_vec(),
    )
    .expect("utf8 raw");
    assert!(raw.contains("Cc: \"Bob\" <cc@beta.test>\r\n"));
    assert!(!raw.contains("audit@gamma.test"));
    assert!(!raw.contains(EMAIL_HDR_ENVELOPE_BCC));

    let raw_eml =
      b"From: bot@sender.example\r\nTo: raw@delta.test\r\nSubject: Passthrough\r\n\r\nhello raw";
    let raw_res = binding
      .send_email(
        "SEND_EMAIL",
        OutboundEmailReq {
          from: "bot@sender.example".into(),
          to: "raw@delta.test".into(),
          subject: "".into(),
          body: raw_eml.to_vec(),
          header_li: vec![HeaderItem::new(EMAIL_HDR_RAW_MIME, "1")],
        },
        TriggerCtx::new(10),
      )
      .await
      .expect("send raw mime");
    assert_eq!(raw_res.accepted, 1);
    let raw_key_2 = ObjKey::parse(&raw_object_key(
      tid.get(),
      acct.account_id,
      raw_res.message_id,
    ))
    .expect("obj key 2");
    let stored_raw = plane.obj().get(&raw_key_2).await.expect("get stored raw");
    assert_eq!(&*stored_raw.data, raw_eml);

    let bad_raw = binding
      .send_email(
        "SEND_EMAIL",
        OutboundEmailReq {
          from: "bot@sender.example".into(),
          to: "raw@delta.test".into(),
          subject: "".into(),
          body: b"From: bot@sender.example\nBad: lf\n\nhi".to_vec(),
          header_li: vec![HeaderItem::new(EMAIL_HDR_RAW_MIME, "1")],
        },
        TriggerCtx::new(11),
      )
      .await;
    assert!(matches!(bad_raw, Err(WorkerErr::EmailDenied(_))));

    let bad_bcc_hdr = binding
      .send_email(
        "SEND_EMAIL",
        OutboundEmailReq {
          from: "bot@sender.example".into(),
          to: "to@alpha.test".into(),
          subject: "forged bcc".into(),
          body: b"hi".to_vec(),
          header_li: vec![HeaderItem::new("Bcc", "leak@evil.test")],
        },
        TriggerCtx::new(12),
      )
      .await;
    assert!(matches!(bad_bcc_hdr, Err(WorkerErr::EmailDenied(_))));
  }));
}

#[test]
fn em1_05_raw_mime_sender_ownership_and_from_override_checks() {
  block_on(Box::pin(async {
    let plane = MailPlane::new(MemKvStore::new(), MemObjStore::new())
      .expect("mail plane")
      .with_dkim_keyring(DkimKeyring::with_key(1, [0x2b_u8; 32]));
    let tid = TenantId::new(42).expect("tid");
    let (dom, _) = plane
      .create_domain(tid, "owned.example", 0, 1, 10)
      .await
      .expect("domain");
    plane
      .verify_domain(tid, dom.domain_id, 11)
      .await
      .expect("verify domain");
    plane
      .create_account(&CreateAccountReq {
        tenant_id: tid,
        domain_id: dom.domain_id,
        local_part: "bot",
        principal_id: None,
        password: b"pw",
        storage_quota_byte: 1024 * 1024,
        now_ms: 10,
      })
      .await
      .expect("account");
    let binding = MailEmailBinding::new(plane.clone(), tid, 1);
    let raw_denied_cases: [&[u8]; 4] = [
      b"From: ceo@evil.example\r\nTo: v@remote.test\r\nSubject: x\r\n\r\nhi",
      b"From: \"CEO\"\r\n <spoof@evil.example>\r\nTo: v@remote.test\r\nSubject: x\r\n\r\nhi",
      b"From: bot@owned.example\r\nSender: relay@evil.example\r\nTo: v@remote.test\r\n\r\nhi",
      b"To: v@remote.test\r\nSubject: missing from\r\n\r\nhi",
    ];
    for (idx, raw) in raw_denied_cases.iter().enumerate() {
      let err = binding
        .send_email(
          "SEND_EMAIL",
          OutboundEmailReq {
            from: "bot@owned.example".into(),
            to: "v@remote.test".into(),
            subject: "".into(),
            body: raw.to_vec(),
            header_li: vec![HeaderItem::new(EMAIL_HDR_RAW_MIME, "1")],
          },
          TriggerCtx::new(20 + idx as u64),
        )
        .await;
      assert!(
        matches!(err, Err(WorkerErr::EmailDenied(_))),
        "raw MIME case {idx} must be denied for sender ownership: {err:?}"
      );
    }

    // A subdomain of an owned send-enabled domain remains acceptable.
    let sub_res = binding
      .send_email(
        "SEND_EMAIL",
        OutboundEmailReq {
          from: "bot@owned.example".into(),
          to: "v@remote.test".into(),
          subject: "".into(),
          body:
            b"From: \"Mail\" <bot@sub.owned.example>\r\nTo: v@remote.test\r\nSubject: ok\r\n\r\nhi"
              .to_vec(),
          header_li: vec![HeaderItem::new(EMAIL_HDR_RAW_MIME, "1")],
        },
        TriggerCtx::new(30),
      )
      .await
      .expect("owned subdomain raw MIME accepted");
    assert_eq!(sub_res.accepted, 1);

    // Custom `From:` header override is rejected on the structured path.
    let err_from = binding
      .send_email(
        "SEND_EMAIL",
        OutboundEmailReq {
          from: "bot@owned.example".into(),
          to: "v@remote.test".into(),
          subject: "override".into(),
          body: b"hi".to_vec(),
          header_li: vec![HeaderItem::new("From", "ceo@evil.example")],
        },
        TriggerCtx::new(31),
      )
      .await;
    assert!(matches!(err_from, Err(WorkerErr::EmailDenied(_))));
  }));
}
