//! Unit tests for `EmailMessageBuilder`, `EmailReplyMessageBuilder`, CRLF injection guards,
//! and host adapter integration in `anydb_worker_host`.

use core::{
  cell::RefCell,
  future::Future,
  hint::spin_loop,
  pin::Pin,
  task::{Context, Poll, Waker},
};

use anydb_mock_kv::MemKvStore;
use anydb_spi_tenant::TriggerCtx;
use anydb_spi_type::TenantId;
use anydb_spi_worker::{
  EMAIL_HDR_ENVELOPE_BCC, EmailBinding, EmailBindingSpec, EmailBlobRef, HeaderItem,
  InboundEmailAction, InboundEmailEvent, OutboundEmailReq, OutboundEmailRes, WorkerErr,
  WorkerResult,
};
use anydb_worker_host::{
  EmailAddress, EmailAttachment, EmailAttachmentDisposition, EmailHostAdapter, EmailMessageBuilder,
  EmailReplyMessageBuilder, collect_outbound_recipients,
};

fn block_on<F: Future>(mut fut: Pin<Box<F>>) -> F::Output {
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
    spin_loop();
  }
}

#[derive(Default)]
struct RecordingEmailBackend {
  sent_li: RefCell<Vec<(Box<str>, OutboundEmailReq, TriggerCtx)>>,
}

impl EmailBinding for RecordingEmailBackend {
  async fn send_email(
    &self,
    binding: &str,
    req: OutboundEmailReq,
    ctx: TriggerCtx,
  ) -> WorkerResult<OutboundEmailRes> {
    let accepted = u32::try_from(collect_outbound_recipients(&req)?.len()).unwrap_or(u32::MAX);
    self
      .sent_li
      .borrow_mut()
      .push((Box::from(binding), req, ctx));
    Ok(OutboundEmailRes {
      message_id: 1,
      outbox_id: 1,
      accepted,
    })
  }

  async fn read_email_raw(
    &self,
    _blob: &EmailBlobRef,
    _offset: u64,
    _len: usize,
  ) -> WorkerResult<Vec<u8>> {
    Ok(Vec::new())
  }

  async fn create_account(&self, _tenant_id: TenantId, _address: &str) -> WorkerResult<u64> {
    Ok(1)
  }
}

fn sample_builder() -> EmailMessageBuilder {
  EmailMessageBuilder {
    from: EmailAddress::with_name("Worker Bot", "bot@example.com").expect("from"),
    to: vec![EmailAddress::new("alice@remote.test").expect("to")],
    cc: vec![EmailAddress::with_name("Bob", "bob@remote.test").expect("cc")],
    bcc: vec![EmailAddress::new("audit@remote.test").expect("bcc")],
    reply_to: Some(EmailAddress::new("reply@example.com").expect("reply_to")),
    subject: Box::from("Weekly digest"),
    header_li: vec![HeaderItem::new("X-Custom", "ok")],
    text: Some(Box::from("Plain body\nline 2")),
    html: Some(Box::from("<p>HTML body</p>")),
    attachment_li: vec![
      EmailAttachment {
        disposition: EmailAttachmentDisposition::Inline {
          content_id: Box::from("logo1"),
        },
        filename: Box::from("logo.png"),
        content_type: Box::from("image/png"),
        content: vec![0x89, 0x50, 0x4e, 0x47],
      },
      EmailAttachment {
        disposition: EmailAttachmentDisposition::Attachment,
        filename: Box::from("report.txt"),
        content_type: Box::from("text/plain"),
        content: b"hello attachment".to_vec(),
      },
    ],
  }
}

#[test]
fn mime_builder_emits_multipart_and_hides_bcc_from_headers() {
  let built = sample_builder().build(42).expect("build mime");
  assert_eq!(built.from.as_ref(), "bot@example.com");
  assert_eq!(
    built.envelope_rcpt_li,
    vec![
      Box::from("alice@remote.test"),
      Box::from("bob@remote.test"),
      Box::from("audit@remote.test"),
    ]
  );

  let raw = String::from_utf8(built.raw_eml).expect("utf8 raw");
  assert!(raw.contains("From: \"Worker Bot\" <bot@example.com>\r\n"));
  assert!(raw.contains("To: alice@remote.test\r\n"));
  assert!(raw.contains("Cc: \"Bob\" <bob@remote.test>\r\n"));
  assert!(raw.contains("Reply-To: reply@example.com\r\n"));
  assert!(raw.contains("X-Custom: ok\r\n"));
  assert!(raw.contains("MIME-Version: 1.0\r\n"));
  assert!(raw.contains("multipart/mixed"));
  assert!(raw.contains("multipart/alternative"));
  assert!(raw.contains("Plain body\r\nline 2"));
  assert!(raw.contains("<p>HTML body</p>"));
  assert!(raw.contains("Content-Disposition: inline; filename=\"logo.png\"\r\n"));
  assert!(raw.contains("Content-ID: <logo1>\r\n"));
  assert!(raw.contains("Content-Disposition: attachment; filename=\"report.txt\"\r\n"));
  assert!(raw.contains("aGVsbG8gYXR0YWNobWVudA=="));
  assert!(!raw.contains("audit@remote.test"));
  assert!(!raw.contains("Bcc:"));
}

#[test]
fn mime_builder_rejects_crlf_and_nul_header_injection() {
  let mut bad_subject = sample_builder();
  bad_subject.subject = Box::from("ok\r\nBcc: evil@attacker.test");
  assert!(matches!(
    bad_subject.build(1),
    Err(WorkerErr::EmailDenied(_))
  ));

  let mut bad_hdr_val = sample_builder();
  bad_hdr_val.header_li = vec![HeaderItem::new("X-Trace", "1\nInjected: bad")];
  assert!(matches!(
    bad_hdr_val.build(1),
    Err(WorkerErr::EmailDenied(_))
  ));

  let mut bad_hdr_name = sample_builder();
  bad_hdr_name.header_li = vec![HeaderItem::new("Bad:Name", "val")];
  assert!(matches!(
    bad_hdr_name.build(1),
    Err(WorkerErr::EmailDenied(_))
  ));

  let mut reserved_hdr = sample_builder();
  for name in [
    "Bcc",
    "Auto-Submitted",
    "auto-submitted",
    "In-Reply-To",
    "in-reply-to",
    "References",
    "rEfErEnCeS",
  ] {
    reserved_hdr.header_li = vec![HeaderItem::new(name, "forged")];
    assert!(
      matches!(reserved_hdr.build(1), Err(WorkerErr::EmailDenied(_))),
      "reserved header {name} must be rejected"
    );
  }

  let mut bad_filename = sample_builder();
  bad_filename.attachment_li[0].filename = Box::from("a\r\nb.png");
  assert!(matches!(
    bad_filename.build(1),
    Err(WorkerErr::EmailDenied(_))
  ));

  let mut no_rcpt = sample_builder();
  no_rcpt.to.clear();
  no_rcpt.cc.clear();
  no_rcpt.bcc.clear();
  assert!(matches!(no_rcpt.build(1), Err(WorkerErr::EmailDenied(_))));

  assert!(matches!(
    EmailAddress::parse("Alice\r\n<alice@example.com>"),
    Err(WorkerErr::EmailDenied(_))
  ));
  assert!(matches!(
    EmailAddress::new("alice@example.com\0"),
    Err(WorkerErr::EmailDenied(_))
  ));
}

#[test]
fn reply_builder_sets_in_reply_to_references_and_auto_submitted() {
  let store = MemKvStore::new();
  let tenant_id = TenantId::new(7).expect("tenant");
  let binding_li = vec![EmailBindingSpec {
    binding: Box::from("SEND_EMAIL"),
    allow_domain_li: vec![Box::from("example.com")],
    max_send_per_call: 4,
  }];
  let adapter = EmailHostAdapter::new(
    RecordingEmailBackend::default(),
    store,
    tenant_id,
    binding_li,
  );
  let event = InboundEmailEvent {
    tenant_id,
    message_id: 22,
    from: Box::from("Sender <sender@remote.test>"),
    to: Box::from("worker@example.com"),
    header_li: vec![
      HeaderItem::new("Message-ID", "msg-2@remote.test"),
      HeaderItem::new("References", "<msg-1@remote.test> <msg-2@remote.test>"),
    ],
    raw_size_byte: 128,
    can_be_forwarded: true,
    blob: EmailBlobRef {
      tenant_id,
      account_id: 11,
      message_id: 22,
      object_key: Box::from("mail/7/11/22.eml"),
      len: 128,
    },
    trace_id: 55,
    hop_depth: 1,
  };
  let action = adapter
    .build_reply_action(
      &event,
      EmailReplyMessageBuilder {
        from: EmailAddress::new("worker@example.com").expect("from"),
        subject: Box::from("Re: Hello"),
        reply_to: None,
        header_li: Vec::new(),
        text: Some(Box::from("Thanks, received.")),
        html: None,
        attachment_li: Vec::new(),
      },
    )
    .expect("reply action");
  let InboundEmailAction::Reply { body } = action else {
    panic!("expected reply action");
  };
  let raw = String::from_utf8(body).expect("utf8 reply");
  assert!(raw.contains("To: \"Sender\" <sender@remote.test>\r\n"));
  assert!(raw.contains("In-Reply-To: <msg-2@remote.test>\r\n"));
  assert!(raw.contains("References: <msg-1@remote.test> <msg-2@remote.test>\r\n"));
  assert!(raw.contains("Auto-Submitted: auto-replied\r\n"));
  assert!(raw.contains("Thanks, received."));

  for (name, val) in [
    ("Auto-Submitted", "no"),
    ("In-Reply-To", "<spoof@evil.test>"),
    ("rEfErEnCeS", "<spoof@evil.test>"),
  ] {
    let forged = adapter.build_reply_action(
      &event,
      EmailReplyMessageBuilder {
        from: EmailAddress::new("worker@example.com").expect("from"),
        subject: Box::from("Re: Hello"),
        reply_to: None,
        header_li: vec![HeaderItem::new(name, val)],
        text: Some(Box::from("spoof")),
        html: None,
        attachment_li: Vec::new(),
      },
    );
    assert!(
      matches!(forged, Err(WorkerErr::EmailDenied(_))),
      "reply builder must reject custom {name}"
    );
  }

  for (from, hdrs) in [
    ("", Vec::new()),
    (
      "bot@remote.test",
      vec![HeaderItem::new("Auto-Submitted", "auto-replied")],
    ),
    (
      "bot@remote.test",
      vec![HeaderItem::new("X-Auto-Response-Suppress", "DR, All")],
    ),
    (
      "bot@remote.test",
      vec![HeaderItem::new("Precedence", "bulk")],
    ),
  ] {
    let mut suppressed_ev = event.clone();
    suppressed_ev.from = Box::from(from);
    suppressed_ev.header_li = hdrs;
    let err = adapter.build_reply_action(
      &suppressed_ev,
      EmailReplyMessageBuilder {
        from: EmailAddress::new("worker@example.com").expect("from"),
        subject: Box::from("Re: Loop"),
        reply_to: None,
        header_li: Vec::new(),
        text: Some(Box::from("skip")),
        html: None,
        attachment_li: Vec::new(),
      },
    );
    assert!(
      matches!(err, Err(WorkerErr::EmailDenied(_))),
      "RFC 3834 must suppress auto-reply for from={from:?}"
    );
  }
}

#[test]
fn host_adapter_send_built_email_enforces_injection_and_forwards_mime() {
  block_on(Box::pin(async {
    let store = MemKvStore::new();
    let tenant_id = TenantId::new(7).expect("tenant");
    let binding_li = vec![EmailBindingSpec {
      binding: Box::from("SEND_EMAIL"),
      allow_domain_li: vec![Box::from("example.com")],
      max_send_per_call: 4,
    }];
    let backend = RecordingEmailBackend::default();
    let adapter = EmailHostAdapter::new(backend, store, tenant_id, binding_li);

    let bad_req = OutboundEmailReq {
      from: Box::from("worker@example.com"),
      to: Box::from("rcpt@remote.test"),
      subject: Box::from("hi\r\nInjected: bad"),
      body: b"body".to_vec(),
      header_li: Vec::new(),
    };
    assert!(matches!(
      adapter
        .send_email("SEND_EMAIL", bad_req, TriggerCtx::new(1))
        .await,
      Err(WorkerErr::EmailDenied(_))
    ));

    let mut builder = sample_builder();
    builder.from = EmailAddress::new("worker@example.com").expect("from");
    let res = adapter
      .send_built_email("SEND_EMAIL", builder, TriggerCtx::new(2))
      .await
      .expect("send built email with cc and bcc");
    assert_eq!(res.accepted, 3);

    let raw_ok = adapter
      .send_raw_email(
        "SEND_EMAIL",
        "worker@example.com",
        "rcpt@remote.test",
        b"From: worker@example.com\r\nTo: rcpt@remote.test\r\nSubject: raw\r\n\r\nhi".to_vec(),
        TriggerCtx::new(3),
      )
      .await
      .expect("send raw mime");
    assert_eq!(raw_ok.accepted, 1);
    // 3 accepted recipients for the built email plus 1 for the raw email.
    assert_eq!(adapter.sent_count("SEND_EMAIL"), 4);

    assert!(matches!(
      adapter
        .send_raw_email(
          "SEND_EMAIL",
          "worker@example.com",
          "rcpt@remote.test",
          b"From: worker@example.com\nTo: rcpt@remote.test\n\nhi".to_vec(),
          TriggerCtx::new(4),
        )
        .await,
      Err(WorkerErr::EmailDenied(_))
    ));
  }));
}

#[test]
fn collect_outbound_recipients_dedups_and_validates_recipient_lists() {
  let req = OutboundEmailReq {
    from: Box::from("worker@example.com"),
    to: Box::from("\"Alice, A\" <ALICE@Example.TEST>, bob@example.test, alice@example.test"),
    subject: Box::from("dedup"),
    body: Vec::new(),
    header_li: vec![
      HeaderItem::new("Cc", "BOB@example.test, carol@example.test"),
      HeaderItem::new(
        EMAIL_HDR_ENVELOPE_BCC,
        "Carol@Example.TEST, dave@example.test",
      ),
    ],
  };
  let rcpts = collect_outbound_recipients(&req).expect("collect recipients");
  assert_eq!(
    rcpts,
    vec![
      Box::<str>::from("alice@example.test"),
      Box::<str>::from("bob@example.test"),
      Box::<str>::from("carol@example.test"),
      Box::<str>::from("dave@example.test"),
    ]
  );

  for bad_to in [
    "ok@example.test, not-a-mailbox",
    "ok@example.test\r\nBcc: injected@example.test",
  ] {
    let bad = OutboundEmailReq {
      from: Box::from("worker@example.com"),
      to: Box::from(bad_to),
      subject: Box::from("bad"),
      body: Vec::new(),
      header_li: Vec::new(),
    };
    assert!(matches!(
      collect_outbound_recipients(&bad),
      Err(WorkerErr::EmailDenied(_))
    ));
  }
}
