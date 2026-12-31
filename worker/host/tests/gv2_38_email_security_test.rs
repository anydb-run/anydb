//! GV2_38 security tests for `EmailHostAdapter` and `EmailMessageBuilder`:
//! 1. Reject external `EMAIL_HDR_ENVELOPE_BCC` and `From` header overrides in `send_email`.
//! 2. Validate raw MIME payload size limit and `From:`/`Sender:` domain allowlist.
//! 3. Mix OS CSPRNG entropy into MIME boundaries so repeated builds are unpredictable.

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
  EMAIL_HDR_ENVELOPE_BCC, EMAIL_HDR_RAW_MIME, EmailBinding, EmailBindingSpec, EmailBlobRef,
  HeaderItem, OutboundEmailReq, OutboundEmailRes, WorkerErr, WorkerResult,
};
use anydb_worker_host::{
  EmailAddress, EmailAttachment, EmailAttachmentDisposition, EmailHostAdapter, EmailMessageBuilder,
  collect_outbound_recipients, validate_raw_mime_bytes,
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
struct CountingEmailBackend {
  sent_li: RefCell<Vec<(Box<str>, OutboundEmailReq, TriggerCtx)>>,
}

impl EmailBinding for CountingEmailBackend {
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

fn make_adapter() -> EmailHostAdapter<CountingEmailBackend, MemKvStore> {
  let tenant_id = TenantId::new(19).expect("tenant");
  let binding_li = vec![EmailBindingSpec {
    binding: Box::from("EMAIL"),
    allow_domain_li: vec![Box::from("example.com")],
    max_send_per_call: 4,
  }];
  EmailHostAdapter::new(
    CountingEmailBackend::default(),
    MemKvStore::new(),
    tenant_id,
    binding_li,
  )
}

#[test]
fn gv2_38_send_email_rejects_external_envelope_bcc_and_from_header() {
  block_on(Box::pin(async {
    let adapter = make_adapter();
    let req_bcc = OutboundEmailReq {
      from: Box::from("worker@example.com"),
      to: Box::from("alice@remote.test"),
      subject: Box::from("hello"),
      body: b"body".to_vec(),
      header_li: vec![HeaderItem::new(
        EMAIL_HDR_ENVELOPE_BCC,
        "hidden@attacker.test",
      )],
    };
    assert!(matches!(
      adapter
        .send_email("EMAIL", req_bcc, TriggerCtx::new(1))
        .await,
      Err(WorkerErr::EmailDenied(_))
    ));

    let req_bcc_mixed = OutboundEmailReq {
      from: Box::from("worker@example.com"),
      to: Box::from("alice@remote.test"),
      subject: Box::from("hello"),
      body: b"body".to_vec(),
      header_li: vec![HeaderItem::new(
        "X-AnyDB-Envelope-Bcc",
        "hidden@attacker.test",
      )],
    };
    assert!(matches!(
      adapter
        .send_email("EMAIL", req_bcc_mixed, TriggerCtx::new(2))
        .await,
      Err(WorkerErr::EmailDenied(_))
    ));

    let req_from_hdr = OutboundEmailReq {
      from: Box::from("worker@example.com"),
      to: Box::from("alice@remote.test"),
      subject: Box::from("hello"),
      body: b"body".to_vec(),
      header_li: vec![HeaderItem::new("From", "ceo@evil.example")],
    };
    assert!(matches!(
      adapter
        .send_email("EMAIL", req_from_hdr, TriggerCtx::new(3))
        .await,
      Err(WorkerErr::EmailDenied(_))
    ));

    assert_eq!(adapter.sent_count("EMAIL"), 0);

    // Trusted builder path still routes `bcc` internally without hitting external ban.
    let built_res = adapter
      .send_built_email(
        "EMAIL",
        EmailMessageBuilder {
          from: EmailAddress::new("worker@example.com").expect("from"),
          to: vec![EmailAddress::new("alice@remote.test").expect("to")],
          cc: Vec::new(),
          bcc: vec![EmailAddress::new("audit@remote.test").expect("bcc")],
          reply_to: None,
          subject: Box::from("Builder BCC"),
          header_li: Vec::new(),
          text: Some(Box::from("plain")),
          html: None,
          attachment_li: Vec::new(),
        },
        TriggerCtx::new(4),
      )
      .await
      .expect("builder bcc succeeds");
    assert_eq!(built_res.accepted, 2);
  }));
}

#[test]
fn gv2_38_raw_mime_rejects_forged_from_domains_and_oversized_payloads() {
  block_on(Box::pin(async {
    let adapter = make_adapter();
    let forged_cases: [&[u8]; 6] = [
      b"From: ceo@evil.example\r\nTo: v@remote.test\r\nSubject: x\r\n\r\nhi",
      b"From: worker@example.com, spoof@evil.example\r\nTo: v@remote.test\r\n\r\nhi",
      b"From: \"CEO\"\r\n <spoof@evil.example>\r\nTo: v@remote.test\r\n\r\nhi",
      b"From: worker@example.com\r\nFrom: spoof@evil.example\r\nTo: v@remote.test\r\n\r\nhi",
      b"To: v@remote.test\r\nSubject: missing from\r\n\r\nhi",
      b"From: worker@example.com\r\nSender: relay@evil.example\r\nTo: v@remote.test\r\n\r\nhi",
    ];
    for (idx, raw) in forged_cases.iter().enumerate() {
      let err1 = adapter
        .send_raw_email(
          "EMAIL",
          "worker@example.com",
          "v@remote.test",
          raw.to_vec(),
          TriggerCtx::new(10 + idx as u64),
        )
        .await;
      assert!(
        matches!(err1, Err(WorkerErr::EmailDenied(_))),
        "send_raw_email must reject forged raw MIME case {idx}: {err1:?}"
      );

      let err2 = adapter
        .send_email(
          "EMAIL",
          OutboundEmailReq {
            from: Box::from("worker@example.com"),
            to: Box::from("v@remote.test"),
            subject: Box::from(""),
            body: raw.to_vec(),
            header_li: vec![HeaderItem::new(EMAIL_HDR_RAW_MIME, "1")],
          },
          TriggerCtx::new(30 + idx as u64),
        )
        .await;
      assert!(
        matches!(err2, Err(WorkerErr::EmailDenied(_))),
        "send_email(raw) must reject forged raw MIME case {idx}: {err2:?}"
      );
    }

    assert_eq!(adapter.sent_count("EMAIL"), 0);

    // Authorized subdomain in raw MIME `From:` is permitted.
    let sub_ok = adapter
      .send_raw_email(
        "EMAIL",
        "worker@example.com",
        "v@remote.test",
        b"From: \"Mail\" <bot@sub.example.com>\r\nTo: v@remote.test\r\nSubject: ok\r\n\r\nhi"
          .to_vec(),
        TriggerCtx::new(50),
      )
      .await
      .expect("authorized subdomain raw MIME allowed");
    assert_eq!(sub_ok.accepted, 1);

    // Oversized raw MIME payload must be rejected by both adapter and helper.
    let capped = make_adapter().with_max_raw_mime_byte(128);
    let mut big_raw =
      b"From: worker@example.com\r\nTo: v@remote.test\r\nSubject: big\r\n\r\n".to_vec();
    big_raw.resize(256, b'x');
    let err_cap = capped
      .send_raw_email(
        "EMAIL",
        "worker@example.com",
        "v@remote.test",
        big_raw,
        TriggerCtx::new(51),
      )
      .await;
    assert!(matches!(
      err_cap,
      Err(WorkerErr::BodyTooLarge { limit: 128 })
    ));

    let mut over_default =
      b"From: worker@example.com\r\nTo: v@remote.test\r\nSubject: huge\r\n\r\n".to_vec();
    over_default.resize(25 * 1024 * 1024 + 1, b'y');
    let err_default = validate_raw_mime_bytes(&over_default);
    assert!(matches!(err_default, Err(WorkerErr::BodyTooLarge { .. })));
  }));
}

fn extract_boundary(header_li: &[HeaderItem]) -> String {
  let ctype = header_li
    .iter()
    .find(|h| h.name.eq_ignore_ascii_case("content-type"))
    .map(|h| h.val.as_ref())
    .expect("content-type present");
  let marker = "boundary=\"";
  let start = ctype.find(marker).expect("boundary param") + marker.len();
  let rest = &ctype[start..];
  let end = rest.find('"').expect("closing quote");
  rest[..end].to_owned()
}

#[test]
fn gv2_38_mime_boundary_uses_getrandom_entropy() {
  let builder_alt = EmailMessageBuilder {
    from: EmailAddress::new("bot@example.com").expect("from"),
    to: vec![EmailAddress::new("alice@remote.test").expect("to")],
    cc: Vec::new(),
    bcc: Vec::new(),
    reply_to: None,
    subject: Box::from("Alt"),
    header_li: Vec::new(),
    text: Some(Box::from("plain")),
    html: Some(Box::from("<p>html</p>")),
    attachment_li: Vec::new(),
  };
  let m1 = builder_alt.build(42).expect("build 1");
  let m2 = builder_alt.build(42).expect("build 2");
  let b1 = extract_boundary(&m1.header_li);
  let b2 = extract_boundary(&m2.header_li);
  assert_ne!(b1, b2, "boundaries with identical seed must differ");
  assert_ne!(b1, "anydb-alt-000000000000002a");
  assert!(b1.len() >= "anydb-alt-".len() + 32);

  let builder_mix = EmailMessageBuilder {
    attachment_li: vec![EmailAttachment {
      disposition: EmailAttachmentDisposition::Attachment,
      filename: Box::from("a.txt"),
      content_type: Box::from("text/plain"),
      content: b"abc".to_vec(),
    }],
    ..builder_alt
  };
  let x1 = builder_mix.build(42).expect("mix 1");
  let x2 = builder_mix.build(42).expect("mix 2");
  let mb1 = extract_boundary(&x1.header_li);
  let mb2 = extract_boundary(&x2.header_li);
  assert_ne!(mb1, mb2, "mixed boundaries with identical seed must differ");
  assert_ne!(mb1, "anydb-mix-000000000000002a");
  assert!(mb1.len() >= "anydb-mix-".len() + 32);
}
