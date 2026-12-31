//! GV3_08 raw MIME reserved header rejection coverage for `EmailHostAdapter`.

use core::{
  future::Future,
  hint::spin_loop,
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::error::Error as StdError;

use anydb_mock_kv::MemKvStore;
use anydb_spi_tenant::TriggerCtx;
use anydb_spi_type::TenantId;
use anydb_spi_worker::{
  EMAIL_HDR_RAW_MIME, EmailBinding, EmailBindingSpec, EmailBlobRef, HeaderItem, OutboundEmailReq,
  OutboundEmailRes, WorkerErr, WorkerResult,
};
use anydb_worker_host::EmailHostAdapter;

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

struct StubBackend;

impl EmailBinding for StubBackend {
  async fn send_email(
    &self,
    _binding: &str,
    _req: OutboundEmailReq,
    _ctx: TriggerCtx,
  ) -> WorkerResult<OutboundEmailRes> {
    Ok(OutboundEmailRes {
      message_id: 1,
      outbox_id: 1,
      accepted: 1,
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

fn make_adapter() -> Result<EmailHostAdapter<StubBackend, MemKvStore>, Box<dyn StdError>> {
  let tenant_id = TenantId::new(29).ok_or("tenant")?;
  let binding_li = vec![EmailBindingSpec {
    binding: Box::from("EMAIL"),
    allow_domain_li: vec![Box::from("example.com")],
    max_send_per_call: 4,
  }];
  Ok(EmailHostAdapter::new(
    StubBackend,
    MemKvStore::new(),
    tenant_id,
    binding_li,
  ))
}

async fn run_raw_reserved_case() -> Result<(), Box<dyn StdError>> {
  let adapter = make_adapter()?;
  let reserved_cases: [(&str, &[u8]); 8] = [
    (
      "bcc",
      b"From: bot@example.com\r\nBcc: hidden@remote.test\r\nTo: v@remote.test\r\n\r\nhi",
    ),
    (
      "resent-from",
      b"From: bot@example.com\r\nResent-From: ceo@evil.example\r\nTo: v@remote.test\r\n\r\nhi",
    ),
    (
      "resent-sender",
      b"From: bot@example.com\r\nResent-Sender: relay@evil.example\r\nTo: v@remote.test\r\n\r\nhi",
    ),
    (
      "delivered-to",
      b"From: bot@example.com\r\nDelivered-To: victim@remote.test\r\n\r\nhi",
    ),
    (
      "dkim-signature",
      b"From: bot@example.com\r\nDKIM-Signature: v=1; a=rsa-sha256\r\n\r\nhi",
    ),
    (
      "arc-seal",
      b"From: bot@example.com\r\nARC-Seal: i=1; a=rsa-sha256\r\n\r\nhi",
    ),
    (
      "envelope-bcc",
      b"From: bot@example.com\r\nX-AnyDB-Envelope-Bcc: hidden@remote.test\r\n\r\nhi",
    ),
    (
      "raw-mime-marker",
      b"From: bot@example.com\r\nX-AnyDB-Raw-Mime: 1\r\n\r\nhi",
    ),
  ];
  for (idx, (label, raw)) in reserved_cases.iter().enumerate() {
    let res = adapter
      .send_email(
        "EMAIL",
        OutboundEmailReq {
          from: Box::from("bot@example.com"),
          to: Box::from("v@remote.test"),
          subject: Box::from(""),
          body: raw.to_vec(),
          header_li: vec![HeaderItem::new(EMAIL_HDR_RAW_MIME, "1")],
        },
        TriggerCtx::new(500 + idx as u64),
      )
      .await;
    assert!(
      matches!(res, Err(WorkerErr::EmailDenied(_))),
      "raw MIME reserved header {label} must be denied: {res:?}"
    );
  }
  assert_eq!(adapter.sent_count("EMAIL"), 0);

  let bcc_raw = adapter
    .send_raw_email(
      "EMAIL",
      "bot@example.com",
      "v@remote.test",
      b"From: bot@example.com\r\nBcc: hidden@remote.test\r\nTo: v@remote.test\r\n\r\nhi".to_vec(),
      TriggerCtx::new(600),
    )
    .await;
  assert!(matches!(bcc_raw, Err(WorkerErr::EmailDenied(_))));
  assert_eq!(adapter.sent_count("EMAIL"), 0);

  let ok = adapter
    .send_email(
      "EMAIL",
      OutboundEmailReq {
        from: Box::from("bot@example.com"),
        to: Box::from("v@remote.test"),
        subject: Box::from(""),
        body: b"From: bot@example.com\r\nTo: v@remote.test\r\nSubject: ok\r\n\r\nhi".to_vec(),
        header_li: vec![HeaderItem::new(EMAIL_HDR_RAW_MIME, "1")],
      },
      TriggerCtx::new(700),
    )
    .await?;
  assert_eq!(ok.accepted, 1);
  Ok(())
}

#[test]
fn gv3_08_raw_mime_reserved_headers_are_denied() -> Result<(), Box<dyn StdError>> {
  block_on(Box::pin(run_raw_reserved_case()))
}
