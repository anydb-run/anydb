//! Integration coverage for `HI1_48`: outbound recipient dedup and validation
//! must stay consistent between `MailEmailBinding` and `anydb_worker_host`.

use core::{
  future::Future,
  hint::spin_loop,
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::error::Error as StdError;

use anydb_mail_core::{CreateAccountReq, DkimKeyring, MailEmailBinding, MailPlane};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_tenant::TriggerCtx;
use anydb_spi_type::TenantId;
use anydb_spi_worker::{
  EMAIL_HDR_ENVELOPE_BCC, EmailBinding, HeaderItem, OutboundEmailReq, WorkerErr,
};
use anydb_worker_host::collect_outbound_recipients as worker_collect_outbound_recipients;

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

fn tenant(raw: u64) -> Result<TenantId, Box<dyn StdError>> {
  TenantId::new(raw).ok_or_else(|| "tenant id must be non-zero".into())
}

fn sample_req() -> OutboundEmailReq {
  OutboundEmailReq {
    from: Box::from("worker@example.test"),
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
  }
}

async fn run_case() -> Result<(), Box<dyn StdError>> {
  let mut plane = MailPlane::new(MemKvStore::new(), MemObjStore::new())?;
  plane = plane.with_dkim_keyring(DkimKeyring::with_key(1, [0x2a_u8; 32]));
  let tid = tenant(41)?;
  let (domain, _) = plane.create_domain(tid, "example.test", 0, 1, 10).await?;
  let domain_id = domain.domain_id;
  plane.verify_domain(tid, domain_id, 11).await?;
  let account = plane
    .create_account(&CreateAccountReq {
      tenant_id: tid,
      domain_id,
      local_part: "worker",
      principal_id: None,
      password: b"pw",
      storage_quota_byte: 1024 * 1024,
      now_ms: 10,
    })
    .await?;
  let account_id = account.account_id;
  let binding = MailEmailBinding::new(plane.clone(), tid, 1);

  let req = sample_req();
  let worker_rcpts = worker_collect_outbound_recipients(&req)?;
  let worker_norm_li: Vec<String> = worker_rcpts.into_iter().map(String::from).collect();
  assert_eq!(
    worker_norm_li,
    vec![
      "alice@example.test".to_owned(),
      "bob@example.test".to_owned(),
      "carol@example.test".to_owned(),
      "dave@example.test".to_owned(),
    ]
  );

  let res = binding
    .send_email("SEND_EMAIL", req, TriggerCtx::new(7))
    .await?;
  let message = plane
    .get_message(tid, account_id, res.message_id)
    .await?
    .ok_or("sent message must be stored")?;
  let mail_norm_li = message.envelope_to_li()?;
  assert_eq!(mail_norm_li, worker_norm_li);

  for bad_to in [
    "ok@example.test, not-a-mailbox",
    "ok@example.test\r\nBcc: injected@example.test",
  ] {
    let bad = OutboundEmailReq {
      from: Box::from("worker@example.test"),
      to: Box::from(bad_to),
      subject: Box::from("bad"),
      body: Vec::new(),
      header_li: Vec::new(),
    };
    assert!(worker_collect_outbound_recipients(&bad).is_err());
    let mail_res = binding
      .send_email("SEND_EMAIL", bad, TriggerCtx::new(8))
      .await;
    assert!(matches!(mail_res, Err(WorkerErr::EmailDenied(_))));
  }
  Ok(())
}

#[test]
fn collect_outbound_recipients_matches_worker_host_dedup_and_validation()
-> Result<(), Box<dyn StdError>> {
  block_on(Box::pin(run_case()))
}
