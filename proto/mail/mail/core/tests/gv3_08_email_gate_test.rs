//! GV3_08 send gate and raw MIME reserved header coverage for `MailEmailBinding`.

use core::{
  future::Future,
  hint::spin_loop,
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::error::Error as StdError;

use anydb_mail_core::{
  CreateAccountReq, DkimKeyring, DomainCheckRecord, MailEmailBinding, MailPlane, VERIFY_DEGRADED,
  VERIFY_EXPIRED, VERIFY_PENDING, VERIFY_VERIFIED,
};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};
use anydb_spi_tenant::TriggerCtx;
use anydb_spi_type::{DatabaseId, SchemaId, TenantId};
use anydb_spi_worker::{EMAIL_HDR_RAW_MIME, EmailBinding, HeaderItem, OutboundEmailReq, WorkerErr};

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

fn plain_req() -> OutboundEmailReq {
  OutboundEmailReq {
    from: Box::from("bot@gate.example"),
    to: Box::from("rcpt@remote.test"),
    subject: Box::from("gate"),
    body: b"gate body".to_vec(),
    header_li: Vec::new(),
  }
}

fn raw_req(raw_eml: &[u8]) -> OutboundEmailReq {
  OutboundEmailReq {
    from: Box::from("bot@gate.example"),
    to: Box::from("rcpt@remote.test"),
    subject: Box::from(""),
    body: raw_eml.to_vec(),
    header_li: vec![HeaderItem::new(EMAIL_HDR_RAW_MIME, "1")],
  }
}

async fn set_send_gate(
  plane: &MailPlane<MemKvStore, MemObjStore>,
  tid: TenantId,
  domain_id: u64,
  state: u8,
  gate_ok: bool,
) -> Result<(), Box<dyn StdError>> {
  let mut check = plane
    .get_domain_check(tid, domain_id)
    .await?
    .ok_or("domain check must exist")?;
  check.send_verify_state = state;
  check.send_gate_ok = gate_ok;
  plane.put_check(tid, &check).await?;
  Ok(())
}

async fn remove_domain_check(
  plane: &MailPlane<MemKvStore, MemObjStore>,
  tid: TenantId,
  domain_id: u64,
) -> Result<(), Box<dyn StdError>> {
  let check = plane
    .get_domain_check(tid, domain_id)
    .await?
    .ok_or("domain check must exist")?;
  let mut txn = plane
    .rel()
    .begin(
      tid,
      DatabaseId::new(1),
      SchemaId::new(1),
      DomainCheckRecord::TABLE,
    )
    .await?;
  DomainCheckRecord::remove(&mut txn, &check.key()).await?;
  txn.commit().await?;
  Ok(())
}

async fn setup() -> Result<
  (
    MailPlane<MemKvStore, MemObjStore>,
    MailEmailBinding<MemKvStore, MemObjStore>,
    TenantId,
    u64,
  ),
  Box<dyn StdError>,
> {
  let plane = MailPlane::new(MemKvStore::new(), MemObjStore::new())?
    .with_dkim_keyring(DkimKeyring::with_key(1, [0x3c_u8; 32]));
  let tid = tenant(71)?;
  let (domain, _) = plane.create_domain(tid, "gate.example", 0, 1, 10).await?;
  plane
    .create_account(&CreateAccountReq {
      tenant_id: tid,
      domain_id: domain.domain_id,
      local_part: "bot",
      principal_id: None,
      password: b"pw",
      storage_quota_byte: 1024 * 1024,
      now_ms: 10,
    })
    .await?;
  let binding = MailEmailBinding::new(plane.clone(), tid, 1);
  Ok((plane, binding, tid, domain.domain_id))
}

async fn run_send_gate_case() -> Result<(), Box<dyn StdError>> {
  let (plane, binding, tid, domain_id) = setup().await?;
  plane.verify_domain(tid, domain_id, 11).await?;

  let plain_ok = binding
    .send_email("MAIL", plain_req(), TriggerCtx::new(1))
    .await?;
  assert_eq!(plain_ok.accepted, 1);
  let raw_body = b"From: bot@gate.example\r\nTo: rcpt@remote.test\r\nSubject: raw\r\n\r\nraw body";
  let raw_ok = binding
    .send_email("MAIL", raw_req(raw_body), TriggerCtx::new(2))
    .await?;
  assert_eq!(raw_ok.accepted, 1);

  set_send_gate(&plane, tid, domain_id, VERIFY_DEGRADED, true).await?;
  let degraded_plain = binding
    .send_email("MAIL", plain_req(), TriggerCtx::new(3))
    .await?;
  assert_eq!(degraded_plain.accepted, 1);
  let degraded_raw = binding
    .send_email("MAIL", raw_req(raw_body), TriggerCtx::new(4))
    .await?;
  assert_eq!(degraded_raw.accepted, 1);

  let denied_states: [(u8, bool); 4] = [
    (VERIFY_PENDING, true),
    (VERIFY_EXPIRED, true),
    (VERIFY_VERIFIED, false),
    (VERIFY_DEGRADED, false),
  ];
  for (idx, (state, gate_ok)) in denied_states.into_iter().enumerate() {
    set_send_gate(&plane, tid, domain_id, state, gate_ok).await?;
    let trace_base = 100 + (idx as u64) * 2;
    let plain = binding
      .send_email("MAIL", plain_req(), TriggerCtx::new(trace_base))
      .await;
    assert!(
      matches!(plain, Err(WorkerErr::EmailDenied(_))),
      "state {state} gate_ok {gate_ok} must deny plain send: {plain:?}"
    );
    let raw = binding
      .send_email("MAIL", raw_req(raw_body), TriggerCtx::new(trace_base + 1))
      .await;
    assert!(
      matches!(raw, Err(WorkerErr::EmailDenied(_))),
      "state {state} gate_ok {gate_ok} must deny raw MIME send: {raw:?}"
    );
  }

  remove_domain_check(&plane, tid, domain_id).await?;
  assert!(plane.get_domain_check(tid, domain_id).await?.is_none());
  let missing_plain = binding
    .send_email("MAIL", plain_req(), TriggerCtx::new(200))
    .await;
  assert!(matches!(missing_plain, Err(WorkerErr::EmailDenied(_))));
  let missing_raw = binding
    .send_email("MAIL", raw_req(raw_body), TriggerCtx::new(201))
    .await;
  assert!(matches!(missing_raw, Err(WorkerErr::EmailDenied(_))));
  Ok(())
}

#[test]
fn gv3_08_send_gate_requires_ready_domain_check() -> Result<(), Box<dyn StdError>> {
  block_on(Box::pin(run_send_gate_case()))
}

async fn run_reserved_header_case() -> Result<(), Box<dyn StdError>> {
  let (plane, binding, tid, domain_id) = setup().await?;
  plane.verify_domain(tid, domain_id, 11).await?;

  let reserved_cases: [(&str, &[u8]); 5] = [
    (
      "bcc",
      b"From: bot@gate.example\r\nBcc: hidden@remote.test\r\nTo: rcpt@remote.test\r\n\r\nbody",
    ),
    (
      "resent-from",
      b"From: bot@gate.example\r\nResent-From: ceo@evil.example\r\nTo: rcpt@remote.test\r\n\r\nbody",
    ),
    (
      "resent-sender",
      b"From: bot@gate.example\r\nResent-Sender: relay@evil.example\r\nTo: rcpt@remote.test\r\n\r\nbody",
    ),
    (
      "x-anydb-loop",
      b"From: bot@gate.example\r\nX-AnyDB-Loop: 1\r\nTo: rcpt@remote.test\r\n\r\nbody",
    ),
    (
      "dkim-signature",
      b"From: bot@gate.example\r\nDKIM-Signature: v=1\r\nTo: rcpt@remote.test\r\n\r\nbody",
    ),
  ];
  for (idx, (label, raw)) in reserved_cases.iter().enumerate() {
    let res = binding
      .send_email("MAIL", raw_req(raw), TriggerCtx::new(300 + idx as u64))
      .await;
    assert!(
      matches!(res, Err(WorkerErr::EmailDenied(_))),
      "raw MIME reserved header {label} must be denied: {res:?}"
    );
  }
  let ok = binding
    .send_email(
      "MAIL",
      raw_req(b"From: bot@gate.example\r\nTo: rcpt@remote.test\r\nSubject: ok\r\n\r\nbody"),
      TriggerCtx::new(400),
    )
    .await?;
  assert_eq!(ok.accepted, 1);
  Ok(())
}

#[test]
fn gv3_08_raw_mime_reserved_headers_are_denied() -> Result<(), Box<dyn StdError>> {
  block_on(Box::pin(run_reserved_header_case()))
}
