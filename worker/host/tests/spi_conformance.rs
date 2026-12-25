//! SPI conformance checks against real `anydb_worker_host` adapters.

use core::cell::Cell;
use std::rc::Rc;

use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_mock_worker::{
  NoopEmailBinding, NoopObjHost, NoopWorkerHost,
  conformance::{
    verify_email_binding_allow, verify_email_binding_reject, verify_fetch_host_reject,
    verify_obj_host_allow, verify_obj_host_reject,
  },
};
use anydb_spi_tenant::TriggerCtx;
use anydb_spi_type::TenantId;
use anydb_spi_worker::{
  EmailBinding, EmailBindingSpec, EmailBlobRef, OutboundEmailReq, OutboundEmailRes, WorkerErr,
  WorkerResult,
};
use anydb_worker_host::{EmailHostAdapter, ObjHostAdapter};

struct MockEmailBinding {
  seq: Cell<u64>,
  account_calls: Rc<Cell<usize>>,
}

impl MockEmailBinding {
  fn new(account_calls: Rc<Cell<usize>>) -> Self {
    Self {
      seq: Cell::new(0),
      account_calls,
    }
  }
}

impl EmailBinding for MockEmailBinding {
  async fn send_email(
    &self,
    _binding: &str,
    req: OutboundEmailReq,
    _ctx: TriggerCtx,
  ) -> WorkerResult<OutboundEmailRes> {
    let next = self.seq.get().saturating_add(1);
    self.seq.set(next);
    let accepted = u32::try_from(
      req
        .to
        .split(',')
        .map(str::trim)
        .filter(|addr| !addr.is_empty())
        .count(),
    )
    .unwrap_or(u32::MAX);
    Ok(OutboundEmailRes {
      message_id: next,
      outbox_id: next,
      accepted,
    })
  }

  async fn read_email_raw(
    &self,
    _blob: &EmailBlobRef,
    offset: u64,
    len: usize,
  ) -> WorkerResult<Vec<u8>> {
    let raw = b"hello";
    let start =
      usize::try_from(offset).map_err(|_| WorkerErr::EmailDenied(Box::from("bad offset")))?;
    let end = start
      .checked_add(len)
      .filter(|&end| end <= raw.len())
      .ok_or_else(|| WorkerErr::EmailDenied(Box::from("range outside raw")))?;
    Ok(raw[start..end].to_vec())
  }

  async fn create_account(&self, _tenant_id: TenantId, _address: &str) -> WorkerResult<u64> {
    let calls = self.account_calls.get().saturating_add(1);
    self.account_calls.set(calls);
    Ok(700 + u64::try_from(calls).unwrap_or(0))
  }
}

#[hio::test]
async fn obj_host_adapter_passes_spi_conformance() {
  let adapter = ObjHostAdapter::new(MemObjStore::new());
  assert_eq!(verify_obj_host_allow(&adapter).await, Ok(()));
  let reject_err = verify_obj_host_reject(&adapter)
    .await
    .expect_err("allow-mode adapter must fail reject conformance");
  assert!(reject_err.contains("ObjHost::put"));

  let scoped = ObjHostAdapter::scoped(MemObjStore::new(), "tenant/1", false).expect("scoped");
  assert_eq!(verify_obj_host_allow(&scoped).await, Ok(()));

  assert_eq!(verify_obj_host_reject(&NoopObjHost).await, Ok(()));
  let noop_err = verify_obj_host_allow(&NoopObjHost)
    .await
    .expect_err("NoopObjHost must fail allow conformance");
  assert!(noop_err.contains("allow-mode ObjHost::put failed"));
  assert_eq!(verify_fetch_host_reject(&NoopWorkerHost).await, Ok(()));
}

#[hio::test]
async fn email_host_adapter_passes_spi_conformance() {
  let store = MemKvStore::new();
  let tenant_id = TenantId::new(1).expect("tenant");
  let binding_li = vec![EmailBindingSpec {
    binding: Box::from("EMAIL"),
    allow_domain_li: vec![Box::from("example.invalid")],
    max_send_per_call: 2,
  }];
  let allow_calls = Rc::new(Cell::new(0));
  let adapter = EmailHostAdapter::new(
    MockEmailBinding::new(Rc::clone(&allow_calls)),
    store.clone(),
    tenant_id,
    binding_li,
  );
  assert_eq!(verify_email_binding_allow(&adapter).await, Ok(()));
  assert_eq!(allow_calls.get(), 1);
  let reject_err = verify_email_binding_reject(&adapter)
    .await
    .expect_err("allow-mode email adapter must fail reject conformance");
  assert!(reject_err.contains("send_email must return WorkerErr::EmailDenied"));

  // Cross-tenant and disallowed-domain create_account must fail without calling inner backend.
  let denied_calls = Rc::new(Cell::new(0));
  let policy_adapter = EmailHostAdapter::new(
    MockEmailBinding::new(Rc::clone(&denied_calls)),
    store.clone(),
    tenant_id,
    vec![EmailBindingSpec {
      binding: Box::from("EMAIL"),
      allow_domain_li: vec![Box::from("example.invalid")],
      max_send_per_call: 2,
    }],
  );
  let other_tenant = TenantId::new(2).expect("other tenant");
  assert!(matches!(
    policy_adapter
      .create_account(other_tenant, "user@example.invalid")
      .await,
    Err(WorkerErr::EmailDenied(_))
  ));
  assert!(matches!(
    policy_adapter
      .create_account(tenant_id, "user@evil.invalid")
      .await,
    Err(WorkerErr::EmailDenied(_))
  ));
  assert_eq!(denied_calls.get(), 0);

  let exact_id = policy_adapter
    .create_account(tenant_id, "ok@example.invalid")
    .await
    .expect("allowed account");
  assert_eq!(exact_id, 701);
  assert_eq!(denied_calls.get(), 1);

  // Empty binding list rejects all operations cleanly and verifies reject conformance.
  let reject_calls = Rc::new(Cell::new(0));
  let reject_adapter = EmailHostAdapter::new(
    MockEmailBinding::new(Rc::clone(&reject_calls)),
    store,
    tenant_id,
    Vec::new(),
  );
  assert_eq!(verify_email_binding_reject(&reject_adapter).await, Ok(()));
  assert_eq!(reject_calls.get(), 0);
  assert_eq!(verify_email_binding_reject(&NoopEmailBinding).await, Ok(()));
  let noop_err = verify_email_binding_allow(&NoopEmailBinding)
    .await
    .expect_err("NoopEmailBinding must fail allow conformance");
  assert!(noop_err.contains("allow-mode send_email failed"));
}
