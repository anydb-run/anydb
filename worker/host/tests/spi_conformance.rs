//! SPI conformance checks against real `anydb_worker_host` adapters.

use core::cell::Cell;

use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_mock_worker::conformance::{verify_email_binding, verify_obj_host};
use anydb_spi_tenant::TriggerCtx;
use anydb_spi_type::TenantId;
use anydb_spi_worker::{
  EmailBinding, EmailBindingSpec, EmailBlobRef, OutboundEmailReq, OutboundEmailRes, WorkerErr,
  WorkerResult,
};
use anydb_worker_host::{EmailHostAdapter, ObjHostAdapter};

struct MockEmailBinding {
  seq: Cell<u64>,
}

impl MockEmailBinding {
  fn new() -> Self {
    Self { seq: Cell::new(0) }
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
    _offset: u64,
    _len: usize,
  ) -> WorkerResult<Vec<u8>> {
    Err(WorkerErr::EmailDenied(Box::from("no inline blob")))
  }
}

#[hio::test]
async fn obj_host_adapter_passes_spi_conformance() {
  let adapter = ObjHostAdapter::new(MemObjStore::new());
  assert_eq!(verify_obj_host(&adapter).await, Ok(()));

  let scoped = ObjHostAdapter::scoped(MemObjStore::new(), "tenant/1", false).expect("scoped");
  assert_eq!(verify_obj_host(&scoped).await, Ok(()));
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
  let adapter = EmailHostAdapter::new(MockEmailBinding::new(), store, tenant_id, binding_li);
  assert_eq!(verify_email_binding(&adapter).await, Ok(()));
}
