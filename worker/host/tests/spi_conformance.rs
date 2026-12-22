//! SPI conformance checks against real `anydb_worker_host` adapters.

use anydb_mail_core::{CreateAccountReq, MailPlane};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_mock_worker::conformance::{verify_email_binding, verify_obj_host};
use anydb_spi_type::TenantId;
use anydb_spi_worker::EmailBindingSpec;
use anydb_worker_host::{EmailHostAdapter, ObjHostAdapter};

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
  let obj = MemObjStore::new();
  let plane = MailPlane::new(store, obj.clone()).expect("plane");
  let tenant_id = TenantId::new(1).expect("tenant");
  let pool = plane
    .create_ip_pool(TenantId::ROOT, "default", true, true, 1)
    .await
    .expect("pool");
  let (domain, _) = plane
    .create_domain(tenant_id, "example.invalid", 1, pool.pool_id, 2)
    .await
    .expect("domain");
  plane
    .verify_domain(tenant_id, domain.domain_id, 3)
    .await
    .expect("verify");
  plane
    .create_account(&CreateAccountReq {
      tenant_id,
      domain_id: domain.domain_id,
      local_part: "sender",
      password: b"secret",
      principal_id: None,
      storage_quota_byte: 16 * 1024 * 1024,
      now_ms: 4,
    })
    .await
    .expect("account");
  let binding_li = vec![EmailBindingSpec {
    binding: Box::from("EMAIL"),
    allow_domain_li: vec![Box::from("example.invalid")],
    max_send_per_call: 2,
  }];
  let adapter = EmailHostAdapter::new(plane, obj, binding_li);
  assert_eq!(verify_email_binding(&adapter).await, Ok(()));
}
