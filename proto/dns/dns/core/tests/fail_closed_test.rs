//! Regression tests for fail-closed `lookup_mail_domain_tenant` validation.

use core::{
  future::Future,
  hint::spin_loop,
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_dns_core::{
  CnameBaseScope, GLOBAL_NAME_KIND_MAIL_DOMAIN, GLOBAL_NAME_KIND_MAIL_DOMAIN_ID,
  lookup_mail_domain_tenant, register_dns_schemas, scope_allowed,
};
use anydb_mock_kv::MemKvStore;
use anydb_rel_sys::GlobalNameRow;
use anydb_spi_rel::{RelErr, RelRow, RelStaticTable, RelTxn};
use anydb_spi_type::{DatabaseId, EngineId, SchemaId, TenantId, cname_slug};
use anydb_store::KvRelEngine;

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
fn lookup_mail_domain_tenant_fails_closed_when_global_name_unregistered() {
  block_on(Box::pin(async {
    let rel = KvRelEngine::new(MemKvStore::new());
    let err = lookup_mail_domain_tenant(&rel, 42, "example.com")
      .await
      .expect_err("unregistered global_name must return Err");
    assert!(matches!(err, RelErr::Internal(_)));
  }));
}

#[test]
fn lookup_mail_domain_tenant_rejects_zero_tenant_id_on_slug_and_name() {
  block_on(Box::pin(async {
    let rel = KvRelEngine::new(MemKvStore::new());
    register_dns_schemas(&rel);

    // Absent domain returns Ok(None).
    assert_eq!(
      lookup_mail_domain_tenant(&rel, 100, "missing.example")
        .await
        .expect("missing domain"),
      None
    );

    // Corrupt GlobalNameRow with tenant_id == 0 on slug key must return Err.
    let mut txn = rel
      .begin(
        TenantId::ROOT,
        DatabaseId::new(1),
        SchemaId::new(1),
        GlobalNameRow::TABLE,
      )
      .await
      .expect("begin slug");
    GlobalNameRow::put(
      &mut txn,
      &GlobalNameRow {
        kind: GLOBAL_NAME_KIND_MAIL_DOMAIN_ID,
        engine_id: EngineId::MAIL.get(),
        name: cname_slug(101),
        tenant_id: 0,
        subject_id: 101,
      },
    )
    .await
    .expect("put zero-tenant slug");
    txn.commit().await.expect("commit slug");

    let slug_err = lookup_mail_domain_tenant(&rel, 101, "zero-slug.example")
      .await
      .expect_err("zero tenant_id on slug key must return Err");
    assert!(matches!(slug_err, RelErr::TypeMismatch(_)));

    // Corrupt GlobalNameRow with tenant_id == 0 on domain_norm key must return Err.
    let mut txn = rel
      .begin(
        TenantId::ROOT,
        DatabaseId::new(1),
        SchemaId::new(1),
        GlobalNameRow::TABLE,
      )
      .await
      .expect("begin name");
    GlobalNameRow::put(
      &mut txn,
      &GlobalNameRow {
        kind: GLOBAL_NAME_KIND_MAIL_DOMAIN,
        engine_id: EngineId::MAIL.get(),
        name: "zero-name.example".to_owned(),
        tenant_id: 0,
        subject_id: 102,
      },
    )
    .await
    .expect("put zero-tenant name");
    txn.commit().await.expect("commit name");

    let name_err = lookup_mail_domain_tenant(&rel, 102, "zero-name.example")
      .await
      .expect_err("zero tenant_id on name key must return Err");
    assert!(matches!(name_err, RelErr::TypeMismatch(_)));

    // Valid non-zero tenant resolves cleanly.
    let valid_tenant = TenantId::new(7).expect("tenant");
    let mut txn = rel
      .begin(
        TenantId::ROOT,
        DatabaseId::new(1),
        SchemaId::new(1),
        GlobalNameRow::TABLE,
      )
      .await
      .expect("begin valid");
    GlobalNameRow::put(
      &mut txn,
      &GlobalNameRow {
        kind: GLOBAL_NAME_KIND_MAIL_DOMAIN_ID,
        engine_id: EngineId::MAIL.get(),
        name: cname_slug(103),
        tenant_id: valid_tenant.get(),
        subject_id: 103,
      },
    )
    .await
    .expect("put valid");
    txn.commit().await.expect("commit valid");

    assert_eq!(
      lookup_mail_domain_tenant(&rel, 103, "valid.example")
        .await
        .expect("valid tenant"),
      Some(valid_tenant)
    );
  }));
}

#[test]
fn gv10_36_scope_allowed_fails_closed_on_unknown_scope() {
  let owner = TenantId::new(10).expect("owner");
  let zone = TenantId::new(20).expect("zone");
  for bad in [3_u8, 4, 128, u8::MAX] {
    assert!(CnameBaseScope::try_from(bad).is_err());
    assert!(!scope_allowed(bad, owner, owner, Some(zone), true));
    assert!(!scope_allowed(
      bad,
      TenantId::ROOT,
      owner,
      Some(zone),
      false
    ));
    assert!(!scope_allowed(bad, zone, owner, Some(zone), true));
  }
  assert!(scope_allowed(1, owner, owner, Some(zone), true));
  assert!(scope_allowed(1, zone, owner, Some(zone), true));
  assert!(!scope_allowed(2, zone, owner, Some(zone), true));
}
