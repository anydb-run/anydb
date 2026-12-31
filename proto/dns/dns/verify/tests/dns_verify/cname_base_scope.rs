//! Regression tests for delegated `mail_cname_base` tenant scope inheritance.

use core::result::Result as CoreResult;

use anydb_dns_verify::VerifyReport;
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn, StaticTable, TableSchema, TenantRow};

use super::*;
use crate::common::{
  FakeLookup, Fixture, TestCnameBaseRow, TestMailDomainRow, TestMailDomainRowKey,
};

fn register_tenant_table(rel: &KvRelEngine<MemKvStore>) {
  const TENANT_SCHEMA: TableSchema = TenantRow::SCHEMA;
  rel.register_static_table(&TENANT_SCHEMA);
  rel.register_table(
    TENANT_SCHEMA
      .to_table_meta()
      .with_db_schema(DatabaseId::new(1), SchemaId::new(1)),
  );
}

async fn put_tenant(fx: &Fixture, tenant_raw: u64, parent_id: u64, ancestor_path: Vec<u64>) {
  let tenant_id = TenantId::new(tenant_raw).expect("tenant id");
  let mut txn = fx
    .rel
    .begin(
      tenant_id,
      DatabaseId::new(1),
      SchemaId::new(1),
      TenantRow::TABLE,
    )
    .await
    .expect("begin tenant");
  TenantRow::put(
    &mut txn,
    &TenantRow {
      tenant_id: tenant_raw,
      parent_id,
      depth: u8::try_from(ancestor_path.len().saturating_sub(1)).unwrap_or(0),
      ancestor_path,
      name: "cust".to_owned(),
      ..TenantRow::default()
    },
  )
  .await
  .expect("put tenant");
  txn.commit().await.expect("commit tenant");
}

async fn put_cname_base(fx: &Fixture, tenant: TenantId, base_id: u64, scope: u8) {
  let mut txn = fx
    .rel
    .begin(
      tenant,
      DatabaseId::new(1),
      SchemaId::new(1),
      TestCnameBaseRow::TABLE,
    )
    .await
    .expect("begin base");
  TestCnameBaseRow::put(
    &mut txn,
    &TestCnameBaseRow {
      base_id,
      tenant_id: tenant.get(),
      base_domain_norm: "base.example".to_owned(),
      scope,
      is_root_ptr_base: false,
      ns_verified: true,
      created_ms: 1,
      updated_ms: 1,
    },
  )
  .await
  .expect("put base");
  txn.commit().await.expect("commit base");
}

async fn delegate_domain(fx: &Fixture, base_id: u64) {
  let mut txn = fx
    .rel
    .begin(
      fx.tenant_id,
      DatabaseId::new(1),
      SchemaId::new(1),
      TestMailDomainRow::TABLE,
    )
    .await
    .expect("begin domain");
  let mut domain = TestMailDomainRow::get(
    &txn,
    &TestMailDomainRowKey {
      tenant_id: fx.tenant_id.get(),
      domain_id: fx.domain_id,
    },
  )
  .await
  .expect("get domain")
  .expect("domain exists");
  domain.cname_base_id = base_id;
  TestMailDomainRow::put(&mut txn, &domain)
    .await
    .expect("put domain");
  txn.commit().await.expect("commit domain");
}

fn delegated_lookup(fx: &Fixture) -> FakeLookup {
  let slug = anydb_spi_type::cname_slug(fx.domain_id);
  let lookup = FakeLookup::new();
  lookup.add_txt("_anydb-verify.example.com", &fx.token_hex);
  let dkim_host = format!("s1.{slug}.dkim.base.example");
  lookup.add_cname("s1._domainkey.example.com", &dkim_host);
  lookup.add_txt(&dkim_host, &fx.dkim_txt);
  lookup.add_cname("b.example.com", &format!("{slug}.rp.base.example"));
  lookup.add_txt("_spf.example.com", "v=spf1 include:_spf.base.example -all");
  lookup.add_txt("_spf.base.example", "v=spf1 ip4:198.51.100.10 -all");
  lookup.add_txt("_dmarc.example.com", "v=DMARC1; p=none");
  lookup.add_mx("example.com", "mx.base.example");
  lookup
}

async fn verify_with(fx: &Fixture, lookup: &FakeLookup) -> CoreResult<VerifyReport, Error> {
  let cfg = VerifyConfig::default().with_dkim_keyring(fx.keyring.clone());
  verify_domain(
    &fx.rel,
    &fx.cols,
    lookup,
    &NoopVerifyEmitter,
    &cfg,
    VerifyReq {
      tenant_id: fx.tenant_id,
      domain_id: fx.domain_id,
      now_ms: 100,
    },
  )
  .await
}

#[test]
fn cname_base_intermediate_ancestor_subtree_scope_is_inherited() {
  block_on(Box::pin(async {
    let fx = fixture().await;
    register_tenant_table(&fx.rel);
    let cust = fx.tenant_id.get();
    put_tenant(&fx, cust, 5, vec![1, 5, cust]).await;
    let reseller = TenantId::new(5).expect("reseller");
    put_cname_base(&fx, reseller, 5, 1).await;
    delegate_domain(&fx, 5).await;
    let lookup = delegated_lookup(&fx);
    let report = verify_with(&fx, &lookup).await.expect("subtree verify");
    assert_eq!(report.check.send_verify_state, VERIFY_VERIFIED);
    assert_eq!(report.check.recv_verify_state, VERIFY_VERIFIED);
    assert!(report.check.dkim_s1_ok);
    assert!(report.check.rp_ok);
    assert!(report.check.spf_ok);
  }));
}

#[test]
fn cname_base_intermediate_ancestor_private_scope_fails_closed() {
  block_on(Box::pin(async {
    let fx = fixture().await;
    register_tenant_table(&fx.rel);
    let cust = fx.tenant_id.get();
    put_tenant(&fx, cust, 5, vec![1, 5, cust]).await;
    let reseller = TenantId::new(5).expect("reseller");
    put_cname_base(&fx, reseller, 5, 2).await;
    delegate_domain(&fx, 5).await;
    let lookup = delegated_lookup(&fx);
    let err = verify_with(&fx, &lookup)
      .await
      .expect_err("private base must not be inherited");
    assert!(matches!(
      err,
      Error::Config("missing delegated mail_cname_base")
    ));
  }));
}

#[test]
fn cname_base_missing_delegated_row_fails_closed() {
  block_on(Box::pin(async {
    let fx = fixture().await;
    delegate_domain(&fx, 7).await;
    let lookup = delegated_lookup(&fx);
    let err = verify_with(&fx, &lookup)
      .await
      .expect_err("missing base must fail closed");
    assert!(matches!(
      err,
      Error::Config("missing delegated mail_cname_base")
    ));
  }));
}
