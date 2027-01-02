//! DKIM and global-name seeding helpers for `r2l10_05_dynamic_test`.

use anydb_dns_core::{
  GLOBAL_NAME_KIND_MAIL_DOMAIN, GLOBAL_NAME_KIND_MAIL_DOMAIN_ID, seal_dkim_secret,
};
use anydb_dns_server::DkimKeyring;
use anydb_mock_kv::MemKvStore;
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};
use anydb_spi_type::{DatabaseId, EngineId, SchemaId, TenantId, cname_slug};
use anydb_store::KvRelEngine;
use mail_auth_core::{RsaKeyPair, dkim_aad};
use rel_derive::RelTable;

use super::common::TestDkimKeyRow;

#[derive(Debug, Clone, RelTable)]
#[rel_table(
  id = 252,
  name = "global_name",
  pk = ["kind", "engine_id", "name"],
  cdc = "row"
)]
struct TestGlobalNameRow {
  pub kind: u8,
  pub engine_id: u16,
  pub name: String,
  pub tenant_id: u64,
  pub subject_id: u64,
}

pub fn sealed_dkim(
  keyring: &DkimKeyring,
  tenant_id: TenantId,
  domain_id: u64,
  slot: u8,
  generation: u32,
) -> (String, Vec<u8>) {
  let rsa = RsaKeyPair::generate().expect("rsa");
  let dkim_txt = rsa.dkim_txt_value().expect("txt");
  let aad = dkim_aad(tenant_id.get(), domain_id, slot, u64::from(generation), 1);
  let secret = seal_dkim_secret(
    keyring,
    tenant_id.get(),
    0,
    1,
    &aad,
    &rsa.to_pq_bytes().expect("pq"),
  )
  .expect("seal");
  (dkim_txt, secret)
}

pub fn dkim_row(
  domain_id: u64,
  tenant_id: TenantId,
  slot: u8,
  generation: u32,
  enc_secret: Vec<u8>,
  promoted_ms: u64,
) -> TestDkimKeyRow {
  TestDkimKeyRow {
    domain_id,
    slot,
    tenant_id: tenant_id.get(),
    alg: 1,
    generation,
    state: 2,
    enc_key_ver: 1,
    enc_secret,
    promoted_ms,
    retire_until_ms: 0,
  }
}

pub async fn seed_global_mail_domain(
  rel: &KvRelEngine<MemKvStore>,
  tenant_id: TenantId,
  domain_id: u64,
  domain_norm: &str,
) {
  let mut txn = rel
    .begin(
      TenantId::ROOT,
      DatabaseId::new(1),
      SchemaId::new(1),
      TestGlobalNameRow::TABLE,
    )
    .await
    .expect("begin global_name");
  TestGlobalNameRow::put(
    &mut txn,
    &TestGlobalNameRow {
      kind: GLOBAL_NAME_KIND_MAIL_DOMAIN,
      engine_id: EngineId::MAIL.get(),
      name: domain_norm.to_owned(),
      tenant_id: tenant_id.get(),
      subject_id: domain_id,
    },
  )
  .await
  .expect("put global domain name");
  TestGlobalNameRow::put(
    &mut txn,
    &TestGlobalNameRow {
      kind: GLOBAL_NAME_KIND_MAIL_DOMAIN_ID,
      engine_id: EngineId::MAIL.get(),
      name: cname_slug(domain_id),
      tenant_id: tenant_id.get(),
      subject_id: domain_id,
    },
  )
  .await
  .expect("put global domain slug");
  txn.commit().await.expect("commit global_name");
}
