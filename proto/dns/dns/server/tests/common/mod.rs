//! Shared mail-table fixtures for DNS server integration tests.

use core::{
  future::Future,
  hint::spin_loop,
  net::SocketAddr,
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_dns_core::{
  GLOBAL_NAME_KIND_MAIL_DOMAIN, GLOBAL_NAME_KIND_MAIL_DOMAIN_ID, register_dns_schemas,
};
use anydb_dns_server::DkimKeyring;
use anydb_mock_kv::MemKvStore;
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn, StaticTable, TableSchema};
use anydb_spi_type::{DatabaseId, EngineId, SchemaId, TenantId, cname_slug};
use anydb_store::KvRelEngine;
use dns_wire::QType;
use hio_dns::DnsQuery;
use mail_auth_core::RsaKeyPair;
use rel_derive::RelTable;

#[derive(Debug, Clone, RelTable)]
#[rel_table(
  id = 32,
  name = "mail_domain",
  shard_by = "tenant_id",
  pk = "domain_id",
  cdc = "row"
)]
pub struct TestMailDomainRow {
  pub domain_id: u64,
  pub tenant_id: u64,
  pub domain_norm: String,
  pub cname_base_id: u64,
  pub verify_token: Vec<u8>,
  pub ipv4_pool_id: u64,
  pub preferred_host_id: Option<u64>,
  pub user_send_enabled: bool,
  pub user_recv_enabled: bool,
  pub daily_send_quota: u32,
  pub created_ms: u64,
  pub updated_ms: u64,
}

#[derive(Debug, Clone, RelTable)]
#[rel_table(
  id = 34,
  name = "mail_dkim_key",
  shard_by = "tenant_id",
  pk = ["domain_id", "slot"],
  cdc = "none"
)]
pub struct TestDkimKeyRow {
  pub domain_id: u64,
  pub slot: u8,
  pub tenant_id: u64,
  pub alg: u8,
  pub generation: u32,
  pub state: u8,
  pub enc_key_ver: u8,
  pub enc_secret: Vec<u8>,
  pub promoted_ms: u64,
  pub retire_until_ms: u64,
}

#[derive(Debug, Clone, RelTable)]
#[rel_table(
  id = 40,
  name = "mail_host_ip",
  shard_by = "tenant_id",
  pk = "host_id",
  cdc = "row"
)]
pub struct TestHostIpRow {
  pub host_id: u64,
  pub tenant_id: u64,
  pub host_name: String,
  pub role_mask: u16,
  pub ipv4_raw: Vec<u8>,
  pub v6_prefix: Option<Vec<u8>>,
  pub v6_ptr_delegated: bool,
  pub weight: u16,
  pub reported_ms: u64,
}

#[derive(Debug, Clone, RelTable)]
#[rel_table(
  id = 18,
  name = "mail_cname_base",
  shard_by = "tenant_id",
  pk = "base_id",
  cdc = "row"
)]
pub struct TestCnameBaseRow {
  pub base_id: u64,
  pub tenant_id: u64,
  pub base_domain_norm: String,
  pub scope: u8,
  pub is_root_ptr_base: bool,
  pub ns_verified: bool,
  pub created_ms: u64,
  pub updated_ms: u64,
}

#[derive(Debug, Clone, RelTable)]
#[rel_table(
  id = 252,
  name = "global_name",
  pk = ["kind", "engine_id", "name"],
  cdc = "row"
)]
pub struct TestGlobalNameRow {
  pub kind: u8,
  pub engine_id: u16,
  pub name: String,
  pub tenant_id: u64,
  pub subject_id: u64,
}

pub fn block_on<F: Future>(fut: F) -> F::Output {
  let mut fut = pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
    spin_loop();
  }
}

pub fn query<'a>(name: &'a str, qtype: QType) -> DnsQuery<'a> {
  DnsQuery {
    name_norm: name,
    qname_raw: name,
    qtype,
    client: SocketAddr::from(([127, 0, 0, 1], 5300)),
    is_tcp: false,
  }
}

pub fn register_mail_schemas(rel: &KvRelEngine<MemKvStore>, include_cname_base: bool) {
  register_dns_schemas(rel);
  const MAIL_DOMAIN_SCHEMA: TableSchema = TestMailDomainRow::SCHEMA;
  const DKIM_KEY_SCHEMA: TableSchema = TestDkimKeyRow::SCHEMA;
  const HOST_IP_SCHEMA: TableSchema = TestHostIpRow::SCHEMA;
  const CNAME_BASE_SCHEMA: TableSchema = TestCnameBaseRow::SCHEMA;
  let schema_li: [&'static TableSchema; 4] = [
    &MAIL_DOMAIN_SCHEMA,
    &DKIM_KEY_SCHEMA,
    &HOST_IP_SCHEMA,
    &CNAME_BASE_SCHEMA,
  ];
  let cnt = if include_cname_base { 4 } else { 3 };
  for schema in schema_li.iter().take(cnt) {
    rel.register_static_table(schema);
    rel.register_table(
      schema
        .to_table_meta()
        .with_db_schema(DatabaseId::new(1), SchemaId::new(1)),
    );
  }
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
  let aad = mail_auth_core::dkim_aad(tenant_id.get(), domain_id, slot, u64::from(generation), 1);
  let secret = mail_auth_core::seal_dkim_secret(keyring, 1, &aad, &rsa.to_pq_bytes().expect("pq"))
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
