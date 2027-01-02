//! Shared mail-table fixtures for DNS server integration tests.

use core::{future::Future, net::SocketAddr};
use std::rc::Rc;

use anydb_dns_core::register_dns_schemas;
use anydb_mock_kv::MemKvStore;
use anydb_spi_rel::{StaticTable, TableSchema};
use anydb_spi_type::{DatabaseId, SchemaId};
use anydb_store::KvRelEngine;
use dns_wire::QType;
use hio_dns::DnsQuery;
use hio_exec::Executor;
use hio_mock::MockDriver;
use hio_trait::DriverCfg;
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
  pub enc_key_ver: u32,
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

pub fn block_on<F: Future>(fut: F) -> F::Output {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("driver");
  let exec: Executor<MockDriver, Rc<MockDriver>> = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(fut)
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
