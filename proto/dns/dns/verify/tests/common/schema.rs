use core::{
  future::Future,
  hint::spin_loop,
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_rel_sys::GLOBAL_NAME_SCHEMA;
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{StaticTable, TableSchema, TenantRow};
use anydb_spi_type::{DatabaseId, SchemaId};
use anydb_store::KvRelEngine;
use rel_derive::RelTable;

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
  pub bind_mode: u8,
  pub dns_manage_mode: u8,
  pub default_forward_base_id: u64,
  pub daily_send_quota: u32,
  pub created_ms: u64,
  pub updated_ms: u64,
}

#[derive(Debug, Clone, RelTable)]
#[rel_table(
  id = 33,
  name = "mail_domain_check",
  shard_by = "tenant_id",
  pk = "domain_id",
  cdc = "none"
)]
pub struct TestDomainCheckRow {
  pub domain_id: u64,
  pub tenant_id: u64,
  pub recv_verify_state: u8,
  pub recv_gate_ok: bool,
  pub recv_fail_cnt: u16,
  pub recv_grace_until_ms: u64,
  pub send_verify_state: u8,
  pub send_gate_ok: bool,
  pub send_fail_cnt: u16,
  pub send_grace_until_ms: u64,
  pub ownership_ok: bool,
  pub dkim_s1_ok: bool,
  pub dkim_s2_ok: bool,
  pub rp_ok: bool,
  pub spf_ok: bool,
  pub dmarc_ok: bool,
  pub mx_ok: bool,
  pub spf_lookup_cnt: u8,
  pub next_check_ms: u64,
  pub last_check_code: u16,
  pub last_check_ms: u64,
  pub manual_window_start_ms: u64,
  pub manual_refresh_cnt: u16,
  pub last_manual_refresh_ms: u64,
  pub followup_remaining: u8,
  pub pending_since_ms: u64,
  pub last_trigger_kind: u8,
  pub last_err_detail: String,
  pub lease_owner: u64,
  pub lease_until_ms: u64,
}

#[derive(Debug, Clone, RelTable)]
#[rel_table(
  id = 57,
  name = "mail_verify_queue",
  shard_by = "bucket_id",
  pk = ["due_ms", "tenant_id", "domain_id"],
  cdc = "none"
)]
pub struct TestVerifyQueueRow {
  pub bucket_id: u8,
  pub due_ms: u64,
  pub tenant_id: u64,
  pub domain_id: u64,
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
  id = 41,
  name = "mail_host_health",
  shard_by = "tenant_id",
  pk = "host_id",
  cdc = "row"
)]
pub struct TestHostHealthRow {
  pub host_id: u64,
  pub tenant_id: u64,
  pub health_state: u8,
  pub v6_egress_ok: bool,
  pub v6_ptr_ready: bool,
  pub last_heartbeat_ms: u64,
  pub last_self_check_ms: u64,
  pub last_ptr_check_ms: u64,
}

pub fn register_test_mail_schemas<S: KvStore + Clone>(engine: &KvRelEngine<S>) {
  const TENANT_SCHEMA: TableSchema = TenantRow::SCHEMA;
  const CNAME_BASE_SCHEMA: TableSchema = TestCnameBaseRow::SCHEMA;
  const MAIL_DOMAIN_SCHEMA: TableSchema = TestMailDomainRow::SCHEMA;
  const DOMAIN_CHECK_SCHEMA: TableSchema = TestDomainCheckRow::SCHEMA;
  const DKIM_KEY_SCHEMA: TableSchema = TestDkimKeyRow::SCHEMA;
  const HOST_IP_SCHEMA: TableSchema = TestHostIpRow::SCHEMA;
  const HOST_HEALTH_SCHEMA: TableSchema = TestHostHealthRow::SCHEMA;
  const VERIFY_QUEUE_SCHEMA: TableSchema = TestVerifyQueueRow::SCHEMA;
  let schema_li: [&'static TableSchema; 9] = [
    &TENANT_SCHEMA,
    &GLOBAL_NAME_SCHEMA,
    &CNAME_BASE_SCHEMA,
    &MAIL_DOMAIN_SCHEMA,
    &DOMAIN_CHECK_SCHEMA,
    &DKIM_KEY_SCHEMA,
    &HOST_IP_SCHEMA,
    &HOST_HEALTH_SCHEMA,
    &VERIFY_QUEUE_SCHEMA,
  ];
  for schema in schema_li {
    engine.register_static_table(schema);
    engine.register_table(
      schema
        .to_table_meta()
        .with_db_schema(DatabaseId::new(1), SchemaId::new(1)),
    );
  }
}
