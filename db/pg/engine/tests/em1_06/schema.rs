//! Static `RelTable` mirror descriptors matching `anydb_mail_core` schemas for PG engine tests.

use std::error;

use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_mock_tenant::MockTenantPlane;
use anydb_pg_engine::EngineCtx;
use anydb_rel_sys::TenantRow;
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn, StaticTable, TableSchema};
use anydb_spi_tenant::{TenantMeta, TenantPlaneSpi};
use anydb_spi_type::{DatabaseId, SchemaId, TenantId};
use rel_derive::RelTable;

/// Persists the tenant metadata row into the relational catalog after `engine.seed`.
pub(super) async fn seed_mock_tenant_row<B, P>(
  engine: &EngineCtx<B, P>,
  meta: &TenantMeta,
  created_ms: u64,
) -> Result<(), Box<dyn error::Error>>
where
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
{
  let tid = TenantId::new(meta.tenant_id).ok_or("invalid tenant id")?;
  let mut txn = engine
    .rel_catalog()
    .begin(tid, DatabaseId::new(0), SchemaId::new(0), TenantRow::TABLE)
    .await?;
  TenantRow::put(
    &mut txn,
    &TenantRow {
      tenant_id: meta.tenant_id,
      parent_id: meta.parent_id,
      depth: u8::try_from(meta.ancestor_li.len().saturating_sub(1))?,
      ancestor_path: meta.ancestor_li.clone(),
      name: meta.name.clone(),
      route_slug: meta.route_slug.clone(),
      engine_mask: meta.engine_mask,
      timeout_ceiling: meta.timeout_ceiling,
      epoch: meta.epoch,
      created_ms,
      updated_ms: created_ms,
      ..TenantRow::default()
    },
  )
  .await?;
  txn.commit().await?;
  Ok(())
}

const _: () = {
  let _ = seed_mock_tenant_row::<ScopedMemKvStore, MockTenantPlane>;
};

#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(id = 249, name = "mail_alloc", pk = "category", cdc = "none")]
pub(super) struct TestMailAllocRow {
  pub category: u8,
  pub next_id: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 18,
  name = "mail_cname_base",
  shard_by = "tenant_id",
  pk = "base_id",
  cdc = "row",
  write_policy = "control_plane_only"
)]
pub(super) struct TestCnameBaseRow {
  pub base_id: u64,
  pub tenant_id: u64,
  pub base_domain_norm: String,
  pub scope: u8,
  pub is_root_ptr_base: bool,
  pub ns_verified: bool,
  pub created_ms: u64,
  pub updated_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 32,
  name = "mail_domain",
  shard_by = "tenant_id",
  pk = "domain_id",
  cdc = "row",
  write_policy = "control_plane_only"
)]
#[rel_index(
  id = 1,
  name = "idx_mail_domain_tenant_name",
  cols = ["tenant_id", "domain_norm"],
  unique = true
)]
pub(super) struct TestMailDomainRow {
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
  pub quota_group_id: u64,
  pub daily_send_quota: u32,
  pub created_ms: u64,
  pub updated_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 33,
  name = "mail_domain_check",
  shard_by = "tenant_id",
  pk = "domain_id",
  cdc = "none",
  write_policy = "control_plane_only"
)]
pub(super) struct TestDomainCheckRow {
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

#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 35,
  name = "mail_account",
  shard_by = "tenant_id",
  pk = "account_id",
  cdc = "row",
  write_policy = "control_plane_only"
)]
#[rel_index(
  id = 1,
  name = "idx_mail_account_local",
  cols = ["tenant_id", "domain_id", "local_part_norm"],
  unique = true
)]
pub(super) struct TestAccountRow {
  pub account_id: u64,
  pub tenant_id: u64,
  pub domain_id: u64,
  pub local_part_norm: String,
  pub principal_id: Option<u64>,
  #[rel_col(hidden)]
  pub pw_hash: Vec<u8>,
  pub storage_quota_byte: u64,
  pub storage_used_byte: u64,
  pub daily_send_limit: u32,
  pub send_enabled: bool,
  pub recv_enabled: bool,
  pub enabled: bool,
  pub created_ms: u64,
  pub updated_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 36,
  name = "mail_route_rule",
  shard_by = "tenant_id",
  pk = ["domain_id", "priority", "rule_id"],
  cdc = "row",
  write_policy = "control_plane_only"
)]
pub(super) struct TestRouteRuleRow {
  pub domain_id: u64,
  pub priority: u32,
  pub rule_id: u64,
  pub tenant_id: u64,
  pub match_kind: u8,
  pub match_pattern: String,
  pub action: u8,
  pub action_target: String,
  pub stop_on_match: bool,
  pub enabled: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 39,
  name = "mail_outbox",
  shard_by = "tenant_id",
  pk = "outbox_id",
  cdc = "none",
  write_policy = "control_plane_only"
)]
pub(super) struct TestOutboxRow {
  pub outbox_id: u64,
  pub tenant_id: u64,
  pub shard_bucket: u16,
  pub domain_id: u64,
  pub account_id: Option<u64>,
  pub message_id: u64,
  pub envelope_from: String,
  pub rcpt_domain: String,
  pub rcpt_to_raw: Vec<u8>,
  pub raw_blob_raw: Vec<u8>,
  pub state: u8,
  pub attempt_cnt: u16,
  pub next_attempt_ms: u64,
  pub lease_owner_host_id: u64,
  pub lease_until_ms: u64,
  pub fence_token: u64,
  pub last_host_id: Option<u64>,
  pub last_src_v4_raw: Option<Vec<u8>>,
  pub last_src_v6_raw: Option<Vec<u8>>,
  pub last_mx_host: String,
  pub last_smtp_code: Option<u16>,
  pub last_err_code: u16,
  pub trace_id: u64,
  pub hop_depth: u8,
  pub created_ms: u64,
  pub updated_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 45,
  name = "mail_daily_quota",
  shard_by = "tenant_id",
  pk = ["scope_kind", "scope_id"],
  cdc = "none",
  write_policy = "control_plane_only"
)]
pub(super) struct TestDailyQuotaRow {
  pub tenant_id: u64,
  pub scope_kind: u8,
  pub scope_id: u64,
  pub day_bucket: u32,
  pub sent_cnt: u32,
  pub sent_byte: u64,
  pub recv_cnt: u32,
  pub recv_byte: u64,
  pub forward_cnt: u32,
  pub updated_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 46,
  name = "mail_suppression",
  shard_by = "tenant_id",
  pk = ["account_id", "rcpt_norm"],
  cdc = "none",
  write_policy = "control_plane_only"
)]
pub(super) struct TestSuppressionRow {
  pub tenant_id: u64,
  pub account_id: u64,
  pub rcpt_norm: String,
  pub reason: u8,
  pub detail: String,
  pub created_ms: u64,
  pub updated_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 53,
  name = "mail_forward_dest",
  shard_by = "tenant_id",
  pk = "dest_norm",
  cdc = "none",
  write_policy = "control_plane_only"
)]
pub(super) struct TestForwardDestRow {
  pub tenant_id: u64,
  pub dest_norm: String,
  pub dest_id: u64,
  #[rel_col(hidden)]
  pub verify_token_hash: Vec<u8>,
  pub verify_state: u8,
  pub token_expires_ms: u64,
  pub verify_outbox_id: u64,
  pub resend_window_start_ms: u64,
  pub resend_cnt: u32,
  pub last_sent_ms: u64,
  pub verified_ms: u64,
  pub verified_ip: String,
  pub revoked_reason: u8,
  pub optout_cooldown_until_ms: u64,
  pub admin_bypass: bool,
  pub created_ms: u64,
  pub updated_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 54,
  name = "mail_quota_group",
  shard_by = "tenant_id",
  pk = "group_id",
  cdc = "row",
  write_policy = "control_plane_only"
)]
#[rel_index(
  id = 1,
  name = "idx_mail_quota_group_name",
  cols = ["tenant_id", "group_name"],
  unique = true
)]
pub(super) struct TestQuotaGroupRow {
  pub tenant_id: u64,
  pub group_id: u64,
  pub group_name: String,
  pub daily_send_limit: u32,
  pub daily_send_byte_limit: u64,
  pub daily_forward_limit: u32,
  pub burst_per_min: u32,
  pub reset_tz_offset_min: i16,
  pub enabled: bool,
  pub created_ms: u64,
  pub updated_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 55,
  name = "mail_quota_group_member",
  shard_by = "tenant_id",
  pk = ["member_kind", "member_id"],
  cdc = "row",
  write_policy = "control_plane_only"
)]
pub(super) struct TestQuotaGroupMemberRow {
  pub tenant_id: u64,
  pub member_kind: u8,
  pub member_id: u64,
  pub group_id: u64,
  pub created_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 57,
  name = "mail_verify_queue",
  shard_by = "bucket_id",
  pk = ["due_ms", "tenant_id", "domain_id"],
  cdc = "none",
  write_policy = "control_plane_only"
)]
pub(super) struct TestVerifyQueueRow {
  pub bucket_id: u8,
  pub due_ms: u64,
  pub tenant_id: u64,
  pub domain_id: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 58,
  name = "mail_forward_token_idx",
  pk = "token_hash",
  cdc = "none",
  write_policy = "control_plane_only"
)]
pub(super) struct TestForwardTokenIdxRow {
  pub token_hash: Vec<u8>,
  pub tenant_id: u64,
  pub dest_norm: String,
  pub token_kind: u8,
  pub expires_ms: u64,
  pub used_ms: u64,
}

pub(super) const TEST_MAIL_TABLE_LI: &[&TableSchema] = &[
  &TestMailAllocRow::SCHEMA,
  &TestCnameBaseRow::SCHEMA,
  &TestMailDomainRow::SCHEMA,
  &TestDomainCheckRow::SCHEMA,
  &TestAccountRow::SCHEMA,
  &TestRouteRuleRow::SCHEMA,
  &TestOutboxRow::SCHEMA,
  &TestDailyQuotaRow::SCHEMA,
  &TestSuppressionRow::SCHEMA,
  &TestForwardDestRow::SCHEMA,
  &TestQuotaGroupRow::SCHEMA,
  &TestQuotaGroupMemberRow::SCHEMA,
  &TestVerifyQueueRow::SCHEMA,
  &TestForwardTokenIdxRow::SCHEMA,
];
