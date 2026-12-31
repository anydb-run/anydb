//! Static `rel` table definitions for per-group mail quotas and lazy daily counters (`EM1_02`).

use anydb_spi_rel::{StaticTable, TableSchema};
use rel_derive::RelTable;

/// Daily send quota scope tracking a domain (`mail_domain.daily_send_quota`).
pub const QUOTA_SCOPE_DOMAIN: u8 = 1;
/// Daily send quota scope tracking an account (`mail_account.daily_send_limit`).
pub const QUOTA_SCOPE_ACCOUNT: u8 = 2;
/// Daily quota scope tracking a shared quota group (`mail_quota_group`).
pub const QUOTA_SCOPE_GROUP: u8 = 3;
/// Daily quota scope tracking a tenant root ceiling.
pub const QUOTA_SCOPE_TENANT: u8 = 4;
/// Daily quota scope tracking forwarded messages (`mail_quota_group.daily_forward_limit`).
pub const QUOTA_SCOPE_FORWARD: u8 = 5;

/// Quota group member kind binding a child tenant (`member_kind = 1`).
pub const QUOTA_MEMBER_TENANT: u8 = 1;
/// Quota group member kind binding a domain (`member_kind = 2`).
pub const QUOTA_MEMBER_DOMAIN: u8 = 2;
/// Quota group member kind binding an account (`member_kind = 3`).
pub const QUOTA_MEMBER_ACCOUNT: u8 = 3;

/// Per-group mail quota policy (`mail_quota_group`, id 54).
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
pub struct MailQuotaGroupRecord {
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Quota group identifier.
  pub group_id: u64,
  /// Unique human-readable group name within `tenant_id`.
  pub group_name: String,
  /// Daily outbound recipient limit (`0` = unlimited).
  pub daily_send_limit: u32,
  /// Daily outbound payload byte limit (`0` = unlimited).
  pub daily_send_byte_limit: u64,
  /// Daily forward recipient limit (`0` = unlimited).
  pub daily_forward_limit: u32,
  /// Per-minute burst rate limit (`0` = unlimited).
  pub burst_per_min: u32,
  /// Timezone offset east of UTC in minutes for lazy daily rollover (`0` = UTC, `+480` = UTC+8).
  pub reset_tz_offset_min: i16,
  /// Whether this quota group policy is active.
  pub enabled: bool,
  /// Creation timestamp in milliseconds.
  pub created_ms: u64,
  /// Last update timestamp in milliseconds.
  pub updated_ms: u64,
}

/// Quota group membership binding (`mail_quota_group_member`, id 55).
#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 55,
  name = "mail_quota_group_member",
  shard_by = "tenant_id",
  pk = ["member_kind", "member_id"],
  cdc = "row",
  write_policy = "control_plane_only"
)]
#[rel_index(
  id = 1,
  name = "idx_mail_quota_group_member_group",
  cols = ["tenant_id", "group_id"],
  unique = false
)]
pub struct MailQuotaGroupMemberRecord {
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Member discriminant (`QUOTA_MEMBER_TENANT`, `QUOTA_MEMBER_DOMAIN`, `QUOTA_MEMBER_ACCOUNT`).
  pub member_kind: u8,
  /// Target tenant, domain, or account identifier.
  pub member_id: u64,
  /// Assigned quota group identifier.
  pub group_id: u64,
  /// Binding creation timestamp in milliseconds.
  pub created_ms: u64,
}

/// Lazy rollover daily quota counter per scope (`mail_daily_quota`, id 45).
#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 45,
  name = "mail_daily_quota",
  shard_by = "tenant_id",
  pk = ["scope_kind", "scope_id"],
  cdc = "none",
  write_policy = "control_plane_only"
)]
pub struct MailDailyQuotaRecord {
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Scope kind (`QUOTA_SCOPE_DOMAIN..=QUOTA_SCOPE_FORWARD`).
  pub scope_kind: u8,
  /// Domain, account, group, or tenant identifier.
  pub scope_id: u64,
  /// Shifted day bucket (`(now_ms + tz_offset_ms) / 86_400_000`).
  pub day_bucket: u32,
  /// Outbound recipients sent inside `day_bucket`.
  pub sent_cnt: u32,
  /// Outbound payload bytes sent inside `day_bucket`.
  pub sent_byte: u64,
  /// Inbound messages received inside `day_bucket`.
  pub recv_cnt: u32,
  /// Inbound payload bytes received inside `day_bucket`.
  pub recv_byte: u64,
  /// Forwarded recipients dispatched inside `day_bucket`.
  pub forward_cnt: u32,
  /// Last update timestamp in milliseconds.
  pub updated_ms: u64,
}

/// Static schema descriptor for `mail_daily_quota` (id 45).
pub const MAIL_DAILY_QUOTA_SCHEMA: TableSchema = MailDailyQuotaRecord::SCHEMA;
/// Static schema descriptor for `mail_quota_group` (id 54).
pub const MAIL_QUOTA_GROUP_SCHEMA: TableSchema = MailQuotaGroupRecord::SCHEMA;
/// Static schema descriptor for `mail_quota_group_member` (id 55).
pub const MAIL_QUOTA_GROUP_MEMBER_SCHEMA: TableSchema = MailQuotaGroupMemberRecord::SCHEMA;
