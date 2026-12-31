//! Shared mail domain verification record and queue bucket contract.
//!
//! The mail control plane owns `mail_domain_check` and `mail_verify_queue`,
//! while the DNS verification frontend reads and updates them through the
//! generic relational row interface. Both sides reference these definitions so
//! the domain-check row layout and queue bucket mapping have a single source.

use anydb_spi_rel::{StaticTable, TableSchema};
use rel_derive::RelTable;

/// Number of hash-sharded verification queue buckets (`0..16`).
pub const VERIFY_QUEUE_BUCKET_CNT: u8 = 16;

/// Maps `domain_id` onto one of the 16 verification queue buckets (`hash(domain_id) % 16`).
#[inline]
#[must_use]
pub const fn verify_queue_bucket(domain_id: u64) -> u8 {
  (anydb_base::splitmix64(domain_id) % (VERIFY_QUEUE_BUCKET_CNT as u64)) as u8
}

/// High-frequency domain verification state (`mail_domain_check`, id 33).
#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 33,
  name = "mail_domain_check",
  shard_by = "tenant_id",
  pk = "domain_id",
  cdc = "none",
  write_policy = "control_plane_only"
)]
#[rel_index(
  id = 1,
  name = "idx_mail_domain_check_next",
  cols = ["tenant_id", "next_check_ms"],
  unique = false
)]
pub struct DomainCheckRecord {
  /// Domain identifier.
  pub domain_id: u64,
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Inbound receive gate verification state (`VERIFY_PENDING`..`VERIFY_SUSPENDED`).
  pub recv_verify_state: u8,
  /// Whether inbound receiving is allowed.
  pub recv_gate_ok: bool,
  /// Consecutive inbound MX/ownership failure count.
  pub recv_fail_cnt: u16,
  /// Inbound receive grace deadline before suspension.
  pub recv_grace_until_ms: u64,
  /// Outbound send gate verification state (`VERIFY_PENDING`..`VERIFY_SUSPENDED`).
  pub send_verify_state: u8,
  /// Whether outbound sending is allowed.
  pub send_gate_ok: bool,
  /// Consecutive outbound DKIM/RP/SPF/DMARC/ownership failure count.
  pub send_fail_cnt: u16,
  /// Outbound send grace deadline before suspension.
  pub send_grace_until_ms: u64,
  /// Whether ownership proof passed.
  pub ownership_ok: bool,
  /// DKIM slot 1 presence/check state.
  pub dkim_s1_ok: bool,
  /// DKIM slot 2 presence/check state.
  pub dkim_s2_ok: bool,
  /// Reverse PTR state.
  pub rp_ok: bool,
  /// SPF state.
  pub spf_ok: bool,
  /// DMARC state.
  pub dmarc_ok: bool,
  /// MX state.
  pub mx_ok: bool,
  /// SPF lookup count.
  pub spf_lookup_cnt: u8,
  /// Next scheduled check timestamp.
  pub next_check_ms: u64,
  /// Last check result code.
  pub last_check_code: u16,
  /// Last check timestamp.
  pub last_check_ms: u64,
  /// Start of the current 1-hour manual refresh rate-limit window.
  pub manual_window_start_ms: u64,
  /// Manual refresh count consumed inside `manual_window_start_ms`.
  pub manual_refresh_cnt: u16,
  /// Timestamp of the latest manual refresh probe.
  pub last_manual_refresh_ms: u64,
  /// Remaining automatic follow-up checks (`3 -> 2 -> 1 -> 0`) after an incomplete manual refresh.
  pub followup_remaining: u8,
  /// First timestamp when this domain entered `VERIFY_PENDING`.
  pub pending_since_ms: u64,
  /// Trigger source discriminant (`TRIGGER_KIND_*`).
  pub last_trigger_kind: u8,
  /// Diagnostic expected-vs-actual summary recorded for failing DNS checks.
  pub last_err_detail: String,
  /// Lease owner node identifier while a patrol instance is verifying this domain (`0` = none).
  pub lease_owner: u64,
  /// Lease expiration timestamp in milliseconds (`0` = none).
  pub lease_until_ms: u64,
}

/// Static schema descriptor for `mail_domain_check` (id 33).
pub const MAIL_DOMAIN_CHECK_SCHEMA: TableSchema = DomainCheckRecord::SCHEMA;
