//! Read-only SQL `VIEW` descriptors, reserved OIDs, shared mail constants, and
//! JSONB helpers for the `anydb.mail_*` PostgreSQL control-plane views (`EM1_06`).

use anydb_base::JsonbDoc;
use anydb_pg_sysview::ANYDB_SCHEMA_ID;
use anydb_plan::{ViewColumn, ViewMeta};
use anydb_spi_type::SqlType;
use byte_hex::encode_hex;
use hipstr::LocalHipStr;
use jsonb_doc::write_escaped_json_str;

use crate::engine::ViewEntry;

/// Reserved view OID for `anydb.mail_domain`.
pub(crate) const MAIL_DOMAIN_VIEW_ID: u32 = 16_102;
/// Reserved view OID for `anydb.mail_route`.
pub(crate) const MAIL_ROUTE_VIEW_ID: u32 = 16_103;
/// Reserved view OID for `anydb.mail_forward_dest`.
pub(crate) const MAIL_FORWARD_DEST_VIEW_ID: u32 = 16_104;
/// Reserved view OID for `anydb.mail_quota_group`.
pub(crate) const MAIL_QUOTA_GROUP_VIEW_ID: u32 = 16_105;
/// Reserved view OID for `anydb.mail_quota_usage_today`.
pub(crate) const MAIL_QUOTA_USAGE_TODAY_VIEW_ID: u32 = 16_106;
/// Reserved view OID for `anydb.mail_traffic_hourly`.
pub(crate) const MAIL_TRAFFIC_HOURLY_VIEW_ID: u32 = 16_107;
/// Reserved view OID for `anydb.mail_traffic_daily`.
pub(crate) const MAIL_TRAFFIC_DAILY_VIEW_ID: u32 = 16_108;
/// Reserved view OID for `anydb.mail_delivery_log`.
pub(crate) const MAIL_DELIVERY_LOG_VIEW_ID: u32 = 16_109;
/// Reserved view OID for `anydb.mail_account`.
pub(crate) const MAIL_ACCOUNT_VIEW_ID: u32 = 16_110;

/// Domain bind mode: inbound receiving only (`bind_mode = 1`).
pub(crate) const BIND_MODE_RECV_ONLY: u8 = 1;
/// Domain bind mode: outbound sending only (`bind_mode = 2`).
pub(crate) const BIND_MODE_SEND_ONLY: u8 = 2;
/// Domain bind mode: both inbound receiving and outbound sending (`bind_mode = 3`).
pub(crate) const BIND_MODE_BOTH: u8 = 3;

/// DNS management mode: manual configuration (`dns_manage_mode = 1`).
pub(crate) const DNS_MANAGE_MANUAL: u8 = 1;

/// Domain verification state: pending initial check.
pub(crate) const VERIFY_PENDING: u8 = 0;
/// Domain verification state: verified and active.
pub(crate) const VERIFY_VERIFIED: u8 = 1;
/// Domain verification state: expired after 7 days pending (`next_check_ms = 0`).
pub(crate) const VERIFY_EXPIRED: u8 = 4;

/// Trigger kind: manual refresh.
pub(crate) const TRIGGER_KIND_MANUAL: u8 = 2;
/// Trigger kind: initial domain binding fast window.
pub(crate) const TRIGGER_KIND_BINDING: u8 = 4;

/// Manual refresh cooldown in milliseconds (60 seconds).
pub(crate) const MANUAL_COOLDOWN_MS: u64 = 60_000;
/// Manual refresh hourly rate-limit window in milliseconds.
pub(crate) const MANUAL_WINDOW_MS: u64 = 3_600_000;
/// Maximum manual refreshes per domain per hour.
pub(crate) const MANUAL_HOURLY_QUOTA: u16 = 3;
/// Maximum manual refreshes per tenant per hour.
pub(crate) const TENANT_MANUAL_HOURLY_QUOTA: u32 = 60;
/// Follow-up retry budget triggered after an incomplete manual refresh.
pub(crate) const FOLLOWUP_STEPS: u8 = 3;

/// Route match kind: exact local part.
pub(crate) const ROUTE_EXACT: u8 = 0;
/// Route match kind: `+` prefix sub-addressing.
pub(crate) const ROUTE_PLUS_PREFIX: u8 = 1;
/// Route match kind: domain catch-all.
pub(crate) const ROUTE_CATCH_ALL: u8 = 2;

/// Route action: store into local mailbox.
pub(crate) const ACTION_MAILBOX: u8 = 0;
/// Route action: forward to verified external destination.
pub(crate) const ACTION_FORWARD: u8 = 1;
/// Route action: invoke Worker handler.
pub(crate) const ACTION_WORKER: u8 = 2;
/// Route action: reject with SMTP 5xx.
pub(crate) const ACTION_REJECT: u8 = 3;
/// Route action: silent discard.
pub(crate) const ACTION_DISCARD: u8 = 4;

/// Forward destination state: pending confirmation.
pub(crate) const FWD_DEST_PENDING: u8 = 0;
/// Forward destination state: verified.
pub(crate) const FWD_DEST_VERIFIED: u8 = 1;
/// Forward destination state: revoked.
pub(crate) const FWD_DEST_REVOKED: u8 = 2;
/// Forward destination state: token expired.
pub(crate) const FWD_DEST_EXPIRED: u8 = 3;
/// Forward destination state: bounced or complained.
pub(crate) const FWD_DEST_BOUNCED: u8 = 4;

/// Forward revocation reason: none.
pub(crate) const FWD_REVOKE_NONE: u8 = 0;
/// Forward revocation reason: removed by tenant.
pub(crate) const FWD_REVOKE_TENANT: u8 = 1;

/// Forward token kind: confirmation.
pub(crate) const FWD_TOKEN_CONFIRM: u8 = 1;
/// Forward token kind: one-click opt-out.
pub(crate) const FWD_TOKEN_OPTOUT: u8 = 2;

/// Forward confirmation token lifetime (24 hours).
pub(crate) const FWD_TOKEN_TTL_MS: u64 = 24 * 3_600 * 1000;
/// Forward one-click opt-out token lifetime (365 days).
pub(crate) const FWD_OPTOUT_TOKEN_TTL_MS: u64 = 365 * 24 * 3_600 * 1000;
/// Minimum interval between verification sends to one base address (120 seconds).
pub(crate) const FWD_RESEND_COOLDOWN_MS: u64 = 120 * 1000;
/// Sliding anti-harassment resend window (24 hours).
pub(crate) const FWD_RESEND_WINDOW_MS: u64 = 24 * 3_600 * 1000;
/// Maximum verification sends per base address inside 24 hours.
pub(crate) const FWD_MAX_RESEND_PER_WINDOW: u32 = 3;
/// Maximum new forward destinations created per tenant per 24 hours.
pub(crate) const FWD_MAX_TENANT_ADDS_PER_DAY: u32 = 50;

/// Quota group member kind: child/root tenant.
pub(crate) const QUOTA_MEMBER_TENANT: u8 = 1;
/// Quota group member kind: domain.
pub(crate) const QUOTA_MEMBER_DOMAIN: u8 = 2;
/// Quota group member kind: account.
pub(crate) const QUOTA_MEMBER_ACCOUNT: u8 = 3;

/// Internal `mail_daily_quota.scope_kind` for the 24h tenant forward-add cap.
pub(crate) const QUOTA_SCOPE_FORWARD_ADD: u8 = 6;
/// Daily quota scope: domain.
pub(crate) const QUOTA_SCOPE_DOMAIN: u8 = 1;
/// Daily quota scope: account.
pub(crate) const QUOTA_SCOPE_ACCOUNT: u8 = 2;
/// Daily quota scope: quota group.
pub(crate) const QUOTA_SCOPE_GROUP: u8 = 3;
/// Daily quota scope: tenant.
pub(crate) const QUOTA_SCOPE_TENANT: u8 = 4;

/// `GlobalNameRow` kind for mail domain ownership claims.
pub(crate) const GLOBAL_NAME_KIND_MAIL_DOMAIN: u8 = 1;

/// Returns `true` when `view_id` identifies one of the built-in `anydb.mail_*` control-plane views.
#[inline]
pub(crate) const fn is_mail_view_id(view_id: u32) -> bool {
  matches!(view_id, MAIL_DOMAIN_VIEW_ID..=MAIL_ACCOUNT_VIEW_ID)
}

/// Returns the static `anydb` namespace read-only `ViewEntry` descriptors.
pub(crate) fn mail_view_entries() -> Vec<ViewEntry> {
  vec![
    mail_view(
      MAIL_DOMAIN_VIEW_ID,
      "mail_domain",
      vec![
        col("domain_id", SqlType::Int8, false),
        col("tenant_id", SqlType::Int8, false),
        col("domain_norm", SqlType::Text, false),
        col("bind_mode", SqlType::Int2, false),
        col("dns_manage_mode", SqlType::Int2, false),
        col("quota_group_id", SqlType::Int8, false),
        col("default_forward_base_id", SqlType::Int8, false),
        col("recv_verify_state", SqlType::Int2, false),
        col("recv_gate_ok", SqlType::Bool, false),
        col("send_verify_state", SqlType::Int2, false),
        col("send_gate_ok", SqlType::Bool, false),
        col("ownership_ok", SqlType::Bool, false),
        col("mx_ok", SqlType::Bool, false),
        col("spf_ok", SqlType::Bool, false),
        col("dmarc_ok", SqlType::Bool, false),
        col("dkim_s1_ok", SqlType::Bool, false),
        col("dkim_s2_ok", SqlType::Bool, false),
        col("rp_ok", SqlType::Bool, false),
        col("last_trigger_kind", SqlType::Int2, false),
        col("next_check_ms", SqlType::Int8, false),
        col("last_check_ms", SqlType::Int8, false),
        col("last_err_detail", SqlType::Text, false),
        col("manual_refresh_remaining", SqlType::Int4, false),
        col("next_manual_refresh_ms", SqlType::Int8, false),
        col("followup_remaining", SqlType::Int2, false),
        col("required_dns_records", SqlType::Jsonb, false),
      ],
    ),
    mail_view(
      MAIL_ROUTE_VIEW_ID,
      "mail_route",
      vec![
        col("rule_id", SqlType::Int8, false),
        col("tenant_id", SqlType::Int8, false),
        col("domain_id", SqlType::Int8, false),
        col("domain_norm", SqlType::Text, false),
        col("priority", SqlType::Int4, false),
        col("match_kind", SqlType::Int2, false),
        col("match_pattern", SqlType::Text, false),
        col("action", SqlType::Int2, false),
        col("action_target", SqlType::Text, false),
        col("stop_on_match", SqlType::Bool, false),
        col("enabled", SqlType::Bool, false),
      ],
    ),
    mail_view(
      MAIL_FORWARD_DEST_VIEW_ID,
      "mail_forward_dest",
      vec![
        col("dest_id", SqlType::Int8, false),
        col("tenant_id", SqlType::Int8, false),
        col("dest_norm", SqlType::Text, false),
        col("verify_state", SqlType::Int2, false),
        col("token_expires_ms", SqlType::Int8, false),
        col("resend_remaining", SqlType::Int4, false),
        col("next_resend_ms", SqlType::Int8, false),
        col("verify_delivery_status", SqlType::Int2, true),
        col("referenced_rule_cnt", SqlType::Int4, false),
        col("revoked_reason", SqlType::Int2, false),
        col("verified_ms", SqlType::Int8, false),
        col("admin_bypass", SqlType::Bool, false),
        col("updated_ms", SqlType::Int8, false),
      ],
    ),
    mail_view(
      MAIL_QUOTA_GROUP_VIEW_ID,
      "mail_quota_group",
      vec![
        col("group_id", SqlType::Int8, false),
        col("tenant_id", SqlType::Int8, false),
        col("group_name", SqlType::Text, false),
        col("daily_send_limit", SqlType::Int4, false),
        col("daily_send_byte_limit", SqlType::Int8, false),
        col("daily_forward_limit", SqlType::Int4, false),
        col("burst_per_min", SqlType::Int4, false),
        col("reset_tz_offset_min", SqlType::Int2, false),
        col("enabled", SqlType::Bool, false),
        col("member_cnt", SqlType::Int4, false),
        col("created_ms", SqlType::Int8, false),
        col("updated_ms", SqlType::Int8, false),
      ],
    ),
    mail_view(
      MAIL_QUOTA_USAGE_TODAY_VIEW_ID,
      "mail_quota_usage_today",
      vec![
        col("tenant_id", SqlType::Int8, false),
        col("scope_kind", SqlType::Int2, false),
        col("scope_id", SqlType::Int8, false),
        col("group_id", SqlType::Int8, false),
        col("group_name", SqlType::Text, false),
        col("day_bucket", SqlType::Int4, false),
        col("sent_cnt", SqlType::Int4, false),
        col("sent_byte", SqlType::Int8, false),
        col("recv_cnt", SqlType::Int4, false),
        col("recv_byte", SqlType::Int8, false),
        col("forward_cnt", SqlType::Int4, false),
        col("daily_send_limit", SqlType::Int4, false),
        col("daily_send_byte_limit", SqlType::Int8, false),
        col("daily_forward_limit", SqlType::Int4, false),
        col("remaining_send_cnt", SqlType::Int8, false),
        col("remaining_send_byte", SqlType::Int8, false),
        col("remaining_forward_cnt", SqlType::Int8, false),
        col("reset_in_secs", SqlType::Int8, false),
        col("updated_ms", SqlType::Int8, false),
      ],
    ),
    mail_view(
      MAIL_TRAFFIC_HOURLY_VIEW_ID,
      "mail_traffic_hourly",
      vec![
        col("tenant_id", SqlType::Int8, false),
        col("subject_kind", SqlType::Int2, false),
        col("subject_id", SqlType::Int8, false),
        col("hour_ts", SqlType::Int8, false),
        col("req_cnt", SqlType::Int8, false),
        col("in_byte", SqlType::Int8, false),
        col("out_byte", SqlType::Int8, false),
        col("obj_cnt", SqlType::Int8, false),
        col("byte_cnt", SqlType::Int8, false),
      ],
    ),
    mail_view(
      MAIL_TRAFFIC_DAILY_VIEW_ID,
      "mail_traffic_daily",
      vec![
        col("tenant_id", SqlType::Int8, false),
        col("subject_kind", SqlType::Int2, false),
        col("subject_id", SqlType::Int8, false),
        col("day_ts", SqlType::Int8, false),
        col("req_cnt", SqlType::Int8, false),
        col("in_byte", SqlType::Int8, false),
        col("out_byte", SqlType::Int8, false),
        col("obj_cnt", SqlType::Int8, false),
        col("byte_cnt", SqlType::Int8, false),
      ],
    ),
    mail_view(
      MAIL_DELIVERY_LOG_VIEW_ID,
      "mail_delivery_log",
      vec![
        col("outbox_id", SqlType::Int8, false),
        col("tenant_id", SqlType::Int8, false),
        col("domain_id", SqlType::Int8, false),
        col("account_id", SqlType::Int8, true),
        col("message_id", SqlType::Int8, false),
        col("envelope_from", SqlType::Text, false),
        col("rcpt_domain", SqlType::Text, false),
        col("state", SqlType::Int2, false),
        col("attempt_cnt", SqlType::Int4, false),
        col("next_attempt_ms", SqlType::Int8, false),
        col("last_host_id", SqlType::Int8, true),
        col("last_mx_host", SqlType::Text, false),
        col("last_smtp_code", SqlType::Int4, true),
        col("last_err_code", SqlType::Int2, false),
        col("hop_depth", SqlType::Int2, false),
        col("created_ms", SqlType::Int8, false),
        col("updated_ms", SqlType::Int8, false),
      ],
    ),
    mail_view(
      MAIL_ACCOUNT_VIEW_ID,
      "mail_account",
      vec![
        col("account_id", SqlType::Int8, false),
        col("tenant_id", SqlType::Int8, false),
        col("domain_id", SqlType::Int8, false),
        col("domain_norm", SqlType::Text, false),
        col("local_part_norm", SqlType::Text, false),
        col("principal_id", SqlType::Int8, true),
        col("storage_quota_byte", SqlType::Int8, false),
        col("storage_used_byte", SqlType::Int8, false),
        col("daily_send_limit", SqlType::Int4, false),
        col("send_enabled", SqlType::Bool, false),
        col("recv_enabled", SqlType::Bool, false),
        col("enabled", SqlType::Bool, false),
        col("created_ms", SqlType::Int8, false),
        col("updated_ms", SqlType::Int8, false),
      ],
    ),
  ]
}

fn col(name: &'static str, sql_type: SqlType, nullable: bool) -> ViewColumn {
  ViewColumn {
    name: LocalHipStr::from(name),
    sql_type,
    nullable,
  }
}

fn mail_view(view_id: u32, name: &'static str, col_li: Vec<ViewColumn>) -> ViewEntry {
  ViewEntry {
    meta: ViewMeta {
      view_id,
      schema_id: ANYDB_SCHEMA_ID,
      name: LocalHipStr::from(name),
      col_li,
    },
    query_sql: String::new(),
    materialized: false,
    backing_table: None,
    populated: true,
    refresh_epoch: 0,
    refresh_fence: None,
  }
}

/// Computes the deterministic 16-bucket verification queue partition from `domain_id`.
#[inline]
pub(crate) const fn verify_queue_bucket(domain_id: u64) -> u8 {
  let mut x = domain_id.wrapping_add(0x9E37_79B9_7F4A_7C15);
  x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
  x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
  ((x ^ (x >> 31)) % 16) as u8
}

/// Computes deterministic base-36 `cname_slug` matching `anydb_spi_type::cname_slug`.
pub(crate) fn cname_slug(domain_id: u64) -> String {
  anydb_spi_type::cname_slug(domain_id)
}

/// Builds the JSON array string for `required_dns_records` given domain metadata and check flags.
pub(crate) struct DnsChecklistInput<'a> {
  pub(crate) domain_id: u64,
  pub(crate) domain_norm: &'a str,
  pub(crate) bind_mode: u8,
  pub(crate) base_domain: &'a str,
  pub(crate) verify_token: &'a [u8],
  pub(crate) ownership_ok: bool,
  pub(crate) mx_ok: bool,
  pub(crate) spf_ok: bool,
  pub(crate) dmarc_ok: bool,
  pub(crate) dkim_s1_ok: bool,
  pub(crate) dkim_s2_ok: bool,
  pub(crate) err_detail: &'a str,
}

struct DnsEntrySpec<'a> {
  kind: &'a str,
  rec_type: &'a str,
  host: &'a str,
  expected: &'a str,
  actual: Option<&'a str>,
  ok: bool,
  required: bool,
}

fn push_dns_record_entry(out: &mut String, first: &mut bool, spec: &DnsEntrySpec<'_>) {
  if !*first {
    out.push(',');
  }
  *first = false;
  out.push_str("{\"kind\":");
  write_escaped_json_str(spec.kind, out);
  out.push_str(",\"type\":");
  write_escaped_json_str(spec.rec_type, out);
  out.push_str(",\"host\":");
  write_escaped_json_str(spec.host, out);
  out.push_str(",\"expected\":");
  write_escaped_json_str(spec.expected, out);
  out.push_str(",\"actual\":");
  match spec.actual {
    Some(text) if !text.is_empty() => write_escaped_json_str(text, out),
    _ => out.push_str("null"),
  }
  out.push_str(",\"ok\":");
  out.push_str(if spec.ok { "true" } else { "false" });
  out.push_str(",\"required\":");
  out.push_str(if spec.required { "true" } else { "false" });
  out.push('}');
}

/// Formats `required_dns_records` JSON text for one domain and its current verification flags.
pub(crate) fn format_required_dns_records_json(input: &DnsChecklistInput<'_>) -> String {
  let base = if input.base_domain.is_empty() {
    "anydb.run"
  } else {
    input.base_domain
  };
  let mut out = String::with_capacity(512);
  out.push('[');
  let mut first = true;
  let actual = (!input.err_detail.is_empty()).then_some(input.err_detail);

  let verify_host = format!("_anydb-verify.{}", input.domain_norm);
  let verify_expected = format!("anydb-site-verification={}", encode_hex(input.verify_token));
  push_dns_record_entry(
    &mut out,
    &mut first,
    &DnsEntrySpec {
      kind: "ownership",
      rec_type: "TXT",
      host: &verify_host,
      expected: &verify_expected,
      actual: if input.ownership_ok {
        Some(&verify_expected)
      } else {
        actual
      },
      ok: input.ownership_ok,
      required: true,
    },
  );

  if matches!(input.bind_mode, BIND_MODE_RECV_ONLY | BIND_MODE_BOTH) {
    let mx_expected = format!("10 mx.{base}");
    push_dns_record_entry(
      &mut out,
      &mut first,
      &DnsEntrySpec {
        kind: "mx",
        rec_type: "MX",
        host: input.domain_norm,
        expected: &mx_expected,
        actual: if input.mx_ok {
          Some(&mx_expected)
        } else {
          actual
        },
        ok: input.mx_ok,
        required: true,
      },
    );
  }

  if matches!(input.bind_mode, BIND_MODE_SEND_ONLY | BIND_MODE_BOTH) {
    let slug = cname_slug(input.domain_id);
    let spf_expected = format!("v=spf1 include:_spf.{base} -all");
    push_dns_record_entry(
      &mut out,
      &mut first,
      &DnsEntrySpec {
        kind: "spf",
        rec_type: "TXT",
        host: input.domain_norm,
        expected: &spf_expected,
        actual: if input.spf_ok {
          Some(&spf_expected)
        } else {
          actual
        },
        ok: input.spf_ok,
        required: true,
      },
    );

    let s1_host = format!("s1._domainkey.{}", input.domain_norm);
    let s1_expected = format!("s1.{slug}.dkim.{base}");
    push_dns_record_entry(
      &mut out,
      &mut first,
      &DnsEntrySpec {
        kind: "dkim_s1",
        rec_type: "CNAME",
        host: &s1_host,
        expected: &s1_expected,
        actual: if input.dkim_s1_ok {
          Some(&s1_expected)
        } else {
          actual
        },
        ok: input.dkim_s1_ok,
        required: true,
      },
    );

    let s2_host = format!("s2._domainkey.{}", input.domain_norm);
    let s2_expected = format!("s2.{slug}.dkim.{base}");
    push_dns_record_entry(
      &mut out,
      &mut first,
      &DnsEntrySpec {
        kind: "dkim_s2",
        rec_type: "CNAME",
        host: &s2_host,
        expected: &s2_expected,
        actual: if input.dkim_s2_ok {
          Some(&s2_expected)
        } else {
          None
        },
        ok: input.dkim_s2_ok,
        required: false,
      },
    );

    let dmarc_host = format!("_dmarc.{}", input.domain_norm);
    let dmarc_expected = format!("v=DMARC1; p=quarantine; rua=mailto:dmarc@{base}");
    push_dns_record_entry(
      &mut out,
      &mut first,
      &DnsEntrySpec {
        kind: "dmarc",
        rec_type: "TXT",
        host: &dmarc_host,
        expected: &dmarc_expected,
        actual: if input.dmarc_ok {
          Some(&dmarc_expected)
        } else {
          actual
        },
        ok: input.dmarc_ok,
        required: true,
      },
    );
  }

  out.push(']');
  out
}

/// Validates and parses JSON text into a PG [`JsonbDoc`].
pub(crate) fn jsonb_from_str(json: &str) -> Result<JsonbDoc, &'static str> {
  JsonbDoc::from_json_str(json).map_err(|_| "invalid jsonb payload")
}
