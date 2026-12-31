//! Static `rel` table definition for verified external forwarding destinations (`EM1_01`).

use anydb_spi_rel::{StaticTable, TableSchema};
use rel_derive::RelTable;

/// Forward destination pending email ownership verification.
pub const FWD_DEST_PENDING: u8 = 0;
/// Forward destination verified and permitted for `ACTION_FORWARD`.
pub const FWD_DEST_VERIFIED: u8 = 1;
/// Forward destination revoked and blocked from `ACTION_FORWARD`.
pub const FWD_DEST_REVOKED: u8 = 2;
/// Forward destination verification token expired before confirmation.
pub const FWD_DEST_EXPIRED: u8 = 3;
/// Forward destination tripped by hard bounce (5xx) or ARF complaint.
pub const FWD_DEST_BOUNCED: u8 = 4;

/// Forward revocation reason: none (active or pending).
pub const FWD_REVOKE_NONE: u8 = 0;
/// Forward revocation reason: removed by tenant.
pub const FWD_REVOKE_TENANT: u8 = 1;
/// Forward revocation reason: recipient one-click opt-out.
pub const FWD_REVOKE_OPTOUT: u8 = 2;
/// Forward revocation reason: permanent 5xx hard bounce.
pub const FWD_REVOKE_HARD_BOUNCE: u8 = 3;
/// Forward revocation reason: ARF feedback loop complaint.
pub const FWD_REVOKE_COMPLAINT: u8 = 4;

/// Forward verification token kind: ownership confirmation (`POST /mail/forward/confirm`).
pub const FWD_TOKEN_CONFIRM: u8 = 1;
/// Forward verification token kind: one-click recipient opt-out (`POST /mail/forward/optout`).
pub const FWD_TOKEN_OPTOUT: u8 = 2;

/// Confirmation token validity window in milliseconds (24 hours).
pub const FWD_TOKEN_TTL_MS: u64 = 24 * 3600 * 1000;
/// One-click opt-out token validity window in milliseconds (365 days).
pub const FWD_OPTOUT_TOKEN_TTL_MS: u64 = 365 * 24 * 3600 * 1000;
/// Minimum interval between verification sends to the same base address (120 seconds).
pub const FWD_RESEND_COOLDOWN_MS: u64 = 120 * 1000;
/// Anti-harassment sliding window duration in milliseconds (24 hours).
pub const FWD_RESEND_WINDOW_MS: u64 = 24 * 3600 * 1000;
/// Maximum verification sends to the same base address in one 24-hour window.
pub const FWD_MAX_RESEND_PER_WINDOW: u32 = 3;
/// Maximum new forward destination additions per tenant in one 24-hour window.
pub const FWD_MAX_TENANT_ADDS_PER_DAY: u32 = 50;
/// Recipient opt-out freeze duration forbidding re-verification by the same tenant (30 days).
pub const FWD_OPTOUT_COOLDOWN_MS: u64 = 30 * 24 * 3600 * 1000;

/// Verified external forwarding destination address (`mail_forward_dest`, id 53).
#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 53,
  name = "mail_forward_dest",
  shard_by = "tenant_id",
  pk = "dest_norm",
  cdc = "none",
  write_policy = "control_plane_only"
)]
#[rel_index(
  id = 1,
  name = "idx_mail_forward_dest_state",
  cols = ["tenant_id", "verify_state", "updated_ms"],
  unique = false
)]
pub struct MailForwardDestRecord {
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Normalized destination email address (`local@domain`, preserving `+tag`).
  pub dest_norm: String,
  /// Allocated destination identifier (`MailAllocCategory::ForwardDest`).
  pub dest_id: u64,
  /// 32-byte cryptographic SHA-256 digest of the active confirmation token.
  #[rel_col(hidden)]
  pub verify_token_hash: Vec<u8>,
  /// Verification state (`FWD_DEST_PENDING..=FWD_DEST_BOUNCED`).
  pub verify_state: u8,
  /// Confirmation token expiration timestamp in milliseconds (`0` when unset).
  pub token_expires_ms: u64,
  /// Linked `mail_outbox.outbox_id` delivering the verification email (`0` when unset).
  pub verify_outbox_id: u64,
  /// Start timestamp of the 24-hour anti-harassment resend window in milliseconds.
  pub resend_window_start_ms: u64,
  /// Number of verification sends issued within the active 24-hour window.
  pub resend_cnt: u32,
  /// Timestamp of the most recent verification send in milliseconds.
  pub last_sent_ms: u64,
  /// Verification completion timestamp in milliseconds (`0` while pending).
  pub verified_ms: u64,
  /// Client IP recorded at confirmation time (empty when unverified or CLI-verified).
  pub verified_ip: String,
  /// Revocation or bounce cause (`FWD_REVOKE_NONE..=FWD_REVOKE_COMPLAINT`).
  pub revoked_reason: u8,
  /// Timestamp until which recipient opt-out blocks verification sends from this tenant.
  pub optout_cooldown_until_ms: u64,
  /// Whether an operator or root admin exempted this destination from email verification.
  pub admin_bypass: bool,
  /// Creation timestamp in milliseconds.
  pub created_ms: u64,
  /// Last update timestamp in milliseconds.
  pub updated_ms: u64,
}

/// Global O(1) verification and one-click opt-out token lookup row
/// (`mail_forward_token_idx`, id 58).
#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 58,
  name = "mail_forward_token_idx",
  pk = "token_hash",
  cdc = "none",
  write_policy = "control_plane_only"
)]
pub struct MailForwardTokenIdxRecord {
  /// 32-byte cryptographic SHA-256 digest of the opaque token.
  pub token_hash: Vec<u8>,
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Normalized forwarding destination address (`local@domain`).
  pub dest_norm: String,
  /// Token kind (`FWD_TOKEN_CONFIRM` or `FWD_TOKEN_OPTOUT`).
  pub token_kind: u8,
  /// Token expiration timestamp in milliseconds.
  pub expires_ms: u64,
  /// Consumption timestamp in milliseconds (`0` while unused).
  pub used_ms: u64,
}

/// Request payload used to store one inbound message.
pub struct InboundMessageInput<'a> {
  /// Owning bucket resource id for the raw object.
  pub bucket_resource_id: u64,
  /// Envelope sender.
  pub envelope_from: &'a str,
  /// Envelope recipients.
  pub envelope_to_li: &'a [String],
  /// RFC Message-ID header.
  pub rfc_message_id: &'a str,
  /// Subject.
  pub subject: &'a str,
  /// Snippet.
  pub snippet: &'a str,
  /// Authentication result mask.
  pub auth_result_mask: u16,
  /// Raw `.eml` bytes.
  pub raw_eml: &'a [u8],
  /// Creation timestamp.
  pub now_ms: u64,
}

/// Request payload for one message attachment.
pub struct AttachmentInput<'a> {
  /// File name.
  pub file_name: &'a str,
  /// Standard content type code.
  pub content_type_code: u16,
  /// Optional raw content type.
  pub content_type_raw: Option<&'a str>,
  /// Disposition constant.
  pub disposition: u8,
  /// Attachment bytes.
  pub data: &'a [u8],
}

/// Static schema descriptor for `mail_forward_dest`.
pub const MAIL_FORWARD_DEST_SCHEMA: TableSchema = MailForwardDestRecord::SCHEMA;
/// Static schema descriptor for `mail_forward_token_idx`.
pub const MAIL_FORWARD_TOKEN_IDX_SCHEMA: TableSchema = MailForwardTokenIdxRecord::SCHEMA;
