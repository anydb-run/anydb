//! Static `rel` table definitions for mail CNAME bases, domains, accounts,
//! routing rules, messages, attachments, and outbox.

pub use anydb_rel_sys::{DomainCheckRecord, DomainCheckRecordKey};
use anydb_spi_rel::{StaticTable, TableSchema};
use rel_derive::RelTable;

use crate::{
  error::{Error, Result},
  key::MailBlobCoord,
  model_folder::MAIL_FOLDER_SCHEMA,
  model_forward::{MAIL_FORWARD_DEST_SCHEMA, MAIL_FORWARD_TOKEN_IDX_SCHEMA},
  model_infra::{
    HostHealthRecord, HostIpRecord, IpPoolMemberRecord, IpPoolRecord, MailAllocRow, V6LeaseRecord,
  },
  model_meta::{
    MAIL_KEYWORD_DICT_SCHEMA, MAIL_MESSAGE_META_SCHEMA, MAIL_THREAD_SCHEMA,
    MAIL_VERIFY_QUEUE_SCHEMA,
  },
  model_quota::{MAIL_DAILY_QUOTA_SCHEMA, MAIL_QUOTA_GROUP_MEMBER_SCHEMA, MAIL_QUOTA_GROUP_SCHEMA},
  model_sync::{MAIL_SYNC_STATE_SCHEMA, MAIL_VANISHED_SCHEMA},
};
pub use crate::{
  model_forward::{AttachmentInput, InboundMessageInput},
  model_quota::{
    MailDailyQuotaRecord, MailDailyQuotaRecordKey, QUOTA_SCOPE_ACCOUNT, QUOTA_SCOPE_DOMAIN,
  },
};

/// Platform default CNAME base scope.
pub const SCOPE_PLATFORM_DEFAULT: u8 = 0;
/// Tenant-wide global CNAME base scope.
pub const SCOPE_TENANT_GLOBAL: u8 = 1;
/// Per-domain CNAME base scope.
pub const SCOPE_PER_DOMAIN: u8 = 2;

/// Domain bind mode: inbound receiving only (`bind_mode = 1`).
pub const BIND_MODE_RECV_ONLY: u8 = 1;
/// Domain bind mode: outbound sending only (`bind_mode = 2`).
pub const BIND_MODE_SEND_ONLY: u8 = 2;
/// Domain bind mode: both inbound receiving and outbound sending (`bind_mode = 3`).
pub const BIND_MODE_BOTH: u8 = 3;

/// DNS management mode: user manually configures DNS records (`dns_manage_mode = 1`).
pub const DNS_MANAGE_MANUAL: u8 = 1;
/// DNS management mode: platform-hosted authoritative DNS sync (`dns_manage_mode = 2`).
pub const DNS_MANAGE_HOSTED: u8 = 2;

/// Verification state of a mail domain check gate (`recv_verify_state` / `send_verify_state`).
pub const VERIFY_PENDING: u8 = 0;
/// Domain ownership and DNS checks passed.
pub const VERIFY_VERIFIED: u8 = 1;
/// Domain degraded after repeated failures.
pub const VERIFY_DEGRADED: u8 = 2;
/// Domain suspended by operator or gate.
pub const VERIFY_SUSPENDED: u8 = 3;

/// Returns `true` when `check` passes the outbound send gate (`send_gate_ok` and `Verified | Degraded`).
#[must_use]
#[inline]
pub const fn is_send_gate_ready(check: Option<&DomainCheckRecord>) -> bool {
  match check {
    Some(chk) => {
      chk.send_gate_ok && matches!(chk.send_verify_state, VERIFY_VERIFIED | VERIFY_DEGRADED)
    }
    None => false,
  }
}

/// Returns `true` when `domain` and its `check` permit outbound sending.
#[must_use]
#[inline]
pub const fn is_domain_send_ready(
  domain: &MailDomainRecord,
  check: Option<&DomainCheckRecord>,
) -> bool {
  domain.user_send_enabled
    && matches!(domain.bind_mode, BIND_MODE_SEND_ONLY | BIND_MODE_BOTH)
    && is_send_gate_ready(check)
}

/// DKIM RSA-2048 algorithm tag.
pub const DKIM_ALG_RSA2048: u8 = 1;
/// DKIM Ed25519 algorithm tag.
pub const DKIM_ALG_ED25519: u8 = 2;

/// Empty DKIM slot.
pub const DKIM_EMPTY: u8 = 0;
/// Warmup slot awaiting DNS propagation.
pub const DKIM_WARMUP: u8 = 1;
/// Active signing slot.
pub const DKIM_ACTIVE: u8 = 2;
/// Retiring slot kept for in-flight verification.
pub const DKIM_RETIRING: u8 = 3;
/// Immediately revoked slot.
pub const DKIM_REVOKED: u8 = 4;

/// Inbound message direction.
pub const DIRECTION_INBOUND: u8 = 0;
/// Outbound message direction.
pub const DIRECTION_OUTBOUND: u8 = 1;

/// Message accepted and stored.
pub const MESSAGE_STORED: u8 = 1;
/// Message queued for delivery.
pub const MESSAGE_QUEUED: u8 = 2;
/// Message delivered.
pub const MESSAGE_DELIVERED: u8 = 3;
/// Message bounced permanently.
pub const MESSAGE_BOUNCED: u8 = 4;

pub use smtp_codec::{ROUTE_CATCH_ALL, ROUTE_EXACT, ROUTE_PLUS_PREFIX};

/// Route action storing to a mailbox.
pub const ACTION_MAILBOX: u8 = 0;
/// Route action forwarding to a target.
pub const ACTION_FORWARD: u8 = 1;
/// Route action invoking a worker function.
pub const ACTION_WORKER: u8 = 2;
/// Route action rejecting with an SMTP code.
pub const ACTION_REJECT: u8 = 3;
/// Route action silently discarding.
pub const ACTION_DISCARD: u8 = 4;

/// Outbox entry pending delivery.
pub const OUTBOX_PENDING: u8 = 0;
/// Outbox entry leased by a host.
pub const OUTBOX_LEASED: u8 = 1;
/// Outbox entry delivered.
pub const OUTBOX_DELIVERED: u8 = 2;
/// Outbox entry permanently failed.
pub const OUTBOX_FAILED: u8 = 3;

/// Maximum causal hop depth permitted across inbound, forward, submit, and Worker paths.
pub const MAX_MAIL_HOP_DEPTH: u8 = 16;

/// Suppression caused by a permanent hard bounce (`InvalidRecipient`).
pub const SUPPRESS_HARD_BOUNCE: u8 = 1;
/// Suppression caused by an ARF/FBL spam complaint report.
pub const SUPPRESS_COMPLAINT: u8 = 2;
/// Manual operator suppression entry.
pub const SUPPRESS_MANUAL: u8 = 3;

/// Placement tier of one object body.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
pub enum Placement {
  /// Payload at most 16 KiB, kept inline-capable.
  #[default]
  Inline = 0,
  /// Payload between 16 KiB and 1 MiB, packed through `blob_pack`.
  Pack = 1,
  /// Payload larger than 1 MiB or multipart, direct erasure stripe.
  Erase = 2,
}

/// Determines the three-tier body placement from payload size.
#[inline]
pub fn placement_for_size(size_byte: usize) -> Placement {
  if size_byte <= 16 * 1024 {
    Placement::Inline
  } else if size_byte <= 1024 * 1024 {
    Placement::Pack
  } else {
    Placement::Erase
  }
}

/// Fixed-width binary reference to one immutable object body.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
pub struct ObjBlobRef {
  /// Logical bucket resource id owning the object.
  pub bucket_resource_id: u64,
  /// Structured integer coordinate of the deterministic object key.
  pub coord: MailBlobCoord,
  /// Payload size in bytes.
  pub size_byte: u64,
  /// Content hash of the payload bytes.
  pub content_hash: [u8; 32],
  /// Three-tier placement decision.
  pub placement: Placement,
}

/// CNAME delegation base row (`mail_cname_base`, id 18).
#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 18,
  name = "mail_cname_base",
  shard_by = "tenant_id",
  pk = "base_id",
  cdc = "row",
  write_policy = "control_plane_only"
)]
#[rel_index(
  id = 1,
  name = "idx_mail_cname_base_tenant_name",
  cols = ["tenant_id", "base_domain_norm"],
  unique = true
)]
pub struct CnameBaseRecord {
  /// Base identifier.
  pub base_id: u64,
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Normalized base domain name.
  pub base_domain_norm: String,
  /// Inheritance scope constant.
  pub scope: u8,
  /// Whether this row serves as the root PTR base.
  pub is_root_ptr_base: bool,
  /// Whether NS delegation has been verified.
  pub ns_verified: bool,
  /// Creation timestamp.
  pub created_ms: u64,
  /// Update timestamp.
  pub updated_ms: u64,
}

/// Cold configuration of one mail domain (`mail_domain`, id 32).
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
pub struct MailDomainRecord {
  /// Domain identifier.
  pub domain_id: u64,
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Normalized domain name.
  pub domain_norm: String,
  /// Inherited CNAME base identifier.
  pub cname_base_id: u64,
  /// Ownership verification token (16 bytes).
  pub verify_token: Vec<u8>,
  /// IPv4 sending pool identifier.
  pub ipv4_pool_id: u64,
  /// Preferred host identifier.
  pub preferred_host_id: Option<u64>,
  /// Whether users may send from this domain.
  pub user_send_enabled: bool,
  /// Whether users may receive on this domain.
  pub user_recv_enabled: bool,
  /// Domain bind mode (`BIND_MODE_RECV_ONLY`, `BIND_MODE_SEND_ONLY`, `BIND_MODE_BOTH`).
  pub bind_mode: u8,
  /// DNS management mode (`DNS_MANAGE_MANUAL`, `DNS_MANAGE_HOSTED`).
  pub dns_manage_mode: u8,
  /// Fallback platform `mail_cname_base.base_id` for SRS/ARC on recv-only forward (`0` = none).
  pub default_forward_base_id: u64,
  /// Assigned quota group identifier (`0` = none).
  pub quota_group_id: u64,
  /// Daily send quota.
  pub daily_send_quota: u32,
  /// Creation timestamp.
  pub created_ms: u64,
  /// Update timestamp.
  pub updated_ms: u64,
}

/// One encrypted DKIM key slot (`mail_dkim_key`, id 34).
#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 34,
  name = "mail_dkim_key",
  shard_by = "tenant_id",
  pk = ["domain_id", "slot"],
  cdc = "none",
  write_policy = "control_plane_only"
)]
pub struct DkimKeyRecord {
  /// Domain identifier.
  pub domain_id: u64,
  /// Slot index, `0` or `1`.
  pub slot: u8,
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Algorithm tag.
  pub alg: u8,
  /// Monotonic key generation.
  pub generation: u32,
  /// Rotation state constant.
  pub state: u8,
  /// Encryption key version.
  pub enc_key_ver: u32,
  /// Compact nonce-ciphertext-tag secret bytes.
  pub enc_secret: Vec<u8>,
  /// Promotion timestamp.
  pub promoted_ms: u64,
  /// End of retiring grace period.
  pub retire_until_ms: u64,
}

impl DkimKeyRecord {
  /// Whether the slot holds usable encrypted key material.
  pub fn has_secret(&self) -> bool {
    !self.enc_secret.is_empty() && matches!(self.state, DKIM_ACTIVE | DKIM_WARMUP | DKIM_RETIRING)
  }
}

/// Mail account with DRS password hash and storage counters (`mail_account`, id 35).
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
#[rel_index(
  id = 2,
  name = "idx_mail_account_principal",
  cols = ["tenant_id", "principal_id"],
  unique = false
)]
pub struct AccountRecord {
  /// Account identifier.
  pub account_id: u64,
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Domain identifier.
  pub domain_id: u64,
  /// Normalized local part.
  pub local_part_norm: String,
  /// Optional linked login principal.
  pub principal_id: Option<u64>,
  /// Fixed 49-byte DRS KDF hash.
  pub pw_hash: Vec<u8>,
  /// Storage quota in bytes.
  pub storage_quota_byte: u64,
  /// Exact storage bytes used by stored messages and attachments.
  pub storage_used_byte: u64,
  /// Daily send limit.
  pub daily_send_limit: u32,
  /// Whether sending is enabled.
  pub send_enabled: bool,
  /// Whether receiving is enabled.
  pub recv_enabled: bool,
  /// Whether the account is enabled.
  pub enabled: bool,
  /// Creation timestamp.
  pub created_ms: u64,
  /// Update timestamp.
  pub updated_ms: u64,
}

impl AccountRecord {
  /// Verifies a plaintext password against this account DRS KDF hash.
  pub fn verify_password(&self, password: &[u8]) -> bool {
    let Ok(arr) = <[u8; 49]>::try_from(self.pw_hash.as_slice()) else {
      return false;
    };
    drs_kdf::verify(password, &arr)
  }
}

/// Route rule inside one domain (`mail_route_rule`, id 36).
#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 36,
  name = "mail_route_rule",
  shard_by = "tenant_id",
  pk = ["domain_id", "priority", "rule_id"],
  cdc = "row",
  write_policy = "control_plane_only"
)]
#[rel_index(
  id = 1,
  name = "idx_mail_route_rule_domain",
  cols = ["tenant_id", "domain_id"],
  unique = false
)]
pub struct RouteRuleRecord {
  /// Domain identifier.
  pub domain_id: u64,
  /// Priority, lower wins.
  pub priority: u32,
  /// Rule identifier.
  pub rule_id: u64,
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Match kind constant.
  pub match_kind: u8,
  /// Match pattern.
  pub match_pattern: String,
  /// Action constant.
  pub action: u8,
  /// Optional action target.
  pub action_target: String,
  /// Whether matching stops further rules.
  pub stop_on_match: bool,
  /// Whether the rule is enabled.
  pub enabled: bool,
}

/// Stored mail message metadata (`mail_message`, id 37).
#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 37,
  name = "mail_message",
  shard_by = "tenant_id",
  pk = ["account_id", "message_id"],
  cdc = "row",
  write_policy = "control_plane_only"
)]
#[rel_index(
  id = 1,
  name = "idx_mail_message_folder_uid",
  cols = ["tenant_id", "account_id", "folder_id", "mailbox_uid"],
  unique = true
)]
#[rel_index(
  id = 2,
  name = "idx_mail_message_rfc",
  cols = ["tenant_id", "domain_id", "rfc_message_id"],
  unique = false
)]
#[rel_index(
  id = 3,
  name = "idx_mail_message_date",
  cols = ["tenant_id", "account_id", "internal_date_ms"],
  unique = false
)]
#[rel_index(
  id = 4,
  name = "idx_mail_message_modseq",
  cols = ["tenant_id", "account_id", "mod_seq"],
  unique = false
)]
#[rel_index(
  id = 5,
  name = "idx_mail_message_create_seq",
  cols = ["tenant_id", "account_id", "create_seq"],
  unique = false
)]
pub struct MessageRecord {
  /// Owning account identifier.
  pub account_id: u64,
  /// Message identifier.
  pub message_id: u64,
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Domain identifier.
  pub domain_id: u64,
  /// Direction constant.
  pub direction: u8,
  /// State constant.
  pub state: u8,
  /// Envelope sender.
  pub envelope_from: String,
  /// Encoded envelope recipients (`icode::encode::<Vec<String>>`).
  pub envelope_to_raw: Vec<u8>,
  /// RFC Message-ID header value.
  pub rfc_message_id: String,
  /// Subject text.
  pub subject: String,
  /// Snippet text.
  pub snippet: String,
  /// Authentication result bit mask.
  pub auth_result_mask: u16,
  /// Encoded raw `.eml` object reference (`icode::encode::<ObjBlobRef>`).
  pub raw_blob_raw: Vec<u8>,
  /// Raw RFC 5322 byte length (`RFC822.SIZE` / JMAP `size`, excluding duplicated attachments).
  pub raw_size_byte: u64,
  /// Total storage quota bytes (`raw_eml` plus stored attachment objects).
  pub storage_size_byte: u64,
  /// Number of attachments.
  pub attachment_cnt: u16,
  /// Folder identifier (`mail_folder.folder_id`).
  pub folder_id: u32,
  /// Per-folder `UIDVALIDITY` snapshot at message assignment.
  pub uid_validity: u32,
  /// Per-folder unique `UID` allocated from `mail_folder.next_uid`.
  pub mailbox_uid: u64,
  /// IMAP system flag bitmask (`MSG_FLAG_*`).
  pub flag_mask: u32,
  /// Custom keyword bitmask mapped by `mail_keyword_dict`.
  pub keyword_mask: u64,
  /// Account-monotonic creation sequence (`>= 2`, immutable after creation).
  pub create_seq: u64,
  /// Account-monotonic modification sequence (`>= 2`, bumped on state/flag/move updates).
  pub mod_seq: u64,
  /// Assigned thread identifier (`mail_thread`).
  pub thread_id: u64,
  /// Object reference locator kind (`BLOB_KIND_*`, `G00` reservation).
  pub blob_kind: u8,
  /// IMAP `INTERNALDATE` arrival timestamp in milliseconds.
  pub internal_date_ms: u64,
  /// Creation timestamp.
  pub created_ms: u64,
}

impl MessageRecord {
  /// Decodes the raw `.eml` object reference.
  pub fn raw_blob_ref(&self) -> Result<ObjBlobRef> {
    icode::decode_exact(&self.raw_blob_raw)
      .map_err(|_| Error::InvalidRow("message blob ref decode"))
  }

  /// Decodes the envelope recipient list.
  pub fn envelope_to_li(&self) -> Result<Vec<String>> {
    if self.envelope_to_raw.is_empty() {
      return Ok(Vec::new());
    }
    icode::decode_exact(&self.envelope_to_raw)
      .map_err(|_| Error::InvalidRow("envelope_to_li decode"))
  }
}

/// One attachment of a stored message (`mail_attachment`, id 38).
#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 38,
  name = "mail_attachment",
  shard_by = "tenant_id",
  pk = ["account_id", "message_id", "part_idx"],
  cdc = "none",
  write_policy = "control_plane_only"
)]
#[rel_index(
  id = 1,
  name = "idx_mail_attachment_account",
  cols = ["tenant_id", "account_id"],
  unique = false
)]
pub struct AttachmentRecord {
  /// Owning account identifier.
  pub account_id: u64,
  /// Owning message identifier.
  pub message_id: u64,
  /// MIME part index.
  pub part_idx: u16,
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// File name.
  pub file_name: String,
  /// Standard content type code.
  pub content_type_code: u16,
  /// Optional raw content type.
  pub content_type_raw: Option<String>,
  /// Disposition constant.
  pub disposition: u8,
  /// Attachment size in bytes.
  pub size_byte: u64,
  /// Encoded attachment body reference (`icode::encode::<ObjBlobRef>`).
  pub blob_raw: Vec<u8>,
}

impl AttachmentRecord {
  /// Decodes the attachment object reference.
  pub fn blob_ref(&self) -> Result<ObjBlobRef> {
    icode::decode_exact(&self.blob_raw).map_err(|_| Error::InvalidRow("attachment blob ref decode"))
  }
}

/// Outbound delivery task (`mail_outbox`, id 39).
#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 39,
  name = "mail_outbox",
  shard_by = "tenant_id",
  pk = "outbox_id",
  cdc = "none",
  write_policy = "control_plane_only"
)]
#[rel_index(
  id = 1,
  name = "idx_mail_outbox_dispatch",
  cols = ["tenant_id", "shard_bucket", "next_attempt_ms"],
  unique = false
)]
pub struct OutboxRecord {
  /// Outbox identifier.
  pub outbox_id: u64,
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Shard bucket derived from the outbox id.
  pub shard_bucket: u16,
  /// Domain identifier.
  pub domain_id: u64,
  /// Optional account identifier.
  pub account_id: Option<u64>,
  /// Message identifier.
  pub message_id: u64,
  /// Envelope sender.
  pub envelope_from: String,
  /// Recipient domain.
  pub rcpt_domain: String,
  /// Encoded recipient addresses (`icode::encode::<Vec<String>>`).
  pub rcpt_to_raw: Vec<u8>,
  /// Encoded raw message object reference (`icode::encode::<ObjBlobRef>`).
  pub raw_blob_raw: Vec<u8>,
  /// State constant.
  pub state: u8,
  /// Delivery attempt count.
  pub attempt_cnt: u16,
  /// Next attempt timestamp.
  pub next_attempt_ms: u64,
  /// Lease owner host identifier.
  pub lease_owner_host_id: u64,
  /// Lease expiration timestamp.
  pub lease_until_ms: u64,
  /// Monotonic CAS fence token incremented on every authoritative state transition.
  pub fence_token: u64,
  /// Last host identifier.
  pub last_host_id: Option<u64>,
  /// Last source IPv4 (4 bytes when present).
  pub last_src_v4_raw: Option<Vec<u8>>,
  /// Last source IPv6 (16 bytes when present).
  pub last_src_v6_raw: Option<Vec<u8>>,
  /// Last MX host.
  pub last_mx_host: String,
  /// Last SMTP status code.
  pub last_smtp_code: Option<u16>,
  /// Last error code.
  pub last_err_code: u16,
  /// Trace identifier.
  pub trace_id: u64,
  /// Causal hop depth.
  pub hop_depth: u8,
  /// Creation timestamp.
  pub created_ms: u64,
  /// Update timestamp.
  pub updated_ms: u64,
}

impl OutboxRecord {
  /// Decodes recipient addresses.
  pub fn rcpt_to_li(&self) -> Result<Vec<String>> {
    if self.rcpt_to_raw.is_empty() {
      return Ok(Vec::new());
    }
    icode::decode_exact(&self.rcpt_to_raw)
      .map_err(|_| Error::InvalidRow("outbox rcpt_to_li decode"))
  }

  /// Decodes the raw message object reference.
  pub fn raw_blob_ref(&self) -> Result<ObjBlobRef> {
    icode::decode_exact(&self.raw_blob_raw).map_err(|_| Error::InvalidRow("outbox blob ref decode"))
  }

  /// Sets `last_src_v4_raw` from an optional 4-byte IPv4 array.
  pub fn set_last_src_v4(&mut self, addr: Option<[u8; 4]>) {
    self.last_src_v4_raw = addr.map(|octets| octets.to_vec());
  }

  /// Sets `last_src_v6_raw` from an optional 16-byte IPv6 array.
  pub fn set_last_src_v6(&mut self, addr: Option<[u8; 16]>) {
    self.last_src_v6_raw = addr.map(|octets| octets.to_vec());
  }
}

/// Recipient suppression entry preventing repeated delivery to bounced/complained addresses
/// (`mail_suppression`, id 46).
#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 46,
  name = "mail_suppression",
  shard_by = "tenant_id",
  pk = ["account_id", "rcpt_norm"],
  cdc = "none",
  write_policy = "control_plane_only"
)]
pub struct MailSuppressionRecord {
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Account identifier (`0` denotes tenant-wide suppression across all accounts).
  pub account_id: u64,
  /// Normalized recipient address (lowercase, `<...>` and `+tag` stripped).
  pub rcpt_norm: String,
  /// Suppression reason (`SUPPRESS_HARD_BOUNCE`, `SUPPRESS_COMPLAINT`, `SUPPRESS_MANUAL`).
  pub reason: u8,
  /// Diagnostic detail recorded at suppression time.
  pub detail: String,
  /// Creation timestamp in milliseconds.
  pub created_ms: u64,
  /// Last update timestamp in milliseconds.
  pub updated_ms: u64,
}

/// Ordered list of all 28 static `rel` schemas registered by the mail module.
pub const MAIL_SCHEMA_LI: &[TableSchema] = &[
  CnameBaseRecord::SCHEMA,
  MailDomainRecord::SCHEMA,
  DomainCheckRecord::SCHEMA,
  DkimKeyRecord::SCHEMA,
  AccountRecord::SCHEMA,
  RouteRuleRecord::SCHEMA,
  MessageRecord::SCHEMA,
  AttachmentRecord::SCHEMA,
  OutboxRecord::SCHEMA,
  HostIpRecord::SCHEMA,
  HostHealthRecord::SCHEMA,
  IpPoolRecord::SCHEMA,
  IpPoolMemberRecord::SCHEMA,
  V6LeaseRecord::SCHEMA,
  MailAllocRow::SCHEMA,
  MAIL_DAILY_QUOTA_SCHEMA,
  MailSuppressionRecord::SCHEMA,
  MAIL_FORWARD_DEST_SCHEMA,
  MAIL_QUOTA_GROUP_SCHEMA,
  MAIL_QUOTA_GROUP_MEMBER_SCHEMA,
  MAIL_VERIFY_QUEUE_SCHEMA,
  MAIL_FORWARD_TOKEN_IDX_SCHEMA,
  MAIL_FOLDER_SCHEMA,
  MAIL_SYNC_STATE_SCHEMA,
  MAIL_VANISHED_SCHEMA,
  MAIL_KEYWORD_DICT_SCHEMA,
  MAIL_MESSAGE_META_SCHEMA,
  MAIL_THREAD_SCHEMA,
];
