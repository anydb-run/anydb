//! Versioned binary records of the 13 mail system tables.

/// Verification state of a mail domain check row.
pub const VERIFY_PENDING: u8 = 0;
/// Domain ownership and DNS checks passed.
pub const VERIFY_VERIFIED: u8 = 1;
/// Domain degraded after repeated failures.
pub const VERIFY_DEGRADED: u8 = 2;
/// Domain suspended by operator or gate.
pub const VERIFY_SUSPENDED: u8 = 3;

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

/// Route rule exact local-part match.
pub const ROUTE_EXACT: u8 = 0;
/// Route rule `+` sub-address prefix match.
pub const ROUTE_PLUS_PREFIX: u8 = 1;
/// Route rule catch-all match.
pub const ROUTE_CATCH_ALL: u8 = 2;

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

/// Host health online.
pub const HEALTH_ONLINE: u8 = 0;
/// Host health degraded.
pub const HEALTH_DEGRADED: u8 = 1;
/// Host draining.
pub const HEALTH_DRAINING: u8 = 2;
/// Host offline.
pub const HEALTH_OFFLINE: u8 = 3;

/// IPv6 lease active.
pub const V6_ACTIVE: u8 = 0;
/// IPv6 lease cooling down.
pub const V6_COOLDOWN: u8 = 1;
/// IPv6 lease retired.
pub const V6_RETIRED: u8 = 2;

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
  /// Hash of the deterministic object key.
  pub obj_key_hash: u64,
  /// Payload size in bytes.
  pub size_byte: u64,
  /// Content hash of the payload bytes.
  pub content_hash: [u8; 32],
  /// Three-tier placement decision.
  pub placement: Placement,
}

/// Cold configuration of one mail domain.
#[derive(Debug, Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
pub struct MailDomainRecord {
  /// Domain identifier.
  pub domain_id: u64,
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Normalized domain name.
  pub domain_norm: String,
  /// Inherited CNAME base identifier.
  pub cname_base_id: u64,
  /// Ownership verification token.
  pub verify_token: [u8; 16],
  /// IPv4 sending pool identifier.
  pub ipv4_pool_id: u64,
  /// Preferred host identifier.
  pub preferred_host_id: Option<u64>,
  /// Whether users may send from this domain.
  pub user_send_enabled: bool,
  /// Whether users may receive on this domain.
  pub user_recv_enabled: bool,
  /// Daily send quota.
  pub daily_send_quota: u32,
  /// Creation timestamp.
  pub created_ms: u64,
  /// Update timestamp.
  pub updated_ms: u64,
}

/// High-frequency domain verification state.
#[derive(Debug, Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
pub struct DomainCheckRecord {
  /// Domain identifier.
  pub domain_id: u64,
  /// Verify state constant.
  pub verify_state: u8,
  /// Whether sends are allowed.
  pub send_gate_ok: bool,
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
  /// Consecutive check failure count.
  pub consecutive_fail_cnt: u16,
  /// Grace deadline before suspension.
  pub grace_until_ms: u64,
  /// Next scheduled check timestamp.
  pub next_check_ms: u64,
  /// Last check result code.
  pub last_check_code: u16,
  /// Last check timestamp.
  pub last_check_ms: u64,
}

/// One encrypted DKIM key slot.
#[derive(Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
pub struct DkimKeyRecord {
  /// Domain identifier.
  pub domain_id: u64,
  /// Slot index, `0` or `1`.
  pub slot: u8,
  /// Algorithm tag.
  pub alg: u8,
  /// Monotonic key generation.
  pub generation: u32,
  /// Rotation state constant.
  pub state: u8,
  /// Encryption key version.
  pub enc_key_ver: u8,
  /// Compact nonce-ciphertext-tag secret bytes.
  pub enc_secret: Vec<u8>,
  /// Promotion timestamp.
  pub promoted_ms: u64,
  /// End of retiring grace period.
  pub retire_until_ms: u64,
}

/// Mail account with insert-time DRS password hash and storage counters.
#[derive(Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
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
  pub pw_hash: [u8; 49],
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
  /// Reserved IMAP UID validity.
  pub uid_validity: u32,
  /// Reserved IMAP next UID.
  pub next_uid: u64,
  /// Creation timestamp.
  pub created_ms: u64,
  /// Update timestamp.
  pub updated_ms: u64,
}

/// Route rule inside one domain.
#[derive(Clone, Debug, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
pub struct RouteRuleRecord {
  /// Rule identifier.
  pub rule_id: u64,
  /// Domain identifier.
  pub domain_id: u64,
  /// Priority, lower wins.
  pub priority: u32,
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

/// Stored mail message metadata.
#[derive(Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
pub struct MessageRecord {
  /// Message identifier.
  pub message_id: u64,
  /// Owning account identifier.
  pub account_id: u64,
  /// Domain identifier.
  pub domain_id: u64,
  /// Direction constant.
  pub direction: u8,
  /// State constant.
  pub state: u8,
  /// Envelope sender.
  pub envelope_from: String,
  /// Envelope recipients.
  pub envelope_to_li: Vec<String>,
  /// RFC Message-ID header value.
  pub rfc_message_id: String,
  /// Subject text.
  pub subject: String,
  /// Snippet text.
  pub snippet: String,
  /// Authentication result bit mask.
  pub auth_result_mask: u16,
  /// Raw `.eml` object reference.
  pub raw_blob_ref: ObjBlobRef,
  /// Total size of raw message plus attachments.
  pub total_size_byte: u64,
  /// Number of attachments.
  pub attachment_cnt: u16,
  /// Reserved folder identifier.
  pub folder_id: u32,
  /// Reserved UID validity.
  pub uid_validity: u32,
  /// Reserved mailbox UID.
  pub mailbox_uid: u64,
  /// Reserved flag mask.
  pub flag_mask: u32,
  /// Reserved modification sequence.
  pub mod_seq: u64,
  /// Creation timestamp.
  pub created_ms: u64,
}

/// One attachment of a stored message.
#[derive(Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
pub struct AttachmentRecord {
  /// Owning account identifier.
  pub account_id: u64,
  /// Owning message identifier.
  pub message_id: u64,
  /// MIME part index.
  pub part_idx: u16,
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
  /// Attachment body reference.
  pub blob_ref: ObjBlobRef,
}

/// Outbound delivery task.
#[derive(Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
pub struct OutboxRecord {
  /// Outbox identifier.
  pub outbox_id: u64,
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
  /// Recipient addresses.
  pub rcpt_to_li: Vec<String>,
  /// Raw message object reference.
  pub raw_blob_ref: ObjBlobRef,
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
  /// Last host identifier.
  pub last_host_id: Option<u64>,
  /// Last source IPv4.
  pub last_src_v4: Option<[u8; 4]>,
  /// Last source IPv6.
  pub last_src_v6: Option<[u8; 16]>,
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

/// Node IP report row.
#[derive(Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
pub struct HostIpRecord {
  /// Host identifier.
  pub host_id: u64,
  /// Unique host name.
  pub host_name: String,
  /// Role bit mask.
  pub role_mask: u16,
  /// Public IPv4 addresses.
  pub ipv4_li: Vec<[u8; 4]>,
  /// Optional `/64` prefix.
  pub v6_prefix: Option<[u8; 8]>,
  /// Whether the reverse zone is delegated.
  pub v6_ptr_delegated: bool,
  /// Selection weight.
  pub weight: u16,
  /// Report timestamp.
  pub reported_ms: u64,
}

/// Node health row.
#[derive(Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
pub struct HostHealthRecord {
  /// Host identifier.
  pub host_id: u64,
  /// Health state constant.
  pub health_state: u8,
  /// Whether IPv6 egress works.
  pub v6_egress_ok: bool,
  /// Whether IPv6 PTR is ready.
  pub v6_ptr_ready: bool,
  /// Last heartbeat timestamp.
  pub last_heartbeat_ms: u64,
  /// Last self-check timestamp.
  pub last_self_check_ms: u64,
  /// Last PTR check timestamp.
  pub last_ptr_check_ms: u64,
}

/// Logical sending IP pool.
#[derive(Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
pub struct IpPoolRecord {
  /// Pool identifier.
  pub pool_id: u64,
  /// Unique pool name.
  pub pool_name: String,
  /// Whether IPv6 is preferred.
  pub prefer_v6: bool,
  /// Whether the pool is enabled.
  pub enabled: bool,
  /// Update timestamp.
  pub updated_ms: u64,
}

/// One host membership in a sending pool.
#[derive(Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
pub struct IpPoolMemberRecord {
  /// Pool identifier.
  pub pool_id: u64,
  /// Host identifier.
  pub host_id: u64,
  /// Address family tag.
  pub family_u8: u8,
  /// Address key bytes.
  pub addr_key: Vec<u8>,
  /// Optional IPv4 address.
  pub addr_v4: Option<[u8; 4]>,
  /// Optional `/64` prefix.
  pub v6_prefix: Option<[u8; 8]>,
  /// Selection weight.
  pub weight: u16,
  /// Whether the member is enabled.
  pub enabled: bool,
}

/// Per-domain per-host IPv6 lease.
#[derive(Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
pub struct V6LeaseRecord {
  /// Domain identifier.
  pub domain_id: u64,
  /// Host identifier.
  pub host_id: u64,
  /// Full IPv6 address.
  pub ipv6_addr: [u8; 16],
  /// Interface identifier.
  pub iid: u64,
  /// Lease state constant.
  pub state: u8,
  /// Cooldown deadline.
  pub cooldown_until_ms: u64,
  /// Soft bounce count.
  pub soft_bounce_cnt: u32,
  /// Hard bounce count.
  pub hard_bounce_cnt: u32,
  /// Update timestamp.
  pub updated_ms: u64,
}

impl AccountRecord {
  /// Verifies a plaintext password against this account DRS KDF hash.
  pub fn verify_password(&self, password: &[u8]) -> bool {
    drs_kdf::verify(password, &self.pw_hash)
  }
}

impl DkimKeyRecord {
  /// Whether the slot holds usable encrypted key material.
  pub fn has_secret(&self) -> bool {
    !self.enc_secret.is_empty() && self.state != DKIM_EMPTY && self.state != DKIM_REVOKED
  }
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
