//! Multi-tenant cloud mail control plane: static `rel` tables,
//! DRS-hashed accounts, DKIM rotation, generic DNS reading, EmailBinding,
//! and object-backed message bodies.

#![forbid(unsafe_code)]

mod adapter;
mod cname_base;
mod dkim;
mod dns_read;
mod domain;
mod email_binding;
mod error;
mod infra;
mod key;
mod mailbox;
mod message;
mod model;
mod model_infra;
mod outbox;
mod platform;
mod quota;
mod reclaim;
mod suppression;

pub use adapter::MailEngineAdapter;
pub use dkim::{
  DKIM_AAD_LEN, DkimKeyring, ED25519_SEED_LEN, RSA_PQ_SECRET_LEN, SECRET_OVERHEAD_LEN,
  decrypt_rsa_secret, decrypt_secret, dkim_aad, encrypt_secret, generate_ed25519_secret,
  generate_rsa_secret,
};
pub use dns_read::{DnsRecordCols, DnsRecordView, read_dns_records_for_owner};
pub use domain::{DKIM_RETIRE_MS, cname_slug, normalize_domain};
pub use email_binding::MailEmailBinding;
pub use error::{Error, Result};
pub use key::{
  attachment_object_key, blob_ref, forward_object_key, raw_object_key, worker_object_key,
};
pub use mailbox::{CreateAccountReq, OutboxReq, RouteRuleReq};
pub use outbox::{
  ClaimOutboxReq, CompleteOutboxReq, DeadLetterOutboxReq, TransferOutboxReq, is_outbox_claimable,
};
pub use ihash;
pub use message::{OutboundMessageInput, parse_mail_raw};
pub use model::{
  ACTION_DISCARD, ACTION_FORWARD, ACTION_MAILBOX, ACTION_REJECT, ACTION_WORKER, AccountRecord,
  AttachmentInput, AttachmentRecord, CnameBaseRecord, DIRECTION_INBOUND, DIRECTION_OUTBOUND,
  DKIM_ACTIVE, DKIM_ALG_ED25519, DKIM_ALG_RSA2048, DKIM_EMPTY, DKIM_RETIRING, DKIM_REVOKED,
  DKIM_WARMUP, DkimKeyRecord, DomainCheckRecord, InboundMessageInput, MAIL_SCHEMA_LI,
  MAX_MAIL_HOP_DEPTH, MESSAGE_BOUNCED, MESSAGE_DELIVERED, MESSAGE_QUEUED, MESSAGE_STORED,
  MailDailyQuotaRecord, MailDomainRecord, MailSuppressionRecord, MessageRecord, OUTBOX_DELIVERED,
  OUTBOX_FAILED, OUTBOX_LEASED, OUTBOX_PENDING, ObjBlobRef, OutboxRecord, Placement,
  QUOTA_SCOPE_ACCOUNT, QUOTA_SCOPE_DOMAIN, ROUTE_CATCH_ALL, ROUTE_EXACT, ROUTE_PLUS_PREFIX,
  RouteRuleRecord, SCOPE_PER_DOMAIN, SCOPE_PLATFORM_DEFAULT, SCOPE_TENANT_GLOBAL,
  SUPPRESS_COMPLAINT, SUPPRESS_HARD_BOUNCE, SUPPRESS_MANUAL, VERIFY_DEGRADED, VERIFY_PENDING,
  VERIFY_SUSPENDED, VERIFY_VERIFIED, placement_for_size,
};
pub use model_infra::{
  HEALTH_DEGRADED, HEALTH_DRAINING, HEALTH_OFFLINE, HEALTH_ONLINE, HostHealthRecord, HostIpRecord,
  IpPoolMemberRecord, IpPoolRecord, MAIL_ALLOC_SCHEMA, MailAllocRow, V6_ACTIVE, V6_COOLDOWN,
  V6_RETIRED, V6LeaseRecord,
};
pub use platform::{
  MailPlane, RelTxnRawWriter, current_ms, register_mail_schemas, schema_to_table_meta,
};
pub use quota::{MS_PER_UTC_DAY, utc_day_bucket};
pub use reclaim::ReclaimReport;
pub use suppression::{SuppressRecipientReq, normalize_suppression_rcpt};
