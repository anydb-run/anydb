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
mod folder;
mod infra;
mod key;
mod keyword;
mod mailbox;
mod message;
mod message_ops;
mod model;
mod model_folder;
mod model_infra;
mod model_meta;
mod model_sync;
mod outbox;
mod platform;
mod quota;
mod reclaim;
mod suppression;
mod sync;
mod thread;

pub use adapter::MailEngineAdapter;
pub use dkim::{
  DKIM_AAD_LEN, DkimKeyring, ED25519_SEED_LEN, RSA_PQ_SECRET_LEN, SECRET_OVERHEAD_LEN,
  decrypt_rsa_secret, decrypt_secret, dkim_aad, encrypt_secret, generate_ed25519_secret,
  generate_rsa_secret,
};
pub use dns_read::{DnsRecordCols, DnsRecordView, read_dns_records_for_owner};
pub use domain::{DKIM_RETIRE_MS, cname_slug, normalize_domain};
pub use email_binding::{
  DomainRecipientGroup, MailEmailBinding, group_recipients_by_domain, split_mailbox_norm,
};
pub use error::{Error, Result};
pub use folder::{CreateFolderReq, RenameFolderReq};
pub use ihash;
pub use key::{
  attachment_object_key, blob_ref, forward_object_key, raw_object_key, worker_object_key,
};
pub use keyword::SetMessageKeywordReq;
pub use mailbox::{CreateAccountReq, OutboxReq, RouteRuleReq};
pub use message::{OutboundMessageInput, ParsedInboundReq, parse_mail_raw};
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
pub use model_folder::{
  BLOB_KIND_MAILBOX, BLOB_KIND_STAGING, DEFAULT_SYSTEM_FOLDERS, FIRST_CUSTOM_FOLDER_ID,
  FOLDER_ARCHIVE, FOLDER_DRAFTS, FOLDER_INBOX, FOLDER_JUNK, FOLDER_SENT, FOLDER_TRASH,
  MAIL_FOLDER_SCHEMA, MSG_FLAG_ANSWERED, MSG_FLAG_DELETED, MSG_FLAG_DRAFT, MSG_FLAG_FLAGGED,
  MSG_FLAG_JUNK, MSG_FLAG_SEEN, MailFolderRecord, SPECIAL_USE_ALL, SPECIAL_USE_ARCHIVE,
  SPECIAL_USE_DRAFTS, SPECIAL_USE_FLAGGED, SPECIAL_USE_INBOX, SPECIAL_USE_JUNK, SPECIAL_USE_NONE,
  SPECIAL_USE_SENT, SPECIAL_USE_TRASH,
};
pub use model_infra::{
  HEALTH_DEGRADED, HEALTH_DRAINING, HEALTH_OFFLINE, HEALTH_ONLINE, HostHealthRecord, HostIpRecord,
  IpPoolMemberRecord, IpPoolRecord, MAIL_ALLOC_SCHEMA, MailAllocCategory, MailAllocRow,
  MailAllocRowKey, V6_ACTIVE, V6_COOLDOWN, V6_RETIRED, V6LeaseRecord,
};
pub use model_meta::{
  MAIL_KEYWORD_DICT_SCHEMA, MAIL_MESSAGE_META_SCHEMA, MAIL_THREAD_SCHEMA, MAX_CUSTOM_KEYWORDS,
  MailKeywordDictRecord, MailMessageMetaRecord, MailThreadRecord,
};
pub use model_sync::{
  INITIAL_MOD_SEQ_FLOOR, MAIL_SYNC_STATE_SCHEMA, MAIL_VANISHED_SCHEMA, MailSyncStateRecord,
  MailVanishedRecord,
};
pub use outbox::{
  ClaimOutboxReq, CompleteOutboxReq, DeadLetterOutboxReq, TransferOutboxReq, is_outbox_claimable,
};
pub use platform::{
  MailPlane, RelTxnRawWriter, current_ms, register_mail_schemas, schema_to_table_meta,
};
pub use quota::{MS_PER_UTC_DAY, utc_day_bucket};
pub use reclaim::{
  MAIL_EVENT_PAYLOAD_MAGIC, MAIL_EVENT_PAYLOAD_VERSION, MailEventPayload, ReclaimReport,
};
pub use suppression::{SuppressRecipientReq, normalize_suppression_rcpt};
pub use sync::{MoveMessageReq, SetMessageFlagsReq, VanishedChanges};
pub use thread::{
  ParsedThreadMeta, normalize_msg_id, normalize_subject_base, parse_thread_headers,
};
