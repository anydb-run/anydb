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
mod model_forward;
mod model_infra;
mod model_meta;
mod model_quota;
mod model_sync;
mod outbox;
mod platform;
mod quota;
mod quota_group;
mod reclaim;
mod route_cycle;
mod suppression;
mod sync;
mod thread;

pub use adapter::MailEngineAdapter;
pub use anydb_rel_sys::{VERIFY_QUEUE_BUCKET_CNT, verify_queue_bucket};
pub use cname_base::CnameBaseScope;
pub use dkim::{
  DkimEnsureResult, DkimKeyring, DkimPublicSlot, ED25519_SEED_LEN, RSA_PQ_SECRET_LEN,
  SECRET_OVERHEAD_LEN, Zeroizing, decrypt_rsa_secret, decrypt_secret, dkim_aad,
  dkim_ed25519_public_txt, dkim_rsa_public_txt, dkim_txt_value_from_secret, encrypt_secret,
  generate_ed25519_secret, generate_rsa_secret,
};
pub use dns_read::{DnsRecordCols, DnsRecordView, read_dns_records_for_owner};
pub use domain::{
  CreateDomainReq, DKIM_RETIRE_MS, ForwardDestBounceReq, forward_outbox_dest_key, normalize_domain,
  normalize_forward_dest,
};
pub use email_binding::{
  DomainRecipientGroup, MailEmailBinding, group_recipients_by_domain, split_mailbox_norm,
};
pub use error::{Error, Result};
pub use folder::{CreateFolderReq, RenameFolderReq};
pub use ihash;
pub use key::{
  MailBlobCoord, attachment_object_key, blob_ref, coord_blob_ref, forward_object_key,
  raw_object_key, worker_object_key,
};
pub use keyword::SetMessageKeywordReq;
pub use mailbox::{CreateAccountReq, OutboxReq, RouteRuleReq};
pub use message::{OutboundMessageInput, ParsedInboundReq, parse_mail_raw};
pub use model::{
  ACTION_DISCARD, ACTION_FORWARD, ACTION_MAILBOX, ACTION_REJECT, ACTION_WORKER, AccountRecord,
  AttachmentInput, AttachmentRecord, BIND_MODE_BOTH, BIND_MODE_RECV_ONLY, BIND_MODE_SEND_ONLY,
  CnameBaseRecord, DIRECTION_INBOUND, DIRECTION_OUTBOUND, DKIM_ACTIVE, DKIM_ALG_ED25519,
  DKIM_ALG_RSA2048, DKIM_EMPTY, DKIM_RETIRING, DKIM_REVOKED, DKIM_WARMUP, DNS_MANAGE_HOSTED,
  DNS_MANAGE_MANUAL, DkimKeyRecord, DomainCheckRecord, InboundMessageInput, MAIL_SCHEMA_LI,
  MAX_MAIL_HOP_DEPTH, MESSAGE_BOUNCED, MESSAGE_DELIVERED, MESSAGE_QUEUED, MESSAGE_STORED,
  MailDailyQuotaRecord, MailDomainRecord, MailSuppressionRecord, MessageRecord, OUTBOX_DELIVERED,
  OUTBOX_FAILED, OUTBOX_LEASED, OUTBOX_PENDING, ObjBlobRef, OutboxRecord, Placement,
  QUOTA_SCOPE_ACCOUNT, QUOTA_SCOPE_DOMAIN, ROUTE_CATCH_ALL, ROUTE_EXACT, ROUTE_PLUS_PREFIX,
  RouteRuleRecord, SCOPE_PER_DOMAIN, SCOPE_PLATFORM_DEFAULT, SCOPE_TENANT_GLOBAL,
  SUPPRESS_COMPLAINT, SUPPRESS_HARD_BOUNCE, SUPPRESS_MANUAL, VERIFY_DEGRADED, VERIFY_PENDING,
  VERIFY_SUSPENDED, VERIFY_VERIFIED, is_domain_send_ready, is_send_gate_ready, placement_for_size,
};
pub use model_folder::{
  BLOB_KIND_MAILBOX, BLOB_KIND_STAGING, DEFAULT_SYSTEM_FOLDERS, FIRST_CUSTOM_FOLDER_ID,
  FOLDER_ARCHIVE, FOLDER_DRAFTS, FOLDER_INBOX, FOLDER_JUNK, FOLDER_SENT, FOLDER_TRASH,
  MAIL_FOLDER_SCHEMA, MSG_FLAG_ANSWERED, MSG_FLAG_DELETED, MSG_FLAG_DRAFT, MSG_FLAG_FLAGGED,
  MSG_FLAG_JUNK, MSG_FLAG_SEEN, MailFolderRecord, SPECIAL_USE_ALL, SPECIAL_USE_ARCHIVE,
  SPECIAL_USE_DRAFTS, SPECIAL_USE_FLAGGED, SPECIAL_USE_INBOX, SPECIAL_USE_JUNK, SPECIAL_USE_NONE,
  SPECIAL_USE_SENT, SPECIAL_USE_TRASH,
};
pub use model_forward::{
  FWD_DEST_BOUNCED, FWD_DEST_PENDING, FWD_DEST_REVOKED, FWD_DEST_VERIFIED, FWD_REVOKE_HARD_BOUNCE,
  FWD_TOKEN_CONFIRM, FWD_TOKEN_OPTOUT, MAIL_FORWARD_DEST_SCHEMA, MAIL_FORWARD_TOKEN_IDX_SCHEMA,
  MailForwardDestRecord, MailForwardDestRecordKey, MailForwardTokenIdxRecord,
  MailForwardTokenIdxRecordKey,
};
pub use model_infra::{
  HEALTH_DEGRADED, HEALTH_DRAINING, HEALTH_OFFLINE, HEALTH_ONLINE, HostHealthRecord, HostIpRecord,
  IpPoolMemberRecord, IpPoolRecord, MAIL_ALLOC_SCHEMA, MailAllocCategory, MailAllocRow,
  MailAllocRowKey, V6_ACTIVE, V6_COOLDOWN, V6_RETIRED, V6LeaseRecord,
};
pub use model_meta::{
  MAIL_KEYWORD_DICT_SCHEMA, MAIL_MESSAGE_META_SCHEMA, MAIL_THREAD_SCHEMA, MAIL_VERIFY_QUEUE_SCHEMA,
  MAX_CUSTOM_KEYWORDS, MailKeywordDictRecord, MailMessageMetaRecord, MailThreadRecord,
  MailVerifyQueueRecord, MailVerifyQueueRecordKey, TRIGGER_KIND_BINDING, TRIGGER_KIND_FOLLOWUP,
  TRIGGER_KIND_MANUAL, TRIGGER_KIND_SCHEDULED, VERIFY_EXPIRED,
};
pub use model_quota::{
  MAIL_DAILY_QUOTA_SCHEMA, MAIL_QUOTA_GROUP_MEMBER_SCHEMA, MAIL_QUOTA_GROUP_SCHEMA,
  MailQuotaGroupMemberRecord, MailQuotaGroupMemberRecordKey, MailQuotaGroupRecord,
  MailQuotaGroupRecordKey, QUOTA_MEMBER_ACCOUNT, QUOTA_MEMBER_DOMAIN, QUOTA_MEMBER_TENANT,
  QUOTA_SCOPE_FORWARD, QUOTA_SCOPE_GROUP, QUOTA_SCOPE_TENANT,
};
pub use model_sync::{
  INITIAL_MOD_SEQ_FLOOR, MAIL_SYNC_STATE_SCHEMA, MAIL_VANISHED_SCHEMA, MailSyncStateRecord,
  MailVanishedRecord,
};
pub use outbox::{
  ClaimOutboxReq, CompleteOutboxReq, DeadLetterOutboxReq, TransferOutboxReq, is_outbox_claimable,
};
pub use platform::{MailPlane, RelTxnRawWriter, current_ms, register_mail_schemas};
pub use quota::{
  MS_PER_UTC_DAY, QUOTA_SCOPE_FORWARD_DOMAIN, QUOTA_SCOPE_FORWARD_TENANT, QuotaTrafficKind,
  utc_day_bucket,
};
pub use quota_group::{
  MAX_TZ_OFFSET_MIN, MIN_TZ_OFFSET_MIN, QuotaGroupUsageToday, UpsertQuotaGroupReq,
  group_day_bucket, seconds_until_next_reset,
};
pub use reclaim::{
  MAIL_EVENT_PAYLOAD_MAGIC, MAIL_EVENT_PAYLOAD_VERSION, MailEventPayload, ReclaimReport,
};
pub use route_cycle::{MAX_ROUTE_CYCLE_DEPTH, route_matches};
pub use suppression::{SuppressRecipientReq, normalize_suppression_rcpt};
pub use sync::{MoveMessageReq, SetMessageFlagsReq, VanishedChanges};
pub use thread::{
  ParsedThreadMeta, normalize_msg_id, normalize_subject_base, parse_thread_headers,
};
