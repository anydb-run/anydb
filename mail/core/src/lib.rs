//! Multi-tenant cloud mail control plane: 13 orthogonal binary tables,
//! DRS-hashed accounts, DKIM rotation and object-backed message bodies.

mod adapter;
mod dkim;
mod domain;
mod error;
mod infra;
mod key;
mod mailbox;
mod model;
mod platform;
mod view;

pub use adapter::MailEngineAdapter;
pub use dkim::{
  ED25519_SEED_LEN, RSA_PQ_SECRET_LEN, SECRET_OVERHEAD_LEN, decrypt_rsa_secret, decrypt_secret,
  dkim_aad, dkim_key_seed, encrypt_secret, generate_ed25519_secret, generate_rsa_secret,
};
pub use domain::{DKIM_RETIRE_MS, cname_slug, current_ms, normalize_domain};
pub use error::{Error, Result};
pub use key::{
  account_local_index, account_pk, account_principal_index, attachment_object_key, attachment_pk,
  blob_ref, domain_global_key, domain_global_value, domain_name_index, domain_pk, host_ip_pk,
  host_name_index, ip_pool_pk, message_pk, outbox_pk, raw_object_key, route_rule_pk, v6_lease_pk,
};
pub use mailbox::{
  CreateAccountReq, OutboundMessageInput, OutboxReq, RouteRuleReq, parse_mail_raw,
};
pub use model::{
  ACTION_DISCARD, ACTION_FORWARD, ACTION_MAILBOX, ACTION_REJECT, ACTION_WORKER, AccountRecord,
  AttachmentInput, AttachmentRecord, DIRECTION_INBOUND, DIRECTION_OUTBOUND, DKIM_ACTIVE,
  DKIM_ALG_ED25519, DKIM_ALG_RSA2048, DKIM_EMPTY, DKIM_RETIRING, DKIM_REVOKED, DKIM_WARMUP,
  DkimKeyRecord, DomainCheckRecord, HEALTH_DEGRADED, HEALTH_DRAINING, HEALTH_OFFLINE,
  HEALTH_ONLINE, HostHealthRecord, HostIpRecord, InboundMessageInput, IpPoolMemberRecord,
  IpPoolRecord, MESSAGE_BOUNCED, MESSAGE_DELIVERED, MESSAGE_QUEUED, MESSAGE_STORED,
  MailDomainRecord, MessageRecord, OUTBOX_DELIVERED, OUTBOX_FAILED, OUTBOX_LEASED, OUTBOX_PENDING,
  ObjBlobRef, OutboxRecord, Placement, ROUTE_CATCH_ALL, ROUTE_EXACT, ROUTE_PLUS_PREFIX,
  RouteRuleRecord, V6_ACTIVE, V6_COOLDOWN, V6_RETIRED, V6LeaseRecord, VERIFY_DEGRADED,
  VERIFY_PENDING, VERIFY_SUSPENDED, VERIFY_VERIFIED, placement_for_size,
};
pub use platform::{MAIL_ALLOC_TABLE, MailPlane};
pub use view::MailCursor;
