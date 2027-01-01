//! Built-in domain ownership verification, DKIM/SPF/DMARC/MX compliance and
//! physical-node IPv6 FCrDNS patrol service.

#![forbid(unsafe_code)]

mod config;
mod error;
mod lookup;
mod mail_rel;
mod probe;
mod queue;
mod verify;

pub use anydb_rel_sys::{
  DomainCheckRecord as VerifyDomainCheck, VERIFY_QUEUE_BUCKET_CNT, verify_queue_bucket,
};
pub use config::{VerifyConfig, load_verify_config, parse_verify_config};
pub use error::{Error, Result};
pub use lookup::{HioLookup, LookupSpi, decode_txt_rrset};
pub use mail_auth_core::DkimKeyring;
pub use mail_rel::{
  MailVerifyCols, TRIGGER_KIND_BINDING, TRIGGER_KIND_FOLLOWUP, TRIGGER_KIND_MANUAL,
  TRIGGER_KIND_SCHEDULED, VERIFY_DEGRADED, VERIFY_EXPIRED, VERIFY_PENDING, VERIFY_SUSPENDED,
  VERIFY_VERIFIED,
};
pub use probe::{dkim_public_txt_from_secret, patrol_nodes, reverse_name};
pub use queue::{QueueClaimReq, apply_jitter, claim_due_verify_queue};
pub use verify::{
  DIAG_DKIM, DIAG_DMARC, DIAG_MX, DIAG_OWNERSHIP, DIAG_RP, DIAG_SPF, DomainEventPayload,
  NoopVerifyEmitter, VerifyReport, VerifyReq, manual_refresh_domain, verify_domain,
  verify_domain_binding, verify_domain_cold,
};
