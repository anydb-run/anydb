//! Built-in domain ownership verification, DKIM/SPF/DMARC/MX compliance and
//! physical-node IPv6 FCrDNS patrol service.

#![forbid(unsafe_code)]

mod config;
mod error;
mod lookup;
mod mail_rel;
mod verify;

pub use config::{VerifyConfig, load_verify_config, parse_verify_config};
pub use error::{Error, Result};
pub use lookup::{HioLookup, LookupSpi};
pub use mail_auth_core::DkimKeyring;
pub use mail_rel::{
  MailVerifyCols, VERIFY_DEGRADED, VERIFY_PENDING, VERIFY_SUSPENDED, VERIFY_VERIFIED,
  VerifyDomainCheck,
};
pub use verify::{
  DIAG_DKIM, DIAG_DMARC, DIAG_MX, DIAG_OWNERSHIP, DIAG_RP, DIAG_SPF, DomainEventPayload,
  NoopVerifyEmitter, VerifyReport, VerifyReq, dkim_public_txt_from_secret, patrol_nodes,
  reverse_name, txt_qtype, verify_domain,
};
