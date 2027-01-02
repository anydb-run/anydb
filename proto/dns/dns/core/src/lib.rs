//! Authoritative DNS open engine: `rel` native static zone/record tables
//! and stateless dynamic synthesis.

#![forbid(unsafe_code)]

mod adapter;
mod backoff;
mod control;
mod error;
mod mail_scope;
mod model;
mod platform;
mod synth;
mod validate;
mod zone;

pub use adapter::DnsEngineAdapter;
pub use backoff::conflict_backoff_wait;
pub use control::RecordUpsertReq;
pub use dns_wire::encode_name_wire;
pub use error::{Error, Result};
pub use mail_scope::{
  CnameBaseScope, DkimKeySlotCols, DkimKeySlotView, GLOBAL_NAME_KIND_MAIL_DOMAIN,
  GLOBAL_NAME_KIND_MAIL_DOMAIN_ID, dkim_key_handle, load_tenant_row, lookup_mail_domain_tenant,
  read_dkim_key_slot, require_col, scope_allowed, tenant_candidates,
};
pub use model::{
  DNS_ALLOC_SCHEMA, DNS_RECORD_SCHEMA, DNS_SCHEMA_LI, DNS_ZONE_SCHEMA, DnsAllocCategory,
  DnsAllocRow, DnsAllocRowKey, RecordRecord, RecordRecordKey, ZONE_SYSTEM, ZONE_TENANT, ZoneRecord,
  ZoneRecordKey,
};
pub use platform::{DNS_ALLOC_TABLE, DnsPlane, register_dns_schemas};
pub use synth::{
  DKIM_ACTIVE, DKIM_ALG_ED25519, DKIM_ALG_RSA2048, DkimOpenReq, FcrdnsSynthesis, SpfSynthesis,
  SynthRecord, Zeroizing, decrypt_dkim_txt_value, dkim_txt_value_from_secret, explicit_first,
  open_dkim_secret, seal_dkim_secret, synth_dkim_txt, synth_dkim_txt_value, synth_fcrdns, synth_mx,
  synth_spf,
};
pub use validate::{
  DnsRowOp, MAX_RDATA_LEN, MAX_RECORD_TTL, validate_record_row, validate_zone_row,
};
pub use zone::RecordReq;
