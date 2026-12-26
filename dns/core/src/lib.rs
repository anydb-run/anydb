//! Authoritative DNS open engine: `rel` native static zone/record tables
//! and stateless dynamic synthesis.

#![forbid(unsafe_code)]

mod adapter;
mod error;
mod model;
mod platform;
mod synth;
mod zone;

pub use adapter::DnsEngineAdapter;
pub use error::{Error, Result};
pub use model::{
  DNS_ALLOC_SCHEMA, DNS_RECORD_SCHEMA, DNS_SCHEMA_LI, DNS_ZONE_SCHEMA, DnsAllocCategory,
  DnsAllocRow, DnsAllocRowKey, RecordRecord, RecordRecordKey, ZONE_SYSTEM, ZONE_TENANT, ZoneRecord,
  ZoneRecordKey,
};
pub use platform::{DNS_ALLOC_TABLE, DnsPlane, register_dns_schemas, schema_to_table_meta};
pub use synth::{
  FcrdnsSynthesis, SpfSynthesis, SynthRecord, cname_slug, encode_name_wire, explicit_first,
  parse_cname_slug, synth_dkim_txt, synth_fcrdns, synth_mx, synth_spf,
};
pub use zone::RecordReq;
