//! Authoritative DNS open engine: orthogonal binary zone tables, inherited
//! CNAME bases, explicit-first lookup and stateless dynamic synthesis.

mod adapter;
mod error;
mod key;
mod model;
mod platform;
mod synth;
mod view;
mod zone;

pub use adapter::DnsEngineAdapter;
pub use error::{Error, Result};
pub use key::{cname_base_global_key, cname_base_pk, record_pk, zone_global_key, zone_pk};
pub use model::{
  BASE_SCOPE_PRIVATE, BASE_SCOPE_SUBTREE, CnameBaseRecord, RecordRecord, ZONE_SYSTEM, ZONE_TENANT,
  ZoneRecord,
};
pub use platform::{DNS_ALLOC_TABLE, DnsPlane};
pub use synth::{
  FcrdnsSynthesis, SpfSynthesis, SynthRecord, cname_slug, encode_name_wire, explicit_first,
  synth_dkim_txt, synth_fcrdns, synth_mx, synth_spf,
};
pub use view::DnsCursor;
pub use zone::{RecordReq, default_base_scope, subtree_base_scope};
