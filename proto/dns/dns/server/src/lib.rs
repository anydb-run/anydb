//! Authoritative DNS service with per-core bounded cache, precise CDC
//! invalidation and live dynamic mail record synthesis.

#![forbid(unsafe_code)]

mod authority;
mod cache;
mod config;
mod dynamic;
mod error;
mod mail_scope;
mod module;
mod rdata;
mod runtime;

pub use authority::AuthorityService;
pub use cache::{CacheDep, CacheEntry, CacheKey, CacheStats, SuffixDep};
pub use config::{DnsServerConfig, SoaConfig, load_dns_config, parse_dns_config};
pub use dynamic::{DynamicZoneSpi, MailDynamic, MailDynamicCols, NoDynamic, SynthOutcome};
pub use error::{Error, Result};
pub use mail_auth_core::DkimKeyring;
pub use module::DnsServerModule;
pub use rdata::{decode_rdata, default_soa_rr, record_to_rr, soa_rdata, synth_to_rr};
pub use runtime::{adopt_tcp, adopt_udp, serve_tcp, serve_udp};
