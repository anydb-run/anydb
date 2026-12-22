//! Authoritative DNS service adapting `anydb_dns_core` tables and dynamic
//! synthesis to `hio_dns::DnsServer` with per-core caching and CDC invalidation.

#![forbid(unsafe_code)]

mod authority;
mod cache;
mod config;
mod dynamic;
mod error;
mod rdata;
mod runtime;

pub use authority::AuthorityService;
pub use cache::{CacheEntry, CacheKey, CacheStats};
pub use config::{DnsServerConfig, SoaConfig, load_dns_config, parse_dns_config};
pub use dynamic::{DynamicZoneSpi, MailDynamic, NoDynamic};
pub use error::{Error, Result};
pub use rdata::{decode_rdata, default_soa_rr, record_to_rr, soa_rdata, synth_to_rr};
pub use runtime::{adopt_tcp, adopt_udp, runtime_cfg, serve_tcp, serve_udp};
