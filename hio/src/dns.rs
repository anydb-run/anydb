//! Thread-free DNS resolver bound to the active platform driver.

pub use hio_dns::{
  AAAA_HEAD_START, AddrList, AddrQType, CONNECT_DELAY, ClientQuery, DEFAULT_ATTEMPT_CNT,
  DEFAULT_CACHE_ENTRY, DEFAULT_CLIENT_CACHE_ENTRY, DEFAULT_TIMEOUT, DnsCache, DnsCfg, DnsClient,
  DnsError, DnsQuery, DnsReply, DnsServer, DnsServerCfg, DnsZoneReply, DnsZoneSpi, EDNS_FLAG_DO,
  EDNS_OPT_LEN, FALLBACK_NAMESERVER, FLAG_AD, HostName, HostSlot, Inflight, JoinRole,
  MAX_CACHE_TTL_SEC, MAX_PKT_LEN, MAX_PTR_JUMP, QueryKey, QueryMode, RCODE_NXDOMAIN, Result,
  RrlTable, Singleflight, TlsaRecord, TlsaReply, TxtReply, decode_reply, decode_tlsa_li,
  decode_txt_li, dns_wire, encode_dnssec_query, encode_query, encode_txt_query, interleave_addr_li,
  load_system_cfg, parse_host_file, parse_resolv_conf, race_connect, race_resolve,
  tlsa_reply_from_msg,
};
#[cfg(feature = "tcp")]
pub use hio_dns::{connect_happy, connect_happy_with, race_resolve_auto};

use crate::rt::PlatDriver;

/// Platform-specialized resolver sharing the per-core network buffers and cache.
pub type Resolver = hio_dns::Resolver<PlatDriver>;
