//! Parser for `/etc/anydb/dns.nt` authoritative server configuration.

use std::{fs, io::ErrorKind, path::Path};

use serde::Deserialize;

use crate::error::{Error, Result};

/// Default SOA negative-cache parameters.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SoaConfig {
  /// Primary name server.
  pub mname: String,
  /// Responsible mailbox RNAME.
  pub rname: String,
  /// Zone serial.
  pub serial: u32,
  /// Refresh interval.
  pub refresh: u32,
  /// Retry interval.
  pub retry: u32,
  /// Expire interval.
  pub expire: u32,
  /// Negative cache TTL.
  pub minimum: u32,
}

impl Default for SoaConfig {
  fn default() -> Self {
    Self {
      mname: "ns1.anydb.run".to_owned(),
      rname: "hostmaster.anydb.run".to_owned(),
      serial: 1,
      refresh: 3600,
      retry: 600,
      expire: 86_400,
      minimum: 300,
    }
  }
}

/// Authoritative DNS runtime configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DnsServerConfig {
  /// Listen address text.
  pub listen_addr: String,
  /// Listen port.
  pub listen_port: u16,
  /// Maximum EDNS0 UDP payload size.
  pub max_udp_payload: u16,
  /// UDP response rate limit per second (`0` disables).
  pub rrl_per_sec: u32,
  /// Per-core response cache byte budget.
  pub cache_max_byte: usize,
  /// Default SOA values for synthesized negative answers.
  pub soa: SoaConfig,
  /// Optional root base override.
  pub root_base: Option<String>,
}

impl Default for DnsServerConfig {
  fn default() -> Self {
    Self {
      listen_addr: "[::]:53".to_owned(),
      listen_port: 53,
      max_udp_payload: 1232,
      rrl_per_sec: 0,
      cache_max_byte: 1024 * 1024,
      soa: SoaConfig::default(),
      root_base: None,
    }
  }
}

#[derive(Deserialize)]
#[serde(default, deny_unknown_fields)]
struct NtDnsServerConfig {
  listen_addr: String,
  listen_port: u16,
  max_udp_payload: u16,
  rrl_per_sec: u32,
  cache_max_byte: usize,
  soa_mname: String,
  soa_rname: String,
  soa_serial: u32,
  soa_refresh: u32,
  soa_retry: u32,
  soa_expire: u32,
  soa_minimum: u32,
  root_base: Option<String>,
}

impl Default for NtDnsServerConfig {
  fn default() -> Self {
    let base = DnsServerConfig::default();
    Self {
      listen_addr: base.listen_addr,
      listen_port: base.listen_port,
      max_udp_payload: base.max_udp_payload,
      rrl_per_sec: base.rrl_per_sec,
      cache_max_byte: base.cache_max_byte,
      soa_mname: base.soa.mname,
      soa_rname: base.soa.rname,
      soa_serial: base.soa.serial,
      soa_refresh: base.soa.refresh,
      soa_retry: base.soa.retry,
      soa_expire: base.soa.expire,
      soa_minimum: base.soa.minimum,
      root_base: base.root_base,
    }
  }
}

/// Loads `dns.nt` when present, otherwise returns defaults.
pub fn load_dns_config(path: &Path) -> Result<DnsServerConfig> {
  match fs::read_to_string(path) {
    Ok(text) => parse_dns_config(&text),
    Err(err) if err.kind() == ErrorKind::NotFound => Ok(DnsServerConfig::default()),
    Err(_) => Err(Error::Config("failed to read dns.nt")),
  }
}

/// Parses `dns.nt` text into strict server configuration.
pub fn parse_dns_config(input: &str) -> Result<DnsServerConfig> {
  let raw = serde_nt::from_str::<Option<NtDnsServerConfig>>(input)
    .map_err(|_| Error::Config("invalid dns.nt"))?
    .unwrap_or_default();

  if raw.max_udp_payload < 512 {
    return Err(Error::Config("max_udp_payload below 512"));
  }

  let root_base = raw
    .root_base
    .map(|val| val.trim().to_owned())
    .filter(|val| !val.is_empty());

  Ok(DnsServerConfig {
    listen_addr: raw.listen_addr.trim().to_owned(),
    listen_port: raw.listen_port,
    max_udp_payload: raw.max_udp_payload,
    rrl_per_sec: raw.rrl_per_sec,
    cache_max_byte: raw.cache_max_byte,
    soa: SoaConfig {
      mname: raw.soa_mname.trim().to_owned(),
      rname: raw.soa_rname.trim().to_owned(),
      serial: raw.soa_serial,
      refresh: raw.soa_refresh,
      retry: raw.soa_retry,
      expire: raw.soa_expire,
      minimum: raw.soa_minimum,
    },
    root_base,
  })
}
