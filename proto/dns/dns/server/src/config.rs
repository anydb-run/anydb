//! Parser for `/etc/anydb/dns.nt` authoritative server configuration.

use std::{fs, io::ErrorKind, net::SocketAddr, path::Path};

use anydb_dns_core::MAX_RECORD_TTL;
use serde::Deserialize;

use crate::error::{Error, Result};

const DEFAULT_DNS_PORT: u16 = 53;
const MAX_EDNS_UDP_PAYLOAD: u16 = 4096;
const MIN_CACHE_MAX_BYTE: usize = 1024;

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

fn is_valid_hostname_label(label: &str) -> bool {
  !label.is_empty()
    && !label.starts_with('-')
    && !label.ends_with('-')
    && label
      .bytes()
      .all(|b| b.is_ascii_alphanumeric() || b == b'-')
}

fn is_valid_rname_label(label: &str) -> bool {
  !label.is_empty()
    && !label.starts_with('-')
    && !label.ends_with('-')
    && label
      .bytes()
      .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

fn normalize_soa_name(raw: &str, field: &'static str) -> Result<String> {
  let err = || {
    if field == "soa_mname" {
      Error::Config("invalid soa_mname")
    } else {
      Error::Config("invalid soa_rname")
    }
  };
  let norm = dns_wire::normalize_name(raw.trim()).map_err(|_| err())?;
  let label_ok = if field == "soa_mname" {
    is_valid_hostname_label
  } else {
    is_valid_rname_label
  };
  if norm.is_empty() || !norm.split('.').all(label_ok) {
    return Err(err());
  }
  Ok(norm)
}

fn normalize_root_base(raw: &str) -> Result<String> {
  let norm =
    dns_wire::normalize_name(raw.trim()).map_err(|_| Error::Config("invalid root_base"))?;
  if norm.is_empty() {
    return Err(Error::Config("empty root_base"));
  }
  if !norm.split('.').all(is_valid_hostname_label) {
    return Err(Error::Config("invalid root_base label"));
  }
  Ok(norm)
}

/// Validates and normalizes an in-memory authoritative DNS configuration.
pub(crate) fn validate_dns_config(cfg: &mut DnsServerConfig) -> Result<()> {
  let listen_trimmed = cfg.listen_addr.trim();
  let addr = listen_trimmed
    .parse::<SocketAddr>()
    .map_err(|_| Error::Config("invalid listen_addr"))?;
  if cfg.listen_port != 0
    && addr.port() != 0
    && addr.port() != cfg.listen_port
    && addr.port() != DEFAULT_DNS_PORT
    && cfg.listen_port != DEFAULT_DNS_PORT
  {
    return Err(Error::Config("listen_addr port conflicts with listen_port"));
  }
  cfg.listen_addr = listen_trimmed.to_owned();

  if cfg.max_udp_payload < 512 {
    return Err(Error::Config("max_udp_payload below 512"));
  }
  if cfg.max_udp_payload > MAX_EDNS_UDP_PAYLOAD {
    return Err(Error::Config("max_udp_payload above 4096"));
  }
  if cfg.cache_max_byte < MIN_CACHE_MAX_BYTE {
    return Err(Error::Config("cache_max_byte below 1024"));
  }

  cfg.soa.mname = normalize_soa_name(&cfg.soa.mname, "soa_mname")?;
  cfg.soa.rname = normalize_soa_name(&cfg.soa.rname, "soa_rname")?;
  if cfg.soa.minimum > MAX_RECORD_TTL {
    return Err(Error::Config("soa_minimum out of range"));
  }

  if let Some(raw_base) = cfg.root_base.take() {
    cfg.root_base = Some(normalize_root_base(&raw_base)?);
  }
  Ok(())
}

/// Parses `dns.nt` text into strict server configuration.
pub fn parse_dns_config(input: &str) -> Result<DnsServerConfig> {
  let raw = serde_nt::from_str::<Option<NtDnsServerConfig>>(input)
    .map_err(|_| Error::Config("invalid dns.nt"))?
    .unwrap_or_default();

  let mut cfg = DnsServerConfig {
    listen_addr: raw.listen_addr,
    listen_port: raw.listen_port,
    max_udp_payload: raw.max_udp_payload,
    rrl_per_sec: raw.rrl_per_sec,
    cache_max_byte: raw.cache_max_byte,
    soa: SoaConfig {
      mname: raw.soa_mname,
      rname: raw.soa_rname,
      serial: raw.soa_serial,
      refresh: raw.soa_refresh,
      retry: raw.soa_retry,
      expire: raw.soa_expire,
      minimum: raw.soa_minimum,
    },
    root_base: raw.root_base,
  };
  validate_dns_config(&mut cfg)?;
  Ok(cfg)
}
