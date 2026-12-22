//! Parser for `/etc/anydb/dns.nt` authoritative server configuration.

use std::{fs, io::ErrorKind, path::Path};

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
  let mut cfg = DnsServerConfig::default();
  for raw_line in input.lines() {
    let line = raw_line.trim();
    if line.is_empty() || line.starts_with('#') {
      continue;
    }
    let Some((key, value)) = line.split_once(':') else {
      return Err(Error::Config("expected key: value in dns.nt"));
    };
    let key = key.trim();
    let value = value.trim();
    match key {
      "listen_addr" => cfg.listen_addr = value.to_owned(),
      "listen_port" => {
        cfg.listen_port = value
          .parse::<u16>()
          .map_err(|_| Error::Config("invalid listen_port"))?;
      }
      "max_udp_payload" => {
        cfg.max_udp_payload = value
          .parse::<u16>()
          .map_err(|_| Error::Config("invalid max_udp_payload"))?;
      }
      "rrl_per_sec" => {
        cfg.rrl_per_sec = value
          .parse::<u32>()
          .map_err(|_| Error::Config("invalid rrl_per_sec"))?;
      }
      "cache_max_byte" => {
        cfg.cache_max_byte = value
          .parse::<usize>()
          .map_err(|_| Error::Config("invalid cache_max_byte"))?;
      }
      "soa_mname" => cfg.soa.mname = value.to_owned(),
      "soa_rname" => cfg.soa.rname = value.to_owned(),
      "soa_serial" => {
        cfg.soa.serial = value
          .parse::<u32>()
          .map_err(|_| Error::Config("invalid soa_serial"))?;
      }
      "soa_refresh" => {
        cfg.soa.refresh = value
          .parse::<u32>()
          .map_err(|_| Error::Config("invalid soa_refresh"))?;
      }
      "soa_retry" => {
        cfg.soa.retry = value
          .parse::<u32>()
          .map_err(|_| Error::Config("invalid soa_retry"))?;
      }
      "soa_expire" => {
        cfg.soa.expire = value
          .parse::<u32>()
          .map_err(|_| Error::Config("invalid soa_expire"))?;
      }
      "soa_minimum" => {
        cfg.soa.minimum = value
          .parse::<u32>()
          .map_err(|_| Error::Config("invalid soa_minimum"))?;
      }
      "root_base" => cfg.root_base = (!value.is_empty()).then(|| value.to_owned()),
      _ => return Err(Error::Config("unknown dns.nt key")),
    }
  }
  if cfg.max_udp_payload < 512 {
    return Err(Error::Config("max_udp_payload below 512"));
  }
  Ok(cfg)
}
