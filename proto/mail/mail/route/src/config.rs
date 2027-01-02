//! Parser for `/etc/anydb/mail/ip.nt` node IP configuration.

use std::{
  fs,
  io::ErrorKind,
  net::{Ipv4Addr, Ipv6Addr},
  path::Path,
};

use crate::error::{Error, Result};

/// One IPv6 prefix declaration from `ip.nt`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Ipv6PrefixCfg {
  /// Upper 64 network bits.
  pub prefix: [u8; 8],
  /// Prefix length; only `/64` is accepted.
  pub prefix_len: u8,
  /// Interface name.
  pub iface: String,
  /// Whether `ip6.arpa` reverse delegation is ready.
  pub ip6_arpa_delegated: bool,
  /// Whether `ndppd` is enabled.
  pub enable_ndppd: bool,
}

/// Parsed mail node IP report configuration.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct MailIpConfig {
  /// Node host name.
  pub host_name: String,
  /// Selection weight.
  pub weight: u16,
  /// Optional IPv6/IPv4 warm-up start timestamp in milliseconds.
  pub warmup_started_ms: Option<u64>,
  /// Logical sending pool names.
  pub pool_li: Vec<String>,
  /// Public IPv4 addresses.
  pub ipv4_li: Vec<[u8; 4]>,
  /// IPv6 `/64` prefixes.
  pub ipv6_prefix_li: Vec<Ipv6PrefixCfg>,
}

/// Loads `ip.nt` when present, returning `None` when the file does not exist.
pub fn load_ip_config(path: &Path) -> Result<Option<MailIpConfig>> {
  match fs::read_to_string(path) {
    Ok(text) => parse_ip_config(&text).map(Some),
    Err(err) if err.kind() == ErrorKind::NotFound => Ok(None),
    Err(_) => Err(Error::InvalidArgument("failed to read ip.nt")),
  }
}

fn parse_bool(raw: &str) -> Result<bool> {
  match raw.trim() {
    "true" => Ok(true),
    "false" => Ok(false),
    _ => Err(Error::InvalidArgument("expected boolean in ip.nt")),
  }
}

fn parse_ipv4(raw: &str) -> Result<[u8; 4]> {
  raw
    .trim()
    .parse::<Ipv4Addr>()
    .map(|addr| addr.octets())
    .map_err(|_| Error::InvalidArgument("invalid IPv4 in ip.nt"))
}

fn parse_prefix(raw: &str) -> Result<[u8; 8]> {
  let trimmed = raw.trim();
  let addr_str = if let Some((addr_part, len_part)) = trimmed.split_once('/') {
    let len = len_part
      .trim()
      .parse::<u8>()
      .map_err(|_| Error::InvalidArgument("invalid IPv6 prefix length in ip.nt"))?;
    if len != 64 {
      return Err(Error::InvalidArgument(
        "only /64 IPv6 prefixes are supported",
      ));
    }
    addr_part.trim()
  } else {
    trimmed
  };
  let addr = addr_str
    .parse::<Ipv6Addr>()
    .map_err(|_| Error::InvalidArgument("invalid IPv6 prefix in ip.nt"))?;
  let octets = addr.octets();
  Ok([
    octets[0], octets[1], octets[2], octets[3], octets[4], octets[5], octets[6], octets[7],
  ])
}

/// Parses `ip.nt` text into a strict configuration value.
pub fn parse_ip_config(input: &str) -> Result<MailIpConfig> {
  let mut config = MailIpConfig::default();
  let mut host_set = false;
  let mut section = "";
  let mut current_prefix: Option<Ipv6PrefixCfg> = None;
  let mut seen_weight = false;
  for raw_line in input.lines() {
    let line = raw_line.trim();
    if line.is_empty() || line.starts_with('#') {
      continue;
    }
    let indent = raw_line.len() - raw_line.trim_start().len();
    if indent == 0 {
      if let Some(prefix) = current_prefix.take() {
        config.ipv6_prefix_li.push(prefix);
      }
      let Some((key, value)) = line.split_once(':') else {
        return Err(Error::InvalidArgument("expected key: value in ip.nt"));
      };
      let key = key.trim();
      let value = value.trim();
      match key {
        "host_name" => {
          if value.is_empty() {
            return Err(Error::InvalidArgument("empty host_name in ip.nt"));
          }
          config.host_name = value.to_owned();
          host_set = true;
          section = "";
        }
        "weight" => {
          config.weight = value
            .parse::<u16>()
            .map_err(|_| Error::InvalidArgument("invalid weight in ip.nt"))?;
          seen_weight = true;
          section = "";
        }
        "warmup_started_ms" => {
          let ts = value
            .parse::<u64>()
            .map_err(|_| Error::InvalidArgument("invalid warmup_started_ms in ip.nt"))?;
          config.warmup_started_ms = Some(ts);
          section = "";
        }
        "pool_li" => {
          if !value.is_empty() {
            return Err(Error::InvalidArgument("pool_li must be a list"));
          }
          section = "pool_li";
        }
        "ipv4_li" => {
          if !value.is_empty() {
            return Err(Error::InvalidArgument("ipv4_li must be a list"));
          }
          section = "ipv4_li";
        }
        "ipv6_prefix_li" => {
          if !value.is_empty() {
            return Err(Error::InvalidArgument("ipv6_prefix_li must be a list"));
          }
          section = "ipv6_prefix_li";
        }
        _ => return Err(Error::InvalidArgument("unknown ip.nt key")),
      }
      continue;
    }
    match section {
      "pool_li" => {
        let item = line
          .strip_prefix("- ")
          .ok_or(Error::InvalidArgument("pool_li item must start with -"))?
          .trim();
        if item.is_empty() {
          return Err(Error::InvalidArgument("empty pool name"));
        }
        config.pool_li.push(item.to_owned());
      }
      "ipv4_li" => {
        let item = line
          .strip_prefix("- ")
          .ok_or(Error::InvalidArgument("ipv4_li item must start with -"))?;
        config.ipv4_li.push(parse_ipv4(item)?);
      }
      "ipv6_prefix_li" => {
        if let Some(item) = line.strip_prefix("- ") {
          if let Some(prefix) = current_prefix.take() {
            config.ipv6_prefix_li.push(prefix);
          }
          let Some((key, value)) = item.split_once(':') else {
            return Err(Error::InvalidArgument("prefix item expects prefix: value"));
          };
          if key.trim() != "prefix" {
            return Err(Error::InvalidArgument("prefix item must start with prefix"));
          }
          current_prefix = Some(Ipv6PrefixCfg {
            prefix: parse_prefix(value)?,
            prefix_len: 64,
            iface: String::new(),
            ip6_arpa_delegated: false,
            enable_ndppd: false,
          });
        } else {
          let Some((key, value)) = line.split_once(':') else {
            return Err(Error::InvalidArgument(
              "prefix attribute expects key: value",
            ));
          };
          let Some(prefix) = current_prefix.as_mut() else {
            return Err(Error::InvalidArgument("prefix attribute without item"));
          };
          match key.trim() {
            "prefix_len" => {
              prefix.prefix_len = value
                .trim()
                .parse::<u8>()
                .map_err(|_| Error::InvalidArgument("invalid prefix_len"))?;
            }
            "iface" => prefix.iface = value.trim().to_owned(),
            "ip6_arpa_delegated" => prefix.ip6_arpa_delegated = parse_bool(value)?,
            "enable_ndppd" => prefix.enable_ndppd = parse_bool(value)?,
            _ => return Err(Error::InvalidArgument("unknown prefix attribute")),
          }
        }
      }
      _ => return Err(Error::InvalidArgument("indented line outside list")),
    }
  }
  if let Some(prefix) = current_prefix.take() {
    config.ipv6_prefix_li.push(prefix);
  }
  if !host_set {
    return Err(Error::InvalidArgument("missing host_name in ip.nt"));
  }
  if !seen_weight {
    config.weight = 100;
  }
  if config.pool_li.is_empty() {
    return Err(Error::InvalidArgument("missing pool_li in ip.nt"));
  }
  if config.ipv4_li.is_empty() && config.ipv6_prefix_li.is_empty() {
    return Err(Error::InvalidArgument(
      "ip.nt requires at least one address",
    ));
  }
  for prefix in &config.ipv6_prefix_li {
    if prefix.prefix_len != 64 {
      return Err(Error::InvalidArgument(
        "only /64 IPv6 prefixes are supported",
      ));
    }
  }
  Ok(config)
}
