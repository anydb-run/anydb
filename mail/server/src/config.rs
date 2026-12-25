//! Parser for `/etc/anydb/mail.nt` service configuration.

use std::{fs, io::ErrorKind, path::Path};

use crate::error::{Error, Result};

/// Default SMTP service configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MailServerConfig {
  /// Primary node host name announced in greetings.
  pub hostname: String,
  /// Listener ports in enabled order.
  pub port_li: Vec<u16>,
  /// Maximum accepted message size.
  pub max_msg_byte: usize,
  /// Authentication cache TTL in milliseconds.
  pub auth_cache_ttl_ms: u64,
  /// Authentication cache byte budget.
  pub auth_cache_max_byte: usize,
  /// Outbound delivery concurrency hint.
  pub outbound_concurrency: u16,
  /// Optional TLS certificate chain path.
  pub tls_cert_path: Option<String>,
  /// Optional TLS private key path.
  pub tls_key_path: Option<String>,
  /// Shared per-core in-flight message memory budget in bytes (`ML13`).
  pub mem_budget_byte: usize,
  /// Maximum tolerated `Received:` header hop count before loop rejection (`ML22`).
  pub max_received_hops: usize,
  /// Fail closed (`451`) when DMARC DNS resolution encounters a transient `TempError`.
  pub strict_dmarc_temp_err: bool,
  /// Optional 32-byte SRS HMAC key shared across MX nodes; defaults to boot-key derived secret.
  pub srs_secret: Option<[u8; 32]>,
  /// Local-parts authorized to process inbound RFC 5965 ARF/FBL complaint reports (`RV38_02`).
  pub fbl_local_parts: Vec<String>,
  /// Optional additional reporter domains whose DKIM/SPF PASS authorizes ARF processing even when DMARC is absent.
  pub trusted_fbl_domains: Vec<String>,
  /// Shared object-storage bucket resource identifier used for raw mail blob references.
  pub bucket_resource_id: Option<u64>,
}

impl Default for MailServerConfig {
  fn default() -> Self {
    Self {
      hostname: "mail.localhost".to_owned(),
      port_li: vec![25, 465, 587],
      max_msg_byte: 25 * 1024 * 1024,
      auth_cache_ttl_ms: 5 * 60 * 1000,
      auth_cache_max_byte: 1024 * 1024,
      outbound_concurrency: 32,
      tls_cert_path: None,
      tls_key_path: None,
      mem_budget_byte: 16 * 1024 * 1024,
      max_received_hops: 50,
      strict_dmarc_temp_err: false,
      srs_secret: None,
      fbl_local_parts: vec!["fbl".to_owned(), "abuse".to_owned()],
      trusted_fbl_domains: Vec::new(),
      bucket_resource_id: None,
    }
  }
}

fn parse_bool(raw: &str) -> Result<bool> {
  match raw.trim() {
    "true" | "yes" | "1" => Ok(true),
    "false" | "no" | "0" => Ok(false),
    _ => Err(Error::Config("expected boolean value")),
  }
}

/// Loads `mail.nt` when present, falling back to defaults when missing.
pub fn load_server_config(path: &Path) -> Result<MailServerConfig> {
  match fs::read_to_string(path) {
    Ok(text) => parse_server_config(&text),
    Err(err) if err.kind() == ErrorKind::NotFound => Ok(MailServerConfig::default()),
    Err(_) => Err(Error::Config("failed to read mail.nt")),
  }
}

/// Parses `mail.nt` text into strict service configuration.
pub fn parse_server_config(input: &str) -> Result<MailServerConfig> {
  let mut cfg = MailServerConfig::default();
  let mut seen_port = false;
  let mut port_li = Vec::new();
  for raw_line in input.lines() {
    let line = raw_line.trim();
    if line.is_empty() || line.starts_with('#') {
      continue;
    }
    if let Some(item) = line.strip_prefix("- ") {
      let port = item
        .trim()
        .parse::<u16>()
        .map_err(|_| Error::Config("invalid port"))?;
      if port == 0 {
        return Err(Error::Config("port must be non-zero"));
      }
      port_li.push(port);
      continue;
    }
    let Some((key, value)) = line.split_once(':') else {
      return Err(Error::Config("expected key: value in mail.nt"));
    };
    let key = key.trim();
    let value = value.trim();
    match key {
      "hostname" => {
        if value.is_empty() {
          return Err(Error::Config("empty hostname"));
        }
        cfg.hostname = value.to_owned();
      }
      "ports" | "port_li" => {
        seen_port = true;
        if !value.is_empty() {
          port_li.push(
            value
              .parse::<u16>()
              .map_err(|_| Error::Config("invalid port"))?,
          );
        }
      }
      "max_msg_byte" => {
        cfg.max_msg_byte = value
          .parse::<usize>()
          .map_err(|_| Error::Config("invalid max_msg_byte"))?;
      }
      "auth_cache_ttl_ms" => {
        cfg.auth_cache_ttl_ms = value
          .parse::<u64>()
          .map_err(|_| Error::Config("invalid auth_cache_ttl_ms"))?;
      }
      "auth_cache_max_byte" => {
        cfg.auth_cache_max_byte = value
          .parse::<usize>()
          .map_err(|_| Error::Config("invalid auth_cache_max_byte"))?;
      }
      "outbound_concurrency" => {
        cfg.outbound_concurrency = value
          .parse::<u16>()
          .map_err(|_| Error::Config("invalid outbound_concurrency"))?;
      }
      "tls_cert" | "tls_cert_path" => cfg.tls_cert_path = Some(value.to_owned()),
      "tls_key" | "tls_key_path" => cfg.tls_key_path = Some(value.to_owned()),
      "tls_enabled" => {
        if parse_bool(value)? && cfg.tls_cert_path.is_none() {
          return Err(Error::Config("tls_enabled requires tls_cert_path"));
        }
      }
      "mem_budget_byte" => {
        cfg.mem_budget_byte = value
          .parse::<usize>()
          .map_err(|_| Error::Config("invalid mem_budget_byte"))?;
      }
      "max_received_hops" => {
        cfg.max_received_hops = value
          .parse::<usize>()
          .map_err(|_| Error::Config("invalid max_received_hops"))?;
      }
      "strict_dmarc_temp_err" => {
        cfg.strict_dmarc_temp_err = parse_bool(value)?;
      }
      "fbl_local_parts" => {
        cfg.fbl_local_parts = value
          .split(',')
          .map(|s| s.trim().to_ascii_lowercase())
          .filter(|s| !s.is_empty())
          .collect();
      }
      "trusted_fbl_domains" => {
        cfg.trusted_fbl_domains = value
          .split(',')
          .map(|s| s.trim().to_ascii_lowercase())
          .filter(|s| !s.is_empty())
          .collect();
      }
      "bucket_resource_id" => {
        let id = value
          .parse::<u64>()
          .map_err(|_| Error::Config("invalid bucket_resource_id"))?;
        if id == 0 {
          return Err(Error::Config("bucket_resource_id must be non-zero"));
        }
        cfg.bucket_resource_id = Some(id);
      }
      _ => return Err(Error::Config("unknown mail.nt key")),
    }
  }
  if seen_port && !port_li.is_empty() {
    cfg.port_li = port_li;
  } else if seen_port {
    cfg.port_li.clear();
  }
  if cfg.max_msg_byte == 0 {
    return Err(Error::Config("max_msg_byte must be non-zero"));
  }
  Ok(cfg)
}
