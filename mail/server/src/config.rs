//! Parser for `/etc/anydb/mail.nt` service configuration.

use core::{fmt, result::Result as CoreResult};
use std::{fs, io::ErrorKind, path::Path};

use serde::{
  Deserialize, Deserializer,
  de::{self, SeqAccess, Visitor},
};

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

#[derive(Deserialize)]
#[serde(default, deny_unknown_fields)]
struct NtMailServerConfig {
  hostname: String,
  #[serde(alias = "ports", deserialize_with = "de_u16_list")]
  port_li: Vec<u16>,
  max_msg_byte: usize,
  auth_cache_ttl_ms: u64,
  auth_cache_max_byte: usize,
  outbound_concurrency: u16,
  #[serde(alias = "tls_cert")]
  tls_cert_path: Option<String>,
  #[serde(alias = "tls_key")]
  tls_key_path: Option<String>,
  tls_enabled: Option<String>,
  mem_budget_byte: usize,
  max_received_hops: usize,
  strict_dmarc_temp_err: Option<String>,
  #[serde(deserialize_with = "de_norm_str_list")]
  fbl_local_parts: Vec<String>,
  #[serde(deserialize_with = "de_norm_str_list")]
  trusted_fbl_domains: Vec<String>,
  bucket_resource_id: Option<u64>,
}

impl Default for NtMailServerConfig {
  fn default() -> Self {
    let base = MailServerConfig::default();
    Self {
      hostname: base.hostname,
      port_li: base.port_li,
      max_msg_byte: base.max_msg_byte,
      auth_cache_ttl_ms: base.auth_cache_ttl_ms,
      auth_cache_max_byte: base.auth_cache_max_byte,
      outbound_concurrency: base.outbound_concurrency,
      tls_cert_path: base.tls_cert_path,
      tls_key_path: base.tls_key_path,
      tls_enabled: None,
      mem_budget_byte: base.mem_budget_byte,
      max_received_hops: base.max_received_hops,
      strict_dmarc_temp_err: None,
      fbl_local_parts: base.fbl_local_parts,
      trusted_fbl_domains: base.trusted_fbl_domains,
      bucket_resource_id: base.bucket_resource_id,
    }
  }
}

fn de_u16_list<'de, D: Deserializer<'de>>(deserializer: D) -> CoreResult<Vec<u16>, D::Error> {
  struct PortVisitor;
  impl<'de> Visitor<'de> for PortVisitor {
    type Value = Vec<u16>;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
      f.write_str("a u16 port or list of u16 ports")
    }

    fn visit_str<E: de::Error>(self, val: &str) -> CoreResult<Self::Value, E> {
      let trimmed = val.trim();
      if trimmed.is_empty() {
        return Ok(Vec::new());
      }
      let port = trimmed.parse::<u16>().map_err(E::custom)?;
      Ok(vec![port])
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> CoreResult<Self::Value, A::Error> {
      let mut out = Vec::new();
      while let Some(item) = seq.next_element::<String>()? {
        let port = item.trim().parse::<u16>().map_err(de::Error::custom)?;
        out.push(port);
      }
      Ok(out)
    }
  }
  deserializer.deserialize_any(PortVisitor)
}

fn de_norm_str_list<'de, D: Deserializer<'de>>(
  deserializer: D,
) -> CoreResult<Vec<String>, D::Error> {
  struct StrListVisitor;
  impl<'de> Visitor<'de> for StrListVisitor {
    type Value = Vec<String>;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
      f.write_str("a comma-separated string or list of strings")
    }

    fn visit_str<E: de::Error>(self, val: &str) -> CoreResult<Self::Value, E> {
      Ok(
        val
          .split(',')
          .map(|s| s.trim().to_ascii_lowercase())
          .filter(|s| !s.is_empty())
          .collect(),
      )
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> CoreResult<Self::Value, A::Error> {
      let mut out = Vec::new();
      while let Some(item) = seq.next_element::<String>()? {
        let norm = item.trim().to_ascii_lowercase();
        if !norm.is_empty() {
          out.push(norm);
        }
      }
      Ok(out)
    }
  }
  deserializer.deserialize_any(StrListVisitor)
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
  let raw = serde_nt::from_str::<Option<NtMailServerConfig>>(input)
    .map_err(|_| Error::Config("invalid mail.nt"))?
    .unwrap_or_default();

  let hostname = raw.hostname.trim();
  if hostname.is_empty() {
    return Err(Error::Config("empty hostname"));
  }
  if raw.port_li.contains(&0) {
    return Err(Error::Config("port must be non-zero"));
  }
  if raw.max_msg_byte == 0 {
    return Err(Error::Config("max_msg_byte must be non-zero"));
  }
  if let Some(ref enabled) = raw.tls_enabled
    && parse_bool(enabled)?
    && raw.tls_cert_path.is_none()
  {
    return Err(Error::Config("tls_enabled requires tls_cert_path"));
  }
  let strict_dmarc_temp_err = match raw.strict_dmarc_temp_err.as_deref() {
    Some(flag) => parse_bool(flag)?,
    None => false,
  };
  if raw.bucket_resource_id == Some(0) {
    return Err(Error::Config("bucket_resource_id must be non-zero"));
  }

  Ok(MailServerConfig {
    hostname: hostname.to_owned(),
    port_li: raw.port_li,
    max_msg_byte: raw.max_msg_byte,
    auth_cache_ttl_ms: raw.auth_cache_ttl_ms,
    auth_cache_max_byte: raw.auth_cache_max_byte,
    outbound_concurrency: raw.outbound_concurrency,
    tls_cert_path: raw.tls_cert_path,
    tls_key_path: raw.tls_key_path,
    mem_budget_byte: raw.mem_budget_byte,
    max_received_hops: raw.max_received_hops,
    strict_dmarc_temp_err,
    srs_secret: None,
    fbl_local_parts: raw.fbl_local_parts,
    trusted_fbl_domains: raw.trusted_fbl_domains,
    bucket_resource_id: raw.bucket_resource_id,
  })
}
