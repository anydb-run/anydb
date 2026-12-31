//! Parser for `/etc/anydb/mail.nt` service configuration.

use core::{fmt, future::Future, net::SocketAddr, result::Result as CoreResult};
use std::{fs, io::ErrorKind, path::Path};

use byte_hex::decode_hex_array;
use serde::{
  Deserialize, Deserializer,
  de::{self, SeqAccess, Visitor},
};

use crate::{
  cert::{MailCertSnapshot, load_cert_snapshot_async, normalize_cert_path_pair},
  error::{Error, Result},
};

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
  /// Explicit `tls_enabled` override from `mail.nt`; `Some(false)` skips TLS cert loading.
  pub tls_enabled: Option<bool>,
  /// Pre-loaded TLS certificate chain and private key PEM snapshot.
  pub tls_cert_snapshot: Option<MailCertSnapshot>,
  /// Shared per-core in-flight message memory budget in bytes (`ML13`).
  pub mem_budget_byte: usize,
  /// Maximum tolerated `Received:` header hop count before loop rejection (`ML22` / `EM1_11`).
  pub max_received_hops: usize,
  /// Maximum internal forwarding hops permitted by signed `X-AnyDB-Loop` headers (`EM1_11`).
  pub max_internal_forward_hops: usize,
  /// Short-term `S3Fifo` forward deduplication breaker TTL in milliseconds (`EM1_11`).
  pub loop_dedup_ttl_ms: u64,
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
  /// Optional dedicated unauthenticated public HTTP listener serving `/mail/forward/*` (`EM1_10`).
  pub forward_http_listen: Option<SocketAddr>,
  /// Whether forwarded proxy IP headers (`CF-Connecting-IP`, `X-Real-IP`, `X-Forwarded-For`)
  /// may be trusted on `forward_http_listen`.
  pub forward_http_trust_proxy: bool,
  /// Optional public HTTPS/HTTP base URL hosting `/mail/forward/confirm` and `/mail/forward/optout`.
  pub public_base_url: Option<String>,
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
      tls_enabled: None,
      tls_cert_snapshot: None,
      mem_budget_byte: 16 * 1024 * 1024,
      max_received_hops: 25,
      max_internal_forward_hops: 3,
      loop_dedup_ttl_ms: 10 * 60 * 1_000,
      strict_dmarc_temp_err: false,
      srs_secret: None,
      fbl_local_parts: vec!["fbl".to_owned(), "abuse".to_owned()],
      trusted_fbl_domains: Vec::new(),
      bucket_resource_id: None,
      forward_http_listen: None,
      forward_http_trust_proxy: false,
      public_base_url: None,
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
  max_internal_forward_hops: usize,
  loop_dedup_ttl_ms: u64,
  strict_dmarc_temp_err: Option<String>,
  srs_secret: Option<String>,
  #[serde(deserialize_with = "de_norm_str_list")]
  fbl_local_parts: Vec<String>,
  #[serde(deserialize_with = "de_norm_str_list")]
  trusted_fbl_domains: Vec<String>,
  bucket_resource_id: Option<u64>,
  forward_http_listen: Option<String>,
  forward_http_trust_proxy: Option<String>,
  public_base_url: Option<String>,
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
      max_internal_forward_hops: base.max_internal_forward_hops,
      loop_dedup_ttl_ms: base.loop_dedup_ttl_ms,
      strict_dmarc_temp_err: None,
      srs_secret: None,
      fbl_local_parts: base.fbl_local_parts,
      trusted_fbl_domains: base.trusted_fbl_domains,
      bucket_resource_id: base.bucket_resource_id,
      forward_http_listen: None,
      forward_http_trust_proxy: None,
      public_base_url: None,
    }
  }
}

impl MailServerConfig {
  /// Preloads the configured TLS PEM snapshot asynchronously before worker assembly.
  pub async fn preload_tls_async<F, Fut, E>(&mut self, read_file: F) -> Result<()>
  where
    F: FnMut(&str) -> Fut,
    Fut: Future<Output = CoreResult<String, E>>,
  {
    if self.tls_enabled == Some(false) {
      return Ok(());
    }
    let paths =
      normalize_cert_path_pair(self.tls_cert_path.as_deref(), self.tls_key_path.as_deref())?;
    if let Some(snapshot) = &self.tls_cert_snapshot {
      let _ = MailCertSnapshot::new(snapshot.cert_pem.clone(), snapshot.key_pem.clone())?;
      return Ok(());
    }
    if paths.is_none() {
      return Ok(());
    }
    self.tls_cert_snapshot = load_cert_snapshot_async(
      self.tls_cert_path.as_deref(),
      self.tls_key_path.as_deref(),
      read_file,
    )
    .await?;
    Ok(())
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

fn parse_srs_secret(raw: Option<&str>) -> Result<Option<[u8; 32]>> {
  let Some(trimmed) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
    return Ok(None);
  };
  let decoded = decode_hex_array::<32>(trimmed.as_bytes())
    .ok_or(Error::Config("srs_secret must be 64 hex chars"))?;
  if decoded == [0u8; 32] {
    return Err(Error::Config("srs_secret must not be all-zero"));
  }
  Ok(Some(decoded))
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
  let tls_pair =
    normalize_cert_path_pair(raw.tls_cert_path.as_deref(), raw.tls_key_path.as_deref())?;
  let tls_enabled = match raw.tls_enabled.as_deref() {
    Some(enabled) => Some(parse_bool(enabled)?),
    None => None,
  };
  if tls_enabled == Some(true) && tls_pair.is_none() {
    return Err(Error::Config("tls_enabled requires tls_cert_path"));
  }
  let strict_dmarc_temp_err = match raw.strict_dmarc_temp_err.as_deref() {
    Some(flag) => parse_bool(flag)?,
    None => false,
  };
  let srs_secret = parse_srs_secret(raw.srs_secret.as_deref())?;
  if raw.bucket_resource_id == Some(0) {
    return Err(Error::Config("bucket_resource_id must be non-zero"));
  }
  let forward_http_listen = match raw.forward_http_listen.as_deref().map(str::trim) {
    Some(s) if !s.is_empty() => Some(
      s.parse::<SocketAddr>()
        .map_err(|_| Error::Config("invalid forward_http_listen"))?,
    ),
    _ => None,
  };
  let forward_http_trust_proxy = match raw.forward_http_trust_proxy.as_deref() {
    Some(flag) => parse_bool(flag)?,
    None => false,
  };
  let public_base_url = match raw.public_base_url.as_deref().map(str::trim) {
    Some(s) if !s.is_empty() => {
      let normalized = s.trim_end_matches('/');
      if !normalized.starts_with("https://") && !normalized.starts_with("http://") {
        return Err(Error::Config("invalid public_base_url"));
      }
      Some(normalized.to_owned())
    }
    _ => None,
  };

  Ok(MailServerConfig {
    hostname: hostname.to_owned(),
    port_li: raw.port_li,
    max_msg_byte: raw.max_msg_byte,
    auth_cache_ttl_ms: raw.auth_cache_ttl_ms,
    auth_cache_max_byte: raw.auth_cache_max_byte,
    outbound_concurrency: raw.outbound_concurrency,
    tls_cert_path: raw.tls_cert_path,
    tls_key_path: raw.tls_key_path,
    tls_enabled,
    tls_cert_snapshot: None,
    mem_budget_byte: raw.mem_budget_byte,
    max_received_hops: raw.max_received_hops,
    max_internal_forward_hops: raw.max_internal_forward_hops,
    loop_dedup_ttl_ms: raw.loop_dedup_ttl_ms,
    strict_dmarc_temp_err,
    srs_secret,
    fbl_local_parts: raw.fbl_local_parts,
    trusted_fbl_domains: raw.trusted_fbl_domains,
    bucket_resource_id: raw.bucket_resource_id,
    forward_http_listen,
    forward_http_trust_proxy,
    public_base_url,
  })
}
