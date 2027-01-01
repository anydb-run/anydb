//! Strict NestedText section probes for `dns.nt` and `mail.nt`.

use core::fmt;
use std::net::SocketAddr;

use byte_hex::decode_hex_array;
use serde::{
  Deserialize, Deserializer,
  de::{self, SeqAccess, Visitor},
};

use crate::error::{Error, Result};

const DEFAULT_DNS_PORT: u16 = 53;
const MAX_EDNS_UDP_PAYLOAD: u16 = 4096;
const MIN_CACHE_MAX_BYTE: usize = 1024;
const MAX_RECORD_TTL: u32 = 0x7fff_ffff;

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct SectionEnabledProbe {
  enabled: Option<bool>,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct DnsNtProbe {
  enabled: Option<bool>,
  listen_addr: Option<String>,
  listen_port: Option<u16>,
  max_udp_payload: Option<u16>,
  rrl_per_sec: Option<u32>,
  cache_max_byte: Option<usize>,
  soa_mname: Option<String>,
  soa_rname: Option<String>,
  soa_serial: Option<u32>,
  soa_refresh: Option<u32>,
  soa_retry: Option<u32>,
  soa_expire: Option<u32>,
  soa_minimum: Option<u32>,
  root_base: Option<String>,
}

impl DnsNtProbe {
  const fn has_any_field(&self) -> bool {
    self.listen_addr.is_some()
      || self.listen_port.is_some()
      || self.max_udp_payload.is_some()
      || self.rrl_per_sec.is_some()
      || self.cache_max_byte.is_some()
      || self.soa_mname.is_some()
      || self.soa_rname.is_some()
      || self.soa_serial.is_some()
      || self.soa_refresh.is_some()
      || self.soa_retry.is_some()
      || self.soa_expire.is_some()
      || self.soa_minimum.is_some()
      || self.root_base.is_some()
  }

  fn validate(&self) -> Result<()> {
    if let Some(raw_addr) = self.listen_addr.as_deref() {
      let addr = raw_addr
        .trim()
        .parse::<SocketAddr>()
        .map_err(|_| Error::Invalid(String::from("dns.nt: invalid listen_addr")))?;
      if let Some(listen_port) = self.listen_port
        && listen_port != 0
        && addr.port() != 0
        && addr.port() != listen_port
        && addr.port() != DEFAULT_DNS_PORT
        && listen_port != DEFAULT_DNS_PORT
      {
        return Err(Error::Invalid(String::from(
          "dns.nt: listen_addr port conflicts with listen_port",
        )));
      }
    }
    if let Some(max_udp) = self.max_udp_payload {
      if max_udp < 512 {
        return Err(Error::Invalid(String::from(
          "dns.nt: max_udp_payload below 512",
        )));
      }
      if max_udp > MAX_EDNS_UDP_PAYLOAD {
        return Err(Error::Invalid(String::from(
          "dns.nt: max_udp_payload above 4096",
        )));
      }
    }
    if self
      .cache_max_byte
      .is_some_and(|byte| byte < MIN_CACHE_MAX_BYTE)
    {
      return Err(Error::Invalid(String::from(
        "dns.nt: cache_max_byte below 1024",
      )));
    }
    if self
      .soa_mname
      .as_deref()
      .is_some_and(|raw| raw.trim().is_empty())
    {
      return Err(Error::Invalid(String::from("dns.nt: invalid soa_mname")));
    }
    if self
      .soa_rname
      .as_deref()
      .is_some_and(|raw| raw.trim().is_empty())
    {
      return Err(Error::Invalid(String::from("dns.nt: invalid soa_rname")));
    }
    if self.soa_minimum.is_some_and(|ttl| ttl > MAX_RECORD_TTL) {
      return Err(Error::Invalid(String::from(
        "dns.nt: soa_minimum out of range",
      )));
    }
    if self
      .root_base
      .as_deref()
      .is_some_and(|raw| raw.trim().is_empty())
    {
      return Err(Error::Invalid(String::from("dns.nt: empty root_base")));
    }
    Ok(())
  }
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct MailNtProbe {
  enabled: Option<bool>,
  hostname: Option<String>,
  #[serde(alias = "ports", deserialize_with = "de_opt_u16_list")]
  port_li: Option<Vec<u16>>,
  max_msg_byte: Option<usize>,
  auth_cache_ttl_ms: Option<u64>,
  auth_cache_max_byte: Option<usize>,
  outbound_concurrency: Option<u16>,
  #[serde(alias = "tls_cert")]
  tls_cert_path: Option<String>,
  #[serde(alias = "tls_key")]
  tls_key_path: Option<String>,
  tls_enabled: Option<String>,
  mem_budget_byte: Option<usize>,
  max_received_hops: Option<usize>,
  max_internal_forward_hops: Option<usize>,
  loop_dedup_ttl_ms: Option<u64>,
  strict_dmarc_temp_err: Option<String>,
  srs_secret: Option<String>,
  #[serde(deserialize_with = "de_opt_str_list")]
  fbl_local_parts: Option<Vec<String>>,
  #[serde(deserialize_with = "de_opt_str_list")]
  trusted_fbl_domains: Option<Vec<String>>,
  bucket_resource_id: Option<u64>,
  forward_http_listen: Option<String>,
  forward_http_trust_proxy: Option<String>,
  public_base_url: Option<String>,
}

impl MailNtProbe {
  const fn has_any_field(&self) -> bool {
    self.hostname.is_some()
      || self.port_li.is_some()
      || self.max_msg_byte.is_some()
      || self.auth_cache_ttl_ms.is_some()
      || self.auth_cache_max_byte.is_some()
      || self.outbound_concurrency.is_some()
      || self.tls_cert_path.is_some()
      || self.tls_key_path.is_some()
      || self.tls_enabled.is_some()
      || self.mem_budget_byte.is_some()
      || self.max_received_hops.is_some()
      || self.max_internal_forward_hops.is_some()
      || self.loop_dedup_ttl_ms.is_some()
      || self.strict_dmarc_temp_err.is_some()
      || self.srs_secret.is_some()
      || self.fbl_local_parts.is_some()
      || self.trusted_fbl_domains.is_some()
      || self.bucket_resource_id.is_some()
      || self.forward_http_listen.is_some()
      || self.forward_http_trust_proxy.is_some()
      || self.public_base_url.is_some()
  }

  fn validate(&self) -> Result<()> {
    if self
      .hostname
      .as_deref()
      .is_some_and(|raw| raw.trim().is_empty())
    {
      return Err(Error::Invalid(String::from("mail.nt: empty hostname")));
    }
    if self.port_li.as_ref().is_some_and(|li| li.contains(&0)) {
      return Err(Error::Invalid(String::from(
        "mail.nt: port must be non-zero",
      )));
    }
    if self.max_msg_byte == Some(0) {
      return Err(Error::Invalid(String::from(
        "mail.nt: max_msg_byte must be non-zero",
      )));
    }
    let cert = self
      .tls_cert_path
      .as_deref()
      .map(str::trim)
      .filter(|s| !s.is_empty());
    let key = self
      .tls_key_path
      .as_deref()
      .map(str::trim)
      .filter(|s| !s.is_empty());
    if cert.is_some() != key.is_some() {
      return Err(Error::Invalid(String::from(
        "mail.nt: requires both tls_cert_path and tls_key_path",
      )));
    }
    let tls_enabled = self
      .tls_enabled
      .as_deref()
      .map(parse_mail_bool)
      .transpose()?;
    if tls_enabled == Some(true) && cert.is_none() {
      return Err(Error::Invalid(String::from(
        "mail.nt: tls_enabled requires tls_cert_path",
      )));
    }
    if let Some(raw) = self.strict_dmarc_temp_err.as_deref() {
      let _ = parse_mail_bool(raw)?;
    }
    if let Some(raw) = self.forward_http_trust_proxy.as_deref() {
      let _ = parse_mail_bool(raw)?;
    }
    if let Some(trimmed) = self
      .srs_secret
      .as_deref()
      .map(str::trim)
      .filter(|s| !s.is_empty())
    {
      let decoded = decode_hex_array::<32>(trimmed.as_bytes())
        .ok_or_else(|| Error::Invalid(String::from("mail.nt: srs_secret must be 64 hex chars")))?;
      if decoded == [0_u8; 32] {
        return Err(Error::Invalid(String::from(
          "mail.nt: srs_secret must not be all-zero",
        )));
      }
    }
    if self.bucket_resource_id == Some(0) {
      return Err(Error::Invalid(String::from(
        "mail.nt: bucket_resource_id must be non-zero",
      )));
    }
    if let Some(raw) = self
      .forward_http_listen
      .as_deref()
      .map(str::trim)
      .filter(|s| !s.is_empty())
    {
      raw
        .parse::<SocketAddr>()
        .map_err(|_| Error::Invalid(String::from("mail.nt: invalid forward_http_listen")))?;
    }
    if let Some(raw) = self
      .public_base_url
      .as_deref()
      .map(str::trim)
      .filter(|s| !s.is_empty())
    {
      let normalized = raw.trim_end_matches('/');
      if !normalized.starts_with("https://") && !normalized.starts_with("http://") {
        return Err(Error::Invalid(String::from(
          "mail.nt: invalid public_base_url",
        )));
      }
    }
    Ok(())
  }
}

fn parse_mail_bool(raw: &str) -> Result<bool> {
  match raw.trim() {
    "true" | "yes" | "1" => Ok(true),
    "false" | "no" | "0" => Ok(false),
    _ => Err(Error::Invalid(String::from(
      "mail.nt: expected boolean value",
    ))),
  }
}

fn de_opt_u16_list<'de, D: Deserializer<'de>>(
  deserializer: D,
) -> core::result::Result<Option<Vec<u16>>, D::Error> {
  struct OptPortVisitor;
  impl<'de> Visitor<'de> for OptPortVisitor {
    type Value = Option<Vec<u16>>;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
      f.write_str("a u16 port or list of u16 ports")
    }

    fn visit_str<E: de::Error>(self, val: &str) -> core::result::Result<Self::Value, E> {
      let trimmed = val.trim();
      if trimmed.is_empty() {
        return Ok(Some(Vec::new()));
      }
      let port = trimmed.parse::<u16>().map_err(E::custom)?;
      Ok(Some(vec![port]))
    }

    fn visit_seq<A: SeqAccess<'de>>(
      self,
      mut seq: A,
    ) -> core::result::Result<Self::Value, A::Error> {
      let mut out = Vec::new();
      while let Some(item) = seq.next_element::<String>()? {
        let port = item.trim().parse::<u16>().map_err(de::Error::custom)?;
        out.push(port);
      }
      Ok(Some(out))
    }
  }
  deserializer.deserialize_any(OptPortVisitor)
}

fn de_opt_str_list<'de, D: Deserializer<'de>>(
  deserializer: D,
) -> core::result::Result<Option<Vec<String>>, D::Error> {
  struct OptStrListVisitor;
  impl<'de> Visitor<'de> for OptStrListVisitor {
    type Value = Option<Vec<String>>;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
      f.write_str("a comma-separated string or list of strings")
    }

    fn visit_str<E: de::Error>(self, val: &str) -> core::result::Result<Self::Value, E> {
      Ok(Some(
        val
          .split(',')
          .map(|s| s.trim().to_ascii_lowercase())
          .filter(|s| !s.is_empty())
          .collect(),
      ))
    }

    fn visit_seq<A: SeqAccess<'de>>(
      self,
      mut seq: A,
    ) -> core::result::Result<Self::Value, A::Error> {
      let mut out = Vec::new();
      while let Some(item) = seq.next_element::<String>()? {
        let norm = item.trim().to_ascii_lowercase();
        if !norm.is_empty() {
          out.push(norm);
        }
      }
      Ok(Some(out))
    }
  }
  deserializer.deserialize_any(OptStrListVisitor)
}

/// Validates `raw` against the strict schema of `label` and extracts `(enabled, has_fields, stripped)`.
pub(crate) fn probe_section_enabled(
  raw: &str,
  label: &str,
) -> Result<(Option<bool>, bool, String)> {
  let (enabled, has_fields) = match label {
    "dns.nt" => {
      let probe = serde_nt::from_str::<Option<DnsNtProbe>>(raw)
        .map_err(|err| Error::Invalid(format!("{label}: invalid NestedText config: {err}")))?;
      match probe {
        Some(p) => {
          p.validate()?;
          (p.enabled, p.has_any_field())
        }
        None => (None, false),
      }
    }
    "mail.nt" => {
      let probe = serde_nt::from_str::<Option<MailNtProbe>>(raw)
        .map_err(|err| Error::Invalid(format!("{label}: invalid NestedText config: {err}")))?;
      match probe {
        Some(p) => {
          p.validate()?;
          (p.enabled, p.has_any_field())
        }
        None => (None, false),
      }
    }
    _ => {
      let probe = serde_nt::from_str::<Option<SectionEnabledProbe>>(raw)
        .map_err(|err| Error::Invalid(format!("{label}: invalid NestedText config: {err}")))?;
      match probe {
        Some(p) => (p.enabled, p.enabled.is_some()),
        None => (None, false),
      }
    }
  };
  let mut stripped = String::with_capacity(raw.len());
  for line in raw.lines() {
    let is_top_enabled = !line.starts_with([' ', '\t'])
      && line
        .split_once(':')
        .is_some_and(|(key, _)| key.trim() == "enabled");
    if !is_top_enabled {
      stripped.push_str(line);
      stripped.push('\n');
    }
  }
  Ok((enabled, has_fields, stripped))
}

/// Validates `raw` and strips top-level `enabled:` before forwarding to `dns`/`mail` parsers.
#[cfg(any(feature = "dns", feature = "mail_send"))]
pub(crate) fn split_section_enabled(raw: &str, label: &str) -> Result<(Option<bool>, String)> {
  let (enabled, _, stripped) = probe_section_enabled(raw, label)?;
  Ok((enabled, stripped))
}
