//! Configuration for domain verification and periodic node patrol.

use core::{fmt, result::Result as CoreResult};
use std::{fs, io::ErrorKind, path::Path};

use mail_auth_core::DkimKeyring;
use serde::{
  Deserialize, Deserializer,
  de::{self, SeqAccess, Visitor},
};

use crate::error::{Error, Result};

/// Default domain verification configuration.
#[derive(Debug, Clone)]
pub struct VerifyConfig {
  /// Failed verification retry delays in order.
  pub retry_backoff_ms: [u64; 3],
  /// Verified domain periodic recheck interval.
  pub verified_recheck_ms: u64,
  /// Degraded domain recheck interval.
  pub degraded_recheck_ms: u64,
  /// Grace window before suspension.
  pub grace_ms: u64,
  /// Consecutive failure threshold before suspension.
  pub max_fail_cnt: u32,
  /// Node IPv6 patrol interval.
  pub node_check_ms: u64,
  /// Node host ids to patrol.
  pub node_host_li: Vec<u64>,
  /// Random sample count per `/64` prefix.
  pub node_sample_cnt: u32,
  /// External versioned DKIM master keyring used to unwrap stored DKIM secrets.
  pub dkim_keyring: DkimKeyring,
}

impl Default for VerifyConfig {
  fn default() -> Self {
    Self {
      retry_backoff_ms: [60_000, 300_000, 900_000],
      verified_recheck_ms: 6 * 3600 * 1000,
      degraded_recheck_ms: 30 * 60 * 1000,
      grace_ms: 24 * 3600 * 1000,
      max_fail_cnt: 3,
      node_check_ms: 5 * 60 * 1000,
      node_host_li: vec![1, 2, 3],
      node_sample_cnt: 4,
      dkim_keyring: DkimKeyring::new(),
    }
  }
}

impl VerifyConfig {
  /// Attaches an external versioned DKIM master keyring to this configuration.
  #[must_use]
  pub fn with_dkim_keyring(mut self, keyring: DkimKeyring) -> Self {
    self.dkim_keyring = keyring;
    self
  }
}

#[derive(Deserialize)]
#[serde(default, deny_unknown_fields)]
struct NtVerifyConfig {
  #[serde(deserialize_with = "de_u64_list")]
  retry_backoff_ms: Vec<u64>,
  verified_recheck_ms: u64,
  degraded_recheck_ms: u64,
  grace_ms: u64,
  max_fail_cnt: u32,
  node_check_ms: u64,
  #[serde(deserialize_with = "de_u64_list")]
  node_host_li: Vec<u64>,
  node_sample_cnt: u32,
}

impl Default for NtVerifyConfig {
  fn default() -> Self {
    let base = VerifyConfig::default();
    Self {
      retry_backoff_ms: Vec::new(),
      verified_recheck_ms: base.verified_recheck_ms,
      degraded_recheck_ms: base.degraded_recheck_ms,
      grace_ms: base.grace_ms,
      max_fail_cnt: base.max_fail_cnt,
      node_check_ms: base.node_check_ms,
      node_host_li: Vec::new(),
      node_sample_cnt: base.node_sample_cnt,
    }
  }
}

fn de_u64_list<'de, D: Deserializer<'de>>(deserializer: D) -> CoreResult<Vec<u64>, D::Error> {
  struct U64ListVisitor;
  impl<'de> Visitor<'de> for U64ListVisitor {
    type Value = Vec<u64>;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
      f.write_str("a u64 scalar or list of u64 values")
    }

    fn visit_str<E: de::Error>(self, val: &str) -> CoreResult<Self::Value, E> {
      let trimmed = val.trim();
      if trimmed.is_empty() {
        return Ok(Vec::new());
      }
      let num = trimmed.parse::<u64>().map_err(E::custom)?;
      Ok(vec![num])
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> CoreResult<Self::Value, A::Error> {
      let mut out = Vec::new();
      while let Some(item) = seq.next_element::<String>()? {
        let num = item.trim().parse::<u64>().map_err(de::Error::custom)?;
        out.push(num);
      }
      Ok(out)
    }
  }
  deserializer.deserialize_any(U64ListVisitor)
}

/// Loads `dns-verify.nt` when present, otherwise returns defaults.
pub fn load_verify_config(path: &Path) -> Result<VerifyConfig> {
  match fs::read_to_string(path) {
    Ok(text) => parse_verify_config(&text),
    Err(err) if err.kind() == ErrorKind::NotFound => Ok(VerifyConfig::default()),
    Err(_) => Err(Error::Config("failed to read dns-verify.nt")),
  }
}

/// Parses `dns-verify.nt` text into strict configuration.
pub fn parse_verify_config(input: &str) -> Result<VerifyConfig> {
  let raw = serde_nt::from_str::<Option<NtVerifyConfig>>(input)
    .map_err(|_| Error::Config("invalid dns-verify.nt"))?
    .unwrap_or_default();

  if raw.max_fail_cnt == 0 {
    return Err(Error::Config("max_fail_cnt must be non-zero"));
  }

  let mut cfg = VerifyConfig {
    verified_recheck_ms: raw.verified_recheck_ms,
    degraded_recheck_ms: raw.degraded_recheck_ms,
    grace_ms: raw.grace_ms,
    max_fail_cnt: raw.max_fail_cnt,
    node_check_ms: raw.node_check_ms,
    node_sample_cnt: raw.node_sample_cnt,
    ..VerifyConfig::default()
  };

  if !raw.retry_backoff_ms.is_empty() {
    for (slot, value) in cfg.retry_backoff_ms.iter_mut().zip(raw.retry_backoff_ms) {
      *slot = value;
    }
  }
  if !raw.node_host_li.is_empty() {
    cfg.node_host_li = raw.node_host_li;
  }

  Ok(cfg)
}
