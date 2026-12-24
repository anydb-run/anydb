//! Configuration for domain verification and periodic node patrol.

use std::{fs, io::ErrorKind, path::Path};

use mail_auth_core::DkimKeyring;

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
  let mut cfg = VerifyConfig::default();
  let mut retry_li = Vec::new();
  let mut node_li = Vec::new();
  let mut in_retry = false;
  let mut in_node = false;
  for raw_line in input.lines() {
    let line = raw_line.trim();
    if line.is_empty() || line.starts_with('#') {
      continue;
    }
    if let Some(item) = line.strip_prefix("- ") {
      if in_retry {
        retry_li.push(
          item
            .trim()
            .parse::<u64>()
            .map_err(|_| Error::Config("invalid retry_backoff_ms item"))?,
        );
      } else if in_node {
        node_li.push(
          item
            .trim()
            .parse::<u64>()
            .map_err(|_| Error::Config("invalid node item"))?,
        );
      } else {
        return Err(Error::Config("unexpected list item"));
      }
      continue;
    }
    let Some((key, value)) = line.split_once(':') else {
      return Err(Error::Config("expected key: value in dns-verify.nt"));
    };
    let key = key.trim();
    let value = value.trim();
    in_retry = false;
    in_node = false;
    match key {
      "retry_backoff_ms" => {
        if value.is_empty() {
          in_retry = true;
        } else {
          retry_li.push(
            value
              .parse::<u64>()
              .map_err(|_| Error::Config("invalid retry_backoff_ms"))?,
          );
        }
      }
      "node_host_li" => {
        if value.is_empty() {
          in_node = true;
        } else {
          node_li.push(
            value
              .parse::<u64>()
              .map_err(|_| Error::Config("invalid node_host_li"))?,
          );
        }
      }
      "verified_recheck_ms" => {
        cfg.verified_recheck_ms = value
          .parse::<u64>()
          .map_err(|_| Error::Config("invalid verified_recheck_ms"))?;
      }
      "degraded_recheck_ms" => {
        cfg.degraded_recheck_ms = value
          .parse::<u64>()
          .map_err(|_| Error::Config("invalid degraded_recheck_ms"))?;
      }
      "grace_ms" => {
        cfg.grace_ms = value
          .parse::<u64>()
          .map_err(|_| Error::Config("invalid grace_ms"))?;
      }
      "max_fail_cnt" => {
        cfg.max_fail_cnt = value
          .parse::<u32>()
          .map_err(|_| Error::Config("invalid max_fail_cnt"))?;
      }
      "node_check_ms" => {
        cfg.node_check_ms = value
          .parse::<u64>()
          .map_err(|_| Error::Config("invalid node_check_ms"))?;
      }
      "node_sample_cnt" => {
        cfg.node_sample_cnt = value
          .parse::<u32>()
          .map_err(|_| Error::Config("invalid node_sample_cnt"))?;
      }
      _ => return Err(Error::Config("unknown dns-verify.nt key")),
    }
  }
  if !retry_li.is_empty() {
    for (slot, value) in cfg.retry_backoff_ms.iter_mut().zip(retry_li) {
      *slot = value;
    }
  }
  if !node_li.is_empty() {
    cfg.node_host_li = node_li;
  }
  if cfg.max_fail_cnt == 0 {
    return Err(Error::Config("max_fail_cnt must be non-zero"));
  }
  Ok(cfg)
}
