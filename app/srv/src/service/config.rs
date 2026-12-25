//! Boot-thread service configuration probing and startup validation (`IF15`).

#[cfg(any(feature = "dns", feature = "mail_send"))]
use core::str::from_utf8;
use std::path::Path;
#[cfg(any(feature = "dns", feature = "mail_send"))]
use std::{fs, io::ErrorKind};

#[cfg(feature = "dns")]
use anydb_dns_server::{DkimKeyring, DnsServerConfig, load_dns_config};
#[cfg(feature = "dns")]
use anydb_dns_verify::{VerifyConfig, load_verify_config};
#[cfg(all(feature = "mail_send", not(feature = "dns")))]
use anydb_mail_core::DkimKeyring;
#[cfg(feature = "mail_send")]
use anydb_mail_server::{MailServerConfig, load_server_config};

use crate::error::{Error, Result};

/// Validates startup configuration selectively for enabled `dns` / `mail` roles (`IF15`).
pub fn validate_startup_for(dir: &Path, enable_dns: bool, enable_mail: bool) -> Result<()> {
  let _ = PreloadedServices::load(dir, enable_dns, enable_mail)?;
  Ok(())
}

/// Optional per-core DNS and mail configs preloaded once on the boot thread.
#[derive(Debug, Clone, Default)]
pub struct PreloadedServices {
  /// Preloaded DNS config when `dns.nt` exists and DNS is enabled.
  #[cfg(feature = "dns")]
  pub dns: Option<DnsServerConfig>,
  /// Preloaded DNS verification config when `dns.nt` exists and DNS is enabled.
  #[cfg(feature = "dns")]
  pub verify: Option<VerifyConfig>,
  /// Preloaded mail server config when `mail.nt` exists and mail is enabled.
  #[cfg(feature = "mail_send")]
  pub mail: Option<MailServerConfig>,
  /// Shared versioned DKIM master keyring loaded from `dkim.nt`.
  #[cfg(any(feature = "dns", feature = "mail_send"))]
  pub dkim_keyring: Option<DkimKeyring>,
  /// Whether `mail/ip.nt` exists and enables local outbound mail.
  pub local_send_enabled: bool,
  /// True when at least one configured service was preloaded.
  pub has_any: bool,
}

impl PreloadedServices {
  /// Probes and parses `dns.nt` / `mail.nt` once on the synchronous boot thread so
  /// per-core async loops never perform blocking `std::fs` probes or reads.
  pub fn load(dir: &Path, enable_dns: bool, enable_mail: bool) -> Result<Self> {
    let mut out = Self::default();
    if enable_dns && dir.join("dns.nt").exists() {
      #[cfg(feature = "dns")]
      {
        out.dns = Some(
          load_dns_config(&dir.join("dns.nt"))
            .map_err(|err| Error::Invalid(format!("dns.nt: {err}")))?,
        );
        out.verify = Some(
          load_verify_config(&dir.join("dns-verify.nt"))
            .map_err(|err| Error::Invalid(format!("dns-verify.nt: {err}")))?,
        );
        out.has_any = true;
      }
      #[cfg(not(feature = "dns"))]
      return Err(Error::Invalid(String::from(
        "dns.nt is configured but this binary was built without the dns feature",
      )));
    }
    if enable_mail && dir.join("mail.nt").exists() {
      #[cfg(feature = "mail_send")]
      {
        let mail_cfg = load_server_config(&dir.join("mail.nt"))
          .map_err(|err| Error::Invalid(format!("mail.nt: {err}")))?;
        if mail_cfg.bucket_resource_id.is_none_or(|id| id == 0) {
          return Err(Error::Invalid(String::from(
            "mail.nt: missing non-zero bucket_resource_id",
          )));
        }
        out.mail = Some(mail_cfg);
        out.local_send_enabled = dir.join("mail").join("ip.nt").exists();
        out.has_any = true;
      }
      #[cfg(not(feature = "mail_send"))]
      return Err(Error::Invalid(String::from(
        "mail service is enabled but this binary was built without the mail_send feature",
      )));
    }
    #[cfg(any(feature = "dns", feature = "mail_send"))]
    if out.has_any {
      let keyring = load_optional_dkim_keyring(&dir.join("dkim.nt"))?;
      #[cfg(feature = "mail_send")]
      let needs_mail_dkim = out.mail.is_some();
      #[cfg(not(feature = "mail_send"))]
      let needs_mail_dkim = false;
      #[cfg(feature = "dns")]
      let needs_dns_dkim = out.dns.as_ref().is_some_and(|dns| dns.root_base.is_some());
      #[cfg(not(feature = "dns"))]
      let needs_dns_dkim = false;

      if (needs_mail_dkim || needs_dns_dkim) && keyring.is_none() {
        return Err(Error::Invalid(String::from(
          "dkim.nt: missing required DKIM master keyring for mail or dynamic DNS",
        )));
      }
      #[cfg(feature = "dns")]
      if let (Some(verify), Some(ring)) = (out.verify.as_mut(), keyring.as_ref()) {
        verify.dkim_keyring = ring.clone();
      }
      out.dkim_keyring = keyring;
    }
    Ok(out)
  }

  /// Returns whether any protocol config was preloaded.
  #[inline]
  #[must_use]
  pub const fn is_empty(&self) -> bool {
    !self.has_any
  }
}

#[cfg(any(feature = "dns", feature = "mail_send"))]
fn parse_hex_key32(raw: &str) -> Result<[u8; 32]> {
  let hex = raw.trim();
  if hex.len() != 64 {
    return Err(Error::Invalid(String::from(
      "dkim.nt: master key must be 64 hex characters (32 bytes)",
    )));
  }
  let mut key = [0_u8; 32];
  let (pairs, _) = hex.as_bytes().as_chunks::<2>();
  for (idx, chunk) in pairs.iter().enumerate() {
    let pair = from_utf8(chunk)
      .map_err(|_| Error::Invalid(String::from("dkim.nt: invalid UTF-8 in master key")))?;
    key[idx] = u8::from_str_radix(pair, 16)
      .map_err(|_| Error::Invalid(String::from("dkim.nt: invalid hex in master key")))?;
  }
  if key == [0_u8; 32] {
    return Err(Error::Invalid(String::from(
      "dkim.nt: master key must not be all zeros",
    )));
  }
  Ok(key)
}

#[cfg(any(feature = "dns", feature = "mail_send"))]
fn parse_dkim_keyring(input: &str) -> Result<DkimKeyring> {
  let mut keyring = DkimKeyring::new();
  let mut seen_vers: Vec<u32> = Vec::new();
  for raw_line in input.lines() {
    let line = raw_line.trim();
    if line.is_empty() || line.starts_with('#') {
      continue;
    }
    let Some((key, value)) = line.split_once(':') else {
      return Err(Error::Invalid(String::from(
        "dkim.nt: expected key: value entry",
      )));
    };
    let key = key.trim();
    let ver_raw = key
      .strip_prefix('v')
      .or_else(|| key.strip_prefix("key_"))
      .ok_or_else(|| Error::Invalid(format!("dkim.nt: unsupported key entry `{key}`")))?;
    let ver = ver_raw
      .parse::<u32>()
      .ok()
      .filter(|&v| v > 0)
      .ok_or_else(|| Error::Invalid(format!("dkim.nt: invalid non-zero key version `{key}`")))?;
    if seen_vers.contains(&ver) {
      return Err(Error::Invalid(format!(
        "dkim.nt: duplicate key version v{ver}"
      )));
    }
    seen_vers.push(ver);
    keyring.insert(ver, parse_hex_key32(value)?);
  }
  if keyring.active_ver().is_none() {
    return Err(Error::Invalid(String::from(
      "dkim.nt: keyring contains no master keys",
    )));
  }
  Ok(keyring)
}

#[cfg(any(feature = "dns", feature = "mail_send"))]
fn load_optional_dkim_keyring(path: &Path) -> Result<Option<DkimKeyring>> {
  match fs::read_to_string(path) {
    Ok(text) => parse_dkim_keyring(&text).map(Some),
    Err(err) if err.kind() == ErrorKind::NotFound => Ok(None),
    Err(err) => Err(Error::Invalid(format!("dkim.nt: {err}"))),
  }
}
