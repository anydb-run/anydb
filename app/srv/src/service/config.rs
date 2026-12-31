//! Boot-thread service configuration probing and startup validation (`IF15`).

use core::fmt;
#[cfg(feature = "mail_send")]
use std::fs;
use std::path::Path;

#[cfg(feature = "dns")]
use anydb_dns_server::{DkimKeyring, DnsServerConfig, parse_dns_config};
#[cfg(feature = "dns")]
use anydb_dns_verify::{VerifyConfig, load_verify_config};
#[cfg(all(feature = "mail_send", not(feature = "dns")))]
use anydb_mail_core::DkimKeyring;
#[cfg(feature = "mail_send")]
use anydb_mail_route::{MailIpConfig, load_ip_config};
#[cfg(feature = "mail_send")]
use anydb_mail_server::{MailCertSnapshot, MailCertStore, MailServerConfig, parse_server_config};
#[cfg(any(feature = "dns", feature = "mail_send"))]
use byte_hex::decode_hex_array;
#[cfg(feature = "mail_send")]
use log::warn;

#[cfg(feature = "mail_send")]
use crate::admin::MailDkimEnsureRx;
#[cfg(any(feature = "dns", feature = "mail_send"))]
use crate::config::{read_optional_nt_text, split_section_enabled};
use crate::{
  config::{DaemonCfg, OptionalNtText},
  error::{Error, Result},
};

/// Validates startup configuration selectively for enabled `dns` / `mail` roles (`IF15`).
pub fn validate_startup_for(dir: &Path, enable_dns: bool, enable_mail: bool) -> Result<()> {
  let _ = PreloadedServices::load(dir, enable_dns, enable_mail)?;
  Ok(())
}

/// Validates startup configuration using the `dns.nt` / `mail.nt` snapshot of `cfg`.
pub fn validate_startup_for_cfg(
  cfg: &DaemonCfg,
  enable_dns: bool,
  enable_mail: bool,
) -> Result<()> {
  let _ = PreloadedServices::from_cfg(cfg, enable_dns, enable_mail)?;
  Ok(())
}

/// Optional per-core DNS and mail configs preloaded once on the boot thread.
#[derive(Clone, Default)]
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
  /// Preloaded outbound IP configuration parsed from `mail/ip.nt` when present and valid.
  #[cfg(feature = "mail_send")]
  pub mail_ip_cfg: Option<MailIpConfig>,
  /// Optional cross-core receiver servicing DKIM ensure requests.
  #[cfg(feature = "mail_send")]
  pub mail_dkim_rx: Option<MailDkimEnsureRx>,
  /// Shared versioned DKIM master keyring loaded from `dkim.nt`.
  #[cfg(any(feature = "dns", feature = "mail_send"))]
  pub dkim_keyring: Option<DkimKeyring>,
  /// Whether `mail/ip.nt` exists and enables local outbound mail.
  pub local_send_enabled: bool,
  /// True when at least one configured service was preloaded.
  pub has_any: bool,
}

impl fmt::Debug for PreloadedServices {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    let mut ds = f.debug_struct("PreloadedServices");
    #[cfg(feature = "dns")]
    ds.field("dns", &self.dns).field("verify", &self.verify);
    #[cfg(feature = "mail_send")]
    ds.field("mail", &self.mail)
      .field("mail_ip_cfg", &self.mail_ip_cfg)
      .field("mail_dkim_rx", &self.mail_dkim_rx.is_some());
    #[cfg(any(feature = "dns", feature = "mail_send"))]
    ds.field("dkim_keyring", &self.dkim_keyring);
    ds.field("local_send_enabled", &self.local_send_enabled)
      .field("has_any", &self.has_any)
      .finish()
  }
}

impl PreloadedServices {
  /// Probes and parses `dns.nt` / `mail.nt` once on the synchronous boot thread so
  /// per-core async loops never perform blocking `std::fs` probes or reads.
  pub fn load(dir: &Path, enable_dns: bool, enable_mail: bool) -> Result<Self> {
    Self::load_with_snapshot(
      dir,
      enable_dns,
      enable_mail,
      OptionalNtText::Unread,
      OptionalNtText::Unread,
    )
  }

  /// Parses `dns.nt` / `mail.nt` from the configuration snapshot in `cfg`.
  ///
  /// Snapshot misses are treated as known absent and never probe the filesystem.
  pub fn from_cfg(cfg: &DaemonCfg, enable_dns: bool, enable_mail: bool) -> Result<Self> {
    Self::load_with_snapshot(
      &cfg.conf_dir,
      enable_dns,
      enable_mail,
      cfg.dir_services.dns_nt_state(),
      cfg.dir_services.mail_nt_state(),
    )
  }

  /// Parses preloaded `dns.nt` / `mail.nt` text without reading those files again.
  pub fn load_with_texts(
    dir: &Path,
    enable_dns: bool,
    enable_mail: bool,
    dns_nt: Option<&str>,
    mail_nt: Option<&str>,
  ) -> Result<Self> {
    Self::load_with_snapshot(
      dir,
      enable_dns,
      enable_mail,
      dns_nt.map_or(OptionalNtText::Unread, OptionalNtText::Text),
      mail_nt.map_or(OptionalNtText::Unread, OptionalNtText::Text),
    )
  }

  /// Parses `dns.nt` / `mail.nt` with explicit snapshot states.
  ///
  /// `Text` takes priority over the filesystem, `Missing` is a known absence,
  /// and `Unread` permits a single filesystem read.
  pub fn load_with_snapshot(
    dir: &Path,
    enable_dns: bool,
    enable_mail: bool,
    dns_nt: OptionalNtText<'_>,
    mail_nt: OptionalNtText<'_>,
  ) -> Result<Self> {
    #[cfg(any(feature = "dns", feature = "mail_send"))]
    let mut out = Self::default();
    #[cfg(not(any(feature = "dns", feature = "mail_send")))]
    let out = Self::default();
    #[cfg(feature = "dns")]
    if enable_dns {
      let text = resolve_service_text(dir, "dns.nt", dns_nt)?;
      if let Some(text) = text {
        let (_, stripped) = split_section_enabled(&text, "dns.nt")?;
        out.dns = Some(
          parse_dns_config(&stripped).map_err(|err| Error::Invalid(format!("dns.nt: {err}")))?,
        );
        out.verify = Some(
          load_verify_config(&dir.join("dns-verify.nt"))
            .map_err(|err| Error::Invalid(format!("dns-verify.nt: {err}")))?,
        );
        out.has_any = true;
      }
    }
    #[cfg(not(feature = "dns"))]
    if enable_dns && dns_nt.is_present(&dir.join("dns.nt")) {
      return Err(Error::Invalid(String::from(
        "dns.nt is configured but this binary was built without the dns feature",
      )));
    }
    #[cfg(feature = "mail_send")]
    if enable_mail {
      let text = resolve_service_text(dir, "mail.nt", mail_nt)?;
      if let Some(text) = text {
        let (_, stripped) = split_section_enabled(&text, "mail.nt")?;
        let mut mail_cfg = parse_server_config(&stripped)
          .map_err(|err| Error::Invalid(format!("mail.nt: {err}")))?;
        if mail_cfg.bucket_resource_id.is_none_or(|id| id == 0) {
          return Err(Error::Invalid(String::from(
            "mail.nt: missing non-zero bucket_resource_id",
          )));
        }
        preload_mail_tls_snapshot(&mut mail_cfg)?;
        out.mail = Some(mail_cfg);
        let ip_path = dir.join("mail").join("ip.nt");
        match load_ip_config(&ip_path) {
          Ok(Some(cfg)) => {
            out.local_send_enabled = true;
            out.mail_ip_cfg = Some(cfg);
          }
          Ok(None) => {
            out.local_send_enabled = false;
            out.mail_ip_cfg = None;
          }
          Err(err) => {
            out.local_send_enabled = true;
            out.mail_ip_cfg = None;
            warn!(
              "mail outbound disabled: failed loading {}: {err}",
              ip_path.display()
            );
          }
        }
        out.has_any = true;
      }
    }
    #[cfg(not(feature = "mail_send"))]
    if enable_mail && mail_nt.is_present(&dir.join("mail.nt")) {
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
fn resolve_service_text(
  dir: &Path,
  label: &str,
  state: OptionalNtText<'_>,
) -> Result<Option<String>> {
  match state {
    OptionalNtText::Text(text) => Ok(Some(text.to_owned())),
    OptionalNtText::Missing => Ok(None),
    OptionalNtText::Unread => read_optional_nt_text(&dir.join(label), label),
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
  let key = decode_hex_array::<32>(hex.as_bytes())
    .ok_or_else(|| Error::Invalid(String::from("dkim.nt: invalid hex in master key")))?;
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

#[cfg(feature = "mail_send")]
fn preload_mail_tls_snapshot(mail_cfg: &mut MailServerConfig) -> Result<()> {
  if mail_cfg.tls_enabled == Some(false) {
    return Ok(());
  }
  let cert_path = mail_cfg
    .tls_cert_path
    .as_deref()
    .map(str::trim)
    .filter(|s| !s.is_empty());
  let key_path = mail_cfg
    .tls_key_path
    .as_deref()
    .map(str::trim)
    .filter(|s| !s.is_empty());
  match (cert_path, key_path) {
    (Some(cert), Some(key)) => {
      if let Some(snapshot) = mail_cfg.tls_cert_snapshot.as_ref() {
        let _ = MailCertStore::try_from_pem(snapshot.cert_pem.clone(), snapshot.key_pem.clone())
          .map_err(|err| Error::Invalid(format!("mail.nt: tls load failed: {err}")))?;
        return Ok(());
      }
      let cert_pem = fs::read_to_string(cert).map_err(|err| {
        Error::Invalid(format!(
          "mail.nt: failed to read tls_cert_path {cert}: {err}"
        ))
      })?;
      let key_pem = fs::read_to_string(key).map_err(|err| {
        Error::Invalid(format!("mail.nt: failed to read tls_key_path {key}: {err}"))
      })?;
      let snapshot = MailCertSnapshot::new(cert_pem, key_pem)
        .map_err(|err| Error::Invalid(format!("mail.nt: tls load failed: {err}")))?;
      let _ = MailCertStore::try_from_pem(snapshot.cert_pem.clone(), snapshot.key_pem.clone())
        .map_err(|err| Error::Invalid(format!("mail.nt: tls load failed: {err}")))?;
      mail_cfg.tls_cert_snapshot = Some(snapshot);
      Ok(())
    }
    (Some(_), None) | (None, Some(_)) => Err(Error::Invalid(String::from(
      "mail.nt: requires both tls_cert_path and tls_key_path",
    ))),
    (None, None) => {
      if let Some(snapshot) = mail_cfg.tls_cert_snapshot.as_ref() {
        let _ = MailCertStore::try_from_pem(snapshot.cert_pem.clone(), snapshot.key_pem.clone())
          .map_err(|err| Error::Invalid(format!("mail.nt: tls load failed: {err}")))?;
      }
      Ok(())
    }
  }
}

#[cfg(any(feature = "dns", feature = "mail_send"))]
fn load_optional_dkim_keyring(path: &Path) -> Result<Option<DkimKeyring>> {
  let Some(text) = read_optional_nt_text(path, "dkim.nt")? else {
    return Ok(None);
  };
  parse_dkim_keyring(&text).map(Some)
}
