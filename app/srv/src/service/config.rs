//! Boot-thread service configuration probing and startup validation (`IF15`).

use std::path::Path;

#[cfg(feature = "dns")]
use anydb_dns_server::{DnsServerConfig, load_dns_config};
#[cfg(feature = "dns")]
use anydb_dns_verify::{VerifyConfig, load_verify_config};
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
        out.mail = Some(
          load_server_config(&dir.join("mail.nt"))
            .map_err(|err| Error::Invalid(format!("mail.nt: {err}")))?,
        );
        out.local_send_enabled = dir.join("mail").join("ip.nt").exists();
        out.has_any = true;
      }
      #[cfg(not(feature = "mail_send"))]
      return Err(Error::Invalid(String::from(
        "mail service is enabled but this binary was built without the mail_send feature",
      )));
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
