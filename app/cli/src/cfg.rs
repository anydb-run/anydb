//! Global command configuration and its `.nt` file representation.

use core::{fmt, str::FromStr};

use hio_cert::client::ClientVerifyMode;
use itoa::Buffer;
use serde::Deserialize;

use crate::error::{Error, Result};

/// Default PostgreSQL host.
pub const DEFAULT_HOST: &str = "127.0.0.1";
/// Default PostgreSQL port.
pub const DEFAULT_PORT: u16 = 5432;
/// Default login role.
pub const DEFAULT_USER: &str = "postgres";
/// Default PD HTTP address.
pub const DEFAULT_PD: &str = "127.0.0.1:2379";
/// Default keyspace prefix shown by the operational commands.
pub const DEFAULT_KEYSPACE_PREFIX: &str = "anydb";
/// Default number of rows in one `repl verify-sync` chunk.
pub const DEFAULT_CHUNK: u64 = 1_000;

/// Transport security negotiated with a PostgreSQL server.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum SslMode {
  /// Plaintext only.
  Disable,
  /// Try plaintext first, then reconnect and retry over TLS when the server
  /// rejects the plaintext startup.
  Allow,
  /// Try TLS first, then fall back to plaintext.
  #[default]
  Prefer,
  /// Require TLS without verifying the certificate.
  Require,
  /// Require TLS and verify the certificate chain.
  VerifyCa,
  /// Require TLS and verify both the chain and the host name.
  VerifyFull,
}

impl SslMode {
  /// Wire spelling accepted by `--sslmode`.
  pub const fn as_str(self) -> &'static str {
    match self {
      Self::Disable => "disable",
      Self::Allow => "allow",
      Self::Prefer => "prefer",
      Self::Require => "require",
      Self::VerifyCa => "verify-ca",
      Self::VerifyFull => "verify-full",
    }
  }

  /// Whether the mode refuses a plaintext fallback.
  pub const fn requires_tls(self) -> bool {
    matches!(self, Self::Require | Self::VerifyCa | Self::VerifyFull)
  }

  /// Whether the certificate chain and host name must be verified.
  pub const fn verifies_certificate(self) -> bool {
    matches!(self, Self::VerifyCa | Self::VerifyFull)
  }

  /// Certificate policy the outbound TLS connector applies.
  pub const fn tls_client_mode(self) -> ClientVerifyMode {
    match self {
      Self::VerifyCa => ClientVerifyMode::VerifyCa,
      Self::VerifyFull => ClientVerifyMode::VerifyFull,
      Self::Disable | Self::Allow | Self::Prefer | Self::Require => ClientVerifyMode::NoVerify,
    }
  }
}

impl fmt::Display for SslMode {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(self.as_str())
  }
}

impl FromStr for SslMode {
  type Err = Error;

  fn from_str(value: &str) -> Result<Self> {
    match value {
      "disable" => Ok(Self::Disable),
      "allow" => Ok(Self::Allow),
      "prefer" => Ok(Self::Prefer),
      "require" => Ok(Self::Require),
      "verify-ca" => Ok(Self::VerifyCa),
      "verify-full" => Ok(Self::VerifyFull),
      other => Err(Error::Invalid(format!("unknown sslmode `{other}`"))),
    }
  }
}

/// Output layout of a result set.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum OutputFormat {
  /// Aligned text table.
  #[default]
  Table,
  /// One JSON array.
  Json,
  /// Comma separated values.
  Csv,
}

impl OutputFormat {
  /// Wire spelling accepted by `--format`.
  pub const fn as_str(self) -> &'static str {
    match self {
      Self::Table => "table",
      Self::Json => "json",
      Self::Csv => "csv",
    }
  }
}

impl fmt::Display for OutputFormat {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(self.as_str())
  }
}

impl FromStr for OutputFormat {
  type Err = Error;

  fn from_str(value: &str) -> Result<Self> {
    match value {
      "table" => Ok(Self::Table),
      "json" => Ok(Self::Json),
      "csv" => Ok(Self::Csv),
      other => Err(Error::Invalid(format!("unknown format `{other}`"))),
    }
  }
}

/// Values read from a `.nt` configuration file.
///
/// Unknown keys are rejected so a typo never silently falls back to a default.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CliFileCfg {
  /// PostgreSQL host.
  pub host: Option<String>,
  /// PostgreSQL port.
  pub port: Option<u16>,
  /// Login role.
  pub user: Option<String>,
  /// Login password.
  pub password: Option<String>,
  /// Requested database.
  pub database: Option<String>,
  /// Tenant selected for the session.
  pub tenant: Option<String>,
  /// API v2 keyspace prefix shared by every engine.
  pub keyspace_prefix: Option<String>,
  /// PD HTTP address.
  pub pd: Option<String>,
  /// Transport security mode.
  pub sslmode: Option<SslMode>,
  /// Disable TLS even when `sslmode` requests it.
  #[serde(default)]
  pub no_tls: Option<bool>,
  /// Default result layout.
  pub format: Option<OutputFormat>,
  /// Fallback statement timeout applied by `tenant create` and `tenant set-timeout`.
  pub default_tenant_timeout: Option<String>,
}

/// Fully resolved global configuration.
#[derive(Debug, Clone)]
pub struct GlobalCfg {
  /// PostgreSQL host.
  pub host: String,
  /// PostgreSQL port.
  pub port: u16,
  /// Login role, possibly in `role@tenant` form.
  pub user: String,
  /// Login password.
  pub password: String,
  /// Requested database.
  pub database: Option<String>,
  /// Explicit tenant selected for the session.
  pub tenant: Option<String>,
  /// API v2 keyspace prefix shared by every engine.
  pub keyspace_prefix: String,
  /// Whether the keyspace prefix was selected explicitly by the user or `.nt`.
  pub keyspace_prefix_explicit: bool,
  /// PD HTTP address.
  pub pd: String,
  /// Transport security mode after applying `--no-tls`.
  pub sslmode: SslMode,
  /// Default result layout.
  pub format: OutputFormat,
  /// Fallback statement timeout from `.nt`.
  pub default_tenant_timeout: Option<u64>,
  /// Configuration file the values were loaded from.
  pub config_path: Option<String>,
}

impl GlobalCfg {
  /// Splits `role@tenant`, returning the bare role and the compound tenant.
  pub fn split_user(&self) -> (String, Option<String>) {
    split_user_tenant(&self.user)
  }

  /// Tenant selected explicitly or through a compound role name.
  pub fn effective_tenant(&self) -> Option<String> {
    self.tenant.clone().or_else(|| self.split_user().1)
  }
}

/// Splits a `<role>@<tenant>` login name.
///
/// A missing or empty part leaves the whole input as the role.
pub fn split_user_tenant(value: &str) -> (String, Option<String>) {
  match value.rsplit_once('@') {
    Some((role, tenant)) if !role.is_empty() && !tenant.is_empty() => {
      (String::from(role), Some(String::from(tenant)))
    }
    _ => (String::from(value), None),
  }
}

/// Parses a duration into whole milliseconds.
///
/// Accepted forms are bare milliseconds (`5000`), `ms`, `s`, `m`, `h` and `d`
/// suffixes. No regular expression is used, so the scan is one pass.
pub fn parse_duration_ms(value: &str) -> Result<u64> {
  let text = value.trim();
  if text.is_empty() {
    return Err(Error::Invalid(String::from("empty duration")));
  }
  let split = text
    .find(|ch: char| !ch.is_ascii_digit() && ch != '.')
    .unwrap_or(text.len());
  let (number, suffix) = text.split_at(split);
  if number.is_empty() {
    return Err(Error::Invalid(format!("invalid duration `{value}`")));
  }
  let unit_ms: u64 = match suffix.trim() {
    "" | "ms" => 1,
    "s" => 1_000,
    "m" => 60_000,
    "h" => 3_600_000,
    "d" => 86_400_000,
    other => {
      return Err(Error::Invalid(format!(
        "unknown duration suffix `{other}` in `{value}`"
      )));
    }
  };
  if !number.contains('.') {
    let amount = number
      .parse::<u64>()
      .map_err(|_| Error::Invalid(format!("invalid duration `{value}`")))?;
    let ms = amount
      .checked_mul(unit_ms)
      .ok_or_else(|| Error::Invalid(format!("duration `{value}` overflows u64 milliseconds")))?;
    return Ok(if amount > 0 && ms == 0 { 1 } else { ms });
  }
  let amount = number
    .parse::<f64>()
    .map_err(|_| Error::Invalid(format!("invalid duration `{value}`")))?;
  if !amount.is_finite() || amount < 0.0 {
    return Err(Error::Invalid(format!("invalid duration `{value}`")));
  }
  let scaled = amount * unit_ms as f64;
  // `u64::MAX as f64` rounds up to 2^64, so compare against that bound.
  if !scaled.is_finite() || scaled >= 18_446_744_073_709_551_616.0 {
    return Err(Error::Invalid(format!(
      "duration `{value}` overflows u64 milliseconds"
    )));
  }
  let rounded = scaled.round();
  if rounded >= 18_446_744_073_709_551_616.0 {
    return Err(Error::Invalid(format!(
      "duration `{value}` overflows u64 milliseconds"
    )));
  }
  let ms = rounded as u64;
  Ok(if amount > 0.0 && ms == 0 { 1 } else { ms })
}

/// The one destination used by a command.
#[derive(Debug, Clone)]
pub struct Target {
  /// Host name or numeric address.
  pub host: String,
  /// Destination port.
  pub port: u16,
  /// Login role exactly as supplied.
  pub user: String,
  /// Explicit tenant hint sent in the startup packet.
  pub tenant: Option<String>,
  /// Requested database.
  pub database: Option<String>,
}

impl Target {
  /// Builds the destination from the global configuration.
  pub fn from_cfg(cfg: &GlobalCfg) -> Self {
    Self {
      host: cfg.host.clone(),
      port: cfg.port,
      user: cfg.user.clone(),
      tenant: cfg.tenant.clone(),
      database: cfg.database.clone(),
    }
  }

  /// Tenant displayed for the destination.
  pub fn display_tenant(&self) -> Option<String> {
    self
      .tenant
      .clone()
      .or_else(|| split_user_tenant(&self.user).1)
  }

  /// Compact `role@tenant@host:port/database` label.
  pub fn label(&self) -> String {
    let (role, compound) = split_user_tenant(&self.user);
    let tenant = self.tenant.clone().or(compound);
    let mut out = role;
    if let Some(tenant) = tenant {
      out.push('@');
      out.push_str(&tenant);
    }
    out.push('@');
    out.push_str(&self.host);
    out.push(':');
    let mut port_buf = Buffer::new();
    out.push_str(port_buf.format(self.port));
    if let Some(database) = &self.database
      && !database.is_empty()
    {
      out.push('/');
      out.push_str(database);
    }
    out
  }
}
