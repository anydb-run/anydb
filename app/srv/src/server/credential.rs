//! Bootstrap credential resolution for standalone engine listeners.
//!
//! Default tenants are seeded once, so a malformed password variable must fail
//! at boot instead of silently installing an unintended verifier.

use std::env::var_os;

use crate::error::{Error, Result};

/// Environment variable carrying the bootstrap password of the default Valkey tenant.
#[cfg(feature = "valkey")]
pub(super) const VALKEY_PASSWORD_ENV: &str = "ANYDB_VALKEY_PASSWORD";
/// Environment variable that explicitly allows a passwordless Valkey bootstrap.
#[cfg(feature = "valkey")]
pub(super) const VALKEY_ALLOW_NO_PASSWORD_ENV: &str = "ANYDB_VALKEY_ALLOW_NO_PASSWORD";
/// Environment variable carrying the bootstrap password of the default MariaDB role.
#[cfg(feature = "mariadb")]
pub(super) const MARIADB_PASSWORD_ENV: &str = "ANYDB_MARIADB_PASSWORD";
/// Fallback bootstrap password when an explicit environment override is unset.
#[cfg(feature = "mariadb")]
pub(super) const DEFAULT_BOOTSTRAP_PASSWORD: &str = "secret";

/// Resolves a required bootstrap password unless an explicit passwordless flag is set.
///
/// A present but empty or non-UTF-8 value is rejected as a configuration error.
#[cfg(feature = "valkey")]
pub(super) fn required_env_password(
  env_name: &str,
  allow_no_password_env: &str,
) -> Result<Option<String>> {
  let Some(raw) = var_os(env_name) else {
    if allow_passwordless(allow_no_password_env) {
      log::warn!("{allow_no_password_env} is set: the default tenant starts without a password");
      return Ok(None);
    }
    return Err(Error::Invalid(format!(
      "{env_name} is required unless {allow_no_password_env} explicitly allows a passwordless deployment"
    )));
  };
  let passwd = raw
    .into_string()
    .map_err(|_| Error::Invalid(format!("{env_name} must be valid UTF-8")))?;
  if passwd.is_empty() {
    return Err(Error::Invalid(format!("{env_name} must not be empty")));
  }
  Ok(Some(passwd))
}

/// Resolves an optional bootstrap password, falling back to `fallback` when unset.
///
/// A present but empty or non-UTF-8 value is rejected so an operator typo never
/// silently installs an empty credential.
#[cfg(feature = "mariadb")]
pub(super) fn env_password_or_default(env_name: &str, fallback: &str) -> Result<String> {
  let Some(raw) = var_os(env_name) else {
    return Ok(fallback.to_owned());
  };
  let passwd = raw
    .into_string()
    .map_err(|_| Error::Invalid(format!("{env_name} must be valid UTF-8")))?;
  if passwd.is_empty() {
    return Err(Error::Invalid(format!("{env_name} must not be empty")));
  }
  Ok(passwd)
}

/// Whether the operator explicitly opted into a passwordless bootstrap.
#[cfg(feature = "valkey")]
fn allow_passwordless(env_name: &str) -> bool {
  var_os(env_name).is_some_and(|raw| {
    raw
      .to_str()
      .is_some_and(|text| matches!(text, "1" | "true" | "TRUE" | "yes" | "YES"))
  })
}
