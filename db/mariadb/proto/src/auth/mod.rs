//! Pure-Rust authentication helpers for MariaDB native plugins.
//!
//! The crate carries its own SHA-1, SHA-256, SHA-512 and Ed25519 code so the
//! wire codec has no cryptographic dependency and never leaves the core.

use anydb_base::AuthCredential;

use crate::error::{Error, Result};

mod field;
mod point;
mod sha1;
mod sha256;
mod sha512;

/// Authentication plugin name of `mysql_native_password`.
pub const AUTH_MYSQL_NATIVE_PASSWORD: &str = "mysql_native_password";
/// Authentication plugin name of `caching_sha2_password`.
pub const AUTH_CACHING_SHA2_PASSWORD: &str = "caching_sha2_password";
/// Authentication plugin name of MariaDB `client_ed25519`.
pub const AUTH_CLIENT_ED25519: &str = "client_ed25519";

/// Scramble length of `mysql_native_password`.
pub const NATIVE_SCRAMBLE_LEN: usize = 20;
/// Scramble length of `caching_sha2_password`.
pub const CACHING_SHA2_SCRAMBLE_LEN: usize = 20;
/// Fast authentication token length of `caching_sha2_password`.
pub const CACHING_SHA2_TOKEN_LEN: usize = 32;
/// Scramble length of MariaDB `client_ed25519`.
pub const ED25519_SCRAMBLE_LEN: usize = 32;
/// Signature length of MariaDB `client_ed25519`.
pub const ED25519_SIGNATURE_LEN: usize = 64;

/// Authentication plugin a MariaDB client may negotiate.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AuthPlugin {
  /// Legacy double SHA-1 challenge response.
  MysqlNativePassword,
  /// salted SHA-256 challenge response.
  CachingSha2Password,
  /// Ed25519 signature over the server scramble.
  ClientEd25519,
}

impl AuthPlugin {
  /// Resolves a plugin from its wire name.
  ///
  /// # Errors
  ///
  /// Returns [`Error::UnknownAuthPlugin`] for any other name.
  pub fn from_name(name: &[u8]) -> Result<Self> {
    match name {
      b"mysql_native_password" => Ok(Self::MysqlNativePassword),
      b"caching_sha2_password" => Ok(Self::CachingSha2Password),
      b"client_ed25519" => Ok(Self::ClientEd25519),
      _ => Err(Error::UnknownAuthPlugin),
    }
  }

  /// Wire name of the plugin.
  #[must_use]
  pub const fn name(self) -> &'static str {
    match self {
      Self::MysqlNativePassword => AUTH_MYSQL_NATIVE_PASSWORD,
      Self::CachingSha2Password => AUTH_CACHING_SHA2_PASSWORD,
      Self::ClientEd25519 => AUTH_CLIENT_ED25519,
    }
  }

  /// Scramble byte count the server must send.
  #[must_use]
  pub const fn scramble_len(self) -> usize {
    match self {
      Self::MysqlNativePassword => NATIVE_SCRAMBLE_LEN,
      Self::CachingSha2Password => CACHING_SHA2_SCRAMBLE_LEN,
      Self::ClientEd25519 => ED25519_SCRAMBLE_LEN,
    }
  }

  /// Verifies a client response against a stored credential.
  #[must_use]
  pub fn verify(self, credential: &AuthCredential, scramble: &[u8], response: &[u8]) -> bool {
    match (self, credential) {
      (Self::MysqlNativePassword, AuthCredential::MysqlNative(stage2)) => {
        verify_native_password(stage2, scramble, response)
      }
      (Self::CachingSha2Password, AuthCredential::CachingSha2(stage2)) => {
        verify_caching_sha2_password(stage2, scramble, response)
      }
      (Self::ClientEd25519, AuthCredential::Ed25519(public)) => {
        verify_client_ed25519(public, scramble, response)
      }
      _ => false,
    }
  }
}

/// Verifies a response using the credential kind as the plugin selector.
#[must_use]
pub fn verify_credential(credential: &AuthCredential, scramble: &[u8], response: &[u8]) -> bool {
  match credential {
    AuthCredential::MysqlNative(stage2) => verify_native_password(stage2, scramble, response),
    AuthCredential::CachingSha2(stage2) => verify_caching_sha2_password(stage2, scramble, response),
    AuthCredential::Ed25519(public) => verify_client_ed25519(public, scramble, response),
    _ => false,
  }
}

/// Computes the `mysql_native_password` challenge response.
#[must_use]
pub fn mysql_native_password(password: &[u8], scramble: &[u8]) -> [u8; NATIVE_SCRAMBLE_LEN] {
  let stage1 = sha1::digest(password);
  let stage2 = sha1::digest(&stage1);
  let mut hasher = sha1::Sha1::new();
  hasher.update(scramble);
  hasher.update(&stage2);
  let digest = hasher.finalize();
  let mut token = [0_u8; NATIVE_SCRAMBLE_LEN];
  for ((dst, left), right) in token.iter_mut().zip(stage1.iter()).zip(digest.iter()) {
    *dst = left ^ right;
  }
  token
}

/// Computes the `caching_sha2_password` fast challenge response.
#[must_use]
pub fn caching_sha2_password(password: &[u8], scramble: &[u8]) -> [u8; CACHING_SHA2_TOKEN_LEN] {
  let stage1 = sha256::digest(password);
  let stage2 = sha256::digest(&stage1);
  let mut hasher = sha256::Sha256::new();
  hasher.update(&stage2);
  hasher.update(scramble);
  let digest = hasher.finalize();
  let mut token = [0_u8; CACHING_SHA2_TOKEN_LEN];
  for ((dst, left), right) in token.iter_mut().zip(stage1.iter()).zip(digest.iter()) {
    *dst = left ^ right;
  }
  token
}

/// Verifies a `mysql_native_password` response against the stored double hash.
#[must_use]
pub fn verify_native_password(stage2: &[u8; 20], scramble: &[u8], response: &[u8]) -> bool {
  if response.len() != NATIVE_SCRAMBLE_LEN {
    return false;
  }
  let mut hasher = sha1::Sha1::new();
  hasher.update(scramble);
  hasher.update(stage2);
  let digest = hasher.finalize();
  let mut stage1 = [0_u8; NATIVE_SCRAMBLE_LEN];
  for ((dst, left), right) in stage1.iter_mut().zip(response.iter()).zip(digest.iter()) {
    *dst = left ^ right;
  }
  ct_eq(&sha1::digest(&stage1), stage2)
}

/// Verifies a `caching_sha2_password` response against the stored double hash.
#[must_use]
pub fn verify_caching_sha2_password(stage2: &[u8], scramble: &[u8], response: &[u8]) -> bool {
  if stage2.len() != sha256::DIGEST_LEN || response.len() != CACHING_SHA2_TOKEN_LEN {
    return false;
  }
  let mut hasher = sha256::Sha256::new();
  hasher.update(stage2);
  hasher.update(scramble);
  let digest = hasher.finalize();
  let mut stage1 = [0_u8; CACHING_SHA2_TOKEN_LEN];
  for ((dst, left), right) in stage1.iter_mut().zip(response.iter()).zip(digest.iter()) {
    *dst = left ^ right;
  }
  ct_eq(&sha256::digest(&stage1), stage2)
}

/// Verifies a MariaDB `client_ed25519` signature over `scramble`.
#[must_use]
pub fn verify_client_ed25519(public: &[u8; 32], scramble: &[u8], response: &[u8]) -> bool {
  if response.len() != ED25519_SIGNATURE_LEN {
    return false;
  }
  let mut signature = [0_u8; ED25519_SIGNATURE_LEN];
  signature.copy_from_slice(response);
  point::verify(public, scramble, &signature)
}

/// One-shot SHA-1 digest.
#[must_use]
pub fn sha1_digest(data: &[u8]) -> [u8; 20] {
  sha1::digest(data)
}

/// One-shot SHA-256 digest.
#[must_use]
pub fn sha256_digest(data: &[u8]) -> [u8; 32] {
  sha256::digest(data)
}

/// One-shot SHA-512 digest.
#[must_use]
pub fn sha512_digest(data: &[u8]) -> [u8; 64] {
  sha512::digest(data)
}

fn ct_eq(left: &[u8], right: &[u8]) -> bool {
  left.len() == right.len()
    && left
      .iter()
      .zip(right.iter())
      .fold(0_u8, |acc, (a, b)| acc | (a ^ b))
      == 0
}
