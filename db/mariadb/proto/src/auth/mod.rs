//! Authentication helpers for the MariaDB native plugins.
//!
//! The crate relies on the audited `sha1`, `sha2` and `ed25519-dalek` crates for
//! the primitives and only keeps the protocol-level scramble generation and
//! challenge-response comparison here. A session can therefore verify a stored
//! [`anydb_base::AuthCredential`] without a private cryptographic code base.

use anydb_base::AuthCredential;
use ed25519_dalek::{Signature, VerifyingKey};
use sha1::{Digest, Sha1};
use sha2::{Sha256, Sha512};

use crate::error::{Error, Result};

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

/// Digest width of SHA-1 in bytes.
const SHA1_LEN: usize = 20;
/// Digest width of SHA-256 in bytes.
const SHA256_LEN: usize = 32;
/// Digest width of SHA-512 in bytes.
const SHA512_LEN: usize = 64;

/// Authentication plugin a MariaDB client may negotiate.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AuthPlugin {
  /// Legacy double SHA-1 challenge response.
  MysqlNativePassword,
  /// Salted SHA-256 challenge response.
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
///
/// The response is `SHA1(password) XOR SHA1(scramble || SHA1(SHA1(password)))`.
#[must_use]
pub fn mysql_native_password(password: &[u8], scramble: &[u8]) -> [u8; NATIVE_SCRAMBLE_LEN] {
  let stage1 = sha1_digest(password);
  let stage2 = sha1_digest(&stage1);
  let mut hasher = Sha1::new();
  hasher.update(scramble);
  hasher.update(stage2);
  let digest: [u8; SHA1_LEN] = hasher.finalize().into();
  xor_fold::<NATIVE_SCRAMBLE_LEN>(&stage1, &digest)
}

/// Computes the `caching_sha2_password` fast challenge response.
///
/// The response is `SHA256(password) XOR SHA256(SHA256(SHA256(password)) ||
/// scramble)`.
#[must_use]
pub fn caching_sha2_password(password: &[u8], scramble: &[u8]) -> [u8; CACHING_SHA2_TOKEN_LEN] {
  let stage1 = sha256_digest(password);
  let stage2 = sha256_digest(&stage1);
  let mut hasher = Sha256::new();
  hasher.update(stage2);
  hasher.update(scramble);
  let digest: [u8; SHA256_LEN] = hasher.finalize().into();
  xor_fold::<CACHING_SHA2_TOKEN_LEN>(&stage1, &digest)
}

/// Verifies a `mysql_native_password` response against the stored double hash.
#[must_use]
pub fn verify_native_password(stage2: &[u8; SHA1_LEN], scramble: &[u8], response: &[u8]) -> bool {
  if response.len() != NATIVE_SCRAMBLE_LEN {
    return false;
  }
  let mut hasher = Sha1::new();
  hasher.update(scramble);
  hasher.update(stage2);
  let digest: [u8; SHA1_LEN] = hasher.finalize().into();
  let mut stage1 = [0_u8; SHA1_LEN];
  for ((dst, left), right) in stage1.iter_mut().zip(response.iter()).zip(digest.iter()) {
    *dst = left ^ right;
  }
  ct_eq(&sha1_digest(&stage1), stage2)
}

/// Verifies a `caching_sha2_password` response against the stored double hash.
#[must_use]
pub fn verify_caching_sha2_password(stage2: &[u8], scramble: &[u8], response: &[u8]) -> bool {
  if stage2.len() != SHA256_LEN || response.len() != CACHING_SHA2_TOKEN_LEN {
    return false;
  }
  let mut hasher = Sha256::new();
  hasher.update(stage2);
  hasher.update(scramble);
  let digest: [u8; SHA256_LEN] = hasher.finalize().into();
  let mut stage1 = [0_u8; CACHING_SHA2_TOKEN_LEN];
  for ((dst, left), right) in stage1.iter_mut().zip(response.iter()).zip(digest.iter()) {
    *dst = left ^ right;
  }
  ct_eq(&sha256_digest(&stage1), stage2)
}

/// Verifies a MariaDB `client_ed25519` signature over `scramble`.
#[must_use]
pub fn verify_client_ed25519(public: &[u8; 32], scramble: &[u8], response: &[u8]) -> bool {
  if response.len() != ED25519_SIGNATURE_LEN {
    return false;
  }
  let Ok(key) = VerifyingKey::from_bytes(public) else {
    return false;
  };
  let mut raw = [0_u8; ED25519_SIGNATURE_LEN];
  raw.copy_from_slice(response);
  key
    .verify_strict(scramble, &Signature::from_bytes(&raw))
    .is_ok()
}

/// One-shot SHA-1 digest.
#[must_use]
pub fn sha1_digest(data: &[u8]) -> [u8; SHA1_LEN] {
  Sha1::digest(data).into()
}

/// One-shot SHA-256 digest.
#[must_use]
pub fn sha256_digest(data: &[u8]) -> [u8; SHA256_LEN] {
  Sha256::digest(data).into()
}

/// One-shot SHA-512 digest.
#[must_use]
pub fn sha512_digest(data: &[u8]) -> [u8; SHA512_LEN] {
  Sha512::digest(data).into()
}

/// Folds two equally sized digests with XOR into a fixed-width token.
fn xor_fold<const N: usize>(left: &[u8], right: &[u8]) -> [u8; N] {
  let mut token = [0_u8; N];
  for ((dst, left), right) in token.iter_mut().zip(left.iter()).zip(right.iter()) {
    *dst = left ^ right;
  }
  token
}

/// Constant-time equality of two byte strings.
fn ct_eq(left: &[u8], right: &[u8]) -> bool {
  left.len() == right.len()
    && left
      .iter()
      .zip(right.iter())
      .fold(0_u8, |acc, (a, b)| acc | (a ^ b))
      == 0
}
