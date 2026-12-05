//! Tagged multi-protocol authentication credentials shared across engines.

use core::fmt;

/// Protocol verifier encoding kind stored in `<prefix>_sys`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
#[repr(u8)]
pub enum CredentialKind {
  /// Password authentication disabled.
  #[default]
  None = 0,
  /// PostgreSQL `SCRAM-SHA-256` stored key / server key payload.
  ScramSha256 = 1,
  /// MariaDB / MySQL legacy `mysql_native_password` double-SHA1 verifier.
  MysqlNative = 2,
  /// MariaDB / MySQL `caching_sha2_password` salted digest.
  CachingSha2 = 3,
  /// MariaDB `client_ed25519` public key bytes.
  Ed25519 = 4,
  /// Oracle `AUTH_SESSKEY` / O5LOGON / PBKDF2-SHA512 verifier payload.
  OracleVerifier = 5,
  /// Valkey `AUTH` / ACL SHA-256 password hash.
  ValkeySha256 = 6,
}

impl CredentialKind {
  /// Raw discriminant used by storage serialization.
  #[inline]
  pub const fn as_u8(self) -> u8 {
    self as u8
  }

  /// Decodes a raw discriminant.
  #[inline]
  pub const fn from_u8(raw: u8) -> Option<Self> {
    match raw {
      0 => Some(Self::None),
      1 => Some(Self::ScramSha256),
      2 => Some(Self::MysqlNative),
      3 => Some(Self::CachingSha2),
      4 => Some(Self::Ed25519),
      5 => Some(Self::OracleVerifier),
      6 => Some(Self::ValkeySha256),
      _ => None,
    }
  }
}

/// Credential verifier attached to one tenant-scoped role or ACL user.
///
/// The raw secret bytes are never printed by [`fmt::Debug`].
#[derive(Clone, PartialEq, Eq, Default)]
pub enum AuthCredential {
  /// Password login disabled (external TLS / peer / trust only).
  #[default]
  None,
  /// PostgreSQL `SCRAM-SHA-256` verifier bytes.
  ScramSha256(Vec<u8>),
  /// MySQL / MariaDB `mysql_native_password` 20-byte hash.
  MysqlNative([u8; 20]),
  /// MySQL / MariaDB `caching_sha2_password` verifier bytes.
  CachingSha2(Vec<u8>),
  /// MariaDB Ed25519 32-byte public key.
  Ed25519([u8; 32]),
  /// Oracle TNS verifier payload.
  OracleVerifier(Vec<u8>),
  /// Valkey ACL 32-byte SHA-256 digest.
  ValkeySha256([u8; 32]),
}

impl AuthCredential {
  /// Discriminant tag for storage serialization and diagnostics.
  #[inline]
  #[must_use]
  pub const fn kind(&self) -> CredentialKind {
    match self {
      Self::None => CredentialKind::None,
      Self::ScramSha256(_) => CredentialKind::ScramSha256,
      Self::MysqlNative(_) => CredentialKind::MysqlNative,
      Self::CachingSha2(_) => CredentialKind::CachingSha2,
      Self::Ed25519(_) => CredentialKind::Ed25519,
      Self::OracleVerifier(_) => CredentialKind::OracleVerifier,
      Self::ValkeySha256(_) => CredentialKind::ValkeySha256,
    }
  }

  /// Whether password authentication is configured.
  #[inline]
  #[must_use]
  pub const fn is_enabled(&self) -> bool {
    !matches!(self, Self::None)
  }

  /// Borrows the raw byte slice for `SCRAM-SHA-256`, if present.
  #[inline]
  #[must_use]
  pub fn scram_bytes(&self) -> Option<&[u8]> {
    match self {
      Self::ScramSha256(bytes) => Some(bytes.as_slice()),
      _ => None,
    }
  }

  /// Borrows the raw credential material regardless of the verifier kind.
  #[inline]
  #[must_use]
  pub fn as_bytes(&self) -> &[u8] {
    match self {
      Self::None => &[],
      Self::ScramSha256(v) | Self::CachingSha2(v) | Self::OracleVerifier(v) => v,
      Self::MysqlNative(arr) => arr,
      Self::Ed25519(arr) => arr,
      Self::ValkeySha256(arr) => arr,
    }
  }

  /// Byte length of the wrapped credential material.
  #[inline]
  #[must_use]
  pub fn byte_len(&self) -> usize {
    self.as_bytes().len()
  }
}

impl fmt::Debug for AuthCredential {
  #[inline]
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("AuthCredential")
      .field("kind", &self.kind())
      .field("len", &self.byte_len())
      .finish()
  }
}
