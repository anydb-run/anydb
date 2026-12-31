//! pgcrypto failure codes, reported with the upstream `px_strerror` text
//! under SQLSTATE `39000` like `px_THROW_ERROR`.

use anydb_plugin_core::{SQLSTATE_EXTERNAL_ROUTINE_INVOCATION_EXCEPTION, plugin_err};
use anydb_spi_plugin::PluginErr;

/// pgcrypto failure codes.
#[derive(Debug, Clone, Copy)]
pub(crate) enum CryptoErr {
  /// `PXE_NO_CIPHER`
  NoCipher,
  /// `PXE_BAD_OPTION`
  UnknownOption,
  /// `PXE_BAD_FORMAT`
  BadFormat,
  /// `PXE_CIPHER_INIT`
  CipherInit,
  /// `PXE_ARGUMENT_ERROR`
  Argument,
  /// `PXE_DECRYPT_FAILED`
  DecryptFailed,
  /// `PXE_ENCRYPT_FAILED`
  EncryptFailed,
  /// `PXE_PGP_CORRUPT_DATA`
  CorruptData,
  /// `PXE_PGP_CORRUPT_ARMOR`
  CorruptArmor,
  /// `PXE_PGP_UNSUPPORTED_COMPR`
  UnsupportedCompression,
  /// `PXE_PGP_COMPRESSION_ERROR`
  CompressionError,
  /// `PXE_PGP_UNSUPPORTED_CIPHER`
  UnsupportedCipher,
  /// `PXE_PGP_UNSUPPORTED_HASH`
  UnsupportedDigest,
  /// `PXE_PGP_NOT_TEXT`
  NotText,
  /// `PXE_PGP_BAD_S2K_MODE`
  BadS2kMode,
  /// `PXE_PGP_MULTIPLE_KEYS`
  MultipleKeys,
  /// `PXE_PGP_NOT_V4_KEYPKT`
  NotV4KeyPkt,
  /// `PXE_PGP_NO_USABLE_KEY`
  NoUsableKey,
}

impl CryptoErr {
  pub(crate) const fn message(&self) -> &'static str {
    match self {
      Self::NoCipher => "No such cipher algorithm",
      Self::UnknownOption => "Unknown option",
      Self::BadFormat => "Badly formatted type",
      Self::CipherInit => "Cipher cannot be initialized",
      Self::Argument => "Illegal argument to function",
      Self::DecryptFailed => "Decryption failed",
      Self::EncryptFailed => "Encryption failed",
      Self::CorruptData => "Wrong key or corrupt data",
      Self::CorruptArmor => "Corrupt ascii-armor",
      Self::UnsupportedCompression => "Unsupported compression algorithm",
      Self::CompressionError => "Compression error",
      Self::UnsupportedCipher => "Unsupported cipher algorithm",
      Self::UnsupportedDigest => "Unsupported digest algorithm",
      Self::NotText => "Not text data",
      Self::BadS2kMode => "Bad S2K mode",
      Self::MultipleKeys => "Several keys given - pgcrypto does not handle keyring",
      Self::NotV4KeyPkt => "Only V4 key packets are supported",
      Self::NoUsableKey => "No encryption key found",
    }
  }
}

impl From<CryptoErr> for PluginErr {
  fn from(err: CryptoErr) -> Self {
    plugin_err(
      SQLSTATE_EXTERNAL_ROUTINE_INVOCATION_EXCEPTION,
      err.message(),
    )
  }
}

/// Failure of the raw `encrypt`/`decrypt` family, prefixed like
/// `pg_encrypt`/`pg_decrypt` do.
pub(crate) fn cipher_err(call: &str, err: CryptoErr) -> PluginErr {
  plugin_err(
    SQLSTATE_EXTERNAL_ROUTINE_INVOCATION_EXCEPTION,
    format!("{call} error: {}", err.message()),
  )
}
