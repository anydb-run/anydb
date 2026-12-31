//! PEM pair framing, cryptographic key matching and strict validity checks.

use core::result::Result as CoreResult;

use rustls::sign::CertifiedKey;
use rustls_graviola_quic::default_provider;
use x509_lite::{
  extract_pem_validity_ms,
  pem::{PemDecodeOptions, decode_pem_blocks},
};

use crate::{
  CertError,
  builder::{parse_pem_certs, parse_pem_key},
  dynamic::CertGuardError,
};

/// Validates structural PEM block framing and ASN.1 DER sequence headers for a cert and key pair.
///
/// # Errors
///
/// Returns a diagnostic string when a PEM boundary, label, base64 payload or
/// DER sequence header is malformed.
pub fn validate_pem_bundle_syntax(cert_pem: &str, key_pem: &str) -> CoreResult<(), String> {
  let cert_blocks = decode_pem_blocks(
    cert_pem,
    PemDecodeOptions {
      allowed_labels: &["CERTIFICATE"],
      reject_nested: true,
    },
  )
  .map_err(|err| err.to_string())?;
  if cert_blocks.is_empty() {
    return Err(String::from("missing CERTIFICATE PEM block"));
  }
  for der in &cert_blocks {
    if der.first().copied() != Some(0x30) {
      return Err(String::from("certificate DER must start with SEQUENCE"));
    }
  }
  let key_blocks = decode_pem_blocks(
    key_pem,
    PemDecodeOptions {
      allowed_labels: &["PRIVATE KEY", "RSA PRIVATE KEY", "EC PRIVATE KEY"],
      reject_nested: true,
    },
  )
  .map_err(|err| err.to_string())?;
  if key_blocks.len() != 1 {
    return Err(String::from("expected exactly one private key PEM block"));
  }
  if key_blocks[0].first().copied() != Some(0x30) {
    return Err(String::from("private key DER must start with SEQUENCE"));
  }
  Ok(())
}

/// Verifies that `cert_pem` decodes into a chain and `key_pem` matches its leaf.
///
/// # Errors
///
/// Returns [`CertError`] when PEM decoding fails, the chain is empty, the key
/// is missing or invalid, or rustls rejects the key/leaf pairing.
pub fn validate_cert_key_pair(cert_pem: &str, key_pem: &str) -> CoreResult<(), CertError> {
  let chain = parse_pem_certs(cert_pem.as_bytes())?;
  let key = parse_pem_key(key_pem.as_bytes())?;
  let _ = CertifiedKey::from_der(chain, key, &default_provider())?;
  Ok(())
}

/// Parses and strictly validates the leaf validity window against `now_ms`.
///
/// The accepted window is `not_before_ms <= now_ms < not_after_ms`.
///
/// # Errors
///
/// Returns [`CertGuardError::InvalidValidityWindow`] when the certificate
/// carries no parseable window or `not_before_ms >= not_after_ms`,
/// [`CertGuardError::NotYetValid`] before `not_before_ms`, and
/// [`CertGuardError::Expired`] at or after `not_after_ms`.
pub fn validate_cert_validity(
  cert_pem: &str,
  now_ms: u64,
) -> CoreResult<(u64, u64), CertGuardError> {
  let (not_before_ms, not_after_ms) =
    extract_pem_validity_ms(cert_pem).ok_or(CertGuardError::InvalidValidityWindow)?;
  if not_after_ms == 0 || not_before_ms >= not_after_ms {
    return Err(CertGuardError::InvalidValidityWindow);
  }
  if now_ms < not_before_ms {
    return Err(CertGuardError::NotYetValid);
  }
  if now_ms >= not_after_ms {
    return Err(CertGuardError::Expired);
  }
  Ok((not_before_ms, not_after_ms))
}
