//! Shared constants, key hygiene, and HMAC-SHA256 helpers for the local `0600` admin UDS protocol.

use core::str;
use std::time::{SystemTime, UNIX_EPOCH};

use itoa::Buffer as ItoaBuf;
use pg_bytea::{decode_hex, encode_hex};

use crate::{
  Error, Result,
  crypto::{SHA256_LEN, ct_eq, hmac_sha256_parts, random_fill, sha256},
};

/// Default Unix domain socket path for `anydbd`'s local `0600` bootstrap/recovery admin endpoint.
pub const DEFAULT_ADMIN_SOCKET: &str = "/var/run/anydb/admin.sock";

/// Maximum request/response frame size accepted over the local admin UDS endpoint.
pub const MAX_UDS_FRAME_BYTE: usize = 64 * 1024;

/// Challenge nonce byte length before hex encoding.
pub const ADMIN_CHALLENGE_NONCE_LEN: usize = 16;

/// Returns the current wall-clock timestamp in Unix epoch milliseconds.
pub fn current_epoch_ms() -> Result<u64> {
  let dur = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_err(|_| Error::Internal("system clock before unix epoch"))?;
  u64::try_from(dur.as_millis()).map_err(|_| Error::Internal("system clock epoch ms overflow"))
}

/// Generates a fresh hex-encoded random challenge nonce for the admin UDS handshake.
pub fn random_challenge_nonce() -> Result<String> {
  let mut bytes = [0u8; ADMIN_CHALLENGE_NONCE_LEN];
  random_fill(&mut bytes)?;
  Ok(encode_hex(&bytes))
}

/// Canonical domain-separated payload signed for `recover-root`.
#[must_use]
pub fn recover_signing_message(
  nonce_hex: &str,
  ts_ms: u64,
  admin_user: &str,
  new_password: &str,
) -> Vec<u8> {
  let mut ts_buf = ItoaBuf::new();
  let ts_text = ts_buf.format(ts_ms);
  let total = "recover-root:".len()
    + nonce_hex.len()
    + 1
    + ts_text.len()
    + 1
    + admin_user.len()
    + 1
    + new_password.len();
  let mut out = Vec::with_capacity(total);
  out.extend_from_slice(b"recover-root:");
  out.extend_from_slice(nonce_hex.as_bytes());
  out.push(b':');
  out.extend_from_slice(ts_text.as_bytes());
  out.push(b':');
  out.extend_from_slice(admin_user.as_bytes());
  out.push(b':');
  out.extend_from_slice(new_password.as_bytes());
  out
}

fn recover_hmac(
  node_key: &[u8],
  nonce_hex: &str,
  ts_ms: u64,
  admin_user: &str,
  new_password: &str,
) -> Result<[u8; SHA256_LEN]> {
  if node_key.is_empty() {
    return Err(Error::InvalidParameter(
      "node private key must not be empty",
    ));
  }
  let digest_key = sha256(node_key);
  let mut ts_buf = ItoaBuf::new();
  let ts_text = ts_buf.format(ts_ms);
  Ok(hmac_sha256_parts(
    &digest_key,
    &[
      b"recover-root:",
      nonce_hex.as_bytes(),
      b":",
      ts_text.as_bytes(),
      b":",
      admin_user.as_bytes(),
      b":",
      new_password.as_bytes(),
    ],
  ))
}

/// Computes the hex-encoded HMAC-SHA256 `recover-root` signature using `node_key`.
pub fn sign_recover_request(
  node_key: &[u8],
  nonce_hex: &str,
  ts_ms: u64,
  admin_user: &str,
  new_password: &str,
) -> Result<String> {
  let tag = recover_hmac(node_key, nonce_hex, ts_ms, admin_user, new_password)?;
  Ok(encode_hex(&tag))
}

/// Constant-time verification of a `recover-root` node-key signature.
pub fn verify_recover_signature(
  node_key: &[u8],
  nonce_hex: &str,
  ts_ms: u64,
  admin_user: &str,
  new_password: &str,
  signature_hex: &str,
) -> Result<bool> {
  let expected = recover_hmac(node_key, nonce_hex, ts_ms, admin_user, new_password)?;
  let trimmed = signature_hex.trim();
  if trimmed.is_empty() {
    return Ok(false);
  }
  let Ok(sig_bytes) = decode_hex(trimmed.as_bytes()) else {
    return Ok(false);
  };
  if sig_bytes.len() != expected.len() {
    return Ok(false);
  }
  Ok(ct_eq(&expected, &sig_bytes))
}

/// Normalizes a raw node private key file buffer (trims UTF-8 whitespace, preserves raw binary).
#[must_use]
pub fn clean_node_private_key(raw: Vec<u8>) -> Option<Vec<u8>> {
  let cleaned = match str::from_utf8(&raw) {
    Ok(text) => text.trim().as_bytes().to_vec(),
    Err(_) => raw,
  };
  if cleaned.is_empty() {
    None
  } else {
    Some(cleaned)
  }
}
