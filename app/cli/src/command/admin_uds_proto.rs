//! Local `0600` admin UDS wire protocol and HMAC-SHA256 recovery authentication.
//!
//! Boundary note: everything in this module (`DEFAULT_ADMIN_SOCKET`,
//! `MAX_UDS_FRAME_BYTE`, `AdminUdsChallenge`, `AdminUdsRequest`, `AdminUdsResponse`,
//! `recover_signing_message`, `sign_recover_request`, `verify_recover_signature`,
//! and `clean_node_private_key`) is pure protocol and cryptography with zero
//! CLI/clap/socket-transport coupling. It is structured for direct extraction
//! into a shared crate (e.g. `anydb_admin_proto`) to unify with
//! `app/srv/src/server/admin_uds/mod.rs`.

use core::str;

use hmac::{Hmac, KeyInit, Mac};
use itoa::Buffer as ItoaBuf;
use pg_bytea::{decode_hex as bytea_decode_hex, encode_hex as bytea_encode_hex};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::error::{Error, Result};

type HmacSha256 = Hmac<Sha256>;

/// Default local Unix domain socket for bootstrap and root recovery operations.
pub const DEFAULT_ADMIN_SOCKET: &str = "/var/run/anydb/admin.sock";
/// Maximum line-delimited JSON frame size (bytes) accepted on the local admin UDS.
///
/// Mirrors `MAX_UDS_REQ_BYTE` in `app/srv/src/server/admin_uds/mod.rs`.
pub const MAX_UDS_FRAME_BYTE: usize = 64 * 1024;

/// Greeting challenge emitted by the local admin UDS listener on connect.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdminUdsChallenge {
  /// Hex-encoded random challenge nonce.
  pub nonce_hex: String,
  /// Node timestamp (epoch ms) bound to the challenge.
  pub ts_ms: u64,
}

/// Request sent by `anydb init` / `anydb recover-root` over the local `0600` UDS socket.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "kebab-case")]
pub enum AdminUdsRequest {
  /// Atomic 5-item cluster initialization request (`bootstrap_completed`).
  Init {
    /// Root administrator principal name.
    admin_user: String,
    /// Initial root password.
    password: String,
    /// Enabled engine mask bits (`u64::MAX` for all built-in engines).
    engine_mask: u64,
  },
  /// Signed local recovery request resetting the root credential.
  RecoverRoot {
    /// Challenge nonce echoed from [`AdminUdsChallenge`].
    nonce_hex: String,
    /// Challenge timestamp echoed from [`AdminUdsChallenge`].
    ts_ms: u64,
    /// Root administrator principal name (must resolve to root principal id `1`).
    admin_user: String,
    /// Replacement password.
    new_password: String,
    /// Hex-encoded HMAC-SHA256 signature computed with the node private key.
    signature_hex: String,
  },
}

/// Response returned by the local admin UDS listener.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdminUdsResponse {
  /// Whether the operation succeeded.
  pub ok: bool,
  /// Human-readable status or error message.
  pub message: String,
}

/// Canonical signing input for `recover-root` node-key authentication.
#[must_use]
pub fn recover_signing_message(
  nonce_hex: &str,
  ts_ms: u64,
  admin_user: &str,
  new_password: &str,
) -> String {
  format!("recover-root:{nonce_hex}:{ts_ms}:{admin_user}:{new_password}")
}

fn build_recover_mac(
  node_key: &[u8],
  nonce_hex: &str,
  ts_ms: u64,
  admin_user: &str,
  new_password: &str,
) -> Result<HmacSha256> {
  if node_key.is_empty() {
    return Err(Error::Invalid(String::from(
      "node private key must not be empty",
    )));
  }
  let digest_key = Sha256::digest(node_key);
  let mut mac = HmacSha256::new_from_slice(&digest_key)
    .map_err(|_| Error::Invalid(String::from("invalid node private key length")))?;
  let mut ts_buf = ItoaBuf::new();
  mac.update(b"recover-root:");
  mac.update(nonce_hex.as_bytes());
  mac.update(b":");
  mac.update(ts_buf.format(ts_ms).as_bytes());
  mac.update(b":");
  mac.update(admin_user.as_bytes());
  mac.update(b":");
  mac.update(new_password.as_bytes());
  Ok(mac)
}

/// Computes the hex-encoded HMAC-SHA256 signature using the raw node private key bytes.
pub fn sign_recover_request(
  node_key: &[u8],
  nonce_hex: &str,
  ts_ms: u64,
  admin_user: &str,
  new_password: &str,
) -> Result<String> {
  let mac = build_recover_mac(node_key, nonce_hex, ts_ms, admin_user, new_password)?;
  Ok(bytea_encode_hex(&mac.finalize().into_bytes()))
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
  let mac = build_recover_mac(node_key, nonce_hex, ts_ms, admin_user, new_password)?;
  let trimmed = signature_hex.trim();
  if trimmed.is_empty() {
    return Ok(false);
  }
  let Ok(sig_bytes) = bytea_decode_hex(trimmed.as_bytes()) else {
    return Ok(false);
  };
  Ok(mac.verify_slice(&sig_bytes).is_ok())
}

/// Normalizes loaded node private key bytes (trimming UTF-8 whitespace) and rejects empty keys.
#[must_use]
pub fn clean_node_private_key(raw: Vec<u8>) -> Option<Vec<u8>> {
  let cleaned = match str::from_utf8(&raw) {
    Ok(text) => {
      let trimmed = text.trim();
      if trimmed.len() == raw.len() {
        raw
      } else {
        trimmed.as_bytes().to_vec()
      }
    }
    Err(_) => raw,
  };
  (!cleaned.is_empty()).then_some(cleaned)
}
