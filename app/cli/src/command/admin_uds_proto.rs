//! Pure protocol wire types and HMAC-SHA256 delegates for the local `0600` admin UDS endpoint.
//!
//! Cryptographic signing, key hygiene, and shared constants are converged in
//! `anydb_base::admin_uds` so `anydb_cli` and `anydb_srv` never diverge.

use anydb_base::admin_uds;
pub use anydb_base::admin_uds::{
  DEFAULT_ADMIN_SOCKET, MAX_UDS_FRAME_BYTE, clean_node_private_key, recover_signing_message,
};
use serde::{Deserialize, Serialize};

use crate::error::{Error, Result};

/// Greeting challenge emitted by `anydbd` immediately after accepting a UDS connection.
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
    /// Root administrator principal name (must match root principal id `1`).
    admin_user: String,
    /// Replacement password.
    new_password: String,
    /// Hex-encoded HMAC-SHA256 signature computed with the node private key.
    signature_hex: String,
  },
}

/// Response returned by `anydbd` over the local `0600` UDS socket.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdminUdsResponse {
  /// Whether the requested admin operation succeeded.
  pub ok: bool,
  /// Human-readable status or error message.
  pub message: String,
}

/// Computes the hex-encoded HMAC-SHA256 `recover-root` signature using `node_key`.
pub fn sign_recover_request(
  node_key: &[u8],
  nonce_hex: &str,
  ts_ms: u64,
  admin_user: &str,
  new_password: &str,
) -> Result<String> {
  admin_uds::sign_recover_request(node_key, nonce_hex, ts_ms, admin_user, new_password)
    .map_err(|err| Error::Invalid(err.to_string()))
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
  admin_uds::verify_recover_signature(
    node_key,
    nonce_hex,
    ts_ms,
    admin_user,
    new_password,
    signature_hex,
  )
  .map_err(|err| Error::Invalid(err.to_string()))
}
