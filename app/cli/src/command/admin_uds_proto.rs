//! Pure binary protocol wire types and HMAC-SHA256 delegates for the local `0600` admin UDS endpoint.
//!
//! Protocol structs, signing, framing, key hygiene, and shared constants are converged in
//! `anydb_admin_proto` so `anydb_cli` and `anydb_srv` never diverge.

use anydb_admin_proto as admin_uds;
pub use anydb_admin_proto::{
  ADMIN_CHALLENGE_NONCE_LEN, AdminUdsChallenge, AdminUdsRequest, AdminUdsResponse,
  DEFAULT_ADMIN_SOCKET, MAX_UDS_FRAME_BYTE, UDS_FRAME_LEN_PREFIX_BYTE, clean_node_private_key,
  decode_uds_frame_len, decode_uds_payload, encode_uds_frame, recover_signing_message,
};

use crate::error::{Error, Result};

/// Computes the raw HMAC-SHA256 `recover-root` signature using `node_key`.
pub fn sign_recover_request(
  node_key: &[u8],
  nonce: &[u8; ADMIN_CHALLENGE_NONCE_LEN],
  ts_ms: u64,
  admin_user: &str,
  new_password: &str,
) -> Result<[u8; 32]> {
  admin_uds::sign_recover_request(node_key, nonce, ts_ms, admin_user, new_password)
    .map_err(|err| Error::Invalid(err.to_string()))
}

/// Constant-time verification of a raw `recover-root` node-key signature.
pub fn verify_recover_signature(
  node_key: &[u8],
  nonce: &[u8; ADMIN_CHALLENGE_NONCE_LEN],
  ts_ms: u64,
  admin_user: &str,
  new_password: &str,
  signature: &[u8; 32],
) -> Result<bool> {
  admin_uds::verify_recover_signature(node_key, nonce, ts_ms, admin_user, new_password, signature)
    .map_err(|err| Error::Invalid(err.to_string()))
}
