//! Shared constants, `icode` wire types, key hygiene, and HMAC-SHA256 helpers for the local `0600` admin UDS protocol.

use core::str;
use std::time::{SystemTime, UNIX_EPOCH};

use anydb_base::{
  Error, Result,
  crypto::{SHA256_LEN, ct_eq, hmac_sha256_parts, random_fill, sha256},
};
use itoa::Buffer as ItoaBuf;

/// Default Unix domain socket path for `anydbd`'s local `0600` bootstrap/recovery admin endpoint.
pub const DEFAULT_ADMIN_SOCKET: &str = "/var/run/anydb/admin.sock";

/// Maximum request/response payload size accepted over the local admin UDS endpoint.
pub const MAX_UDS_FRAME_BYTE: usize = 64 * 1024;

/// Challenge nonce byte length.
pub const ADMIN_CHALLENGE_NONCE_LEN: usize = 16;

/// Length-prefix header size (`u32` little-endian) for binary UDS frames.
pub const UDS_FRAME_LEN_PREFIX_BYTE: usize = 4;

/// Greeting challenge emitted by `anydbd` immediately after accepting a local UDS connection.
#[derive(Debug, Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
#[icode(default)]
pub struct AdminUdsChallenge {
  /// Random 16-byte challenge nonce.
  pub nonce: [u8; ADMIN_CHALLENGE_NONCE_LEN],
  /// Node timestamp (epoch ms) bound to the challenge.
  pub ts_ms: u64,
}

/// Request sent over the local `0600` admin UDS socket.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
#[icode(extensible)]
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
    nonce: [u8; ADMIN_CHALLENGE_NONCE_LEN],
    /// Challenge timestamp echoed from [`AdminUdsChallenge`].
    ts_ms: u64,
    /// Root administrator principal name (must resolve to root principal id `1`).
    admin_user: String,
    /// Replacement password.
    new_password: String,
    /// Raw HMAC-SHA256 signature computed with the node private key.
    signature: [u8; SHA256_LEN],
  },
  /// Read-only snapshot of per-node hybrid cache metrics (`SY1_33`).
  CacheStats,
  /// Dynamic per-core `S3Fifo` memory limit resize request (`SY1_33`).
  CacheResize {
    /// Target per-core memory limit in bytes.
    mem_max_byte: u64,
  },
  /// Read-only snapshot of live witness consensus membership (`IF51`).
  WitnessStatus,
  /// Adds a catch-up witness candidate with its reachable peer address (`IF51`).
  WitnessAddCandidate {
    /// Cluster node identifier of the candidate witness.
    node_id: u32,
    /// Socket address string (`ip:port`) of the candidate witness.
    addr: String,
  },
  /// Starts a catch-up-gated witness reconfiguration (`IF51`).
  WitnessBeginReconfig {
    /// Target voting member node identifiers.
    voters: Vec<u32>,
    /// Candidate node identifier and socket address string pairs.
    candidates: Vec<(u32, String)>,
  },
  /// Adds a catch-up witness candidate with ordered reachable peer addresses (`G11`).
  WitnessAddCandidateEndpoints {
    /// Cluster node identifier of the candidate witness.
    node_id: u32,
    /// Ordered socket address strings (`ip:port`) of the candidate witness.
    addr_li: Vec<String>,
  },
  /// Starts a catch-up-gated witness reconfiguration with ordered candidate endpoint lists (`G11`).
  WitnessBeginReconfigEndpoints {
    /// Target voting member node identifiers.
    voter_li: Vec<u32>,
    /// Candidate node identifier and ordered socket address string list pairs.
    candidate_li: Vec<(u32, Vec<String>)>,
  },
}

/// Response returned by `anydbd` over the local `0600` admin UDS socket.
#[derive(Debug, Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
#[icode(default)]
pub struct AdminUdsResponse {
  /// Whether the requested admin operation succeeded.
  pub ok: bool,
  /// Human-readable status or error message.
  pub message: String,
  /// One-time root tenant `adb1` API token returned by init and recover-root.
  #[icode(default)]
  pub api_token: Option<String>,
}

/// Encodes an admin UDS wire message into a `u32_le` length-prefixed `icode` frame.
pub fn encode_uds_frame<T: icode::Encode>(msg: &T) -> Result<Vec<u8>> {
  let payload = icode::encode(msg);
  if payload.is_empty() || payload.len() > MAX_UDS_FRAME_BYTE {
    return Err(Error::LimitExceeded(
      "admin uds frame exceeded maximum length",
    ));
  }
  let len = u32::try_from(payload.len())
    .map_err(|_| Error::LimitExceeded("admin uds frame exceeded u32 length"))?;
  let mut out = Vec::with_capacity(UDS_FRAME_LEN_PREFIX_BYTE + payload.len());
  out.extend_from_slice(&len.to_le_bytes());
  out.extend_from_slice(&payload);
  Ok(out)
}

/// Validates and decodes the `u32_le` payload length header of a binary UDS frame.
pub fn decode_uds_frame_len(hdr: [u8; UDS_FRAME_LEN_PREFIX_BYTE]) -> Result<usize> {
  let len = usize::try_from(u32::from_le_bytes(hdr))
    .map_err(|_| Error::Protocol("admin uds frame length exceeds platform usize"))?;
  if len == 0 || len > MAX_UDS_FRAME_BYTE {
    return Err(Error::LimitExceeded(
      "admin uds frame exceeded maximum length",
    ));
  }
  Ok(len)
}

/// Decodes a bounded `icode` binary UDS payload with allocation limit `MAX_UDS_FRAME_BYTE`.
pub fn decode_uds_payload<'a, T: icode::Decode<'a>>(payload: &'a [u8]) -> Result<T> {
  if payload.is_empty() || payload.len() > MAX_UDS_FRAME_BYTE {
    return Err(Error::LimitExceeded(
      "admin uds frame exceeded maximum length",
    ));
  }
  icode::decode_with_budget(payload, MAX_UDS_FRAME_BYTE, MAX_UDS_FRAME_BYTE)
    .map_err(|_| Error::Codec("invalid admin uds icode payload"))
}

/// Returns the current wall-clock timestamp in Unix epoch milliseconds.
pub fn current_epoch_ms() -> Result<u64> {
  let dur = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_err(|_| Error::Internal("system clock before unix epoch"))?;
  u64::try_from(dur.as_millis()).map_err(|_| Error::Internal("system clock epoch ms overflow"))
}

/// Generates a fresh random 16-byte challenge nonce for the admin UDS handshake.
pub fn random_challenge_nonce() -> Result<[u8; ADMIN_CHALLENGE_NONCE_LEN]> {
  let mut bytes = [0u8; ADMIN_CHALLENGE_NONCE_LEN];
  random_fill(&mut bytes)?;
  Ok(bytes)
}

/// Canonical domain-separated payload signed for `recover-root`.
#[must_use]
pub fn recover_signing_message(
  nonce: &[u8; ADMIN_CHALLENGE_NONCE_LEN],
  ts_ms: u64,
  admin_user: &str,
  new_password: &str,
) -> Vec<u8> {
  let mut ts_buf = ItoaBuf::new();
  let ts_text = ts_buf.format(ts_ms);
  let total = "recover-root:".len()
    + nonce.len()
    + 1
    + ts_text.len()
    + 1
    + admin_user.len()
    + 1
    + new_password.len();
  let mut out = Vec::with_capacity(total);
  out.extend_from_slice(b"recover-root:");
  out.extend_from_slice(nonce);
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
  nonce: &[u8; ADMIN_CHALLENGE_NONCE_LEN],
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
  let message = recover_signing_message(nonce, ts_ms, admin_user, new_password);
  Ok(hmac_sha256_parts(&digest_key, &[message.as_slice()]))
}

/// Computes the raw HMAC-SHA256 `recover-root` signature using `node_key`.
pub fn sign_recover_request(
  node_key: &[u8],
  nonce: &[u8; ADMIN_CHALLENGE_NONCE_LEN],
  ts_ms: u64,
  admin_user: &str,
  new_password: &str,
) -> Result<[u8; SHA256_LEN]> {
  recover_hmac(node_key, nonce, ts_ms, admin_user, new_password)
}

/// Constant-time verification of a raw `recover-root` node-key signature.
pub fn verify_recover_signature(
  node_key: &[u8],
  nonce: &[u8; ADMIN_CHALLENGE_NONCE_LEN],
  ts_ms: u64,
  admin_user: &str,
  new_password: &str,
  signature: &[u8; SHA256_LEN],
) -> Result<bool> {
  let expected = recover_hmac(node_key, nonce, ts_ms, admin_user, new_password)?;
  Ok(ct_eq(&expected, signature))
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
