//! Idempotent cluster initialization (`anydb init`) and local `0600` UDS root
//! credential recovery (`anydb recover-root`).

use core::str;
use std::{
  fs,
  io::{BufRead, BufReader, Write},
  path::Path,
};

#[cfg(unix)]
use std::os::unix::{
  fs::{FileTypeExt, MetadataExt},
  net::UnixStream,
};

use anydb_spi_type::EngineMask;
use clap_args::clap::ArgMatches;
use hmac::{Hmac, KeyInit, Mac};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::write_set;
use crate::{
  cfg::GlobalCfg,
  error::{Error, Result},
  format::ResultSet,
};

type HmacSha256 = Hmac<Sha256>;

/// Default local Unix domain socket for bootstrap and root recovery operations.
pub const DEFAULT_ADMIN_SOCKET: &str = "/var/run/anydb/admin.sock";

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

/// Computes the hex-encoded HMAC-SHA256 signature using the raw node private key bytes.
pub fn sign_recover_request(
  node_key: &[u8],
  nonce_hex: &str,
  ts_ms: u64,
  admin_user: &str,
  new_password: &str,
) -> Result<String> {
  if node_key.is_empty() {
    return Err(Error::Invalid(String::from("node private key must not be empty")));
  }
  let digest_key = Sha256::digest(node_key);
  let mut mac = HmacSha256::new_from_slice(&digest_key)
    .map_err(|_| Error::Invalid(String::from("invalid node private key length")))?;
  let msg = recover_signing_message(nonce_hex, ts_ms, admin_user, new_password);
  mac.update(msg.as_bytes());
  Ok(encode_hex(&mac.finalize().into_bytes()))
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
  if node_key.is_empty() {
    return Err(Error::Invalid(String::from("node private key must not be empty")));
  }
  let Some(sig_bytes) = decode_hex(signature_hex) else {
    return Ok(false);
  };
  let digest_key = Sha256::digest(node_key);
  let mut mac = HmacSha256::new_from_slice(&digest_key)
    .map_err(|_| Error::Invalid(String::from("invalid node private key length")))?;
  let msg = recover_signing_message(nonce_hex, ts_ms, admin_user, new_password);
  mac.update(msg.as_bytes());
  Ok(mac.verify_slice(&sig_bytes).is_ok())
}

fn encode_hex(bytes: &[u8]) -> String {
  const HEX: &[u8; 16] = b"0123456789abcdef";
  let mut out = String::with_capacity(bytes.len() * 2);
  for &b in bytes {
    out.push(HEX[(b >> 4) as usize] as char);
    out.push(HEX[(b & 0x0f) as usize] as char);
  }
  out
}

fn decode_hex(raw: &str) -> Option<Vec<u8>> {
  let bytes = raw.trim().as_bytes();
  if !bytes.len().is_multiple_of(2) || bytes.is_empty() {
    return None;
  }
  let mut out = Vec::with_capacity(bytes.len() / 2);
  for chunk in bytes.as_chunks::<2>().0 {
    let hi = (chunk[0] as char).to_digit(16)? as u8;
    let lo = (chunk[1] as char).to_digit(16)? as u8;
    out.push((hi << 4) | lo);
  }
  Some(out)
}

#[cfg(unix)]
fn check_admin_socket_mode(path: &Path) -> Result<()> {
  let meta = fs::symlink_metadata(path).map_err(|err| {
    Error::Invalid(format!(
      "admin socket `{}` is unavailable: {err}",
      path.display()
    ))
  })?;
  if !meta.file_type().is_socket() {
    return Err(Error::Invalid(format!(
      "admin endpoint `{}` is not a unix socket",
      path.display()
    )));
  }
  let mode = meta.mode() & 0o777;
  if mode != 0o600 {
    return Err(Error::Invalid(format!(
      "admin socket `{}` must have strict 0600 permissions, got {:04o}",
      path.display(),
      mode
    )));
  }
  Ok(())
}

#[cfg(not(unix))]
fn check_admin_socket_mode(_path: &Path) -> Result<()> {
  Err(Error::Invalid(String::from(
    "local unix domain socket admin protocol requires a unix host",
  )))
}

#[cfg(unix)]
fn load_node_private_key(path: &Path) -> Result<Vec<u8>> {
  let meta = fs::metadata(path).map_err(|err| {
    Error::Invalid(format!(
      "node private key `{}` is unreadable: {err}",
      path.display()
    ))
  })?;
  let mode = meta.mode() & 0o077;
  if mode != 0 {
    return Err(Error::Invalid(format!(
      "node private key `{}` must not be group/world accessible (got {:04o})",
      path.display(),
      meta.mode() & 0o777
    )));
  }
  let raw = fs::read(path)?;
  let trimmed = raw
    .iter()
    .copied()
    .take_while(|_| true)
    .collect::<Vec<u8>>();
  let cleaned = match str::from_utf8(&trimmed) {
    Ok(text) => text.trim().as_bytes().to_vec(),
    Err(_) => raw,
  };
  if cleaned.is_empty() {
    return Err(Error::Invalid(format!(
      "node private key `{}` is empty",
      path.display()
    )));
  }
  Ok(cleaned)
}

#[cfg(not(unix))]
fn load_node_private_key(path: &Path) -> Result<Vec<u8>> {
  let raw = fs::read(path)?;
  if raw.is_empty() {
    return Err(Error::Invalid(format!(
      "node private key `{}` is empty",
      path.display()
    )));
  }
  Ok(raw)
}

#[cfg(unix)]
fn exchange_uds(
  socket_path: &Path,
  build_req: impl FnOnce(AdminUdsChallenge) -> Result<AdminUdsRequest>,
) -> Result<AdminUdsResponse> {
  check_admin_socket_mode(socket_path)?;
  let stream = UnixStream::connect(socket_path)?;
  let reader_stream = stream.try_clone()?;
  let mut reader = BufReader::new(reader_stream);
  let mut writer = stream;

  let mut challenge_line = String::new();
  if reader.read_line(&mut challenge_line)? == 0 {
    return Err(Error::Closed);
  }
  let challenge: AdminUdsChallenge = sonic_rs::from_str(challenge_line.trim())?;
  let req = build_req(challenge)?;
  let mut payload = sonic_rs::to_string(&req)?;
  payload.push('\n');
  writer.write_all(payload.as_bytes())?;
  writer.flush()?;

  let mut resp_line = String::new();
  if reader.read_line(&mut resp_line)? == 0 {
    return Err(Error::Closed);
  }
  let resp: AdminUdsResponse = sonic_rs::from_str(resp_line.trim())?;
  Ok(resp)
}

#[cfg(not(unix))]
fn exchange_uds(
  socket_path: &Path,
  _build_req: impl FnOnce(AdminUdsChallenge) -> Result<AdminUdsRequest>,
) -> Result<AdminUdsResponse> {
  check_admin_socket_mode(socket_path)?;
  unreachable!()
}

/// Runs idempotent `anydb init` against a local uninitialized `0600` admin UDS socket.
pub fn run_init<W: Write>(matches: &ArgMatches, cfg: &GlobalCfg, out: &mut W) -> Result<()> {
  let socket_path = matches
    .get_one::<String>("socket")
    .map_or(DEFAULT_ADMIN_SOCKET, String::as_str);
  let admin_user = matches
    .get_one::<String>("admin-user")
    .map_or("root", String::as_str)
    .to_owned();
  let password = matches
    .get_one::<String>("admin-password")
    .cloned()
    .unwrap_or_else(|| cfg.password.clone());
  if admin_user.is_empty() || password.is_empty() {
    return Err(Error::Invalid(String::from(
      "both --admin-user and non-empty --admin-password (or PGPASSWORD) are required",
    )));
  }
  let engine_mask = EngineMask::ALL.raw();
  let resp = exchange_uds(Path::new(socket_path), |_challenge| Ok(AdminUdsRequest::Init {
    admin_user: admin_user.clone(),
    password,
    engine_mask,
  }))?;
  if !resp.ok {
    return Err(Error::Invalid(resp.message));
  }
  let set = ResultSet::from_text(
    &["operation", "status", "detail"],
    vec![vec![
      Some(String::from("init")),
      Some(String::from("ok")),
      Some(resp.message),
    ]],
  );
  write_set(out, cfg.format, &set)
}

/// Runs `anydb recover-root` using a local `0600` UDS socket and node private key signature.
pub fn run_recover_root<W: Write>(
  matches: &ArgMatches,
  cfg: &GlobalCfg,
  out: &mut W,
) -> Result<()> {
  let socket_path = matches
    .get_one::<String>("socket")
    .map_or(DEFAULT_ADMIN_SOCKET, String::as_str);
  let key_path = matches
    .get_one::<String>("node-key")
    .map(String::as_str)
    .ok_or_else(|| Error::Invalid(String::from("missing `--node-key` path")))?;
  let admin_user = matches
    .get_one::<String>("admin-user")
    .map_or("root", String::as_str)
    .to_owned();
  let new_password = matches
    .get_one::<String>("new-password")
    .cloned()
    .unwrap_or_else(|| cfg.password.clone());
  if new_password.is_empty() {
    return Err(Error::Invalid(String::from(
      "non-empty --new-password (or PGPASSWORD) is required",
    )));
  }

  // Enforce strict key permissions and non-empty key before opening the socket.
  let node_key = load_node_private_key(Path::new(key_path))?;
  let resp = exchange_uds(Path::new(socket_path), |challenge| {
    let signature_hex = sign_recover_request(
      &node_key,
      &challenge.nonce_hex,
      challenge.ts_ms,
      &admin_user,
      &new_password,
    )?;
    Ok(AdminUdsRequest::RecoverRoot {
      nonce_hex: challenge.nonce_hex,
      ts_ms: challenge.ts_ms,
      admin_user: admin_user.clone(),
      new_password,
      signature_hex,
    })
  })?;
  if !resp.ok {
    return Err(Error::Invalid(resp.message));
  }
  let set = ResultSet::from_text(
    &["operation", "status", "detail"],
    vec![vec![
      Some(String::from("recover-root")),
      Some(String::from("ok")),
      Some(resp.message),
    ]],
  );
  write_set(out, cfg.format, &set)
}
