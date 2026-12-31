//! Idempotent cluster initialization (`anydb init`) and local `0600` UDS root
//! credential recovery (`anydb recover-root`).

#[cfg(unix)]
use core::time::Duration;
#[cfg(unix)]
use std::io::{ErrorKind, Read};
#[cfg(unix)]
use std::os::unix::{
  fs::{FileTypeExt, MetadataExt},
  net::UnixStream,
};
use std::{fs, io::Write, path::Path};

use anydb_spi_type::EngineMask;
use clap_args::clap::ArgMatches;

pub use super::admin_uds_proto::{
  AdminUdsChallenge, AdminUdsRequest, AdminUdsResponse, DEFAULT_ADMIN_SOCKET,
  recover_signing_message, sign_recover_request, verify_recover_signature,
};
#[cfg(unix)]
use super::admin_uds_proto::{
  UDS_FRAME_LEN_PREFIX_BYTE, decode_uds_frame_len, decode_uds_payload, encode_uds_frame,
};
use super::{admin_uds_proto::clean_node_private_key, write_set};
use crate::{
  cfg::GlobalCfg,
  error::{Error, Result},
  format::ResultSet,
};

#[cfg(not(unix))]
fn unix_only_err() -> Error {
  Error::Invalid(String::from(
    "local unix domain socket admin protocol requires a unix host",
  ))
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

fn load_node_private_key(path: &Path) -> Result<Vec<u8>> {
  #[cfg(unix)]
  {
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
  }
  let raw = fs::read(path)?;
  clean_node_private_key(raw)
    .ok_or_else(|| Error::Invalid(format!("node private key `{}` is empty", path.display())))
}

#[cfg(unix)]
const UDS_IO_TIMEOUT: Duration = Duration::from_secs(30);

#[cfg(unix)]
fn read_uds_frame<R: Read>(reader: &mut R) -> Result<Vec<u8>> {
  let mut hdr = [0u8; UDS_FRAME_LEN_PREFIX_BYTE];
  if let Err(err) = reader.read_exact(&mut hdr) {
    if err.kind() == ErrorKind::UnexpectedEof {
      return Err(Error::Closed);
    }
    return Err(Error::Io(err));
  }
  let len = decode_uds_frame_len(hdr).map_err(|err| Error::Invalid(err.to_string()))?;
  let mut payload = vec![0u8; len];
  if let Err(err) = reader.read_exact(&mut payload) {
    if err.kind() == ErrorKind::UnexpectedEof {
      return Err(Error::Closed);
    }
    return Err(Error::Io(err));
  }
  Ok(payload)
}

#[cfg(unix)]
pub(crate) fn exchange_uds(
  socket_path: &Path,
  build_req: impl FnOnce(AdminUdsChallenge) -> Result<AdminUdsRequest>,
) -> Result<AdminUdsResponse> {
  check_admin_socket_mode(socket_path)?;
  let mut stream = UnixStream::connect(socket_path)?;
  stream.set_read_timeout(Some(UDS_IO_TIMEOUT))?;
  stream.set_write_timeout(Some(UDS_IO_TIMEOUT))?;

  let challenge_buf = read_uds_frame(&mut stream)?;
  let challenge: AdminUdsChallenge =
    decode_uds_payload(&challenge_buf).map_err(|err| Error::Invalid(err.to_string()))?;
  let req = build_req(challenge)?;
  let frame = encode_uds_frame(&req).map_err(|err| Error::Invalid(err.to_string()))?;
  stream.write_all(&frame)?;
  stream.flush()?;

  let resp_buf = read_uds_frame(&mut stream)?;
  decode_uds_payload(&resp_buf).map_err(|err| Error::Invalid(err.to_string()))
}

#[cfg(not(unix))]
pub(crate) fn exchange_uds(
  _socket_path: &Path,
  _build_req: impl FnOnce(AdminUdsChallenge) -> Result<AdminUdsRequest>,
) -> Result<AdminUdsResponse> {
  Err(unix_only_err())
}

fn write_uds_outcome<W: Write>(
  op: &str,
  resp: AdminUdsResponse,
  cfg: &GlobalCfg,
  out: &mut W,
) -> Result<()> {
  if !resp.ok {
    return Err(Error::Invalid(resp.message));
  }
  let set = if let Some(token) = resp.api_token {
    ResultSet::from_text(
      &["operation", "status", "detail", "api_token"],
      vec![vec![
        Some(String::from(op)),
        Some(String::from("ok")),
        Some(resp.message),
        Some(token),
      ]],
    )
  } else {
    ResultSet::from_text(
      &["operation", "status", "detail"],
      vec![vec![
        Some(String::from(op)),
        Some(String::from("ok")),
        Some(resp.message),
      ]],
    )
  };
  write_set(out, cfg.format, &set)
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
  let resp = exchange_uds(Path::new(socket_path), |_challenge| {
    Ok(AdminUdsRequest::Init {
      admin_user,
      password,
      engine_mask,
    })
  })?;
  write_uds_outcome("init", resp, cfg, out)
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
  if admin_user.is_empty() || new_password.is_empty() {
    return Err(Error::Invalid(String::from(
      "both --admin-user and non-empty --new-password (or PGPASSWORD) are required",
    )));
  }

  // Enforce strict key permissions and non-empty key before opening the socket.
  let node_key = load_node_private_key(Path::new(key_path))?;
  let resp = exchange_uds(Path::new(socket_path), |challenge| {
    let signature = sign_recover_request(
      &node_key,
      &challenge.nonce,
      challenge.ts_ms,
      &admin_user,
      &new_password,
    )?;
    Ok(AdminUdsRequest::RecoverRoot {
      nonce: challenge.nonce,
      ts_ms: challenge.ts_ms,
      admin_user,
      new_password,
      signature,
    })
  })?;
  write_uds_outcome("recover-root", resp, cfg, out)
}
