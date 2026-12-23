//! Startup bootstrap gate and local `0600` Unix-socket admin handler.
//!
//! Serves `init` (atomic 5-item root bootstrap) and `recover-root`
//! (challenge/HMAC-SHA256 node-key signed root password reset) matching
//! `anydb_cli`'s local UDS protocol.

use core::{cell::Cell, str, time::Duration};
use std::{
  env, fs,
  path::{Path, PathBuf},
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

#[cfg(unix)]
use std::os::unix::{
  fs::{FileTypeExt, MetadataExt, PermissionsExt},
  net::UnixStream as StdUnixStream,
};

use anydb_net::Shutdown;
use anydb_spi_kv::KvStore;
use anydb_spi_type::{EngineId, EngineMask, TenantId};
use anydb_tenant::{Error as TenantError, TenantPlane};
use hio::{
  Either, current_net_core, select, try_spawn_local_in,
  uds::{UnixListener, UnixStream},
};
use hio_exec::timeout;
use hio_sync::Notify;
use hio_trait::{AsyncReadRent, AsyncWriteRent};
use hmac::{Hmac, KeyInit, Mac};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::pg::sched::BACKGROUND_GROUP;
use crate::error::{Error, Result};

type HmacSha256 = Hmac<Sha256>;

/// Maximum request payload bytes accepted per admin UDS connection.
const MAX_UDS_REQ_BYTE: usize = 64 * 1024;
/// Maximum handshake duration per accepted admin UDS connection.
const ADMIN_UDS_CONN_TIMEOUT: Duration = Duration::from_secs(10);

/// Greeting challenge emitted by the local `0600` admin UDS listener.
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

/// Response returned by the local `0600` admin UDS listener.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdminUdsResponse {
  /// Whether the operation succeeded.
  pub ok: bool,
  /// Human-readable status or error message.
  pub message: String,
}

/// Shared single-core readiness gate blocking public protocol listeners until initialized.
#[derive(Clone, Default)]
pub struct BootGate {
  ready: Rc<Cell<bool>>,
  notify: Rc<Notify>,
}

impl BootGate {
  /// Creates a readiness gate initialized to `ready`.
  #[must_use]
  pub fn new(ready: bool) -> Self {
    Self {
      ready: Rc::new(Cell::new(ready)),
      notify: Rc::new(Notify::new()),
    }
  }

  /// Returns the shared readiness cell for `/healthz`.
  #[must_use]
  pub fn ready_flag(&self) -> Rc<Cell<bool>> {
    Rc::clone(&self.ready)
  }

  /// Returns whether bootstrap has completed.
  #[must_use]
  pub fn is_ready(&self) -> bool {
    self.ready.get()
  }

  /// Marks the gate ready and wakes all parked protocol listeners.
  pub fn mark_ready(&self) {
    if !self.ready.get() {
      self.ready.set(true);
      self.notify.notify_waiter_li();
    }
  }

  /// Waits until bootstrap completes or `stop` triggers; returns `false` on stop.
  pub async fn wait_ready(&self, stop: &Shutdown) -> bool {
    while !self.ready.get() {
      if stop.hit() {
        return false;
      }
      if matches!(select(stop.wait(), self.notify.notified()).await, Either::Left(())) {
        return false;
      }
    }
    true
  }
}

/// Evaluates `bootstrap_completed` and optionally auto-bootstraps via environment variables.
pub async fn ensure_startup_bootstrap<B: KvStore + Clone>(plane: &TenantPlane<B>) -> Result<bool> {
  if plane
    .is_bootstrap_completed()
    .await
    .map_err(|err| Error::Server(format!("bootstrap check failed: {err}")))?
  {
    return Ok(true);
  }
  let pass = env::var("ANYDB_INIT_ADMIN_PASSWORD").unwrap_or_default();
  if pass.is_empty() {
    return Ok(false);
  }
  let raw_user = env::var("ANYDB_INIT_ADMIN_USER").unwrap_or_default();
  let user = if raw_user.is_empty() {
    "root"
  } else {
    raw_user.as_str()
  };
  match plane
    .bootstrap_root_atomic(user, 1, pass.as_bytes(), EngineMask::ALL)
    .await
  {
    Ok(_) => Ok(true),
    Err(TenantError::Conflict) => plane
      .is_bootstrap_completed()
      .await
      .map_err(|err| Error::Server(format!("bootstrap recheck failed: {err}"))),
    Err(err) => Err(Error::Server(format!(
      "env-driven startup bootstrap failed: {err}"
    ))),
  }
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

fn current_epoch_ms() -> u64 {
  SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .ok()
    .and_then(|dur| u64::try_from(dur.as_millis()).ok())
    .unwrap_or(0)
}

fn random_challenge_nonce() -> Result<String> {
  let mut bytes = [0u8; 16];
  getrandom::fill(&mut bytes)
    .map_err(|err| Error::Server(format!("challenge rng failed: {err}")))?;
  Ok(encode_hex(&bytes))
}

/// Constant-time verification of a `recover-root` HMAC-SHA256 node-key signature.
pub fn verify_recover_signature(
  node_key: &[u8],
  nonce_hex: &str,
  ts_ms: u64,
  admin_user: &str,
  new_password: &str,
  signature_hex: &str,
) -> Result<bool> {
  if node_key.is_empty() {
    return Err(Error::Invalid(String::from(
      "node private key must not be empty",
    )));
  }
  let Some(sig_bytes) = decode_hex(signature_hex) else {
    return Ok(false);
  };
  let digest_key = Sha256::digest(node_key);
  let mut mac = HmacSha256::new_from_slice(&digest_key)
    .map_err(|_| Error::Invalid(String::from("invalid node private key length")))?;
  let msg = format!("recover-root:{nonce_hex}:{ts_ms}:{admin_user}:{new_password}");
  mac.update(msg.as_bytes());
  Ok(mac.verify_slice(&sig_bytes).is_ok())
}

#[cfg(unix)]
fn enforce_socket_mode(path: &Path) -> Result<()> {
  let meta = fs::symlink_metadata(path).map_err(|err| {
    Error::Server(format!(
      "admin socket `{}` is unavailable: {err}",
      path.display()
    ))
  })?;
  if !meta.file_type().is_socket() {
    return Err(Error::Server(format!(
      "admin endpoint `{}` is not a unix socket",
      path.display()
    )));
  }
  let mode = meta.mode() & 0o777;
  if mode != 0o600 {
    return Err(Error::Server(format!(
      "admin socket `{}` must keep 0600 permissions, got {:04o}",
      path.display(),
      mode
    )));
  }
  Ok(())
}

#[cfg(not(unix))]
fn enforce_socket_mode(_path: &Path) -> Result<()> {
  Err(Error::Server(String::from(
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
  let raw = fs::read(path).map_err(|err| {
    Error::Invalid(format!(
      "node private key `{}` read failed: {err}",
      path.display()
    ))
  })?;
  let cleaned = match str::from_utf8(&raw) {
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
  let raw = fs::read(path).map_err(|err| {
    Error::Invalid(format!(
      "node private key `{}` read failed: {err}",
      path.display()
    ))
  })?;
  if raw.is_empty() {
    return Err(Error::Invalid(format!(
      "node private key `{}` is empty",
      path.display()
    )));
  }
  Ok(raw)
}

async fn write_all_uds(stream: &mut UnixStream, data: &[u8]) -> Result<()> {
  let mut offset = 0usize;
  while offset < data.len() {
    let chunk = data[offset..].to_vec();
    let (res, _) = stream.write(chunk).await;
    let wrote = res.map_err(|err| Error::Server(format!("admin uds write failed: {err}")))?;
    if wrote == 0 {
      return Err(Error::Server(String::from("admin uds closed while writing")));
    }
    offset = offset.saturating_add(wrote);
  }
  Ok(())
}

async fn read_line_uds(stream: &mut UnixStream) -> Result<String> {
  let mut collected = Vec::new();
  loop {
    let (res, buf) = stream.read(vec![0u8; 1024]).await;
    let n = res.map_err(|err| Error::Server(format!("admin uds read failed: {err}")))?;
    if n == 0 {
      break;
    }
    let slice = &buf[..n];
    if let Some(pos) = slice.iter().position(|&b| b == b'\n') {
      collected.extend_from_slice(&slice[..pos]);
      break;
    }
    if collected.len().saturating_add(n) > MAX_UDS_REQ_BYTE {
      return Err(Error::Invalid(String::from(
        "admin uds request exceeded maximum length",
      )));
    }
    collected.extend_from_slice(slice);
  }
  String::from_utf8(collected).map_err(|_| Error::Invalid(String::from("non-utf8 uds request")))
}

async fn process_admin_request<B: KvStore + Clone>(
  plane: &TenantPlane<B>,
  node_key_path: Option<&Path>,
  gate: &BootGate,
  expected_nonce: &str,
  expected_ts_ms: u64,
  req: AdminUdsRequest,
) -> AdminUdsResponse {
  match req {
    AdminUdsRequest::Init {
      admin_user,
      password,
      engine_mask,
    } => {
      if admin_user.is_empty() || password.is_empty() {
        return AdminUdsResponse {
          ok: false,
          message: String::from("admin_user and password must be non-empty"),
        };
      }
      match plane.is_bootstrap_completed().await {
        Ok(true) => {
          gate.mark_ready();
          AdminUdsResponse {
            ok: false,
            message: String::from("cluster already initialized (bootstrap_completed)"),
          }
        }
        Ok(false) => {
          let mask = EngineMask::from_raw(engine_mask);
          match plane
            .bootstrap_root_atomic(&admin_user, 1, password.as_bytes(), mask)
            .await
          {
            Ok(_) => {
              gate.mark_ready();
              AdminUdsResponse {
                ok: true,
                message: format!("initialized root admin `{admin_user}`"),
              }
            }
            Err(TenantError::Conflict) => {
              if plane.is_bootstrap_completed().await.unwrap_or(false) {
                gate.mark_ready();
                AdminUdsResponse {
                  ok: false,
                  message: String::from("cluster already initialized (bootstrap_completed)"),
                }
              } else {
                AdminUdsResponse {
                  ok: false,
                  message: String::from("bootstrap failed: conflict"),
                }
              }
            }
            Err(err) => AdminUdsResponse {
              ok: false,
              message: format!("bootstrap failed: {err}"),
            },
          }
        }
        Err(err) => AdminUdsResponse {
          ok: false,
          message: format!("bootstrap status check failed: {err}"),
        },
      }
    }
    AdminUdsRequest::RecoverRoot {
      nonce_hex,
      ts_ms,
      admin_user,
      new_password,
      signature_hex,
    } => {
      if admin_user.is_empty() || new_password.is_empty() {
        return AdminUdsResponse {
          ok: false,
          message: String::from("admin_user and new_password must be non-empty"),
        };
      }
      if !plane.is_bootstrap_completed().await.unwrap_or(false) {
        return AdminUdsResponse {
          ok: false,
          message: String::from("cluster is not initialized yet"),
        };
      }
      let Some(key_path) = node_key_path else {
        return AdminUdsResponse {
          ok: false,
          message: String::from("node private key path is not configured"),
        };
      };
      let node_key = match load_node_private_key(key_path) {
        Ok(key) => key,
        Err(err) => {
          return AdminUdsResponse {
            ok: false,
            message: err.to_string(),
          };
        }
      };
      let valid_nonce = nonce_hex == expected_nonce && ts_ms == expected_ts_ms;
      let valid_sig = verify_recover_signature(
        &node_key,
        &nonce_hex,
        ts_ms,
        &admin_user,
        &new_password,
        &signature_hex,
      )
      .unwrap_or(false);
      if !valid_nonce || !valid_sig {
        return AdminUdsResponse {
          ok: false,
          message: String::from("invalid node private key signature"),
        };
      }
      match plane.get_principal(TenantId::ROOT, 1).await {
        Ok(Some(root)) if root.name == admin_user => {}
        Ok(Some(_)) | Ok(None) => {
          return AdminUdsResponse {
            ok: false,
            message: format!("unknown root admin principal `{admin_user}`"),
          };
        }
        Err(err) => {
          return AdminUdsResponse {
            ok: false,
            message: format!("failed to verify root principal: {err}"),
          };
        }
      }
      match plane
        .reset_root_credential(EngineId::PG, 1, new_password.as_bytes())
        .await
      {
        Ok(()) => AdminUdsResponse {
          ok: true,
          message: format!("rotated root credential for `{admin_user}`"),
        },
        Err(err) => AdminUdsResponse {
          ok: false,
          message: format!("recover-root failed: {err}"),
        },
      }
    }
  }
}

async fn handle_uds_client<B: KvStore + Clone>(
  mut stream: UnixStream,
  plane: &TenantPlane<B>,
  node_key_path: Option<&Path>,
  gate: &BootGate,
) -> Result<()> {
  let nonce_hex = random_challenge_nonce()?;
  let ts_ms = current_epoch_ms();
  let challenge = AdminUdsChallenge {
    nonce_hex: nonce_hex.clone(),
    ts_ms,
  };
  let mut challenge_line = sonic_rs::to_string(&challenge)
    .map_err(|err| Error::Server(format!("challenge encode failed: {err}")))?;
  challenge_line.push('\n');
  write_all_uds(&mut stream, challenge_line.as_bytes()).await?;

  let req_line = read_line_uds(&mut stream).await?;
  let resp = match sonic_rs::from_str::<AdminUdsRequest>(req_line.trim()) {
    Ok(req) => {
      process_admin_request(plane, node_key_path, gate, &nonce_hex, ts_ms, req).await
    }
    Err(err) => AdminUdsResponse {
      ok: false,
      message: format!("invalid admin request: {err}"),
    },
  };
  let mut out_line = sonic_rs::to_string(&resp)
    .map_err(|err| Error::Server(format!("response encode failed: {err}")))?;
  out_line.push('\n');
  write_all_uds(&mut stream, out_line.as_bytes()).await?;
  let _ = stream.shutdown(hio_trait::Shutdown::Both).await;
  let _ = stream.close().await;
  Ok(())
}

/// Binds the strict `0600` local admin Unix socket and serves `init` and `recover-root`.
pub fn spawn_admin_uds_task<B: KvStore + Clone + 'static>(
  plane: Rc<TenantPlane<B>>,
  socket_path: PathBuf,
  node_key_path: Option<PathBuf>,
  gate: BootGate,
  stop: &Shutdown,
) -> Result<()> {
  if let Some(parent) = socket_path.parent()
    && !parent.as_os_str().is_empty()
  {
    fs::create_dir_all(parent).map_err(|err| {
      Error::Server(format!(
        "failed to create admin socket dir `{}`: {err}",
        parent.display()
      ))
    })?;
  }
  #[cfg(unix)]
  if let Ok(meta) = fs::symlink_metadata(&socket_path)
    && meta.file_type().is_socket()
    && StdUnixStream::connect(&socket_path).is_err()
  {
    let _ = fs::remove_file(&socket_path);
  }
  let listener = UnixListener::bind(current_net_core(), &socket_path).map_err(|err| {
    Error::Server(format!(
      "failed to bind admin uds `{}`: {err}",
      socket_path.display()
    ))
  })?;
  #[cfg(unix)]
  {
    if let Err(err) = fs::set_permissions(&socket_path, fs::Permissions::from_mode(0o600)) {
      let _ = fs::remove_file(&socket_path);
      return Err(Error::Server(format!(
        "failed to chmod 0600 admin uds `{}`: {err}",
        socket_path.display()
      )));
    }
    if let Err(err) = enforce_socket_mode(&socket_path) {
      let _ = fs::remove_file(&socket_path);
      return Err(err);
    }
  }
  let task_stop = stop.clone();
  try_spawn_local_in(BACKGROUND_GROUP, async move {
    loop {
      match select(task_stop.wait(), listener.accept()).await {
        Either::Left(()) => break,
        Either::Right(Ok(stream)) => {
          if let Err(err) = enforce_socket_mode(&socket_path) {
            log::warn!("anydbd: admin uds permission check failed: {err}");
            let _ = stream.close().await;
            continue;
          }
          let handled = timeout(
            ADMIN_UDS_CONN_TIMEOUT,
            handle_uds_client(stream, &plane, node_key_path.as_deref(), &gate),
          )
          .await;
          if let Err(err) = handled {
            log::debug!("anydbd: admin uds request timed out: {err}");
          } else if let Ok(Err(err)) = handled {
            log::debug!("anydbd: admin uds client error: {err}");
          }
        }
        Either::Right(Err(err)) => {
          log::debug!("anydbd: admin uds accept failed: {err}");
          break;
        }
      }
    }
    let _ = fs::remove_file(&socket_path);
  })
  .map(|_| ())
  .map_err(|err| Error::Server(format!("failed to spawn admin uds task: {err}")))
}
