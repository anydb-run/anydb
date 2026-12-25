//! Startup bootstrap gate and local `0600` Unix-socket admin handler.
//!
//! Serves `init` (atomic 5-item root bootstrap) and `recover-root`
//! (challenge/HMAC-SHA256 node-key signed root password reset) matching
//! `anydb_cli`'s local UDS protocol.

use core::{cell::Cell, future::Future, str, time::Duration};
#[cfg(unix)]
use std::{
  fs,
  io::ErrorKind,
  os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt},
};
use std::{
  path::{Path, PathBuf},
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_net::Shutdown;
use anydb_spi_kv::KvStore;
#[cfg(feature = "mail_send")]
use anydb_spi_obj::ObjStore;
use anydb_spi_type::{EngineId, EngineMask, TenantId};
use anydb_tenant::TenantPlane;
use hio::{
  Either, IoResult, current_net_core, fs as hio_fs,
  net::retry_accept,
  select, spawn_blocking, try_spawn_local_in,
  uds::{UnixListener, UnixStream},
};
use hio_exec::timeout;
use hio_sync::Gate;
use hio_trait::{AsyncReadRent, AsyncWriteRent};
use hmac::{Hmac, KeyInit, Mac};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

mod bootstrap;
pub use bootstrap::{
  BootGate, ensure_startup_bootstrap, ensure_startup_bootstrap_wait,
  ensure_startup_bootstrap_wait_with, spawn_bootstrap_poll_watcher,
};

use super::sched::BACKGROUND_GROUP;
use crate::error::{Error, Result};
#[cfg(feature = "mail_send")]
use crate::service::init_root_mail_base;

type HmacSha256 = Hmac<Sha256>;

/// Maximum request payload bytes accepted per admin UDS connection.
const MAX_UDS_REQ_BYTE: usize = 64 * 1024;
/// Maximum handshake duration per accepted admin UDS connection.
const ADMIN_UDS_CONN_TIMEOUT: Duration = Duration::from_secs(10);
/// Maximum concurrent admin UDS connections accepted per core.
const MAX_ADMIN_UDS_CONNS: usize = 32;

struct UdsConnGuard(Rc<Cell<usize>>);

impl UdsConnGuard {
  fn try_acquire(active: &Rc<Cell<usize>>, max_conns: usize) -> Option<Self> {
    let cur = active.get();
    if cur >= max_conns {
      return None;
    }
    active.set(cur + 1);
    Some(Self(Rc::clone(active)))
  }
}

impl Drop for UdsConnGuard {
  fn drop(&mut self) {
    self.0.set(self.0.get().saturating_sub(1));
  }
}

async fn accept_uds_step(listener: &UnixListener) -> IoResult<UnixStream> {
  loop {
    match listener.accept().await {
      Ok(stream) => return Ok(stream),
      Err(err) => retry_accept(err).await?,
    }
  }
}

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

/// Optional root `mail_cname_base` bootstrap parameters wired into `anydb init` (`ML10`).
#[cfg(feature = "mail_send")]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdminMailInitCfg<O> {
  /// Whether mail service configuration (`mail.nt`) is enabled for this node.
  pub mail_enabled: bool,
  /// Optional object store handle backing `MailPlane`.
  pub obj: Option<O>,
  /// Optional default root mail CNAME base domain (e.g. `dns.nt` `root_base`).
  pub root_base: Option<String>,
}

#[cfg(feature = "mail_send")]
impl<O> Default for AdminMailInitCfg<O> {
  fn default() -> Self {
    Self {
      mail_enabled: false,
      obj: None,
      root_base: None,
    }
  }
}

trait PostInitHook {
  fn validate(&self) -> Result<()>;
  fn run(&self, now_ms: u64) -> impl Future<Output = Result<()>>;
}

#[derive(Clone, Copy)]
struct NoPostInit;

impl PostInitHook for NoPostInit {
  fn validate(&self) -> Result<()> {
    Ok(())
  }

  async fn run(&self, _now_ms: u64) -> Result<()> {
    Ok(())
  }
}

#[cfg(feature = "mail_send")]
#[derive(Clone)]
struct MailPostInit<B, O> {
  backend: B,
  cfg: AdminMailInitCfg<O>,
}

#[cfg(feature = "mail_send")]
impl<B: KvStore + Clone, O: ObjStore + Clone> PostInitHook for MailPostInit<B, O> {
  fn validate(&self) -> Result<()> {
    let has_base = self
      .cfg
      .root_base
      .as_deref()
      .map(str::trim)
      .is_some_and(|s| !s.is_empty());
    if self.cfg.mail_enabled && has_base && self.cfg.obj.is_none() {
      return Err(Error::Invalid(String::from(
        "mail root base initialization requires a configured ObjStore backend",
      )));
    }
    Ok(())
  }

  async fn run(&self, now_ms: u64) -> Result<()> {
    let base = self
      .cfg
      .root_base
      .as_deref()
      .map(str::trim)
      .filter(|s| !s.is_empty());
    match (&self.cfg.obj, base) {
      (Some(obj), Some(base_domain)) => {
        init_root_mail_base(self.backend.clone(), obj.clone(), base_domain, now_ms).await
      }
      (None, Some(_)) if self.cfg.mail_enabled => Err(Error::Invalid(String::from(
        "mail root base initialization requires a configured ObjStore backend",
      ))),
      (None, Some(_)) | (_, None) => Ok(()),
    }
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

fn current_epoch_ms() -> Result<u64> {
  let dur = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_err(|err| Error::Server(format!("system clock before unix epoch: {err}")))?;
  u64::try_from(dur.as_millis())
    .map_err(|_| Error::Server(String::from("system clock epoch ms overflow")))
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
fn check_socket_mode_sync(path: &Path) -> Result<()> {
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

#[cfg(unix)]
async fn is_existing_unix_socket(path: &Path) -> Result<bool> {
  let owned = path.to_path_buf();
  spawn_blocking(move || match fs::symlink_metadata(&owned) {
    Ok(meta) => Ok(meta.file_type().is_socket()),
    Err(err) if err.kind() == ErrorKind::NotFound => Ok(false),
    Err(err) => Err(Error::Server(format!(
      "failed to stat admin socket `{}`: {err}",
      owned.display()
    ))),
  })
  .await
  .map_err(|err| Error::Server(format!("admin socket probe task failed: {err}")))?
}

#[cfg(unix)]
async fn enforce_socket_mode_async(path: &Path) -> Result<()> {
  let owned = path.to_path_buf();
  spawn_blocking(move || check_socket_mode_sync(&owned))
    .await
    .map_err(|err| Error::Server(format!("admin socket mode check failed: {err}")))?
}

#[cfg(not(unix))]
async fn enforce_socket_mode_async(_path: &Path) -> Result<()> {
  Err(Error::Server(String::from(
    "local unix domain socket admin protocol requires a unix host",
  )))
}

#[cfg(unix)]
async fn set_socket_mode_0600_async(path: &Path) -> Result<()> {
  let owned = path.to_path_buf();
  spawn_blocking(move || {
    fs::set_permissions(&owned, fs::Permissions::from_mode(0o600)).map_err(|err| {
      Error::Server(format!(
        "failed to chmod 0600 admin uds `{}`: {err}",
        owned.display()
      ))
    })?;
    check_socket_mode_sync(&owned)
  })
  .await
  .map_err(|err| Error::Server(format!("admin socket chmod task failed: {err}")))?
}

async fn load_node_private_key(path: &Path) -> Result<Vec<u8>> {
  #[cfg(unix)]
  {
    let stat = hio_fs::metadata(path).await.map_err(|err| {
      Error::Invalid(format!(
        "node private key `{}` is unreadable: {err}",
        path.display()
      ))
    })?;
    let mode = stat.mode & 0o077;
    if mode != 0 {
      return Err(Error::Invalid(format!(
        "node private key `{}` must not be group/world accessible (got {:04o})",
        path.display(),
        stat.mode & 0o777
      )));
    }
  }
  let raw = hio_fs::read(path).await.map_err(|err| {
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

async fn write_all_uds(stream: &mut UnixStream, data: &[u8]) -> Result<()> {
  let mut offset = 0usize;
  while offset < data.len() {
    let chunk = data[offset..].to_vec();
    let (res, _) = stream.write(chunk).await;
    let wrote = res.map_err(|err| Error::Server(format!("admin uds write failed: {err}")))?;
    if wrote == 0 {
      return Err(Error::Server(String::from(
        "admin uds closed while writing",
      )));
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

struct AdminChallengeCtx<'a, B, P> {
  plane: &'a TenantPlane<B>,
  node_key_path: Option<&'a Path>,
  gate: &'a BootGate,
  post_init: &'a P,
  expected_nonce: &'a str,
  expected_ts_ms: u64,
}

async fn process_admin_request<B: KvStore + Clone, P: PostInitHook>(
  ctx: AdminChallengeCtx<'_, B, P>,
  req: AdminUdsRequest,
) -> AdminUdsResponse {
  let AdminChallengeCtx {
    plane,
    node_key_path,
    gate,
    post_init,
    expected_nonce,
    expected_ts_ms,
  } = ctx;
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
      if let Err(err) = post_init.validate() {
        return AdminUdsResponse {
          ok: false,
          message: err.to_string(),
        };
      }
      match bootstrap::init_cluster_bounded(
        plane,
        &admin_user,
        password.as_bytes(),
        EngineMask::from_raw(engine_mask),
        Duration::from_millis(9_500),
      )
      .await
      {
        bootstrap::InitOutcome::Initialized(message) => {
          let now_ms = current_epoch_ms().unwrap_or(expected_ts_ms);
          if let Err(err) = post_init.run(now_ms).await {
            return AdminUdsResponse {
              ok: false,
              message: format!("cluster initialized but root mail base init failed: {err}"),
            };
          }
          gate.mark_ready();
          AdminUdsResponse { ok: true, message }
        }
        bootstrap::InitOutcome::AlreadyInitialized => {
          gate.mark_ready();
          AdminUdsResponse {
            ok: false,
            message: String::from("cluster already initialized (bootstrap_completed)"),
          }
        }
        bootstrap::InitOutcome::Failed(message) => AdminUdsResponse { ok: false, message },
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
      match plane.is_bootstrap_completed().await {
        Ok(true) => {}
        Ok(false) => {
          return AdminUdsResponse {
            ok: false,
            message: String::from("cluster is not initialized yet"),
          };
        }
        Err(err) => {
          return AdminUdsResponse {
            ok: false,
            message: format!("bootstrap status check failed: {err}"),
          };
        }
      }
      let Some(key_path) = node_key_path else {
        return AdminUdsResponse {
          ok: false,
          message: String::from("node private key path is not configured"),
        };
      };
      let node_key = match load_node_private_key(key_path).await {
        Ok(key) => key,
        Err(err) => {
          return AdminUdsResponse {
            ok: false,
            message: err.to_string(),
          };
        }
      };
      let valid_nonce = nonce_hex == expected_nonce && ts_ms == expected_ts_ms;
      let valid_sig = match verify_recover_signature(
        &node_key,
        &nonce_hex,
        ts_ms,
        &admin_user,
        &new_password,
        &signature_hex,
      ) {
        Ok(valid) => valid,
        Err(err) => {
          return AdminUdsResponse {
            ok: false,
            message: format!("signature verification error: {err}"),
          };
        }
      };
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

async fn handle_uds_client<B: KvStore + Clone, P: PostInitHook>(
  mut stream: UnixStream,
  plane: &TenantPlane<B>,
  node_key_path: Option<&Path>,
  gate: &BootGate,
  post_init: &P,
) -> Result<()> {
  let nonce_hex = random_challenge_nonce()?;
  let ts_ms = current_epoch_ms()?;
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
      process_admin_request(
        AdminChallengeCtx {
          plane,
          node_key_path,
          gate,
          post_init,
          expected_nonce: &nonce_hex,
          expected_ts_ms: ts_ms,
        },
        req,
      )
      .await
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
pub async fn spawn_admin_uds_task<B: KvStore + Clone + 'static>(
  plane: Rc<TenantPlane<B>>,
  socket_path: PathBuf,
  node_key_path: Option<PathBuf>,
  gate: BootGate,
  stop: &Shutdown,
) -> Result<()> {
  spawn_admin_uds_inner(plane, socket_path, node_key_path, gate, stop, NoPostInit).await
}

/// Binds the strict `0600` local admin Unix socket with optional root `mail_cname_base` init (`ML10`).
#[cfg(feature = "mail_send")]
pub async fn spawn_admin_uds_task_with_mail<
  B: KvStore + Clone + 'static,
  O: ObjStore + Clone + 'static,
>(
  plane: Rc<TenantPlane<B>>,
  socket_path: PathBuf,
  node_key_path: Option<PathBuf>,
  gate: BootGate,
  stop: &Shutdown,
  mail_init: AdminMailInitCfg<O>,
) -> Result<()> {
  let post_init = MailPostInit {
    backend: plane.store().clone(),
    cfg: mail_init,
  };
  spawn_admin_uds_inner(plane, socket_path, node_key_path, gate, stop, post_init).await
}

async fn spawn_admin_uds_inner<B: KvStore + Clone + 'static, P: PostInitHook + Clone + 'static>(
  plane: Rc<TenantPlane<B>>,
  socket_path: PathBuf,
  node_key_path: Option<PathBuf>,
  gate: BootGate,
  stop: &Shutdown,
  post_init: P,
) -> Result<()> {
  if let Some(parent) = socket_path.parent()
    && !parent.as_os_str().is_empty()
  {
    hio_fs::create_dir_all(parent).await.map_err(|err| {
      Error::Server(format!(
        "failed to create admin socket dir `{}`: {err}",
        parent.display()
      ))
    })?;
  }
  #[cfg(unix)]
  if is_existing_unix_socket(&socket_path).await? {
    match UnixStream::connect(current_net_core(), &socket_path).await {
      Ok(probe) => {
        let _ = probe.close().await;
      }
      Err(_) => {
        let _ = hio_fs::remove_file(&socket_path).await;
      }
    }
  }
  let listener = UnixListener::bind(current_net_core(), &socket_path).map_err(|err| {
    Error::Server(format!(
      "failed to bind admin uds `{}`: {err}",
      socket_path.display()
    ))
  })?;
  #[cfg(unix)]
  if let Err(err) = set_socket_mode_0600_async(&socket_path).await {
    let _ = hio_fs::remove_file(&socket_path).await;
    return Err(err);
  }
  let task_stop = stop.clone();
  let active_conns = Rc::new(Cell::new(0usize));
  let conn_gate = Rc::new(Gate::new());
  try_spawn_local_in(BACKGROUND_GROUP, async move {
    loop {
      match select(task_stop.wait(), accept_uds_step(&listener)).await {
        Either::Left(()) => break,
        Either::Right(Ok(stream)) => {
          let Some(permit) = UdsConnGuard::try_acquire(&active_conns, MAX_ADMIN_UDS_CONNS) else {
            log::warn!("anydbd: admin uds concurrent limit ({MAX_ADMIN_UDS_CONNS}) reached");
            let _ = stream.close().await;
            continue;
          };
          let Ok(guard) = conn_gate.enter_owned() else {
            let _ = stream.close().await;
            break;
          };
          let client_plane = Rc::clone(&plane);
          let client_sock = socket_path.clone();
          let client_key = node_key_path.clone();
          let client_gate = gate.clone();
          let client_stop = task_stop.clone();
          let client_post_init = post_init.clone();
          if let Err(err) = try_spawn_local_in(BACKGROUND_GROUP, async move {
            let _permit = permit;
            let _guard = guard;
            if let Err(err) = enforce_socket_mode_async(&client_sock).await {
              log::warn!("anydbd: admin uds permission check failed: {err}");
              let _ = stream.close().await;
              return;
            }
            match select(
              client_stop.wait(),
              timeout(
                ADMIN_UDS_CONN_TIMEOUT,
                handle_uds_client(
                  stream,
                  &client_plane,
                  client_key.as_deref(),
                  &client_gate,
                  &client_post_init,
                ),
              ),
            )
            .await
            {
              Either::Left(()) => {}
              Either::Right(Err(err)) => {
                log::debug!("anydbd: admin uds request timed out: {err}");
              }
              Either::Right(Ok(Err(err))) => {
                log::debug!("anydbd: admin uds client error: {err}");
              }
              Either::Right(Ok(Ok(()))) => {}
            }
          }) {
            log::debug!("anydbd: admin uds task spawn failed: {err}");
          }
        }
        Either::Right(Err(err)) => {
          log::debug!("anydbd: admin uds accept failed: {err}");
          break;
        }
      }
    }
    drop(listener);
    let _ = conn_gate.close().await;
    let _ = hio_fs::remove_file(&socket_path).await;
  })
  .map(|_| ())
  .map_err(|err| Error::Server(format!("failed to spawn admin uds task: {err}")))
}
