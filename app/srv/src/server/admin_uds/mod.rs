//! Startup bootstrap gate and local `0600` Unix-socket admin handler.
//!
//! Serves `init` (atomic 5-item root bootstrap) and `recover-root`
//! (challenge/HMAC-SHA256 node-key signed root password reset) matching
//! `anydb_cli`'s local UDS protocol.

#[cfg(feature = "mail_send")]
use core::str;
use core::{cell::Cell, future::Future, time::Duration};
use std::{
  path::{Path, PathBuf},
  rc::Rc,
};

use anydb_base::admin_uds::{
  self as base_admin_uds, MAX_UDS_FRAME_BYTE, current_epoch_ms, random_challenge_nonce,
};
use anydb_net::Shutdown;
use anydb_spi_kv::KvStore;
#[cfg(feature = "mail_send")]
use anydb_spi_obj::ObjStore;
use anydb_spi_type::{EngineId, EngineMask, TenantId};
use anydb_tenant::TenantPlane;
use hio::{
  Either, IoResult,
  buf::WriteRentExt,
  fs as hio_fs,
  net::retry_accept,
  select, try_spawn_local_in,
  uds::{UnixListener, UnixStream},
};
use hio_exec::timeout;
use hio_sync::Gate;
use hio_trait::AsyncReadRent;
use serde::{Deserialize, Serialize};

mod bootstrap;
#[cfg(feature = "role-kv")]
pub(crate) use bootstrap::register_local_cache_ctrl;
pub use bootstrap::{
  BootGate, ensure_startup_bootstrap, ensure_startup_bootstrap_wait,
  ensure_startup_bootstrap_wait_with, spawn_bootstrap_poll_watcher,
};
use bootstrap::{
  bind_0600_admin_uds, enforce_socket_mode_async, handle_cache_resize_req, handle_cache_stats_req,
  load_node_private_key,
};

#[cfg(feature = "role-kv")]
use super::node_kv::NodeCacheCtrl;
use super::sched::BACKGROUND_GROUP;
use crate::error::{Error, Result};
#[cfg(feature = "mail_send")]
use crate::service::init_root_mail_base;

/// Maximum request payload bytes accepted per admin UDS connection.
const MAX_UDS_REQ_BYTE: usize = MAX_UDS_FRAME_BYTE;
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
  /// Read-only snapshot of per-node hybrid cache metrics (`SY1_33`).
  CacheStats,
  /// Dynamic per-core `S3Fifo` memory limit resize request (`SY1_33`).
  CacheResize {
    /// Target per-core memory limit in bytes.
    mem_max_byte: u64,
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

/// Constant-time verification of a `recover-root` HMAC-SHA256 node-key signature.
pub fn verify_recover_signature(
  node_key: &[u8],
  nonce_hex: &str,
  ts_ms: u64,
  admin_user: &str,
  new_password: &str,
  signature_hex: &str,
) -> Result<bool> {
  base_admin_uds::verify_recover_signature(
    node_key,
    nonce_hex,
    ts_ms,
    admin_user,
    new_password,
    signature_hex,
  )
  .map_err(|err| Error::Invalid(err.to_string()))
}

async fn write_all_uds(stream: &mut UnixStream, data: Vec<u8>) -> Result<()> {
  let (res, _) = stream.write_all(data).await;
  res.map_err(|err| Error::Server(format!("admin uds write failed: {err}")))?;
  Ok(())
}

async fn read_line_uds(stream: &mut UnixStream) -> Result<String> {
  let mut collected = Vec::new();
  let mut buf = vec![0u8; 1024];
  loop {
    let (res, returned) = stream.read(buf).await;
    buf = returned;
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
  #[cfg(feature = "role-kv")]
  cache_ctrl: Option<&'a NodeCacheCtrl>,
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
    #[cfg(feature = "role-kv")]
    cache_ctrl,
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
          let now_ms = match current_epoch_ms() {
            Ok(ms) => ms,
            Err(_) => expected_ts_ms,
          };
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
    AdminUdsRequest::CacheStats => {
      #[cfg(feature = "role-kv")]
      {
        handle_cache_stats_req(cache_ctrl).await
      }
      #[cfg(not(feature = "role-kv"))]
      {
        handle_cache_stats_req().await
      }
    }
    AdminUdsRequest::CacheResize { mem_max_byte } => {
      #[cfg(feature = "role-kv")]
      {
        handle_cache_resize_req(cache_ctrl, mem_max_byte).await
      }
      #[cfg(not(feature = "role-kv"))]
      {
        handle_cache_resize_req(mem_max_byte).await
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
  #[cfg(feature = "role-kv")] cache_ctrl: Option<&NodeCacheCtrl>,
) -> Result<()> {
  let nonce_hex = random_challenge_nonce().map_err(|err| Error::Server(err.to_string()))?;
  let ts_ms = current_epoch_ms().map_err(|err| Error::Server(err.to_string()))?;
  let challenge = AdminUdsChallenge {
    nonce_hex: nonce_hex.clone(),
    ts_ms,
  };
  let mut challenge_line = sonic_rs::to_string(&challenge)
    .map_err(|err| Error::Server(format!("challenge encode failed: {err}")))?;
  challenge_line.push('\n');
  write_all_uds(&mut stream, challenge_line.into_bytes()).await?;

  let req_line = read_line_uds(&mut stream).await?;
  let resp = match sonic_rs::from_str::<AdminUdsRequest>(req_line.trim()) {
    Ok(req) => {
      process_admin_request(
        AdminChallengeCtx {
          plane,
          node_key_path,
          gate,
          post_init,
          #[cfg(feature = "role-kv")]
          cache_ctrl,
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
  write_all_uds(&mut stream, out_line.into_bytes()).await?;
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
  spawn_admin_uds_inner(
    plane,
    AdminUdsOpts {
      socket_path,
      node_key_path,
      gate,
      post_init: NoPostInit,
      #[cfg(feature = "role-kv")]
      cache_ctrl: None,
    },
    stop,
  )
  .await
}

/// Binds the strict `0600` local admin Unix socket with an explicit [`NodeCacheCtrl`] (`SY1_33`).
#[cfg(feature = "role-kv")]
pub async fn spawn_admin_uds_task_with_cache<B: KvStore + Clone + 'static>(
  plane: Rc<TenantPlane<B>>,
  socket_path: PathBuf,
  node_key_path: Option<PathBuf>,
  gate: BootGate,
  stop: &Shutdown,
  cache_ctrl: NodeCacheCtrl,
) -> Result<()> {
  spawn_admin_uds_inner(
    plane,
    AdminUdsOpts {
      socket_path,
      node_key_path,
      gate,
      post_init: NoPostInit,
      cache_ctrl: Some(cache_ctrl),
    },
    stop,
  )
  .await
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
  spawn_admin_uds_inner(
    plane,
    AdminUdsOpts {
      socket_path,
      node_key_path,
      gate,
      post_init,
      #[cfg(feature = "role-kv")]
      cache_ctrl: None,
    },
    stop,
  )
  .await
}

struct AdminUdsOpts<P> {
  socket_path: PathBuf,
  node_key_path: Option<PathBuf>,
  gate: BootGate,
  post_init: P,
  #[cfg(feature = "role-kv")]
  cache_ctrl: Option<NodeCacheCtrl>,
}

async fn spawn_admin_uds_inner<B: KvStore + Clone + 'static, P: PostInitHook + Clone + 'static>(
  plane: Rc<TenantPlane<B>>,
  opts: AdminUdsOpts<P>,
  stop: &Shutdown,
) -> Result<()> {
  let AdminUdsOpts {
    socket_path,
    node_key_path,
    gate,
    post_init,
    #[cfg(feature = "role-kv")]
    cache_ctrl,
  } = opts;
  let listener = bind_0600_admin_uds(&socket_path).await?;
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
          #[cfg(feature = "role-kv")]
          let client_cache_ctrl = cache_ctrl.clone();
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
                  #[cfg(feature = "role-kv")]
                  client_cache_ctrl.as_ref(),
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
