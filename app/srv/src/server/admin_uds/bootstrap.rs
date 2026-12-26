//! Startup bootstrap gate and structured-error cold-start retry loop.

#[cfg(feature = "role-kv")]
use core::cell::RefCell;
use core::{cell::Cell, result::Result as CoreResult, str, time::Duration};
use std::{env, path::Path, rc::Rc, time::Instant};
#[cfg(unix)]
use std::{
  fs,
  io::ErrorKind,
  os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt},
};

use anydb_base::admin_uds::clean_node_private_key;
use anydb_net::Shutdown;
use anydb_spi_kv::{KvErr, KvStore};
use anydb_spi_tenant::Error as SpiError;
use anydb_spi_type::EngineMask;
use anydb_tenant::{Error as TenantError, TenantPlane};
#[cfg(unix)]
use hio::uds::UnixStream;
use hio::{
  Either, IoError, current_net_core, fs as hio_fs, select, spawn_blocking, time::sleep,
  try_spawn_local_in, uds::UnixListener,
};
use hio_exec::{Deadline, timeout_at};
use hio_sync::Notify;

#[cfg(feature = "role-kv")]
use super::super::node_kv::NodeCacheCtrl;
use super::{AdminUdsResponse, BACKGROUND_GROUP};
use crate::error::{Error, Result};

const BOOTSTRAP_WAIT_TIMEOUT: Duration = Duration::from_secs(45);
const BOOTSTRAP_RETRY_INIT: Duration = Duration::from_millis(50);
const BOOTSTRAP_RETRY_MAX: Duration = Duration::from_millis(500);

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
      if matches!(
        select(stop.wait(), self.notify.notified()).await,
        Either::Left(())
      ) {
        return false;
      }
    }
    true
  }
}

/// Polls `plane.is_bootstrap_completed()` until another node finishes initialization, then marks `boot_gate` ready.
pub fn spawn_bootstrap_poll_watcher<B: KvStore + Clone + 'static>(
  plane: &Rc<TenantPlane<B>>,
  boot_gate: &BootGate,
  stop: &Shutdown,
) -> Result<()> {
  if boot_gate.is_ready() {
    return Ok(());
  }
  let p = Rc::clone(plane);
  let gate = boot_gate.clone();
  let s = stop.clone();
  try_spawn_local_in(BACKGROUND_GROUP, async move {
    loop {
      if gate.is_ready() || s.hit() {
        break;
      }
      match p.is_bootstrap_completed().await {
        Ok(true) => {
          gate.mark_ready();
          break;
        }
        Ok(false) => {}
        Err(err) => {
          log::debug!("anydbd: bootstrap poll check failed: {err}");
        }
      }
      if matches!(
        select(s.wait(), sleep(Duration::from_millis(50))).await,
        Either::Left(())
      ) {
        break;
      }
    }
  })
  .map(|_| ())
  .map_err(|err| Error::Server(format!("failed to spawn bootstrap watcher: {err}")))
}

#[inline]
pub(super) fn is_transient_tenant_err(err: &TenantError) -> bool {
  match err {
    TenantError::Kv(kv) => {
      kv.is_retryable()
        || matches!(kv, KvErr::LockTimeout)
        || matches!(
          kv,
          KvErr::Internal(msg)
            if msg.contains("not routable")
              || msg.contains("unroutable")
              || msg.contains("missing peer")
        )
    }
    TenantError::Spi(SpiError::Timeout) => true,
    _ => false,
  }
}

pub(super) enum InitOutcome {
  Initialized(String),
  AlreadyInitialized,
  Failed(String),
}

enum InitStepErr {
  Transient(String),
  Fatal(String),
}

async fn try_init_once<B: KvStore + Clone>(
  plane: &TenantPlane<B>,
  admin_user: &str,
  password: &[u8],
  mask: EngineMask,
) -> CoreResult<InitOutcome, InitStepErr> {
  match plane.is_bootstrap_completed().await {
    Ok(true) => Ok(InitOutcome::AlreadyInitialized),
    Ok(false) => match plane
      .bootstrap_root_atomic(admin_user, 1, password, mask)
      .await
    {
      Ok(_) => Ok(InitOutcome::Initialized(format!(
        "initialized root admin `{admin_user}`"
      ))),
      Err(TenantError::Conflict) => match plane.is_bootstrap_completed().await {
        Ok(true) => Ok(InitOutcome::AlreadyInitialized),
        Ok(false) => Err(InitStepErr::Fatal(String::from(
          "bootstrap failed: conflict",
        ))),
        Err(err) if is_transient_tenant_err(&err) => Err(InitStepErr::Transient(format!(
          "bootstrap status recheck failed: {err}"
        ))),
        Err(err) => Err(InitStepErr::Fatal(format!(
          "bootstrap status recheck failed: {err}"
        ))),
      },
      Err(err) if is_transient_tenant_err(&err) => {
        Err(InitStepErr::Transient(format!("bootstrap failed: {err}")))
      }
      Err(err) => Err(InitStepErr::Fatal(format!("bootstrap failed: {err}"))),
    },
    Err(err) if is_transient_tenant_err(&err) => Err(InitStepErr::Transient(format!(
      "bootstrap status check failed: {err}"
    ))),
    Err(err) => Err(InitStepErr::Fatal(format!(
      "bootstrap status check failed: {err}"
    ))),
  }
}

/// Runs UDS cluster initialization with bounded exponential backoff under `budget` (`RV29_01`).
pub(super) async fn init_cluster_bounded<B: KvStore + Clone>(
  plane: &TenantPlane<B>,
  admin_user: &str,
  password: &[u8],
  mask: EngineMask,
  budget: Duration,
) -> InitOutcome {
  let deadline_at = Instant::now() + budget;
  let deadline = Deadline::Instant(deadline_at);
  let mut backoff = BOOTSTRAP_RETRY_INIT;
  let mut last_err: Option<String> = None;

  loop {
    match timeout_at(deadline, try_init_once(plane, admin_user, password, mask)).await {
      Err(_elapsed) => {
        return InitOutcome::Failed(last_err.unwrap_or_else(|| {
          String::from("bootstrap timed out waiting for transient cluster state")
        }));
      }
      Ok(Ok(outcome)) => return outcome,
      Ok(Err(InitStepErr::Fatal(msg))) => return InitOutcome::Failed(msg),
      Ok(Err(InitStepErr::Transient(msg))) => {
        last_err = Some(msg);
      }
    }

    let rem = deadline_at.saturating_duration_since(Instant::now());
    if rem.is_zero() {
      return InitOutcome::Failed(last_err.unwrap_or_else(|| {
        String::from("bootstrap timed out waiting for transient cluster state")
      }));
    }
    sleep(backoff.min(rem)).await;
    backoff = backoff.saturating_mul(2).min(BOOTSTRAP_RETRY_MAX);
  }
}

enum BootstrapErr {
  Check(TenantError),
  Recheck(TenantError),
  Bootstrap(TenantError),
  InvalidEnv(String),
}

impl BootstrapErr {
  #[inline]
  fn is_retryable(&self) -> bool {
    match self {
      Self::Check(err) | Self::Recheck(err) | Self::Bootstrap(err) => is_transient_tenant_err(err),
      Self::InvalidEnv(_) => false,
    }
  }

  fn into_srv_err(self) -> Error {
    match self {
      Self::Check(err) => Error::Server(format!("bootstrap check failed: {err}")),
      Self::Recheck(err) => Error::Server(format!("bootstrap recheck failed: {err}")),
      Self::Bootstrap(err) => Error::Server(format!("env-driven startup bootstrap failed: {err}")),
      Self::InvalidEnv(msg) => Error::Invalid(msg),
    }
  }
}

async fn ensure_startup_bootstrap_inner<B: KvStore + Clone>(
  plane: &TenantPlane<B>,
) -> CoreResult<bool, BootstrapErr> {
  if plane
    .is_bootstrap_completed()
    .await
    .map_err(BootstrapErr::Check)?
  {
    return Ok(true);
  }
  let pass = match env::var("ANYDB_INIT_ADMIN_PASSWORD") {
    Ok(val) => val,
    Err(env::VarError::NotPresent) => return Ok(false),
    Err(env::VarError::NotUnicode(_)) => {
      return Err(BootstrapErr::InvalidEnv(String::from(
        "ANYDB_INIT_ADMIN_PASSWORD must be valid UTF-8",
      )));
    }
  };
  if pass.is_empty() {
    return Ok(false);
  }
  let raw_user = match env::var("ANYDB_INIT_ADMIN_USER") {
    Ok(val) => val,
    Err(env::VarError::NotPresent) => String::new(),
    Err(env::VarError::NotUnicode(_)) => {
      return Err(BootstrapErr::InvalidEnv(String::from(
        "ANYDB_INIT_ADMIN_USER must be valid UTF-8",
      )));
    }
  };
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
      .map_err(BootstrapErr::Recheck),
    Err(err) => Err(BootstrapErr::Bootstrap(err)),
  }
}

/// Evaluates `bootstrap_completed` and optionally auto-bootstraps via environment variables.
pub async fn ensure_startup_bootstrap<B: KvStore + Clone>(plane: &TenantPlane<B>) -> Result<bool> {
  ensure_startup_bootstrap_inner(plane)
    .await
    .map_err(BootstrapErr::into_srv_err)
}

/// Evaluates startup bootstrap while retrying transient shard-discovery unavailability on multi-node startup.
pub async fn ensure_startup_bootstrap_wait<B: KvStore + Clone>(
  plane: &TenantPlane<B>,
  multi_node: bool,
  stop: &Shutdown,
) -> Result<bool> {
  ensure_startup_bootstrap_wait_with(plane, multi_node, BOOTSTRAP_WAIT_TIMEOUT, stop).await
}

/// Evaluates startup bootstrap using a structured retry deadline and bounded exponential backoff.
pub async fn ensure_startup_bootstrap_wait_with<B: KvStore + Clone>(
  plane: &TenantPlane<B>,
  multi_node: bool,
  budget: Duration,
  stop: &Shutdown,
) -> Result<bool> {
  if !multi_node {
    return ensure_startup_bootstrap(plane).await;
  }
  let deadline_at = Instant::now() + budget;
  let deadline = Deadline::Instant(deadline_at);
  let mut backoff = BOOTSTRAP_RETRY_INIT;
  let mut last_err: Option<Error> = None;

  loop {
    let attempt = select(
      stop.wait(),
      timeout_at(deadline, ensure_startup_bootstrap_inner(plane)),
    )
    .await;
    match attempt {
      Either::Left(()) => {
        return Err(
          last_err.unwrap_or_else(|| Error::Server(String::from("bootstrap interrupted by stop"))),
        );
      }
      Either::Right(Err(_elapsed)) => {
        return Err(last_err.unwrap_or_else(|| {
          Error::Server(String::from(
            "startup bootstrap timed out waiting for transient cluster state",
          ))
        }));
      }
      Either::Right(Ok(Ok(ready))) => return Ok(ready),
      Either::Right(Ok(Err(err))) => {
        if !err.is_retryable() || stop.hit() {
          return Err(err.into_srv_err());
        }
        last_err = Some(err.into_srv_err());
      }
    }

    let rem = deadline_at.saturating_duration_since(Instant::now());
    if rem.is_zero() {
      return Err(last_err.unwrap_or_else(|| {
        Error::Server(String::from(
          "startup bootstrap timed out waiting for transient cluster state",
        ))
      }));
    }
    let step = backoff.min(rem);
    if matches!(select(stop.wait(), sleep(step)).await, Either::Left(())) {
      return Err(
        last_err.unwrap_or_else(|| Error::Server(String::from("bootstrap interrupted by stop"))),
      );
    }
    backoff = backoff.saturating_mul(2).min(BOOTSTRAP_RETRY_MAX);
  }
}

#[cfg(unix)]
pub(super) fn check_socket_mode_sync(path: &Path) -> Result<()> {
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
pub(super) async fn is_existing_unix_socket(path: &Path) -> Result<bool> {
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
pub(super) async fn enforce_socket_mode_async(path: &Path) -> Result<()> {
  let owned = path.to_path_buf();
  spawn_blocking(move || check_socket_mode_sync(&owned))
    .await
    .map_err(|err| Error::Server(format!("admin socket mode check failed: {err}")))?
}

#[cfg(not(unix))]
pub(super) async fn enforce_socket_mode_async(_path: &Path) -> Result<()> {
  Err(Error::Server(String::from(
    "local unix domain socket admin protocol requires a unix host",
  )))
}

#[cfg(unix)]
pub(super) async fn set_socket_mode_0600_async(path: &Path) -> Result<()> {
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

#[cfg(target_os = "linux")]
const MAX_UNIX_SOCKET_PATH_BYTES: usize = 107;
#[cfg(all(unix, not(target_os = "linux")))]
const MAX_UNIX_SOCKET_PATH_BYTES: usize = 103;

pub(super) async fn bind_0600_admin_uds(socket_path: &Path) -> Result<UnixListener> {
  #[cfg(unix)]
  {
    let raw_len = socket_path.as_os_str().as_encoded_bytes().len();
    if raw_len > MAX_UNIX_SOCKET_PATH_BYTES {
      return Err(Error::Invalid(format!(
        "admin uds path `{}` length {raw_len} exceeds sun_path limit {MAX_UNIX_SOCKET_PATH_BYTES}",
        socket_path.display()
      )));
    }
  }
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
  let bind_err = |err: IoError| {
    Error::Server(format!(
      "failed to bind admin uds `{}`: {err}",
      socket_path.display()
    ))
  };
  let listener = match UnixListener::bind(current_net_core(), socket_path) {
    Ok(listener) => listener,
    Err(err) => {
      #[cfg(unix)]
      if err.kind() == ErrorKind::AddrInUse && is_existing_unix_socket(socket_path).await? {
        match UnixStream::connect(current_net_core(), socket_path).await {
          Ok(probe) => {
            let _ = probe.close().await;
            return Err(bind_err(err));
          }
          Err(_) => {
            let _ = hio_fs::remove_file(socket_path).await;
            UnixListener::bind(current_net_core(), socket_path).map_err(bind_err)?
          }
        }
      } else {
        return Err(bind_err(err));
      }
      #[cfg(not(unix))]
      return Err(bind_err(err));
    }
  };
  #[cfg(unix)]
  if let Err(err) = set_socket_mode_0600_async(socket_path).await {
    let _ = hio_fs::remove_file(socket_path).await;
    return Err(err);
  }
  Ok(listener)
}

pub(super) async fn load_node_private_key(path: &Path) -> Result<Vec<u8>> {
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
  let Some(cleaned) = clean_node_private_key(raw) else {
    return Err(Error::Invalid(format!(
      "node private key `{}` is empty",
      path.display()
    )));
  };
  Ok(cleaned)
}

#[cfg(feature = "role-kv")]
thread_local! {
  static LOCAL_CACHE_CTRL: RefCell<Option<(u64, NodeCacheCtrl)>> = const { RefCell::new(None) };
  static LOCAL_CACHE_GEN: Cell<u64> = const { Cell::new(0) };
}

/// Drop guard unregistering the core-0 local cache control handle on shutdown (`SY1_33`).
#[cfg(feature = "role-kv")]
pub(crate) struct CacheCtrlRegGuard {
  gen_id: u64,
}

#[cfg(feature = "role-kv")]
impl Drop for CacheCtrlRegGuard {
  fn drop(&mut self) {
    LOCAL_CACHE_CTRL.with(|slot| {
      let mut guard = slot.borrow_mut();
      if matches!(guard.as_ref(), Some((id, _)) if *id == self.gen_id) {
        *guard = None;
      }
    });
  }
}

#[cfg(feature = "role-kv")]
pub(crate) fn register_local_cache_ctrl(ctrl: NodeCacheCtrl) -> CacheCtrlRegGuard {
  let gen_id = LOCAL_CACHE_GEN.with(|counter| {
    let next = counter.get().saturating_add(1);
    counter.set(next);
    next
  });
  LOCAL_CACHE_CTRL.with(|slot| {
    *slot.borrow_mut() = Some((gen_id, ctrl));
  });
  CacheCtrlRegGuard { gen_id }
}

#[cfg(feature = "role-kv")]
fn current_local_cache_ctrl() -> Option<NodeCacheCtrl> {
  LOCAL_CACHE_CTRL.with(|slot| slot.borrow().as_ref().map(|(_, ctrl)| ctrl.clone()))
}

#[cfg(feature = "role-kv")]
pub(super) async fn handle_cache_stats_req(cache_ctrl: Option<&NodeCacheCtrl>) -> AdminUdsResponse {
  let Some(ctrl) = cache_ctrl.cloned().or_else(current_local_cache_ctrl) else {
    return AdminUdsResponse {
      ok: false,
      message: String::from("kv cache control handle is unavailable on this node"),
    };
  };
  match ctrl.cache_stats().await {
    Ok(stats) => match sonic_rs::to_string(&stats) {
      Ok(message) => AdminUdsResponse { ok: true, message },
      Err(err) => AdminUdsResponse {
        ok: false,
        message: format!("cache stats encode failed: {err}"),
      },
    },
    Err(err) => AdminUdsResponse {
      ok: false,
      message: format!("cache stats failed: {err}"),
    },
  }
}

#[cfg(not(feature = "role-kv"))]
pub(super) async fn handle_cache_stats_req() -> AdminUdsResponse {
  AdminUdsResponse {
    ok: false,
    message: String::from("role-kv cache control is not enabled in this build"),
  }
}

#[cfg(feature = "role-kv")]
pub(super) async fn handle_cache_resize_req(
  cache_ctrl: Option<&NodeCacheCtrl>,
  mem_max_byte: u64,
) -> AdminUdsResponse {
  let Ok(limit) = usize::try_from(mem_max_byte) else {
    return AdminUdsResponse {
      ok: false,
      message: format!("mem_max_byte `{mem_max_byte}` overflows usize"),
    };
  };
  let Some(ctrl) = cache_ctrl.cloned().or_else(current_local_cache_ctrl) else {
    return AdminUdsResponse {
      ok: false,
      message: String::from("kv cache control handle is unavailable on this node"),
    };
  };
  match ctrl.set_mem_max_byte(limit).await {
    Ok(stats) => match sonic_rs::to_string(&stats) {
      Ok(message) => AdminUdsResponse { ok: true, message },
      Err(err) => AdminUdsResponse {
        ok: false,
        message: format!("cache stats encode failed: {err}"),
      },
    },
    Err(err) => AdminUdsResponse {
      ok: false,
      message: format!("cache resize failed: {err}"),
    },
  }
}

#[cfg(not(feature = "role-kv"))]
pub(super) async fn handle_cache_resize_req(_mem_max_byte: u64) -> AdminUdsResponse {
  AdminUdsResponse {
    ok: false,
    message: String::from("role-kv cache control is not enabled in this build"),
  }
}
