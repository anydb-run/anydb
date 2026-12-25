//! Startup bootstrap gate and structured-error cold-start retry loop.

use core::{cell::Cell, result::Result as CoreResult, time::Duration};
use std::{env, rc::Rc, time::Instant};

use anydb_net::Shutdown;
use anydb_spi_kv::{KvErr, KvStore};
use anydb_spi_tenant::Error as SpiError;
use anydb_spi_type::EngineMask;
use anydb_tenant::{Error as TenantError, TenantPlane};
use hio::{Either, select, time::sleep, try_spawn_local_in};
use hio_exec::{Deadline, timeout_at};
use hio_sync::Notify;

use super::BACKGROUND_GROUP;
use crate::error::{Error, Result};

const BOOTSTRAP_WAIT_TIMEOUT: Duration = Duration::from_secs(16);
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
    TenantError::Kv(kv) => matches!(
      kv,
      KvErr::NotOwner { .. }
        | KvErr::StaleEpoch { .. }
        | KvErr::Unavailable(_)
        | KvErr::LockTimeout
    ),
    TenantError::Spi(SpiError::Timeout) => true,
    _ => false,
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
