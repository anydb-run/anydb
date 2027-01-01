//! Startup bootstrap gate and structured-error cold-start retry loop.

use core::cell::Cell;
use std::rc::Rc;

use anydb_admin_proto as base_admin_uds;
use anydb_admin_proto::ADMIN_CHALLENGE_NONCE_LEN;
use anydb_net::Shutdown;
use hio_exec::{Either, select};
use hio_sync::Notify;

use crate::error::{Error, Result};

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

/// Constant-time verification of a raw `recover-root` HMAC-SHA256 node-key signature.
pub fn verify_recover_signature(
  node_key: &[u8],
  nonce: &[u8; ADMIN_CHALLENGE_NONCE_LEN],
  ts_ms: u64,
  admin_user: &str,
  new_password: &str,
  signature: &[u8; 32],
) -> Result<bool> {
  base_admin_uds::verify_recover_signature(
    node_key,
    nonce,
    ts_ms,
    admin_user,
    new_password,
    signature,
  )
  .map_err(|err| Error::Invalid(err.to_string()))
}

/// Shared single-core readiness gate blocking public protocol listeners until initialized.
#[derive(Clone, Default)]
pub struct BootGate {
  ready: Rc<Cell<bool>>,
  notify: Rc<Notify>,
  #[cfg(any(
    feature = "role-kv",
    feature = "role-sql",
    feature = "role-s3",
    feature = "role-worker",
    feature = "role-cron",
    feature = "dns",
    feature = "mail_send"
  ))]
  local_init_inflight: Rc<Cell<usize>>,
}

impl BootGate {
  /// Creates a readiness gate initialized to `ready`.
  #[must_use]
  pub fn new(ready: bool) -> Self {
    Self {
      ready: Rc::new(Cell::new(ready)),
      notify: Rc::new(Notify::new()),
      #[cfg(any(
        feature = "role-kv",
        feature = "role-sql",
        feature = "role-s3",
        feature = "role-worker",
        feature = "role-cron",
        feature = "dns",
        feature = "mail_send"
      ))]
      local_init_inflight: Rc::new(Cell::new(0)),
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

#[cfg(any(
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-cron",
  feature = "dns",
  feature = "mail_send"
))]
pub(super) mod tenant_boot {
  #[cfg(feature = "mail_send")]
  use core::str;
  use core::{cell::Cell, future::Future, result::Result as CoreResult, time::Duration};
  use std::{
    env::{self, VarError},
    path::Path,
    rc::Rc,
    time::Instant,
  };

  use anydb_admin_proto::clean_node_private_key;
  #[cfg(feature = "mail_send")]
  use anydb_mail_core::MailPlane;
  use anydb_net::Shutdown;
  #[cfg(feature = "role-sql")]
  use anydb_pg_engine::PgEngineAdapter;
  use anydb_spi_kv::{KvErr, KvStore};
  #[cfg(feature = "mail_send")]
  use anydb_spi_obj::ObjStore;
  #[cfg(feature = "role-sql")]
  use anydb_spi_tenant::EngineAdapterSpi;
  use anydb_spi_tenant::{
    ApiTokenIssueReq, CAP_CLUSTER_ADMIN, CAP_TENANT_ADMIN, CapMask, TenantErr,
  };
  use anydb_spi_type::{EngineMask, PrincipalId, TenantId};
  use anydb_tenant::{
    BootstrapCredential, BootstrapRootOutcome, Error as TenantError, TenantPlane,
  };
  use hio_ctrl::ExpBackoff;
  use hio_exec::{Deadline, Either, cold_pin, select, sleep, timeout_at, try_spawn_local_in};

  #[cfg(feature = "mail_send")]
  use super::AdminMailInitCfg;
  use super::BootGate;
  #[cfg(feature = "mail_send")]
  use crate::service::init_root_mail_base;
  use crate::{
    error::{Error, Result},
    server::sched::BACKGROUND_GROUP,
  };

  const BOOTSTRAP_WAIT_TIMEOUT: Duration = Duration::from_secs(45);
  const BOOTSTRAP_RETRY_INIT: Duration = Duration::from_millis(50);
  const BOOTSTRAP_RETRY_MAX: Duration = Duration::from_millis(500);
  const BOOTSTRAP_TIMEOUT_MSG: &str =
    "startup bootstrap timed out waiting for transient cluster state";

  /// RAII guard tracking an in-flight local UDS `init` request so the poll watcher
  /// waits until the response frame is written before opening the boot gate.
  pub(in super::super) struct LocalInitGuard {
    inflight: Rc<Cell<usize>>,
  }

  impl Drop for LocalInitGuard {
    fn drop(&mut self) {
      self.inflight.set(self.inflight.get().saturating_sub(1));
    }
  }

  impl BootGate {
    /// Marks a local UDS `init` request as in-flight until the returned guard drops.
    #[must_use]
    pub(in super::super) fn begin_local_init(&self) -> LocalInitGuard {
      self
        .local_init_inflight
        .set(self.local_init_inflight.get().saturating_add(1));
      LocalInitGuard {
        inflight: Rc::clone(&self.local_init_inflight),
      }
    }

    /// Returns whether a local UDS `init` request is currently running or flushing its response.
    #[must_use]
    pub(in super::super) fn is_local_init_inflight(&self) -> bool {
      self.local_init_inflight.get() > 0
    }
  }

  /// Builds the retry-budget timeout error, keeping `timed out` plus the last transient cause.
  fn timeout_err(last_err: Option<&Error>) -> Error {
    match last_err {
      Some(err) => Error::Server(format!("{BOOTSTRAP_TIMEOUT_MSG}: {err}")),
      None => Error::Server(String::from(BOOTSTRAP_TIMEOUT_MSG)),
    }
  }

  pub(in super::super) trait PostInitHook {
    fn validate(&self) -> Result<()>;
    /// Returns `Ok(true)` when this call created or verified missing root state,
    /// and `Ok(false)` when nothing needed initialization.
    fn run(&self, now_ms: u64) -> impl Future<Output = Result<bool>>;
  }

  #[derive(Clone, Copy)]
  pub(in super::super) struct NoPostInit;

  impl PostInitHook for NoPostInit {
    fn validate(&self) -> Result<()> {
      Ok(())
    }

    async fn run(&self, _now_ms: u64) -> Result<bool> {
      Ok(false)
    }
  }

  #[cfg(feature = "mail_send")]
  #[derive(Clone)]
  pub(in super::super) struct MailPostInit<B, O> {
    pub(in super::super) backend: B,
    pub(in super::super) cfg: AdminMailInitCfg<O>,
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

    async fn run(&self, now_ms: u64) -> Result<bool> {
      let base = self
        .cfg
        .root_base
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
      match (&self.cfg.obj, base) {
        (Some(obj), Some(base_domain)) => {
          let plane = MailPlane::new(self.backend.clone(), obj.clone())
            .map_err(|err| Error::Invalid(format!("mail plane init failed: {err}")))?;
          let existing = plane
            .cname_base_by_name(TenantId::ROOT, base_domain)
            .await
            .map_err(|err| Error::Invalid(format!("root mail base lookup failed: {err}")))?;
          if existing.is_some_and(|rec| rec.ns_verified) {
            return Ok(false);
          }
          init_root_mail_base(self.backend.clone(), obj.clone(), base_domain, now_ms).await?;
          Ok(true)
        }
        (None, Some(_)) if self.cfg.mail_enabled => Err(Error::Invalid(String::from(
          "mail root base initialization requires a configured ObjStore backend",
        ))),
        (None, Some(_)) | (_, None) => Ok(false),
      }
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
    try_spawn_local_in(
      BACKGROUND_GROUP,
      cold_pin(move || async move {
        loop {
          if gate.is_ready() || s.hit() {
            break;
          }
          if !gate.is_local_init_inflight() {
            match p.is_bootstrap_completed().await {
              Ok(true) => {
                if !gate.is_local_init_inflight() {
                  gate.mark_ready();
                  break;
                }
              }
              Ok(false) => {}
              Err(err) => {
                log::debug!("anydbd: bootstrap poll check failed: {err}");
              }
            }
          }
          if matches!(
            select(s.wait(), sleep(Duration::from_millis(50))).await,
            Either::Left(())
          ) {
            break;
          }
        }
      }),
    )
    .map(|_| ())
    .map_err(|err| Error::Server(format!("failed to spawn bootstrap watcher: {err}")))
  }

  #[inline]
  pub(super) fn is_transient_tenant_err(err: &TenantError) -> bool {
    match err {
      TenantError::Kv(kv) => {
        kv.is_retryable() || matches!(kv, KvErr::LockTimeout | KvErr::KeyLocked)
      }
      TenantError::Spi(TenantErr::Timeout | TenantErr::Unavailable(_)) => true,
      _ => false,
    }
  }

  pub(in super::super) enum InitOutcome {
    Initialized(String),
    AlreadyInitialized,
    Failed(String),
  }

  enum InitStepErr {
    Transient(String),
    Fatal(String),
  }

  /// Formats issued root credentials as comma-separated `engine=access_key` entries.
  fn format_bootstrap_credentials(credentials: &[BootstrapCredential]) -> String {
    let mut out = String::new();
    for cred in credentials {
      if !out.is_empty() {
        out.push_str(", ");
      }
      out.push_str(cred.engine_id.as_str().unwrap_or("unknown"));
      out.push('=');
      out.push_str(&cred.access_key);
    }
    out
  }

  /// Encodes a raw PostgreSQL password into its `SCRAM-SHA-256` verifier bytes.
  #[cfg(feature = "role-sql")]
  pub(in super::super) fn encode_pg_verifier(password: &[u8]) -> CoreResult<Vec<u8>, String> {
    PgEngineAdapter::encode_credential(1, password)
      .map(|payload| payload.bytes)
      .map_err(|err| format!("pg credential encode failed: {err}"))
  }

  enum BootstrapOutcomeErr {
    #[cfg(feature = "role-sql")]
    Encode(String),
    Tenant(TenantError),
  }

  /// Bootstraps root with a `SCRAM-SHA-256` PG verifier when `role-sql` is enabled.
  async fn bootstrap_root_for_runtime<B: KvStore + Clone>(
    plane: &TenantPlane<B>,
    admin_user: &str,
    password: &[u8],
    mask: EngineMask,
  ) -> CoreResult<BootstrapRootOutcome, BootstrapOutcomeErr> {
    #[cfg(feature = "role-sql")]
    {
      let pg_verifier = encode_pg_verifier(password).map_err(BootstrapOutcomeErr::Encode)?;
      plane
        .bootstrap_root_with_pg_verifier(admin_user, 1, password, &pg_verifier, mask)
        .await
        .map_err(BootstrapOutcomeErr::Tenant)
    }
    #[cfg(not(feature = "role-sql"))]
    {
      plane
        .bootstrap_root_with_credentials(admin_user, 1, password, mask)
        .await
        .map_err(BootstrapOutcomeErr::Tenant)
    }
  }

  async fn try_init_once<B: KvStore + Clone>(
    plane: &TenantPlane<B>,
    admin_user: &str,
    password: &[u8],
    mask: EngineMask,
  ) -> CoreResult<InitOutcome, InitStepErr> {
    match plane.is_bootstrap_completed().await {
      Ok(true) => Ok(InitOutcome::AlreadyInitialized),
      Ok(false) => match bootstrap_root_for_runtime(plane, admin_user, password, mask).await {
        Ok(outcome) => Ok(InitOutcome::Initialized(format!(
          "initialized root admin `{admin_user}` with credentials {}",
          format_bootstrap_credentials(&outcome.credentials)
        ))),
        #[cfg(feature = "role-sql")]
        Err(BootstrapOutcomeErr::Encode(err)) => Err(InitStepErr::Fatal(err)),
        Err(BootstrapOutcomeErr::Tenant(TenantError::Conflict)) => {
          match plane.is_bootstrap_completed().await {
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
          }
        }
        Err(BootstrapOutcomeErr::Tenant(err)) if is_transient_tenant_err(&err) => {
          Err(InitStepErr::Transient(format!("bootstrap failed: {err}")))
        }
        Err(BootstrapOutcomeErr::Tenant(err)) => {
          Err(InitStepErr::Fatal(format!("bootstrap failed: {err}")))
        }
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
  pub(in super::super) async fn init_cluster_bounded<B: KvStore + Clone>(
    plane: &TenantPlane<B>,
    admin_user: &str,
    password: &[u8],
    mask: EngineMask,
    budget: Duration,
  ) -> InitOutcome {
    let deadline_at = Instant::now() + budget;
    let deadline = Deadline::Instant(deadline_at);
    let mut backoff = ExpBackoff::from_duration(BOOTSTRAP_RETRY_INIT, BOOTSTRAP_RETRY_MAX).state();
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
      sleep(backoff.next_equal_jitter().min(rem)).await;
    }
  }

  /// Issues a root API token with bounded exponential backoff under `budget`.
  pub(in super::super) async fn issue_root_api_token_bounded<B: KvStore + Clone>(
    plane: &TenantPlane<B>,
    engine_mask: EngineMask,
    label: &str,
    budget: Duration,
  ) -> CoreResult<String, String> {
    let caller_principal_id =
      PrincipalId::new(1).ok_or_else(|| String::from("root principal identifier is invalid"))?;
    let cap_mask = CapMask::from_raw(CAP_CLUSTER_ADMIN | CAP_TENANT_ADMIN);
    let deadline_at = Instant::now() + budget;
    let deadline = Deadline::Instant(deadline_at);
    let mut backoff = ExpBackoff::from_duration(BOOTSTRAP_RETRY_INIT, BOOTSTRAP_RETRY_MAX).state();
    let mut last_err: Option<String> = None;

    loop {
      let attempt = plane.issue_api_token(ApiTokenIssueReq {
        tenant_id: TenantId::ROOT,
        caller_principal_id,
        caller_scope: None,
        caller_engine_mask: None,
        caller_resource_id: None,
        principal_id: Some(caller_principal_id),
        label,
        engine_mask,
        cap_mask,
        resource_id: None,
        expires_ms: None,
      });
      match timeout_at(deadline, attempt).await {
        Err(_elapsed) => {
          return Err(last_err.unwrap_or_else(|| {
            String::from("root api token issuance timed out waiting for transient cluster state")
          }));
        }
        Ok(Ok(issued)) => return Ok(issued.token),
        Ok(Err(err)) if is_transient_tenant_err(&err) => {
          last_err = Some(err.to_string());
        }
        Ok(Err(err)) => return Err(err.to_string()),
      }

      let rem = deadline_at.saturating_duration_since(Instant::now());
      if rem.is_zero() {
        return Err(last_err.unwrap_or_else(|| {
          String::from("root api token issuance timed out waiting for transient cluster state")
        }));
      }
      sleep(backoff.next_equal_jitter().min(rem)).await;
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
        Self::Check(err) | Self::Recheck(err) | Self::Bootstrap(err) => {
          is_transient_tenant_err(err)
        }
        Self::InvalidEnv(_) => false,
      }
    }

    fn into_srv_err(self) -> Error {
      match self {
        Self::Check(err) => Error::Server(format!("bootstrap check failed: {err}")),
        Self::Recheck(err) => Error::Server(format!("bootstrap recheck failed: {err}")),
        Self::Bootstrap(err) => {
          Error::Server(format!("env-driven startup bootstrap failed: {err}"))
        }
        Self::InvalidEnv(msg) => Error::Invalid(msg),
      }
    }
  }

  fn warn_lingering_init_env() {
    for var in ["ANYDB_INIT_PASSWORD", "ANYDB_INIT_ADMIN_PASSWORD"] {
      if matches!(env::var(var), Ok(ref val) if !val.is_empty()) {
        log::warn!(
          "anydbd: cluster already bootstrapped; ignoring lingering plaintext `{var}` env var"
        );
      }
    }
    for var in [
      "ANYDB_INIT_PASSWORD_FILE",
      "ANYDB_INIT_USER",
      "ANYDB_INIT_ADMIN_USER",
    ] {
      if matches!(env::var(var), Ok(ref val) if !val.is_empty()) {
        log::warn!("anydbd: cluster already bootstrapped; ignoring lingering `{var}` env var");
      }
    }
  }

  fn read_opt_utf8_env(name: &str) -> CoreResult<Option<String>, BootstrapErr> {
    match env::var(name) {
      Ok(val) => Ok((!val.is_empty()).then_some(val)),
      Err(VarError::NotPresent) => Ok(None),
      Err(VarError::NotUnicode(_)) => Err(BootstrapErr::InvalidEnv(format!(
        "{name} must be valid UTF-8"
      ))),
    }
  }

  async fn resolve_init_env() -> CoreResult<Option<(String, String)>, BootstrapErr> {
    let pass = if let Some(file_path) = read_opt_utf8_env("ANYDB_INIT_PASSWORD_FILE")? {
      let raw = hio_fs::read(&hio::current_driver(), Path::new(&file_path))
        .await
        .map_err(|err| {
          BootstrapErr::InvalidEnv(format!(
            "ANYDB_INIT_PASSWORD_FILE `{file_path}` read failed: {err}"
          ))
        })?;
      let mut text = String::from_utf8(raw).map_err(|_| {
        BootstrapErr::InvalidEnv(format!(
          "ANYDB_INIT_PASSWORD_FILE `{file_path}` must contain valid UTF-8"
        ))
      })?;
      if text.trim().is_empty() {
        return Err(BootstrapErr::InvalidEnv(format!(
          "ANYDB_INIT_PASSWORD_FILE `{file_path}` is empty"
        )));
      }
      // Only line endings are file delimiters. Other whitespace belongs to the password.
      text.truncate(text.trim_end_matches(['\r', '\n']).len());
      text
    } else if let Some(val) = read_opt_utf8_env("ANYDB_INIT_PASSWORD")? {
      val
    } else if let Some(val) = read_opt_utf8_env("ANYDB_INIT_ADMIN_PASSWORD")? {
      val
    } else {
      return Ok(None);
    };
    let user = read_opt_utf8_env("ANYDB_INIT_USER")?
      .or(read_opt_utf8_env("ANYDB_INIT_ADMIN_USER")?)
      .unwrap_or_else(|| String::from("root"));
    Ok(Some((user, pass)))
  }

  async fn ensure_startup_bootstrap_inner<B: KvStore + Clone>(
    plane: &TenantPlane<B>,
  ) -> CoreResult<bool, BootstrapErr> {
    if plane
      .is_bootstrap_completed()
      .await
      .map_err(BootstrapErr::Check)?
    {
      warn_lingering_init_env();
      return Ok(true);
    }
    let Some((user, pass)) = resolve_init_env().await? else {
      return Ok(false);
    };
    match bootstrap_root_for_runtime(plane, &user, pass.as_bytes(), EngineMask::ALL).await {
      Ok(_) => Ok(true),
      #[cfg(feature = "role-sql")]
      Err(BootstrapOutcomeErr::Encode(msg)) => Err(BootstrapErr::InvalidEnv(msg)),
      Err(BootstrapOutcomeErr::Tenant(TenantError::Conflict)) => plane
        .is_bootstrap_completed()
        .await
        .map_err(BootstrapErr::Recheck),
      Err(BootstrapOutcomeErr::Tenant(err)) => Err(BootstrapErr::Bootstrap(err)),
    }
  }

  /// Evaluates `bootstrap_completed` and optionally auto-bootstraps via environment variables.
  pub async fn ensure_startup_bootstrap<B: KvStore + Clone>(
    plane: &TenantPlane<B>,
  ) -> Result<bool> {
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
    // Keep bootstrap and all of its retries in a single cold frame for both server modes.
    cold_pin(|| ensure_startup_bootstrap_wait_with(plane, multi_node, BOOTSTRAP_WAIT_TIMEOUT, stop))
      .await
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
    let mut backoff = ExpBackoff::from_duration(BOOTSTRAP_RETRY_INIT, BOOTSTRAP_RETRY_MAX).state();
    let mut last_err: Option<Error> = None;

    loop {
      let attempt = select(
        stop.wait(),
        timeout_at(deadline, ensure_startup_bootstrap_inner(plane)),
      )
      .await;
      match attempt {
        Either::Left(()) => {
          return Err(last_err.unwrap_or(Error::Stopped));
        }
        Either::Right(Err(_elapsed)) => return Err(timeout_err(last_err.as_ref())),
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
        return Err(timeout_err(last_err.as_ref()));
      }
      let step = backoff.next_equal_jitter().min(rem);
      if matches!(select(stop.wait(), sleep(step)).await, Either::Left(())) {
        return Err(last_err.unwrap_or(Error::Stopped));
      }
    }
  }

  pub(in super::super) async fn load_node_private_key(path: &Path) -> Result<Vec<u8>> {
    #[cfg(unix)]
    {
      let stat = hio_fs::metadata(&*hio::current_driver(), path)
        .await
        .map_err(|err| {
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
    let raw = hio_fs::read(&hio::current_driver(), path)
      .await
      .map_err(|err| {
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
}
