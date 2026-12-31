//! Cooperative `anydb.tls_cert_set` control-plane plugin backend driven on `SqlTxn`.

mod plugin;

use core::{cell::RefCell, fmt, future::Future, pin::Pin, result::Result as CoreResult};
use std::rc::Rc;

use anydb_plugin_core::PluginRegistry;
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::TenantPlaneSpi;
use anydb_spi_type::{DatabaseId, PrincipalId, TenantId};
use anydb_store::KvRelEngine;
pub(crate) use plugin::{TlsCertControlPlugin, tls_func_arg_names};

use super::{
  control_gate::tenant_admin_allowed, mail::active_eval_key, session_replay::SessionReplayMap,
};
use crate::{Error, Result, engine::EngineCtx};

/// Boxed future returned by [`TlsCertBridge`] certificate operations.
pub type TlsCertFut<'a> = Pin<Box<dyn Future<Output = TlsCertResult<String>> + 'a>>;

/// Shared, replaceable TLS certificate bridge slot.
type TlsCertBridgeSlot = Rc<RefCell<Option<Rc<dyn TlsCertBridge>>>>;

/// Structured diagnostic error returned by cooperative `anydb.tls_cert_set` operations.
#[derive(Debug, Clone)]
pub struct TlsCertSqlErr {
  /// PostgreSQL SQLSTATE reported to the caller.
  pub sqlstate: &'static str,
  /// Secret-free diagnostic message.
  pub message: Box<str>,
}

impl TlsCertSqlErr {
  /// Builds one structured TLS certificate diagnostic.
  pub fn new(sqlstate: &'static str, message: impl Into<Box<str>>) -> Self {
    Self {
      sqlstate,
      message: message.into(),
    }
  }

  fn async_pending() -> Self {
    Self::new("XXS01", "anydb.tls_cert_set operation staged for refill")
  }

  fn denied() -> Self {
    Self::new(
      "42501",
      "permission denied: CAP_TENANT_ADMIN required for anydb.tls_cert_set",
    )
  }

  fn unavailable() -> Self {
    Self::new(
      "0A000",
      "anydb.tls_cert_set is unavailable: TLS cert bridge is not mounted",
    )
  }
}

/// Result of one cooperative `anydb.tls_cert_set` operation.
pub type TlsCertResult<T> = CoreResult<T, TlsCertSqlErr>;

/// Lightweight `!Send` bridge from `anydb.tls_cert_set` to the admin TLS
/// certificate upsert core.
///
/// Every implementation must validate certificate chains, validity windows and
/// key pairs before persisting and must never echo `key_pem` or stored ciphertext.
pub trait TlsCertBridge {
  /// Validates and upserts one certificate for `domain` under `tenant_id`.
  fn upsert_cert<'a>(
    &'a self,
    tenant_id: TenantId,
    caller_principal_id: PrincipalId,
    domain: &'a str,
    cert_pem: &'a str,
    key_pem: &'a str,
  ) -> TlsCertFut<'a>;
}

/// One staged TLS certificate control-plane operation.
pub(crate) enum TlsCertOp {
  Upsert {
    tenant_id: TenantId,
    db_id: DatabaseId,
    caller_principal_id: PrincipalId,
    domain: String,
    cert_pem: String,
    key_pem: String,
  },
}

impl fmt::Debug for TlsCertOp {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Upsert {
        tenant_id,
        caller_principal_id,
        domain,
        ..
      } => f
        .debug_struct("Upsert")
        .field("tenant_id", tenant_id)
        .field("caller_principal_id", caller_principal_id)
        .field("domain", domain)
        .finish_non_exhaustive(),
    }
  }
}

impl TlsCertOp {
  fn caller(&self) -> (TenantId, DatabaseId, PrincipalId) {
    match self {
      Self::Upsert {
        tenant_id,
        db_id,
        caller_principal_id,
        ..
      } => (*tenant_id, *db_id, *caller_principal_id),
    }
  }
}

/// Cooperative evaluation hooks bridging [`super::SequenceEvalGuard`] and [`EngineTlsCert`].
pub(crate) trait TlsCertEvalHooks {
  fn begin_eval(&self, key: u64);
  fn finish_eval(&self, key: u64);
}

/// Per-core synchronous backend of the built-in `anydb_tls` control-plane plugin.
pub(crate) struct EngineTlsCert<B: KvStore> {
  rel_catalog: KvRelEngine<B>,
  states: SessionReplayMap<TlsCertOp, TlsCertResult<String>>,
  bridge: TlsCertBridgeSlot,
}

impl<B: KvStore + Clone + 'static> Clone for EngineTlsCert<B> {
  fn clone(&self) -> Self {
    Self {
      rel_catalog: self.rel_catalog.clone(),
      states: self.states.clone(),
      bridge: Rc::clone(&self.bridge),
    }
  }
}

impl<B: KvStore + Clone + 'static> EngineTlsCert<B> {
  /// Builds a per-core TLS certificate backend over the static relational catalog.
  pub(crate) fn new(rel_catalog: KvRelEngine<B>) -> Self {
    Self {
      rel_catalog,
      states: SessionReplayMap::new(),
      bridge: Rc::new(RefCell::new(None)),
    }
  }

  /// Mounts or clears the bridge used by `anydb.tls_cert_set`.
  pub(crate) fn set_bridge(&self, bridge: Option<Rc<dyn TlsCertBridge>>) {
    *self.bridge.borrow_mut() = bridge;
  }

  /// Starts a retryable evaluation frame for `key`.
  pub(crate) fn begin_eval(&self, key: u64) {
    self.states.begin_eval(key);
  }

  /// Rewinds the replay cursor for `key` to the start of the active frame.
  pub(crate) fn reset_eval_cursor(&self, key: u64) {
    self.states.reset_eval_cursor(key);
  }

  /// Current replay cursor for `key`, or `0` when no session entry exists.
  pub(crate) fn cursor(&self, key: u64) -> usize {
    self.states.cursor(key)
  }

  /// Advances the replay cursor for `key` by `delta` slots.
  pub(crate) fn advance_cursor(&self, key: u64, delta: usize) {
    self.states.advance_cursor(key, delta);
  }

  /// Drops uncommitted replies from the active evaluation frame and rewinds the cursor.
  pub(crate) fn rollback_eval_cursor(&self, key: u64) {
    self.states.rollback_eval_cursor(key);
  }

  /// Ends the current evaluation frame for `key` and clears state when exiting the outer frame.
  pub(crate) fn finish_eval(&self, key: u64) {
    self.states.finish_eval(key);
  }

  /// Drops all retained state for session `key`.
  pub(crate) fn clear_session(&self, key: u64) {
    self.states.clear_session(key);
  }

  /// Executes all staged TLS operations for `key` against the mounted bridge.
  pub(crate) async fn refill_pending(&self, key: u64) {
    self
      .states
      .refill_bridge(key, &self.bridge, |op, bridge| self.eval_op(op, bridge))
      .await;
  }

  async fn eval_op(
    &self,
    op: TlsCertOp,
    bridge: Option<Rc<dyn TlsCertBridge>>,
  ) -> TlsCertResult<String> {
    let (tenant_id, db_id, caller) = op.caller();
    self.require_tenant_admin(tenant_id, db_id, caller).await?;
    let Some(bridge) = bridge else {
      return Err(TlsCertSqlErr::unavailable());
    };
    match op {
      TlsCertOp::Upsert {
        domain,
        cert_pem,
        key_pem,
        ..
      } => {
        bridge
          .upsert_cert(tenant_id, caller, &domain, &cert_pem, &key_pem)
          .await
      }
    }
  }

  async fn require_tenant_admin(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    principal_id: PrincipalId,
  ) -> TlsCertResult<()> {
    match tenant_admin_allowed(&self.rel_catalog, tenant_id, db_id, principal_id).await {
      Ok(true) => Ok(()),
      Ok(false) => Err(TlsCertSqlErr::denied()),
      Err(err) => Err(TlsCertSqlErr::new("XX000", err)),
    }
  }

  /// Replays or stages one TLS operation in the active session frame.
  pub(crate) fn stage_or_replay(&self, op: TlsCertOp) -> TlsCertResult<String> {
    let key = active_eval_key();
    if key == 0 {
      return Err(TlsCertSqlErr::new(
        "XX000",
        "anydb.tls_cert_set invoked outside an active session scope",
      ));
    }
    self
      .states
      .replay_or_stage_with(key, op, |op, _| op, Clone::clone)
      .unwrap_or_else(|| Err(TlsCertSqlErr::async_pending()))
  }
}

impl<B: KvStore + Clone + 'static> TlsCertEvalHooks for EngineTlsCert<B> {
  fn begin_eval(&self, key: u64) {
    Self::begin_eval(self, key);
  }

  fn finish_eval(&self, key: u64) {
    Self::finish_eval(self, key);
  }
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> EngineCtx<B, P> {
  /// Mounts or clears the per-core bridge used by `anydb.tls_cert_set`.
  pub fn set_tls_cert_bridge(&self, bridge: Option<Rc<dyn TlsCertBridge>>) {
    self.tls_cert.set_bridge(bridge);
  }
}

/// Registers and preinstalls the built-in `anydb_tls` extension in `reg`.
pub(crate) fn register_plugin<B: KvStore + Clone + 'static>(
  reg: &mut PluginRegistry,
  tls_cert: &EngineTlsCert<B>,
) -> Result<()> {
  reg.register_builtin(TlsCertControlPlugin::from_backend(tls_cert.clone()));
  reg
    .install_preinstalled("anydb_tls")
    .map_err(|err| Error::Config(Box::new(err.to_string())))?;
  Ok(())
}
