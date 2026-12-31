//! Cooperative `s3.*` credential control-plane plugin backend driven on `SqlTxn`.

mod plugin;

use core::{cell::RefCell, fmt, future::Future, pin::Pin, result::Result as CoreResult};
use std::rc::Rc;

use anydb_base::now_ms;
use anydb_plugin_core::PluginRegistry;
use anydb_rel_sys::GrantRow;
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{RelCatalog, RelRow};
use anydb_spi_tenant::{CAP_TENANT_ADMIN, TenantPlaneSpi};
use anydb_spi_type::{DatabaseId, PrincipalId, SchemaId, TenantId};
use anydb_store::KvRelEngine;
pub(crate) use plugin::{S3ControlPlugin, s3_func_arg_names};

use super::{mail::active_eval_key, session_replay::SessionReplayMap};
use crate::{Error, Result, engine::EngineCtx};

/// Boxed future returned by [`S3CredBridge`] credential operations.
type S3CredFut<'a> = Pin<Box<dyn Future<Output = S3Result<String>> + 'a>>;

/// Shared, replaceable S3 credential bridge slot.
type S3CredBridgeSlot = Rc<RefCell<Option<Rc<dyn S3CredBridge>>>>;

/// Structured diagnostic error returned by cooperative `s3.*` operations.
#[derive(Debug, Clone)]
pub struct S3SqlErr {
  /// PostgreSQL SQLSTATE reported to the caller.
  pub sqlstate: &'static str,
  /// Secret-free diagnostic message.
  pub message: Box<str>,
}

impl S3SqlErr {
  /// Builds one structured S3 control-plane diagnostic.
  pub fn new(sqlstate: &'static str, message: impl Into<Box<str>>) -> Self {
    Self {
      sqlstate,
      message: message.into(),
    }
  }

  fn async_pending() -> Self {
    Self::new("XXS01", "s3 async operation staged for refill")
  }

  fn denied() -> Self {
    Self::new(
      "42501",
      "permission denied: CAP_TENANT_ADMIN required for s3 operations",
    )
  }

  fn unavailable() -> Self {
    Self::new(
      "0A000",
      "s3 credential operations are unavailable: S3 feature is not enabled",
    )
  }
}

/// Result of one cooperative `s3.*` operation.
pub type S3Result<T> = CoreResult<T, S3SqlErr>;

/// Request payload for issuing one scoped S3 credential.
pub struct S3ScopedKeyReq<'a> {
  /// Bucket the credential is limited to.
  pub bucket: &'a str,
  /// Required object key prefix.
  pub key_prefix: &'a str,
  /// Secret bound to the credential; never logged or serialized.
  pub secret: &'a str,
  /// Non-empty subset of S3 capability bits.
  pub cap_mask: u64,
  /// Maximum payload bytes for write operations.
  pub max_object_bytes: u64,
  /// Lifetime in seconds.
  pub ttl_secs: u64,
}

/// Lightweight `!Send` bridge from `s3.*` SQL operations to the S3 gateway
/// credential provisioning APIs.
///
/// Every method returns a serialized JSON payload that must never contain the
/// caller supplied secret or any stored verifier bytes.
pub trait S3CredBridge {
  /// Issues a long-lived S3 credential for `principal_id`.
  fn create_key<'a>(
    &'a self,
    tenant_id: TenantId,
    caller_principal_id: PrincipalId,
    principal_id: u64,
    secret: &'a str,
  ) -> S3CredFut<'a>;

  /// Issues a time-limited, bucket-scoped S3 credential for the caller.
  fn create_scoped_key<'a>(
    &'a self,
    tenant_id: TenantId,
    caller_principal_id: PrincipalId,
    req: S3ScopedKeyReq<'a>,
  ) -> S3CredFut<'a>;

  /// Revokes the caller tenant's S3 credential identified by `access_key`.
  fn revoke_key<'a>(
    &'a self,
    tenant_id: TenantId,
    caller_principal_id: PrincipalId,
    access_key: &'a str,
  ) -> S3CredFut<'a>;
}

/// One staged `s3.*` control-plane operation.
pub(crate) enum S3Op {
  Create {
    tenant_id: TenantId,
    db_id: DatabaseId,
    caller_principal_id: PrincipalId,
    principal_id: u64,
    secret: String,
  },
  CreateScoped {
    tenant_id: TenantId,
    db_id: DatabaseId,
    caller_principal_id: PrincipalId,
    bucket: String,
    key_prefix: String,
    secret: String,
    cap_mask: u64,
    max_object_bytes: u64,
    ttl_secs: u64,
  },
  Revoke {
    tenant_id: TenantId,
    db_id: DatabaseId,
    caller_principal_id: PrincipalId,
    access_key: String,
  },
}

impl fmt::Debug for S3Op {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Create {
        tenant_id,
        caller_principal_id,
        principal_id,
        ..
      } => f
        .debug_struct("Create")
        .field("tenant_id", tenant_id)
        .field("caller_principal_id", caller_principal_id)
        .field("principal_id", principal_id)
        .finish_non_exhaustive(),
      Self::CreateScoped {
        tenant_id,
        caller_principal_id,
        bucket,
        key_prefix,
        cap_mask,
        max_object_bytes,
        ttl_secs,
        ..
      } => f
        .debug_struct("CreateScoped")
        .field("tenant_id", tenant_id)
        .field("caller_principal_id", caller_principal_id)
        .field("bucket", bucket)
        .field("key_prefix", key_prefix)
        .field("cap_mask", cap_mask)
        .field("max_object_bytes", max_object_bytes)
        .field("ttl_secs", ttl_secs)
        .finish_non_exhaustive(),
      Self::Revoke {
        tenant_id,
        caller_principal_id,
        access_key,
        ..
      } => f
        .debug_struct("Revoke")
        .field("tenant_id", tenant_id)
        .field("caller_principal_id", caller_principal_id)
        .field("access_key", access_key)
        .finish_non_exhaustive(),
    }
  }
}

impl S3Op {
  fn caller(&self) -> (TenantId, DatabaseId, PrincipalId) {
    match self {
      Self::Create {
        tenant_id,
        db_id,
        caller_principal_id,
        ..
      }
      | Self::CreateScoped {
        tenant_id,
        db_id,
        caller_principal_id,
        ..
      }
      | Self::Revoke {
        tenant_id,
        db_id,
        caller_principal_id,
        ..
      } => (*tenant_id, *db_id, *caller_principal_id),
    }
  }
}

/// Cooperative evaluation hooks bridging [`super::SequenceEvalGuard`] and [`EngineS3`].
pub(crate) trait S3EvalHooks {
  fn begin_eval(&self, key: u64);
  fn finish_eval(&self, key: u64);
}

/// Per-core synchronous backend of the built-in `anydb_s3` control-plane plugin.
pub(crate) struct EngineS3<B: KvStore> {
  rel_catalog: KvRelEngine<B>,
  states: SessionReplayMap<S3Op, S3Result<String>>,
  bridge: S3CredBridgeSlot,
}

impl<B: KvStore + Clone + 'static> Clone for EngineS3<B> {
  fn clone(&self) -> Self {
    Self {
      rel_catalog: self.rel_catalog.clone(),
      states: self.states.clone(),
      bridge: Rc::clone(&self.bridge),
    }
  }
}

impl<B: KvStore + Clone + 'static> EngineS3<B> {
  /// Builds a per-core S3 credential backend over the static relational catalog.
  pub(crate) fn new(rel_catalog: KvRelEngine<B>) -> Self {
    Self {
      rel_catalog,
      states: SessionReplayMap::new(),
      bridge: Rc::new(RefCell::new(None)),
    }
  }

  /// Mounts or clears the bridge used by `s3.*` operations.
  pub(crate) fn set_bridge(&self, bridge: Option<Rc<dyn S3CredBridge>>) {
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

  /// Executes all staged S3 operations for `key` against the mounted bridge.
  pub(crate) async fn refill_pending(&self, key: u64) {
    self
      .states
      .refill_bridge(key, &self.bridge, |op, bridge| self.eval_op(op, bridge))
      .await;
  }

  async fn eval_op(&self, op: S3Op, bridge: Option<Rc<dyn S3CredBridge>>) -> S3Result<String> {
    let (tenant_id, db_id, caller) = op.caller();
    self.require_tenant_admin(tenant_id, db_id, caller).await?;
    let Some(bridge) = bridge else {
      return Err(S3SqlErr::unavailable());
    };
    match op {
      S3Op::Create {
        principal_id,
        secret,
        ..
      } => {
        bridge
          .create_key(tenant_id, caller, principal_id, &secret)
          .await
      }
      S3Op::CreateScoped {
        bucket,
        key_prefix,
        secret,
        cap_mask,
        max_object_bytes,
        ttl_secs,
        ..
      } => {
        let req = S3ScopedKeyReq {
          bucket: &bucket,
          key_prefix: &key_prefix,
          secret: &secret,
          cap_mask,
          max_object_bytes,
          ttl_secs,
        };
        bridge.create_scoped_key(tenant_id, caller, req).await
      }
      S3Op::Revoke { access_key, .. } => bridge.revoke_key(tenant_id, caller, &access_key).await,
    }
  }

  async fn require_tenant_admin(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    principal_id: PrincipalId,
  ) -> S3Result<()> {
    if self.rel_catalog.static_schema(GrantRow::TABLE).is_none() {
      return Err(S3SqlErr::denied());
    }
    let txn = self
      .rel_catalog
      .begin(tenant_id, db_id, SchemaId::new(0), GrantRow::TABLE)
      .await
      .map_err(|err| S3SqlErr::new("XX000", err.to_string()))?;
    let now = now_ms();
    let allowed = GrantRow::lookup(&txn, tenant_id.get(), None, principal_id.get())
      .await
      .map_err(|err| S3SqlErr::new("XX000", err.to_string()))?
      .is_some_and(|grant| {
        grant.expires_ms.is_none_or(|exp| exp > now) && (grant.cap_mask & CAP_TENANT_ADMIN) != 0
      });
    if allowed {
      Ok(())
    } else {
      Err(S3SqlErr::denied())
    }
  }

  /// Replays or stages one S3 operation in the active session frame.
  pub(crate) fn stage_or_replay(&self, op: S3Op) -> S3Result<String> {
    let key = active_eval_key();
    if key == 0 {
      return Err(S3SqlErr::new(
        "XX000",
        "s3 operation invoked outside an active session scope",
      ));
    }
    self
      .states
      .replay_or_stage_with(key, op, |op, _| op, Clone::clone)
      .unwrap_or_else(|| Err(S3SqlErr::async_pending()))
  }
}

impl<B: KvStore + Clone + 'static> S3EvalHooks for EngineS3<B> {
  fn begin_eval(&self, key: u64) {
    Self::begin_eval(self, key);
  }

  fn finish_eval(&self, key: u64) {
    Self::finish_eval(self, key);
  }
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> EngineCtx<B, P> {
  /// Mounts or clears the per-core bridge used by `s3.*` control functions.
  pub fn set_s3_cred_bridge(&self, bridge: Option<Rc<dyn S3CredBridge>>) {
    self.s3.set_bridge(bridge);
  }
}

/// Registers and preinstalls the built-in `anydb_s3` extension in `reg`.
pub(crate) fn register_plugin<B: KvStore + Clone + 'static>(
  reg: &mut PluginRegistry,
  s3: &EngineS3<B>,
) -> Result<()> {
  reg.register_builtin(S3ControlPlugin::from_backend(s3.clone()));
  reg
    .install_preinstalled("anydb_s3")
    .map_err(|err| Error::Config(Box::new(err.to_string())))?;
  Ok(())
}
