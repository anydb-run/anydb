//! Cooperative `anydb.trigger_emit` and `anydb.trigger_replay` plugin backend.

mod plugin;

use core::{cell::RefCell, fmt, future::Future, pin::Pin, result::Result as CoreResult};
use std::rc::Rc;

use anydb_plugin_core::PluginRegistry;
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::{TenantPlaneSpi, TriggerCtx};
use anydb_spi_type::{DatabaseId, EngineId, PrincipalId, TenantId};
use anydb_store::KvRelEngine;
pub(crate) use plugin::{TriggerControlPlugin, trigger_func_arg_names};

use super::{
  control_gate::tenant_admin_allowed, mail::active_eval_key, session_replay::SessionReplayMap,
};
use crate::{Error, Result, engine::EngineCtx};

/// Boxed future returned by [`TriggerBridge`] control-plane operations.
pub type TriggerFut<'a> = Pin<Box<dyn Future<Output = TriggerResult<String>> + 'a>>;

/// Shared, replaceable trigger bridge slot.
type TriggerBridgeSlot = Rc<RefCell<Option<Rc<dyn TriggerBridge>>>>;

/// Structured diagnostic error returned by cooperative `anydb.trigger_*` operations.
#[derive(Debug, Clone)]
pub struct TriggerSqlErr {
  /// PostgreSQL SQLSTATE reported to the caller.
  pub sqlstate: &'static str,
  /// Secret-free diagnostic message.
  pub message: Box<str>,
}

impl TriggerSqlErr {
  /// Builds one structured trigger control-plane diagnostic.
  pub fn new(sqlstate: &'static str, message: impl Into<Box<str>>) -> Self {
    Self {
      sqlstate,
      message: message.into(),
    }
  }

  fn async_pending() -> Self {
    Self::new("XXS01", "trigger control operation staged for refill")
  }

  fn denied() -> Self {
    Self::new(
      "42501",
      "permission denied: CAP_TENANT_ADMIN required for trigger operations",
    )
  }

  fn unavailable() -> Self {
    Self::new(
      "0A000",
      "trigger operations are unavailable: trigger bridge is not mounted",
    )
  }
}

/// Result of one cooperative `anydb.trigger_*` operation.
pub type TriggerResult<T> = CoreResult<T, TriggerSqlErr>;

/// Owned request emitted by `anydb.trigger_emit`.
pub struct TriggerEmitReq<'a> {
  /// Owning tenant of the emitted event.
  pub tenant_id: TenantId,
  /// Authenticated principal invoking the SQL function.
  pub caller_principal_id: PrincipalId,
  /// Originating engine of the event.
  pub engine_id: EngineId,
  /// Canonical source path of the event.
  pub source_path: &'a str,
  /// Short event kind of the event.
  pub event_kind: &'a str,
  /// Canonical JSON payload bytes of the event.
  pub payload: &'a [u8],
  /// Causal trigger context enforcing loop-depth protection.
  pub trigger_ctx: TriggerCtx,
}

/// Owned request emitted by `anydb.trigger_replay`.
pub struct TriggerReplayReq {
  /// Owning tenant of the replayed dead letter.
  pub tenant_id: TenantId,
  /// Authenticated principal invoking the SQL function.
  pub caller_principal_id: PrincipalId,
  /// Dead-letter row identifier to replay.
  pub error_id: u64,
}

/// Owned request emitted by `anydb.trigger_rule_set`.
pub struct TriggerRuleSetReq<'a> {
  /// Rule identifier to insert or update.
  pub rule_id: u64,
  /// Visibility scope (`0` = self-only, `1` = subtree).
  pub scope: u8,
  /// Bitmask of subscribed engines.
  pub engine_mask: u64,
  /// Canonical source path prefix filter.
  pub source_prefix: &'a str,
  /// Bitmask of subscribed event kinds.
  pub event_mask: u64,
  /// Target worker function path.
  pub target_path: &'a str,
  /// Maximum causal hop depth.
  pub max_depth: u8,
  /// Invocation timeout in milliseconds.
  pub timeout_ms: u32,
  /// Maximum delivery attempts before terminal failure.
  pub max_attempts: u32,
  /// Base exponential backoff delay in milliseconds.
  pub base_backoff_ms: u64,
  /// Enabled flag.
  pub enabled: bool,
  /// Marks alert rules that suppress recursive error rows.
  pub is_alert_rule: bool,
}

/// Owned trigger rule request stored in a staged trigger operation.
pub(crate) struct TriggerRuleSetOwned {
  pub(crate) rule_id: u64,
  pub(crate) scope: u8,
  pub(crate) engine_mask: u64,
  pub(crate) source_prefix: String,
  pub(crate) event_mask: u64,
  pub(crate) target_path: String,
  pub(crate) max_depth: u8,
  pub(crate) timeout_ms: u32,
  pub(crate) max_attempts: u32,
  pub(crate) base_backoff_ms: u64,
  pub(crate) enabled: bool,
  pub(crate) is_alert_rule: bool,
}

/// Lightweight `!Send` bridge from `anydb.trigger_*` SQL functions to the
/// shared trigger control-plane execution core.
pub trait TriggerBridge {
  /// Stages one tenant-scoped event under the caller's trigger context.
  fn emit_event<'a>(&'a self, req: TriggerEmitReq<'a>) -> TriggerFut<'a>;
  /// Replays one tenant-scoped `trigger_error` row into the outbox.
  fn replay_error<'a>(&'a self, req: TriggerReplayReq) -> TriggerFut<'a>;
  /// Inserts or updates one tenant-scoped trigger rule.
  fn set_rule<'a>(
    &'a self,
    tenant_id: TenantId,
    caller_principal_id: PrincipalId,
    req: TriggerRuleSetReq<'a>,
  ) -> TriggerFut<'a>;
  /// Removes one tenant-scoped trigger rule.
  fn rm_rule<'a>(
    &'a self,
    tenant_id: TenantId,
    caller_principal_id: PrincipalId,
    rule_id: u64,
  ) -> TriggerFut<'a>;
}

/// One staged trigger control-plane operation.
pub(crate) enum TriggerOp {
  Emit {
    tenant_id: TenantId,
    db_id: DatabaseId,
    caller_principal_id: PrincipalId,
    engine_id: EngineId,
    source_path: String,
    event_kind: String,
    payload: Vec<u8>,
    trigger_ctx: TriggerCtx,
  },
  Replay {
    tenant_id: TenantId,
    db_id: DatabaseId,
    caller_principal_id: PrincipalId,
    error_id: u64,
  },
  SetRule {
    tenant_id: TenantId,
    db_id: DatabaseId,
    caller_principal_id: PrincipalId,
    rule: TriggerRuleSetOwned,
  },
  RmRule {
    tenant_id: TenantId,
    db_id: DatabaseId,
    caller_principal_id: PrincipalId,
    rule_id: u64,
  },
}

impl fmt::Debug for TriggerOp {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Emit {
        tenant_id,
        caller_principal_id,
        engine_id,
        source_path,
        event_kind,
        trigger_ctx,
        ..
      } => f
        .debug_struct("Emit")
        .field("tenant_id", tenant_id)
        .field("caller_principal_id", caller_principal_id)
        .field("engine_id", engine_id)
        .field("source_path", source_path)
        .field("event_kind", event_kind)
        .field("hop_depth", &trigger_ctx.hop_depth)
        .finish_non_exhaustive(),
      Self::Replay {
        tenant_id,
        caller_principal_id,
        error_id,
        ..
      } => f
        .debug_struct("Replay")
        .field("tenant_id", tenant_id)
        .field("caller_principal_id", caller_principal_id)
        .field("error_id", error_id)
        .finish_non_exhaustive(),
      Self::SetRule {
        tenant_id,
        caller_principal_id,
        rule,
        ..
      } => f
        .debug_struct("SetRule")
        .field("tenant_id", tenant_id)
        .field("caller_principal_id", caller_principal_id)
        .field("rule_id", &rule.rule_id)
        .field("scope", &rule.scope)
        .finish_non_exhaustive(),
      Self::RmRule {
        tenant_id,
        caller_principal_id,
        rule_id,
        ..
      } => f
        .debug_struct("RmRule")
        .field("tenant_id", tenant_id)
        .field("caller_principal_id", caller_principal_id)
        .field("rule_id", rule_id)
        .finish_non_exhaustive(),
    }
  }
}

impl TriggerOp {
  fn caller(&self) -> (TenantId, DatabaseId, PrincipalId) {
    match self {
      Self::Emit {
        tenant_id,
        db_id,
        caller_principal_id,
        ..
      }
      | Self::Replay {
        tenant_id,
        db_id,
        caller_principal_id,
        ..
      }
      | Self::SetRule {
        tenant_id,
        db_id,
        caller_principal_id,
        ..
      }
      | Self::RmRule {
        tenant_id,
        db_id,
        caller_principal_id,
        ..
      } => (*tenant_id, *db_id, *caller_principal_id),
    }
  }

  fn with_ctx(self, ctx: TriggerCtx) -> Self {
    match self {
      Self::Emit {
        tenant_id,
        db_id,
        caller_principal_id,
        engine_id,
        source_path,
        event_kind,
        payload,
        ..
      } => Self::Emit {
        tenant_id,
        db_id,
        caller_principal_id,
        engine_id,
        source_path,
        event_kind,
        payload,
        trigger_ctx: ctx,
      },
      Self::Replay {
        tenant_id,
        db_id,
        caller_principal_id,
        error_id,
      } => Self::Replay {
        tenant_id,
        db_id,
        caller_principal_id,
        error_id,
      },
      Self::SetRule {
        tenant_id,
        db_id,
        caller_principal_id,
        rule,
      } => Self::SetRule {
        tenant_id,
        db_id,
        caller_principal_id,
        rule,
      },
      Self::RmRule {
        tenant_id,
        db_id,
        caller_principal_id,
        rule_id,
      } => Self::RmRule {
        tenant_id,
        db_id,
        caller_principal_id,
        rule_id,
      },
    }
  }
}

/// Cooperative evaluation hooks bridging [`super::SequenceEvalGuard`] and [`EngineTrigger`].
pub(crate) trait TriggerEvalHooks {
  fn begin_eval(&self, key: u64);
  fn finish_eval(&self, key: u64);
}

/// Per-core synchronous backend of the built-in `anydb_trigger` SQL plugin.
pub(crate) struct EngineTrigger<B: KvStore> {
  rel_catalog: KvRelEngine<B>,
  states: SessionReplayMap<TriggerOp, TriggerResult<String>, TriggerCtx>,
  bridge: TriggerBridgeSlot,
}

impl<B: KvStore + Clone + 'static> Clone for EngineTrigger<B> {
  fn clone(&self) -> Self {
    Self {
      rel_catalog: self.rel_catalog.clone(),
      states: self.states.clone(),
      bridge: Rc::clone(&self.bridge),
    }
  }
}

impl<B: KvStore + Clone + 'static> EngineTrigger<B> {
  /// Builds a per-core trigger backend over the static relational catalog.
  pub(crate) fn new(rel_catalog: KvRelEngine<B>) -> Self {
    Self {
      rel_catalog,
      states: SessionReplayMap::new(),
      bridge: Rc::new(RefCell::new(None)),
    }
  }

  /// Mounts or clears the bridge used by `anydb.trigger_*`.
  pub(crate) fn set_bridge(&self, bridge: Option<Rc<dyn TriggerBridge>>) {
    *self.bridge.borrow_mut() = bridge;
  }

  /// Records the causal trigger context of session `key`.
  pub(crate) fn set_session_ctx(&self, key: u64, ctx: TriggerCtx) {
    self.states.set_extra(key, ctx);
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

  /// Ends the current evaluation frame for `key` and clears idle state.
  pub(crate) fn finish_eval(&self, key: u64) {
    self.states.finish_eval(key);
  }

  /// Drops all retained state for session `key`.
  pub(crate) fn clear_session(&self, key: u64) {
    self.states.clear_session(key);
  }

  /// Executes all staged trigger operations for `key` against the mounted bridge.
  pub(crate) async fn refill_pending(&self, key: u64) {
    self
      .states
      .refill_bridge(key, &self.bridge, |op, bridge| self.eval_op(op, bridge))
      .await;
  }

  async fn eval_op(
    &self,
    op: TriggerOp,
    bridge: Option<Rc<dyn TriggerBridge>>,
  ) -> TriggerResult<String> {
    let (tenant_id, db_id, caller) = op.caller();
    self.require_tenant_admin(tenant_id, db_id, caller).await?;
    let Some(bridge) = bridge else {
      return Err(TriggerSqlErr::unavailable());
    };
    match op {
      TriggerOp::Emit {
        tenant_id,
        caller_principal_id,
        engine_id,
        source_path,
        event_kind,
        payload,
        trigger_ctx,
        ..
      } => {
        bridge
          .emit_event(TriggerEmitReq {
            tenant_id,
            caller_principal_id,
            engine_id,
            source_path: &source_path,
            event_kind: &event_kind,
            payload: &payload,
            trigger_ctx,
          })
          .await
      }
      TriggerOp::Replay {
        tenant_id,
        caller_principal_id,
        error_id,
        ..
      } => {
        bridge
          .replay_error(TriggerReplayReq {
            tenant_id,
            caller_principal_id,
            error_id,
          })
          .await
      }
      TriggerOp::SetRule {
        tenant_id,
        caller_principal_id,
        rule,
        ..
      } => {
        bridge
          .set_rule(
            tenant_id,
            caller_principal_id,
            TriggerRuleSetReq {
              rule_id: rule.rule_id,
              scope: rule.scope,
              engine_mask: rule.engine_mask,
              source_prefix: &rule.source_prefix,
              event_mask: rule.event_mask,
              target_path: &rule.target_path,
              max_depth: rule.max_depth,
              timeout_ms: rule.timeout_ms,
              max_attempts: rule.max_attempts,
              base_backoff_ms: rule.base_backoff_ms,
              enabled: rule.enabled,
              is_alert_rule: rule.is_alert_rule,
            },
          )
          .await
      }
      TriggerOp::RmRule {
        tenant_id,
        caller_principal_id,
        rule_id,
        ..
      } => {
        bridge
          .rm_rule(tenant_id, caller_principal_id, rule_id)
          .await
      }
    }
  }

  async fn require_tenant_admin(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    principal_id: PrincipalId,
  ) -> TriggerResult<()> {
    match tenant_admin_allowed(&self.rel_catalog, tenant_id, db_id, principal_id).await {
      Ok(true) => Ok(()),
      Ok(false) => Err(TriggerSqlErr::denied()),
      Err(err) => Err(TriggerSqlErr::new("XX000", err)),
    }
  }

  /// Replays or stages one trigger operation in the active session frame.
  pub(crate) fn stage_or_replay(&self, op: TriggerOp) -> TriggerResult<String> {
    let key = active_eval_key();
    if key == 0 {
      return Err(TriggerSqlErr::new(
        "XX000",
        "anydb.trigger_* invoked outside an active session scope",
      ));
    }
    self
      .states
      .replay_or_stage_with(key, op, |op, ctx| op.with_ctx(*ctx), Clone::clone)
      .unwrap_or_else(|| Err(TriggerSqlErr::async_pending()))
  }
}

impl<B: KvStore + Clone + 'static> TriggerEvalHooks for EngineTrigger<B> {
  fn begin_eval(&self, key: u64) {
    Self::begin_eval(self, key);
  }

  fn finish_eval(&self, key: u64) {
    Self::finish_eval(self, key);
  }
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> EngineCtx<B, P> {
  /// Mounts or clears the per-core bridge used by `anydb.trigger_*`.
  pub fn set_trigger_bridge(&self, bridge: Option<Rc<dyn TriggerBridge>>) {
    self.trigger.set_bridge(bridge);
  }
}

/// Registers and preinstalls the built-in `anydb_trigger` SQL extension in `reg`.
pub(crate) fn register_plugin<B: KvStore + Clone + 'static>(
  reg: &mut PluginRegistry,
  trigger: &EngineTrigger<B>,
) -> Result<()> {
  reg.register_builtin(TriggerControlPlugin::from_backend(trigger.clone()));
  reg
    .install_preinstalled("anydb_trigger")
    .map_err(|err| Error::Config(Box::new(err.to_string())))?;
  Ok(())
}
