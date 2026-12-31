//! Synchronous `auth.*` control-plane plugin backend driven cooperatively on `SqlTxn`.

mod plugin;

use core::{fmt::Write as _, result::Result as CoreResult};
use std::rc::Rc;

use anydb_plugin_core::PluginRegistry;
use anydb_spi_tenant::{
  ApiTokenInfo, ApiTokenIssueReq, ApiTokenIssued, ApiTokenListReq, ApiTokenRevokeReq, CapMask,
  TenantErr, TenantPlaneSpi, ValkeyOp,
};
use anydb_spi_type::{EngineMask, PrincipalId, ResourceId, TenantId};
use jsonb_doc::write_escaped_json_str;
pub(crate) use plugin::{AuthControlPlugin, auth_func_arg_names};

use super::session_replay::SessionReplayMap;
use crate::{Error, Result, engine::mail::active_eval_key};

/// Structured diagnostic error returned by cooperative `auth.*` operations.
#[derive(Debug, Clone)]
pub(crate) struct AuthSqlErr {
  pub(crate) sqlstate: &'static str,
  pub(crate) message: Box<str>,
}

impl AuthSqlErr {
  fn new(sqlstate: &'static str, message: impl Into<Box<str>>) -> Self {
    Self {
      sqlstate,
      message: message.into(),
    }
  }

  fn async_pending() -> Self {
    Self::new("XXS01", "auth async operation staged for refill")
  }

  pub(crate) fn into_engine_error(self) -> Error {
    Error::Runtime(Box::new(format!(
      "auth control-plane error [{}]: {}",
      self.sqlstate, self.message
    )))
  }

  fn from_tenant(err: TenantErr) -> Self {
    match err {
      TenantErr::PermissionDenied | TenantErr::GateBlocked => Self::new("42501", err.to_string()),
      TenantErr::InvalidArgument(_) | TenantErr::InvalidId(_) => {
        Self::new("22023", err.to_string())
      }
      TenantErr::InvalidCredential | TenantErr::InvalidRow(_) => {
        Self::new("28000", err.to_string())
      }
      TenantErr::NotFound => Self::new("42704", err.to_string()),
      TenantErr::Conflict => Self::new("23505", err.to_string()),
      other => Self::new("XX000", other.to_string()),
    }
  }
}

pub(crate) type AuthResult<T> = CoreResult<T, AuthSqlErr>;

/// Cooperative evaluation hooks bridging [`crate::engine::SequenceEvalGuard`] and [`EngineAuth`].
pub(crate) trait AuthEvalHooks {
  fn begin_eval(&self, key: u64);
  fn finish_eval(&self, key: u64);
}

#[derive(Debug, Clone)]
pub(crate) enum AuthOp {
  Valkey(TenantId, PrincipalId, ValkeyOp),
  Create {
    tenant_id: TenantId,
    caller_principal_id: PrincipalId,
    principal_id: Option<PrincipalId>,
    label: String,
    engine_mask: u64,
    cap_mask: u64,
    resource_id: Option<ResourceId>,
    expires_ms: Option<u64>,
  },
  List {
    tenant_id: TenantId,
    caller_principal_id: PrincipalId,
    principal_id: Option<PrincipalId>,
  },
  Revoke {
    tenant_id: TenantId,
    caller_principal_id: PrincipalId,
    credential_id: u64,
  },
}

/// Per-core synchronous backend of the built-in `anydb_auth` control-plane plugin.
pub(crate) struct EngineAuth<P: TenantPlaneSpi> {
  plane: Rc<P>,
  states: SessionReplayMap<AuthOp, AuthResult<String>>,
}

impl<P: TenantPlaneSpi> Clone for EngineAuth<P> {
  fn clone(&self) -> Self {
    Self {
      plane: Rc::clone(&self.plane),
      states: self.states.clone(),
    }
  }
}

impl<P: TenantPlaneSpi> EngineAuth<P> {
  /// Builds a per-core auth control backend backed by the tenant plane.
  pub(crate) fn new(plane: Rc<P>) -> Self {
    Self {
      plane,
      states: SessionReplayMap::new(),
    }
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

  /// Executes all staged auth operations for `key` against the tenant plane.
  pub(crate) async fn refill_pending(&self, key: u64) -> AuthResult<()> {
    let Some(pending) = self.states.take_pending(key) else {
      return Ok(());
    };
    let mut results = Vec::with_capacity(pending.len());
    for op in pending {
      let res = match op {
        AuthOp::Valkey(tenant, caller, op) => self
          .plane
          .valkey_control(tenant, caller, op)
          .await
          .map(|id| format!(r#"{{"resource_id":{}}}"#, id.get()))
          .map_err(AuthSqlErr::from_tenant),
        AuthOp::Create {
          tenant_id,
          caller_principal_id,
          principal_id,
          label,
          engine_mask,
          cap_mask,
          resource_id,
          expires_ms,
        } => self
          .plane
          .issue_api_token(ApiTokenIssueReq {
            tenant_id,
            caller_principal_id,
            caller_scope: None,
            caller_engine_mask: None,
            caller_resource_id: None,
            principal_id,
            label: &label,
            engine_mask: EngineMask::from_raw(engine_mask),
            cap_mask: CapMask::from_raw(cap_mask),
            resource_id,
            expires_ms,
          })
          .await
          .map(|issued| render_issued(&issued))
          .map_err(AuthSqlErr::from_tenant),
        AuthOp::List {
          tenant_id,
          caller_principal_id,
          principal_id,
        } => self
          .plane
          .list_api_tokens(ApiTokenListReq {
            tenant_id,
            caller_principal_id,
            caller_scope: None,
            caller_engine_mask: None,
            caller_resource_id: None,
            principal_id,
          })
          .await
          .map(|info_li| render_list(&info_li))
          .map_err(AuthSqlErr::from_tenant),
        AuthOp::Revoke {
          tenant_id,
          caller_principal_id,
          credential_id,
        } => self
          .plane
          .revoke_api_token(ApiTokenRevokeReq {
            tenant_id,
            caller_principal_id,
            caller_scope: None,
            caller_engine_mask: None,
            caller_resource_id: None,
            credential_id,
          })
          .await
          .map(render_revoked)
          .map_err(AuthSqlErr::from_tenant),
      };
      results.push(res);
    }
    self.states.push_replies(key, results);
    Ok(())
  }

  /// Replays or stages one auth operation in the active session frame.
  pub(crate) fn stage_or_replay(&self, op: AuthOp) -> AuthResult<String> {
    let key = active_eval_key();
    if key == 0 {
      return Err(AuthSqlErr::new(
        "XX000",
        "auth operation invoked outside an active session scope",
      ));
    }
    self
      .states
      .replay_or_stage_with(key, op, |op, _| op, Clone::clone)
      .unwrap_or_else(|| Err(AuthSqlErr::async_pending()))
  }
}

impl<P: TenantPlaneSpi> AuthEvalHooks for EngineAuth<P> {
  fn begin_eval(&self, key: u64) {
    Self::begin_eval(self, key);
  }

  fn finish_eval(&self, key: u64) {
    Self::finish_eval(self, key);
  }
}

/// Registers and preinstalls the built-in `anydb_auth` extension in `reg`.
pub(crate) fn register_plugin<P: TenantPlaneSpi + 'static>(
  reg: &mut PluginRegistry,
  auth: &EngineAuth<P>,
) -> Result<()> {
  reg.register_builtin(AuthControlPlugin::from_backend(auth.clone()));
  reg
    .install_preinstalled("anydb_auth")
    .map_err(|err| Error::Config(Box::new(err.to_string())))?;
  Ok(())
}

fn push_opt_u64(out: &mut String, name: &str, value: Option<u64>) {
  out.push('"');
  out.push_str(name);
  out.push_str("\":");
  match value {
    Some(value) => {
      let _ = write!(out, "{value}");
    }
    None => out.push_str("null"),
  }
}

fn render_issued(issued: &ApiTokenIssued) -> String {
  let mut out = String::with_capacity(256);
  out.push_str("{\"ok\":true,");
  let _ = write!(out, "\"credential_id\":{},", issued.credential_id);
  let _ = write!(
    out,
    "\"tenant_id\":{},\"principal_id\":{},",
    issued.tenant_id.get(),
    issued.principal_id.get()
  );
  out.push_str("\"label\":");
  write_escaped_json_str(&issued.label, &mut out);
  out.push(',');
  let _ = write!(
    out,
    "\"engine_mask\":{},\"cap_mask\":{},",
    issued.engine_mask.raw(),
    issued.cap_mask.raw()
  );
  push_opt_u64(
    &mut out,
    "resource_id",
    issued.resource_id.map(ResourceId::get),
  );
  out.push(',');
  let _ = write!(out, "\"created_ms\":{},", issued.created_ms);
  push_opt_u64(&mut out, "expires_ms", issued.expires_ms);
  out.push_str(",\"token\":");
  write_escaped_json_str(&issued.token, &mut out);
  out.push('}');
  out
}

fn render_info(out: &mut String, info: &ApiTokenInfo) {
  out.push_str("{\"credential_id\":");
  let _ = write!(out, "{}", info.credential_id);
  out.push_str(",\"tenant_id\":");
  let _ = write!(out, "{}", info.tenant_id.get());
  out.push_str(",\"principal_id\":");
  let _ = write!(out, "{}", info.principal_id.get());
  out.push_str(",\"label\":");
  write_escaped_json_str(&info.label, out);
  out.push_str(",\"engine_mask\":");
  let _ = write!(out, "{}", info.engine_mask.raw());
  out.push_str(",\"cap_mask\":");
  let _ = write!(out, "{}", info.cap_mask.raw());
  out.push(',');
  push_opt_u64(out, "resource_id", info.resource_id.map(ResourceId::get));
  out.push_str(",\"created_ms\":");
  let _ = write!(out, "{}", info.created_ms);
  out.push(',');
  push_opt_u64(out, "expires_ms", info.expires_ms);
  out.push(',');
  push_opt_u64(out, "last_used_ms", info.last_used_ms);
  out.push_str(",\"enabled\":");
  out.push_str(if info.enabled { "true" } else { "false" });
  out.push('}');
}

fn render_list(info_li: &[ApiTokenInfo]) -> String {
  let mut out = String::from("{\"ok\":true,\"tokens\":[");
  for (index, info) in info_li.iter().enumerate() {
    if index > 0 {
      out.push(',');
    }
    render_info(&mut out, info);
  }
  out.push_str("]}");
  out
}

fn render_revoked(revoked: bool) -> String {
  let mut out = String::from("{\"ok\":true,\"revoked\":");
  out.push_str(if revoked { "true" } else { "false" });
  out.push('}');
  out
}
