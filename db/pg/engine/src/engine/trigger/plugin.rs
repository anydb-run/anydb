//! Built-in `anydb_trigger` `PgPlugin` exposing `anydb.trigger_emit` and `anydb.trigger_replay`.

use std::borrow::Cow;

use anydb_base::JsonbDoc;
use anydb_rel_sys::{TriggerRuleRecord, validate_trigger_rule_row};
use anydb_spi_kv::KvStore;
use anydb_spi_plugin::{
  PgPlugin, PluginErr, PluginFuncDef as SpiPluginFuncDef, PluginHost, PluginManifest, PluginResult,
  PluginSetBuf, PluginVolatility,
};
use anydb_spi_tenant::TriggerCtx;
use anydb_spi_type::{DatabaseId, Datum, EngineId, OwnedDatum, PrincipalId, SqlType, TenantId};

use super::{EngineTrigger, TriggerOp, TriggerRuleSetOwned};
use crate::engine::control_gate::{datum_i64, jsonb_result};

const MANIFEST: PluginManifest = PluginManifest {
  name: Cow::Borrowed("anydb_trigger"),
  default_version: Cow::Borrowed("1.0"),
  comment: Cow::Borrowed("Trigger emit and replay control plane"),
  relocatable: false,
  superuser: false,
  schema: Some(Cow::Borrowed("anydb")),
  require_li: Cow::Borrowed(&[]),
  module_pathname: Some(Cow::Borrowed("$libdir/anydb_trigger")),
  feature_name: None,
};

const fn volatile_json(name: &'static str, arg_ty_li: &'static [SqlType]) -> SpiPluginFuncDef {
  SpiPluginFuncDef::static_scalar(name, arg_ty_li, SqlType::Jsonb)
    .with_volatility(PluginVolatility::Volatile)
    .with_strict(false)
}

/// All `anydb.trigger_*` control-plane SQL function overloads.
pub(crate) const TRIGGER_FUNC_LI: &[SpiPluginFuncDef] = &[
  volatile_json("trigger_emit", &[SqlType::Text, SqlType::Jsonb]),
  volatile_json("trigger_replay", &[SqlType::Int8]),
  volatile_json(
    "trigger_rule_set",
    &[
      SqlType::Int8,
      SqlType::Int4,
      SqlType::Int8,
      SqlType::Text,
      SqlType::Int8,
      SqlType::Text,
      SqlType::Int4,
      SqlType::Int4,
      SqlType::Int4,
      SqlType::Int8,
      SqlType::Bool,
      SqlType::Bool,
    ],
  ),
  volatile_json("trigger_rule_rm", &[SqlType::Int8]),
];

/// Declared parameter names for `anydb.trigger_*` functions supporting named notation.
pub(crate) fn trigger_func_arg_names(name: &str, arg_cnt: usize) -> Option<Vec<String>> {
  let slice: &[&str] = match (name.to_ascii_lowercase().as_str(), arg_cnt) {
    ("trigger_emit", 2) => &["event_path", "payload"],
    ("trigger_replay", 1) => &["error_id"],
    ("trigger_rule_set", 12) => &[
      "rule_id",
      "scope",
      "engine_mask",
      "source_prefix",
      "event_mask",
      "target_path",
      "max_depth",
      "timeout_ms",
      "max_attempts",
      "base_backoff_ms",
      "enabled",
      "is_alert_rule",
    ],
    ("trigger_rule_rm", 1) => &["rule_id"],
    _ => return None,
  };
  Some(slice.iter().map(|name| (*name).to_owned()).collect())
}

/// Built-in `anydb_trigger` control-plane extension plugin.
pub(crate) struct TriggerControlPlugin<B: KvStore> {
  backend: EngineTrigger<B>,
}

impl<B: KvStore + Clone + 'static> Clone for TriggerControlPlugin<B> {
  fn clone(&self) -> Self {
    Self {
      backend: self.backend.clone(),
    }
  }
}

impl<B: KvStore + Clone + 'static> TriggerControlPlugin<B> {
  pub(crate) fn from_backend(backend: EngineTrigger<B>) -> Self {
    Self { backend }
  }

  fn dispatch(&self, op: TriggerOp) -> PluginResult<OwnedDatum> {
    jsonb_result(self.backend.stage_or_replay(op), |err| {
      (err.sqlstate, err.message)
    })
  }
}

impl<B: KvStore + Clone + 'static> PgPlugin for TriggerControlPlugin<B> {
  fn manifest(&self) -> &PluginManifest {
    &MANIFEST
  }

  fn func_li(&self) -> &[SpiPluginFuncDef] {
    TRIGGER_FUNC_LI
  }

  fn invoke_scalar<H: PluginHost + ?Sized>(
    &self,
    name: &str,
    arg_li: &[Datum<'_>],
    host: &mut H,
  ) -> PluginResult<OwnedDatum> {
    let tenant_id = host.tenant_id();
    let db_id = host.db_id();
    let Some(caller_principal_id) = host.session_principal_id().and_then(PrincipalId::new) else {
      return Err(PluginErr::diag(
        "42501",
        "authenticated session principal is unavailable",
      ));
    };
    let op = match name.to_ascii_lowercase().as_str() {
      "trigger_emit" => parse_emit(arg_li, tenant_id, db_id, caller_principal_id)?,
      "trigger_replay" => parse_replay(arg_li, tenant_id, db_id, caller_principal_id)?,
      "trigger_rule_set" => parse_rule_set(arg_li, tenant_id, db_id, caller_principal_id)?,
      "trigger_rule_rm" => parse_rule_rm(arg_li, tenant_id, db_id, caller_principal_id)?,
      _ => {
        return Err(PluginErr::diag(
          "42883",
          format!("anydb function `{name}` is not implemented"),
        ));
      }
    };
    self.dispatch(op)
  }

  fn invoke_set<H: PluginHost + ?Sized>(
    &self,
    name: &str,
    _arg_li: &[Datum<'_>],
    _host: &mut H,
    _out: &mut PluginSetBuf,
  ) -> PluginResult<()> {
    Err(PluginErr::diag(
      "42883",
      format!("anydb function `{name}` is not set-returning"),
    ))
  }
}

fn invalid_param(msg: impl Into<Box<str>>) -> PluginErr {
  PluginErr::diag("22023", msg)
}

fn req_text(datum: Datum<'_>, label: &str) -> PluginResult<String> {
  match datum {
    Datum::Null => Err(invalid_param(format!("{label} cannot be NULL"))),
    Datum::Text(value) => Ok(value.to_owned()),
    _ => Err(invalid_param(format!("{label} must be text"))),
  }
}

fn req_jsonb_bytes(datum: Datum<'_>, label: &str) -> PluginResult<Vec<u8>> {
  match datum {
    Datum::Null => Ok(Vec::new()),
    Datum::Jsonb(raw) => {
      let doc = JsonbDoc::from_vec(raw.as_bytes().to_vec())
        .ok_or_else(|| invalid_param(format!("{label} must be valid jsonb")))?;
      Ok(doc.to_json_string().into_bytes())
    }
    _ => Err(invalid_param(format!("{label} must be jsonb"))),
  }
}

fn req_u64(datum: Datum<'_>, label: &str) -> PluginResult<u64> {
  let raw = datum_i64(datum).ok_or_else(|| invalid_param(format!("{label} must be bigint")))?;
  u64::try_from(raw).map_err(|_| invalid_param(format!("{label} must be non-negative")))
}

fn req_u32(datum: Datum<'_>, label: &str) -> PluginResult<u32> {
  let raw = datum_i64(datum).ok_or_else(|| invalid_param(format!("{label} must be integer")))?;
  u32::try_from(raw).map_err(|_| invalid_param(format!("{label} is out of range")))
}

fn req_u8(datum: Datum<'_>, label: &str) -> PluginResult<u8> {
  let raw = datum_i64(datum).ok_or_else(|| invalid_param(format!("{label} must be integer")))?;
  u8::try_from(raw).map_err(|_| invalid_param(format!("{label} is out of range")))
}

fn req_bool(datum: Datum<'_>, label: &str) -> PluginResult<bool> {
  match datum {
    Datum::Null => Err(invalid_param(format!("{label} cannot be NULL"))),
    Datum::Bool(value) => Ok(value),
    _ => Err(invalid_param(format!("{label} must be boolean"))),
  }
}

fn infer_engine_id(source_path: &str) -> EngineId {
  let prefix = source_path
    .split_once('/')
    .map_or(source_path, |(prefix, _)| prefix);
  match prefix {
    "pg" => EngineId::PG,
    "s3" => EngineId::S3,
    "mail" => EngineId::MAIL,
    "dns" => EngineId::DNS,
    "worker" => EngineId::WORKER,
    _ => EngineId::SYS,
  }
}

fn parse_event_path(raw: &str) -> PluginResult<(&str, &str)> {
  let (path, kind) = match raw.split_once('#') {
    Some((path, kind)) => {
      if kind.is_empty() {
        return Err(invalid_param("event_path event kind cannot be empty"));
      }
      (path, kind)
    }
    None => (raw, "emit"),
  };
  if path.is_empty()
    || path.split('/').any(str::is_empty)
    || path
      .bytes()
      .any(|byte| byte.is_ascii_control() || byte == b' ' || byte == b'?')
  {
    return Err(invalid_param("event_path must be a canonical source path"));
  }
  Ok((path, kind))
}

fn parse_emit(
  arg_li: &[Datum<'_>],
  tenant_id: TenantId,
  db_id: DatabaseId,
  caller_principal_id: PrincipalId,
) -> PluginResult<TriggerOp> {
  let [event_path, payload] = arg_li else {
    return Err(PluginErr::arity_mismatch(2, arg_li.len()));
  };
  let raw_path = req_text(*event_path, "event_path")?;
  let (source_path, event_kind) = parse_event_path(&raw_path)?;
  let engine_id = infer_engine_id(source_path);
  Ok(TriggerOp::Emit {
    tenant_id,
    db_id,
    caller_principal_id,
    engine_id,
    source_path: source_path.to_owned(),
    event_kind: event_kind.to_owned(),
    payload: req_jsonb_bytes(*payload, "payload")?,
    trigger_ctx: TriggerCtx::default(),
  })
}

fn parse_replay(
  arg_li: &[Datum<'_>],
  tenant_id: TenantId,
  db_id: DatabaseId,
  caller_principal_id: PrincipalId,
) -> PluginResult<TriggerOp> {
  let [error_id] = arg_li else {
    return Err(PluginErr::arity_mismatch(1, arg_li.len()));
  };
  let error_id = req_u64(*error_id, "error_id")?;
  if error_id == 0 {
    return Err(invalid_param("error_id must be non-zero"));
  }
  Ok(TriggerOp::Replay {
    tenant_id,
    db_id,
    caller_principal_id,
    error_id,
  })
}

fn parse_rule_set(
  arg_li: &[Datum<'_>],
  tenant_id: TenantId,
  db_id: DatabaseId,
  caller_principal_id: PrincipalId,
) -> PluginResult<TriggerOp> {
  let [
    rule_id,
    scope,
    engine_mask,
    source_prefix,
    event_mask,
    target_path,
    max_depth,
    timeout_ms,
    max_attempts,
    base_backoff_ms,
    enabled,
    is_alert_rule,
  ] = arg_li
  else {
    return Err(PluginErr::arity_mismatch(12, arg_li.len()));
  };
  let rule_id = req_u64(*rule_id, "rule_id")?;
  let scope = req_u8(*scope, "scope")?;
  if scope > 1 {
    return Err(invalid_param("scope must be 0 or 1"));
  }
  let engine_mask = req_u64(*engine_mask, "engine_mask")?;
  let source_prefix = req_text(*source_prefix, "source_prefix")?;
  let event_mask = req_u64(*event_mask, "event_mask")?;
  let target_path = req_text(*target_path, "target_path")?;
  let max_depth = req_u8(*max_depth, "max_depth")?;
  let timeout_ms = req_u32(*timeout_ms, "timeout_ms")?;
  let max_attempts = req_u32(*max_attempts, "max_attempts")?;
  let base_backoff_ms = req_u64(*base_backoff_ms, "base_backoff_ms")?;
  let enabled = req_bool(*enabled, "enabled")?;
  let is_alert_rule = req_bool(*is_alert_rule, "is_alert_rule")?;
  let record = TriggerRuleRecord {
    rule_id,
    tenant_id: tenant_id.get(),
    scope,
    engine_mask,
    source_prefix: source_prefix.clone(),
    event_mask,
    target_path: target_path.clone(),
    max_depth,
    timeout_ms,
    max_attempts,
    base_backoff_ms,
    enabled,
    created_ms: 0,
    is_alert_rule,
  };
  validate_trigger_rule_row(&record)
    .map_err(|err| invalid_param(format!("invalid trigger rule: {err}")))?;
  Ok(TriggerOp::SetRule {
    tenant_id,
    db_id,
    caller_principal_id,
    rule: TriggerRuleSetOwned {
      rule_id,
      scope,
      engine_mask,
      source_prefix,
      event_mask,
      target_path,
      max_depth,
      timeout_ms,
      max_attempts,
      base_backoff_ms,
      enabled,
      is_alert_rule,
    },
  })
}

fn parse_rule_rm(
  arg_li: &[Datum<'_>],
  tenant_id: TenantId,
  db_id: DatabaseId,
  caller_principal_id: PrincipalId,
) -> PluginResult<TriggerOp> {
  let [rule_id] = arg_li else {
    return Err(PluginErr::arity_mismatch(1, arg_li.len()));
  };
  let rule_id = req_u64(*rule_id, "rule_id")?;
  if rule_id == 0 {
    return Err(invalid_param("rule_id must be non-zero"));
  }
  Ok(TriggerOp::RmRule {
    tenant_id,
    db_id,
    caller_principal_id,
    rule_id,
  })
}
