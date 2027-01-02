//! Built-in `anydb_auth` `PgPlugin` exposing `anydb.*` token control-plane SQL functions.

use std::borrow::Cow;

use anydb_spi_plugin::{
  PgPlugin, PluginErr, PluginFuncDef as SpiPluginFuncDef, PluginHost, PluginManifest, PluginResult,
  PluginSetBuf, PluginVolatility,
};
use anydb_spi_tenant::{TenantPlaneSpi, VALKEY_ALL, ValkeyOp};
use anydb_spi_type::{
  CredentialId, Datum, EngineId, OwnedDatum, PrincipalId, ResourceId, SqlType, TenantId,
};

use super::{AuthOp, EngineAuth};
use crate::engine::control_gate::{datum_i64, jsonb_result};

const MANIFEST: PluginManifest = PluginManifest {
  name: Cow::Borrowed("anydb_auth"),
  default_version: Cow::Borrowed("1.0"),
  comment: Cow::Borrowed("Unified adb1 API token control plane"),
  relocatable: false,
  superuser: false,
  schema: Some(Cow::Borrowed("anydb")),
  require_li: Cow::Borrowed(&[]),
  module_pathname: Some(Cow::Borrowed("$libdir/anydb_auth")),
  feature_name: None,
};

const fn volatile_json(name: &'static str, arg_ty_li: &'static [SqlType]) -> SpiPluginFuncDef {
  SpiPluginFuncDef::static_scalar(name, arg_ty_li, SqlType::Jsonb)
    .with_volatility(PluginVolatility::Volatile)
    .with_strict(false)
}

/// Default capability scope granted when the caller omits `cap_mask`.
const DEFAULT_TOKEN_CAP_MASK: u64 = 0;
/// Default engine scope granted when the caller omits `engine_mask`.
const DEFAULT_TOKEN_ENGINE_MASK: u64 = 1_u64 << EngineId::PG.get();
/// Maximum Valkey logical database index (`0..MAX_VALKEY_DB`).
const MAX_VALKEY_DB: u64 = 16;
/// Maximum byte length of a Valkey ACL key prefix.
const MAX_VALKEY_PREFIX_LEN: usize = 1024;

/// All `anydb.*` token control-plane SQL function overloads.
pub(crate) const AUTH_FUNC_LI: &[SpiPluginFuncDef] = &[
  volatile_json("valkey_enable", &[]),
  volatile_json(
    "valkey_acl_set",
    &[SqlType::Int8, SqlType::Int4, SqlType::Text, SqlType::Int8],
  ),
  volatile_json("valkey_acl_rm", &[SqlType::Int8]),
  volatile_json("valkey_replica_set", &[SqlType::Text, SqlType::Int4]),
  volatile_json(
    "valkey_replica_set",
    &[SqlType::Text, SqlType::Int4, SqlType::Int8],
  ),
  volatile_json(
    "valkey_replica_set",
    &[SqlType::Text, SqlType::Int4, SqlType::Text],
  ),
  volatile_json("valkey_replica_rm", &[]),
  volatile_json("token_new", &[]),
  volatile_json("token_new", &[SqlType::Text]),
  volatile_json("token_new", &[SqlType::Text, SqlType::Int8]),
  volatile_json("token_new", &[SqlType::Text, SqlType::Int8, SqlType::Int8]),
  volatile_json(
    "token_new",
    &[
      SqlType::Text,
      SqlType::Int8,
      SqlType::Int8,
      SqlType::Int8,
      SqlType::Int8,
    ],
  ),
  volatile_json(
    "token_new",
    &[
      SqlType::Int8,
      SqlType::Text,
      SqlType::Int8,
      SqlType::Int8,
      SqlType::Int8,
      SqlType::Int8,
    ],
  ),
  volatile_json("token_ls", &[]),
  volatile_json("token_ls", &[SqlType::Int8]),
  volatile_json("token_revoke", &[SqlType::Int8]),
  volatile_json("token_revoke", &[SqlType::Text]),
];

/// Declared parameter names for `anydb.*` token control-plane functions supporting named notation.
pub(crate) fn auth_func_arg_names(name: &str, arg_cnt: usize) -> Option<Vec<String>> {
  let slice: &[&str] = match (name.to_ascii_lowercase().as_str(), arg_cnt) {
    ("valkey_acl_set", 4) => &["principal_id", "db_id", "key_prefix", "cap_mask"],
    ("valkey_acl_rm", 1) => &["principal_id"],
    ("valkey_replica_set", 2) => &["host", "port"],
    ("valkey_replica_set", 3) => &["host", "port", "credential_ref"],
    ("token_new", 1) => &["label"],
    ("token_new", 2) => &["label", "cap_mask"],
    ("token_new", 3) => &["label", "engine_mask", "cap_mask"],
    ("token_new", 5) => &[
      "label",
      "engine_mask",
      "cap_mask",
      "resource_id",
      "expires_ms",
    ],
    ("token_new", 6) => &[
      "principal_id",
      "label",
      "engine_mask",
      "cap_mask",
      "resource_id",
      "expires_ms",
    ],
    ("token_ls", 1) => &["principal_id"],
    ("token_revoke", 1) => &["credential_id"],
    _ => return None,
  };
  Some(slice.iter().map(|name| (*name).to_owned()).collect())
}

/// Built-in `anydb_auth` control-plane extension plugin.
pub(crate) struct AuthControlPlugin<P: TenantPlaneSpi> {
  backend: EngineAuth<P>,
}

impl<P: TenantPlaneSpi> Clone for AuthControlPlugin<P> {
  fn clone(&self) -> Self {
    Self {
      backend: self.backend.clone(),
    }
  }
}

impl<P: TenantPlaneSpi> AuthControlPlugin<P> {
  pub(crate) fn from_backend(backend: EngineAuth<P>) -> Self {
    Self { backend }
  }

  fn dispatch(&self, op: AuthOp) -> PluginResult<OwnedDatum> {
    jsonb_result(self.backend.stage_or_replay(op), |err| {
      (err.sqlstate, err.message)
    })
  }
}

impl<P: TenantPlaneSpi + 'static> PgPlugin for AuthControlPlugin<P> {
  fn manifest(&self) -> &PluginManifest {
    &MANIFEST
  }

  fn func_li(&self) -> &[SpiPluginFuncDef] {
    AUTH_FUNC_LI
  }

  fn invoke_scalar<H: PluginHost + ?Sized>(
    &self,
    name: &str,
    arg_li: &[Datum<'_>],
    host: &mut H,
  ) -> PluginResult<OwnedDatum> {
    let tenant_id = host.tenant_id();
    let Some(principal_id) = host.session_principal_id().and_then(PrincipalId::new) else {
      return Err(PluginErr::diag(
        "42501",
        "authenticated session principal is unavailable",
      ));
    };
    let op = match name.to_ascii_lowercase().as_str() {
      name if name.starts_with("valkey_") => {
        AuthOp::Valkey(tenant_id, principal_id, parse_valkey(name, arg_li)?)
      }
      "token_new" => parse_token_new(arg_li, tenant_id, principal_id)?,
      "token_ls" => parse_token_ls(arg_li, tenant_id, principal_id)?,
      "token_revoke" => parse_token_revoke(arg_li, tenant_id, principal_id)?,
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

fn req_u64_bits(datum: Datum<'_>, label: &str) -> PluginResult<u64> {
  let raw = datum_i64(datum).ok_or_else(|| invalid_param(format!("{label} must be bigint")))?;
  Ok(raw as u64)
}

fn opt_positive_u64(datum: Datum<'_>, label: &str) -> PluginResult<Option<u64>> {
  if datum.is_null() {
    return Ok(None);
  }
  let raw = datum_i64(datum).ok_or_else(|| invalid_param(format!("{label} must be bigint")))?;
  if raw <= 0 {
    return Err(invalid_param(format!("{label} must be positive")));
  }
  Ok(Some(raw as u64))
}

fn opt_principal_id(datum: Datum<'_>, label: &str) -> PluginResult<Option<PrincipalId>> {
  if datum.is_null() {
    return Ok(None);
  }
  let raw = datum_i64(datum).ok_or_else(|| invalid_param(format!("{label} must be bigint")))?;
  if raw < 0 {
    return Err(invalid_param(format!("{label} must be non-negative")));
  }
  if raw == 0 {
    return Ok(None);
  }
  let id = u64::try_from(raw)
    .ok()
    .and_then(PrincipalId::new)
    .ok_or_else(|| invalid_param(format!("{label} is out of range")))?;
  Ok(Some(id))
}

fn opt_resource_id(datum: Datum<'_>, label: &str) -> PluginResult<Option<ResourceId>> {
  let Some(raw) = opt_positive_u64(datum, label)? else {
    return Ok(None);
  };
  ResourceId::new(raw)
    .map(Some)
    .ok_or_else(|| invalid_param(format!("{label} is out of range")))
}

fn opt_credential_id(datum: Datum<'_>, label: &str) -> PluginResult<Option<CredentialId>> {
  if datum.is_null() {
    return Ok(None);
  }
  let raw = match datum {
    Datum::Text(text) => text
      .trim()
      .parse::<u64>()
      .ok()
      .filter(|id| *id > 0)
      .ok_or_else(|| invalid_param(format!("{label} must be a positive integer")))?,
    other => {
      let raw = datum_i64(other).ok_or_else(|| invalid_param(format!("{label} must be bigint")))?;
      if raw <= 0 {
        return Err(invalid_param(format!("{label} must be positive")));
      }
      u64::try_from(raw).map_err(|_| invalid_param(format!("{label} is out of range")))?
    }
  };
  CredentialId::new(raw)
    .map(Some)
    .ok_or_else(|| invalid_param(format!("{label} is out of range")))
}

fn parse_token_new(
  arg_li: &[Datum<'_>],
  tenant_id: TenantId,
  caller_principal_id: PrincipalId,
) -> PluginResult<AuthOp> {
  let (principal_id, label, engine_mask, cap_mask, resource_id, expires_ms) = match arg_li {
    [] => (
      None,
      String::from("default"),
      DEFAULT_TOKEN_ENGINE_MASK,
      DEFAULT_TOKEN_CAP_MASK,
      None,
      None,
    ),
    [label] => (
      None,
      req_text(*label, "label")?,
      DEFAULT_TOKEN_ENGINE_MASK,
      DEFAULT_TOKEN_CAP_MASK,
      None,
      None,
    ),
    [label, cap_mask] => (
      None,
      req_text(*label, "label")?,
      DEFAULT_TOKEN_ENGINE_MASK,
      req_u64_bits(*cap_mask, "cap_mask")?,
      None,
      None,
    ),
    [label, engine_mask, cap_mask] => (
      None,
      req_text(*label, "label")?,
      req_u64_bits(*engine_mask, "engine_mask")?,
      req_u64_bits(*cap_mask, "cap_mask")?,
      None,
      None,
    ),
    [label, engine_mask, cap_mask, resource_id, expires_ms] => (
      None,
      req_text(*label, "label")?,
      req_u64_bits(*engine_mask, "engine_mask")?,
      req_u64_bits(*cap_mask, "cap_mask")?,
      opt_resource_id(*resource_id, "resource_id")?,
      opt_positive_u64(*expires_ms, "expires_ms")?,
    ),
    [
      principal_id,
      label,
      engine_mask,
      cap_mask,
      resource_id,
      expires_ms,
    ] => (
      opt_principal_id(*principal_id, "principal_id")?,
      req_text(*label, "label")?,
      req_u64_bits(*engine_mask, "engine_mask")?,
      req_u64_bits(*cap_mask, "cap_mask")?,
      opt_resource_id(*resource_id, "resource_id")?,
      opt_positive_u64(*expires_ms, "expires_ms")?,
    ),
    _ => return Err(PluginErr::arity_mismatch(1, arg_li.len())),
  };
  Ok(AuthOp::Create {
    tenant_id,
    caller_principal_id,
    principal_id,
    label,
    engine_mask,
    cap_mask,
    resource_id,
    expires_ms,
  })
}

fn parse_token_ls(
  arg_li: &[Datum<'_>],
  tenant_id: TenantId,
  caller_principal_id: PrincipalId,
) -> PluginResult<AuthOp> {
  let principal_id = match arg_li {
    [] => None,
    [principal_id] => opt_principal_id(*principal_id, "principal_id")?,
    _ => return Err(PluginErr::arity_mismatch(0, arg_li.len())),
  };
  Ok(AuthOp::List {
    tenant_id,
    caller_principal_id,
    principal_id,
  })
}

fn parse_token_revoke(
  arg_li: &[Datum<'_>],
  tenant_id: TenantId,
  caller_principal_id: PrincipalId,
) -> PluginResult<AuthOp> {
  let credential_id = match arg_li {
    [datum] if datum.is_null() => {
      return Err(invalid_param("credential_id cannot be NULL"));
    }
    [Datum::Text(raw)] => raw
      .trim()
      .parse::<u64>()
      .ok()
      .filter(|id| *id > 0)
      .ok_or_else(|| invalid_param("credential_id must be a positive integer"))?,
    [datum] => {
      let raw = datum_i64(*datum).ok_or_else(|| invalid_param("credential_id must be bigint"))?;
      if raw <= 0 {
        return Err(invalid_param("credential_id must be positive"));
      }
      raw as u64
    }
    _ => return Err(PluginErr::arity_mismatch(1, arg_li.len())),
  };
  Ok(AuthOp::Revoke {
    tenant_id,
    caller_principal_id,
    credential_id,
  })
}

fn parse_valkey(name: &str, args: &[Datum<'_>]) -> PluginResult<ValkeyOp> {
  let principal = |arg| {
    opt_principal_id(arg, "principal_id")?.ok_or_else(|| invalid_param("principal_id is required"))
  };
  match (name, args) {
    ("valkey_enable", []) => Ok(ValkeyOp::Enable),
    ("valkey_acl_set", [id, db, prefix, mask]) => {
      let db = req_u64_bits(*db, "db_id")?;
      let mask = req_u64_bits(*mask, "cap_mask")?;
      let prefix = req_text(*prefix, "key_prefix")?.into_bytes();
      if db >= MAX_VALKEY_DB
        || mask == 0
        || mask & !VALKEY_ALL != 0
        || prefix.len() > MAX_VALKEY_PREFIX_LEN
      {
        return Err(invalid_param("invalid Valkey ACL"));
      }
      Ok(ValkeyOp::AclSet {
        principal: principal(*id)?,
        db,
        prefix,
        mask,
      })
    }
    ("valkey_acl_rm", [id]) => Ok(ValkeyOp::AclRm(principal(*id)?)),
    ("valkey_replica_set", [host, port]) => {
      let (host, port) = parse_replica_set(*host, *port)?;
      Ok(ValkeyOp::ReplicaSet {
        host,
        port,
        credential_id: None,
      })
    }
    ("valkey_replica_set", [host, port, credential_ref]) => {
      let (host, port) = parse_replica_set(*host, *port)?;
      Ok(ValkeyOp::ReplicaSet {
        host,
        port,
        credential_id: opt_credential_id(*credential_ref, "credential_ref")?,
      })
    }
    ("valkey_replica_rm", []) => Ok(ValkeyOp::ReplicaRm),
    _ => Err(invalid_param("invalid Valkey operation")),
  }
}

fn parse_replica_set(host: Datum<'_>, port: Datum<'_>) -> PluginResult<(String, u16)> {
  let port = datum_i64(port)
    .and_then(|n| u16::try_from(n).ok())
    .filter(|n| *n > 0)
    .ok_or_else(|| invalid_param("invalid upstream port"))?;
  Ok((req_text(host, "host")?, port))
}
