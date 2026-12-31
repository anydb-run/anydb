//! Built-in `anydb_s3` `PgPlugin` exposing `anydb.s3_*` credential SQL functions.

use std::borrow::Cow;

use anydb_spi_kv::KvStore;
use anydb_spi_plugin::{
  PgPlugin, PluginErr, PluginFuncDef as SpiPluginFuncDef, PluginHost, PluginManifest, PluginResult,
  PluginSetBuf, PluginVolatility,
};
use anydb_spi_type::{DatabaseId, Datum, OwnedDatum, PrincipalId, SqlType, TenantId};

use super::{EngineS3, S3Op};
use crate::engine::control_gate::{datum_i64, jsonb_result};

const MANIFEST: PluginManifest = PluginManifest {
  name: Cow::Borrowed("anydb_s3"),
  default_version: Cow::Borrowed("1.0"),
  comment: Cow::Borrowed("S3 credential control plane"),
  relocatable: false,
  superuser: false,
  schema: Some(Cow::Borrowed("anydb")),
  require_li: Cow::Borrowed(&[]),
  module_pathname: Some(Cow::Borrowed("$libdir/anydb_s3")),
  feature_name: None,
};

const fn volatile_json(name: &'static str, arg_ty_li: &'static [SqlType]) -> SpiPluginFuncDef {
  SpiPluginFuncDef::static_scalar(name, arg_ty_li, SqlType::Jsonb)
    .with_volatility(PluginVolatility::Volatile)
    .with_strict(false)
}

/// All `anydb.s3_*` credential control-plane SQL function overloads.
pub(crate) const S3_FUNC_LI: &[SpiPluginFuncDef] = &[
  volatile_json("s3_key_new", &[SqlType::Int8, SqlType::Text]),
  volatile_json(
    "s3_key_new",
    &[
      SqlType::Text,
      SqlType::Text,
      SqlType::Text,
      SqlType::Int4,
      SqlType::Int8,
      SqlType::Int8,
    ],
  ),
  volatile_json("s3_key_revoke", &[SqlType::Text]),
];

/// Declared parameter names for `anydb.s3_*` functions supporting named notation.
pub(crate) fn s3_func_arg_names(name: &str, arg_cnt: usize) -> Option<Vec<String>> {
  let slice: &[&str] = match (name.to_ascii_lowercase().as_str(), arg_cnt) {
    ("s3_key_new", 2) => &["principal_id", "secret"],
    ("s3_key_new", 6) => &[
      "bucket",
      "key_prefix",
      "secret",
      "cap_mask",
      "max_object_bytes",
      "ttl_secs",
    ],
    ("s3_key_revoke", 1) => &["access_key"],
    _ => return None,
  };
  Some(slice.iter().map(|name| (*name).to_owned()).collect())
}

/// Built-in `anydb_s3` credential control-plane extension plugin.
pub(crate) struct S3ControlPlugin<B: KvStore> {
  backend: EngineS3<B>,
}

impl<B: KvStore + Clone + 'static> Clone for S3ControlPlugin<B> {
  fn clone(&self) -> Self {
    Self {
      backend: self.backend.clone(),
    }
  }
}

impl<B: KvStore + Clone + 'static> S3ControlPlugin<B> {
  pub(crate) fn from_backend(backend: EngineS3<B>) -> Self {
    Self { backend }
  }

  fn dispatch(&self, op: S3Op) -> PluginResult<OwnedDatum> {
    jsonb_result(self.backend.stage_or_replay(op), |err| {
      (err.sqlstate, err.message)
    })
  }
}

impl<B: KvStore + Clone + 'static> PgPlugin for S3ControlPlugin<B> {
  fn manifest(&self) -> &PluginManifest {
    &MANIFEST
  }

  fn func_li(&self) -> &[SpiPluginFuncDef] {
    S3_FUNC_LI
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
      "s3_key_new" => match arg_li.len() {
        2 => parse_new_key(arg_li, tenant_id, db_id, caller_principal_id)?,
        6 => parse_new_scoped_key(arg_li, tenant_id, db_id, caller_principal_id)?,
        _ => return Err(PluginErr::arity_mismatch(2, arg_li.len())),
      },
      "s3_key_revoke" => parse_revoke_key(arg_li, tenant_id, db_id, caller_principal_id)?,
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

fn req_u64(datum: Datum<'_>, label: &str) -> PluginResult<u64> {
  let raw = datum_i64(datum).ok_or_else(|| invalid_param(format!("{label} must be bigint")))?;
  u64::try_from(raw).map_err(|_| invalid_param(format!("{label} must be non-negative")))
}

fn parse_new_key(
  arg_li: &[Datum<'_>],
  tenant_id: TenantId,
  db_id: DatabaseId,
  caller_principal_id: PrincipalId,
) -> PluginResult<S3Op> {
  let [principal_id, secret] = arg_li else {
    return Err(PluginErr::arity_mismatch(2, arg_li.len()));
  };
  let raw_principal =
    datum_i64(*principal_id).ok_or_else(|| invalid_param("principal_id must be bigint"))?;
  if raw_principal <= 0 {
    return Err(invalid_param("principal_id must be positive"));
  }
  Ok(S3Op::Create {
    tenant_id,
    db_id,
    caller_principal_id,
    principal_id: u64::try_from(raw_principal)
      .map_err(|_| invalid_param("principal_id out of range"))?,
    secret: req_text(*secret, "secret")?,
  })
}

fn parse_new_scoped_key(
  arg_li: &[Datum<'_>],
  tenant_id: TenantId,
  db_id: DatabaseId,
  caller_principal_id: PrincipalId,
) -> PluginResult<S3Op> {
  let [
    bucket,
    key_prefix,
    secret,
    cap_mask,
    max_object_bytes,
    ttl_secs,
  ] = arg_li
  else {
    return Err(PluginErr::arity_mismatch(6, arg_li.len()));
  };
  Ok(S3Op::CreateScoped {
    tenant_id,
    db_id,
    caller_principal_id,
    bucket: req_text(*bucket, "bucket")?,
    key_prefix: req_text(*key_prefix, "key_prefix")?,
    secret: req_text(*secret, "secret")?,
    cap_mask: req_u64(*cap_mask, "cap_mask")?,
    max_object_bytes: req_u64(*max_object_bytes, "max_object_bytes")?,
    ttl_secs: req_u64(*ttl_secs, "ttl_secs")?,
  })
}

fn parse_revoke_key(
  arg_li: &[Datum<'_>],
  tenant_id: TenantId,
  db_id: DatabaseId,
  caller_principal_id: PrincipalId,
) -> PluginResult<S3Op> {
  let [access_key] = arg_li else {
    return Err(PluginErr::arity_mismatch(1, arg_li.len()));
  };
  Ok(S3Op::Revoke {
    tenant_id,
    db_id,
    caller_principal_id,
    access_key: req_text(*access_key, "access_key")?,
  })
}
