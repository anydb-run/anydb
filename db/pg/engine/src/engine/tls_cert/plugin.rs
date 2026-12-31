//! Built-in `anydb_tls` `PgPlugin` exposing `anydb.tls_cert_set`.

use std::borrow::Cow;

use anydb_spi_kv::KvStore;
use anydb_spi_plugin::{
  PgPlugin, PluginErr, PluginFuncDef as SpiPluginFuncDef, PluginHost, PluginManifest, PluginResult,
  PluginSetBuf, PluginVolatility,
};
use anydb_spi_type::{DatabaseId, Datum, OwnedDatum, PrincipalId, SqlType, TenantId};

use super::{EngineTlsCert, TlsCertOp};
use crate::engine::control_gate::jsonb_result;

const MANIFEST: PluginManifest = PluginManifest {
  name: Cow::Borrowed("anydb_tls"),
  default_version: Cow::Borrowed("1.0"),
  comment: Cow::Borrowed("TLS certificate control plane"),
  relocatable: false,
  superuser: false,
  schema: Some(Cow::Borrowed("anydb")),
  require_li: Cow::Borrowed(&[]),
  module_pathname: Some(Cow::Borrowed("$libdir/anydb_tls")),
  feature_name: None,
};

const fn volatile_json(name: &'static str, arg_ty_li: &'static [SqlType]) -> SpiPluginFuncDef {
  SpiPluginFuncDef::static_scalar(name, arg_ty_li, SqlType::Jsonb)
    .with_volatility(PluginVolatility::Volatile)
    .with_strict(false)
}

/// All `anydb.tls_*` certificate control-plane SQL function overloads.
pub(crate) const TLS_FUNC_LI: &[SpiPluginFuncDef] = &[volatile_json(
  "tls_cert_set",
  &[SqlType::Text, SqlType::Text, SqlType::Text],
)];

/// Declared parameter names for `anydb.tls_*` functions supporting named notation.
pub(crate) fn tls_func_arg_names(name: &str, arg_cnt: usize) -> Option<Vec<String>> {
  let slice: &[&str] = match (name.to_ascii_lowercase().as_str(), arg_cnt) {
    ("tls_cert_set", 3) => &["domain", "cert_pem", "key_pem"],
    _ => return None,
  };
  Some(slice.iter().map(|name| (*name).to_owned()).collect())
}

/// Built-in `anydb_tls` certificate control-plane extension plugin.
pub(crate) struct TlsCertControlPlugin<B: KvStore> {
  backend: EngineTlsCert<B>,
}

impl<B: KvStore + Clone + 'static> Clone for TlsCertControlPlugin<B> {
  fn clone(&self) -> Self {
    Self {
      backend: self.backend.clone(),
    }
  }
}

impl<B: KvStore + Clone + 'static> TlsCertControlPlugin<B> {
  pub(crate) fn from_backend(backend: EngineTlsCert<B>) -> Self {
    Self { backend }
  }

  fn dispatch(&self, op: TlsCertOp) -> PluginResult<OwnedDatum> {
    jsonb_result(self.backend.stage_or_replay(op), |err| {
      (err.sqlstate, err.message)
    })
  }
}

impl<B: KvStore + Clone + 'static> PgPlugin for TlsCertControlPlugin<B> {
  fn manifest(&self) -> &PluginManifest {
    &MANIFEST
  }

  fn func_li(&self) -> &[SpiPluginFuncDef] {
    TLS_FUNC_LI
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
      "tls_cert_set" => parse_upsert_cert(arg_li, tenant_id, db_id, caller_principal_id)?,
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

fn parse_upsert_cert(
  arg_li: &[Datum<'_>],
  tenant_id: TenantId,
  db_id: DatabaseId,
  caller_principal_id: PrincipalId,
) -> PluginResult<TlsCertOp> {
  let [domain, cert_pem, key_pem] = arg_li else {
    return Err(PluginErr::arity_mismatch(3, arg_li.len()));
  };
  Ok(TlsCertOp::Upsert {
    tenant_id,
    db_id,
    caller_principal_id,
    domain: req_text(*domain, "domain")?,
    cert_pem: req_text(*cert_pem, "cert_pem")?,
    key_pem: req_text(*key_pem, "key_pem")?,
  })
}
