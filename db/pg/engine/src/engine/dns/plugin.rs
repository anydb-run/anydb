//! Built-in `anydb_dns` `PgPlugin` exposing `anydb.dns_*` control functions.

use std::borrow::Cow;

use anydb_spi_kv::KvStore;
use anydb_spi_plugin::{
  PgPlugin, PluginErr, PluginFuncDef as SpiPluginFuncDef, PluginHost, PluginManifest, PluginResult,
  PluginSetBuf, PluginVolatility,
};
use anydb_spi_type::{DatabaseId, Datum, OwnedDatum, PrincipalId, SqlType, TenantId};

use super::{DnsControlOp, EngineDns};
use crate::engine::control_gate::{datum_i64, jsonb_result};

const MANIFEST: PluginManifest = PluginManifest {
  name: Cow::Borrowed("anydb_dns"),
  default_version: Cow::Borrowed("1.0"),
  comment: Cow::Borrowed("Authoritative DNS zone and record control plane"),
  relocatable: false,
  superuser: false,
  schema: Some(Cow::Borrowed("anydb")),
  require_li: Cow::Borrowed(&[]),
  module_pathname: Some(Cow::Borrowed("$libdir/anydb_dns")),
  feature_name: None,
};

const fn volatile_json(name: &'static str, arg_ty_li: &'static [SqlType]) -> SpiPluginFuncDef {
  SpiPluginFuncDef::static_scalar(name, arg_ty_li, SqlType::Jsonb)
    .with_volatility(PluginVolatility::Volatile)
    .with_strict(false)
}

/// All `anydb.dns_*` control-plane SQL function overloads.
pub(crate) const DNS_FUNC_LI: &[SpiPluginFuncDef] = &[
  volatile_json("dns_zone_set", &[SqlType::Text]),
  volatile_json("dns_zone_set", &[SqlType::Text, SqlType::Bool]),
  volatile_json("dns_zone_set", &[SqlType::Text, SqlType::Int4]),
  volatile_json("dns_zone_set", &[SqlType::Int8, SqlType::Text]),
  volatile_json(
    "dns_zone_set",
    &[SqlType::Int8, SqlType::Text, SqlType::Int4],
  ),
  volatile_json("dns_zone_rm", &[SqlType::Int8]),
  volatile_json("dns_zone_rm", &[SqlType::Text]),
  volatile_json(
    "dns_record_set",
    &[
      SqlType::Int8,
      SqlType::Text,
      SqlType::Int4,
      SqlType::Int4,
      SqlType::Bytea,
    ],
  ),
  volatile_json(
    "dns_record_set",
    &[
      SqlType::Int8,
      SqlType::Text,
      SqlType::Int4,
      SqlType::Int4,
      SqlType::Text,
    ],
  ),
  volatile_json(
    "dns_record_set",
    &[
      SqlType::Int8,
      SqlType::Int8,
      SqlType::Text,
      SqlType::Int4,
      SqlType::Int4,
      SqlType::Bytea,
    ],
  ),
  volatile_json(
    "dns_record_set",
    &[
      SqlType::Int8,
      SqlType::Int8,
      SqlType::Text,
      SqlType::Int4,
      SqlType::Int4,
      SqlType::Text,
    ],
  ),
  volatile_json("dns_record_rm", &[SqlType::Int8]),
];

/// Declared parameter names for `anydb.dns_*` functions supporting named notation.
pub(crate) fn dns_func_arg_names(name: &str, arg_cnt: usize) -> Option<Vec<String>> {
  let slice: &[&str] = match (name.to_ascii_lowercase().as_str(), arg_cnt) {
    ("dns_zone_set", 1) => &["zone_name"],
    ("dns_zone_set", 2) => &["zone_name", "zone_kind"],
    ("dns_zone_set", 3) => &["zone_id", "zone_name", "zone_kind"],
    ("dns_zone_rm", 1) => &["zone_id"],
    ("dns_record_set", 5) => &["zone_id", "owner_name", "rtype", "ttl", "rdata"],
    ("dns_record_set", 6) => &[
      "record_id",
      "zone_id",
      "owner_name",
      "rtype",
      "ttl",
      "rdata",
    ],
    ("dns_record_rm", 1) => &["record_id"],
    _ => return None,
  };
  Some(slice.iter().map(|name| (*name).to_owned()).collect())
}

/// Built-in `anydb_dns` control-plane extension plugin.
pub(crate) struct DnsControlPlugin<B: KvStore> {
  backend: EngineDns<B>,
}

impl<B: KvStore + Clone + 'static> Clone for DnsControlPlugin<B> {
  fn clone(&self) -> Self {
    Self {
      backend: self.backend.clone(),
    }
  }
}

impl<B: KvStore + Clone + 'static> DnsControlPlugin<B> {
  pub(crate) fn from_backend(backend: EngineDns<B>) -> Self {
    Self { backend }
  }

  fn dispatch(&self, op: DnsControlOp) -> PluginResult<OwnedDatum> {
    jsonb_result(self.backend.stage_or_replay(op), |err| {
      (err.sqlstate, err.message)
    })
  }
}

impl<B: KvStore + Clone + 'static> PgPlugin for DnsControlPlugin<B> {
  fn manifest(&self) -> &PluginManifest {
    &MANIFEST
  }

  fn func_li(&self) -> &[SpiPluginFuncDef] {
    DNS_FUNC_LI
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
      "dns_zone_set" => parse_zone_set(arg_li, tenant_id, db_id, caller_principal_id)?,
      "dns_zone_rm" => parse_zone_rm(arg_li, tenant_id, db_id, caller_principal_id)?,
      "dns_record_set" => parse_record_set(arg_li, tenant_id, db_id, caller_principal_id)?,
      "dns_record_rm" => parse_record_rm(arg_li, tenant_id, db_id, caller_principal_id)?,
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

fn req_u32(datum: Datum<'_>, label: &str) -> PluginResult<u32> {
  let raw = datum_i64(datum).ok_or_else(|| invalid_param(format!("{label} must be integer")))?;
  u32::try_from(raw).map_err(|_| invalid_param(format!("{label} is out of range")))
}

fn req_u16(datum: Datum<'_>, label: &str) -> PluginResult<u16> {
  let raw = datum_i64(datum).ok_or_else(|| invalid_param(format!("{label} must be integer")))?;
  u16::try_from(raw).map_err(|_| invalid_param(format!("{label} is out of range")))
}

fn req_u8(datum: Datum<'_>, label: &str) -> PluginResult<u8> {
  let raw = datum_i64(datum).ok_or_else(|| invalid_param(format!("{label} must be integer")))?;
  u8::try_from(raw).map_err(|_| invalid_param(format!("{label} is out of range")))
}

fn req_rdata(datum: Datum<'_>, label: &str) -> PluginResult<Vec<u8>> {
  match datum {
    Datum::Null => Err(invalid_param(format!("{label} cannot be NULL"))),
    Datum::Bytea(value) => Ok(value.to_vec()),
    Datum::Text(value) => Ok(value.as_bytes().to_vec()),
    _ => Err(invalid_param(format!("{label} must be bytea or text"))),
  }
}

fn parse_zone_set(
  arg_li: &[Datum<'_>],
  tenant_id: TenantId,
  db_id: DatabaseId,
  caller_principal_id: PrincipalId,
) -> PluginResult<DnsControlOp> {
  let (zone_id, zone_name, zone_kind) = match arg_li {
    [zone_name] => (0, req_text(*zone_name, "zone_name")?, 0),
    [first, second] => match second {
      Datum::Bool(is_system) => (0, req_text(*first, "zone_name")?, u8::from(*is_system)),
      Datum::Int1(_) | Datum::Int2(_) | Datum::Int4(_) | Datum::Int8(_) => (
        0,
        req_text(*first, "zone_name")?,
        req_u8(*second, "zone_kind")?,
      ),
      Datum::Null if matches!(first, Datum::Text(_)) => {
        return Err(invalid_param("zone_kind cannot be NULL"));
      }
      _ => (
        req_u64(*first, "zone_id")?,
        req_text(*second, "zone_name")?,
        0,
      ),
    },
    [zone_id, zone_name, zone_kind] => (
      req_u64(*zone_id, "zone_id")?,
      req_text(*zone_name, "zone_name")?,
      req_u8(*zone_kind, "zone_kind")?,
    ),
    _ => return Err(PluginErr::arity_mismatch(1, arg_li.len())),
  };
  if zone_kind > 1 {
    return Err(invalid_param("zone_kind must be 0 or 1"));
  }
  Ok(DnsControlOp::ZoneSet {
    tenant_id,
    db_id,
    caller_principal_id,
    zone_id,
    zone_name,
    zone_kind,
  })
}

fn parse_zone_rm(
  arg_li: &[Datum<'_>],
  tenant_id: TenantId,
  db_id: DatabaseId,
  caller_principal_id: PrincipalId,
) -> PluginResult<DnsControlOp> {
  let [target] = arg_li else {
    return Err(PluginErr::arity_mismatch(1, arg_li.len()));
  };
  let (zone_id, zone_name) = match target {
    Datum::Text(_) => (0, req_text(*target, "zone_name")?),
    _ => (req_u64(*target, "zone_id")?, String::new()),
  };
  if zone_id == 0 && zone_name.is_empty() {
    return Err(invalid_param("zone_id or zone_name must be specified"));
  }
  Ok(DnsControlOp::ZoneRm {
    tenant_id,
    db_id,
    caller_principal_id,
    zone_id,
    zone_name,
  })
}

fn parse_record_set(
  arg_li: &[Datum<'_>],
  tenant_id: TenantId,
  db_id: DatabaseId,
  caller_principal_id: PrincipalId,
) -> PluginResult<DnsControlOp> {
  let (record_id, zone_id, owner_name, rtype, ttl, rdata_wire) = match arg_li {
    [zone_id, owner_name, rtype, ttl, rdata] => (
      0,
      req_u64(*zone_id, "zone_id")?,
      req_text(*owner_name, "owner_name")?,
      req_u16(*rtype, "rtype")?,
      req_u32(*ttl, "ttl")?,
      req_rdata(*rdata, "rdata")?,
    ),
    [record_id, zone_id, owner_name, rtype, ttl, rdata] => (
      req_u64(*record_id, "record_id")?,
      req_u64(*zone_id, "zone_id")?,
      req_text(*owner_name, "owner_name")?,
      req_u16(*rtype, "rtype")?,
      req_u32(*ttl, "ttl")?,
      req_rdata(*rdata, "rdata")?,
    ),
    _ => return Err(PluginErr::arity_mismatch(5, arg_li.len())),
  };
  if zone_id == 0 {
    return Err(invalid_param("zone_id must be non-zero"));
  }
  if rdata_wire.is_empty() {
    return Err(invalid_param("rdata cannot be empty"));
  }
  Ok(DnsControlOp::RecordSet {
    tenant_id,
    db_id,
    caller_principal_id,
    record_id,
    zone_id,
    owner_name,
    rtype,
    ttl,
    rdata_wire,
  })
}

fn parse_record_rm(
  arg_li: &[Datum<'_>],
  tenant_id: TenantId,
  db_id: DatabaseId,
  caller_principal_id: PrincipalId,
) -> PluginResult<DnsControlOp> {
  let [record_id] = arg_li else {
    return Err(PluginErr::arity_mismatch(1, arg_li.len()));
  };
  let record_id = req_u64(*record_id, "record_id")?;
  if record_id == 0 {
    return Err(invalid_param("record_id must be non-zero"));
  }
  Ok(DnsControlOp::RecordRm {
    tenant_id,
    db_id,
    caller_principal_id,
    record_id,
  })
}
