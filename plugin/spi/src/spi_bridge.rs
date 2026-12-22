//! Zero-cost adapters bridging `anydb_plugin_spi` types to `anydb_spi_plugin` traits.

use std::{borrow::Cow, net::IpAddr};

use anydb_base::{OrgId, OwnedDatum as BaseOwnedDatum, SqlType as BaseSqlType};
use anydb_engine_spi::{
  PluginErr as EnginePluginErr, PluginFuncDef as EngineFuncDef, PluginHost as EnginePluginHost,
  PluginOpDef as EngineOpDef, PluginScope as EngineScope, PluginSqlResult as EngineSqlResult,
  PluginTypeDef as EngineTypeDef, PluginVolatility as EngineVolatility,
};
use anydb_spi_plugin::{
  PluginCatalogView as SpiCatalogView, PluginErr as SpiPluginErr, PluginFuncDef as SpiFuncDef,
  PluginHost as SpiPluginHost, PluginManifest as SpiManifest, PluginOpDef as SpiOpDef,
  PluginOutCol as SpiOutCol, PluginRegistryView as SpiRegistryView, PluginResult as SpiResult,
  PluginScope as SpiScope, PluginSqlResult as SpiSqlResult, PluginSqlRow as SpiSqlRow,
  PluginTypeDef as SpiTypeDef, PluginVolatility as SpiVolatility,
};
use anydb_spi_type::{
  CompactI128, CompactU128, DatabaseId as SpiDatabaseId, InetAddr, OwnedArray, OwnedDatum,
  OwnedDecimal, OwnedJsonb, SqlInterval, SqlType as SpiSqlType, TenantId, UuidBytes,
};
use hio_sync::{AbortSource, AbortToken};

use crate::{LocalPluginCallCtx, PluginManifest, PluginRegistry, registry::InstalledExtension};

#[inline]
const fn to_spi_sql_type(ty: BaseSqlType) -> SpiSqlType {
  match SpiSqlType::from_type_id(ty.type_id()) {
    Some(spi) => spi,
    None => SpiSqlType::Unknown,
  }
}

#[inline]
const fn to_base_sql_type(ty: SpiSqlType) -> BaseSqlType {
  match BaseSqlType::from_type_id(ty.type_id()) {
    Some(base) => base,
    None => BaseSqlType::Unknown,
  }
}

#[inline]
const fn to_spi_tenant_id(org_id: OrgId) -> TenantId {
  match TenantId::new(org_id.get()) {
    Some(id) => id,
    None => TenantId::ROOT,
  }
}

#[inline]
const fn to_spi_scope(scope: EngineScope) -> SpiScope {
  SpiScope::with_gen(
    to_spi_tenant_id(scope.org_id),
    SpiDatabaseId::new(scope.db_id.get()),
    scope.db_gen,
  )
}

#[inline]
const fn to_spi_volatility(volatility: EngineVolatility) -> SpiVolatility {
  match volatility {
    EngineVolatility::Immutable => SpiVolatility::Immutable,
    EngineVolatility::Stable => SpiVolatility::Stable,
    EngineVolatility::Volatile => SpiVolatility::Volatile,
  }
}

fn to_spi_func_def(def: &EngineFuncDef) -> SpiFuncDef {
  SpiFuncDef {
    name: def.name.clone(),
    arg_ty_li: Cow::Owned(
      def
        .arg_ty_li
        .iter()
        .copied()
        .map(to_spi_sql_type)
        .collect(),
    ),
    ret_ty: to_spi_sql_type(def.ret_ty),
    out_col_li: Cow::Owned(
      def
        .out_col_li
        .iter()
        .map(|(name, ty)| SpiOutCol {
          name: name.clone(),
          ty: to_spi_sql_type(*ty),
        })
        .collect(),
    ),
    variadic: def.variadic,
    strict: def.strict,
    volatility: to_spi_volatility(def.volatility),
    returns_set: def.returns_set(),
  }
}

fn to_spi_op_def(op: &EngineOpDef) -> SpiOpDef {
  SpiOpDef {
    symbol: op.symbol.clone(),
    left_ty: op.left_ty.map(to_spi_sql_type),
    right_ty: to_spi_sql_type(op.right_ty),
    ret_ty: to_spi_sql_type(op.ret_ty),
    func_name: op.func_name.clone(),
  }
}

fn to_spi_type_def(ty: &EngineTypeDef) -> SpiTypeDef {
  SpiTypeDef {
    name: ty.name.clone(),
    base_ty: to_spi_sql_type(ty.base_ty),
    case_insensitive: ty.case_insensitive,
    input_func: ty.input_func.clone(),
    output_func: ty.output_func.clone(),
  }
}

fn to_spi_manifest(manifest: PluginManifest) -> SpiManifest {
  SpiManifest {
    name: Cow::Owned(manifest.name),
    default_version: Cow::Owned(manifest.default_version),
    comment: Cow::Owned(manifest.comment),
    relocatable: manifest.relocatable,
    superuser: manifest.superuser,
    schema: manifest.schema.map(Cow::Owned),
    require_li: Cow::Owned(manifest.require_li.into_iter().map(Cow::Owned).collect()),
    module_pathname: manifest.module_pathname.map(Cow::Owned),
    feature_name: manifest.feature_name,
  }
}

fn to_spi_manifest_from_installed(
  ext: &InstalledExtension,
  builtin: Option<PluginManifest>,
) -> SpiManifest {
  let (superuser, module_pathname, feature_name) = match builtin {
    Some(manifest) => (
      manifest.superuser,
      manifest.module_pathname.map(Cow::Owned),
      manifest.feature_name,
    ),
    None => (false, None, None),
  };
  SpiManifest {
    name: Cow::Owned(ext.name.clone()),
    default_version: Cow::Owned(ext.version.clone()),
    comment: Cow::Owned(ext.comment.clone()),
    relocatable: ext.relocatable,
    superuser,
    schema: Some(Cow::Owned(ext.schema.clone())),
    require_li: Cow::Owned(ext.require_li.iter().cloned().map(Cow::Owned).collect()),
    module_pathname,
    feature_name,
  }
}

fn parse_inet_text(text: &str) -> Option<InetAddr> {
  let (addr_str, prefix_str) = text.split_once('/')?;
  let addr: IpAddr = addr_str.parse().ok()?;
  let prefix: u8 = prefix_str.parse().ok()?;
  match addr {
    IpAddr::V4(v4) => InetAddr::v4(v4.octets(), prefix).ok(),
    IpAddr::V6(v6) => InetAddr::v6(v6.octets(), prefix).ok(),
  }
}

fn to_spi_datum(datum: BaseOwnedDatum) -> OwnedDatum {
  match datum {
    BaseOwnedDatum::Null => OwnedDatum::Null,
    BaseOwnedDatum::Bool(v) => OwnedDatum::Bool(v),
    BaseOwnedDatum::Int1(v) => OwnedDatum::Int1(v),
    BaseOwnedDatum::Uint1(v) => OwnedDatum::Uint1(v),
    BaseOwnedDatum::Int2(v) => OwnedDatum::Int2(v),
    BaseOwnedDatum::Uint2(v) => OwnedDatum::Uint2(v),
    BaseOwnedDatum::Int4(v) => OwnedDatum::Int4(v),
    BaseOwnedDatum::Uint4(v) => OwnedDatum::Uint4(v),
    BaseOwnedDatum::Int8(v) => OwnedDatum::Int8(v),
    BaseOwnedDatum::Uint8(v) => OwnedDatum::Uint8(v),
    BaseOwnedDatum::Int128(v) => OwnedDatum::Int128(CompactI128::from_i128(v.get())),
    BaseOwnedDatum::Uint128(v) => OwnedDatum::Uint128(CompactU128::from_u128(v.get())),
    BaseOwnedDatum::Float4(v) => OwnedDatum::Float4(v),
    BaseOwnedDatum::Float8(v) => OwnedDatum::Float8(v),
    BaseOwnedDatum::Text(v) => OwnedDatum::Text(Box::from(v.as_str())),
    BaseOwnedDatum::Bytea(v) => OwnedDatum::Bytea(Box::from(v.as_slice())),
    BaseOwnedDatum::Uuid(v) => OwnedDatum::Uuid(UuidBytes::new(*v.as_bytes())),
    BaseOwnedDatum::Timestamp(v) => OwnedDatum::Timestamp(v.as_microsecond()),
    BaseOwnedDatum::Date(v) => OwnedDatum::Date(v),
    BaseOwnedDatum::Time(v) => OwnedDatum::Time(v),
    BaseOwnedDatum::TimeTz(v, off) => OwnedDatum::TimeTz(v, off),
    BaseOwnedDatum::Interval(v) => OwnedDatum::Interval(SqlInterval {
      month: v.month,
      day: v.day,
      micro: v.micro,
    }),
    BaseOwnedDatum::Vector(v) => OwnedDatum::Vector(v.into_boxed_slice()),
    BaseOwnedDatum::Oid(v) => OwnedDatum::Oid(v),
    BaseOwnedDatum::Jsonb(v) => OwnedDatum::Jsonb(OwnedJsonb::new(Box::from(v.as_bytes()))),
    BaseOwnedDatum::Inet(v) => match parse_inet_text(&v.to_string()) {
      Some(addr) => OwnedDatum::Inet(addr),
      None => OwnedDatum::Null,
    },
    BaseOwnedDatum::Numeric(v) => {
      let mut buf = Vec::new();
      v.write_text_bytes(&mut buf);
      OwnedDatum::Numeric(OwnedDecimal::new(buf.into_boxed_slice()))
    }
    BaseOwnedDatum::Array(v) => OwnedDatum::Array(OwnedArray::new(Box::from(v.as_bytes()))),
  }
}

fn to_spi_sql_result(res: EngineSqlResult) -> SpiSqlResult {
  SpiSqlResult {
    col_name_li: res.col_name_li.into_iter().map(Box::from).collect(),
    col_ty_li: res.col_ty_li.into_iter().map(to_spi_sql_type).collect(),
    row_li: res
      .row_li
      .into_iter()
      .map(|row| SpiSqlRow {
        value_li: row.value_li.into_iter().map(to_spi_datum).collect(),
      })
      .collect(),
    affected_row_cnt: res.affected_row_cnt,
  }
}

#[inline]
fn to_spi_err(err: EnginePluginErr) -> SpiPluginErr {
  SpiPluginErr::diag(err.sqlstate, err.message.into_boxed_str())
}

#[inline]
fn fresh_abort_token(aborted: bool) -> AbortToken {
  let src = AbortSource::new();
  if aborted {
    src.abort();
  }
  src.token()
}

/// Zero-cost adapter exposing any [`anydb_engine_spi::PluginHost`] as [`anydb_spi_plugin::PluginHost`].
#[repr(transparent)]
pub struct SpiHostBridge<'a, H: ?Sized>(pub &'a mut H);

impl<H: EnginePluginHost + ?Sized> SpiPluginHost for SpiHostBridge<'_, H> {
  async fn query_sql(
    &mut self,
    sql: &str,
    read_only: bool,
    max_row: u64,
  ) -> SpiResult<SpiSqlResult> {
    self
      .0
      .exec_sql(sql, read_only, max_row)
      .map(to_spi_sql_result)
      .map_err(to_spi_err)
  }

  #[inline]
  fn get_guc(&self, name: &str) -> Option<Cow<'_, str>> {
    self.0.get_guc(name)
  }

  #[inline]
  fn set_guc(&mut self, name: &str, value: &str) -> SpiResult<()> {
    self.0.set_guc(name, value).map_err(to_spi_err)
  }

  #[inline]
  fn abort_token(&self) -> AbortToken {
    fresh_abort_token(self.0.is_aborted())
  }

  #[inline]
  fn tenant_id(&self) -> TenantId {
    to_spi_tenant_id(self.0.scope().org_id)
  }

  #[inline]
  fn db_id(&self) -> SpiDatabaseId {
    SpiDatabaseId::new(self.0.scope().db_id.get())
  }

  #[inline]
  fn scope(&self) -> SpiScope {
    to_spi_scope(self.0.scope())
  }
}

/// Zero-cost adapter exposing [`LocalPluginCallCtx`] as [`anydb_spi_plugin::PluginHost`].
///
/// Unlike the generic [`SpiHostBridge`], this wrapper clones the attached
/// [`AbortToken`] directly so callers keep observing external cancellations.
#[repr(transparent)]
pub struct LocalHostBridge<'ctx, 'a>(pub &'ctx mut LocalPluginCallCtx<'a>);

impl SpiPluginHost for LocalHostBridge<'_, '_> {
  async fn query_sql(
    &mut self,
    sql: &str,
    read_only: bool,
    max_row: u64,
  ) -> SpiResult<SpiSqlResult> {
    EnginePluginHost::exec_sql(self.0, sql, read_only, max_row)
      .map(to_spi_sql_result)
      .map_err(to_spi_err)
  }

  #[inline]
  fn get_guc(&self, name: &str) -> Option<Cow<'_, str>> {
    EnginePluginHost::get_guc(self.0, name)
  }

  #[inline]
  fn set_guc(&mut self, name: &str, value: &str) -> SpiResult<()> {
    EnginePluginHost::set_guc(self.0, name, value).map_err(to_spi_err)
  }

  #[inline]
  fn abort_token(&self) -> AbortToken {
    if let Some(tok) = self.0.abort_token()
      && (!EnginePluginHost::is_aborted(self.0) || tok.is_aborted())
    {
      return tok.clone();
    }
    fresh_abort_token(EnginePluginHost::is_aborted(self.0))
  }

  #[inline]
  fn tenant_id(&self) -> TenantId {
    to_spi_tenant_id(EnginePluginHost::scope(self.0).org_id)
  }

  #[inline]
  fn db_id(&self) -> SpiDatabaseId {
    SpiDatabaseId::new(EnginePluginHost::scope(self.0).db_id.get())
  }

  #[inline]
  fn scope(&self) -> SpiScope {
    to_spi_scope(EnginePluginHost::scope(self.0))
  }
}

fn resolve_manifest(registry: &PluginRegistry, name: &str) -> Option<SpiManifest> {
  let builtin = registry.builtin_manifest(name);
  if let Some(ext) = registry.installed(name) {
    return Some(to_spi_manifest_from_installed(ext, builtin));
  }
  builtin.map(to_spi_manifest)
}

fn resolve_func_typed(
  registry: &PluginRegistry,
  name: &str,
  arg_ty_li: &[SpiSqlType],
) -> Option<SpiFuncDef> {
  let base_arg_li: Vec<BaseSqlType> = arg_ty_li.iter().copied().map(to_base_sql_type).collect();
  registry
    .resolve_func_typed(name, &base_arg_li)
    .map(to_spi_func_def)
}

/// Zero-cost read-only adapter exposing [`PluginRegistry`] as [`anydb_spi_plugin::PluginCatalogView`].
#[repr(transparent)]
pub struct SpiCatalogBridge<'a>(pub &'a PluginRegistry);

impl SpiCatalogView for SpiCatalogBridge<'_> {
  #[inline]
  fn manifest(&self, name: &str) -> Option<SpiManifest> {
    resolve_manifest(self.0, name)
  }

  #[inline]
  fn resolve_func(&self, name: &str, arg_cnt: usize) -> Option<SpiFuncDef> {
    self.0.resolve_func(name, arg_cnt).map(to_spi_func_def)
  }

  #[inline]
  fn func_returns_set(&self, name: &str, arg_cnt: usize) -> bool {
    self
      .0
      .resolve_func(name, arg_cnt)
      .is_some_and(EngineFuncDef::returns_set)
  }

  #[inline]
  fn resolve_func_typed(&self, name: &str, arg_ty_li: &[SpiSqlType]) -> Option<SpiFuncDef> {
    resolve_func_typed(self.0, name, arg_ty_li)
  }

  #[inline]
  fn resolve_op(
    &self,
    symbol: &str,
    left_ty: Option<SpiSqlType>,
    right_ty: SpiSqlType,
  ) -> Option<SpiOpDef> {
    self
      .0
      .resolve_op(
        symbol,
        left_ty.map(to_base_sql_type),
        to_base_sql_type(right_ty),
      )
      .map(to_spi_op_def)
  }

  #[inline]
  fn resolve_type(&self, name: &str) -> Option<SpiTypeDef> {
    self.0.resolve_type(name).map(to_spi_type_def)
  }

  #[inline]
  fn get_guc(&self, name: &str) -> Option<Box<str>> {
    self.0.get_guc(name).map(Box::from)
  }
}

/// Zero-cost mutable adapter exposing [`PluginRegistry`] as [`anydb_spi_plugin::PluginRegistryView`].
#[repr(transparent)]
pub struct SpiRegistryBridge<'a>(pub &'a mut PluginRegistry);

impl SpiCatalogView for SpiRegistryBridge<'_> {
  #[inline]
  fn manifest(&self, name: &str) -> Option<SpiManifest> {
    resolve_manifest(self.0, name)
  }

  #[inline]
  fn resolve_func(&self, name: &str, arg_cnt: usize) -> Option<SpiFuncDef> {
    self.0.resolve_func(name, arg_cnt).map(to_spi_func_def)
  }

  #[inline]
  fn func_returns_set(&self, name: &str, arg_cnt: usize) -> bool {
    self
      .0
      .resolve_func(name, arg_cnt)
      .is_some_and(EngineFuncDef::returns_set)
  }

  #[inline]
  fn resolve_func_typed(&self, name: &str, arg_ty_li: &[SpiSqlType]) -> Option<SpiFuncDef> {
    resolve_func_typed(self.0, name, arg_ty_li)
  }

  #[inline]
  fn resolve_op(
    &self,
    symbol: &str,
    left_ty: Option<SpiSqlType>,
    right_ty: SpiSqlType,
  ) -> Option<SpiOpDef> {
    self
      .0
      .resolve_op(
        symbol,
        left_ty.map(to_base_sql_type),
        to_base_sql_type(right_ty),
      )
      .map(to_spi_op_def)
  }

  #[inline]
  fn resolve_type(&self, name: &str) -> Option<SpiTypeDef> {
    self.0.resolve_type(name).map(to_spi_type_def)
  }

  #[inline]
  fn get_guc(&self, name: &str) -> Option<Box<str>> {
    self.0.get_guc(name).map(Box::from)
  }
}

impl SpiRegistryView for SpiRegistryBridge<'_> {
  #[inline]
  fn set_guc(&mut self, name: &str, value: &str) -> SpiResult<()> {
    self.0.set_guc(name, value);
    Ok(())
  }

  #[inline]
  fn active_scope(&self) -> SpiScope {
    to_spi_scope(self.0.active_scope())
  }
}
