//! Per-core `!Send` plugin host, catalog view, and registry view traits.

use std::borrow::Cow;

use anydb_spi_type::{DatabaseId, OwnedDatum, SqlType, TenantId};
use hio_sync::AbortToken;

use crate::{
  def::{PluginFuncDef, PluginManifest, PluginOpDef, PluginScope, PluginSqlResult, PluginTypeDef},
  error::{PluginErr, PluginResult},
};

/// Synchronous session host seam exposed to extensions during lifecycle hooks and SQL calls.
pub trait PluginHost {
  /// Executes an internal SQL statement under the active transaction and catalog context.
  ///
  /// `max_row == 0` means no row limit.
  fn exec_sql(&mut self, sql: &str, read_only: bool, max_row: u64)
  -> PluginResult<PluginSqlResult>;

  /// Evaluates a scalar SQL expression using [`Self::exec_sql`].
  ///
  /// Returns [`PluginErr::ScriptExec`] when the statement returns zero rows or
  /// zero columns instead of silently fabricating `OwnedDatum::Null`.
  fn eval_expr(&mut self, expr_sql: &str) -> PluginResult<OwnedDatum> {
    let result = self.exec_sql(expr_sql, true, 1)?;
    let Some(row) = result.row_li.into_iter().next() else {
      return Err(PluginErr::ScriptExec(
        format!("eval_expr returned zero rows for `{expr_sql}`").into(),
      ));
    };
    let Some(val) = row.value_li.into_iter().next() else {
      return Err(PluginErr::ScriptExec(
        format!("eval_expr returned zero columns for `{expr_sql}`").into(),
      ));
    };
    Ok(val)
  }

  /// Reads one session or extension GUC setting if defined.
  fn get_guc(&self, name: &str) -> Option<Cow<'_, str>>;

  /// Writes one session or extension GUC setting.
  fn set_guc(&mut self, name: &str, value: &str);

  /// Returns the cooperative per-core abort token for the active statement.
  fn abort_token(&self) -> AbortToken;

  /// Returns `true` when cancellation or statement timeout has fired.
  #[inline]
  fn is_aborted(&self) -> bool {
    self.abort_token().is_aborted()
  }

  /// Returns the tenant owning the active session.
  fn tenant_id(&self) -> TenantId;

  /// Returns the database owning the active session.
  fn db_id(&self) -> DatabaseId;

  /// Returns the `(tenant, database, generation)` scope of the active session.
  #[inline]
  fn scope(&self) -> PluginScope {
    PluginScope::new(self.tenant_id(), self.db_id())
  }
}

/// Read-only extension catalog lookup seam consumed by SQL bind and execution.
///
/// Implementations return owned descriptors so the trait remains independent of
/// concrete borrow disciplines (`RefCell`, scope maps, or static tables).
pub trait PluginCatalogView {
  /// Resolves one extension manifest by canonical name.
  fn manifest(&self, name: &str) -> Option<PluginManifest>;

  /// Resolves one function overload by name and argument count.
  fn resolve_func(&self, name: &str, arg_cnt: usize) -> Option<PluginFuncDef>;

  /// Reports whether the matching overload yields a set of rows.
  fn func_returns_set(&self, name: &str, arg_cnt: usize) -> bool;

  /// Resolves one typed function overload by exact argument types.
  fn resolve_func_typed(&self, name: &str, arg_ty_li: &[SqlType]) -> Option<PluginFuncDef>;

  /// Resolves one operator definition by token and operand types.
  fn resolve_op(
    &self,
    symbol: &str,
    left_ty: Option<SqlType>,
    right_ty: SqlType,
  ) -> Option<PluginOpDef>;

  /// Resolves one custom type descriptor by canonical name.
  fn resolve_type(&self, name: &str) -> Option<PluginTypeDef>;

  /// Reads one extension GUC value.
  fn get_guc(&self, name: &str) -> Option<Box<str>>;

  /// Borrows one extension manifest by canonical name without hot-path cloning.
  fn with_manifest<R>(&self, name: &str, f: impl FnOnce(&PluginManifest) -> R) -> Option<R>
  where
    Self: Sized,
  {
    self.manifest(name).map(|m| f(&m))
  }

  /// Borrows one function overload by name and argument count without cloning.
  fn with_func<R>(
    &self,
    name: &str,
    arg_cnt: usize,
    f: impl FnOnce(&PluginFuncDef) -> R,
  ) -> Option<R>
  where
    Self: Sized,
  {
    self.resolve_func(name, arg_cnt).map(|def| f(&def))
  }

  /// Borrows one typed function overload by exact argument types without cloning.
  fn with_func_typed<R>(
    &self,
    name: &str,
    arg_ty_li: &[SqlType],
    f: impl FnOnce(&PluginFuncDef) -> R,
  ) -> Option<R>
  where
    Self: Sized,
  {
    self.resolve_func_typed(name, arg_ty_li).map(|def| f(&def))
  }

  /// Borrows one operator definition by token and operand types without cloning.
  fn with_op<R>(
    &self,
    symbol: &str,
    left_ty: Option<SqlType>,
    right_ty: SqlType,
    f: impl FnOnce(&PluginOpDef) -> R,
  ) -> Option<R>
  where
    Self: Sized,
  {
    self.resolve_op(symbol, left_ty, right_ty).map(|op| f(&op))
  }

  /// Borrows one custom type descriptor by canonical name without cloning.
  fn with_type<R>(&self, name: &str, f: impl FnOnce(&PluginTypeDef) -> R) -> Option<R>
  where
    Self: Sized,
  {
    self.resolve_type(name).map(|ty| f(&ty))
  }

  /// Borrows one extension GUC value without allocating a `Box<str>`.
  fn with_guc<R>(&self, name: &str, f: impl FnOnce(&str) -> R) -> Option<R>
  where
    Self: Sized,
  {
    self.get_guc(name).map(|val| f(&val))
  }
}

/// Per-query mutable view over the extension registry and session GUCs.
pub trait PluginRegistryView: PluginCatalogView {
  /// Writes one extension GUC value.
  fn set_guc(&mut self, name: &str, value: &str);

  /// Returns the active `(tenant, database, generation)` scope.
  fn active_scope(&self) -> PluginScope;
}
