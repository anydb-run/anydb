//! Per-core `!Send` plugin host, catalog view, and registry view traits.

use std::borrow::Cow;

use anydb_spi_type::{DatabaseId, NodePluginCfg, OwnedDatum, SqlType, TenantId};
use hio_sync::{AbortSource, AbortToken};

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

  /// Returns node-level plugin configuration set by the operator.
  ///
  /// Unlike a session GUC, this value is read-only for tenants: a session can
  /// never raise a node-wide resource ceiling.
  fn node_plugin_cfg(&self) -> NodePluginCfg {
    NodePluginCfg::default()
  }

  /// Writes one session or extension GUC setting.
  fn set_guc(&mut self, name: &str, value: &str);

  /// Reads one `real`-typed GUC value, returning `None` when unset.
  ///
  /// Values are validated on assignment (see [`crate::PluginGucDef::check`]),
  /// so hosts memoize the parsed value per statement epoch; the default parses
  /// on every call.
  fn get_guc_f32(&self, name: &str) -> Option<f32> {
    self.get_guc(name)?.trim().parse().ok()
  }

  /// Returns the cooperative per-core abort token for the active statement.
  fn abort_token(&self) -> AbortToken;

  /// Returns `true` when cancellation or statement timeout has fired.
  #[inline]
  fn is_aborted(&self) -> bool {
    self.abort_token().is_aborted()
  }

  /// Returns the tenant owning the active session.
  fn tenant_id(&self) -> TenantId;

  /// Returns the authenticated principal identifier of the active session, when available.
  fn session_principal_id(&self) -> Option<u64> {
    None
  }

  /// Returns the database owning the active session.
  fn db_id(&self) -> DatabaseId;

  /// Returns the `(tenant, database, generation)` scope of the active session.
  #[inline]
  fn scope(&self) -> PluginScope {
    PluginScope::new(self.tenant_id(), self.db_id())
  }
}

/// Snapshot of the extension `(name, value)` GUC pairs visible to one call.
///
/// The alias keeps the signature of the off-core host constructor readable.
pub type GucEntryLi = Vec<(Box<str>, Box<str>)>;

/// Static cancellation token observed by [`ComputeHost`] without dynamic closure boxing.
pub trait CancelFlag {
  /// Returns `true` once the caller or awaiting statement has canceled execution.
  fn is_canceled(&self) -> bool;
}

/// Default [`CancelFlag`] that never signals cancellation.
#[derive(Debug, Clone, Copy, Default)]
pub struct NeverCancel;

impl CancelFlag for NeverCancel {
  #[inline]
  fn is_canceled(&self) -> bool {
    false
  }
}

impl CancelFlag for bool {
  #[inline]
  fn is_canceled(&self) -> bool {
    *self
  }
}

/// Host snapshot handed to a compute-intensive scalar running off its core.
///
/// The live [`PluginHost`] is bound to the owning core and never crosses a
/// thread boundary. Hosts therefore capture the call scope and every extension
/// GUC value up front and offloaded scalars observe them through this snapshot.
pub struct ComputeHost<C: CancelFlag = NeverCancel> {
  scope: PluginScope,
  /// Statically typed cancellation token raised when the awaiting statement stops waiting.
  cancel: C,
  /// Captured `(name, value)` pairs of the extension GUCs visible to the call.
  guc_li: GucEntryLi,
  /// Node-level plugin configuration captured before the core handoff.
  node_cfg: NodePluginCfg,
}

impl<C: CancelFlag> ComputeHost<C> {
  /// Builds a snapshot for `scope` carrying the pre-resolved GUC values and the
  /// statically typed cancellation flag shared with the awaiting statement.
  #[must_use]
  pub fn new(scope: PluginScope, cancel: C, guc_li: GucEntryLi) -> Self {
    Self {
      scope,
      cancel,
      guc_li,
      node_cfg: NodePluginCfg::default(),
    }
  }

  /// Attaches the node-level plugin configuration of the owning engine.
  #[must_use]
  pub const fn with_node_plugin_cfg(mut self, node_cfg: NodePluginCfg) -> Self {
    self.node_cfg = node_cfg;
    self
  }
}

impl<C: CancelFlag> PluginHost for ComputeHost<C> {
  fn exec_sql(
    &mut self,
    _sql: &str,
    _read_only: bool,
    _max_row: u64,
  ) -> PluginResult<PluginSqlResult> {
    Err(PluginErr::diag(
      "0A000",
      "SPI execution is unavailable for an offloaded compute scalar",
    ))
  }

  fn get_guc(&self, name: &str) -> Option<Cow<'_, str>> {
    self
      .guc_li
      .iter()
      .find(|(key, _)| key.eq_ignore_ascii_case(name))
      .map(|(_, value)| Cow::Borrowed(value.as_ref()))
  }

  fn node_plugin_cfg(&self) -> NodePluginCfg {
    self.node_cfg
  }

  fn set_guc(&mut self, name: &str, value: &str) {
    match self
      .guc_li
      .iter_mut()
      .find(|(key, _)| key.eq_ignore_ascii_case(name))
    {
      Some((_, slot)) => *slot = Box::from(value),
      None => self.guc_li.push((Box::from(name), Box::from(value))),
    }
  }

  fn abort_token(&self) -> AbortToken {
    // Abort tokens stay core-local, so offloaded work observes cancellation
    // through `is_aborted` backed by the shared flag instead.
    AbortSource::new().token()
  }

  fn is_aborted(&self) -> bool {
    self.cancel.is_canceled()
  }

  fn tenant_id(&self) -> TenantId {
    self.scope.tenant_id
  }

  fn db_id(&self) -> DatabaseId {
    self.scope.db_id
  }

  fn scope(&self) -> PluginScope {
    self.scope
  }
}

/// Read-only extension catalog lookup seam consumed by SQL bind and execution.
///
/// Implementations lend descriptors and GUC values directly from their backing
/// storage so read-only callers inspect fields without cloning, while callers
/// that outlive a `RefCell` borrow clone or cache explicitly.
pub trait PluginCatalogView {
  /// Resolves one extension manifest by canonical name.
  fn manifest(&self, name: &str) -> Option<&PluginManifest>;

  /// Resolves one function overload by name and argument count.
  fn resolve_func(&self, name: &str, arg_cnt: usize) -> Option<&PluginFuncDef>;

  /// Reports whether the matching overload yields a set of rows.
  #[inline]
  fn func_returns_set(&self, name: &str, arg_cnt: usize) -> bool {
    self
      .resolve_func(name, arg_cnt)
      .is_some_and(|def| def.returns_set)
  }

  /// Resolves one typed function overload by exact argument types.
  fn resolve_func_typed(&self, name: &str, arg_ty_li: &[SqlType]) -> Option<&PluginFuncDef>;

  /// Resolves one operator definition by token and operand types.
  fn resolve_op(
    &self,
    symbol: &str,
    left_ty: Option<SqlType>,
    right_ty: SqlType,
  ) -> Option<&PluginOpDef>;

  /// Resolves one custom type descriptor by canonical name.
  fn resolve_type(&self, name: &str) -> Option<&PluginTypeDef>;

  /// Reads one extension GUC value.
  fn get_guc(&self, name: &str) -> Option<&str>;
}

/// Per-query mutable view over the extension registry and session GUCs.
pub trait PluginRegistryView: PluginCatalogView {
  /// Writes one extension GUC value.
  fn set_guc(&mut self, name: &str, value: &str);

  /// Returns the active `(tenant, database, generation)` scope.
  fn active_scope(&self) -> PluginScope;
}
