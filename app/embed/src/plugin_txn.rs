//! Transaction-scoped plugin undo log shared by the extension registry and the
//! per-database embedding state.

use anydb_base::{SchemaId, SqlType, TimeoutBudget};
use anydb_plugin_spi::{PluginScope, PluginUndoOp};

use crate::{
  engine::EngineCtx,
  plugin_host::{EmbedPluginHost, PersistedCFunc, PersistedExtension},
  sql::reconcile_plugin_undo,
};

/// One in-memory plugin-view mutation that a transaction rollback must revert.
#[derive(Debug, Clone)]
pub(crate) enum DbUndoOp {
  /// One registry reverse operation queued for this transaction.
  Registry(PluginUndoOp),
  /// Extension record/locator changed from `prev` to `next`.
  Ext {
    scope: PluginScope,
    name: String,
    prev: Option<(SchemaId, u64, PersistedExtension)>,
    next: Option<(SchemaId, u64)>,
  },
  /// C-function locator changed from `prev` to `next`.
  CFuncMeta {
    scope: PluginScope,
    name: String,
    prev: Option<(SchemaId, u64)>,
    next: Option<(SchemaId, u64)>,
  },
  /// One loaded C-function record changed; `prev` restores the rollback view.
  CFuncLoaded {
    scope: PluginScope,
    name: String,
    prev: Option<PersistedCFunc>,
  },
}

/// Transaction-scoped plugin undo log shared by the registry and `EmbedDbState`.
#[derive(Debug)]
pub(crate) struct PluginTxnState {
  scope: PluginScope,
  /// Single reverse-operation log covering registry and database-view state.
  pub(crate) undo_li: Vec<DbUndoOp>,
}

impl PluginTxnState {
  /// Opens an empty transaction log for `scope`.
  #[must_use]
  pub(crate) fn new(scope: PluginScope) -> Self {
    Self {
      scope,
      undo_li: Vec::new(),
    }
  }

  /// Scope this log belongs to.
  #[inline]
  pub(crate) const fn scope(&self) -> PluginScope {
    self.scope
  }

  /// Current undo mark.
  #[must_use]
  pub(crate) fn mark(&self) -> usize {
    self.undo_li.len()
  }

  /// Queues one registry reverse operation.
  #[inline]
  pub(crate) fn push_registry(&mut self, op: PluginUndoOp) {
    self.undo_li.push(DbUndoOp::Registry(op));
  }

  /// Queues one database-view reverse operation.
  #[inline]
  pub(crate) fn push_db(&mut self, op: DbUndoOp) {
    self.undo_li.push(op);
  }

  /// Drops every operation after `mark` and returns them in reverse order.
  pub(crate) fn rollback_to(&mut self, mark: usize) -> Vec<DbUndoOp> {
    let mut op_li = self.undo_li.split_off(mark.min(self.undo_li.len()));
    op_li.reverse();
    op_li
  }

  /// Takes every queued operation in reverse execution order.
  pub(crate) fn take_all(&mut self) -> Vec<DbUndoOp> {
    self.rollback_to(0)
  }
}

/// Reverts one unified plugin undo list against the registry and the host.
pub(crate) async fn revert_plugin_undo(
  engine: &EngineCtx,
  scope: PluginScope,
  op_li: Vec<DbUndoOp>,
  budget: TimeoutBudget,
) {
  let mut db_li = Vec::new();
  for op in &op_li {
    apply_undo_one(engine, scope, op, &mut db_li);
  }
  reconcile_plugin_undo(engine, &db_li, budget).await;
}

/// Reverts one unified plugin undo list without awaiting catalog cleanup.
pub(crate) fn revert_plugin_undo_mem(engine: &EngineCtx, scope: PluginScope, op_li: Vec<DbUndoOp>) {
  let mut db_li = Vec::new();
  for op in &op_li {
    apply_undo_one(engine, scope, op, &mut db_li);
  }
}

/// Applies one undo operation, collecting database-view entries for reconciliation.
fn apply_undo_one(
  engine: &EngineCtx,
  scope: PluginScope,
  op: &DbUndoOp,
  db_li: &mut Vec<DbUndoOp>,
) {
  match op {
    DbUndoOp::Registry(op) => {
      engine
        .plugin_reg
        .borrow_mut()
        .apply_undo_li_in(scope, vec![op.clone()]);
    }
    other => {
      apply_db_undo_op(&engine.plugin_host, other);
      db_li.push(other.clone());
    }
  }
}

/// Reverts one in-memory `EmbedDbState` mutation recorded by a transaction.
pub(crate) fn apply_db_undo_op(host: &EmbedPluginHost, op: &DbUndoOp) {
  match op {
    DbUndoOp::Registry(_) => {}
    DbUndoOp::Ext {
      scope,
      name,
      prev,
      next: _,
    } => {
      let (tenant_id, db_id) = (scope.tenant_id, scope.db_id);
      match prev {
        Some((schema_id, object_id, record)) => {
          host.record_ext_meta(tenant_id, db_id, name, *schema_id, *object_id);
          host.record_ext_record(tenant_id, db_id, record);
        }
        None => {
          let _ = host.take_ext_meta(tenant_id, db_id, name);
          let _ = host.take_ext_record(tenant_id, db_id, name);
        }
      }
    }
    DbUndoOp::CFuncMeta {
      scope,
      name,
      prev,
      next: _,
    } => {
      let (tenant_id, db_id) = (scope.tenant_id, scope.db_id);
      match prev {
        Some((schema_id, object_id)) => {
          host.record_c_func_meta(tenant_id, db_id, name, *schema_id, *object_id);
        }
        None => {
          let _ = host.take_c_func_meta(tenant_id, db_id, name);
        }
      }
    }
    DbUndoOp::CFuncLoaded { scope, name, prev } => {
      host.restore_c_func_record(*scope, name, prev.clone());
    }
  }
}

/// Owned C-language function loading specification passed to
/// [`crate::plugin_host::EmbedPluginHost::load_c_func`].
#[derive(Debug, Clone)]
pub(crate) struct CFuncLoadReq {
  pub sql_name: String,
  pub module_path: String,
  pub link_symbol: String,
  pub arg_ty_li: Vec<SqlType>,
  pub ret_ty: SqlType,
  pub strict: bool,
  pub returns_set: bool,
  pub volatility: u8,
  /// Database view owning the loaded record.
  pub db_scope: PluginScope,
  /// `(tenant, database)` scope installed around every C ABI invocation.
  #[cfg(feature = "pg_abi")]
  pub scope: anydb_pg_abi::AbiScope,
}
