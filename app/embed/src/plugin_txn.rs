//! Transaction-scoped plugin undo log shared by the extension registry and the
//! per-database embedding state.

use anydb_base::{SchemaId, SqlType};
use anydb_plugin_spi::{PluginDelta, PluginScope};

use crate::plugin_host::{EmbedPluginHost, PersistedCFunc, PersistedExtension};

/// One in-memory plugin-view mutation that a transaction rollback must revert.
#[derive(Debug, Clone)]
pub(crate) enum DbUndoOp {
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
  /// Registry reverse operations for the active `(tenant, database)`.
  pub(crate) delta: PluginDelta,
  /// Per-database view reverse operations.
  pub(crate) db_undo_li: Vec<DbUndoOp>,
}

impl PluginTxnState {
  /// Opens an empty transaction log for `scope`.
  #[must_use]
  pub(crate) fn new(scope: PluginScope) -> Self {
    Self {
      delta: PluginDelta::new(scope),
      db_undo_li: Vec::new(),
    }
  }

  /// Current registry/database-view undo marks.
  #[must_use]
  pub(crate) fn mark(&self) -> (usize, usize) {
    (self.delta.savepoint(), self.db_undo_li.len())
  }
}

/// Reverts one in-memory `EmbedDbState` mutation recorded by a transaction.
pub(crate) fn apply_db_undo_op(host: &EmbedPluginHost, op: &DbUndoOp) {
  match op {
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
