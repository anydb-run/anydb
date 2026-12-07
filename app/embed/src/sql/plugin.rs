//! Plugin transaction scope, savepoints and undo.

use super::*;

impl EmbedSqlSession {
  /// Database scope owned by this authenticated session.
  pub(super) fn plugin_scope(&self) -> PluginScope {
    PluginScope::new(self.auth.tenant_id, self.auth.db_id)
  }

  /// Selects this session's database view for scope-less registry lookups.
  pub(super) fn sync_plugin_scope(&self) {
    self
      .engine
      .plugin_reg
      .borrow_mut()
      .set_scope(self.plugin_scope());
  }

  /// Ensures an explicit transaction owns a plugin undo log.
  pub(super) fn ensure_plugin_txn(&mut self) {
    let scope = self.plugin_scope();
    if self.plugin_txn.is_none() {
      self.plugin_txn = Some(Rc::new(RefCell::new(PluginTxnState::new(scope))));
    }
    self.sync_plugin_scope();
  }

  /// Applies every plugin undo operation after `delta_mark`/`db_mark`.
  pub(super) async fn rollback_plugin_to(
    &mut self,
    delta_mark: usize,
    db_mark: usize,
    budget: TimeoutBudget,
  ) {
    let Some(state_rc) = self.plugin_txn.as_ref().map(Rc::clone) else {
      return;
    };
    let mut undone_li: Vec<DbUndoOp> = Vec::new();
    {
      let mut state = state_rc.borrow_mut();
      let scope = state.delta.scope();
      let registry_op_li = state.delta.rollback_to(delta_mark);
      self
        .engine
        .plugin_reg
        .borrow_mut()
        .apply_undo_li_in(scope, registry_op_li);
      while state.db_undo_li.len() > db_mark {
        if let Some(op) = state.db_undo_li.pop() {
          undone_li.push(op);
        }
      }
    }
    for op in &undone_li {
      apply_db_undo_op(&self.engine.plugin_host, op);
    }
    self.reconcile_plugin_catalog(&undone_li, budget).await;
  }

  /// Restores `SYS_META_EXT` rows touched by `undone_li` to their previous state.
  pub(super) async fn reconcile_plugin_catalog(
    &self,
    undone_li: &[DbUndoOp],
    budget: TimeoutBudget,
  ) {
    reconcile_plugin_undo(&self.engine, undone_li, budget).await;
  }

  /// Reverts the whole plugin transaction without awaiting catalog cleanup.
  pub(super) fn rollback_plugin_in_memory(&mut self) {
    let Some(state_rc) = self.plugin_txn.as_ref().map(Rc::clone) else {
      return;
    };
    let mut state = state_rc.borrow_mut();
    let scope = state.delta.scope();
    let registry_op_li = state.delta.take_all();
    self
      .engine
      .plugin_reg
      .borrow_mut()
      .apply_undo_li_in(scope, registry_op_li);
    while let Some(op) = state.db_undo_li.pop() {
      apply_db_undo_op(&self.engine.plugin_host, &op);
    }
  }

  /// Ends the plugin transaction, rolling it back when requested.
  pub(super) async fn finish_plugin_txn(&mut self, commit: bool, budget: TimeoutBudget) {
    if !commit {
      self.rollback_plugin_to(0, 0, budget).await;
    }
    self.plugin_txn = None;
    self.plugin_savepoint_li.clear();
  }
}
/// Restores `SYS_META_EXT` rows touched by `undone_li` to their previous state.
pub(crate) async fn reconcile_plugin_undo(
  engine: &EngineCtx,
  undone_li: &[DbUndoOp],
  budget: TimeoutBudget,
) {
  for op in undone_li {
    match op {
      DbUndoOp::Ext {
        scope,
        name: _,
        prev,
        next,
      } => match prev {
        Some((schema_id, object_id, record)) => {
          let obj = extension_object(scope.tenant_id, scope.db_id, *schema_id, *object_id, record);
          let _ = engine.catalog.put_extension(&obj, budget).await;
          if let Some((next_schema, next_object)) = next
            && (*next_schema, *next_object) != (*schema_id, *object_id)
          {
            let _ = delete_ext_row(
              &engine.catalog,
              scope.tenant_id,
              scope.db_id,
              *next_schema,
              *next_object,
              budget,
            )
            .await;
          }
        }
        None => {
          if let Some((schema_id, object_id)) = next {
            let _ = delete_ext_row(
              &engine.catalog,
              scope.tenant_id,
              scope.db_id,
              *schema_id,
              *object_id,
              budget,
            )
            .await;
          }
        }
      },
      DbUndoOp::CFuncMeta {
        scope,
        name,
        prev,
        next,
      } => match prev {
        // A dropped function must reappear in `SYS_META_EXT`: the restored
        // in-memory record is re-encoded at its original locator so a later
        // catalog reload keeps the function alive.
        Some((schema_id, object_id)) => {
          if let Some(record) =
            engine
              .plugin_host
              .c_func_record_of(scope.tenant_id, scope.db_id, name)
          {
            let key = MetaKey {
              tenant_id: scope.tenant_id,
              db_id: scope.db_id,
              schema_id: *schema_id,
              object_id: *object_id,
            };
            let _ = persist_c_func_row(&engine.catalog, key, &record, budget).await;
          }
          if let Some((next_schema, next_object)) = next
            && (*next_schema, *next_object) != (*schema_id, *object_id)
          {
            let _ = delete_ext_row(
              &engine.catalog,
              scope.tenant_id,
              scope.db_id,
              *next_schema,
              *next_object,
              budget,
            )
            .await;
          }
        }
        None => {
          if let Some((schema_id, object_id)) = next {
            let _ = delete_ext_row(
              &engine.catalog,
              scope.tenant_id,
              scope.db_id,
              *schema_id,
              *object_id,
              budget,
            )
            .await;
          }
        }
      },
      DbUndoOp::CFuncLoaded { .. } => {}
    }
  }
}
