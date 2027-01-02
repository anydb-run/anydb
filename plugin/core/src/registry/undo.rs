//! Savepoint-aware reverse operations for `PluginDelta`.

use std::{borrow::Cow, rc::Rc};

use anydb_spi_plugin::{PluginGucDef, PluginIndexAmDef, PluginOpDef, PluginScope, PluginTypeDef};

use super::{PluginRegistry, PluginTarget};
use crate::{
  def::PluginFuncDef,
  name::{ExtName, NameFold},
  scope::{DbPluginState, InstalledSnapshot, PluginUndoOp},
};

impl PluginRegistry {
  /// Applies reverse operations to exactly one database scope.
  pub fn apply_undo_li_in(&mut self, scope: PluginScope, op_li: Vec<PluginUndoOp>) {
    self.apply_undo_target(PluginTarget::Scope(scope), op_li);
  }

  pub(super) fn apply_undo_target(&mut self, target: PluginTarget, op_li: Vec<PluginUndoOp>) {
    for op in op_li {
      match op {
        PluginUndoOp::RemoveFunc(func) => {
          if let Some(state) = self.target_state_exists_mut(target) {
            state.materialize_builtins();
            state.remove_func_sig(&func.name, &func.arg_ty_li, func.variadic);
          }
        }
        PluginUndoOp::RestoreFunc(func) => register_func_into(self.target_state_mut(target), func),
        PluginUndoOp::RemoveOp(op) => {
          if let Some(state) = self.target_state_exists_mut(target) {
            state.materialize_builtins();
            state.remove_op(&op);
          }
        }
        PluginUndoOp::RestoreOp(op) => register_op_into(self.target_state_mut(target), op),
        PluginUndoOp::RemoveType(name) => {
          if let Some(state) = self.target_state_exists_mut(target) {
            state.materialize_builtins();
            state.type_map.remove(NameFold::plain(&name).as_str());
          }
        }
        PluginUndoOp::RestoreType(ty) => register_type_into(self.target_state_mut(target), ty),
        PluginUndoOp::RemoveGuc(name) => {
          let key = NameFold::plain(&name);
          if let Some(state) = self.target_state_exists_mut(target) {
            state.materialize_builtins();
            state.guc_map.remove(key.as_str());
            state.guc_def_map.remove(key.as_str());
          }
        }
        PluginUndoOp::RestoreGuc(guc) => register_guc_into(self.target_state_mut(target), guc),
        PluginUndoOp::RemoveIndexAm(am) => {
          if let Some(state) = self.target_state_exists_mut(target) {
            state.materialize_builtins();
            state.remove_index_am(&am);
          }
        }
        PluginUndoOp::RestoreIndexAm(am) => {
          merge_index_am_into(self.target_state_mut(target), &am);
        }
        PluginUndoOp::RemoveInstalled(name) => {
          if let Some(state) = self.target_state_exists_mut(target)
            && let Some(ext) = state.remove(&name)
          {
            state.remove_owned(&ext);
          }
        }
        PluginUndoOp::RestoreInstalled(snapshot) => {
          restore_snapshot_into(self, target, *snapshot);
        }
      }
    }
    if let PluginTarget::Scope(scope) = target {
      self.prune_if_empty(scope);
    }
  }
}

fn restore_snapshot_into(
  registry: &mut PluginRegistry,
  target: PluginTarget,
  snapshot: InstalledSnapshot,
) {
  let state = registry.target_state_mut(target);
  for func in snapshot.func_li {
    register_func_into(state, func);
  }
  for op in snapshot.op_li {
    register_op_into(state, op);
  }
  for ty in snapshot.type_li {
    register_type_into(state, ty);
  }
  for guc in snapshot.guc_li {
    register_guc_into(state, guc);
  }
  for am in &snapshot.index_am_li {
    merge_index_am_into(state, am);
  }
  state.insert(snapshot.ext);
}

pub(super) fn register_func_into(state: &mut DbPluginState, mut func: PluginFuncDef) {
  func.name = Cow::Owned(func.name.to_ascii_lowercase());
  register_shared_func_into(state, Rc::new(func));
}

pub(super) fn register_shared_func_into(state: &mut DbPluginState, func: Rc<PluginFuncDef>) {
  let entry = state
    .func_map
    .entry(ExtName::lower(func.name.as_ref()))
    .or_default();
  if let Some(existing) = entry
    .iter_mut()
    .find(|prev| prev.arg_ty_li == func.arg_ty_li && prev.variadic == func.variadic)
  {
    *existing = func;
  } else {
    entry.push(func);
  }
}

pub(super) fn register_op_into(state: &mut DbPluginState, op: PluginOpDef) {
  register_shared_op_into(state, Rc::new(op));
}

pub(super) fn register_shared_op_into(state: &mut DbPluginState, op: Rc<PluginOpDef>) {
  let entry = state
    .op_map
    .entry(ExtName::lower(op.symbol.as_ref()))
    .or_default();
  if let Some(existing) = entry
    .iter_mut()
    .find(|prev| prev.left_ty == op.left_ty && prev.right_ty == op.right_ty)
  {
    *existing = op;
  } else {
    entry.push(op);
  }
}

pub(super) fn register_type_into(state: &mut DbPluginState, mut ty: PluginTypeDef) {
  ty.name = Cow::Owned(ty.name.to_ascii_lowercase());
  state.type_map.insert(ExtName::lower(&ty.name), ty);
}

pub(super) fn register_guc_into(state: &mut DbPluginState, mut guc: PluginGucDef) {
  guc.name = Cow::Owned(guc.name.to_ascii_lowercase());
  let key = ExtName::lower(&guc.name);
  state
    .guc_map
    .entry(key.clone())
    .or_insert_with(|| guc.default_val.to_string());
  state.guc_def_map.insert(key, guc);
}

pub(super) fn merge_index_am_into(state: &mut DbPluginState, am: &PluginIndexAmDef) {
  let key = ExtName::lower(&am.name);
  let entry = state
    .index_am_map
    .entry(key.clone())
    .or_insert_with(|| PluginIndexAmDef {
      name: Cow::Owned(key.as_str().to_owned()),
      opclass_li: Cow::Owned(Vec::new()),
    });
  for opclass in am.opclass_li.iter() {
    if !entry.opclass_li.contains(opclass) {
      entry.opclass_li.to_mut().push(opclass.clone());
    }
  }
}
