//! Savepoint-aware reverse operations for `PluginDelta`.

use std::borrow::Cow;

use super::{PluginRegistry, PluginTarget};
use crate::{
  def::{PluginGucDef, PluginIndexAmDef, PluginOpDef, PluginTypeDef, normalize_ext_name},
  func::PluginFuncDef,
  scope::{DbPluginState, InstalledSnapshot, PluginScope, PluginUndoOp},
};

impl PluginRegistry {
  /// Applies reverse operations in the order supplied by [`crate::PluginDelta`].
  pub fn apply_undo_li(&mut self, op_li: Vec<PluginUndoOp>) {
    self.apply_undo_target(PluginTarget::Scope(self.active_scope()), op_li);
  }

  /// Applies reverse operations to exactly one database scope.
  pub fn apply_undo_li_in(&mut self, scope: PluginScope, op_li: Vec<PluginUndoOp>) {
    self.apply_undo_target(PluginTarget::Scope(scope), op_li);
  }

  /// Applies reverse operations to one runtime view.
  pub(super) fn apply_undo_target(&mut self, target: PluginTarget, op_li: Vec<PluginUndoOp>) {
    for op in op_li {
      match op {
        PluginUndoOp::RemoveFunc(func) => {
          self
            .target_state_mut(target)
            .remove_func_sig(&func.name, &func.arg_ty_li, func.variadic);
        }
        PluginUndoOp::RestoreFunc(func) => register_func_into(self.target_state_mut(target), func),
        PluginUndoOp::RemoveOp(op) => self.target_state_mut(target).remove_op(&op),
        PluginUndoOp::RestoreOp(op) => register_op_into(self.target_state_mut(target), op),
        PluginUndoOp::RemoveType(name) => {
          self
            .target_state_mut(target)
            .type_map
            .remove(&normalize_type_key(&name));
        }
        PluginUndoOp::RestoreType(ty) => register_type_into(self.target_state_mut(target), ty),
        PluginUndoOp::RemoveGuc(name) => {
          let key = normalize_type_key(&name);
          let state = self.target_state_mut(target);
          state.guc_map.remove(&key);
          state.guc_def_map.remove(&key);
        }
        PluginUndoOp::RestoreGuc(guc) => register_guc_into(self.target_state_mut(target), guc),
        PluginUndoOp::RemoveIndexAm(am) => self.target_state_mut(target).remove_index_am(&am),
        PluginUndoOp::RestoreIndexAm(am) => {
          merge_index_am_into(self.target_state_mut(target), &am);
        }
        PluginUndoOp::RemoveInstalled(name) => {
          let key = normalize_ext_name(&name);
          if let Some(ext) = self.target_state_mut(target).remove(&key) {
            self.target_state_mut(target).remove_owned(&ext);
          }
        }
        PluginUndoOp::RestoreInstalled(snapshot) => {
          restore_snapshot_into(self, target, *snapshot);
        }
      }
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
  let entry = state.func_map.entry(func.name.to_string()).or_default();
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
  let entry = state.op_map.entry(op.symbol.to_string()).or_default();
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
  state.type_map.insert(ty.name.to_string(), ty);
}

pub(super) fn register_guc_into(state: &mut DbPluginState, mut guc: PluginGucDef) {
  guc.name = Cow::Owned(guc.name.to_ascii_lowercase());
  state
    .guc_map
    .entry(guc.name.to_string())
    .or_insert_with(|| guc.default_val.to_string());
  state.guc_def_map.insert(guc.name.to_string(), guc);
}

pub(super) fn merge_index_am_into(state: &mut DbPluginState, am: &PluginIndexAmDef) {
  let key = am.name.to_ascii_lowercase();
  let entry = state
    .index_am_map
    .entry(key.clone())
    .or_insert_with(|| PluginIndexAmDef {
      name: Cow::Owned(key),
      opclass_li: Cow::Owned(Vec::new()),
    });
  for opclass in am.opclass_li.iter() {
    if !entry.opclass_li.contains(opclass) {
      entry.opclass_li.to_mut().push(opclass.clone());
    }
  }
}

pub(crate) fn normalize_type_key(name: &str) -> String {
  name.to_ascii_lowercase()
}
