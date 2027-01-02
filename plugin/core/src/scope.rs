//! Per-database plugin state, shared built-in catalog, and savepoint undo deltas.

mod builtin;

use core::mem::take;
use std::{borrow::Cow, rc::Rc};

use anydb_spi_plugin::{PluginGucDef, PluginIndexAmDef, PluginOpDef, PluginScope, PluginTypeDef};
use anydb_spi_type::SqlType;
pub use builtin::{
  BuiltinCatalog, BuiltinContribution, BuiltinEntry, BuiltinExtState, ErasedPlugin,
};
use ihash::{HashMap, HashMapExt};

use crate::{
  def::{PluginFuncDef, normalize_ext_name},
  name::{ExtName, NameFold},
  registry::InstalledExtension,
};

/// Complete snapshot of one installed extension and all objects it contributed.
#[derive(Clone, Debug)]
pub struct InstalledSnapshot {
  /// Installed extension catalog record.
  pub ext: InstalledExtension,
  /// Exact functions owned by `ext`.
  pub func_li: Vec<PluginFuncDef>,
  /// Operators owned by `ext`.
  pub op_li: Vec<PluginOpDef>,
  /// Custom types owned by `ext`.
  pub type_li: Vec<PluginTypeDef>,
  /// Custom GUC definitions owned by `ext`.
  pub guc_li: Vec<PluginGucDef>,
  /// Index access methods / opclasses owned by `ext`.
  pub index_am_li: Vec<PluginIndexAmDef>,
}

/// Reverse operation restoring plugin runtime state on DDL rollback or savepoint undo.
#[derive(Clone, Debug)]
pub enum PluginUndoOp {
  /// Remove a newly added function signature.
  RemoveFunc(PluginFuncDef),
  /// Restore a previously overwritten or removed function signature.
  RestoreFunc(PluginFuncDef),
  /// Remove a newly added operator.
  RemoveOp(PluginOpDef),
  /// Restore a previously overwritten or removed operator.
  RestoreOp(PluginOpDef),
  /// Remove a newly added type name.
  RemoveType(String),
  /// Restore a previously overwritten or removed type.
  RestoreType(PluginTypeDef),
  /// Remove a newly added GUC name.
  RemoveGuc(String),
  /// Restore a previously overwritten or removed GUC.
  RestoreGuc(PluginGucDef),
  /// Remove index AM opclasses contributed by an extension.
  RemoveIndexAm(PluginIndexAmDef),
  /// Restore index AM opclasses.
  RestoreIndexAm(PluginIndexAmDef),
  /// Remove a newly installed extension record and all its owned objects.
  RemoveInstalled(String),
  /// Restore an entire dropped extension snapshot.
  RestoreInstalled(Box<InstalledSnapshot>),
}

/// Transaction-local undo journal scoped to one database (`PluginScope`).
#[derive(Clone, Debug)]
pub struct PluginDelta<T = PluginUndoOp> {
  scope: PluginScope,
  op_li: Vec<T>,
}

impl<T> PluginDelta<T> {
  /// Creates an empty delta journal bound to `scope`.
  #[must_use]
  pub const fn new(scope: PluginScope) -> Self {
    Self {
      scope,
      op_li: Vec::new(),
    }
  }

  /// Target scope recorded by this delta.
  #[inline]
  #[must_use]
  pub const fn scope(&self) -> PluginScope {
    self.scope
  }

  /// Number of recorded reverse operations.
  #[inline]
  #[must_use]
  pub const fn len(&self) -> usize {
    self.op_li.len()
  }

  /// Whether no reverse operations are queued.
  #[inline]
  #[must_use]
  pub const fn is_empty(&self) -> bool {
    self.op_li.is_empty()
  }

  /// Appends one reverse operation.
  #[inline]
  pub fn push(&mut self, op: T) {
    self.op_li.push(op);
  }

  /// Captures a savepoint index for partial rollback.
  #[inline]
  #[must_use]
  pub const fn savepoint(&self) -> usize {
    self.op_li.len()
  }

  /// Drains operations recorded after `savepoint` in reverse (LIFO) order.
  pub fn rollback_to(&mut self, savepoint: usize) -> Vec<T> {
    let keep = savepoint.min(self.op_li.len());
    let mut tail = self.op_li.split_off(keep);
    tail.reverse();
    tail
  }

  /// Drains all recorded operations in reverse (LIFO) order.
  pub fn take_all(&mut self) -> Vec<T> {
    let mut all = take(&mut self.op_li);
    all.reverse();
    all
  }

  /// Consumes this delta, returning all recorded operations in reverse (LIFO) order.
  pub fn into_op_li(mut self) -> Vec<T> {
    self.op_li.reverse();
    self.op_li
  }
}

/// Per-database installed extensions and runtime lookup tables.
#[derive(Clone, Debug)]
pub struct DbPluginState {
  pub(crate) scope: PluginScope,
  pub(crate) installed_map: HashMap<ExtName, InstalledExtension>,
  pub(crate) builtin_li: Vec<(ExtName, Rc<BuiltinExtState>)>,
  pub(crate) func_map: HashMap<ExtName, Vec<Rc<PluginFuncDef>>>,
  pub(crate) op_map: HashMap<ExtName, Vec<Rc<PluginOpDef>>>,
  pub(crate) type_map: HashMap<ExtName, PluginTypeDef>,
  pub(crate) guc_map: HashMap<ExtName, String>,
  pub(crate) guc_def_map: HashMap<ExtName, PluginGucDef>,
  pub(crate) index_am_map: HashMap<ExtName, PluginIndexAmDef>,
}

impl DbPluginState {
  /// Creates an empty state view bound to `scope`.
  #[must_use]
  pub fn new(scope: PluginScope) -> Self {
    Self {
      scope,
      installed_map: HashMap::new(),
      builtin_li: Vec::new(),
      func_map: HashMap::new(),
      op_map: HashMap::new(),
      type_map: HashMap::new(),
      guc_map: HashMap::new(),
      guc_def_map: HashMap::new(),
      index_am_map: HashMap::new(),
    }
  }

  /// Scope bound to this state view.
  #[inline]
  #[must_use]
  pub const fn scope(&self) -> PluginScope {
    self.scope
  }

  /// Looks up an installed extension record by normalized name.
  #[must_use]
  pub fn get(&self, name: &str) -> Option<&InstalledExtension> {
    let key = NameFold::canonical(name);
    self.installed_map.get(key.as_str())
  }

  /// Inserts or replaces an installed extension record, normalizing its name.
  pub fn insert(&mut self, mut ext: InstalledExtension) -> Option<InstalledExtension> {
    let key = normalize_ext_name(&ext.name);
    ext.name.clone_from(&key);
    self.installed_map.insert(ExtName::new(&key), ext)
  }

  /// Removes an installed extension record by name.
  pub fn remove(&mut self, name: &str) -> Option<InstalledExtension> {
    let key = NameFold::canonical(name);
    self.installed_map.remove(key.as_str())
  }

  /// Whether `name` is installed in this scope.
  #[must_use]
  pub fn contains(&self, name: &str) -> bool {
    self.get(name).is_some()
  }

  /// Returns all installed extensions in this view, sorted by OID.
  #[must_use]
  pub fn installed_li(&self) -> Vec<InstalledExtension> {
    let mut out: Vec<InstalledExtension> = self.installed_map.values().cloned().collect();
    out.sort_by_key(|ext| ext.oid);
    out
  }

  /// Count of installed extension records in this view.
  #[inline]
  #[must_use]
  pub fn len(&self) -> usize {
    self.installed_map.len()
  }

  /// Whether no extensions are installed in this view.
  #[inline]
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.installed_map.is_empty()
  }

  /// Whether every map in this scope is completely empty (safe to prune).
  #[inline]
  #[must_use]
  pub fn is_empty_view(&self) -> bool {
    self.installed_map.is_empty()
      && self.builtin_li.is_empty()
      && self.func_map.is_empty()
      && self.op_map.is_empty()
      && self.type_map.is_empty()
      && self.guc_map.is_empty()
      && self.guc_def_map.is_empty()
      && self.index_am_map.is_empty()
  }

  /// Attaches a shared read-only built-in extension state in `O(1)`.
  pub(crate) fn attach_builtin(&mut self, key: ExtName, shared: Rc<BuiltinExtState>) {
    if let Some((_, slot)) = self
      .builtin_li
      .iter_mut()
      .find(|(existing, _)| existing == &key)
    {
      *slot = shared;
    } else {
      self.builtin_li.push((key, shared));
    }
  }

  /// Detaches a shared read-only built-in extension state by normalized name.
  pub(crate) fn detach_builtin(&mut self, key: &str) -> bool {
    let before = self.builtin_li.len();
    self
      .builtin_li
      .retain(|(existing, _)| existing.as_str() != key);
    self.builtin_li.len() != before
  }

  /// Seeds default GUC values from attached read-only built-in states into `guc_map`.
  pub(crate) fn seed_builtin_gucs(&mut self) {
    for (_, builtin) in &self.builtin_li {
      for (k, v) in &builtin.guc_map {
        self.guc_map.entry(k.clone()).or_insert_with(|| v.clone());
      }
    }
  }

  /// Unpacks attached shared built-in states into mutable per-scope maps before fine-grained edits.
  pub(crate) fn materialize_builtins(&mut self) {
    if self.builtin_li.is_empty() {
      return;
    }
    let attached = take(&mut self.builtin_li);
    for (_, shared) in attached {
      for (key, cand_li) in &shared.func_map {
        let entry = self.func_map.entry(key.clone()).or_default();
        for func in cand_li {
          if !entry
            .iter()
            .any(|prev| prev.arg_ty_li == func.arg_ty_li && prev.variadic == func.variadic)
          {
            entry.push(Rc::clone(func));
          }
        }
      }
      for (key, cand_li) in &shared.op_map {
        let entry = self.op_map.entry(key.clone()).or_default();
        for op in cand_li {
          if !entry
            .iter()
            .any(|prev| prev.left_ty == op.left_ty && prev.right_ty == op.right_ty)
          {
            entry.push(Rc::clone(op));
          }
        }
      }
      for (key, ty) in &shared.type_map {
        self
          .type_map
          .entry(key.clone())
          .or_insert_with(|| ty.clone());
      }
      for (key, val) in &shared.guc_map {
        self
          .guc_map
          .entry(key.clone())
          .or_insert_with(|| val.clone());
      }
      for (key, guc) in &shared.guc_def_map {
        self
          .guc_def_map
          .entry(key.clone())
          .or_insert_with(|| guc.clone());
      }
      for (key, am) in &shared.index_am_map {
        let entry = self
          .index_am_map
          .entry(key.clone())
          .or_insert_with(|| PluginIndexAmDef {
            name: am.name.clone(),
            opclass_li: Cow::Owned(Vec::new()),
          });
        for opclass in am.opclass_li.iter() {
          if !entry.opclass_li.contains(opclass) {
            entry.opclass_li.to_mut().push(opclass.clone());
          }
        }
      }
    }
  }

  /// Removes one function overload matching exact signature.
  pub(crate) fn remove_func_sig(&mut self, name: &str, arg_ty_li: &[SqlType], variadic: bool) {
    let key = NameFold::plain(name);
    let mut empty = false;
    if let Some(cand_li) = self.func_map.get_mut(key.as_str()) {
      cand_li.retain(|func| !(func.arg_ty_li.as_ref() == arg_ty_li && func.variadic == variadic));
      empty = cand_li.is_empty();
    }
    if empty {
      self.func_map.remove(key.as_str());
    }
  }

  /// Removes one operator overload matching exact symbol and operand types.
  pub(crate) fn remove_op(&mut self, op: &PluginOpDef) {
    let key = NameFold::plain(op.symbol.as_ref());
    let mut empty = false;
    if let Some(cand_li) = self.op_map.get_mut(key.as_str()) {
      cand_li.retain(|item| !(item.left_ty == op.left_ty && item.right_ty == op.right_ty));
      empty = cand_li.is_empty();
    }
    if empty {
      self.op_map.remove(key.as_str());
    }
  }

  /// Removes opclasses contributed to an index access method.
  pub(crate) fn remove_index_am(&mut self, am: &PluginIndexAmDef) {
    let key = NameFold::plain(am.name.as_ref());
    let mut empty = false;
    if let Some(entry) = self.index_am_map.get_mut(key.as_str()) {
      entry
        .opclass_li
        .to_mut()
        .retain(|item| !am.opclass_li.contains(item));
      empty = entry.opclass_li.is_empty();
    }
    if empty {
      self.index_am_map.remove(key.as_str());
    }
  }

  /// Removes all runtime objects owned by `ext`.
  pub(crate) fn remove_owned(&mut self, ext: &InstalledExtension) {
    if self.detach_builtin(&ext.name) {
      for guc in ext.guc_name_li.iter() {
        let key = NameFold::plain(guc);
        self.guc_map.remove(key.as_str());
      }
      return;
    }
    if ext.func_sig_li.is_empty() {
      for name in ext.func_name_li.iter() {
        self.func_map.remove(NameFold::plain(name).as_str());
      }
    } else {
      for sig in ext.func_sig_li.iter() {
        self.remove_func_sig(&sig.name, &sig.arg_ty_li, sig.variadic);
      }
    }
    for op in ext.op_def_li.iter() {
      self.remove_op(op.as_ref());
    }
    for ty in ext.type_name_li.iter() {
      self.type_map.remove(NameFold::plain(ty).as_str());
    }
    for guc in ext.guc_name_li.iter() {
      let key = NameFold::plain(guc);
      self.guc_map.remove(key.as_str());
      self.guc_def_map.remove(key.as_str());
    }
    for am in ext.index_am_li.iter() {
      self.remove_index_am(am);
    }
  }

  /// Captures a reversible snapshot of `ext` and every object it owns in this state.
  #[must_use]
  pub(crate) fn snapshot_of(&self, ext: &InstalledExtension) -> InstalledSnapshot {
    let mut func_li = Vec::new();
    let mut func_li_lookup = |name: &str| {
      self
        .func_map
        .get(NameFold::plain(name).as_str())
        .map(Vec::as_slice)
        .into_iter()
        .chain(
          self
            .builtin_li
            .iter()
            .filter_map(|(_, b)| b.func_map.get(NameFold::plain(name).as_str()))
            .map(Vec::as_slice),
        )
        .flatten()
        .collect::<Vec<_>>()
    };
    if ext.func_sig_li.is_empty() {
      for name in ext.func_name_li.iter() {
        for func in func_li_lookup(name) {
          func_li.push(func.as_ref().clone());
        }
      }
    } else {
      for sig in ext.func_sig_li.iter() {
        if let Some(func) = func_li_lookup(&sig.name).into_iter().find(|func| {
          func.arg_ty_li.as_ref() == sig.arg_ty_li.as_slice() && func.variadic == sig.variadic
        }) {
          func_li.push(func.as_ref().clone());
        }
      }
    }
    let mut op_li = Vec::new();
    for op in ext.op_def_li.iter() {
      let key = NameFold::plain(op.symbol.as_ref());
      let found = self
        .op_map
        .get(key.as_str())
        .into_iter()
        .chain(
          self
            .builtin_li
            .iter()
            .filter_map(|(_, b)| b.op_map.get(key.as_str())),
        )
        .flatten()
        .find(|item| item.left_ty == op.left_ty && item.right_ty == op.right_ty);
      if let Some(found) = found {
        op_li.push(found.as_ref().clone());
      } else {
        op_li.push(op.as_ref().clone());
      }
    }
    let mut type_li = Vec::new();
    for name in ext.type_name_li.iter() {
      let key = NameFold::plain(name);
      if let Some(ty) = self.type_map.get(key.as_str()).or_else(|| {
        self
          .builtin_li
          .iter()
          .rev()
          .find_map(|(_, b)| b.type_map.get(key.as_str()))
      }) {
        type_li.push(ty.clone());
      }
    }
    let mut guc_li = Vec::new();
    for name in ext.guc_name_li.iter() {
      let key = NameFold::plain(name);
      if let Some(guc) = self.guc_def_map.get(key.as_str()).or_else(|| {
        self
          .builtin_li
          .iter()
          .rev()
          .find_map(|(_, b)| b.guc_def_map.get(key.as_str()))
      }) {
        guc_li.push(guc.clone());
      }
    }
    InstalledSnapshot {
      ext: ext.clone(),
      func_li,
      op_li,
      type_li,
      guc_li,
      index_am_li: ext.index_am_li.to_vec(),
    }
  }
}
